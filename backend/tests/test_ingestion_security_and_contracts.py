"""Security, mutation-token, origin, filename, and migration tests for Part 2.1."""

from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path
from urllib.parse import quote

import pytest
from alembic import command
from fastapi.testclient import TestClient
from sqlalchemy import inspect

from lighthouse_engine.api import create_app
from lighthouse_engine.config import AppConfig, IngestionPolicy
from lighthouse_engine.domain.ingestion import (
    parse_and_validate_filename_header,
    validate_idempotency_key,
    validate_source_filename,
)
from lighthouse_engine.errors import (
    InvalidConfigurationError,
    InvalidFilenameError,
    InvalidInputError,
    UnsupportedFormatError,
)
from lighthouse_engine.infrastructure.database import (
    build_alembic_config,
    create_sqlite_engine,
    dispose_engine,
    get_database_path,
    get_expected_head_revision,
)


def _cfg(
    tmp_path: Path,
    *,
    policy: IngestionPolicy | None = None,
    trusted_origins: tuple[str, ...] = ("http://127.0.0.1:5173",),
) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / "ws",
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        trusted_origins=trusted_origins,
        ingestion_policy=policy,
    )


def _bootstrap_token(client: TestClient, *, origin: str | None = "http://127.0.0.1:5173") -> str:
    headers = {"X-Lighthouse-Request": "1"}
    if origin is not None:
        headers["Origin"] = origin
    else:
        headers["X-Lighthouse-Client"] = "cli"
    resp = client.get("/api/v1/security/mutation-token", headers=headers)
    assert resp.status_code == 200, resp.text
    assert "no-store" in resp.headers.get("cache-control", "").lower()
    return str(resp.json()["token"])


def test_policy_and_origin_validation_bounds(tmp_path: Path) -> None:
    """Verify IngestionPolicy and AppConfig reject invalid thresholds and wildcard origins."""
    with pytest.raises(InvalidConfigurationError):
        IngestionPolicy(max_source_bytes=0)
    with pytest.raises(InvalidConfigurationError):
        IngestionPolicy(max_concurrent_ingestions=2)
    with pytest.raises(InvalidConfigurationError):
        IngestionPolicy(max_filename_utf8_bytes=256)
    with pytest.raises(InvalidConfigurationError):
        IngestionPolicy(allowed_extensions=("xls",))
    with pytest.raises(InvalidConfigurationError):
        IngestionPolicy(
            max_xlsx_uncompressed_bytes=1024,
            max_xlsx_member_uncompressed_bytes=2048,
        )
    for bad_origin in (
        "*",
        "http://127.0.0.1:*",
        "null",
        "ftp://127.0.0.1:5173",
        "http://127.0.0.1:5173/path",
        "http://user:pass@127.0.0.1:5173",
    ):
        with pytest.raises(InvalidConfigurationError):
            _cfg(tmp_path, trusted_origins=(bad_origin,))


def test_alembic_schema_upgrade_downgrade_roundtrip(tmp_path: Path) -> None:
    """Verify 2a4f9d7c1b08 and head migrations upgrade, downgrade, and re-apply."""
    cfg = _cfg(tmp_path)
    cfg.initialize_workspace()
    db_path = get_database_path(cfg)
    alembic_cfg = build_alembic_config(db_path)

    command.upgrade(alembic_cfg, "2a4f9d7c1b08")
    assert get_expected_head_revision(db_path) == "e4a1b2c3d4e5"

    engine = create_sqlite_engine(db_path)
    try:
        tables = set(inspect(engine).get_table_names())
        assert {"datasets", "artifacts", "source_snapshots", "ingestion_records"}.issubset(tables)
    finally:
        dispose_engine(engine)

    command.downgrade(alembic_cfg, "6e11cee40bf5")
    engine = create_sqlite_engine(db_path)
    try:
        tables = set(inspect(engine).get_table_names())
        assert "ingestion_records" not in tables
        assert {"datasets", "artifacts", "source_snapshots"}.issubset(tables)
    finally:
        dispose_engine(engine)

    command.upgrade(alembic_cfg, "head")
    engine = create_sqlite_engine(db_path)
    try:
        tables = set(inspect(engine).get_table_names())
        assert {"ingestion_records", "connector_materializations"}.issubset(tables)
    finally:
        dispose_engine(engine)


def test_mutation_security_origin_token_headers_and_privacy(tmp_path: Path) -> None:
    """Enforce trusted origins, custom headers, host boundary, token checks, and privacy."""
    log_stream = io.StringIO()
    cfg = _cfg(tmp_path)
    app = create_app(cfg, logger_stream=log_stream)

    with TestClient(app) as client:
        # Read-only routes remain unaffected
        assert client.get("/api/v1/health").status_code == 200
        assert client.get("/api/v1/health/ready").status_code == 200

        # Token bootstrap unauthorized without custom header or from cross-origin
        assert client.get("/api/v1/security/mutation-token").status_code == 403
        assert (
            client.get(
                "/api/v1/security/mutation-token",
                headers={"X-Lighthouse-Request": "1", "Origin": "http://evil.example"},
            ).status_code
            == 403
        )
        assert (
            client.get(
                "/api/v1/security/mutation-token",
                headers={"X-Lighthouse-Request": "1", "Origin": "null"},
            ).status_code
            == 403
        )

        token = _bootstrap_token(client, origin="http://127.0.0.1:5173")
        secret_sample_csv = b"donor,amount\nDONOR_SECRET_ALPHA,99.50\n"
        sensitive_name = "DONOR_SECRET_FILENAME_XYZ.csv"
        base_headers = {
            "Origin": "http://127.0.0.1:5173",
            "Content-Type": "application/octet-stream",
            "X-Lighthouse-Request": "1",
            "X-Lighthouse-Mutation-Token": token,
            "X-Lighthouse-Filename": quote(sensitive_name),
            "Idempotency-Key": "idem-sec-valid-001",
        }

        # Untrusted origins / lookalikes / null / unexpected ports / schemes
        for bad_origin in (
            "http://evil.example",
            "null",
            "http://127.0.0.1:5173.evil.com",
            "http://127.0.0.1:5174",
            "https://127.0.0.1:5173",
            "http://localhost:5173",
        ):
            r = client.post(
                "/api/v1/datasets/ingest",
                headers={**base_headers, "Origin": bad_origin},
                content=secret_sample_csv,
            )
            assert r.status_code == 403, f"Expected 403 for {bad_origin}"

        # Sec-Fetch-Site: cross-site rejected even with spoofed trusted Origin
        r_cross = client.post(
            "/api/v1/datasets/ingest",
            headers={**base_headers, "Sec-Fetch-Site": "cross-site"},
            content=secret_sample_csv,
        )
        assert r_cross.status_code == 403

        # Missing Origin without CLI policy header rejected
        no_origin_headers = {k: v for k, v in base_headers.items() if k != "Origin"}
        assert (
            client.post(
                "/api/v1/datasets/ingest", headers=no_origin_headers, content=secret_sample_csv
            ).status_code
            == 403
        )

        # Missing or wrong token
        bad_tok = {**base_headers, "X-Lighthouse-Mutation-Token": "wrong_token_value"}
        assert (
            client.post(
                "/api/v1/datasets/ingest", headers=bad_tok, content=secret_sample_csv
            ).status_code
            == 403
        )
        no_tok = {k: v for k, v in base_headers.items() if k != "X-Lighthouse-Mutation-Token"}
        assert (
            client.post(
                "/api/v1/datasets/ingest", headers=no_tok, content=secret_sample_csv
            ).status_code
            == 403
        )

        # Missing/wrong custom request header
        assert (
            client.post(
                "/api/v1/datasets/ingest",
                headers={**base_headers, "X-Lighthouse-Request": "0"},
                content=secret_sample_csv,
            ).status_code
            == 403
        )

        # Invalid Host
        assert (
            client.post(
                "/api/v1/datasets/ingest",
                headers={**base_headers, "Host": "attacker.example"},
                content=secret_sample_csv,
            ).status_code
            == 400
        )

        # Query parameters rejected
        assert (
            client.post(
                "/api/v1/datasets/ingest?filename=secret.csv",
                headers=base_headers,
                content=secret_sample_csv,
            ).status_code
            == 400
        )

        # Invalid Content-Type & Content-Encoding
        assert (
            client.post(
                "/api/v1/datasets/ingest",
                headers={**base_headers, "Content-Type": "multipart/form-data"},
                content=secret_sample_csv,
            ).status_code
            == 415
        )
        assert (
            client.post(
                "/api/v1/datasets/ingest",
                headers={**base_headers, "Content-Encoding": "gzip"},
                content=secret_sample_csv,
            ).status_code
            == 415
        )

        # Duplicate conflicting headers
        r_dup = client.post(
            "/api/v1/datasets/ingest",
            headers=[*base_headers.items(), ("X-Lighthouse-Filename", "other.csv")],
            content=secret_sample_csv,
        )
        assert r_dup.status_code == 400

        # Valid trusted browser-origin upload succeeds cleanly
        ok = client.post(
            "/api/v1/datasets/ingest",
            headers=base_headers,
            content=secret_sample_csv,
        )
        assert ok.status_code == 201, ok.text
        body = ok.json()
        assert body["ingestion_status"] == "accepted"
        assert body["parsing_status"] == "not_parsed"
        assert body["sha256_hex"] == hashlib.sha256(secret_sample_csv).hexdigest()
        assert body["byte_size"] == len(secret_sample_csv)
        assert "D:\\" not in json.dumps(body) and "ws" not in body

        # Valid explicit local CLI request without Origin succeeds
        cli_token = _bootstrap_token(client, origin=None)
        cli_ok = client.post(
            "/api/v1/datasets/ingest",
            headers={
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Request": "1",
                "X-Lighthouse-Client": "cli",
                "X-Lighthouse-Mutation-Token": cli_token,
                "X-Lighthouse-Filename": "cli_donations.csv",
                "Idempotency-Key": "idem-cli-valid-002",
            },
            content=secret_sample_csv,
        )
        assert cli_ok.status_code == 201

    # Confirm no token, filename, idempotency key, or file content leaked into logs
    logs_text = log_stream.getvalue()
    assert token not in logs_text
    assert cli_token not in logs_text
    assert sensitive_name not in logs_text
    assert "DONOR_SECRET_ALPHA" not in logs_text
    assert "idem-sec-valid-001" not in logs_text


@pytest.mark.parametrize(
    "valid_name,expected_fmt",
    [
        ("donations_2026.csv", "csv"),
        ("Monthly Report.xlsx", "xlsx"),
        ("données_février_2026.csv", "csv"),
        ("月次寄付データ.xlsx", "xlsx"),
        ("my.budget.v2.csv", "csv"),
    ],
)
def test_filename_validation_accepts_safe_unicode_and_ascii(
    valid_name: str, expected_fmt: str
) -> None:
    """Valid ASCII and international Unicode filenames pass header decode intact."""
    policy = IngestionPolicy()
    res = parse_and_validate_filename_header(
        quote(valid_name),
        allowed_extensions=policy.allowed_extensions,
        max_metadata_header_bytes=policy.max_metadata_header_bytes,
        max_filename_utf8_bytes=policy.max_filename_utf8_bytes,
    )
    assert res.original_filename == valid_name
    assert res.source_format == expected_fmt


@pytest.mark.parametrize(
    "bad_name,expected_exc",
    [
        ("../escape.csv", InvalidFilenameError),
        ("dir/sub.csv", InvalidFilenameError),
        (r"dir\sub.csv", InvalidFilenameError),
        (r"C:\evil.csv", InvalidFilenameError),
        (r"\\server\share\data.csv", InvalidFilenameError),
        ("data.csv:Zone.Identifier", InvalidFilenameError),
        ("CON.csv", InvalidFilenameError),
        ("nul.xlsx", InvalidFilenameError),
        ("COM1.report.csv", InvalidFilenameError),
        ("bad\x00name.csv", InvalidFilenameError),
        ("bad\u202ename.csv", InvalidFilenameError),
        ("trailing..csv", InvalidFilenameError),
        ("trailing .csv", InvalidFilenameError),
        ("trailing.csv.", InvalidFilenameError),
        (" trailing.csv", InvalidFilenameError),
        (".csv", InvalidFilenameError),
        ("x" * 255 + ".csv", InvalidFilenameError),
        ("legacy.xls", UnsupportedFormatError),
        ("macros.xlsm", UnsupportedFormatError),
        ("binary.xlsb", UnsupportedFormatError),
        ("notes.txt", UnsupportedFormatError),
    ],
)
def test_filename_validation_rejects_unsafe_and_unsupported_names(
    bad_name: str, expected_exc: type[Exception]
) -> None:
    """Unsafe filesystem, device, control, length, and extension inputs fail safely."""
    with pytest.raises(expected_exc):
        validate_source_filename(bad_name)


def test_header_encoding_and_idempotency_key_validation() -> None:
    """Malformed percent-encoding, double-encoded/invalid UTF-8, and bad keys fail safely."""
    with pytest.raises(InvalidFilenameError):
        parse_and_validate_filename_header("%ZZbad.csv")
    with pytest.raises(InvalidFilenameError):
        parse_and_validate_filename_header("%FF%FE.csv")
    with pytest.raises(InvalidFilenameError):
        parse_and_validate_filename_header("%2e%2e%2fevil.csv")
    with pytest.raises(InvalidFilenameError):
        parse_and_validate_filename_header("raw\nnewline.csv")
    with pytest.raises(InvalidFilenameError):
        parse_and_validate_filename_header(None)

    assert validate_idempotency_key("idem_2026_upload-01") == "idem_2026_upload-01"
    for bad_key in ("short", "bad key spaces", "../bad", "k" * 129, None):
        with pytest.raises(InvalidInputError):
            validate_idempotency_key(bad_key)
