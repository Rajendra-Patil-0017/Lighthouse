"""CSV/XLSX envelope validation, streaming limits, timeouts, concurrency, and headroom tests."""

from __future__ import annotations

import asyncio
import codecs
import errno
import hashlib
import io
import threading
import zipfile
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from starlette.requests import ClientDisconnect

from lighthouse_engine.api import create_app
from lighthouse_engine.application.ingestion import (
    IngestionRequestSpec,
    execute_ingestion_from_async_stream,
    execute_ingestion_from_sync_chunks,
)
from lighthouse_engine.config import AppConfig, IngestionPolicy
from lighthouse_engine.domain.ingestion import validate_source_filename
from lighthouse_engine.errors import (
    IdempotencyConflictError,
    IngestionBusyError,
    InsufficientStorageError,
    RequestTimeoutError,
    UnsafeArchiveError,
    UnsupportedFormatError,
)
from lighthouse_engine.infrastructure.database import initialize_database
from lighthouse_engine.infrastructure.storage.envelopes import (
    validate_csv_envelope,
    validate_xlsx_envelope,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import WorkspaceIngestionLock


def _build_minimal_valid_xlsx_bytes(
    *,
    extra_entries: dict[str, bytes] | None = None,
    workbook_rels_override: bytes | None = None,
    content_types_override: bytes | None = None,
    omit_workbook: bool = False,
    compression: int = zipfile.ZIP_DEFLATED,
) -> bytes:
    buf = io.BytesIO()
    ct_xml = content_types_override or (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b'<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        b'<Default Extension="rels"'
        b' ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        b'<Default Extension="xml" ContentType="application/xml"/>'
        b'<Override PartName="/xl/workbook.xml" ContentType='
        b'"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
        b'<Override PartName="/xl/worksheets/sheet1.xml" ContentType='
        b'"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        b"</Types>"
    )
    root_rels = (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        b'<Relationship Id="rId1" Type='
        b'"http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument"'
        b' Target="xl/workbook.xml"/>'
        b"</Relationships>"
    )
    wb_xml = (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b'<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheets>'
        b'<sheet name="Donations" sheetId="1" r:id="rId1" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"/>'
        b"</sheets></workbook>"
    )
    wb_rels = workbook_rels_override or (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        b'<Relationship Id="rId1" Type='
        b'"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet"'
        b' Target="worksheets/sheet1.xml"/>'
        b"</Relationships>"
    )
    sheet1 = (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData/></worksheet>'
    )
    with zipfile.ZipFile(buf, "w", compression=compression) as zf:
        zf.writestr("[Content_Types].xml", ct_xml)
        zf.writestr("_rels/.rels", root_rels)
        if not omit_workbook:
            zf.writestr("xl/workbook.xml", wb_xml)
        zf.writestr("xl/_rels/workbook.xml.rels", wb_rels)
        zf.writestr("xl/worksheets/sheet1.xml", sheet1)
        if extra_entries:
            for name, content in extra_entries.items():
                zf.writestr(name, content)
    return buf.getvalue()


def _cli_headers(client: TestClient, *, filename: str, key: str, **extra: str) -> dict[str, str]:
    tok = client.get(
        "/api/v1/security/mutation-token",
        headers={"X-Lighthouse-Request": "1", "X-Lighthouse-Client": "cli"},
    ).json()["token"]
    return {
        "Content-Type": "application/octet-stream",
        "X-Lighthouse-Request": "1",
        "X-Lighthouse-Client": "cli",
        "X-Lighthouse-Mutation-Token": tok,
        "X-Lighthouse-Filename": filename,
        "Idempotency-Key": key,
        **extra,
    }


def _make_cfg(tmp_path: Path, *, policy: IngestionPolicy | None = None) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / "ws",
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        ingestion_policy=policy,
    )


def test_csv_envelope_accepts_utf8_bom_and_preserves_exact_bytes(tmp_path: Path) -> None:
    """UTF-8 + UTF-8 BOM CSV files keep identical raw bytes on disk without rewriting."""
    cfg = _make_cfg(tmp_path)
    app = create_app(cfg)
    raw_bom_csv = codecs.BOM_UTF8 + b"id,amount\r\n00123,45.00\r\n00456,10.50\r\n"

    with TestClient(app) as client:
        headers = _cli_headers(client, filename="bom_donors.csv", key="idem-csv-bom-001")
        resp = client.post("/api/v1/datasets/ingest", headers=headers, content=raw_bom_csv)
        assert resp.status_code == 201, resp.text
        data = resp.json()
        artifact_path = cfg.layout.snapshots_dir / data["dataset_id"] / f"{data['artifact_id']}.csv"
        assert artifact_path.read_bytes() == raw_bom_csv
        assert data["sha256_hex"] == hashlib.sha256(raw_bom_csv).hexdigest()


@pytest.mark.parametrize(
    "bad_bytes,expected_status",
    [
        (b"", 400),
        (b"a,b\x00c\n", 422),
        (b"name\nCaf\xe9\n", 422),  # invalid UTF-8 (Latin-1)
        (b"MZ\x90\x00binary_exe", 422),
        (b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1ole2", 415),
        (b"PK\x03\x04zip_disguised_as_csv", 422),
    ],
)
def test_csv_envelope_rejects_empty_binary_and_invalid_utf8(
    tmp_path: Path, bad_bytes: bytes, expected_status: int
) -> None:
    """Empty uploads, NUL/binary/EXE/ZIP/OLE2, and non-UTF8 payloads are rejected cleanly."""
    cfg = _make_cfg(tmp_path)
    app = create_app(cfg)
    with TestClient(app) as client:
        headers = _cli_headers(client, filename="bad.csv", key=f"idem-badcsv-{expected_status}")
        resp = client.post("/api/v1/datasets/ingest", headers=headers, content=bad_bytes)
        assert resp.status_code == expected_status
        # Staging left empty cleanly
        staging_leftovers = [
            p for p in cfg.layout.staging_dir.iterdir() if p.name.startswith("ingest_")
        ]
        assert staging_leftovers == []


def test_xlsx_envelope_validates_bounds_and_rejects_unsafe_archives(tmp_path: Path) -> None:
    """Exercise all XLSX archive defenses using bounded tiny fixtures and reduced limits."""
    default_policy = IngestionPolicy()
    valid_xlsx = _build_minimal_valid_xlsx_bytes()
    valid_path = tmp_path / "valid.xlsx"
    valid_path.write_bytes(valid_xlsx)
    validate_xlsx_envelope(valid_path, policy=default_policy)

    # Corrupt ZIP signature, truncated ZIP, arbitrary ZIP without workbook
    for idx, content in enumerate(
        (
            b"not a zip at all",
            b"PK\x03\x04truncated",
            b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1legacy_xls",
            _build_minimal_valid_xlsx_bytes(omit_workbook=True),
        )
    ):
        p = tmp_path / f"bad_{idx}.xlsx"
        p.write_bytes(content)
        expected_err = UnsupportedFormatError if idx == 2 else UnsafeArchiveError
        with pytest.raises(expected_err):
            validate_xlsx_envelope(p, policy=default_policy)

    # Arbitrary non-workbook ZIP
    plain_zip = tmp_path / "plain.xlsx"
    with zipfile.ZipFile(plain_zip, "w") as zf:
        zf.writestr("hello.txt", "just text")
    with pytest.raises(UnsafeArchiveError):
        validate_xlsx_envelope(plain_zip, policy=default_policy)

    # Path traversal, backslash, absolute path, symlink, duplicate/case-colliding, nested zip, macro
    traversal_zip = tmp_path / "traversal.xlsx"
    traversal_zip.write_bytes(
        _build_minimal_valid_xlsx_bytes(extra_entries={"../evil.xml": b"<x/>"})
    )
    with pytest.raises(UnsafeArchiveError):
        validate_xlsx_envelope(traversal_zip, policy=default_policy)

    dup_zip = tmp_path / "dup.xlsx"
    dup_zip.write_bytes(_build_minimal_valid_xlsx_bytes(extra_entries={"xl/WORKBOOK.xml": b"<x/>"}))
    with pytest.raises(UnsafeArchiveError):
        validate_xlsx_envelope(dup_zip, policy=default_policy)

    nested_zip = tmp_path / "nested.xlsx"
    nested_zip.write_bytes(
        _build_minimal_valid_xlsx_bytes(extra_entries={"xl/inner.zip": b"PK\x03\x04"})
    )
    with pytest.raises(UnsafeArchiveError):
        validate_xlsx_envelope(nested_zip, policy=default_policy)

    macro_zip = tmp_path / "macro.xlsx"
    macro_zip.write_bytes(
        _build_minimal_valid_xlsx_bytes(extra_entries={"xl/vbaProject.bin": b"VBA"})
    )
    with pytest.raises(UnsupportedFormatError):
        validate_xlsx_envelope(macro_zip, policy=default_policy)

    macro_ct = tmp_path / "macro_ct.xlsx"
    macro_ct.write_bytes(
        _build_minimal_valid_xlsx_bytes(
            content_types_override=(
                b'<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
                b'<Override PartName="/xl/workbook.xml" '
                b'ContentType="application/vnd.ms-excel.sheet.macroEnabled.main+xml"/>'
                b"</Types>"
            )
        )
    )
    with pytest.raises(UnsupportedFormatError):
        validate_xlsx_envelope(macro_ct, policy=default_policy)

    ext_rels = tmp_path / "ext_rels.xlsx"
    ext_rels.write_bytes(
        _build_minimal_valid_xlsx_bytes(
            workbook_rels_override=(
                b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                b'<Relationship Id="rId1" Type="http://example.com"'
                b' Target="http://evil.example/x.xlsx" TargetMode="External"/>'
                b"</Relationships>"
            )
        )
    )
    with pytest.raises(UnsafeArchiveError):
        validate_xlsx_envelope(ext_rels, policy=default_policy)

    xxe_ct = tmp_path / "xxe.xlsx"
    xxe_ct.write_bytes(
        _build_minimal_valid_xlsx_bytes(
            content_types_override=b'<!DOCTYPE foo [<!ENTITY x SYSTEM "file:///etc/passwd">]><Types/>'
        )
    )
    with pytest.raises(UnsafeArchiveError):
        validate_xlsx_envelope(xxe_ct, policy=default_policy)

    # Encrypted flag bit (0x1) & Unix symlink external_attr (0o120000 << 16)
    sym_zip = tmp_path / "symlink.xlsx"
    with zipfile.ZipFile(sym_zip, "w") as zf:
        zi = zipfile.ZipInfo("xl/link")
        zi.external_attr = 0o120777 << 16
        zf.writestr(zi, b"/etc/passwd")
    with pytest.raises(UnsafeArchiveError):
        validate_xlsx_envelope(sym_zip, policy=default_policy)

    enc_zip = tmp_path / "encrypted.xlsx"
    raw = bytearray(valid_xlsx)
    # Set bit 0 (encrypted) in Central Directory file header flag bits (PK\x01\x02 + 8)
    cd_idx = raw.find(b"PK\x01\x02")
    assert cd_idx != -1
    raw[cd_idx + 8] |= 0x01
    enc_zip.write_bytes(bytes(raw))
    with pytest.raises(UnsupportedFormatError):
        validate_xlsx_envelope(enc_zip, policy=default_policy)

    # CRC corruption inside zip entry
    crc_corrupt = bytearray(valid_xlsx)
    crc_corrupt[-50] ^= 0xFF
    crc_path = tmp_path / "crc_bad.xlsx"
    crc_path.write_bytes(bytes(crc_corrupt))
    with pytest.raises(UnsafeArchiveError):
        validate_xlsx_envelope(crc_path, policy=default_policy)

    # Reduced policy limits: entry count, central directory bytes, expanded bytes, ratio
    tiny_entries_policy = IngestionPolicy(max_xlsx_entries=3)
    with pytest.raises(UnsafeArchiveError):
        validate_xlsx_envelope(valid_path, policy=tiny_entries_policy)

    tiny_cd_policy = IngestionPolicy(max_xlsx_central_directory_bytes=64)
    with pytest.raises(UnsafeArchiveError):
        validate_xlsx_envelope(valid_path, policy=tiny_cd_policy)

    # Compressed expansion bomb simulation with bounded 4 KB repetitive sheet under 1 KB cap
    repetitive = _build_minimal_valid_xlsx_bytes(
        extra_entries={"xl/worksheets/sheet2.xml": b"<row>" + (b"A" * 8000) + b"</row>"}
    )
    bomb_path = tmp_path / "small_bomb.xlsx"
    bomb_path.write_bytes(repetitive)
    with pytest.raises(UnsafeArchiveError):
        validate_xlsx_envelope(
            bomb_path,
            policy=IngestionPolicy(
                max_xlsx_uncompressed_bytes=2048,
                max_xlsx_member_uncompressed_bytes=2048,
            ),
        )

    with pytest.raises(UnsafeArchiveError):
        validate_xlsx_envelope(
            bomb_path,
            policy=IngestionPolicy(min_ratio_check_bytes=1024, max_xlsx_compression_ratio=2.0),
        )


def test_streaming_byte_limits_missing_content_length_and_timeouts(tmp_path: Path) -> None:
    """Verify exact size caps, oversized Content-Length, missing Content-Length, and timeouts."""
    policy = IngestionPolicy(max_source_bytes=64, stream_chunk_bytes=16)
    cfg = _make_cfg(tmp_path, policy=policy)
    app = create_app(cfg)

    with TestClient(app) as client:
        exact_payload = b"x" * 64
        h_exact = _cli_headers(client, filename="exact.csv", key="idem-exact-0001")
        assert (
            client.post(
                "/api/v1/datasets/ingest", headers=h_exact, content=exact_payload
            ).status_code
            == 201
        )

        over_payload = b"x" * 65
        h_over = _cli_headers(client, filename="over.csv", key="idem-over-0002")
        assert (
            client.post("/api/v1/datasets/ingest", headers=h_over, content=over_payload).status_code
            == 413
        )

        # Streaming chunked body without Content-Length within limit succeeds cleanly
        async def _chunk_gen() -> AsyncIterator[bytes]:
            yield b"a,b\n"
            yield b"1,2\n"
            yield b"3,4\n"

        # Verify async stream execution works without declared_content_length
        cfg2 = _make_cfg(
            tmp_path / "s2", policy=IngestionPolicy(max_source_bytes=64, stream_chunk_bytes=8)
        )
        cfg2.initialize_workspace()
        _, sf2 = initialize_database(cfg2)
        receipt = asyncio.run(
            execute_ingestion_from_async_stream(
                cfg2,
                sf2,
                spec=IngestionRequestSpec(
                    validated_file=validate_source_filename("stream.csv"),
                    dataset_name="stream",
                    idempotency_key="idem-stream-nolength-1",
                    declared_content_length=None,
                ),
                chunk_stream=_chunk_gen(),
            )
        )
        assert receipt.byte_size == 12

        # Idle timeout test cleans staging completely
        async def _stalled_gen() -> AsyncIterator[bytes]:
            yield b"a,b\n"
            await asyncio.sleep(1.0)
            yield b"late\n"

        cfg3 = _make_cfg(
            tmp_path / "s3",
            policy=IngestionPolicy(idle_chunk_seconds=0.05, max_upload_seconds=1.0),
        )
        cfg3.initialize_workspace()
        _, sf3 = initialize_database(cfg3)
        with pytest.raises(RequestTimeoutError):
            asyncio.run(
                execute_ingestion_from_async_stream(
                    cfg3,
                    sf3,
                    spec=IngestionRequestSpec(
                        validated_file=validate_source_filename("slow.csv"),
                        dataset_name="slow",
                        idempotency_key="idem-slow-timeout-1",
                    ),
                    chunk_stream=_stalled_gen(),
                )
            )
        assert [p for p in cfg3.layout.staging_dir.iterdir() if p.name.startswith("ingest_")] == []

        # ClientDisconnect mid-stream cleans staging completely and records nothing
        async def _disconnected_gen() -> AsyncIterator[bytes]:
            yield b"a,b\n"
            raise ClientDisconnect

        with pytest.raises(ClientDisconnect):
            asyncio.run(
                execute_ingestion_from_async_stream(
                    cfg3,
                    sf3,
                    spec=IngestionRequestSpec(
                        validated_file=validate_source_filename("drop.csv"),
                        dataset_name="drop",
                        idempotency_key="idem-client-drop-1",
                    ),
                    chunk_stream=_disconnected_gen(),
                )
            )
        assert [p for p in cfg3.layout.staging_dir.iterdir() if p.name.startswith("ingest_")] == []


def test_disk_headroom_enospc_and_workspace_concurrency(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify disk headroom check, ENOSPC cleanup, and same-key vs different-key lock contention."""
    cfg_tight = _make_cfg(
        tmp_path / "disk", policy=IngestionPolicy(min_free_disk_headroom_bytes=10**15)
    )
    cfg_tight.initialize_workspace()
    _, sf_tight = initialize_database(cfg_tight)
    with pytest.raises(InsufficientStorageError):
        execute_ingestion_from_sync_chunks(
            cfg_tight,
            sf_tight,
            spec=IngestionRequestSpec(
                validated_file=validate_source_filename("a.csv"),
                dataset_name="a",
                idempotency_key="idem-disk-tight-1",
            ),
            chunks=[b"a,b\n1,2\n"],
        )

    # Simulate ENOSPC during os.write and confirm staging cleanup
    cfg_enospc = _make_cfg(tmp_path / "enospc")
    cfg_enospc.initialize_workspace()
    _, sf_enospc = initialize_database(cfg_enospc)
    real_write = __import__("os").write

    def _fail_enospc(_fd: int, _data: object) -> int:
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr("os.write", _fail_enospc)
    try:
        with pytest.raises(InsufficientStorageError):
            execute_ingestion_from_sync_chunks(
                cfg_enospc,
                sf_enospc,
                spec=IngestionRequestSpec(
                    validated_file=validate_source_filename("full.csv"),
                    dataset_name="full",
                    idempotency_key="idem-enospc-001",
                ),
                chunks=[b"a,b\n1,2\n"],
            )
    finally:
        monkeypatch.setattr("os.write", real_write)
    assert [
        p for p in cfg_enospc.layout.staging_dir.iterdir() if p.name.startswith("ingest_")
    ] == []

    # Hold workspace lock: reject different key (INGESTION_BUSY) & same key (IDEMPOTENCY_CONFLICT)
    cfg_lock = _make_cfg(tmp_path / "lock")
    cfg_lock.initialize_workspace()
    _, sf_lock = initialize_database(cfg_lock)
    entered = threading.Event()
    release = threading.Event()

    def _hold_lock() -> None:
        with WorkspaceIngestionLock(
            cfg_lock.layout,
            operation_id="ingest_active",
            idempotency_key="idem-active-key-1",
        ):
            entered.set()
            release.wait(timeout=5.0)

    t = threading.Thread(target=_hold_lock)
    t.start()
    assert entered.wait(timeout=2.0)
    try:
        with pytest.raises(IngestionBusyError):
            execute_ingestion_from_sync_chunks(
                cfg_lock,
                sf_lock,
                spec=IngestionRequestSpec(
                    validated_file=validate_source_filename("other.csv"),
                    dataset_name="other",
                    idempotency_key="idem-other-key-2",
                ),
                chunks=[b"x\n"],
            )
        with pytest.raises(IdempotencyConflictError):
            execute_ingestion_from_sync_chunks(
                cfg_lock,
                sf_lock,
                spec=IngestionRequestSpec(
                    validated_file=validate_source_filename("same.csv"),
                    dataset_name="same",
                    idempotency_key="idem-active-key-1",
                ),
                chunks=[b"x\n"],
            )
    finally:
        release.set()
        t.join(timeout=3.0)


def test_attachment_of_replacement_snapshot_to_existing_dataset(tmp_path: Path) -> None:
    """Replacement snapshot upload creates distinct SnapshotId/ArtifactId owned by dataset."""
    cfg = _make_cfg(tmp_path)
    app = create_app(cfg)
    with TestClient(app) as client:
        h1 = _cli_headers(client, filename="jan.csv", key="idem-ds-replace-1")
        r1 = client.post("/api/v1/datasets/ingest", headers=h1, content=b"id,val\n1,10\n")
        assert r1.status_code == 201
        d1 = r1.json()

        h2 = _cli_headers(
            client,
            filename="feb.csv",
            key="idem-ds-replace-2",
            **{"X-Lighthouse-Dataset-Id": d1["dataset_id"]},
        )
        r2 = client.post("/api/v1/datasets/ingest", headers=h2, content=b"id,val\n2,20\n")
        assert r2.status_code == 201
        d2 = r2.json()
        assert d2["dataset_id"] == d1["dataset_id"]
        assert d2["snapshot_id"] != d1["snapshot_id"]
        assert d2["artifact_id"] != d1["artifact_id"]

        h_missing = _cli_headers(
            client,
            filename="mar.csv",
            key="idem-ds-replace-3",
            **{"X-Lighthouse-Dataset-Id": "ds_does_not_exist_1234"},
        )
        r3 = client.post("/api/v1/datasets/ingest", headers=h_missing, content=b"id,val\n3,30\n")
        assert r3.status_code == 404

    # Validate unused envelope helper directly too
    sample = tmp_path / "s.csv"
    sample.write_bytes(b"col\nval\n")
    validate_csv_envelope(sample, policy=IngestionPolicy())
