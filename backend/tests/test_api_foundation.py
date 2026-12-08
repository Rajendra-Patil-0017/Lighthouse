"""Automated HTTP transport tests for Lighthouse API foundation."""

from __future__ import annotations

import io
import os
import subprocess
import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from pydantic import BaseModel
from sqlalchemy import create_engine, text

from lighthouse_engine import __version__
from lighthouse_engine.api import create_app
from lighthouse_engine.config import OWNED_SUBDIRECTORIES, AppConfig
from lighthouse_engine.errors import DataIntegrityError, ResourceNotFoundError
from lighthouse_engine.infrastructure.database import (
    create_sqlite_engine,
    dispose_engine,
    get_database_path,
    get_sqlite_url,
)


def _test_config(tmp_path: Path, *, cors_origins: tuple[str, ...] = ()) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / "ws",
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        cors_allowed_origins=cors_origins,
    )


def test_importing_api_module_has_no_filesystem_side_effects(tmp_path: Path) -> None:
    """Verify importing lighthouse_engine.api creates no workspace dirs or log handlers."""
    ws = tmp_path / "never_created"
    env = {**os.environ, "LIGHTHOUSE_WORKSPACE": str(ws)}
    code = "import logging, lighthouse_engine.api; assert len(logging.getLogger().handlers) == 0"
    proc = subprocess.run(  # noqa: S603
        [sys.executable, "-c", code],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert not ws.exists()


def test_factory_independent_instances_and_lifespan(tmp_path: Path) -> None:
    """Verify independent app instances, isolated workspaces, and startup/shutdown logs."""
    stream_a = io.StringIO()
    stream_b = io.StringIO()
    cfg_a = _test_config(tmp_path / "a")
    cfg_b = _test_config(tmp_path / "b")

    app_a = create_app(cfg_a, logger_stream=stream_a)
    app_b = create_app(cfg_b, initialize_workspace_on_startup=False, logger_stream=stream_b)

    assert not cfg_a.workspace_root.exists()
    with TestClient(app_a) as client_a:
        assert cfg_a.workspace_root.is_dir()
        assert all((cfg_a.workspace_root / sub).is_dir() for sub in OWNED_SUBDIRECTORIES)
        assert get_database_path(cfg_a).is_file()
        assert not cfg_b.workspace_root.exists()
        assert client_a.get("/api/v1/health/ready").status_code == 200
        assert app_a.state.db_disposed is False

    assert app_a.state.db_disposed is True
    assert "API_STARTED" in stream_a.getvalue()
    assert "API_STOPPED" in stream_a.getvalue()

    with TestClient(app_b) as client_b:
        resp_b = client_b.get("/api/v1/health/ready")
        assert resp_b.status_code == 503
        assert resp_b.json() == {
            "status": "not_ready",
            "checks": {
                "configuration": "ok",
                "workspace": "not_initialized",
                "database": "not_initialized",
                "schema": "not_initialized",
            },
        }
        assert not get_database_path(cfg_b).exists()

    cfg_c = _test_config(tmp_path / "c")
    app_c = create_app(cfg_c, initialize_database_on_startup=False, logger_stream=io.StringIO())
    with TestClient(app_c) as client_c:
        resp_c = client_c.get("/api/v1/health/ready")
        assert resp_c.status_code == 503
        assert resp_c.json() == {
            "status": "not_ready",
            "checks": {
                "configuration": "ok",
                "workspace": "ok",
                "database": "not_initialized",
                "schema": "not_initialized",
            },
        }
        assert not get_database_path(cfg_c).exists()

    cfg_bad = _test_config(tmp_path / "bad_schema")
    cfg_bad.initialize_workspace()
    bad_db = get_database_path(cfg_bad)
    raw_engine = create_engine(get_sqlite_url(bad_db))
    try:
        with raw_engine.begin() as conn:
            conn.execute(text("CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL)"))
            conn.execute(
                text("INSERT INTO alembic_version (version_num) VALUES ('unknown_rev_999')")
            )
    finally:
        raw_engine.dispose()

    app_bad = create_app(cfg_bad, initialize_database_on_startup=False, logger_stream=io.StringIO())
    bad_engine = create_sqlite_engine(bad_db)
    try:
        with TestClient(app_bad) as client_bad:
            app_bad.state.db_engine = bad_engine
            resp_bad = client_bad.get("/api/v1/health/ready")
            assert resp_bad.status_code == 503
            assert resp_bad.json() == {
                "status": "not_ready",
                "checks": {
                    "configuration": "ok",
                    "workspace": "ok",
                    "database": "ok",
                    "schema": "incompatible_schema",
                },
            }
    finally:
        dispose_engine(bad_engine)

    app_bad_attached = create_app(cfg_bad, logger_stream=io.StringIO())
    try:
        with pytest.raises(DataIntegrityError):
            with TestClient(app_bad_attached):
                pass
    finally:
        if getattr(app_bad_attached.state, "db_engine", None) is not None:
            dispose_engine(app_bad_attached.state.db_engine)


def test_foundation_endpoints_and_openapi(tmp_path: Path) -> None:
    """Verify health, readiness, system info, OpenAPI schema, 404, and 405 Allow header."""
    cfg = _test_config(tmp_path)
    app = create_app(cfg, logger_stream=io.StringIO())

    with TestClient(app) as client:
        h = client.get("/api/v1/health")
        assert h.status_code == 200
        assert h.json() == {"status": "ok", "service": "lighthouse"}
        assert h.headers["X-Request-ID"].startswith("req_")

        r = client.get("/api/v1/health/ready")
        assert r.status_code == 200
        assert r.json() == {
            "status": "ready",
            "checks": {
                "configuration": "ok",
                "workspace": "ok",
                "database": "ok",
                "schema": "ok",
            },
        }

        info = client.get("/api/v1/system/info")
        assert info.status_code == 200
        assert info.json() == {
            "name": "Lighthouse",
            "version": __version__,
            "api_version": "v1",
            "deployment_mode": "test",
            "development_stage": "foundation",
        }
        info_text = info.text
        assert str(tmp_path) not in info_text

        schema_resp = client.get("/openapi.json")
        assert schema_resp.status_code == 200
        paths = schema_resp.json()["paths"]
        assert "/api/v1/health" in paths
        assert "/api/v1/health/ready" in paths
        assert "/api/v1/system/info" in paths

        docs_resp = client.get("/docs")
        assert docs_resp.status_code == 200

        not_found = client.get("/api/v1/does-not-exist")
        assert not_found.status_code == 404
        assert not_found.json()["error"]["code"] == "HTTP_404"
        assert "X-Request-ID" in not_found.headers

        method_not_allowed = client.post("/api/v1/health")
        assert method_not_allowed.status_code == 405
        assert "GET" in method_not_allowed.headers.get("Allow", "")
        assert method_not_allowed.json()["error"]["code"] == "HTTP_405"


def test_error_handlers_and_validation_privacy(tmp_path: Path) -> None:
    """Verify LighthouseError translation, generic 500s, and non-leaking validation errors."""
    log_stream = io.StringIO()
    cfg = _test_config(tmp_path)
    app = create_app(cfg, logger_stream=log_stream)

    class _ProbeBody(BaseModel):
        amount: int

    @app.get("/_test/domain-error")
    def _domain_error() -> None:
        raise ResourceNotFoundError(
            "Dataset was not found.",
            context={"entity_type": "dataset"},
            internal_detail="D:\\Private\\DonorSecrets.csv",
        )

    @app.get("/_test/unexpected")
    def _unexpected() -> None:
        raise RuntimeError("Traceback secret: SYNTHETIC_DONOR_999")

    @app.post("/_test/validate")
    def _validate(body: _ProbeBody) -> dict[str, int]:
        return {"amount": body.amount}

    with TestClient(app, raise_server_exceptions=False) as client:
        d_resp = client.get("/_test/domain-error")
        assert d_resp.status_code == 404
        d_json = d_resp.json()
        assert d_json["error"]["code"] == "RESOURCE_NOT_FOUND"
        assert d_json["error"]["message"] == "Dataset was not found."
        assert "DonorSecrets" not in d_resp.text

        u_resp = client.get("/_test/unexpected")
        assert u_resp.status_code == 500
        u_json = u_resp.json()
        assert u_json["error"]["code"] == "INTERNAL_ERROR"
        assert u_json["error"]["message"] == "An unexpected internal error occurred."
        assert "SYNTHETIC_DONOR_999" not in u_resp.text
        assert "X-Request-ID" in u_resp.headers

        v_resp = client.post(
            "/_test/validate",
            json={
                "amount": "SECRET_DONOR_INPUT",
                "SYNTHETIC_SECRET_KEY": {"NESTED_SECRET": "NESTED_VALUE_987"},
            },
        )
        assert v_resp.status_code == 422
        v_json = v_resp.json()
        assert v_json["error"]["code"] == "VALIDATION_ERROR"
        assert set(v_json["error"]["context"].keys()) == {"error_count", "error_types"}
        assert "SECRET_DONOR_INPUT" not in v_resp.text
        assert "SYNTHETIC_SECRET_KEY" not in v_resp.text
        assert "NESTED_SECRET" not in v_resp.text
        assert "NESTED_VALUE_987" not in v_resp.text


def test_correlation_ids_and_request_logging_privacy(tmp_path: Path) -> None:
    """Verify request ID uniqueness, malformed header rejection, and clean diagnostics."""
    log_stream = io.StringIO()
    cfg = _test_config(tmp_path)
    app = create_app(cfg, logger_stream=log_stream)

    with TestClient(app) as client:
        r1 = client.get("/api/v1/health?token=SECRET_QUERY_VAL")
        r2 = client.get("/api/v1/health")
        assert r1.headers["X-Request-ID"] != r2.headers["X-Request-ID"]

        valid_custom = client.get("/api/v1/health", headers={"X-Request-ID": "trace_ui-01"})
        assert valid_custom.headers["X-Request-ID"].startswith("req_")
        assert valid_custom.headers["X-Request-ID"] != "trace_ui-01"

        malformed = client.get("/api/v1/health", headers={"X-Request-ID": "bad\nINJECTED"})
        assert malformed.headers["X-Request-ID"].startswith("req_")
        assert "INJECTED" not in malformed.headers["X-Request-ID"]

        reserved = client.get("/api/v1/health", headers={"X-Request-ID": "CON"})
        assert reserved.headers["X-Request-ID"].startswith("req_")

    logs = log_stream.getvalue()
    assert "HTTP_REQUEST_COMPLETED" in logs
    assert "/api/v1/health" in logs
    assert "SECRET_QUERY_VAL" not in logs
    assert "INJECTED" not in logs
    assert "trace_ui-01" not in logs


def test_local_host_validation_and_restrictive_cors(tmp_path: Path) -> None:
    """Verify TrustedHostMiddleware blocks unexpected hosts and CORS is disabled by default."""
    cfg_default = _test_config(tmp_path / "def")
    app_default = create_app(cfg_default, logger_stream=io.StringIO())
    with TestClient(app_default) as client:
        ok = client.get("/api/v1/health", headers={"Host": "127.0.0.1:8000"})
        assert ok.status_code == 200

        bad_host = client.get("/api/v1/health", headers={"Host": "evil.example.com"})
        assert bad_host.status_code == 400

        cors_probe = client.get("/api/v1/health", headers={"Origin": "https://evil.example.com"})
        assert "access-control-allow-origin" not in cors_probe.headers

    cfg_cors = _test_config(tmp_path / "cors", cors_origins=("http://localhost:5173",))
    app_cors = create_app(cfg_cors, logger_stream=io.StringIO())
    with TestClient(app_cors) as client_cors:
        allowed = client_cors.get("/api/v1/health", headers={"Origin": "http://localhost:5173"})
        assert allowed.headers.get("access-control-allow-origin") == "http://localhost:5173"
        assert allowed.headers.get("access-control-allow-credentials") is None

        disallowed = client_cors.get("/api/v1/health", headers={"Origin": "http://evil.local:5173"})
        assert "access-control-allow-origin" not in disallowed.headers
