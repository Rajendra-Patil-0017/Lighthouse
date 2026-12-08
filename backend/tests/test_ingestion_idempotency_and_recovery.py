"""Database consistency, idempotency, failure-injection, subprocess-crash, and live HTTP tests."""

from __future__ import annotations

import hashlib
import http.client
import io
import json
import socket
import subprocess
import sys
import threading
import time
import zipfile
from pathlib import Path

import pytest
import uvicorn
from fastapi.testclient import TestClient

from lighthouse_engine.api import create_app
from lighthouse_engine.application.ingestion import (
    FAILURE_BOUNDARIES,
    IngestionRequestSpec,
    execute_ingestion_from_sync_chunks,
)
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.identifiers import DatasetId
from lighthouse_engine.domain.ingestion import validate_source_filename
from lighthouse_engine.infrastructure.database import (
    initialize_database,
    list_dataset_metadata,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import reconcile_workspace_ingestion


def _make_cfg(tmp_path: Path, name: str = "ws") -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
    )


def test_idempotency_replay_conflict_duplicate_and_restart_persistence(tmp_path: Path) -> None:
    """Verify same-key replay, 409 mismatch, failed retry, new-key duplicate, and restart."""
    cfg = _make_cfg(tmp_path)
    payload_a = b"id,amt\n001,10.00\n"
    payload_b = b"id,amt\n001,25.00\n"

    with TestClient(create_app(cfg)) as client:
        tok = client.get(
            "/api/v1/security/mutation-token",
            headers={"X-Lighthouse-Request": "1", "X-Lighthouse-Client": "cli"},
        ).json()["token"]
        base = {
            "Content-Type": "application/octet-stream",
            "X-Lighthouse-Request": "1",
            "X-Lighthouse-Client": "cli",
            "X-Lighthouse-Mutation-Token": tok,
        }

        # Failed precommit (invalid UTF-8) does NOT block subsequent valid upload with SAME key
        r_fail = client.post(
            "/api/v1/datasets/ingest",
            headers={**base, "X-Lighthouse-Filename": "a.csv", "Idempotency-Key": "idem-retry-1"},
            content=b"\xff\xfe",
        )
        assert r_fail.status_code == 422

        r1 = client.post(
            "/api/v1/datasets/ingest",
            headers={**base, "X-Lighthouse-Filename": "a.csv", "Idempotency-Key": "idem-retry-1"},
            content=payload_a,
        )
        assert r1.status_code == 201
        d1 = r1.json()
        assert d1["idempotent_replay"] is False

        # Same key + identical request -> HTTP 200 replay, same IDs
        r2 = client.post(
            "/api/v1/datasets/ingest",
            headers={**base, "X-Lighthouse-Filename": "a.csv", "Idempotency-Key": "idem-retry-1"},
            content=payload_a,
        )
        assert r2.status_code == 200
        d2 = r2.json()
        assert d2["idempotent_replay"] is True
        assert d2["dataset_id"] == d1["dataset_id"]
        assert d2["snapshot_id"] == d1["snapshot_id"]
        assert d2["artifact_id"] == d1["artifact_id"]

        # Same key + different payload -> HTTP 409 conflict
        r_conflict = client.post(
            "/api/v1/datasets/ingest",
            headers={**base, "X-Lighthouse-Filename": "a.csv", "Idempotency-Key": "idem-retry-1"},
            content=payload_b,
        )
        assert r_conflict.status_code == 409

        # Same bytes + new key -> HTTP 201 independent dataset & snapshot
        r_dup = client.post(
            "/api/v1/datasets/ingest",
            headers={**base, "X-Lighthouse-Filename": "a.csv", "Idempotency-Key": "idem-retry-2"},
            content=payload_a,
        )
        assert r_dup.status_code == 201
        assert r_dup.json()["dataset_id"] != d1["dataset_id"]
        assert r_dup.json()["snapshot_id"] != d1["snapshot_id"]

    # Simulate application restart against same DB & retry idem-retry-1
    with TestClient(create_app(cfg)) as client2:
        tok2 = client2.get(
            "/api/v1/security/mutation-token",
            headers={"X-Lighthouse-Request": "1", "X-Lighthouse-Client": "cli"},
        ).json()["token"]
        r_after_restart = client2.post(
            "/api/v1/datasets/ingest",
            headers={
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Request": "1",
                "X-Lighthouse-Client": "cli",
                "X-Lighthouse-Mutation-Token": tok2,
                "X-Lighthouse-Filename": "a.csv",
                "Idempotency-Key": "idem-retry-1",
            },
            content=payload_a,
        )
        assert r_after_restart.status_code == 200
        assert r_after_restart.json()["snapshot_id"] == d1["snapshot_id"]


@pytest.mark.parametrize("boundary", FAILURE_BOUNDARIES)
def test_failure_injection_across_all_8_boundaries_and_reconciliation(
    tmp_path: Path, boundary: str
) -> None:
    """Verify fault injection at every boundary preserves consistency and recovers cleanly."""
    cfg = _make_cfg(tmp_path, f"ws_{boundary}")
    cfg.initialize_workspace()
    _, session_factory = initialize_database(cfg)

    class InjectedFault(RuntimeError):
        pass

    def _fault(stage_name: str) -> None:
        if stage_name == boundary:
            raise InjectedFault(f"fault at {stage_name}")

    spec = IngestionRequestSpec(
        validated_file=validate_source_filename("fault_test.csv"),
        dataset_name="fault_test",
        idempotency_key=f"idem-fault-{boundary}",
    )
    payload = b"id,amt\n001,10.00\n"

    with pytest.raises(InjectedFault):
        execute_ingestion_from_sync_chunks(
            cfg,
            session_factory,
            spec=spec,
            chunks=[payload],
            fault_hook=_fault,
        )

    is_post_commit = boundary in {"after_commit_before_cleanup", "after_commit_before_response"}
    report = reconcile_workspace_ingestion(cfg, session_factory)
    assert report.storage_healthy is True

    # Verify idempotent retry outcome: uncommitted -> commits new; committed -> replays cleanly
    receipt = execute_ingestion_from_sync_chunks(
        cfg,
        session_factory,
        spec=spec,
        chunks=[payload],
    )
    assert receipt.idempotent_replay is is_post_commit
    assert receipt.sha256_hex == hashlib.sha256(payload).hexdigest()

    # Verify repeated reconciliation is strictly idempotent
    report2 = reconcile_workspace_ingestion(cfg, session_factory)
    assert report2.cleaned_staging_dirs == 0
    assert report2.cleaned_uncommitted_artifacts == 0
    assert report2.storage_healthy is True


@pytest.mark.parametrize(
    "crash_boundary",
    [
        "during_streaming",
        "after_finalization_before_commit",
        "after_commit_before_cleanup",
    ],
)
def test_real_abrupt_subprocess_crash_recovery_preserves_unrelated_files(
    tmp_path: Path, crash_boundary: str
) -> None:
    """Spawn a real child process calling os._exit(99) at precommit/postcommit boundaries."""
    cfg = _make_cfg(tmp_path, f"crash_{crash_boundary}")
    cfg.initialize_workspace()

    # Unrelated files must NEVER be deleted or altered by recovery
    unrelated_snap = cfg.layout.snapshots_dir / "unrelated_note.txt"
    unrelated_snap.write_text("keep-me-intact", encoding="utf-8")
    unrelated_stage = cfg.layout.staging_dir / "manual_keep.txt"
    unrelated_stage.write_text("do-not-delete", encoding="utf-8")

    child_code = f"""
import os
from pathlib import Path
from lighthouse_engine.application.ingestion import (
    IngestionRequestSpec,
    execute_ingestion_from_sync_chunks,
)
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.ingestion import validate_source_filename
from lighthouse_engine.infrastructure.database import initialize_database

cfg = AppConfig.from_env(workspace_override=Path({str(cfg.workspace_root)!r}), environment="test")
_, sf = initialize_database(cfg)

def _crash(b):
    if b == {crash_boundary!r}:
        os._exit(99)

execute_ingestion_from_sync_chunks(
    cfg,
    sf,
    spec=IngestionRequestSpec(
        validated_file=validate_source_filename("crash.csv"),
        dataset_name="crash",
        idempotency_key="idem-crash-subproc-1",
    ),
    chunks=[b"id,amt\\n001,15.50\\n"],
    fault_hook=_crash,
)
"""
    proc = subprocess.run(  # noqa: S603
        [sys.executable, "-c", child_code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 99

    # Fresh app startup runs reconcile_workspace_ingestion automatically
    with TestClient(create_app(cfg)) as client:
        ready = client.get("/api/v1/health/ready")
        assert ready.status_code == 200
        assert ready.json()["status"] == "ready"

        assert unrelated_snap.read_text(encoding="utf-8") == "keep-me-intact"
        assert unrelated_stage.read_text(encoding="utf-8") == "do-not-delete"
        assert [p for p in cfg.layout.staging_dir.iterdir() if p.name.startswith("ingest_")] == []

        tok = client.get(
            "/api/v1/security/mutation-token",
            headers={"X-Lighthouse-Request": "1", "X-Lighthouse-Client": "cli"},
        ).json()["token"]
        retry = client.post(
            "/api/v1/datasets/ingest",
            headers={
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Request": "1",
                "X-Lighthouse-Client": "cli",
                "X-Lighthouse-Mutation-Token": tok,
                "X-Lighthouse-Filename": "crash.csv",
                "Idempotency-Key": "idem-crash-subproc-1",
            },
            content=b"id,amt\n001,15.50\n",
        )
        if crash_boundary == "after_commit_before_cleanup":
            assert retry.status_code == 200
            assert retry.json()["idempotent_replay"] is True
        else:
            assert retry.status_code == 201
            assert retry.json()["idempotent_replay"] is False


def test_corrupt_or_missing_committed_artifact_triggers_non_ready_503(tmp_path: Path) -> None:
    """Corruption or deletion of committed snapshot surfaces in readiness without silent removal."""
    cfg = _make_cfg(tmp_path)
    with TestClient(create_app(cfg)) as client:
        tok = client.get(
            "/api/v1/security/mutation-token",
            headers={"X-Lighthouse-Request": "1", "X-Lighthouse-Client": "cli"},
        ).json()["token"]
        r = client.post(
            "/api/v1/datasets/ingest",
            headers={
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Request": "1",
                "X-Lighthouse-Client": "cli",
                "X-Lighthouse-Mutation-Token": tok,
                "X-Lighthouse-Filename": "committed.csv",
                "Idempotency-Key": "idem-corrupt-check-1",
            },
            content=b"col\nvalue123\n",
        )
        assert r.status_code == 201
        data = r.json()

    artifact_path = cfg.layout.snapshots_dir / data["dataset_id"] / f"{data['artifact_id']}.csv"
    # Tamper same-length byte content on disk -> startup reconciliation detects SHA-256 mismatch
    artifact_path.write_bytes(b"col\nTAMPERED\n")

    with TestClient(create_app(cfg)) as client_restarted:
        ready = client_restarted.get("/api/v1/health/ready")
        assert ready.status_code == 503
        assert ready.json()["checks"]["workspace"] == "error"
        # Tampered evidence file & DB metadata remain preserved for inspection
        assert artifact_path.exists()
        assert client_restarted.app.state.last_reconciliation.integrity_failures == (
            data["artifact_id"],
        )


def _build_tiny_xlsx_bytes() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "[Content_Types].xml",
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            b'<Default Extension="rels" ContentType='
            b'"application/vnd.openxmlformats-package.relationships+xml"/>'
            b'<Default Extension="xml" ContentType="application/xml"/>'
            b'<Override PartName="/xl/workbook.xml" ContentType='
            b'"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
            b'<Override PartName="/xl/worksheets/sheet1.xml" ContentType='
            b'"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            b"</Types>",
        )
        zf.writestr(
            "_rels/.rels",
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            b'<Relationship Id="rId1" Type='
            b'"http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument"'
            b' Target="xl/workbook.xml"/></Relationships>',
        )
        zf.writestr(
            "xl/workbook.xml",
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheets>'
            b'<sheet name="S1" sheetId="1" r:id="rId1" xmlns:r='
            b'"http://schemas.openxmlformats.org/officeDocument/2006/relationships"/>'
            b"</sheets></workbook>",
        )
        zf.writestr(
            "xl/_rels/workbook.xml.rels",
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            b'<Relationship Id="rId1" Type='
            b'"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet"'
            b' Target="worksheets/sheet1.xml"/></Relationships>',
        )
        zf.writestr(
            "xl/worksheets/sheet1.xml",
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            b"<sheetData/></worksheet>",
        )
    return buf.getvalue()


def test_live_uvicorn_http_streaming_without_content_length_and_db_match(tmp_path: Path) -> None:
    """Start a real loopback Uvicorn TCP server and verify chunked HTTP ingestion end-to-end."""

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()

    cfg = _make_cfg(tmp_path)
    app = create_app(cfg)
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning", access_log=False)
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()

    try:
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and not server.started:
            time.sleep(0.05)
        assert server.started

        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5.0)
        conn.request("GET", "/api/v1/health")
        health_resp = conn.getresponse()
        health_resp.read()
        assert health_resp.status == 200

        conn.request(
            "GET",
            "/api/v1/security/mutation-token",
            headers={"X-Lighthouse-Request": "1", "Origin": "http://127.0.0.1:5173"},
        )
        tok_resp = conn.getresponse()
        assert tok_resp.status == 200
        token = json.loads(tok_resp.read().decode("utf-8"))["token"]

        # Real HTTP Transfer-Encoding: chunked upload (NO Content-Length header)
        xlsx_bytes = _build_tiny_xlsx_bytes()
        conn.putrequest("POST", "/api/v1/datasets/ingest")
        conn.putheader("Origin", "http://127.0.0.1:5173")
        conn.putheader("Content-Type", "application/octet-stream")
        conn.putheader("Transfer-Encoding", "chunked")
        conn.putheader("X-Lighthouse-Request", "1")
        conn.putheader("X-Lighthouse-Mutation-Token", token)
        conn.putheader("X-Lighthouse-Filename", "live_chunked.xlsx")
        conn.putheader("Idempotency-Key", "idem-live-chunked-001")
        conn.endheaders()

        half = len(xlsx_bytes) // 2
        for part in (xlsx_bytes[:half], xlsx_bytes[half:]):
            conn.send(f"{len(part):x}\r\n".encode("ascii") + part + b"\r\n")
        conn.send(b"0\r\n\r\n")

        ingest_resp = conn.getresponse()
        resp_body = json.loads(ingest_resp.read().decode("utf-8"))
        assert ingest_resp.status == 201
        assert resp_body["source_format"] == "xlsx"
        assert resp_body["byte_size"] == len(xlsx_bytes)
        assert resp_body["sha256_hex"] == hashlib.sha256(xlsx_bytes).hexdigest()
        conn.close()
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)

    # Confirm persisted SQLite metadata matches stored file on disk
    _, sf = initialize_database(cfg)
    with sf() as session:
        bundle = list_dataset_metadata(session, DatasetId(resp_body["dataset_id"]))
    assert bundle is not None
    assert len(bundle.snapshots) == 1
    assert bundle.snapshots[0].sha256_hex == hashlib.sha256(xlsx_bytes).hexdigest()
