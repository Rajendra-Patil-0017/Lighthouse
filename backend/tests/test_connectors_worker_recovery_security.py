"""Security, isolated worker, recovery, migration, and HTTP contract tests for Part 2.2."""

from __future__ import annotations

import asyncio
import errno
import hashlib
import io
import json
import os
import sqlite3
import subprocess
import sys
import zipfile
from pathlib import Path

import polars as pl
import pytest
from alembic import command
from fastapi.testclient import TestClient
from sqlalchemy import inspect, select, text
from sqlalchemy.exc import IntegrityError

from lighthouse_engine.api import create_app
from lighthouse_engine.application.connectors import (
    MATERIALIZATION_FAILURE_BOUNDARIES,
    discover_snapshot_connector_info,
    execute_materialization_async,
    execute_materialization_sync,
)
from lighthouse_engine.config import AppConfig, ConnectorResourcePolicy
from lighthouse_engine.domain.connectors import (
    CANONICAL_REPRESENTATION_VERSION,
    CONNECTOR_VERSION,
    ConnectorConfig,
)
from lighthouse_engine.domain.identifiers import SnapshotId
from lighthouse_engine.errors import (
    ConnectorSelectionRequiredError,
    WorkerFailedError,
    WorkerTimeoutError,
)
from lighthouse_engine.infrastructure.connectors import run_isolated_connector_worker
from lighthouse_engine.infrastructure.database import (
    build_alembic_config,
    create_sqlite_engine,
    dispose_engine,
    get_database_path,
    get_expected_head_revision,
    initialize_database,
)
from lighthouse_engine.infrastructure.database.models import (
    ArtifactORM,
    ConnectorMaterializationORM,
    SourceSnapshotORM,
)
from lighthouse_engine.infrastructure.storage.artifacts import ArtifactCategory
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    WorkspaceIngestionLock,
    reconcile_workspace_ingestion,
)


def _cfg(
    tmp_path: Path,
    name: str = "ws",
    *,
    connector_policy: ConnectorResourcePolicy | None = None,
) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        trusted_origins=("http://127.0.0.1:5173",),
        connector_policy=connector_policy,
    )


def _token(client: TestClient) -> str:
    resp = client.get(
        "/api/v1/security/mutation-token",
        headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
    )
    assert resp.status_code == 200
    return str(resp.json()["token"])


def _ingest(
    client: TestClient,
    *,
    token: str,
    filename: str,
    data: bytes,
    idem_key: str,
    dataset_name: str = "ds",
) -> dict[str, object]:
    resp = client.post(
        "/api/v1/datasets/ingest",
        content=data,
        headers={
            "Origin": "http://127.0.0.1:5173",
            "X-Lighthouse-Request": "1",
            "X-Lighthouse-Mutation-Token": token,
            "Content-Type": "application/octet-stream",
            "X-Lighthouse-Filename": filename,
            "X-Lighthouse-Dataset-Name": dataset_name,
            "Idempotency-Key": idem_key,
        },
    )
    assert resp.status_code in {200, 201}, resp.text
    return dict(resp.json())


def _make_xlsx_bytes(sheets: list[tuple[str, bytes]]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "_rels/.rels",
            b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            b'<Relationship Id="rId1" '
            b'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/'
            b'officeDocument" Target="xl/workbook.xml"/>'
            b"</Relationships>",
        )
        sheet_tags = []
        rel_tags = []
        ct_tags = []
        for idx, (name, xml_data) in enumerate(sheets, start=1):
            part = f"xl/worksheets/sheet{idx}.xml"
            zf.writestr(part, xml_data)
            sheet_tags.append(
                f'<sheet name="{name}" sheetId="{idx}" state="visible" r:id="rId{idx}"/>'
            )
            rel_tags.append(
                f'<Relationship Id="rId{idx}" '
                'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/'
                f'worksheet" Target="worksheets/sheet{idx}.xml"/>'
            )
            ct_tags.append(
                f'<Override PartName="/{part}" ContentType='
                '"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            )
        zf.writestr(
            "xl/workbook.xml",
            (
                '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
                '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
                'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
                f"<sheets>{''.join(sheet_tags)}</sheets></workbook>"
            ).encode(),
        )
        zf.writestr(
            "xl/_rels/workbook.xml.rels",
            (
                '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
                '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                f"{''.join(rel_tags)}</Relationships>"
            ).encode(),
        )
        zf.writestr(
            "[Content_Types].xml",
            (
                '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
                '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
                '<Default Extension="rels" '
                'ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
                '<Default Extension="xml" ContentType="application/xml"/>'
                '<Override PartName="/xl/workbook.xml" ContentType='
                '"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
                f"{''.join(ct_tags)}</Types>"
            ).encode(),
        )
    return buf.getvalue()


def _pid_is_alive(pid: int) -> bool:
    if sys.platform == "win32":
        import ctypes

        handle = ctypes.windll.kernel32.OpenProcess(0x1000, False, pid)
        if not handle:
            return False
        try:
            exit_code = ctypes.c_ulong()
            ctypes.windll.kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code))
            return int(exit_code.value) == 259
        finally:
            ctypes.windll.kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def test_verified_source_access_and_preserves_original_source_bytes(tmp_path: Path) -> None:
    """Verify source SHA-256 tamper checks, missing/invalid snapshot errors, and immutability."""
    cfg = _cfg(tmp_path, "src_integrity")
    raw_csv = b"id,code,amt\n001,A10,12.3400\n002,B20,0.50\n"
    expected_sha = hashlib.sha256(raw_csv).hexdigest()

    with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
        tok = _token(client)
        ing = _ingest(
            client,
            token=tok,
            filename="ledger.csv",
            data=raw_csv,
            idem_key="idem-src-1",
            dataset_name="Ledger",
        )
        snap_id = str(ing["snapshot_id"])

        # Bad identifier and missing snapshot
        bad_info = client.get("/api/v1/source-snapshots/bad$id/connector-info")
        assert bad_info.status_code == 400
        missing_info = client.get("/api/v1/source-snapshots/snap_0000000000000000/connector-info")
        assert missing_info.status_code == 404

        # Valid materialization leaves original source bytes untouched
        mat_resp = client.post(
            f"/api/v1/source-snapshots/{snap_id}/materialize",
            json={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
            headers={
                "Origin": "http://127.0.0.1:5173",
                "X-Lighthouse-Request": "1",
                "X-Lighthouse-Mutation-Token": tok,
            },
        )
        assert mat_resp.status_code == 201, mat_resp.text

        sf = client.app.state.session_factory  # type: ignore[attr-defined]
        with sf() as sess:
            snap = sess.get(SourceSnapshotORM, snap_id)
            assert snap is not None
            src_art = sess.get(ArtifactORM, snap.source_artifact_id)
            assert src_art is not None
            src_path = cfg.layout.root / src_art.relative_path
            assert hashlib.sha256(src_path.read_bytes()).hexdigest() == expected_sha

            # Tamper same-size byte in source snapshot -> discovery and materialize reject with 422
            tampered = b"id,code,amt\n999,A10,12.3400\n002,B20,0.50\n"
            assert len(tampered) == len(raw_csv)
            src_path.write_bytes(tampered)

        disc_tamper = client.get(f"/api/v1/source-snapshots/{snap_id}/connector-info")
        assert disc_tamper.status_code == 422
        assert disc_tamper.json()["error"]["code"] == "DATA_INTEGRITY"

        mat_tamper = client.post(
            f"/api/v1/source-snapshots/{snap_id}/materialize",
            json={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
            headers={
                "Origin": "http://127.0.0.1:5173",
                "X-Lighthouse-Request": "1",
                "X-Lighthouse-Mutation-Token": tok,
            },
        )
        assert mat_tamper.status_code == 422
        assert mat_tamper.json()["error"]["code"] == "DATA_INTEGRITY"


def test_worker_timeout_kill_cancellation_and_corrupt_ipc(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify subprocess timeout kill, cancellation lock release, and corrupt IPC handling."""
    cfg = _cfg(
        tmp_path,
        "worker_ctrl",
        connector_policy=ConnectorResourcePolicy(worker_deadline_seconds=0.35),
    )
    cfg.initialize_workspace()
    engine, sf = initialize_database(cfg)
    try:
        helper_dir = tmp_path / "mods"
        helper_dir.mkdir()
        (helper_dir / "slow_worker.py").write_text(
            "import time\nif __name__ == '__main__':\n    time.sleep(30)\n",
            encoding="utf-8",
        )
        (helper_dir / "corrupt_worker.py").write_text(
            "import sys\nfrom pathlib import Path\n"
            "Path(sys.argv[2]).write_text('{bad json', encoding='utf-8')\n"
            "raise SystemExit(0)\n",
            encoding="utf-8",
        )
        monkeypatch.syspath_prepend(str(helper_dir))
        orig_pypath = os.environ.get("PYTHONPATH", "")
        monkeypatch.setenv(
            "PYTHONPATH",
            f"{helper_dir}{os.pathsep}{orig_pypath}" if orig_pypath else str(helper_dir),
        )

        src = tmp_path / "sample.csv"
        src.write_bytes(b"a,b\n1,2\n")
        st1 = cfg.layout.staging_dir / "mat_timeout_probe"
        st1.mkdir(parents=True)
        pids: list[int] = []

        with pytest.raises(WorkerTimeoutError):
            run_isolated_connector_worker(
                input_path=src,
                staging_dir=st1,
                target_parquet_path=st1 / "out.parquet",
                connector_config=ConnectorConfig(source_format="csv"),
                ingestion_policy=cfg.ingestion_policy,
                connector_policy=cfg.connector_policy,
                worker_module="slow_worker",
                active_pids=pids,
            )
        assert len(pids) == 1
        assert not _pid_is_alive(pids[0])

        st2 = cfg.layout.staging_dir / "mat_corrupt_probe"
        st2.mkdir(parents=True)
        with pytest.raises(WorkerFailedError):
            run_isolated_connector_worker(
                input_path=src,
                staging_dir=st2,
                target_parquet_path=st2 / "out.parquet",
                connector_config=ConnectorConfig(source_format="csv"),
                ingestion_policy=cfg.ingestion_policy,
                connector_policy=ConnectorResourcePolicy(worker_deadline_seconds=5.0),
                worker_module="corrupt_worker",
            )

        # Verify async task cancellation keeps workspace lock until worker stops, then frees it
        with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
            tok = _token(client)
            ing = _ingest(
                client,
                token=tok,
                filename="real.csv",
                data=b"id,val\n001,x\n",
                idem_key="idem-cancel-1",
            )
            snap_id = SnapshotId(str(ing["snapshot_id"]))

        # Patch worker_runner target to sleep inside async run while cancelled mid-flight
        slow_pids: list[int] = []
        orig_runner = run_isolated_connector_worker

        def _slow_proxy(**kwargs: object) -> object:
            kwargs["worker_module"] = "slow_worker"
            kwargs["active_pids"] = slow_pids
            return orig_runner(**kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(
            "lighthouse_engine.application.connectors.run_isolated_connector_worker",
            _slow_proxy,
        )

        async def _run_and_cancel() -> None:
            task = asyncio.create_task(
                execute_materialization_async(
                    cfg,
                    sf,
                    snapshot_id=snap_id,
                    connector_config=ConnectorConfig(source_format="csv"),
                )
            )
            while not slow_pids:
                await asyncio.sleep(0.02)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        asyncio.run(_run_and_cancel())
        assert len(slow_pids) == 1
        assert not _pid_is_alive(slow_pids[0])
        assert not (cfg.layout.root / "metadata" / "ingestion.lock").exists()
    finally:
        dispose_engine(engine)


def test_materialization_reuse_corruption_fallback_and_lock_exclusivity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify reuse (201->200), corrupt derived detection, copy fallback, and busy lock (409)."""
    cfg = _cfg(tmp_path, "reuse_fallback")
    with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
        tok = _token(client)
        ing = _ingest(
            client,
            token=tok,
            filename="items.csv",
            data=b"sku,qty\n001,10\n002,20\n",
            idem_key="idem-reuse-1",
        )
        snap_id = str(ing["snapshot_id"])

        # GET /connector-info is strictly read-only
        sf = client.app.state.session_factory  # type: ignore[attr-defined]
        info_resp = client.get(f"/api/v1/source-snapshots/{snap_id}/connector-info")
        assert info_resp.status_code == 200
        with sf() as sess:
            assert sess.scalars(select(ConnectorMaterializationORM)).all() == []

        # 1st materialization via O_CREAT|O_EXCL copy fallback (hardlink disabled with EXDEV)
        def _fail_link(*_args: object, **_kwargs: object) -> None:
            raise OSError(errno.EXDEV, "Simulated cross-device link")

        monkeypatch.setattr(os, "link", _fail_link)
        headers = {
            "Origin": "http://127.0.0.1:5173",
            "X-Lighthouse-Request": "1",
            "X-Lighthouse-Mutation-Token": tok,
        }
        r1 = client.post(
            f"/api/v1/source-snapshots/{snap_id}/materialize",
            json={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
            headers=headers,
        )
        assert r1.status_code == 201, r1.text
        d1 = r1.json()
        assert d1["reused"] is False
        assert d1["row_count"] == 2

        # 2nd identical request -> 200 reused
        r2 = client.post(
            f"/api/v1/source-snapshots/{snap_id}/materialize",
            json={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
            headers=headers,
        )
        assert r2.status_code == 200, r2.text
        d2 = r2.json()
        assert d2["reused"] is True
        assert d2["materialization_id"] == d1["materialization_id"]
        assert d2["derived_artifact_id"] == d1["derived_artifact_id"]

        # Verify Parquet contents on disk
        with sf() as sess:
            derived_art = sess.get(ArtifactORM, d1["derived_artifact_id"])
            assert derived_art is not None
            assert derived_art.category == str(ArtifactCategory.CANONICAL_DATASET)
            pq_path = cfg.layout.root / derived_art.relative_path
            df = pl.read_parquet(pq_path)
            assert df.rows() == [("001", "10"), ("002", "20")]

        # Busy lock rejects both GET /connector-info and POST /materialize with 409
        openapi_responses = client.app.openapi()["paths"][  # type: ignore[attr-defined]
            "/api/v1/source-snapshots/{snapshot_id}/connector-info"
        ]["get"]["responses"]
        assert "409" in openapi_responses

        lock = WorkspaceIngestionLock(
            cfg.layout,
            operation_id="busy_op",
            idempotency_key=None,
            conflict_on_same_key=False,
        )
        lock.acquire()
        try:
            b1 = client.get(f"/api/v1/source-snapshots/{snap_id}/connector-info")
            b2 = client.post(
                f"/api/v1/source-snapshots/{snap_id}/materialize",
                json={"source_format": "csv"},
                headers=headers,
            )
            assert b1.status_code == 409 and b1.json()["error"]["code"] == "CONNECTOR_BUSY"
            assert b2.status_code == 409 and b2.json()["error"]["code"] == "CONNECTOR_BUSY"
        finally:
            lock.release()

        # Mutate same-size bytes in committed derived Parquet -> reuse fails 422 DATA_INTEGRITY
        raw_pq = pq_path.read_bytes()
        pq_path.write_bytes(raw_pq[:-4] + b"\x00\xff\x00\xff")
        r_corrupt = client.post(
            f"/api/v1/source-snapshots/{snap_id}/materialize",
            json={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
            headers=headers,
        )
        assert r_corrupt.status_code == 422
        assert r_corrupt.json()["error"]["code"] == "DATA_INTEGRITY"

        # Truncated/missing derived Parquet causes /health/ready to return 503
        pq_path.unlink()
        ready = client.get("/api/v1/health/ready")
        assert ready.status_code == 503
        assert ready.json()["status"] == "not_ready"


@pytest.mark.parametrize("boundary", MATERIALIZATION_FAILURE_BOUNDARIES)
def test_materialization_failure_boundaries_and_reconciliation(
    tmp_path: Path, boundary: str
) -> None:
    """Inject faults across all 8 boundaries and verify idempotent reconciliation."""
    cfg = _cfg(tmp_path, f"fb_{boundary}")
    with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
        tok = _token(client)
        ing = _ingest(
            client,
            token=tok,
            filename="fb.csv",
            data=b"id,v\n001,alpha\n002,beta\n",
            idem_key=f"idem-fb-{boundary}",
        )
        snap_id = SnapshotId(str(ing["snapshot_id"]))
        sf = client.app.state.session_factory  # type: ignore[attr-defined]

        def _fault(cur: str) -> None:
            if cur == boundary:
                raise RuntimeError(f"injected failure at {boundary}")

        with pytest.raises(RuntimeError):
            execute_materialization_sync(
                cfg,
                sf,
                snapshot_id=snap_id,
                connector_config=ConnectorConfig(source_format="csv"),
                fault_hook=_fault,
            )

        report = reconcile_workspace_ingestion(cfg, sf)
        assert report.storage_healthy is True

        is_post_commit = boundary in {"after_commit_before_cleanup", "after_commit_before_response"}
        receipt = execute_materialization_sync(
            cfg,
            sf,
            snapshot_id=snap_id,
            connector_config=ConnectorConfig(source_format="csv"),
        )
        assert receipt.reused is is_post_commit
        assert receipt.row_count == 2


@pytest.mark.parametrize(
    "crash_boundary",
    [
        "after_verified_input_copy",
        "during_worker_running",
        "after_publication_before_commit",
        "after_commit_before_cleanup",
    ],
)
def test_real_abrupt_subprocess_crash_recovery_preserves_unrelated_files(
    tmp_path: Path, crash_boundary: str
) -> None:
    """Run real subprocess calling os._exit(99) mid-materialization and verify reconciliation."""
    cfg = _cfg(tmp_path, f"mat_crash_{crash_boundary}")
    with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
        tok = _token(client)
        ing = _ingest(
            client,
            token=tok,
            filename="crash_m.csv",
            data=b"id,val\n001,ten\n002,twenty\n",
            idem_key="idem-mat-crash-1",
        )
        snap_id = str(ing["snapshot_id"])

    keep_out = cfg.layout.outputs_dir / "keep_unrelated.txt"
    keep_out.write_text("preserve-unrelated-output", encoding="utf-8")

    child = f"""
import os
from pathlib import Path
from lighthouse_engine.application.connectors import execute_materialization_sync
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.connectors import ConnectorConfig
from lighthouse_engine.domain.identifiers import SnapshotId
from lighthouse_engine.infrastructure.database import initialize_database

cfg = AppConfig.from_env(workspace_override=Path({str(cfg.workspace_root)!r}), environment="test")
_, sf = initialize_database(cfg)

def _crash(b):
    if b == {crash_boundary!r}:
        os._exit(99)

execute_materialization_sync(
    cfg,
    sf,
    snapshot_id=SnapshotId({snap_id!r}),
    connector_config=ConnectorConfig(source_format="csv"),
    fault_hook=_crash,
)
"""
    proc = subprocess.run(  # noqa: S603
        [sys.executable, "-c", child],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 99

    with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
        assert client.get("/api/v1/health/ready").status_code == 200
        assert keep_out.read_text(encoding="utf-8") == "preserve-unrelated-output"
        assert [p for p in cfg.layout.staging_dir.iterdir() if p.name.startswith("mat_")] == []

        tok = _token(client)
        r = client.post(
            f"/api/v1/source-snapshots/{snap_id}/materialize",
            json={"source_format": "csv"},
            headers={
                "Origin": "http://127.0.0.1:5173",
                "X-Lighthouse-Request": "1",
                "X-Lighthouse-Mutation-Token": tok,
            },
        )
        expected_code = 200 if crash_boundary == "after_commit_before_cleanup" else 201
        assert r.status_code == expected_code, r.text


def test_reconciliation_preserves_and_flags_active_worker_lock(tmp_path: Path) -> None:
    """Ensure startup reconciliation never deletes a staging dir with an active .worker.lock."""
    cfg = _cfg(tmp_path, "active_worker_guard")
    cfg.initialize_workspace()
    engine, sf = initialize_database(cfg)
    try:
        active_stage = cfg.layout.staging_dir / "mat_live_worker_01"
        active_stage.mkdir(parents=True)
        marker = active_stage / "worker_in_progress.tmp"
        marker.write_bytes(b"active")

        from lighthouse_engine.infrastructure.connectors.worker_runner import (
            _acquire_worker_lock,
            _release_worker_lock,
        )

        lock_handle = _acquire_worker_lock(active_stage)
        try:
            report_while_active = reconcile_workspace_ingestion(cfg, sf)
            assert report_while_active.storage_healthy is False
            assert "active_worker:mat_live_worker_01" in report_while_active.integrity_failures
            assert active_stage.is_dir() and marker.is_file()
        finally:
            _release_worker_lock(lock_handle)

        report_after_exit = reconcile_workspace_ingestion(cfg, sf)
        assert report_after_exit.storage_healthy is True
        assert report_after_exit.cleaned_staging_dirs == 1
        assert not active_stage.exists()
    finally:
        dispose_engine(engine)


def test_alembic_8b3c1e9f4a12_populated_roundtrip_and_privacy(tmp_path: Path) -> None:
    """Verify populated DB upgrade/downgrade for the current head, unique index, and privacy."""
    cfg = _cfg(tmp_path, "mig_pop")
    cfg.initialize_workspace()
    db_path = get_database_path(cfg)
    alembic_cfg = build_alembic_config(db_path)

    command.upgrade(alembic_cfg, "2a4f9d7c1b08")
    with sqlite3.connect(db_path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(
            "INSERT INTO datasets (id, name, created_at_utc, updated_at_utc) VALUES (?, ?, ?, ?)",
            ("ds_01", "Populated", "2026-12-09T00:00:00Z", "2026-12-09T00:00:00Z"),
        )
        conn.execute(
            "INSERT INTO artifacts (id, dataset_id, category, relative_path, sha256_hex, "
            "byte_size, created_at_utc) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                "art_01",
                "ds_01",
                "source_snapshot",
                "snapshots/ds_01/a.csv",
                "a" * 64,
                12,
                "2026-12-09T00:00:00Z",
            ),
        )
        conn.execute(
            "INSERT INTO source_snapshots (id, dataset_id, source_artifact_id, original_filename, "
            "source_format, sha256_hex, byte_size, created_at_utc) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            ("snap_01", "ds_01", "art_01", "a.csv", "csv", "a" * 64, 12, "2026-12-09T00:00:00Z"),
        )
        conn.execute(
            "INSERT INTO ingestion_records (id, idempotency_key, request_fingerprint, "
            "operation_scope, dataset_id, snapshot_id, artifact_id, dataset_name, "
            "original_filename, source_format, sha256_hex, byte_size, created_at_utc) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "ing_01",
                "idem-pop-1",
                "c" * 64,
                "create_dataset",
                "ds_01",
                "snap_01",
                "art_01",
                "Populated",
                "a.csv",
                "csv",
                "a" * 64,
                12,
                "2026-12-09T00:00:00Z",
            ),
        )
        conn.commit()

    command.upgrade(alembic_cfg, "head")
    assert get_expected_head_revision(db_path) == "g4b5c6d7e8f9"

    eng = create_sqlite_engine(db_path)
    try:
        assert "connector_materializations" in set(inspect(eng).get_table_names())
        with eng.begin() as conn:
            assert conn.exec_driver_sql("PRAGMA foreign_keys").scalar() == 1
            assert conn.exec_driver_sql("PRAGMA foreign_key_check").fetchall() == []
            # Preserved existing records remain intact
            assert (
                conn.execute(text("SELECT id FROM datasets WHERE id = 'ds_01'")).scalar() == "ds_01"
            )
            assert (
                conn.execute(text("SELECT id FROM source_snapshots WHERE id = 'snap_01'")).scalar()
                == "snap_01"
            )
            assert (
                conn.execute(text("SELECT id FROM ingestion_records WHERE id = 'ing_01'")).scalar()
                == "ing_01"
            )
            assert (
                conn.execute(text("SELECT id FROM artifacts WHERE id = 'art_01'")).scalar()
                == "art_01"
            )
            # Duplicate succeeded rows for same identity must be blocked by partial unique index
            conn.execute(
                text(
                    "INSERT INTO artifacts (id, dataset_id, category, relative_path, sha256_hex, "
                    "byte_size, created_at_utc) VALUES ('art_d1', 'ds_01', 'canonical_dataset', "
                    "'outputs/ds_01/canonical/art_d1.parquet', :sha, 42, '2026-12-09T00:00:00Z')"
                ),
                {"sha": "d" * 64},
            )
            conn.execute(
                text(
                    "INSERT INTO connector_materializations (id, dataset_id, "
                    "source_snapshot_id, source_artifact_id, source_sha256_hex, "
                    "derived_artifact_id, derived_sha256_hex, derived_byte_size, "
                    "connector_version, canonical_version, source_format, config_fingerprint, "
                    "config_json, diagnostics_json, row_count, column_count, status, "
                    "error_code, created_at_utc, completed_at_utc) VALUES "
                    "('mat_s1', 'ds_01', 'snap_01', 'art_01', :sha, 'art_d1', :dsha, 42, "
                    ":cv, :canv, 'csv', :cfp, '{}', '{}', 1, 1, 'succeeded', NULL, "
                    "'2026-12-09T00:00:00Z', '2026-12-09T00:00:00Z')"
                ),
                {
                    "sha": "a" * 64,
                    "dsha": "d" * 64,
                    "cv": CONNECTOR_VERSION,
                    "canv": CANONICAL_REPRESENTATION_VERSION,
                    "cfp": "b" * 64,
                },
            )
            with pytest.raises(IntegrityError), conn.begin_nested():
                conn.execute(
                    text(
                        "INSERT INTO connector_materializations (id, dataset_id, "
                        "source_snapshot_id, source_artifact_id, source_sha256_hex, "
                        "derived_artifact_id, derived_sha256_hex, derived_byte_size, "
                        "connector_version, canonical_version, source_format, config_fingerprint, "
                        "config_json, diagnostics_json, row_count, column_count, status, "
                        "error_code, created_at_utc, completed_at_utc) VALUES "
                        "('mat_s2', 'ds_01', 'snap_01', 'art_01', :sha, 'art_d1', :dsha, 42, "
                        ":cv, :canv, 'csv', :cfp, '{}', '{}', 1, 1, 'succeeded', NULL, "
                        "'2026-12-09T00:00:00Z', '2026-12-09T00:00:00Z')"
                    ),
                    {
                        "sha": "a" * 64,
                        "dsha": "d" * 64,
                        "cv": CONNECTOR_VERSION,
                        "canv": CANONICAL_REPRESENTATION_VERSION,
                        "cfp": "b" * 64,
                    },
                )
            # Remove derived rows before checking clean downgrade to 2a4f9d7c1b08
            conn.execute(text("DELETE FROM connector_materializations WHERE id = 'mat_s1'"))
            conn.execute(text("DELETE FROM artifacts WHERE id = 'art_d1'"))
            # Multiple failed records for identical identity allowed; duplicate succeeded blocked
            for mid in ("mat_f1", "mat_f2"):
                conn.execute(
                    text(
                        "INSERT INTO connector_materializations (id, dataset_id, "
                        "source_snapshot_id, source_artifact_id, source_sha256_hex, "
                        "derived_artifact_id, derived_sha256_hex, derived_byte_size, "
                        "connector_version, canonical_version, source_format, config_fingerprint, "
                        "config_json, diagnostics_json, row_count, column_count, status, "
                        "error_code, created_at_utc, completed_at_utc) VALUES "
                        "(:id, 'ds_01', 'snap_01', 'art_01', :sha, NULL, NULL, 0, "
                        ":cv, :canv, 'csv', :cfp, '{}', '{}', 0, 0, 'failed', "
                        "'CONNECTOR_VALIDATION_FAILED', '2026-12-09T00:00:00Z', "
                        "'2026-12-09T00:00:00Z')"
                    ),
                    {
                        "id": mid,
                        "sha": "a" * 64,
                        "cv": CONNECTOR_VERSION,
                        "canv": CANONICAL_REPRESENTATION_VERSION,
                        "cfp": "b" * 64,
                    },
                )
    finally:
        dispose_engine(eng)

    command.downgrade(alembic_cfg, "2a4f9d7c1b08")
    with sqlite3.connect(db_path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
        assert conn.execute("SELECT id FROM datasets WHERE id = 'ds_01'").fetchone() == ("ds_01",)
        assert conn.execute("SELECT id FROM artifacts WHERE id = 'art_01'").fetchone() == (
            "art_01",
        )
        assert conn.execute("SELECT id FROM source_snapshots WHERE id = 'snap_01'").fetchone() == (
            "snap_01",
        )
        assert conn.execute("SELECT id FROM ingestion_records WHERE id = 'ing_01'").fetchone() == (
            "ing_01",
        )
    command.upgrade(alembic_cfg, "head")

    # Privacy check: logs and errors never echo secret cell values or token secrets
    log_buf = io.StringIO()
    cfg2 = _cfg(tmp_path, "privacy_ws")
    with TestClient(create_app(cfg2, logger_stream=log_buf)) as client:
        tok = _token(client)
        secret_cell = "SECRET_SSN_999_00_1234"
        ing = _ingest(
            client,
            token=tok,
            filename="priv.csv",
            data=f"a,b\n{secret_cell},1,2\n".encode(),
            idem_key="idem-priv-1",
        )
        r = client.post(
            f"/api/v1/source-snapshots/{ing['snapshot_id']}/materialize",
            json={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
            headers={
                "Origin": "http://127.0.0.1:5173",
                "X-Lighthouse-Request": "1",
                "X-Lighthouse-Mutation-Token": tok,
            },
        )
        assert r.status_code == 422
        assert secret_cell not in r.text
        assert tok not in log_buf.getvalue()
        assert secret_cell not in log_buf.getvalue()


def test_connector_api_http_contracts_and_security(tmp_path: Path) -> None:
    """Verify /connector-info, /materialize gates, 409 selection, and /health."""
    cfg = _cfg(tmp_path, "http_api")
    xlsx_multi = _make_xlsx_bytes(
        [
            (
                "First",
                b'<?xml version="1.0" encoding="UTF-8"?>'
                b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                b'<sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>k</t></is></c></row>'
                b'<row r="2"><c r="A2"><v>1</v></c></row></sheetData></worksheet>',
            ),
            (
                "Second",
                b'<?xml version="1.0" encoding="UTF-8"?>'
                b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                b'<sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>v</t></is></c></row>'
                b'<row r="2"><c r="A2"><v>2</v></c></row></sheetData></worksheet>',
            ),
        ]
    )
    with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
        tok = _token(client)
        ing = _ingest(
            client,
            token=tok,
            filename="multi.xlsx",
            data=xlsx_multi,
            idem_key="idem-http-1",
        )
        snap_id = str(ing["snapshot_id"])

        info = client.get(f"/api/v1/source-snapshots/{snap_id}/connector-info")
        assert info.status_code == 200
        body = info.json()
        assert body["selection_required"] is True
        assert [w["name"] for w in body["worksheets"]] == ["First", "Second"]

        # Missing CSRF/mutation credentials rejected 403
        unauth = client.post(
            f"/api/v1/source-snapshots/{snap_id}/materialize",
            json={"source_format": "xlsx", "xlsx_sheet_name": "Second"},
        )
        assert unauth.status_code == 403

        # Wrong origin rejected 403
        bad_origin = client.post(
            f"/api/v1/source-snapshots/{snap_id}/materialize",
            json={"source_format": "xlsx", "xlsx_sheet_name": "Second"},
            headers={
                "Origin": "https://evil.example",
                "X-Lighthouse-Request": "1",
                "X-Lighthouse-Mutation-Token": tok,
            },
        )
        assert bad_origin.status_code == 403

        # Missing sheet selection on multi-sheet workbook -> 409 CONNECTOR_SELECTION_REQUIRED
        auth_headers = {
            "Origin": "http://127.0.0.1:5173",
            "X-Lighthouse-Request": "1",
            "X-Lighthouse-Mutation-Token": tok,
        }
        sel_req = client.post(
            f"/api/v1/source-snapshots/{snap_id}/materialize",
            json={"source_format": "xlsx"},
            headers=auth_headers,
        )
        assert sel_req.status_code == 409
        assert sel_req.json()["error"]["code"] == "CONNECTOR_SELECTION_REQUIRED"

        # Extra unapproved field rejected 400/422
        extra_field = client.post(
            f"/api/v1/source-snapshots/{snap_id}/materialize",
            json={"source_format": "xlsx", "xlsx_sheet_name": "Second", "unexpected": 1},
            headers=auth_headers,
        )
        assert extra_field.status_code in {400, 422}

        # Valid selection -> 201 -> then repeat -> 200
        ok = client.post(
            f"/api/v1/source-snapshots/{snap_id}/materialize",
            json={"source_format": "xlsx", "xlsx_sheet_name": "Second"},
            headers=auth_headers,
        )
        assert ok.status_code == 201, ok.text
        assert ok.json()["reused"] is False
        assert ok.json()["row_count"] == 1
        assert client.get("/api/v1/health").status_code == 200

        # Verify persisted schema_json, provenance_json, and fingerprints in SQLite
        sf = client.app.state.session_factory  # type: ignore[attr-defined]
        with sf() as sess:
            mat_row = sess.get(ConnectorMaterializationORM, ok.json()["materialization_id"])
            assert mat_row is not None
            assert mat_row.schema_fingerprint == ok.json()["schema_fingerprint"]
            assert mat_row.config_fingerprint == ok.json()["config_fingerprint"]
            assert mat_row.provenance_json is not None and mat_row.schema_json is not None
            persisted_prov = json.loads(mat_row.provenance_json)
            persisted_schema = json.loads(mat_row.schema_json)
            assert persisted_prov["selected_sheet_name"] == "Second"
            assert persisted_prov["date_system"] == "1900"
            assert persisted_prov["col_start_ref"] == "A"
            assert persisted_prov["column_provenance"][0]["cell_types"] == {"n": 1}
            assert persisted_schema["columns"][0]["source_column_ref"] == "A"
        d_res = discover_snapshot_connector_info(cfg, sf, snapshot_id=SnapshotId(snap_id))
        assert d_res.selection_required is True
        assert ConnectorSelectionRequiredError  # symbol preserved
