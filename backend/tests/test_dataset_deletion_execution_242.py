"""Part 2.4.2 crash-safe dataset deletion execution, durable journal, recovery, and HTTP tests."""

from __future__ import annotations

import datetime as dt
import hashlib
import http.client
import io
import json
import os
import socket
import subprocess
import sys
import threading
import time
import zipfile
from pathlib import Path
from uuid import uuid4

import pytest
import uvicorn
from alembic import command
from fastapi.testclient import TestClient
from sqlalchemy import func, inspect, select, text

from lighthouse_engine.api import create_app
from lighthouse_engine.application.deletion import (
    execute_dataset_deletion,
    generate_dataset_deletion_plan,
)
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.deletion import (
    ArtifactTransferState,
    DeletionEligibility,
    DeletionOperationStatus,
    issue_deletion_confirmation_token,
)
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    DeletionOperationId,
    MaterializationId,
    SnapshotId,
)
from lighthouse_engine.errors import (
    DeletionAuthorizationConsumedError,
    DeletionRecoveryBlockedError,
    InvalidDeletionAuthorizationError,
    ServiceUnavailableError,
    StateConflictError,
    StorageWriteFailedError,
)
from lighthouse_engine.infrastructure.database import (
    ArtifactORM,
    ConnectorMaterializationORM,
    DatasetORM,
    IngestionRecordORM,
    PlannedDeletionArtifactInput,
    SourceSnapshotORM,
    build_alembic_config,
    create_artifact,
    create_authorized_deletion_operation_tx,
    create_dataset,
    create_source_snapshot,
    create_sqlite_engine,
    dispose_engine,
    get_database_path,
    get_deletion_operation_tx,
    initialize_database,
    list_deletion_operation_artifacts_tx,
    record_failed_materialization_tx,
    session_scope,
    upgrade_database_to_head,
)
from lighthouse_engine.infrastructure.storage import deletion_store
from lighthouse_engine.infrastructure.storage.artifacts import (
    ArtifactCategory,
    build_owned_artifact_relative_path,
    write_exclusive_artifact_bytes,
)
from lighthouse_engine.infrastructure.storage.deletion_store import (
    relocate_file_non_overwriting,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    WorkspaceIngestionLock,
    reconcile_workspace_ingestion,
)


def _cfg(
    tmp_path: Path,
    name: str = "ws",
    *,
    trusted_origins: tuple[str, ...] = ("http://127.0.0.1:5173",),
) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        trusted_origins=trusted_origins,
    )


def _mut_headers(client: TestClient, *, origin: str = "http://127.0.0.1:5173") -> dict[str, str]:
    resp = client.get(
        "/api/v1/security/mutation-token",
        headers={"Origin": origin, "X-Lighthouse-Request": "1"},
    )
    assert resp.status_code == 200
    return {
        "Origin": origin,
        "X-Lighthouse-Request": "1",
        "X-Lighthouse-Mutation-Token": str(resp.json()["token"]),
    }


def _ingest_bytes(
    client: TestClient,
    *,
    headers: dict[str, str],
    filename: str,
    data: bytes,
    idem_key: str,
    dataset_name: str | None = None,
    dataset_id: str | None = None,
) -> dict[str, object]:
    req_headers = {
        **headers,
        "Content-Type": "application/octet-stream",
        "X-Lighthouse-Filename": filename,
        "Idempotency-Key": idem_key,
    }
    if dataset_name is not None:
        req_headers["X-Lighthouse-Dataset-Name"] = dataset_name
    if dataset_id is not None:
        req_headers["X-Lighthouse-Dataset-Id"] = dataset_id
    resp = client.post("/api/v1/datasets/ingest", content=data, headers=req_headers)
    assert resp.status_code in {200, 201}, resp.text
    return dict(resp.json())


def _materialize(
    client: TestClient,
    *,
    headers: dict[str, str],
    snapshot_id: str,
    payload: dict[str, object],
    expected_status: int = 201,
) -> dict[str, object]:
    resp = client.post(
        f"/api/v1/source-snapshots/{snapshot_id}/materialize",
        headers={**headers, "Content-Type": "application/json"},
        json=payload,
    )
    assert resp.status_code == expected_status, resp.text
    return dict(resp.json())


def _build_minimal_xlsx_bytes(*, sheet_name: str = "Orders") -> bytes:
    buf = io.BytesIO()
    rels_ct = "application/vnd.openxmlformats-package.relationships+xml"
    main_ct = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"
    ws_ct = "application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"
    office_rel = (
        "http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument"
    )
    sheet_rel = "http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet"

    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "[Content_Types].xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            f'<Default Extension="rels" ContentType="{rels_ct}"/>'
            '<Default Extension="xml" ContentType="application/xml"/>'
            f'<Override PartName="/xl/workbook.xml" ContentType="{main_ct}"/>'
            f'<Override PartName="/xl/worksheets/sheet1.xml" ContentType="{ws_ct}"/>'
            "</Types>",
        )
        zf.writestr(
            "_rels/.rels",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            f'<Relationship Id="rId1" Type="{office_rel}" Target="xl/workbook.xml"/>'
            "</Relationships>",
        )
        zf.writestr(
            "xl/workbook.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheet/2006/main" '
            'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
            f'<sheets><sheet name="{sheet_name}" sheetId="1" r:id="rId1"/></sheets>'
            "</workbook>",
        )
        zf.writestr(
            "xl/_rels/workbook.xml.rels",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            f'<Relationship Id="rId1" Type="{sheet_rel}" Target="worksheets/sheet1.xml"/>'
            "</Relationships>",
        )
        zf.writestr(
            "xl/worksheets/sheet1.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheet/2006/main">'
            "<sheetData>"
            '<row r="1"><c r="A1" t="inlineStr"><is><t>order_id</t></is></c>'
            '<c r="B1" t="inlineStr"><is><t>amount</t></is></c></row>'
            '<row r="2"><c r="A2" t="inlineStr"><is><t>ORD-1</t></is></c>'
            '<c r="B2"><v>42</v></c></row>'
            "</sheetData></worksheet>",
        )
    return buf.getvalue()


def _snapshot_db_counts(session_factory: object) -> dict[str, int]:
    with session_scope(session_factory) as session:  # type: ignore[arg-type]
        return {
            "datasets": int(session.scalar(select(func.count(DatasetORM.id))) or 0),
            "snapshots": int(session.scalar(select(func.count(SourceSnapshotORM.id))) or 0),
            "ingestions": int(session.scalar(select(func.count(IngestionRecordORM.id))) or 0),
            "artifacts": int(session.scalar(select(func.count(ArtifactORM.id))) or 0),
            "materializations": int(
                session.scalar(select(func.count(ConnectorMaterializationORM.id))) or 0
            ),
        }


def _snapshot_file_hashes(ws_root: Path) -> dict[str, tuple[int, str]]:
    out: dict[str, tuple[int, str]] = {}
    for sub in ("snapshots", "outputs", "quarantine", "orphan_artifacts", "cache"):
        base = ws_root / sub
        if not base.exists():
            continue
        for entry in sorted(base.rglob("*")):
            if entry.is_file():
                rel = entry.relative_to(ws_root).as_posix()
                data = entry.read_bytes()
                out[rel] = (len(data), hashlib.sha256(data).hexdigest())
    return out


def _plan_and_authorize(
    client: TestClient,
    *,
    dataset_id: str,
    headers: dict[str, str],
) -> tuple[dict[str, object], dict[str, object]]:
    plan_resp = client.get(f"/api/v1/datasets/{dataset_id}/deletion-plan")
    assert plan_resp.status_code == 200, plan_resp.text
    plan_body = dict(plan_resp.json())
    auth_resp = client.post(
        f"/api/v1/datasets/{dataset_id}/deletion-authorization",
        headers={**headers, "Content-Type": "application/json"},
        json={
            "expected_plan_fingerprint": plan_body["plan_fingerprint"],
            "explicit_confirmation": True,
        },
    )
    assert auth_resp.status_code == 200, auth_resp.text
    return plan_body, dict(auth_resp.json())


def test_authorized_deletion_removes_only_target_dataset_and_preserves_unrelated_data(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path)
    app = create_app(cfg, configure_app_logging=False)
    shared_csv = b"id,name\n1,alice\n2,bob\n"

    with TestClient(app) as client:
        hdrs = _mut_headers(client)
        # Target dataset A: 2 snapshots, succeeded + failed materialization, extra unregistered file
        a1 = _ingest_bytes(
            client,
            headers=hdrs,
            filename="a_v1.csv",
            data=shared_csv,
            idem_key="idem-242-a1-uniq",
            dataset_name="Target Dataset A",
        )
        ds_a = str(a1["dataset_id"])
        snap_a1 = str(a1["snapshot_id"])
        _materialize(client, headers=hdrs, snapshot_id=snap_a1, payload={"source_format": "csv"})

        a2 = _ingest_bytes(
            client,
            headers=hdrs,
            filename="a_v2.csv",
            data=b"id,name\n1,alice\n2,bob\n3,carol\n",
            idem_key="idem-242-a2-uniq",
            dataset_id=ds_a,
        )
        snap_a2 = str(a2["snapshot_id"])
        record_failed_materialization_tx(
            app.state.session_factory,
            materialization_id=MaterializationId(f"mat_{uuid4().hex[:12]}"),
            dataset_id=DatasetId(ds_a),
            source_snapshot_id=SnapshotId(snap_a2),
            source_artifact_id=ArtifactId(str(a2["artifact_id"])),
            source_sha256_hex=str(a2["sha256_hex"]),
            connector_version="connector_v1",
            canonical_version="canonical_v1",
            source_format="csv",
            config_fingerprint="f" * 64,
            config_json="{}",
            diagnostics_json="[]",
            error_code="CONNECTOR_VALIDATION_FAILED",
            created_at_utc=dt.datetime.now(dt.UTC),
            completed_at_utc=dt.datetime.now(dt.UTC),
        )

        # Unregistered note inside Dataset A's snapshot directory must stay untouched
        unregistered_file = cfg.layout.snapshots_dir / ds_a / "unregistered_user_note.txt"
        unregistered_file.write_text("keep me safe", encoding="utf-8")

        # Unrelated Dataset B shares exact same CSV content SHA-256 as a1
        b1 = _ingest_bytes(
            client,
            headers=hdrs,
            filename="b_copy.csv",
            data=shared_csv,
            idem_key="idem-242-b1-uniq",
            dataset_name="Unrelated Dataset B",
        )
        ds_b = str(b1["dataset_id"])
        snap_b = str(b1["snapshot_id"])
        mat_b = _materialize(
            client, headers=hdrs, snapshot_id=snap_b, payload={"source_format": "csv"}
        )

        b_hashes_before = {
            k: v for k, v in _snapshot_file_hashes(cfg.layout.root).items() if f"/{ds_b}/" in k
        }
        assert len(b_hashes_before) == 2

        plan_a, auth_a = _plan_and_authorize(client, dataset_id=ds_a, headers=hdrs)
        assert plan_a["execution_available"] is True
        assert auth_a["deletion_supported"] is True

        exec_resp = client.post(
            f"/api/v1/datasets/{ds_a}/deletion-execution",
            headers={**hdrs, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": plan_a["plan_fingerprint"],
                "confirmation_token": auth_a["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert exec_resp.status_code == 200, exec_resp.text
        assert "no-store" in exec_resp.headers.get("cache-control", "").lower()
        body = exec_resp.json()
        assert body["status"] == "completed"
        assert body["metadata_deleted"] is True
        assert body["cleanup_complete"] is True
        assert body["recovery_required"] is False
        assert body["replayed"] is False
        assert body["deleted_snapshot_count"] == 2
        assert body["deleted_ingestion_count"] == 2
        assert body["deleted_materialization_count"] == 2
        assert body["deleted_artifact_count"] == 3
        assert body["purged_file_count"] == 3

        op_id = str(body["operation_id"])
        status_resp = client.get(f"/api/v1/deletion-operations/{op_id}")
        assert status_resp.status_code == 200
        assert "no-store" in status_resp.headers.get("cache-control", "").lower()
        assert status_resp.json()["status"] == "completed"

        # Dataset A completely absent in DB & registry; staging removed; child rows minimized
        assert client.get(f"/api/v1/datasets/{ds_a}").status_code == 404
        assert [d["dataset_id"] for d in client.get("/api/v1/datasets").json()["items"]] == [ds_b]
        assert not (cfg.layout.staging_dir / f"del_{op_id}").exists()
        assert (
            list_deletion_operation_artifacts_tx(
                app.state.session_factory, DeletionOperationId(op_id)
            )
            == ()
        )
        rec = get_deletion_operation_tx(app.state.session_factory, DeletionOperationId(op_id))
        assert rec is not None and rec.staging_relpath is None and rec.metadata_committed is True

        # Unregistered file and all of Dataset B files + SQLite FK integrity preserved
        assert unregistered_file.read_text(encoding="utf-8") == "keep me safe"
        b_hashes_after = {
            k: v for k, v in _snapshot_file_hashes(cfg.layout.root).items() if f"/{ds_b}/" in k
        }
        assert b_hashes_after == b_hashes_before
        assert (
            client.get(
                f"/api/v1/materializations/{mat_b['materialization_id']}/preview"
            ).status_code
            == 200
        )

        with session_scope(app.state.session_factory) as session:
            assert session.execute(text("PRAGMA foreign_key_check")).fetchall() == []
            assert _snapshot_db_counts(app.state.session_factory) == {
                "datasets": 1,
                "snapshots": 1,
                "ingestions": 1,
                "artifacts": 2,
                "materializations": 1,
            }


def test_authorization_replay_expiry_and_privacy_in_logs_and_receipt(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path)
    log_stream = io.StringIO()
    app = create_app(cfg, configure_app_logging=True, logger_stream=log_stream)
    now_epoch = 1_700_000_000.0

    with TestClient(app) as client:
        hdrs = _mut_headers(client)
        ing = _ingest_bytes(
            client,
            headers=hdrs,
            filename="secret_donor_list.csv",
            data=b"col\nval\n",
            idem_key="idem-242-replay",
            dataset_name="SensitiveDatasetTitle",
        )
        ds_id = str(ing["dataset_id"])
        plan = generate_dataset_deletion_plan(
            cfg, app.state.session_factory, dataset_id=DatasetId(ds_id)
        )
        secret = app.state.deletion_signing_secret
        token, _claims = issue_deletion_confirmation_token(
            signing_secret=secret,
            dataset_id=ds_id,
            plan_fingerprint=plan.plan_fingerprint,
            ttl_seconds=600,
            clock=lambda: now_epoch,
        )

        # Reject bad confirmation, bad token, missing mutation header, and oversized payload
        assert (
            client.post(
                f"/api/v1/datasets/{ds_id}/deletion-execution",
                headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
                json={
                    "expected_plan_fingerprint": plan.plan_fingerprint,
                    "confirmation_token": token,
                    "explicit_confirmation": True,
                },
            ).status_code
            == 403
        )
        assert (
            client.post(
                f"/api/v1/datasets/{ds_id}/deletion-execution",
                headers={**hdrs, "Content-Type": "application/json"},
                content=b"{" + (b'"a":1,' * 2000) + b'"b":1}',
            ).status_code
            == 413
        )
        assert (
            client.post(
                f"/api/v1/datasets/{ds_id}/deletion-execution",
                headers={**hdrs, "Content-Type": "application/json"},
                json={
                    "expected_plan_fingerprint": plan.plan_fingerprint,
                    "confirmation_token": token,
                    "explicit_confirmation": False,
                },
            ).status_code
            == 400
        )

        res1 = execute_dataset_deletion(
            cfg,
            app.state.session_factory,
            dataset_id=DatasetId(ds_id),
            expected_plan_fingerprint=plan.plan_fingerprint,
            confirmation_token=token,
            explicit_confirmation=True,
            signing_secret=secret,
            request_id="req_exec0000000001",
            logger=app.state.logger,
            wall_clock=lambda: now_epoch + 10,
        )
        assert res1.status == DeletionOperationStatus.COMPLETED
        assert res1.replayed is False

        # Replay after completion AND after original token TTL expires -> idempotent replay
        res2 = execute_dataset_deletion(
            cfg,
            app.state.session_factory,
            dataset_id=DatasetId(ds_id),
            expected_plan_fingerprint=plan.plan_fingerprint,
            confirmation_token=token,
            explicit_confirmation=True,
            signing_secret=secret,
            wall_clock=lambda: now_epoch + 1_200,
        )
        assert res2.operation_id == res1.operation_id
        assert res2.replayed is True
        assert res2.status == DeletionOperationStatus.COMPLETED

        modified_signature = token[:-1] + ("A" if token[-1] != "A" else "B")
        with pytest.raises(InvalidDeletionAuthorizationError):
            execute_dataset_deletion(
                cfg,
                app.state.session_factory,
                dataset_id=DatasetId(ds_id),
                expected_plan_fingerprint=plan.plan_fingerprint,
                confirmation_token=modified_signature,
                explicit_confirmation=True,
                signing_secret=secret,
                wall_clock=lambda: now_epoch + 20,
            )

        # Same nonce cannot target a different dataset
        with pytest.raises(DeletionAuthorizationConsumedError):
            execute_dataset_deletion(
                cfg,
                app.state.session_factory,
                dataset_id=DatasetId(f"ds_{'9' * 12}"),
                expected_plan_fingerprint=plan.plan_fingerprint,
                confirmation_token=token,
                explicit_confirmation=True,
                signing_secret=secret,
                wall_clock=lambda: now_epoch + 20,
            )

        # Logs and DB must never retain token, secret, filenames, or dataset name
        logs = log_stream.getvalue()
        assert token not in logs
        assert "SensitiveDatasetTitle" not in logs
        assert "secret_donor_list" not in logs
        assert str(cfg.layout.snapshots_dir) not in logs

        # Receipt after restart: new create_app with new signing_secret still serves GET status,
        # while re-submitting old token fails closed cleanly (403)
    app2 = create_app(cfg, configure_app_logging=False)
    with TestClient(app2) as client2:
        hdrs2 = _mut_headers(client2)
        st = client2.get(f"/api/v1/deletion-operations/{res1.operation_id}")
        assert st.status_code == 200
        assert st.json()["status"] == "completed"
        old_retry = client2.post(
            f"/api/v1/datasets/{ds_id}/deletion-execution",
            headers={**hdrs2, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": plan.plan_fingerprint,
                "confirmation_token": token,
                "explicit_confirmation": True,
            },
        )
        assert old_retry.status_code == 200
        assert old_retry.json()["replayed"] is True
        assert old_retry.json()["operation_id"] == res1.operation_id


def test_filesystem_safety_non_overwriting_and_missing_reappearance(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _cfg(tmp_path)
    cfg.initialize_workspace()

    # Direct non-overwriting primitive: never overwrites occupied dst; cross-dev fails
    rel_src = Path("snapshots") / "ds_demo" / "art_src.csv"
    rel_dst = Path("staging") / "occupied.art"
    write_exclusive_artifact_bytes(cfg.layout, rel_src, b"source-bytes")
    write_exclusive_artifact_bytes(cfg.layout, rel_dst, b"do-not-clobber")
    with pytest.raises(StateConflictError):
        relocate_file_non_overwriting(
            cfg.layout,
            src_relpath=rel_src.as_posix(),
            dst_relpath=rel_dst.as_posix(),
        )
    assert (cfg.layout.root / rel_src).read_bytes() == b"source-bytes"
    assert (cfg.layout.root / rel_dst).read_bytes() == b"do-not-clobber"

    # Cross-device st_dev mismatch fails closed cleanly
    real_lstat = os.lstat

    def _diff_dev_lstat(path: object, *args: object, **kwargs: object) -> os.stat_result:
        st = real_lstat(path)  # type: ignore[arg-type]
        if Path(str(path)).name == "staging":
            return os.stat_result(
                (
                    st.st_mode,
                    st.st_ino,
                    st.st_dev + 999,
                    st.st_nlink,
                    st.st_uid,
                    st.st_gid,
                    st.st_size,
                    int(st.st_atime),
                    int(st.st_mtime),
                    int(st.st_ctime),
                )
            )
        return st

    monkeypatch.setattr(os, "lstat", _diff_dev_lstat)
    with pytest.raises(StorageWriteFailedError):
        relocate_file_non_overwriting(
            cfg.layout,
            src_relpath=rel_src.as_posix(),
            dst_relpath="staging/new_loc.art",
        )
    monkeypatch.undo()

    # Previously missing file that unexpectedly reappears between plan and relocation must NOT be
    # deleted; execution aborts safely and preserves the unexpected file!
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        hdrs = _mut_headers(client)
        r = _ingest_bytes(
            client,
            headers=hdrs,
            filename="m.csv",
            data=b"x\n1\n",
            idem_key="idem-242-reappear",
        )
        ds_id = str(r["dataset_id"])
        snap_file = next((cfg.layout.snapshots_dir / ds_id).glob("*.csv"))
        snap_file.unlink()

        plan = generate_dataset_deletion_plan(
            cfg, app.state.session_factory, dataset_id=DatasetId(ds_id)
        )
        assert plan.eligibility == DeletionEligibility.ELIGIBLE_WITH_WARNINGS
        token, _ = issue_deletion_confirmation_token(
            signing_secret=app.state.deletion_signing_secret,
            dataset_id=ds_id,
            plan_fingerprint=plan.plan_fingerprint,
        )

        def _reappear_on_stage(boundary: str, _art_id: str | None) -> None:
            if boundary == "before_first_relocation":
                snap_file.write_bytes(b"unexpected-reappeared-content")

        with pytest.raises(StateConflictError):
            execute_dataset_deletion(
                cfg,
                app.state.session_factory,
                dataset_id=DatasetId(ds_id),
                expected_plan_fingerprint=plan.plan_fingerprint,
                confirmation_token=token,
                explicit_confirmation=True,
                signing_secret=app.state.deletion_signing_secret,
                failure_hook=_reappear_on_stage,
            )
        assert snap_file.read_bytes() == b"unexpected-reappeared-content"
        assert client.get(f"/api/v1/datasets/{ds_id}").status_code == 200


@pytest.mark.parametrize(
    "conflict",
    ["legitimate_two_link", "different_physical_files", "extra_hard_link", "replacement"],
)
def test_posix_interrupted_relocation_before_progress_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    conflict: str,
) -> None:
    if os.name == "nt":
        monkeypatch.setattr(deletion_store, "_is_posix_filesystem", lambda: True)
    cfg = _cfg(tmp_path, f"ws_interrupted_{conflict}")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)

    with TestClient(app) as client:
        headers = _mut_headers(client)
        ingested = _ingest_bytes(
            client,
            headers=headers,
            filename="interrupt.csv",
            data=b"id,name\n1,original\n",
            idem_key=f"idem-242-interrupt-{conflict}",
            dataset_name="Interrupted Recovery",
        )
        ds_id = str(ingested["dataset_id"])
        plan, auth = _plan_and_authorize(
            client,
            dataset_id=ds_id,
            headers=headers,
        )
        original_abs = next((cfg.layout.snapshots_dir / ds_id).glob("*.csv"))
        unrelated_abs = cfg.layout.snapshots_dir / ds_id / "unrelated_note.txt"
        unrelated_abs.write_text("preserve unrelated", encoding="utf-8")
        original_bytes = original_abs.read_bytes()

        def interrupt_before_progress(stage: str, artifact_id: str | None) -> None:
            if stage != "before_relocation" or artifact_id is None:
                return
            del_dirs = [
                entry
                for entry in cfg.layout.staging_dir.iterdir()
                if entry.is_dir() and entry.name.startswith("del_")
            ]
            assert len(del_dirs) == 1
            staging_abs = del_dirs[0] / "artifacts" / f"{artifact_id}.art"
            if conflict == "legitimate_two_link":
                os.link(original_abs, staging_abs)
            elif conflict == "different_physical_files":
                staging_abs.write_bytes(b"different staged replacement")
            elif conflict == "extra_hard_link":
                os.link(original_abs, staging_abs)
                extra_abs = cfg.layout.staging_dir / f"{artifact_id}.extra"
                os.link(staging_abs, extra_abs)
            elif conflict == "replacement":
                os.link(original_abs, staging_abs)
                original_abs.unlink()
                original_abs.write_bytes(b"unexpected replacement")
            raise RuntimeError("simulated interruption before relocation progress")

        if conflict == "legitimate_two_link":
            with pytest.raises(StorageWriteFailedError):
                execute_dataset_deletion(
                    cfg,
                    app.state.session_factory,
                    dataset_id=DatasetId(ds_id),
                    expected_plan_fingerprint=str(plan["plan_fingerprint"]),
                    confirmation_token=str(auth["confirmation_token"]),
                    explicit_confirmation=True,
                    signing_secret=app.state.deletion_signing_secret,
                    failure_hook=interrupt_before_progress,
                )
            assert original_abs.read_bytes() == original_bytes
            assert client.get(f"/api/v1/datasets/{ds_id}").status_code == 200
            assert unrelated_abs.read_text(encoding="utf-8") == "preserve unrelated"
            assert not [
                entry
                for entry in cfg.layout.staging_dir.iterdir()
                if entry.is_dir() and entry.name.startswith("del_")
            ]

            report = reconcile_workspace_ingestion(cfg, app.state.session_factory)
            assert report.reconciled_deletion_rollbacks == 0
            assert original_abs.read_bytes() == original_bytes
        else:
            with pytest.raises(DeletionRecoveryBlockedError):
                execute_dataset_deletion(
                    cfg,
                    app.state.session_factory,
                    dataset_id=DatasetId(ds_id),
                    expected_plan_fingerprint=str(plan["plan_fingerprint"]),
                    confirmation_token=str(auth["confirmation_token"]),
                    explicit_confirmation=True,
                    signing_secret=app.state.deletion_signing_secret,
                    failure_hook=interrupt_before_progress,
                )
            assert unrelated_abs.read_text(encoding="utf-8") == "preserve unrelated"
            if conflict == "different_physical_files":
                assert original_abs.read_bytes() == original_bytes
                assert any(
                    entry.is_file()
                    for del_dir in cfg.layout.staging_dir.iterdir()
                    if del_dir.is_dir() and del_dir.name.startswith("del_")
                    for entry in (del_dir / "artifacts").iterdir()
                )
            elif conflict == "extra_hard_link":
                assert original_abs.read_bytes() == original_bytes
            elif conflict == "replacement":
                assert original_abs.read_bytes() == b"unexpected replacement"


def test_posix_source_unlink_failure_preserves_original_and_rolls_back(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.name == "nt":
        monkeypatch.setattr(deletion_store, "_is_posix_filesystem", lambda: True)
    cfg = _cfg(tmp_path, "ws_unlink_failure")
    cfg.initialize_workspace()
    source_rel = "snapshots/ds_unlink/source.csv"
    staging_rel = "staging/source_failure.art"
    write_exclusive_artifact_bytes(cfg.layout, source_rel, b"preserve source")
    original_abs = cfg.layout.root / "snapshots" / "ds_unlink" / "source.csv"
    staging_abs = cfg.layout.staging_dir / "source_failure.art"
    real_unlink = os.unlink
    failed_once = False

    def fail_original_unlink(path: object) -> None:
        nonlocal failed_once
        path_obj = Path(str(path))
        if path_obj != staging_abs and not failed_once:
            failed_once = True
            raise PermissionError("simulated source unlink failure")
        real_unlink(path)

    monkeypatch.setattr(os, "unlink", fail_original_unlink)
    with pytest.raises(StorageWriteFailedError):
        relocate_file_non_overwriting(
            cfg.layout,
            src_relpath=source_rel,
            dst_relpath=staging_rel,
        )

    assert failed_once is True
    assert original_abs.read_bytes() == b"preserve source"
    assert staging_abs.read_bytes() == b"preserve source"
    original_stat = os.lstat(original_abs)
    staging_stat = os.lstat(staging_abs)
    assert (original_stat.st_dev, original_stat.st_ino) == (
        staging_stat.st_dev,
        staging_stat.st_ino,
    )


@pytest.mark.parametrize(
    "boundary",
    [
        "after_durable_intent",
        "before_first_relocation",
        "after_relocation_before_progress",
        "after_artifact_staged",
        "after_full_staging",
        "before_metadata_commit",
        "during_metadata_transaction_before_commit",
    ],
)
def test_pre_commit_failures_roll_back_and_preserve_dataset_intact(
    tmp_path: Path,
    boundary: str,
) -> None:
    cfg = _cfg(tmp_path)
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        hdrs = _mut_headers(client)
        r = _ingest_bytes(
            client,
            headers=hdrs,
            filename="rb.csv",
            data=b"k,v\n1,hello\n2,world\n",
            idem_key="idem-242-precommit",
        )
        ds_id = str(r["dataset_id"])
        _materialize(
            client,
            headers=hdrs,
            snapshot_id=str(r["snapshot_id"]),
            payload={"source_format": "csv"},
        )

        hashes_before = _snapshot_file_hashes(cfg.layout.root)
        counts_before = _snapshot_db_counts(app.state.session_factory)
        plan, auth = _plan_and_authorize(client, dataset_id=ds_id, headers=hdrs)

        fired = False

        def _fail_at(stage: str, _art_id: str | None) -> None:
            nonlocal fired
            if stage == boundary and not fired:
                fired = True
                raise RuntimeError(f"Injected pre-commit failure at {stage}")

        with pytest.raises((StorageWriteFailedError, ServiceUnavailableError)):
            execute_dataset_deletion(
                cfg,
                app.state.session_factory,
                dataset_id=DatasetId(ds_id),
                expected_plan_fingerprint=str(plan["plan_fingerprint"]),
                confirmation_token=str(auth["confirmation_token"]),
                explicit_confirmation=True,
                signing_secret=app.state.deletion_signing_secret,
                failure_hook=_fail_at,
            )

        assert fired is True
        assert _snapshot_file_hashes(cfg.layout.root) == hashes_before
        assert _snapshot_db_counts(app.state.session_factory) == counts_before
        assert client.get(f"/api/v1/datasets/{ds_id}").status_code == 200
        assert not [p for p in cfg.layout.staging_dir.iterdir() if p.name.startswith("del_")]


@pytest.mark.parametrize(
    "boundary",
    [
        "after_metadata_commit_before_purge",
        "before_first_purge",
        "after_unlink_before_progress",
        "after_files_purged_before_dir_cleanup",
        "after_dir_cleanup_before_finalize",
    ],
)
def test_post_commit_failures_resume_purge_via_reconciliation(
    tmp_path: Path,
    boundary: str,
) -> None:
    cfg = _cfg(tmp_path)
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        hdrs = _mut_headers(client)
        r = _ingest_bytes(
            client,
            headers=hdrs,
            filename="post.csv",
            data=b"k,v\n1,one\n2,two\n",
            idem_key="idem-242-postcommit",
        )
        ds_id = str(r["dataset_id"])
        _materialize(
            client,
            headers=hdrs,
            snapshot_id=str(r["snapshot_id"]),
            payload={"source_format": "csv"},
        )
        plan, auth = _plan_and_authorize(client, dataset_id=ds_id, headers=hdrs)

        fired = False

        def _fail_post(stage: str, _art_id: str | None) -> None:
            nonlocal fired
            if stage == boundary and not fired:
                fired = True
                raise RuntimeError(f"Injected post-commit failure at {stage}")

        with pytest.raises(RuntimeError):
            execute_dataset_deletion(
                cfg,
                app.state.session_factory,
                dataset_id=DatasetId(ds_id),
                expected_plan_fingerprint=str(plan["plan_fingerprint"]),
                confirmation_token=str(auth["confirmation_token"]),
                explicit_confirmation=True,
                signing_secret=app.state.deletion_signing_secret,
                failure_hook=_fail_post,
            )

        assert fired is True
        # Metadata MUST remain deleted; never restored post-commit
        assert _snapshot_db_counts(app.state.session_factory)["datasets"] == 0

    # Restart / startup reconciliation completes forward cleanup cleanly
    app_restarted = create_app(cfg, configure_app_logging=False)
    with TestClient(app_restarted) as client2:
        assert app_restarted.state.storage_integrity_ok is True
        assert app_restarted.state.last_reconciliation.reconciled_deletion_purges == 1
        assert client2.get("/api/v1/health/ready").status_code == 200
        assert _snapshot_file_hashes(cfg.layout.root) == {}
        assert not [p for p in cfg.layout.staging_dir.iterdir() if p.name.startswith("del_")]


def test_ambiguous_commit_conflicting_files_and_unknown_staging_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _cfg(tmp_path)
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        hdrs = _mut_headers(client)
        r = _ingest_bytes(
            client,
            headers=hdrs,
            filename="amb.csv",
            data=b"x\n1\n",
            idem_key="idem-242-ambig",
        )
        ds_id = str(r["dataset_id"])
        plan, auth = _plan_and_authorize(client, dataset_id=ds_id, headers=hdrs)

        # Simulate ambiguous DB commit where outcome cannot be verified
        from lighthouse_engine.infrastructure.database import AmbiguousCommitAssessment

        monkeypatch.setattr(
            "lighthouse_engine.application.deletion.inspect_ambiguous_deletion_commit_tx",
            lambda *args, **kwargs: AmbiguousCommitAssessment(
                outcome="ambiguous",
                operation=None,
                dataset_exists=True,
            ),
        )

        def _crash_tx(stage: str, _art_id: str | None) -> None:
            if stage == "during_metadata_transaction_before_commit":
                raise OSError("Simulated uncertain commit transport drop")

        with pytest.raises(DeletionRecoveryBlockedError):
            execute_dataset_deletion(
                cfg,
                app.state.session_factory,
                dataset_id=DatasetId(ds_id),
                expected_plan_fingerprint=str(plan["plan_fingerprint"]),
                confirmation_token=str(auth["confirmation_token"]),
                explicit_confirmation=True,
                signing_secret=app.state.deletion_signing_secret,
                failure_hook=_crash_tx,
            )
        monkeypatch.undo()

        # Readiness reports 503 not_ready while /health reports 200 ok; new mutations blocked!
        assert client.get("/api/v1/health").status_code == 200
        assert client.get("/api/v1/health/ready").status_code == 503
        blocked_ing = client.post(
            "/api/v1/datasets/ingest",
            headers={
                **hdrs,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": "other.csv",
                "Idempotency-Key": "idem-242-blocked-ing",
            },
            content=b"a\n1\n",
        )
        assert blocked_ing.status_code == 409
        assert blocked_ing.json()["error"]["code"] == "DELETION_RECOVERY_BLOCKED"

    # Unknown orphan del_ directory must never be blindly deleted during reconciliation
    cfg2 = _cfg(tmp_path, "ws_unknown_del")
    cfg2.initialize_workspace()
    _, sf2 = initialize_database(cfg2)
    orphan_del = cfg2.layout.staging_dir / "del_orphan_unknown"
    orphan_del.mkdir(parents=True)
    secret_orphan_file = orphan_del / "preserve_me.txt"
    secret_orphan_file.write_text("unknown user artifact", encoding="utf-8")
    rec = reconcile_workspace_ingestion(cfg2, sf2)
    assert rec.storage_healthy is False
    assert any("unknown_deletion_staging:del_orphan_unknown" in f for f in rec.integrity_failures)
    assert secret_orphan_file.read_text(encoding="utf-8") == "unknown user artifact"


def test_dataset_availability_gates_and_concurrency_during_incomplete_deletion(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path)
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        hdrs = _mut_headers(client)
        r = _ingest_bytes(
            client,
            headers=hdrs,
            filename="gate.csv",
            data=b"col\nval\n",
            idem_key="idem-242-gate",
        )
        ds_id = str(r["dataset_id"])
        snap_id = str(r["snapshot_id"])
        art_id = str(r["artifact_id"])
        mat = _materialize(
            client, headers=hdrs, snapshot_id=snap_id, payload={"source_format": "csv"}
        )
        mat_id = str(mat["materialization_id"])

        # Register an active deletion operation in 'staging' without actually deleting metadata
        op_id = DeletionOperationId(f"del_{uuid4().hex[:16]}")
        plan = generate_dataset_deletion_plan(
            cfg, app.state.session_factory, dataset_id=DatasetId(ds_id)
        )
        create_authorized_deletion_operation_tx(
            app.state.session_factory,
            operation_id=op_id,
            dataset_id=DatasetId(ds_id),
            plan_fingerprint=plan.plan_fingerprint,
            auth_nonce_sha256="a" * 64,
            auth_token_sha256="e" * 64,
            eligibility=DeletionEligibility.ELIGIBLE,
            staging_relpath=f"staging/{op_id.value}",
            expected_snapshot_count=1,
            expected_ingestion_count=1,
            expected_materialization_count=1,
            expected_artifact_count=2,
            artifacts=[
                PlannedDeletionArtifactInput(
                    record_id=f"doa_{uuid4().hex[:12]}",
                    artifact_id=art_id,
                    dataset_id=ds_id,
                    category="source_snapshot",
                    original_relpath=f"snapshots/{ds_id}/{art_id}.csv",
                    staging_relpath=f"staging/{op_id.value}/artifacts/{art_id}.art",
                    expected_byte_size=len(b"col\nval\n"),
                    initial_safety_status="present",
                    transfer_state=ArtifactTransferState.STAGED,
                )
            ],
            now_utc=dt.datetime.now(dt.UTC),
        )

        # Registry and details report explicit 'unavailable' + active_deletion_status
        reg = client.get("/api/v1/datasets").json()
        assert reg["items"][0]["integrity_status"] == "unavailable"
        assert reg["items"][0]["active_deletion_status"] == "authorized"
        det = client.get(f"/api/v1/datasets/{ds_id}").json()
        assert det["latest_source_integrity_status"] == "unavailable"
        assert det["active_deletion_status"] == "authorized"

        # Snapshots/materializations/connector/preview/planning/auth/append blocked (409)
        assert client.get(f"/api/v1/datasets/{ds_id}/snapshots").status_code == 409
        assert client.get(f"/api/v1/source-snapshots/{snap_id}/materializations").status_code == 409
        assert client.get(f"/api/v1/materializations/{mat_id}/schema").status_code == 409
        assert client.get(f"/api/v1/source-snapshots/{snap_id}/connector-info").status_code == 409
        assert (
            client.post(
                f"/api/v1/source-snapshots/{snap_id}/materialize",
                headers={**hdrs, "Content-Type": "application/json"},
                json={"source_format": "csv"},
            ).status_code
            == 409
        )
        assert client.get(f"/api/v1/materializations/{mat_id}/preview").status_code == 409
        assert client.get(f"/api/v1/datasets/{ds_id}/deletion-plan").status_code == 409
        assert client.get("/api/v1/health").status_code == 200

        # Also test workspace busy lock blocks deletion execution cleanly
        with WorkspaceIngestionLock(cfg.layout, operation_id="op_busy_242"):
            busy = client.post(
                f"/api/v1/datasets/{ds_id}/deletion-execution",
                headers={**hdrs, "Content-Type": "application/json"},
                json={
                    "expected_plan_fingerprint": plan.plan_fingerprint,
                    "confirmation_token": "lhdel1.abc.def00000000000",
                    "explicit_confirmation": True,
                },
            )
            assert busy.status_code == 409
            assert busy.json()["error"]["code"] == "DELETION_BUSY"


def test_alembic_migration_populated_upgrade_constraints_and_safe_downgrade(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_mig")
    cfg.initialize_workspace()
    db_path = get_database_path(cfg)
    alembic_cfg = build_alembic_config(db_path)

    # Upgrade to Part 2.4.1 head revision 8b3c1e9f4a12 and populate data
    command.upgrade(alembic_cfg, "8b3c1e9f4a12")
    eng_old = create_sqlite_engine(db_path)
    now = dt.datetime.now(dt.UTC)
    ds_id = DatasetId(f"ds_{uuid4().hex[:12]}")
    art_id = ArtifactId(f"art_{uuid4().hex[:12]}")
    snap_id = SnapshotId(f"snap_{uuid4().hex[:12]}")
    try:
        from sqlalchemy.orm import sessionmaker

        sf_old = sessionmaker(bind=eng_old, autoflush=False, expire_on_commit=False)
        with session_scope(sf_old) as session:
            create_dataset(session, dataset_id=ds_id, name="Pre-2.4.2 DS", now_utc=now)
            create_artifact(
                session,
                artifact_id=art_id,
                dataset_id=ds_id,
                category=str(ArtifactCategory.SOURCE_SNAPSHOT),
                relative_path=build_owned_artifact_relative_path(
                    ArtifactCategory.SOURCE_SNAPSHOT,
                    dataset_id=ds_id,
                    artifact_id=art_id,
                    extension="csv",
                ).as_posix(),
                sha256_hex="e" * 64,
                byte_size=12,
                now_utc=now,
            )
            create_source_snapshot(
                session,
                snapshot_id=snap_id,
                dataset_id=ds_id,
                source_artifact_id=art_id,
                original_filename="pre.csv",
                source_format="csv",
                sha256_hex="e" * 64,
                byte_size=12,
                now_utc=now,
            )
    finally:
        dispose_engine(eng_old)

    # Upgrade to e4a1b2c3d4e5 -> existing records intact, FK enabled, constraints active
    head = upgrade_database_to_head(db_path)
    assert head == "e4a1b2c3d4e5"
    eng_new = create_sqlite_engine(db_path)
    try:
        with eng_new.connect() as conn:
            tables = set(inspect(conn).get_table_names())
            assert {"deletion_operations", "deletion_operation_artifacts"}.issubset(tables)
            assert int(conn.execute(text("PRAGMA foreign_keys")).scalar_one()) == 1
            assert conn.execute(text("PRAGMA foreign_key_check")).fetchall() == []
            assert int(conn.execute(text("SELECT COUNT(*) FROM datasets")).scalar_one()) == 1

        from sqlalchemy.orm import sessionmaker

        sf_new = sessionmaker(bind=eng_new, autoflush=False, expire_on_commit=False)
        op1 = DeletionOperationId(f"del_{uuid4().hex[:12]}")
        create_authorized_deletion_operation_tx(
            sf_new,
            operation_id=op1,
            dataset_id=ds_id,
            plan_fingerprint="1" * 64,
            auth_nonce_sha256="2" * 64,
            auth_token_sha256="f" * 64,
            eligibility=DeletionEligibility.ELIGIBLE,
            staging_relpath=f"staging/{op1.value}",
            expected_snapshot_count=1,
            expected_ingestion_count=0,
            expected_materialization_count=0,
            expected_artifact_count=1,
            artifacts=[],
            now_utc=now,
        )
    finally:
        dispose_engine(eng_new)

    # Downgrade MUST refuse while an active/incomplete deletion operation exists
    with pytest.raises(RuntimeError, match="Refusing to downgrade"):
        command.downgrade(alembic_cfg, "8b3c1e9f4a12")

    # Once completed, downgrade succeeds and preserves pre-existing dataset tables
    eng_fix = create_sqlite_engine(db_path)
    try:
        with eng_fix.begin() as conn:
            conn.execute(
                text(
                    "UPDATE deletion_operations SET status='completed', metadata_committed=1, "
                    "auth_token_sha256=NULL "
                    "WHERE id=:op_id"
                ),
                {"op_id": op1.value},
            )
    finally:
        dispose_engine(eng_fix)

    command.downgrade(alembic_cfg, "8b3c1e9f4a12")
    eng_after_down = create_sqlite_engine(db_path)
    try:
        with eng_after_down.connect() as conn:
            tables_after = set(inspect(conn).get_table_names())
            assert "deletion_operations" not in tables_after
            assert int(conn.execute(text("SELECT COUNT(*) FROM datasets")).scalar_one()) == 1
    finally:
        dispose_engine(eng_after_down)

    assert upgrade_database_to_head(db_path) == "e4a1b2c3d4e5"


@pytest.mark.parametrize(
    ("crash_boundary", "expect_deleted"),
    [
        ("after_durable_intent", False),
        ("after_artifact_staged", False),
        ("after_metadata_commit_before_purge", True),
        ("after_unlink_before_progress", True),
        ("after_hard_link_before_source_unlink", False),
    ],
)
def test_abrupt_subprocess_termination_and_startup_recovery(
    tmp_path: Path,
    crash_boundary: str,
    expect_deleted: bool,
) -> None:
    if crash_boundary == "after_hard_link_before_source_unlink" and os.name == "nt":
        pytest.skip("Two-link interruption boundary is POSIX-specific")
    cfg = _cfg(tmp_path, f"ws_crash_{crash_boundary}")
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        hdrs = _mut_headers(client)
        r = _ingest_bytes(
            client,
            headers=hdrs,
            filename="crash.csv",
            data=b"id,amt\n1,10\n2,20\n",
            idem_key="idem-242-crash",
        )
        ds_id = str(r["dataset_id"])
        _materialize(
            client,
            headers=hdrs,
            snapshot_id=str(r["snapshot_id"]),
            payload={"source_format": "csv"},
        )
        hashes_before = _snapshot_file_hashes(cfg.layout.root)
        counts_before = _snapshot_db_counts(app.state.session_factory)
        plan, _ = _plan_and_authorize(client, dataset_id=ds_id, headers=hdrs)
        secret_hex = app.state.deletion_signing_secret.hex()
        token, _ = issue_deletion_confirmation_token(
            signing_secret=app.state.deletion_signing_secret,
            dataset_id=ds_id,
            plan_fingerprint=str(plan["plan_fingerprint"]),
        )

    # Terminate a real child OS process abruptly via os._exit(99) at exact boundary
    script = f"""
import os
from pathlib import Path
from lighthouse_engine.application.deletion import execute_dataset_deletion
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.identifiers import DatasetId
from lighthouse_engine.infrastructure.database import initialize_database

cfg = AppConfig.from_env(workspace_override=Path({str(cfg.workspace_root)!r}), environment="test")
engine, sf = initialize_database(cfg)
{
        (
            "real_unlink = os.unlink\\n"
            "def _unlink_boundary(path):\\n"
            "    path_text = str(Path(path).as_posix())\\n"
            "    if '/staging/del_' not in path_text:\\n"
            "        os._exit(99)\\n"
            "    return real_unlink(path)\\n"
            "if {crash_boundary!r} == 'after_hard_link_before_source_unlink':\\n"
            "    os.unlink = _unlink_boundary\\n"
        )
        if crash_boundary == "after_hard_link_before_source_unlink"
        else ""
    }
def _crash(stage: str, _art: str | None) -> None:
    if stage == {crash_boundary!r}:
        os._exit(99)

execute_dataset_deletion(
    cfg,
    sf,
    dataset_id=DatasetId({ds_id!r}),
    expected_plan_fingerprint={str(plan["plan_fingerprint"])!r},
    confirmation_token={token!r},
    explicit_confirmation=True,
    signing_secret=bytes.fromhex({secret_hex!r}),
    failure_hook=_crash,
)
"""
    proc = subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(Path(__file__).resolve().parents[1]),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 99, (
        f"Expected abrupt os._exit(99), got {proc.returncode}: {proc.stderr}"
    )

    # Restart full application on same workspace -> startup reconciliation runs automatically
    app_restarted = create_app(cfg, configure_app_logging=False)
    with TestClient(app_restarted) as client2:
        assert app_restarted.state.storage_integrity_ok is True
        assert client2.get("/api/v1/health/ready").status_code == 200
        assert not [p for p in cfg.layout.staging_dir.iterdir() if p.name.startswith("del_")]

        if expect_deleted:
            assert app_restarted.state.last_reconciliation.reconciled_deletion_purges == 1
            assert client2.get(f"/api/v1/datasets/{ds_id}").status_code == 404
            assert _snapshot_file_hashes(cfg.layout.root) == {}
            assert _snapshot_db_counts(app_restarted.state.session_factory)["datasets"] == 0
        else:
            assert app_restarted.state.last_reconciliation.reconciled_deletion_rollbacks == 1
            assert client2.get(f"/api/v1/datasets/{ds_id}").status_code == 200
            assert _snapshot_file_hashes(cfg.layout.root) == hashes_before
            assert _snapshot_db_counts(app_restarted.state.session_factory) == counts_before


def test_targeted_live_http_deletion_execution_and_status_lifecycle(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "live_242")
    log_stream = io.StringIO()
    app = create_app(cfg, configure_app_logging=True, logger_stream=log_stream)

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        port = int(s.getsockname()[1])

    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning", access_log=False)
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()

    def _http(
        method: str,
        path: str,
        *,
        headers: dict[str, str] | None = None,
        body: bytes | None = None,
    ) -> tuple[int, dict[str, object], dict[str, str]]:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10.0)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8")
            parsed = json.loads(raw) if raw else {}
            return int(resp.status), dict(parsed), {k.lower(): v for k, v in resp.getheaders()}
        finally:
            conn.close()

    try:
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and not server.started:
            time.sleep(0.05)
        assert server.started
        assert _http("GET", "/api/v1/health/ready")[0] == 200

        st_tok, body_tok, _ = _http(
            "GET",
            "/api/v1/security/mutation-token",
            headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
        )
        assert st_tok == 200
        tok = str(body_tok["token"])
        mut = {
            "Origin": "http://127.0.0.1:5173",
            "X-Lighthouse-Request": "1",
            "X-Lighthouse-Mutation-Token": tok,
        }

        # 1-2: Create & materialize Dataset A (CSV)
        st_a, body_a, _ = _http(
            "POST",
            "/api/v1/datasets/ingest",
            headers={
                **mut,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": "a_orders.csv",
                "Idempotency-Key": "live-242-csv-a",
            },
            body=b"id,total\n1,10.00\n2,20.00\n",
        )
        assert st_a == 201
        ds_a = str(body_a["dataset_id"])
        snap_a = str(body_a["snapshot_id"])
        assert (
            _http(
                "POST",
                f"/api/v1/source-snapshots/{snap_a}/materialize",
                headers={**mut, "Content-Type": "application/json"},
                body=b'{"source_format":"csv"}',
            )[0]
            == 201
        )

        # 3-4: Create & materialize unrelated Dataset B (XLSX)
        st_b, body_b, _ = _http(
            "POST",
            "/api/v1/datasets/ingest",
            headers={
                **mut,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": "b_orders.xlsx",
                "Idempotency-Key": "live-242-xlsx-b",
            },
            body=_build_minimal_xlsx_bytes(),
        )
        assert st_b == 201
        ds_b = str(body_b["dataset_id"])
        snap_b = str(body_b["snapshot_id"])
        st_mat_b, body_mat_b, _ = _http(
            "POST",
            f"/api/v1/source-snapshots/{snap_b}/materialize",
            headers={**mut, "Content-Type": "application/json"},
            body=b'{"source_format":"xlsx","xlsx_sheet_name":"Orders"}',
        )
        assert st_mat_b == 201
        mat_b_id = str(body_mat_b["materialization_id"])

        b_hashes_before = {
            k: v for k, v in _snapshot_file_hashes(cfg.layout.root).items() if f"/{ds_b}/" in k
        }

        # 5-6: Plan & authorize Dataset A
        st_plan, plan_a, _ = _http("GET", f"/api/v1/datasets/{ds_a}/deletion-plan")
        assert st_plan == 200 and plan_a["execution_available"] is True
        st_auth, auth_a, _ = _http(
            "POST",
            f"/api/v1/datasets/{ds_a}/deletion-authorization",
            headers={**mut, "Content-Type": "application/json"},
            body=json.dumps(
                {
                    "expected_plan_fingerprint": plan_a["plan_fingerprint"],
                    "explicit_confirmation": True,
                }
            ).encode("utf-8"),
        )
        assert st_auth == 200 and auth_a["deletion_supported"] is True
        conf_token = str(auth_a["confirmation_token"])

        # 7: Unauthorized execution request rejected (403)
        st_unauth, _, hdrs_unauth = _http(
            "POST",
            f"/api/v1/datasets/{ds_a}/deletion-execution",
            headers={"Origin": "https://evil.example", "X-Lighthouse-Request": "1"},
            body=json.dumps(
                {
                    "expected_plan_fingerprint": plan_a["plan_fingerprint"],
                    "confirmation_token": conf_token,
                    "explicit_confirmation": True,
                }
            ).encode("utf-8"),
        )
        assert st_unauth == 403
        assert "no-store" in hdrs_unauth.get("cache-control", "").lower()

        # 8-9: Authorized execution + operation status lookup
        st_exec, exec_body, hdrs_exec = _http(
            "POST",
            f"/api/v1/datasets/{ds_a}/deletion-execution",
            headers={**mut, "Content-Type": "application/json"},
            body=json.dumps(
                {
                    "expected_plan_fingerprint": plan_a["plan_fingerprint"],
                    "confirmation_token": conf_token,
                    "explicit_confirmation": True,
                }
            ).encode("utf-8"),
        )
        assert st_exec == 200
        assert "no-store" in hdrs_exec.get("cache-control", "").lower()
        assert exec_body["status"] == "completed"
        assert exec_body["metadata_deleted"] is True
        assert exec_body["cleanup_complete"] is True
        op_id = str(exec_body["operation_id"])

        st_op, op_body, _ = _http("GET", f"/api/v1/deletion-operations/{op_id}")
        assert st_op == 200 and op_body["status"] == "completed"

        # 10-14: Dataset A gone, Dataset B discoverable, preview functional, checksums untouched
        assert _http("GET", f"/api/v1/datasets/{ds_a}")[0] == 404
        assert not (cfg.layout.snapshots_dir / ds_a).exists()
        assert not (cfg.layout.outputs_dir / ds_a).exists()
        assert _http("GET", f"/api/v1/datasets/{ds_b}")[0] == 200
        st_prev, prev_body, _ = _http("GET", f"/api/v1/materializations/{mat_b_id}/preview")
        assert st_prev == 200 and prev_body["returned_rows"] == 1
        assert {
            k: v for k, v in _snapshot_file_hashes(cfg.layout.root).items() if f"/{ds_b}/" in k
        } == b_hashes_before

        # 15-17: Replay does not delete Dataset B; journal minimized; logs sanitized; staging clean
        st_replay, replay_body, _ = _http(
            "POST",
            f"/api/v1/datasets/{ds_b}/deletion-execution",
            headers={**mut, "Content-Type": "application/json"},
            body=json.dumps(
                {
                    "expected_plan_fingerprint": plan_a["plan_fingerprint"],
                    "confirmation_token": conf_token,
                    "explicit_confirmation": True,
                }
            ).encode("utf-8"),
        )
        assert st_replay == 409
        assert _http("GET", f"/api/v1/datasets/{ds_b}")[0] == 200
        assert not [p for p in cfg.layout.staging_dir.iterdir() if p.name.startswith("del_")]
        assert (
            list_deletion_operation_artifacts_tx(
                app.state.session_factory, DeletionOperationId(op_id)
            )
            == ()
        )
        assert conf_token not in log_stream.getvalue()
        assert "a_orders.csv" not in log_stream.getvalue()
    finally:
        server.should_exit = True
        thread.join(timeout=5)
