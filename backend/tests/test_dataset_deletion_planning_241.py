"""Part 2.4.1 non-destructive dataset deletion planning, safety, and authorization tests."""

from __future__ import annotations

import datetime as dt
import hashlib
import http.client
import io
import json
import os
import secrets
import socket
import threading
import time
import zipfile
from pathlib import Path
from uuid import uuid4

import pytest
import uvicorn
from fastapi.testclient import TestClient
from sqlalchemy import func, select, update

from lighthouse_engine.api import create_app
from lighthouse_engine.application.deletion import (
    authorize_dataset_deletion,
    generate_dataset_deletion_plan,
    revalidate_deletion_authorization,
)
from lighthouse_engine.config import AppConfig, DeletionPlanningPolicy
from lighthouse_engine.domain.deletion import (
    DeletionEligibility,
    issue_deletion_confirmation_token,
    verify_deletion_confirmation_token,
)
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    MaterializationId,
    SnapshotId,
)
from lighthouse_engine.errors import InvalidConfigurationError, InvalidDeletionAuthorizationError
from lighthouse_engine.infrastructure.database import (
    ArtifactORM,
    ConnectorMaterializationORM,
    DatasetORM,
    IngestionRecordORM,
    SourceSnapshotORM,
    create_artifact,
    create_dataset,
    create_source_snapshot,
    initialize_database,
    record_failed_materialization_tx,
    session_scope,
)
from lighthouse_engine.infrastructure.storage.artifacts import (
    ArtifactCategory,
    build_owned_artifact_relative_path,
    write_exclusive_artifact_bytes,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import WorkspaceIngestionLock


def _cfg(
    tmp_path: Path,
    name: str = "ws",
    *,
    trusted_origins: tuple[str, ...] = ("http://127.0.0.1:5173",),
    deletion_policy: DeletionPlanningPolicy | None = None,
) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        trusted_origins=trusted_origins,
        deletion_policy=deletion_policy,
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
            '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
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
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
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


def test_deletion_policy_validation() -> None:
    policy = DeletionPlanningPolicy()
    assert policy.confirmation_token_ttl_seconds == 600
    assert policy.max_dependency_records == 10_000
    assert policy.plan_version == "1"
    assert policy.token_version == 1

    with pytest.raises(InvalidConfigurationError):
        DeletionPlanningPolicy(confirmation_token_ttl_seconds=0)
    with pytest.raises(InvalidConfigurationError):
        DeletionPlanningPolicy(signing_secret_bytes=16)
    with pytest.raises(InvalidConfigurationError):
        DeletionPlanningPolicy(max_dependency_records=0)
    with pytest.raises(InvalidConfigurationError):
        DeletionPlanningPolicy(plan_version="  ")


def test_deletion_plan_multi_snapshot_succeeded_failed_and_reserved_categories(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path)
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        hdrs = _mut_headers(client)
        r1 = _ingest_bytes(
            client,
            headers=hdrs,
            filename="v1.csv",
            data=b"id,val\n1,a\n",
            idem_key="idem-241-multi-1",
            dataset_name="Customers",
        )
        ds_id = str(r1["dataset_id"])
        snap1 = str(r1["snapshot_id"])

        _materialize(client, headers=hdrs, snapshot_id=snap1, payload={"source_format": "csv"})

        r2 = _ingest_bytes(
            client,
            headers=hdrs,
            filename="v2.csv",
            data=b"id,val\n1,a\n2,b\n",
            idem_key="idem-241-multi-2",
            dataset_id=ds_id,
        )
        snap2 = str(r2["snapshot_id"])
        snap2_art = str(r2["artifact_id"])
        snap2_sha = str(r2["sha256_hex"])
        record_failed_materialization_tx(
            app.state.session_factory,
            materialization_id=MaterializationId(f"mat_{uuid4().hex[:12]}"),
            dataset_id=DatasetId(ds_id),
            source_snapshot_id=SnapshotId(snap2),
            source_artifact_id=ArtifactId(snap2_art),
            source_sha256_hex=snap2_sha,
            connector_version="connector_v1",
            canonical_version="canonical_v1",
            source_format="csv",
            config_fingerprint="a" * 64,
            config_json="{}",
            diagnostics_json="[]",
            error_code="CONNECTOR_VALIDATION_FAILED",
            created_at_utc=dt.datetime.now(dt.UTC),
            completed_at_utc=dt.datetime.now(dt.UTC),
        )

        # Register an additional owned artifact in a reserved future category ('preview')
        extra_art_id = ArtifactId(f"art_{uuid4().hex[:12]}")
        extra_payload = b"cached-preview"
        extra_rel = build_owned_artifact_relative_path(
            ArtifactCategory.PREVIEW,
            dataset_id=DatasetId(ds_id),
            artifact_id=extra_art_id,
            extension="parquet",
        )
        write_exclusive_artifact_bytes(cfg.layout, extra_rel, extra_payload)
        with session_scope(app.state.session_factory) as session:
            create_artifact(
                session,
                artifact_id=extra_art_id,
                dataset_id=DatasetId(ds_id),
                category=str(ArtifactCategory.PREVIEW),
                relative_path=extra_rel.as_posix(),
                sha256_hex=hashlib.sha256(extra_payload).hexdigest(),
                byte_size=len(extra_payload),
                now_utc=dt.datetime.now(dt.UTC),
            )

        counts_before = _snapshot_db_counts(app.state.session_factory)
        hashes_before = _snapshot_file_hashes(cfg.layout.root)

        plan_resp = client.get(
            f"/api/v1/datasets/{ds_id}/deletion-plan",
            headers={"Origin": "http://127.0.0.1:5173"},
        )
        assert plan_resp.status_code == 200
        assert "no-store" in plan_resp.headers.get("cache-control", "").lower()
        body = plan_resp.json()
        assert body["dataset_id"] == ds_id
        assert body["eligibility"] == "eligible_with_warnings"
        assert body["execution_available"] is True
        assert body["deletion_supported"] is True
        assert body["verification_level"] == "level_1_presence_and_ownership"

        impact = body["impact"]
        assert impact["dataset_count"] == 1
        assert impact["source_snapshot_count"] == 2
        assert impact["ingestion_record_count"] == 2
        assert impact["materialization_count"] == 2
        assert impact["succeeded_materialization_count"] == 1
        assert impact["failed_materialization_count"] == 1
        assert impact["total_artifact_count"] == 4
        assert impact["artifact_counts_by_category"] == {
            "canonical_dataset": 1,
            "preview": 1,
            "source_snapshot": 2,
        }
        assert impact["present_artifact_count"] == 4
        assert impact["blocked_artifact_count"] == 0
        assert impact["observed_file_bytes"] == impact["registered_artifact_bytes"]
        assert impact["reclaimable_storage_guarantee"] == "not_guaranteed"
        assert any(w["code"] == "RESERVED_CATEGORY_ARTIFACT" for w in body["warnings"])

        plan_resp2 = client.get(f"/api/v1/datasets/{ds_id}/deletion-plan")
        assert plan_resp2.status_code == 200
        assert plan_resp2.json()["plan_fingerprint"] == body["plan_fingerprint"]

        assert _snapshot_db_counts(app.state.session_factory) == counts_before
        assert _snapshot_file_hashes(cfg.layout.root) == hashes_before


def test_deletion_planning_avoids_full_sha256_hashing(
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
            filename="nohash.csv",
            data=b"col\nval\n",
            idem_key="idem-241-nohash",
        )
        ds_id = str(r["dataset_id"])

        def _boom(*args: object, **kwargs: object) -> object:
            raise AssertionError("Full SHA-256 checksum hashing must not run during planning!")

        monkeypatch.setattr(
            "lighthouse_engine.infrastructure.storage.integrity.compute_file_integrity",
            _boom,
        )
        monkeypatch.setattr(
            "lighthouse_engine.infrastructure.storage.integrity.verify_file_integrity",
            _boom,
        )
        monkeypatch.setattr(
            "lighthouse_engine.infrastructure.storage.integrity.open_verified_file_handle",
            _boom,
        )
        resp = client.get(f"/api/v1/datasets/{ds_id}/deletion-plan")
        assert resp.status_code == 200
        assert resp.json()["eligibility"] == "eligible"


def test_same_content_across_two_datasets_does_not_block_or_create_staleness(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path)
    app = create_app(cfg, configure_app_logging=False)
    shared_csv = b"k,v\n1,same\n"
    with TestClient(app) as client:
        hdrs = _mut_headers(client)
        ds_a = str(
            _ingest_bytes(
                client,
                headers=hdrs,
                filename="a.csv",
                data=shared_csv,
                idem_key="idem-241-shared-a",
                dataset_name="Dataset A",
            )["dataset_id"]
        )
        plan_a1 = client.get(f"/api/v1/datasets/{ds_a}/deletion-plan").json()
        assert plan_a1["eligibility"] == "eligible"
        assert plan_a1["impact"]["same_content_other_dataset_artifact_count"] == 0

        _ingest_bytes(
            client,
            headers=hdrs,
            filename="b.csv",
            data=shared_csv,
            idem_key="idem-241-shared-b",
            dataset_name="Dataset B",
        )
        plan_a2 = client.get(f"/api/v1/datasets/{ds_a}/deletion-plan").json()
        assert plan_a2["eligibility"] == "eligible"
        assert plan_a2["impact"]["same_content_other_dataset_artifact_count"] == 1
        assert plan_a2["plan_fingerprint"] == plan_a1["plan_fingerprint"]


def test_missing_and_size_mismatched_artifacts_warn_and_remain_authorizable(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path)
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        hdrs = _mut_headers(client)
        r = _ingest_bytes(
            client,
            headers=hdrs,
            filename="warn.csv",
            data=b"a,b\n1,2\n",
            idem_key="idem-241-warn-1",
            dataset_name="Warn DS",
        )
        ds_id = str(r["dataset_id"])
        snap_id = str(r["snapshot_id"])
        mat = _materialize(
            client,
            headers=hdrs,
            snapshot_id=snap_id,
            payload={"source_format": "csv"},
        )
        assert mat["materialization_id"]

        plan_clean = client.get(f"/api/v1/datasets/{ds_id}/deletion-plan").json()

        parquet_files = list((cfg.layout.outputs_dir / ds_id / "canonical").glob("*.parquet"))
        assert len(parquet_files) == 1
        parquet_files[0].unlink()

        plan_missing = client.get(f"/api/v1/datasets/{ds_id}/deletion-plan").json()
        assert plan_missing["eligibility"] == "eligible_with_warnings"
        assert plan_missing["impact"]["missing_artifact_count"] == 1
        assert plan_missing["plan_fingerprint"] != plan_clean["plan_fingerprint"]
        assert any(w["code"] == "ARTIFACT_MISSING" for w in plan_missing["warnings"])

        src_files = list((cfg.layout.snapshots_dir / ds_id).glob("*.csv"))
        assert len(src_files) == 1
        src_files[0].write_bytes(b"a,b\n1,2\n3,4\n")

        plan_both = client.get(f"/api/v1/datasets/{ds_id}/deletion-plan").json()
        assert plan_both["eligibility"] == "eligible_with_warnings"
        assert plan_both["impact"]["missing_artifact_count"] == 1
        assert plan_both["impact"]["size_mismatch_artifact_count"] == 1
        codes = {w["code"] for w in plan_both["warnings"]}
        assert {"ARTIFACT_MISSING", "ARTIFACT_SIZE_MISMATCH"} <= codes
        assert plan_both["plan_fingerprint"] != plan_missing["plan_fingerprint"]

        auth_resp = client.post(
            f"/api/v1/datasets/{ds_id}/deletion-authorization",
            headers={**hdrs, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": plan_both["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        )
        assert auth_resp.status_code == 200
        auth_body = auth_resp.json()
        assert auth_body["eligibility"] == "eligible_with_warnings"
        assert auth_body["execution_available"] is True
        assert auth_body["deletion_supported"] is True


def test_safety_blockers_block_plan_and_reject_authorization(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Symlink / junction escape detection -> ARTIFACT_UNSAFE_PATH
    cfg_sym = _cfg(tmp_path, "ws_sym")
    app_sym = create_app(cfg_sym, configure_app_logging=False)
    with TestClient(app_sym) as client:
        hdrs = _mut_headers(client)
        r = _ingest_bytes(
            client,
            headers=hdrs,
            filename="sym.csv",
            data=b"x\n1\n",
            idem_key="idem-241-sym",
        )
        ds_id = str(r["dataset_id"])
        snap_file = next((cfg_sym.layout.snapshots_dir / ds_id).glob("*.csv"))

        # Try native symlink if OS privilege permits; otherwise test Path.is_junction detection
        real_is_junction = Path.is_junction
        created_real_link = False
        outside_file = tmp_path / "outside_sym.csv"
        outside_file.write_bytes(b"x\n1\n")
        try:
            snap_file.unlink()
            os.symlink(outside_file, snap_file)
            created_real_link = True
        except OSError:
            snap_file.write_bytes(b"x\n1\n")

        if not created_real_link:

            def _fake_junction(self: Path) -> bool:
                if self.name == snap_file.name:
                    return True
                return real_is_junction(self)

            monkeypatch.setattr(Path, "is_junction", _fake_junction)

        plan_sym = client.get(f"/api/v1/datasets/{ds_id}/deletion-plan").json()
        monkeypatch.undo()
        assert plan_sym["eligibility"] == "blocked"
        assert plan_sym["blockers"][0]["code"] == "ARTIFACT_UNSAFE_PATH"

        # Restore safety guard during authorization check as well
        if not created_real_link:

            def _fake_junction_auth(self: Path) -> bool:
                if self.name == snap_file.name:
                    return True
                return real_is_junction(self)

            monkeypatch.setattr(Path, "is_junction", _fake_junction_auth)
        auth_blocked = client.post(
            f"/api/v1/datasets/{ds_id}/deletion-authorization",
            headers={**hdrs, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": plan_sym["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        )
        monkeypatch.undo()
        assert auth_blocked.status_code == 409
        assert auth_blocked.json()["error"]["code"] == "DELETION_BLOCKED"

    # 2. Traversal relative path stored in metadata -> ARTIFACT_UNSAFE_PATH
    cfg_trav = _cfg(tmp_path, "ws_trav")
    app_trav = create_app(cfg_trav, configure_app_logging=False)
    with TestClient(app_trav) as client:
        hdrs = _mut_headers(client)
        r = _ingest_bytes(
            client,
            headers=hdrs,
            filename="trav.csv",
            data=b"x\n1\n",
            idem_key="idem-241-trav",
        )
        ds_id = str(r["dataset_id"])
        art_id = str(r["artifact_id"])
        with session_scope(app_trav.state.session_factory) as session:
            session.execute(
                update(ArtifactORM)
                .where(ArtifactORM.id == art_id)
                .values(relative_path="../escape.csv")
            )
        plan_trav = client.get(f"/api/v1/datasets/{ds_id}/deletion-plan").json()
        assert plan_trav["eligibility"] == "blocked"
        assert plan_trav["blockers"][0]["code"] == "ARTIFACT_UNSAFE_PATH"

    # 3. Hard-link collision (st_nlink > 1) -> ARTIFACT_UNSAFE_OWNERSHIP
    cfg_hl = _cfg(tmp_path, "ws_hl")
    app_hl = create_app(cfg_hl, configure_app_logging=False)
    with TestClient(app_hl) as client:
        hdrs = _mut_headers(client)
        r = _ingest_bytes(
            client,
            headers=hdrs,
            filename="hl.csv",
            data=b"x\n1\n",
            idem_key="idem-241-hl",
        )
        ds_id = str(r["dataset_id"])
        snap_file = next((cfg_hl.layout.snapshots_dir / ds_id).glob("*.csv"))
        # Try native hard link if sandbox permits; otherwise test st_nlink > 1 detection
        hl_created = False
        try:
            os.link(snap_file, tmp_path / "external_hardlink.csv")
            hl_created = True
        except OSError:
            real_lstat_hl = os.lstat

            def _multi_link_lstat(path: object, *args: object, **kwargs: object) -> os.stat_result:
                res = real_lstat_hl(path)  # type: ignore[arg-type]
                if str(path) == str(snap_file):
                    return os.stat_result(
                        (
                            res.st_mode,
                            res.st_ino,
                            res.st_dev,
                            2,
                            res.st_uid,
                            res.st_gid,
                            res.st_size,
                            int(res.st_atime),
                            int(res.st_mtime),
                            int(res.st_ctime),
                        )
                    )
                return res

            monkeypatch.setattr(os, "lstat", _multi_link_lstat)

        plan_hl = client.get(f"/api/v1/datasets/{ds_id}/deletion-plan").json()
        if not hl_created:
            monkeypatch.undo()
        assert plan_hl["eligibility"] == "blocked"
        assert any(b["code"] == "ARTIFACT_UNSAFE_OWNERSHIP" for b in plan_hl["blockers"])

    # 4. Unexpected filesystem object type (directory instead of regular file)
    cfg_dir = _cfg(tmp_path, "ws_dir")
    app_dir = create_app(cfg_dir, configure_app_logging=False)
    with TestClient(app_dir) as client:
        hdrs = _mut_headers(client)
        r = _ingest_bytes(
            client,
            headers=hdrs,
            filename="dir.csv",
            data=b"x\n1\n",
            idem_key="idem-241-dir",
        )
        ds_id = str(r["dataset_id"])
        snap_file = next((cfg_dir.layout.snapshots_dir / ds_id).glob("*.csv"))
        snap_file.unlink()
        snap_file.mkdir()
        plan_dir = client.get(f"/api/v1/datasets/{ds_id}/deletion-plan").json()
        assert plan_dir["eligibility"] == "blocked"
        assert any(b["code"] == "ARTIFACT_UNSUPPORTED_OBJECT" for b in plan_dir["blockers"])

    # 5. Inaccessible file (PermissionError on os.lstat) -> ARTIFACT_INACCESSIBLE
    cfg_perm = _cfg(tmp_path, "ws_perm")
    app_perm = create_app(cfg_perm, configure_app_logging=False)
    with TestClient(app_perm) as client:
        hdrs = _mut_headers(client)
        r = _ingest_bytes(
            client,
            headers=hdrs,
            filename="perm.csv",
            data=b"x\n1\n",
            idem_key="idem-241-perm",
        )
        ds_id = str(r["dataset_id"])
        real_lstat = os.lstat

        def _deny_csv(path: object, *args: object, **kwargs: object) -> os.stat_result:
            if str(path).endswith(".csv"):
                raise PermissionError("simulated permission denied")
            return real_lstat(path)  # type: ignore[arg-type]

        monkeypatch.setattr(os, "lstat", _deny_csv)
        plan_perm = client.get(f"/api/v1/datasets/{ds_id}/deletion-plan").json()
        monkeypatch.undo()
        assert plan_perm["eligibility"] == "blocked"
        assert any(b["code"] == "ARTIFACT_INACCESSIBLE" for b in plan_perm["blockers"])


def test_cross_dataset_reference_and_unexpected_location_block_deletion(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path)
    cfg.initialize_workspace()
    _, sf = initialize_database(cfg)
    now = dt.datetime.now(dt.UTC)
    ds_a = DatasetId(f"ds_{uuid4().hex[:12]}")
    ds_b = DatasetId(f"ds_{uuid4().hex[:12]}")
    art_a = ArtifactId(f"art_{uuid4().hex[:12]}")
    snap_a = SnapshotId(f"snap_{uuid4().hex[:12]}")

    # Deliberately place DS A's artifact in an unauthorized subdirectory for source_snapshot
    wrong_rel = Path("orphan_artifacts") / ds_a.value / f"{art_a.value}.csv"
    payload = b"a\n1\n"
    write_exclusive_artifact_bytes(cfg.layout, wrong_rel, payload)
    sha = hashlib.sha256(payload).hexdigest()

    with session_scope(sf) as session:
        create_dataset(session, dataset_id=ds_a, name="Dataset A", now_utc=now)
        create_dataset(session, dataset_id=ds_b, name="Dataset B", now_utc=now)
        create_artifact(
            session,
            artifact_id=art_a,
            dataset_id=ds_a,
            category=str(ArtifactCategory.SOURCE_SNAPSHOT),
            relative_path=wrong_rel.as_posix(),
            sha256_hex=sha,
            byte_size=len(payload),
            now_utc=now,
        )
        create_source_snapshot(
            session,
            snapshot_id=snap_a,
            dataset_id=ds_a,
            source_artifact_id=art_a,
            original_filename="a.csv",
            source_format="csv",
            sha256_hex=sha,
            byte_size=len(payload),
            now_utc=now,
        )
    record_failed_materialization_tx(
        sf,
        materialization_id=MaterializationId(f"mat_{uuid4().hex[:12]}"),
        dataset_id=ds_b,
        source_snapshot_id=snap_a,
        source_artifact_id=art_a,
        source_sha256_hex=sha,
        connector_version="connector_v1",
        canonical_version="canonical_v1",
        source_format="csv",
        config_fingerprint="b" * 64,
        config_json="{}",
        diagnostics_json="[]",
        error_code="WORKER_FAILED",
        created_at_utc=now,
        completed_at_utc=now,
    )

    plan = generate_dataset_deletion_plan(cfg, sf, dataset_id=ds_a)
    assert plan.eligibility == DeletionEligibility.BLOCKED
    blocker_codes = {b.code for b in plan.blockers}
    assert "CROSS_DATASET_MATERIALIZATION_REFERENCE" in blocker_codes
    assert "ARTIFACT_UNSAFE_OWNERSHIP" in blocker_codes


def test_bounded_dependency_limit_raises_clear_conflict(tmp_path: Path) -> None:
    cfg = _cfg(
        tmp_path,
        deletion_policy=DeletionPlanningPolicy(max_dependency_records=3, max_public_warnings=1),
    )
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        hdrs = _mut_headers(client)
        r = _ingest_bytes(
            client,
            headers=hdrs,
            filename="cap.csv",
            data=b"x\n1\n",
            idem_key="idem-241-cap-1",
        )
        ds_id = str(r["dataset_id"])
        _ingest_bytes(
            client,
            headers=hdrs,
            filename="cap2.csv",
            data=b"x\n2\n",
            idem_key="idem-241-cap-2",
            dataset_id=ds_id,
        )
        resp = client.get(f"/api/v1/datasets/{ds_id}/deletion-plan")
        assert resp.status_code == 409
        assert resp.json()["error"]["code"] == "DELETION_BLOCKED"


def test_confirmation_token_cryptographic_contract_and_revalidation(tmp_path: Path) -> None:
    secret_a = secrets.token_bytes(32)
    secret_b = secrets.token_bytes(32)
    ds_id = "ds_1234567890abcdef"
    fp = "c" * 64
    now = 1_700_000_000.0

    token, claims = issue_deletion_confirmation_token(
        signing_secret=secret_a,
        dataset_id=ds_id,
        plan_fingerprint=fp,
        ttl_seconds=600,
        clock=lambda: now,
    )
    assert claims.expires_at_epoch == 1_700_000_600
    assert claims.purpose == "dataset_deletion"

    verified = verify_deletion_confirmation_token(
        token,
        signing_secret=secret_a,
        expected_dataset_id=ds_id,
        expected_plan_fingerprint=fp,
        clock=lambda: now + 599,
    )
    assert verified == claims

    with pytest.raises(InvalidDeletionAuthorizationError):
        verify_deletion_confirmation_token(
            token,
            signing_secret=secret_a,
            expected_dataset_id=ds_id,
            expected_plan_fingerprint=fp,
            clock=lambda: now + 600,
        )

    with pytest.raises(InvalidDeletionAuthorizationError):
        verify_deletion_confirmation_token(
            token,
            signing_secret=secret_b,
            expected_dataset_id=ds_id,
            expected_plan_fingerprint=fp,
            clock=lambda: now + 10,
        )

    with pytest.raises(InvalidDeletionAuthorizationError):
        verify_deletion_confirmation_token(
            token,
            signing_secret=secret_a,
            expected_dataset_id="ds_other",
            expected_plan_fingerprint=fp,
            clock=lambda: now + 10,
        )
    with pytest.raises(InvalidDeletionAuthorizationError):
        verify_deletion_confirmation_token(
            token,
            signing_secret=secret_a,
            expected_dataset_id=ds_id,
            expected_plan_fingerprint="d" * 64,
            clock=lambda: now + 10,
        )

    tampered = token[:-1] + ("A" if token[-1] != "A" else "B")
    with pytest.raises(InvalidDeletionAuthorizationError):
        verify_deletion_confirmation_token(
            tampered,
            signing_secret=secret_a,
            expected_dataset_id=ds_id,
            expected_plan_fingerprint=fp,
            clock=lambda: now + 10,
        )

    cfg = _cfg(tmp_path)
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        hdrs = _mut_headers(client)
        ing = _ingest_bytes(
            client,
            headers=hdrs,
            filename="reval.csv",
            data=b"a\n1\n",
            idem_key="idem-241-reval",
            dataset_name="Original",
        )
        real_ds = DatasetId(str(ing["dataset_id"]))
        plan, grant = authorize_dataset_deletion(
            cfg,
            app.state.session_factory,
            dataset_id=real_ds,
            expected_plan_fingerprint=generate_dataset_deletion_plan(
                cfg, app.state.session_factory, dataset_id=real_ds
            ).plan_fingerprint,
            explicit_confirmation=True,
            signing_secret=secret_a,
            wall_clock=lambda: now,
        )
        assert plan.dataset_id == str(real_ds)

        reval_ok = revalidate_deletion_authorization(
            cfg,
            app.state.session_factory,
            dataset_id=real_ds,
            confirmation_token=grant.confirmation_token,
            signing_secret=secret_a,
            wall_clock=lambda: now + 5,
        )
        assert reval_ok.plan.plan_fingerprint == plan.plan_fingerprint

        with session_scope(app.state.session_factory) as session:
            session.execute(
                update(DatasetORM)
                .where(DatasetORM.id == str(real_ds))
                .values(name="Renamed", updated_at_utc=dt.datetime.now(dt.UTC))
            )
        with pytest.raises(InvalidDeletionAuthorizationError):
            revalidate_deletion_authorization(
                cfg,
                app.state.session_factory,
                dataset_id=real_ds,
                confirmation_token=grant.confirmation_token,
                signing_secret=secret_a,
                wall_clock=lambda: now + 10,
            )


def test_workspace_lock_conflict_and_security_headers_and_log_privacy(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path)
    log_stream = io.StringIO()
    app = create_app(cfg, configure_app_logging=True, logger_stream=log_stream)
    with TestClient(app) as client:
        hdrs = _mut_headers(client)
        ing = _ingest_bytes(
            client,
            headers=hdrs,
            filename="sec.csv",
            data=b"k,v\n1,2\n",
            idem_key="idem-241-sec",
            dataset_name="SensitiveInternalName",
        )
        ds_id = str(ing["dataset_id"])

        plan_resp = client.get(f"/api/v1/datasets/{ds_id}/deletion-plan")
        assert plan_resp.status_code == 200
        fp = str(plan_resp.json()["plan_fingerprint"])

        with WorkspaceIngestionLock(cfg.layout, operation_id="op_busy_test"):
            busy_plan = client.get(f"/api/v1/datasets/{ds_id}/deletion-plan")
            assert busy_plan.status_code == 409
            assert busy_plan.json()["error"]["code"] == "DELETION_BUSY"

            busy_auth = client.post(
                f"/api/v1/datasets/{ds_id}/deletion-authorization",
                headers={**hdrs, "Content-Type": "application/json"},
                json={"expected_plan_fingerprint": fp, "explicit_confirmation": True},
            )
            assert busy_auth.status_code == 409
            assert busy_auth.json()["error"]["code"] == "DELETION_BUSY"

            assert client.get("/api/v1/health").status_code == 200
            assert client.get("/api/v1/datasets").status_code == 200

        ok_auth = client.post(
            f"/api/v1/datasets/{ds_id}/deletion-authorization",
            headers={**hdrs, "Content-Type": "application/json"},
            json={"expected_plan_fingerprint": fp, "explicit_confirmation": True},
        )
        assert ok_auth.status_code == 200
        token = str(ok_auth.json()["confirmation_token"])
        assert "no-store" in ok_auth.headers.get("cache-control", "").lower()

        bad_origin = client.get(
            f"/api/v1/datasets/{ds_id}/deletion-plan",
            headers={"Origin": "https://evil.example"},
        )
        assert bad_origin.status_code == 403
        assert "no-store" in bad_origin.headers.get("cache-control", "").lower()

        bad_sec_fetch = client.get(
            f"/api/v1/datasets/{ds_id}/deletion-plan",
            headers={"Sec-Fetch-Site": "cross-site"},
        )
        assert bad_sec_fetch.status_code == 403

        no_mut = client.post(
            f"/api/v1/datasets/{ds_id}/deletion-authorization",
            headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
            json={"expected_plan_fingerprint": fp, "explicit_confirmation": True},
        )
        assert no_mut.status_code == 403
        assert "no-store" in no_mut.headers.get("cache-control", "").lower()

        no_confirm = client.post(
            f"/api/v1/datasets/{ds_id}/deletion-authorization",
            headers={**hdrs, "Content-Type": "application/json"},
            json={"expected_plan_fingerprint": fp, "explicit_confirmation": False},
        )
        assert no_confirm.status_code == 400
        assert "no-store" in no_confirm.headers.get("cache-control", "").lower()

        extra_field = client.post(
            f"/api/v1/datasets/{ds_id}/deletion-authorization",
            headers={**hdrs, "Content-Type": "application/json"},
            json={"expected_plan_fingerprint": fp, "explicit_confirmation": True, "force": True},
        )
        assert extra_field.status_code == 422

        missing_ds = client.get(f"/api/v1/datasets/ds_{'0' * 12}/deletion-plan")
        assert missing_ds.status_code == 404

        bad_id = client.get("/api/v1/datasets/bad.id!/deletion-plan")
        assert bad_id.status_code == 400
        assert bad_id.json()["error"]["code"] == "INVALID_IDENTIFIER"
        assert client.get("/api/v1/datasets/CON/deletion-plan").status_code == 400

        assert client.delete(f"/api/v1/datasets/{ds_id}").status_code == 405

        logs = log_stream.getvalue()
        assert "DELETION_PLAN_GENERATED" in logs
        assert "DELETION_AUTHORIZED" in logs
        assert token not in logs
        assert "SensitiveInternalName" not in logs
        assert str(cfg.layout.snapshots_dir) not in logs


def test_live_http_deletion_planning_and_authorization_lifecycle(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "live_241")
    app = create_app(cfg, configure_app_logging=False)

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        port = int(s.getsockname()[1])

    server = uvicorn.Server(
        uvicorn.Config(
            app,
            host="127.0.0.1",
            port=port,
            log_level="warning",
            access_log=False,
        )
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
            return (
                int(resp.status),
                dict(parsed),
                {k.lower(): v for k, v in resp.getheaders()},
            )
        finally:
            conn.close()

    try:
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and not server.started:
            time.sleep(0.05)
        assert server.started, "Live Uvicorn server failed to start."
        st_ready, body_ready, _ = _http("GET", "/api/v1/health/ready")
        assert st_ready == 200 and body_ready.get("status") == "ready"

        st_tok, body_tok, _ = _http(
            "GET",
            "/api/v1/security/mutation-token",
            headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
        )
        assert st_tok == 200
        tok = str(body_tok["token"])
        base_mut = {
            "Origin": "http://127.0.0.1:5173",
            "X-Lighthouse-Request": "1",
            "X-Lighthouse-Mutation-Token": tok,
        }

        st_ing, body_ing, _ = _http(
            "POST",
            "/api/v1/datasets/ingest",
            headers={
                **base_mut,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": "orders.csv",
                "Idempotency-Key": "live-241-csv-key",
            },
            body=b"order_id,amount\n101,19.99\n",
        )
        assert st_ing == 201
        ds_csv = str(body_ing["dataset_id"])
        snap_csv = str(body_ing["snapshot_id"])

        st_mat, _, _ = _http(
            "POST",
            f"/api/v1/source-snapshots/{snap_csv}/materialize",
            headers={**base_mut, "Content-Type": "application/json"},
            body=b'{"source_format":"csv"}',
        )
        assert st_mat == 201

        xlsx_bytes = _build_minimal_xlsx_bytes()
        st_x, body_x, _ = _http(
            "POST",
            "/api/v1/datasets/ingest",
            headers={
                **base_mut,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": "orders.xlsx",
                "Idempotency-Key": "live-241-xlsx-key",
            },
            body=xlsx_bytes,
        )
        assert st_x == 201
        ds_xlsx = str(body_x["dataset_id"])
        snap_xlsx = str(body_x["snapshot_id"])
        st_xmat, _, _ = _http(
            "POST",
            f"/api/v1/source-snapshots/{snap_xlsx}/materialize",
            headers={**base_mut, "Content-Type": "application/json"},
            body=b'{"source_format":"xlsx","xlsx_sheet_name":"Orders"}',
        )
        assert st_xmat == 201

        st_p1, p1, hdrs_p1 = _http("GET", f"/api/v1/datasets/{ds_csv}/deletion-plan")
        st_p2, p2, _ = _http("GET", f"/api/v1/datasets/{ds_csv}/deletion-plan")
        assert st_p1 == 200 and st_p2 == 200
        assert p1["plan_fingerprint"] == p2["plan_fingerprint"]
        assert "no-store" in hdrs_p1.get("cache-control", "").lower()
        assert p1["execution_available"] is True and p1["deletion_supported"] is True

        st_px, px, _ = _http("GET", f"/api/v1/datasets/{ds_xlsx}/deletion-plan")
        assert st_px == 200 and px["eligibility"] == "eligible"

        st_auth, auth_body, hdrs_auth = _http(
            "POST",
            f"/api/v1/datasets/{ds_csv}/deletion-authorization",
            headers={**base_mut, "Content-Type": "application/json"},
            body=json.dumps(
                {
                    "expected_plan_fingerprint": p1["plan_fingerprint"],
                    "explicit_confirmation": True,
                }
            ).encode("utf-8"),
        )
        assert st_auth == 200
        assert "no-store" in hdrs_auth.get("cache-control", "").lower()
        assert auth_body["execution_available"] is True
        assert auth_body["deletion_supported"] is True
        assert isinstance(auth_body["confirmation_token"], str)

        st_spoof, _, _ = _http(
            "POST",
            f"/api/v1/datasets/{ds_csv}/deletion-authorization",
            headers={
                "Origin": "https://attacker.example",
                "X-Lighthouse-Request": "1",
                "X-Lighthouse-Mutation-Token": tok,
                "Content-Type": "application/json",
            },
            body=json.dumps(
                {
                    "expected_plan_fingerprint": p1["plan_fingerprint"],
                    "explicit_confirmation": True,
                }
            ).encode("utf-8"),
        )
        assert st_spoof == 403

        st_v2, _, _ = _http(
            "POST",
            "/api/v1/datasets/ingest",
            headers={
                **base_mut,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": "orders_v2.csv",
                "X-Lighthouse-Dataset-Id": ds_csv,
                "Idempotency-Key": "live-241-csv-v2-key",
            },
            body=b"order_id,amount\n101,19.99\n102,5.00\n",
        )
        assert st_v2 == 201

        st_stale, body_stale, _ = _http(
            "POST",
            f"/api/v1/datasets/{ds_csv}/deletion-authorization",
            headers={**base_mut, "Content-Type": "application/json"},
            body=json.dumps(
                {
                    "expected_plan_fingerprint": p1["plan_fingerprint"],
                    "explicit_confirmation": True,
                }
            ).encode("utf-8"),
        )
        assert st_stale == 409
        assert body_stale["error"]["code"] == "STALE_DELETION_PLAN"  # type: ignore[index]

        st_p3, p3, _ = _http("GET", f"/api/v1/datasets/{ds_csv}/deletion-plan")
        assert st_p3 == 200 and p3["plan_fingerprint"] != p1["plan_fingerprint"]
        st_auth2, auth_body2, _ = _http(
            "POST",
            f"/api/v1/datasets/{ds_csv}/deletion-authorization",
            headers={**base_mut, "Content-Type": "application/json"},
            body=json.dumps(
                {
                    "expected_plan_fingerprint": p3["plan_fingerprint"],
                    "explicit_confirmation": True,
                }
            ).encode("utf-8"),
        )
        assert st_auth2 == 200
        assert auth_body2["plan_fingerprint"] == p3["plan_fingerprint"]

        st_del, _, _ = _http("DELETE", f"/api/v1/datasets/{ds_csv}", headers=base_mut)
        assert st_del == 405

        counts = _snapshot_db_counts(app.state.session_factory)
        assert counts == {
            "datasets": 2,
            "snapshots": 3,
            "ingestions": 3,
            "artifacts": 5,
            "materializations": 2,
        }
        assert len(_snapshot_file_hashes(cfg.layout.root)) == 5
    finally:
        server.should_exit = True
        thread.join(timeout=5)
