# ruff: noqa: E501
"""Part 3.2.3 migration, deletion, concurrency, process-interruption, and resource tests."""

from __future__ import annotations

import ast
import asyncio
import datetime as dt
import hashlib
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import cast

import pytest
from alembic import command
from fastapi.testclient import TestClient
from sqlalchemy import inspect, text
from sqlalchemy.exc import IntegrityError

from lighthouse_engine.api import create_app
from lighthouse_engine.application.quality_assessment import (
    execute_manual_quality_assessment_async,
    execute_manual_quality_assessment_sync,
)
from lighthouse_engine.config import AppConfig, QualityAssessmentPolicy
from lighthouse_engine.domain.identifiers import (
    ProfileId,
)
from lighthouse_engine.domain.quality import QualityAssessmentConfiguration
from lighthouse_engine.errors import (
    QualityAssessmentBusyError,
    QualityAssessmentCancelledError,
)
from lighthouse_engine.infrastructure.database import (
    DbSessionFactory,
    build_alembic_config,
    create_sqlite_engine,
    dispose_engine,
    get_database_path,
    get_expected_head_revision,
    initialize_database,
    upgrade_database_to_head,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import WorkspaceIngestionLock


def _cfg(
    tmp_path: Path,
    name: str = "ws",
    *,
    quality_policy: QualityAssessmentPolicy | None = None,
) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        trusted_origins=("http://127.0.0.1:5173",),
        quality_assessment_policy=quality_policy or QualityAssessmentPolicy(),
    )


def _mut_headers(client: TestClient) -> dict[str, str]:
    tok = client.get(
        "/api/v1/security/mutation-token",
        headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
    )
    assert tok.status_code == 200
    return {
        "Origin": "http://127.0.0.1:5173",
        "X-Lighthouse-Request": "1",
        "X-Lighthouse-Mutation-Token": str(tok.json()["token"]),
    }


def _read_headers() -> dict[str, str]:
    return {"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"}


def _seed_profile(
    client: TestClient,
    *,
    headers: dict[str, str],
    filename: str = "rel.csv",
    csv_bytes: bytes = b"id,score,label\n1,10,ok\n2,20,bad\n",
    dataset_name: str = "Reliability Dataset",
    prefix: str = "rel",
) -> dict[str, str]:
    ing = client.post(
        "/api/v1/datasets/ingest",
        headers={
            **headers,
            "Content-Type": "application/octet-stream",
            "X-Lighthouse-Filename": filename,
            "X-Lighthouse-Dataset-Name": dataset_name,
            "Idempotency-Key": f"{prefix}-ing-{filename}",
        },
        content=csv_bytes,
    )
    assert ing.status_code in {200, 201}, ing.text
    ing_j = ing.json()
    mat = client.post(
        f"/api/v1/source-snapshots/{ing_j['snapshot_id']}/materialize",
        headers={**headers, "Content-Type": "application/json"},
        json={"source_format": "csv"},
    )
    assert mat.status_code in {200, 201}, mat.text
    mat_j = mat.json()
    prof = client.post(
        f"/api/v1/materializations/{mat_j['materialization_id']}/profiles",
        headers={**headers, "Content-Type": "application/json"},
        json={},
    )
    assert prof.status_code in {200, 201}, prof.text
    prof_j = prof.json()
    return {
        "dataset_id": str(ing_j["dataset_id"]),
        "snapshot_id": str(ing_j["snapshot_id"]),
        "materialization_id": str(mat_j["materialization_id"]),
        "profile_id": str(prof_j["profile_id"]),
    }


def test_alembic_migration_populated_constraints_and_safe_downgrade(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_mig")
    cfg.initialize_workspace()
    db_path = get_database_path(cfg)
    alembic_cfg = build_alembic_config(db_path)

    command.upgrade(alembic_cfg, "f1a2b3c4d5e6")
    now = dt.datetime.now(dt.UTC)

    eng_old = create_sqlite_engine(db_path)
    try:
        with eng_old.begin() as conn:
            for tag in ("a", "b"):
                conn.execute(
                    text(
                        "INSERT INTO datasets (id, name, created_at_utc, updated_at_utc) "
                        "VALUES (:id, :name, :ts, :ts)"
                    ),
                    {"id": f"ds_{tag}", "name": f"DS {tag}", "ts": now.isoformat()},
                )
                for kind, rel, aid in (
                    ("source_snapshot", f"snapshots/ds_{tag}/snap_{tag}.csv", f"art_src_{tag}"),
                    (
                        "canonical_dataset",
                        f"outputs/ds_{tag}/can_{tag}.parquet",
                        f"art_can_{tag}",
                    ),
                ):
                    conn.execute(
                        text(
                            "INSERT INTO artifacts (id, dataset_id, category, relative_path, "
                            "sha256_hex, byte_size, created_at_utc) "
                            "VALUES (:id, :ds, :cat, :rel, :sha, 10, :ts)"
                        ),
                        {
                            "id": aid,
                            "ds": f"ds_{tag}",
                            "cat": kind,
                            "rel": rel,
                            "sha": tag * 64,
                            "ts": now.isoformat(),
                        },
                    )
                conn.execute(
                    text(
                        "INSERT INTO source_snapshots (id, dataset_id, source_artifact_id, "
                        "original_filename, source_format, sha256_hex, byte_size, created_at_utc) "
                        "VALUES (:id, :ds, :art, 'd.csv', 'csv', :sha, 10, :ts)"
                    ),
                    {
                        "id": f"snap_{tag}",
                        "ds": f"ds_{tag}",
                        "art": f"art_src_{tag}",
                        "sha": tag * 64,
                        "ts": now.isoformat(),
                    },
                )
                conn.execute(
                    text(
                        "INSERT INTO connector_materializations (id, dataset_id, "
                        "source_snapshot_id, source_artifact_id, source_sha256_hex, "
                        "derived_artifact_id, derived_sha256_hex, derived_byte_size, "
                        "connector_version, canonical_version, source_format, config_json, "
                        "config_fingerprint, schema_json, schema_fingerprint, provenance_json, "
                        "diagnostics_json, row_count, column_count, status, error_code, "
                        "created_at_utc, completed_at_utc) VALUES (:id, :ds, :snap, :sart, "
                        ":sha, :dart, :sha, 10, '1', '1', 'csv', '{}', :sha, NULL, :sha, "
                        "'{}', '[]', 1, 1, 'succeeded', NULL, :ts, :ts)"
                    ),
                    {
                        "id": f"mat_{tag}",
                        "ds": f"ds_{tag}",
                        "snap": f"snap_{tag}",
                        "sart": f"art_src_{tag}",
                        "dart": f"art_can_{tag}",
                        "sha": tag * 64,
                        "ts": now.isoformat(),
                    },
                )
                conn.execute(
                    text(
                        "INSERT INTO profiling_records (id, dataset_id, source_snapshot_id, "
                        "materialization_id, canonical_artifact_id, canonical_artifact_sha256, "
                        "canonical_schema_fingerprint, configuration_fingerprint, "
                        "algorithm_version, result_schema_version, profile_identity_fingerprint, "
                        "profile_json, profile_result_sha256, profile_byte_size, created_at_utc) "
                        "VALUES (:pid, :ds, :snap, :mat, :cart, :sha, :sha, :sha, "
                        "'polars_full_extended_aggregate_v2', 'extended_profile_v1', :pid_fp, "
                        "'{}', :psha, 2, :ts)"
                    ),
                    {
                        "pid": f"prof_{tag}",
                        "ds": f"ds_{tag}",
                        "snap": f"snap_{tag}",
                        "mat": f"mat_{tag}",
                        "cart": f"art_can_{tag}",
                        "sha": tag * 64,
                        "pid_fp": hashlib.sha256(f"fp_{tag}".encode()).hexdigest(),
                        "psha": hashlib.sha256(f"psha_{tag}".encode()).hexdigest(),
                        "ts": now.isoformat(),
                    },
                )
    finally:
        dispose_engine(eng_old)

    assert upgrade_database_to_head(db_path) == "b8c9d0e1f2a3"
    assert get_expected_head_revision(db_path) == "b8c9d0e1f2a3"

    eng_head = create_sqlite_engine(db_path)
    try:
        with eng_head.connect() as conn:
            assert int(conn.execute(text("PRAGMA foreign_keys")).scalar_one()) == 1
            assert conn.execute(text("PRAGMA foreign_key_check")).fetchall() == []
            assert "quality_assessment_records" in set(inspect(conn).get_table_names())
            assert (
                int(conn.execute(text("SELECT COUNT(*) FROM profiling_records")).scalar_one()) == 2
            )

            fp_a = hashlib.sha256(b"fp_a").hexdigest()
            psha_a = hashlib.sha256(b"psha_a").hexdigest()
            # Raw SQL cross-ownership/mismatched profile FK mutations MUST fail with IntegrityError
            bad_cases = [
                ("qa_bad_ds", "ds_b", "snap_a", "mat_a", "art_can_a", "prof_a", fp_a, psha_a),
                ("qa_bad_snap", "ds_a", "snap_b", "mat_a", "art_can_a", "prof_a", fp_a, psha_a),
                ("qa_bad_mat", "ds_a", "snap_a", "mat_b", "art_can_a", "prof_a", fp_a, psha_a),
                ("qa_bad_art", "ds_a", "snap_a", "mat_a", "art_can_b", "prof_a", fp_a, psha_a),
                ("qa_bad_prof", "ds_a", "snap_a", "mat_a", "art_can_a", "prof_b", fp_a, psha_a),
                ("qa_bad_fp", "ds_a", "snap_a", "mat_a", "art_can_a", "prof_a", "f" * 64, psha_a),
                ("qa_bad_psha", "ds_a", "snap_a", "mat_a", "art_can_a", "prof_a", fp_a, "f" * 64),
            ]
            for qid, ds, snap, mat, cart, pid, pfp, psha in bad_cases:
                with pytest.raises(IntegrityError):
                    conn.execute(
                        text(
                            "INSERT INTO quality_assessment_records (id, dataset_id, "
                            "source_snapshot_id, materialization_id, canonical_artifact_id, "
                            "profile_id, profile_identity_fingerprint, profile_result_sha256, "
                            "canonical_artifact_sha256, canonical_schema_fingerprint, "
                            "profiling_configuration_fingerprint, assessment_config_version, "
                            "assessment_configuration_fingerprint, metric_registry_version, "
                            "algorithm_version, result_schema_version, evidence_trust_boundary, "
                            "assessment_identity_fingerprint, configuration_json, overall_outcome, "
                            "is_observation_only, total_configured_rules, passed_rules, "
                            "failed_rules, unevaluated_rules, critical_failed_rules, "
                            "critical_unevaluated_rules, observation_count, assessment_json, "
                            "assessment_result_sha256, assessment_byte_size, created_at_utc) "
                            "VALUES (:qid, :ds, :snap, :mat, :cart, :pid, :pfp, :psha, "
                            ":asha, :asha, :asha, 'v1', :asha, 'r1', 'a1', 's1', "
                            "'full_storage_and_artifact_verified', :idfp, '{}', "
                            "'observation_only', 1, 0, 0, 0, 0, 0, 0, 1, '{}', :asha, 2, :ts)"
                        ),
                        {
                            "qid": qid,
                            "ds": ds,
                            "snap": snap,
                            "mat": mat,
                            "cart": cart,
                            "pid": pid,
                            "pfp": pfp,
                            "psha": psha,
                            "asha": "a" * 64,
                            "idfp": hashlib.sha256(qid.encode()).hexdigest(),
                            "ts": now.isoformat(),
                        },
                    )

        # Valid raw insert succeeds and ON DELETE RESTRICT blocks parent profiling delete
        with eng_head.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO quality_assessment_records (id, dataset_id, "
                    "source_snapshot_id, materialization_id, canonical_artifact_id, "
                    "profile_id, profile_identity_fingerprint, profile_result_sha256, "
                    "canonical_artifact_sha256, canonical_schema_fingerprint, "
                    "profiling_configuration_fingerprint, assessment_config_version, "
                    "assessment_configuration_fingerprint, metric_registry_version, "
                    "algorithm_version, result_schema_version, evidence_trust_boundary, "
                    "assessment_identity_fingerprint, configuration_json, overall_outcome, "
                    "is_observation_only, total_configured_rules, passed_rules, "
                    "failed_rules, unevaluated_rules, critical_failed_rules, "
                    "critical_unevaluated_rules, observation_count, assessment_json, "
                    "assessment_result_sha256, assessment_byte_size, created_at_utc) "
                    "VALUES ('qual_mig_ok', 'ds_a', 'snap_a', 'mat_a', 'art_can_a', "
                    "'prof_a', :pfp, :psha, :asha, :asha, :asha, 'v1', :asha, 'r1', "
                    "'a1', 's1', 'full_storage_and_artifact_verified', :idfp, '{}', "
                    "'observation_only', 1, 0, 0, 0, 0, 0, 0, 1, '{}', :asha, 2, :ts)"
                ),
                {
                    "pfp": hashlib.sha256(b"fp_a").hexdigest(),
                    "psha": hashlib.sha256(b"psha_a").hexdigest(),
                    "asha": "a" * 64,
                    "idfp": "1" * 64,
                    "ts": now.isoformat(),
                },
            )
        with eng_head.connect() as conn:
            with pytest.raises(IntegrityError):
                conn.execute(text("DELETE FROM profiling_records WHERE id = 'prof_a'"))
    finally:
        dispose_engine(eng_head)

    # Safe downgrade MUST refuse while quality_assessment_records is non-empty
    with pytest.raises(RuntimeError, match="Refusing destructive Alembic downgrade"):
        command.downgrade(alembic_cfg, "f1a2b3c4d5e6")

    eng_clr = create_sqlite_engine(db_path)
    try:
        with eng_clr.begin() as conn:
            conn.execute(text("DELETE FROM quality_assessment_records"))
    finally:
        dispose_engine(eng_clr)

    command.downgrade(alembic_cfg, "f1a2b3c4d5e6")
    assert upgrade_database_to_head(db_path) == "b8c9d0e1f2a3"


def test_deletion_integration_stale_plan_and_unrelated_isolation(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_del")
    with TestClient(create_app(cfg)) as client:
        h = _mut_headers(client)
        a_ctx = _seed_profile(
            client,
            headers=h,
            filename="a.csv",
            dataset_name="Dataset A",
            prefix="dsa",
        )
        b_ctx = _seed_profile(
            client,
            headers=h,
            filename="b.csv",
            dataset_name="Dataset B",
            prefix="dsb",
        )

        qa_a1 = client.post(
            f"/api/v1/profiles/{a_ctx['profile_id']}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        qa_b1 = client.post(
            f"/api/v1/profiles/{b_ctx['profile_id']}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        assert qa_a1.status_code == 201 and qa_b1.status_code == 201
        qa_a1_id = qa_a1.json()["assessment_id"]
        qa_b1_id = qa_b1.json()["assessment_id"]

        plan1 = client.get(
            f"/api/v1/datasets/{a_ctx['dataset_id']}/deletion-plan",
            headers=_read_headers(),
        )
        assert plan1.status_code == 200
        p1_j = plan1.json()
        assert p1_j["impact"]["quality_assessment_record_count"] == 1

        auth1 = client.post(
            f"/api/v1/datasets/{a_ctx['dataset_id']}/deletion-authorization",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": p1_j["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        )
        assert auth1.status_code == 200
        a1_j = auth1.json()

        # Creating a second assessment invalidates deletion plan1 -> 409 STALE_DELETION_PLAN
        qa_a2 = client.post(
            f"/api/v1/profiles/{a_ctx['profile_id']}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expectations": [
                    {
                        "rule_id": "r_rows",
                        "metric_id": "dataset.row_count",
                        "scope": "dataset",
                        "operator": "eq",
                        "threshold": 2,
                        "severity": "standard",
                    }
                ]
            },
        )
        assert qa_a2.status_code == 201
        stale_exec = client.post(
            f"/api/v1/datasets/{a_ctx['dataset_id']}/deletion-execution",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": p1_j["plan_fingerprint"],
                "confirmation_token": a1_j["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert stale_exec.status_code == 409
        assert stale_exec.json()["error"]["code"] == "STALE_DELETION_PLAN"

        plan2 = client.get(
            f"/api/v1/datasets/{a_ctx['dataset_id']}/deletion-plan",
            headers=_read_headers(),
        )
        assert plan2.status_code == 200
        p2_j = plan2.json()
        assert p2_j["impact"]["quality_assessment_record_count"] == 2
        auth2 = client.post(
            f"/api/v1/datasets/{a_ctx['dataset_id']}/deletion-authorization",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": p2_j["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        )
        assert auth2.status_code == 200
        exec2 = client.post(
            f"/api/v1/datasets/{a_ctx['dataset_id']}/deletion-execution",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": p2_j["plan_fingerprint"],
                "confirmation_token": auth2.json()["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert exec2.status_code == 200
        assert exec2.json()["status"] == "completed"

        assert (
            client.get(
                f"/api/v1/quality-assessments/{qa_a1_id}", headers=_read_headers()
            ).status_code
            == 404
        )
        assert (
            client.get(
                f"/api/v1/quality-assessments/{qa_b1_id}/observations", headers=_read_headers()
            ).status_code
            == 200
        )

    eng = create_sqlite_engine(get_database_path(cfg))
    try:
        with eng.connect() as conn:
            assert conn.execute(text("PRAGMA foreign_key_check")).fetchall() == []
            assert (
                int(
                    conn.execute(
                        text(
                            "SELECT COUNT(*) FROM quality_assessment_records WHERE dataset_id = :ds"
                        ),
                        {"ds": a_ctx["dataset_id"]},
                    ).scalar_one()
                )
                == 0
            )
            assert (
                int(
                    conn.execute(
                        text(
                            "SELECT COUNT(*) FROM quality_assessment_records WHERE dataset_id = :ds"
                        ),
                        {"ds": b_ctx["dataset_id"]},
                    ).scalar_one()
                )
                == 1
            )
    finally:
        dispose_engine(eng)


def test_real_subprocess_crash_before_and_after_commit(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_crash")
    with TestClient(create_app(cfg)) as client:
        h = _mut_headers(client)
        ctx = _seed_profile(client, headers=h, filename="crash.csv", prefix="cr")
        pid = ctx["profile_id"]

    env = dict(os.environ)
    backend_src = str(Path(__file__).resolve().parents[1] / "src")
    env["PYTHONPATH"] = backend_src + (
        os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""
    )

    # 1. Child process crashes with os._exit(9) INSIDE before_commit_hook -> rolled back, 0 rows
    pre_script = (
        "import os\n"
        "from pathlib import Path\n"
        "from lighthouse_engine.config import AppConfig\n"
        "from lighthouse_engine.domain.identifiers import ProfileId\n"
        "from lighthouse_engine.domain.quality import QualityAssessmentConfiguration\n"
        "from lighthouse_engine.infrastructure.database import initialize_database, dispose_engine\n"
        "from lighthouse_engine.application.quality_assessment import execute_manual_quality_assessment_sync\n"
        f"cfg = AppConfig.from_env(workspace_override=Path({str(cfg.workspace_root)!r}), environment='test')\n"
        "eng, sf = initialize_database(cfg)\n"
        "def crash_pre(stage):\n"
        "    if stage == 'before_assessment_commit':\n"
        "        os._exit(9)\n"
        "execute_manual_quality_assessment_sync(\n"
        "    cfg, sf,\n"
        f"    profile_id=ProfileId({pid!r}),\n"
        "    configuration=QualityAssessmentConfiguration.from_mapping({'expectations': []}),\n"
        "    before_commit_hook=crash_pre,\n"
        ")\n"
    )
    proc_pre = subprocess.run(
        [sys.executable, "-c", pre_script], env=env, capture_output=True, timeout=30
    )
    assert proc_pre.returncode == 9

    eng, raw_sf = initialize_database(cfg)
    sf = cast(DbSessionFactory, raw_sf)
    try:
        with eng.connect() as conn:
            cnt = int(
                conn.execute(text("SELECT COUNT(*) FROM quality_assessment_records")).scalar_one()
            )
            assert cnt == 0
        # Lock must NOT stay stuck; subsequent parent creation succeeds (reused=False)
        res_after_pre = execute_manual_quality_assessment_sync(
            cfg,
            sf,
            profile_id=ProfileId(pid),
            configuration=QualityAssessmentConfiguration.from_mapping({"expectations": []}),
        )
        assert res_after_pre.reused is False

        # 2. Second distinct config: child commits SQLite transaction cleanly and then os._exit(9) BEFORE caller sees return
        cfg2_dict = {
            "expectations": [
                {
                    "rule_id": "post_commit_rule",
                    "metric_id": "dataset.row_count",
                    "scope": "dataset",
                    "operator": "gte",
                    "threshold": 1,
                    "severity": "standard",
                }
            ]
        }
        post_script = (
            "import os\n"
            "from pathlib import Path\n"
            "from lighthouse_engine.config import AppConfig\n"
            "from lighthouse_engine.domain.identifiers import ProfileId\n"
            "from lighthouse_engine.domain.quality import QualityAssessmentConfiguration\n"
            "from lighthouse_engine.infrastructure.database import initialize_database\n"
            "from lighthouse_engine.application.quality_assessment import execute_manual_quality_assessment_sync\n"
            f"cfg = AppConfig.from_env(workspace_override=Path({str(cfg.workspace_root)!r}), environment='test')\n"
            "eng, sf = initialize_database(cfg)\n"
            "execute_manual_quality_assessment_sync(\n"
            "    cfg, sf,\n"
            f"    profile_id=ProfileId({pid!r}),\n"
            f"    configuration=QualityAssessmentConfiguration.from_mapping({cfg2_dict!r}),\n"
            ")\n"
            "os._exit(9)\n"
        )
        proc_post = subprocess.run(
            [sys.executable, "-c", post_script], env=env, capture_output=True, timeout=30
        )
        assert proc_post.returncode == 9

        # Parent retries identical config -> finds durably committed validated record and reuses cleanly!
        res_after_post = execute_manual_quality_assessment_sync(
            cfg,
            sf,
            profile_id=ProfileId(pid),
            configuration=QualityAssessmentConfiguration.from_mapping(cfg2_dict),
        )
        assert res_after_post.reused is True
        with eng.connect() as conn:
            cnt2 = int(
                conn.execute(text("SELECT COUNT(*) FROM quality_assessment_records")).scalar_one()
            )
            assert cnt2 == 2
    finally:
        dispose_engine(eng)


def test_concurrency_lock_coordination_and_async_cancel_safety(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_conc")
    with TestClient(create_app(cfg)) as client:
        h = _mut_headers(client)
        ctx = _seed_profile(client, headers=h, filename="conc.csv", prefix="cc")
        pid = ctx["profile_id"]

    eng, raw_sf = initialize_database(cfg)
    sf = cast(DbSessionFactory, raw_sf)
    try:
        # 1. External WorkspaceIngestionLock blocks assessment with QualityAssessmentBusyError
        ext_lock = WorkspaceIngestionLock(
            cfg.layout,
            operation_id="ext_ingest_op",
            idempotency_key=None,
            conflict_on_same_key=False,
        )
        ext_lock.acquire()
        try:
            with pytest.raises(QualityAssessmentBusyError):
                execute_manual_quality_assessment_sync(
                    cfg,
                    sf,
                    profile_id=ProfileId(pid),
                    configuration=QualityAssessmentConfiguration.from_mapping({"expectations": []}),
                )
        finally:
            ext_lock.release()

        # 2. Pre-set cancellation flag aborts cleanly before commit and leaves zero DB rows + releases lock
        cancel_ev = threading.Event()
        cancel_ev.set()
        with pytest.raises(QualityAssessmentCancelledError):
            execute_manual_quality_assessment_sync(
                cfg,
                sf,
                profile_id=ProfileId(pid),
                configuration=QualityAssessmentConfiguration.from_mapping({"expectations": []}),
                cancel_event=cancel_ev,
            )

        # 3. Concurrent identical requests: serialize safely via WorkspaceIngestionLock without corrupting or duplicating
        def _worker() -> tuple[str, str]:
            try:
                r = execute_manual_quality_assessment_sync(
                    cfg,
                    sf,
                    profile_id=ProfileId(pid),
                    configuration=QualityAssessmentConfiguration.from_mapping({"expectations": []}),
                )
                return ("ok", str(r.record.id))
            except QualityAssessmentBusyError:
                return ("busy", "")

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(lambda _: _worker(), range(2)))
        ok_ids = [oid for status, oid in outcomes if status == "ok"]
        assert len(ok_ids) >= 1
        assert len(set(ok_ids)) == 1
        with eng.connect() as conn:
            assert (
                int(
                    conn.execute(
                        text("SELECT COUNT(*) FROM quality_assessment_records")
                    ).scalar_one()
                )
                == 1
            )

        # 4. Async execution helper completes cleanly
        async_res = asyncio.run(
            execute_manual_quality_assessment_async(
                cfg,
                sf,
                profile_id=ProfileId(pid),
                configuration=QualityAssessmentConfiguration.from_mapping({"expectations": []}),
            )
        )
        assert async_res.reused is True
    finally:
        dispose_engine(eng)


def test_256_column_wide_benchmark_and_controlled_limits(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_wide")
    cols = [f"col_{i:03d}" for i in range(256)]
    rows_csv = [",".join(cols)]
    for r in range(5):
        rows_csv.append(",".join(str(r * 10 + i) for i in range(256)))
    wide_csv = ("\n".join(rows_csv) + "\n").encode("utf-8")

    expectations = [
        {
            "rule_id": f"rule_{i:03d}",
            "metric_id": "column.non_null_count",
            "scope": "column",
            "column_name": f"col_{i:03d}",
            "operator": "eq",
            "threshold": 5,
            "severity": "standard" if i > 0 else "critical",
        }
        for i in range(128)
    ]

    with TestClient(create_app(cfg)) as client:
        h = _mut_headers(client)
        ctx = _seed_profile(
            client,
            headers=h,
            filename="wide256.csv",
            csv_bytes=wide_csv,
            dataset_name="Wide 256",
            prefix="w256",
        )
        t0 = time.perf_counter()
        resp = client.post(
            f"/api/v1/profiles/{ctx['profile_id']}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={"expectations": expectations},
        )
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        assert resp.status_code == 201, resp.text
        rj = resp.json()
        assert rj["observation_count"] == 14_360
        assert rj["summary"]["total_configured_rules"] == 128
        assert rj["summary"]["overall_outcome"] == "all_passed"
        assert rj["assessment_byte_size"] <= 8_388_608
        assert elapsed_ms < 15_000.0

        # Summary + paginated reads remain bounded cleanly within 1 MiB
        s_resp = client.get(
            f"/api/v1/quality-assessments/{rj['assessment_id']}",
            headers=_read_headers(),
        )
        assert s_resp.status_code == 200
        assert len(s_resp.content) < 16_384

        o_resp = client.get(
            f"/api/v1/quality-assessments/{rj['assessment_id']}/observations?limit=100&offset=0",
            headers=_read_headers(),
        )
        assert o_resp.status_code == 200
        assert len(o_resp.content) <= 1_048_576
        assert o_resp.json()["total_count"] == 14_360

    # Controlled limit failures: max_request_body_bytes, max_expectations, max_result_json_bytes
    tight_cfg = _cfg(
        tmp_path,
        "ws_wide_tight",
        quality_policy=QualityAssessmentPolicy(
            max_expectations=2,
            max_canonical_config_bytes=1_024,
            max_request_body_bytes=2_048,
            max_result_json_bytes=65_536,
        ),
    )
    with TestClient(create_app(tight_cfg)) as tclient:
        th = _mut_headers(tclient)
        tctx = _seed_profile(
            tclient,
            headers=th,
            filename="tight.csv",
            csv_bytes=wide_csv,
            dataset_name="Tight Wide",
            prefix="tw",
        )
        assert (
            tclient.post(
                f"/api/v1/profiles/{tctx['profile_id']}/assessments",
                headers={**th, "Content-Type": "application/json"},
                content=b'{"expectations":[]}' + b" " * 2_500,
            ).status_code
            == 413
        )
        too_many_rules = tclient.post(
            f"/api/v1/profiles/{tctx['profile_id']}/assessments",
            headers={**th, "Content-Type": "application/json"},
            json={"expectations": expectations[:3]},
        )
        assert too_many_rules.status_code == 413
        # 256-col observation-only result (~3.8 MB) exceeds max_result_json_bytes=65536 -> 413
        over_result = tclient.post(
            f"/api/v1/profiles/{tctx['profile_id']}/assessments",
            headers={**th, "Content-Type": "application/json"},
            json={},
        )
        assert over_result.status_code == 413


def test_architecture_layer_separation_and_no_lab_imports() -> None:
    src_root = Path(__file__).resolve().parents[1] / "src" / "lighthouse_engine"
    for py_path in (
        src_root / "domain" / "quality.py",
        src_root / "domain" / "quality_evaluation.py",
        src_root / "infrastructure" / "database" / "quality_assessment_repository.py",
        src_root / "application" / "quality_assessment.py",
    ):
        tree = ast.parse(py_path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith("lighthouse_lab")
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert not node.module.startswith("lighthouse_lab")
                if "domain" in py_path.parts:
                    assert not node.module.startswith("lighthouse_engine.application")
                    assert not node.module.startswith("lighthouse_engine.infrastructure")
                    assert not node.module.startswith("lighthouse_engine.api")
