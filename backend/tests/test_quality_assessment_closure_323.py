# ruff: noqa: E501
"""Part 3.2.3 targeted closure verification: ambiguous commit, semantic tampering, deletion recovery, concurrency, and pagination edge cases."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import threading
import time
from pathlib import Path
from typing import Any, cast

import pytest
from alembic import command
from fastapi.testclient import TestClient
from sqlalchemy import event, text

import lighthouse_engine.application.quality_assessment as qa_app
from lighthouse_engine.api import create_app
from lighthouse_engine.application.deletion import (
    authorize_dataset_deletion,
    execute_dataset_deletion,
    generate_dataset_deletion_plan,
)
from lighthouse_engine.application.quality_assessment import (
    execute_manual_quality_assessment_sync,
    get_quality_assessment_summary_sync,
)
from lighthouse_engine.config import AppConfig, QualityAssessmentPolicy
from lighthouse_engine.domain.identifiers import (
    AssessmentId,
    DatasetId,
    DeletionOperationId,
    ProfileId,
)
from lighthouse_engine.domain.quality import QualityAssessmentConfiguration
from lighthouse_engine.errors import (
    DeletionRecoveryBlockedError,
    ServiceUnavailableError,
    StateConflictError,
    StorageWriteFailedError,
)
from lighthouse_engine.infrastructure.database import (
    DbSessionFactory,
    build_alembic_config,
    commit_dataset_metadata_deletion_tx,
    create_sqlite_engine,
    dispose_engine,
    get_database_path,
    get_quality_assessment_record_tx,
    initialize_database,
    upgrade_database_to_head,
)
from lighthouse_engine.infrastructure.storage.deletion_store import reconcile_deletion_operations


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


def _seed(
    client: TestClient,
    *,
    headers: dict[str, str],
    filename: str = "closure.csv",
    csv_bytes: bytes = b"id,score\n1,10\n2,20\n3,30\n",
    prefix: str = "cl",
) -> dict[str, str]:
    ing = client.post(
        "/api/v1/datasets/ingest",
        headers={
            **headers,
            "Content-Type": "application/octet-stream",
            "X-Lighthouse-Filename": filename,
            "X-Lighthouse-Dataset-Name": f"DS {prefix}",
            "Idempotency-Key": f"closure-{prefix}-ing",
        },
        content=csv_bytes,
    )
    assert ing.status_code in {200, 201}, ing.text
    mat = client.post(
        f"/api/v1/source-snapshots/{ing.json()['snapshot_id']}/materialize",
        headers={**headers, "Content-Type": "application/json"},
        json={"source_format": "csv"},
    )
    assert mat.status_code in {200, 201}, mat.text
    prof = client.post(
        f"/api/v1/materializations/{mat.json()['materialization_id']}/profiles",
        headers={**headers, "Content-Type": "application/json"},
        json={},
    )
    assert prof.status_code in {200, 201}, prof.text
    return {
        "dataset_id": str(ing.json()["dataset_id"]),
        "snapshot_id": str(ing.json()["snapshot_id"]),
        "materialization_id": str(mat.json()["materialization_id"]),
        "profile_id": str(prof.json()["profile_id"]),
    }


def test_ambiguous_pre_and_genuine_post_commit_exception_recovery(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_ambig")
    with TestClient(create_app(cfg)) as client:
        ctx = _seed(client, headers=_mut_headers(client), prefix="amb")
        pid = ProfileId(ctx["profile_id"])

    eng, raw_sf = initialize_database(cfg)
    sf = cast(DbSessionFactory, raw_sf)
    try:
        # 1. Pre-commit hook exception -> clean rollback, zero rows
        def _pre_fail(stage: str) -> None:
            if stage == "before_assessment_commit":
                raise ServiceUnavailableError("Simulated pre-commit SQLite failure.")

        with pytest.raises(ServiceUnavailableError):
            execute_manual_quality_assessment_sync(
                cfg,
                sf,
                profile_id=pid,
                configuration=QualityAssessmentConfiguration.from_mapping({"expectations": []}),
                before_commit_hook=_pre_fail,
            )
        with eng.connect() as conn:
            assert (
                int(
                    conn.execute(
                        text("SELECT COUNT(*) FROM quality_assessment_records")
                    ).scalar_one()
                )
                == 0
            )

        # 2. Genuine SQLite COMMIT followed immediately by post-commit exception -> reconciled via fresh session
        fired = False

        def _after_commit_raise(_session: Any) -> None:
            nonlocal fired
            if not fired:
                fired = True
                raise ServiceUnavailableError("Simulated post-commit acknowledgement loss.")

        def _arm_after_commit(stage: str) -> None:
            if stage == "before_assessment_commit":
                event.listen(sf, "after_commit", _after_commit_raise, once=True)

        recovered = execute_manual_quality_assessment_sync(
            cfg,
            sf,
            profile_id=pid,
            configuration=QualityAssessmentConfiguration.from_mapping({"expectations": []}),
            before_commit_hook=_arm_after_commit,
        )

        assert fired is True
        assert recovered.reused is False
        with eng.connect() as conn:
            assert (
                int(
                    conn.execute(
                        text("SELECT COUNT(*) FROM quality_assessment_records")
                    ).scalar_one()
                )
                == 1
            )

        retry = execute_manual_quality_assessment_sync(
            cfg,
            sf,
            profile_id=pid,
            configuration=QualityAssessmentConfiguration.from_mapping({"expectations": []}),
        )
        assert retry.reused is True
        assert retry.record.id == recovered.record.id
    finally:
        dispose_engine(eng)


def test_semantic_tampering_with_recomputed_digest_and_version_gates(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _cfg(tmp_path, "ws_sem")
    with TestClient(create_app(cfg)) as client:
        h = _mut_headers(client)
        ctx = _seed(client, headers=h, prefix="sem")
        pid = ctx["profile_id"]
        created = client.post(
            f"/api/v1/profiles/{pid}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expectations": [
                    {
                        "rule_id": "r_rows",
                        "metric_id": "dataset.row_count",
                        "scope": "dataset",
                        "operator": "eq",
                        "threshold": 3,
                        "severity": "critical",
                    }
                ]
            },
        )
        assert created.status_code == 201
        aid = created.json()["assessment_id"]

        # Historical GET MUST NOT call Level 2 disk artifact open_verified_canonical_artifact
        def _forbid_disk_check(*_a: Any, **_kw: Any) -> Any:
            raise AssertionError("Historical read must not claim or run Level 2 artifact check.")

        monkeypatch.setattr(qa_app, "open_verified_canonical_artifact", _forbid_disk_check)
        hist_ok = client.get(f"/api/v1/quality-assessments/{aid}", headers=_read_headers())
        assert hist_ok.status_code == 200
        monkeypatch.undo()

        # Forge assessment_json: change row_count observation to 999 AND reconcile outcome/summary to fail, AND recompute valid SHA-256
        eng = create_sqlite_engine(get_database_path(cfg))
        try:
            with eng.begin() as conn:
                orig_json = str(
                    conn.execute(
                        text(
                            "SELECT assessment_json FROM quality_assessment_records WHERE id = :aid"
                        ),
                        {"aid": aid},
                    ).scalar_one()
                )
                doc = json.loads(orig_json)
                for obs in doc["observations"]:
                    if obs["metric_id"] == "dataset.row_count":
                        obs["count_value"] = 999
                doc["rule_outcomes"][0]["observed_measurement"]["count_value"] = 999
                doc["rule_outcomes"][0]["status"] = "fail"
                doc["rule_outcomes"][0]["reason_code"] = "EXPECTATION_NOT_SATISFIED"
                doc["summary"]["passed_rules"] = 0
                doc["summary"]["failed_rules"] = 1
                doc["summary"]["critical_failed_rules"] = 1
                doc["summary"]["failures_by_severity"]["critical"] = 1
                doc["summary"]["rule_satisfaction_score"]["numerator"] = 0
                doc["summary"]["overall_outcome"] = "critical_failed"
                doc["outcome_conditions"]["all_configured_rules_passed"] = False
                doc["outcome_conditions"]["has_failed_expectations"] = True
                doc["outcome_conditions"]["has_critical_failure"] = True

                forged_str = json.dumps(
                    doc, sort_keys=True, separators=(",", ":"), ensure_ascii=True
                )
                forged_bytes = forged_str.encode("utf-8")
                forged_sha = hashlib.sha256(forged_bytes).hexdigest()
                conn.execute(
                    text(
                        "UPDATE quality_assessment_records SET assessment_json = :aj, "
                        "assessment_result_sha256 = :sha, assessment_byte_size = :sz, "
                        "overall_outcome = 'critical_failed', passed_rules = 0, failed_rules = 1, "
                        "critical_failed_rules = 1 WHERE id = :aid"
                    ),
                    {"aj": forged_str, "sha": forged_sha, "sz": len(forged_bytes), "aid": aid},
                )

            # Even with internally reconciled summary + recomputed SHA-256, both GET and POST reuse MUST reject (422)
            assert (
                client.get(
                    f"/api/v1/quality-assessments/{aid}", headers=_read_headers()
                ).status_code
                == 422
            )
            assert (
                client.get(
                    f"/api/v1/quality-assessments/{aid}/observations", headers=_read_headers()
                ).status_code
                == 422
            )
            reuse_attempt = client.post(
                f"/api/v1/profiles/{pid}/assessments",
                headers={**h, "Content-Type": "application/json"},
                json={
                    "expectations": [
                        {
                            "rule_id": "r_rows",
                            "metric_id": "dataset.row_count",
                            "scope": "dataset",
                            "operator": "eq",
                            "threshold": 3,
                            "severity": "critical",
                        }
                    ]
                },
            )
            assert reuse_attempt.status_code == 422
            assert reuse_attempt.json()["error"]["code"] == "QUALITY_ASSESSMENT_INTEGRITY_FAILED"

            # Unsupported historical registry_version gate preserves row without modification
            with eng.begin() as conn:
                conn.execute(
                    text(
                        "UPDATE quality_assessment_records SET "
                        "metric_registry_version = 'quality_metric_registry_v0' WHERE id = :aid"
                    ),
                    {"aid": aid},
                )
            assert (
                client.get(
                    f"/api/v1/quality-assessments/{aid}", headers=_read_headers()
                ).status_code
                == 422
            )
            with eng.connect() as conn:
                assert (
                    conn.execute(
                        text(
                            "SELECT metric_registry_version FROM quality_assessment_records WHERE id = :aid"
                        ),
                        {"aid": aid},
                    ).scalar_one()
                    == "quality_metric_registry_v0"
                )
        finally:
            dispose_engine(eng)


def test_historical_parent_profile_metadata_tampering_fails_closed(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_parent_tamper")
    with TestClient(create_app(cfg)) as client:
        h = _mut_headers(client)
        ctx = _seed(client, headers=h, prefix="pt")
        created = client.post(
            f"/api/v1/profiles/{ctx['profile_id']}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={"expectations": []},
        )
        assert created.status_code == 201
        aid = created.json()["assessment_id"]

        eng = create_sqlite_engine(get_database_path(cfg))
        try:
            with eng.begin() as conn:
                conn.execute(
                    text(
                        "UPDATE profiling_records "
                        "SET canonical_artifact_sha256 = :tampered "
                        "WHERE id = :profile_id"
                    ),
                    {
                        "tampered": "f" * 64,
                        "profile_id": ctx["profile_id"],
                    },
                )
        finally:
            dispose_engine(eng)

        response = client.get(
            f"/api/v1/quality-assessments/{aid}",
            headers=_read_headers(),
        )
        assert response.status_code == 422
        assert response.json()["error"]["code"] == "QUALITY_ASSESSMENT_INTEGRITY_FAILED"


def test_deletion_edge_cases_equal_count_rollback_recovery_and_premigration_journal(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_deledge")
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        h = _mut_headers(client)
        ctx = _seed(client, headers=h, prefix="de")
        ds_id = DatasetId(ctx["dataset_id"])
        pid = ctx["profile_id"]
        qa = client.post(
            f"/api/v1/profiles/{pid}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        assert qa.status_code == 201
        aid = qa.json()["assessment_id"]

        # 1. Exact reuse does NOT invalidate unchanged deletion plan
        plan1 = generate_dataset_deletion_plan(cfg, app.state.session_factory, dataset_id=ds_id)
        qa_reuse = client.post(
            f"/api/v1/profiles/{pid}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        assert qa_reuse.status_code == 200
        plan2 = generate_dataset_deletion_plan(cfg, app.state.session_factory, dataset_id=ds_id)
        assert plan1.plan_fingerprint == plan2.plan_fingerprint

        # 2. Pre-commit deletion failure -> rolls back cleanly and preserves assessment
        _plan_auth, auth = authorize_dataset_deletion(
            cfg,
            app.state.session_factory,
            dataset_id=ds_id,
            expected_plan_fingerprint=plan2.plan_fingerprint,
            explicit_confirmation=True,
            signing_secret=app.state.deletion_signing_secret,
        )

        # Verify equal-count substitution fails inside commit_dataset_metadata_deletion_tx
        inv = plan2.inventory
        op_id_dummy = DeletionOperationId("del_dummy_op_0001")
        with pytest.raises(StateConflictError):
            commit_dataset_metadata_deletion_tx(
                app.state.session_factory,
                operation_id=op_id_dummy,
                dataset_id=ds_id,
                expected_plan_fingerprint=plan2.plan_fingerprint,
                materialization_ids=inv.succeeded_materialization_ids
                + inv.failed_materialization_ids,
                ingestion_ids=inv.ingestion_record_ids,
                snapshot_ids=inv.source_snapshot_ids,
                artifact_ids=tuple(a.artifact_id for a in inv.artifacts),
                profile_ids=inv.profile_ids,
                quality_assessment_ids=("qual_wrong_substituted_id",),
                now_utc=dt.datetime.now(dt.UTC),
            )

        def _pre_commit_del_fail(stage: str, _art_id: str | None) -> None:
            if stage == "after_artifact_staged":
                raise RuntimeError("Injected deletion failure before metadata commit.")

        with pytest.raises((StorageWriteFailedError, RuntimeError)):
            execute_dataset_deletion(
                cfg,
                app.state.session_factory,
                dataset_id=ds_id,
                expected_plan_fingerprint=plan2.plan_fingerprint,
                confirmation_token=auth.confirmation_token,
                explicit_confirmation=True,
                signing_secret=app.state.deletion_signing_secret,
                failure_hook=_pre_commit_del_fail,
            )
        # Rolled back deletion preserves assessment cleanly
        assert (
            client.get(f"/api/v1/quality-assessments/{aid}", headers=_read_headers()).status_code
            == 200
        )

        # 3. Recovery-blocked deletion blocks both assessment POST and GET
        eng = create_sqlite_engine(get_database_path(cfg))
        try:
            now_ts = dt.datetime.now(dt.UTC).isoformat()
            with eng.begin() as conn:
                conn.execute(
                    text(
                        "INSERT INTO deletion_operations (id, dataset_id, operation_version, "
                        "status, eligibility, plan_fingerprint, auth_nonce_sha256, "
                        "auth_token_sha256, staging_relpath, expected_snapshot_count, "
                        "expected_ingestion_count, expected_materialization_count, "
                        "expected_artifact_count, deleted_snapshot_count, "
                        "deleted_ingestion_count, deleted_materialization_count, "
                        "deleted_artifact_count, purged_file_count, missing_file_count, "
                        "restored_file_count, metadata_committed, created_at_utc, updated_at_utc) "
                        "VALUES ('del_blk_test_1', :ds, 1, 'recovery_blocked', 'eligible', :fp, "
                        ":nonce, :tok, 'staging/del_blk_test_1', 1, 1, 1, 2, 0, 0, 0, 0, 0, 0, 0, "
                        "0, :ts, :ts)"
                    ),
                    {
                        "ds": ctx["dataset_id"],
                        "fp": plan2.plan_fingerprint,
                        "nonce": "a" * 64,
                        "tok": "b" * 64,
                        "ts": now_ts,
                    },
                )
            with pytest.raises(DeletionRecoveryBlockedError):
                get_quality_assessment_summary_sync(
                    cfg, app.state.session_factory, assessment_id=AssessmentId(aid)
                )
            with eng.begin() as conn:
                conn.execute(text("DELETE FROM deletion_operations WHERE id = 'del_blk_test_1'"))
        finally:
            dispose_engine(eng)

        # 4. Post-commit interruption -> startup reconcile purges without recreating assessment
        plan3 = generate_dataset_deletion_plan(cfg, app.state.session_factory, dataset_id=ds_id)
        _plan_auth3, auth3 = authorize_dataset_deletion(
            cfg,
            app.state.session_factory,
            dataset_id=ds_id,
            expected_plan_fingerprint=plan3.plan_fingerprint,
            explicit_confirmation=True,
            signing_secret=app.state.deletion_signing_secret,
        )

        def _post_commit_del_fail(stage: str, _art_id: str | None) -> None:
            if stage == "after_metadata_commit_before_purge":
                raise RuntimeError("Simulated crash right after deletion commit before purge.")

        with pytest.raises((StorageWriteFailedError, RuntimeError)):
            execute_dataset_deletion(
                cfg,
                app.state.session_factory,
                dataset_id=ds_id,
                expected_plan_fingerprint=plan3.plan_fingerprint,
                confirmation_token=auth3.confirmation_token,
                explicit_confirmation=True,
                signing_secret=app.state.deletion_signing_secret,
                failure_hook=_post_commit_del_fail,
            )
        rec_summary = reconcile_deletion_operations(cfg.layout, app.state.session_factory)
        assert rec_summary.purged_operations == 1
        assert (
            get_quality_assessment_record_tx(
                app.state.session_factory, assessment_id=AssessmentId(aid)
            )
            is None
        )

    # 5. Pre-migration f1a2b3c4d5e6 incomplete deletion journal survives upgrade to a7b8c9d0e1f2 and recovers
    cfg_pm = _cfg(tmp_path, "ws_premig_journal")
    cfg_pm.initialize_workspace()
    db_pm = get_database_path(cfg_pm)
    alembic_pm = build_alembic_config(db_pm)
    command.upgrade(alembic_pm, "f1a2b3c4d5e6")
    eng_pm = create_sqlite_engine(db_pm)
    try:
        staging_rel = "staging/del_premig_01/artifacts/art_pm.art"
        staging_abs = cfg_pm.layout.root / staging_rel
        staging_abs.parent.mkdir(parents=True, exist_ok=True)
        staging_abs.write_bytes(b"pre-migration staged bytes")
        ts_now = dt.datetime.now(dt.UTC).isoformat()
        with eng_pm.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO deletion_operations (id, dataset_id, operation_version, status, "
                    "eligibility, plan_fingerprint, auth_nonce_sha256, auth_token_sha256, "
                    "staging_relpath, expected_snapshot_count, expected_ingestion_count, "
                    "expected_materialization_count, expected_artifact_count, "
                    "deleted_snapshot_count, deleted_ingestion_count, "
                    "deleted_materialization_count, deleted_artifact_count, purged_file_count, "
                    "missing_file_count, restored_file_count, metadata_committed, "
                    "created_at_utc, updated_at_utc) VALUES ('del_premig_01', 'ds_gone', 1, "
                    "'metadata_committed', 'eligible', :fp, :nonce, :tok, 'staging/del_premig_01', "
                    "1, 1, 1, 1, 0, 0, 0, 0, 0, 0, 0, 1, :ts, :ts)"
                ),
                {"fp": "1" * 64, "nonce": "2" * 64, "tok": "3" * 64, "ts": ts_now},
            )
            conn.execute(
                text(
                    "INSERT INTO deletion_operation_artifacts (id, operation_id, artifact_id, "
                    "dataset_id, category, original_relpath, staging_relpath, expected_byte_size, "
                    "initial_safety_status, transfer_state) VALUES ('doa_1', 'del_premig_01', "
                    "'art_pm', 'ds_gone', 'source_snapshot', 'snapshots/ds_gone/art_pm.csv', "
                    ":srel, 26, 'present', 'staged')"
                ),
                {"srel": staging_rel},
            )
    finally:
        dispose_engine(eng_pm)

    assert upgrade_database_to_head(db_pm) == "g4b5c6d7e8f9"
    eng_after, sf_after_raw = initialize_database(cfg_pm)
    try:
        sf_after = cast(DbSessionFactory, sf_after_raw)
        rec_pm = reconcile_deletion_operations(cfg_pm.layout, sf_after)
        assert rec_pm.purged_operations == 1
        assert not staging_abs.exists()
    finally:
        dispose_engine(eng_after)


def test_concurrency_health_responsiveness_and_non_progressing_pagination_guard(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_conc_live")
    with TestClient(create_app(cfg)) as client:
        h = _mut_headers(client)
        ctx = _seed(client, headers=h, prefix="cc2")
        pid = ctx["profile_id"]

        # 1. Hold WorkspaceIngestionLock in a background thread via before_commit_hook and prove GET /health + GET /datasets respond immediately & concurrent POST returns 409 QUALITY_ASSESSMENT_BUSY
        hook_entered = threading.Event()
        release_hook = threading.Event()
        app_ref = cast(Any, client.app)
        sf = cast(DbSessionFactory, app_ref.state.session_factory)

        def _hold_hook(stage: str) -> None:
            if stage == "before_assessment_commit":
                hook_entered.set()
                release_hook.wait(timeout=10)

        def _bg_assess() -> None:
            execute_manual_quality_assessment_sync(
                cfg,
                sf,
                profile_id=ProfileId(pid),
                configuration=QualityAssessmentConfiguration.from_mapping({"expectations": []}),
                before_commit_hook=_hold_hook,
            )

        t = threading.Thread(target=_bg_assess)
        t.start()
        try:
            assert hook_entered.wait(timeout=5)
            t0 = time.perf_counter()
            assert client.get("/api/v1/health").status_code == 200
            assert client.get("/api/v1/datasets", headers=_read_headers()).status_code == 200
            assert (time.perf_counter() - t0) < 2.0

            busy_resp = client.post(
                f"/api/v1/profiles/{pid}/assessments",
                headers={**h, "Content-Type": "application/json"},
                json={},
            )
            assert busy_resp.status_code == 409
            assert busy_resp.json()["error"]["code"] == "QUALITY_ASSESSMENT_BUSY"
        finally:
            release_hook.set()
            t.join(timeout=10)

    # 2. Escape-heavy Unicode column near max_header_bytes=1024 works cleanly; oversized single item fails closed 413 instead of empty non-progressing page
    from urllib.parse import quote

    long_col = "u_é_中_" + ('\\"esc_\\' * 70)
    csv_long = f'id,"{long_col.replace(chr(34), chr(34) * 2)}"\n1,val1\n2,val2\n'.encode()
    tight_cfg = _cfg(tmp_path, "ws_single_over")
    with TestClient(create_app(tight_cfg)) as tclient:
        th = _mut_headers(tclient)
        tctx = _seed(tclient, headers=th, filename="longcol.csv", csv_bytes=csv_long, prefix="lc")
        created_lc = tclient.post(
            f"/api/v1/profiles/{tctx['profile_id']}/assessments",
            headers={**th, "Content-Type": "application/json"},
            json={},
        )
        assert created_lc.status_code == 201
        tclient_app = cast(Any, tclient.app)
        object.__setattr__(
            tclient_app.state.config.quality_assessment_policy, "max_response_bytes", 512
        )
        obs_over = tclient.get(
            f"/api/v1/quality-assessments/{created_lc.json()['assessment_id']}/observations?scope=column&column_name={quote(long_col, safe='')}&limit=50&offset=0",
            headers=_read_headers(),
        )
        assert obs_over.status_code == 413
        assert obs_over.json()["error"]["code"] == "QUALITY_ASSESSMENT_RESOURCE_LIMIT_EXCEEDED"
