# ruff: noqa: E501
"""Part 3.4 end-to-end persistence, API, preview, deletion, and security integration tests."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import threading
from pathlib import Path
from typing import cast

import pytest
from alembic import command
from fastapi.testclient import TestClient
from sqlalchemy import func, inspect, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

from lighthouse_engine.api import create_app
from lighthouse_engine.application.recommendations import (
    generate_and_persist_recommendations_sync,
    preview_recommendation_item_impact_sync,
)
from lighthouse_engine.config import AppConfig, RecommendationPolicy, TransformationPolicy
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    AssessmentId,
    DatasetId,
    MaterializationId,
    ProfileId,
    RecommendationSetId,
    SnapshotId,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    ProfileIntegrityFailedError,
    TransformationCancelledError,
    WorkerFailedError,
    WorkerTimeoutError,
)
from lighthouse_engine.infrastructure.database import (
    ArtifactORM,
    ConnectorMaterializationORM,
    DbSessionFactory,
    DeletionOperationORM,
    ProfilingRecordORM,
    QualityAssessmentRecordORM,
    RecommendationSetRecordORM,
    TransformationAuthorizationConsumptionORM,
    TransformationExecutionORM,
    build_alembic_config,
    create_artifact,
    create_dataset,
    create_source_snapshot,
    create_sqlite_engine,
    dispose_engine,
    get_database_path,
    get_expected_head_revision,
    upgrade_database_to_head,
)
from lighthouse_engine.infrastructure.storage.artifacts import resolve_contained_path
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    WorkspaceIngestionLock,
    reconcile_workspace_ingestion,
)


def _cfg(
    tmp_path: Path,
    name: str = "ws_rec34",
    *,
    rec_policy: RecommendationPolicy | None = None,
    tx_policy: TransformationPolicy | None = None,
) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        trusted_origins=("http://127.0.0.1:5173",),
        recommendation_policy=rec_policy or RecommendationPolicy(),
        transformation_policy=tx_policy or TransformationPolicy(),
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


def _seed_dataset_and_profile(
    client: TestClient,
    *,
    headers: dict[str, str],
    filename: str,
    csv_bytes: bytes,
    dataset_name: str,
    idem_prefix: str,
    with_assessment: bool = False,
) -> dict[str, str]:
    ing = client.post(
        "/api/v1/datasets/ingest",
        headers={
            **headers,
            "Content-Type": "application/octet-stream",
            "X-Lighthouse-Filename": filename,
            "X-Lighthouse-Dataset-Name": dataset_name,
            "Idempotency-Key": f"{idem_prefix}-ing",
        },
        content=csv_bytes,
    )
    assert ing.status_code in {200, 201}, ing.text
    ing_j = ing.json()
    snap_id = str(ing_j["snapshot_id"])
    ds_id = str(ing_j["dataset_id"])

    mat = client.post(
        f"/api/v1/source-snapshots/{snap_id}/materialize",
        headers={**headers, "Content-Type": "application/json"},
        json={
            "source_format": "csv",
            "csv_delimiter_mode": "explicit",
            "csv_delimiter": ",",
            "has_header": True,
        },
    )
    assert mat.status_code == 201, mat.text
    mat_j = mat.json()
    mat_id = str(mat_j["materialization_id"])

    prof = client.post(
        f"/api/v1/materializations/{mat_id}/profiles",
        headers={**headers, "Content-Type": "application/json"},
        json={},
    )
    assert prof.status_code in {200, 201}, prof.text
    prof_j = prof.json()
    prof_id = str(prof_j["profile_id"])

    result = {
        "dataset_id": ds_id,
        "snapshot_id": snap_id,
        "materialization_id": mat_id,
        "canonical_artifact_id": str(mat_j["derived_artifact_id"]),
        "profile_id": prof_id,
    }
    if with_assessment:
        qa = client.post(
            f"/api/v1/profiles/{prof_id}/assessments",
            headers={**headers, "Content-Type": "application/json"},
            json={
                "expectations": [
                    {
                        "rule_id": "rule_dup_rows",
                        "metric_id": "dataset.excess_duplicate_row_count",
                        "scope": "dataset",
                        "operator": "eq",
                        "threshold": 0,
                        "severity": "critical",
                    }
                ]
            },
        )
        assert qa.status_code in {200, 201}, qa.text
        result["assessment_id"] = str(qa.json()["assessment_id"])
    return result


# ---------------------------------------------------------------------------
# 1. Alembic Migration d0e1f2a3b4c5 & SQLite Composite FK / Constraint Checks
# ---------------------------------------------------------------------------


def test_alembic_migration_d0e1f2a3b4c5_upgrade_constraints_and_downgrade(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_mig_34")
    cfg.initialize_workspace()
    db_path = get_database_path(cfg)
    alembic_cfg = build_alembic_config(db_path)

    command.upgrade(alembic_cfg, "b8c9d0e1f2a3")
    assert get_expected_head_revision(db_path) == "g4b5c6d7e8f9"

    now = dt.datetime.now(dt.UTC)
    eng_old = create_sqlite_engine(db_path)
    try:
        sf_old = sessionmaker(bind=eng_old, autoflush=False, expire_on_commit=False)
        with sf_old() as session, session.begin():
            for tag in ("a", "b"):
                ds_id = DatasetId(f"ds_rm_{tag}")
                snap_id = SnapshotId(f"snap_rm_{tag}")
                art_src_id = ArtifactId(f"art_src_{tag}")
                art_can_id = ArtifactId(f"art_can_{tag}")
                mat_id = MaterializationId(f"mat_rm_{tag}")
                src_sha = hashlib.sha256(tag.encode()).hexdigest()
                can_sha = hashlib.sha256(f"c_{tag}".encode()).hexdigest()
                create_dataset(session, dataset_id=ds_id, name=f"RM {tag}", now_utc=now)
                create_artifact(
                    session,
                    artifact_id=art_src_id,
                    dataset_id=ds_id,
                    category="source_snapshot",
                    relative_path=f"snapshots/ds_rm_{tag}/art_src_{tag}.csv",
                    byte_size=10,
                    sha256_hex=src_sha,
                    now_utc=now,
                )
                create_source_snapshot(
                    session,
                    snapshot_id=snap_id,
                    dataset_id=ds_id,
                    source_artifact_id=art_src_id,
                    original_filename="d.csv",
                    source_format="csv",
                    sha256_hex=src_sha,
                    byte_size=10,
                    now_utc=now,
                )
                create_artifact(
                    session,
                    artifact_id=art_can_id,
                    dataset_id=ds_id,
                    category="canonical_dataset",
                    relative_path=f"outputs/ds_rm_{tag}/canonical/art_can_{tag}.parquet",
                    byte_size=20,
                    sha256_hex=can_sha,
                    now_utc=now,
                )
                session.add(
                    ConnectorMaterializationORM(
                        id=mat_id.value,
                        dataset_id=ds_id.value,
                        source_snapshot_id=snap_id.value,
                        source_artifact_id=art_src_id.value,
                        source_sha256_hex=src_sha,
                        derived_artifact_id=art_can_id.value,
                        connector_version="1.0.0",
                        canonical_version="canonical_v1",
                        source_format="csv",
                        config_fingerprint="1" * 64,
                        config_json="{}",
                        status="succeeded",
                        derived_byte_size=20,
                        derived_sha256_hex=can_sha,
                        row_count=2,
                        column_count=1,
                        schema_fingerprint="4" * 64,
                        schema_json="{}",
                        provenance_json="{}",
                        diagnostics_json="{}",
                        error_code=None,
                        created_at_utc=now,
                        completed_at_utc=now,
                    )
                )
                session.add(
                    ProfilingRecordORM(
                        id=f"prof_rm_{tag}",
                        dataset_id=f"ds_rm_{tag}",
                        source_snapshot_id=f"snap_rm_{tag}",
                        materialization_id=f"mat_rm_{tag}",
                        canonical_artifact_id=f"art_can_{tag}",
                        canonical_artifact_sha256=hashlib.sha256(f"c_{tag}".encode()).hexdigest(),
                        canonical_schema_fingerprint="4" * 64,
                        configuration_fingerprint="5" * 64,
                        algorithm_version="polars_full_extended_aggregate_v2",
                        result_schema_version="extended_profile_v2",
                        profile_identity_fingerprint=hashlib.sha256(
                            f"p_{tag}".encode()
                        ).hexdigest(),
                        profile_json="{}",
                        profile_result_sha256=hashlib.sha256(b"{}").hexdigest(),
                        profile_byte_size=2,
                        created_at_utc=now,
                    )
                )
                session.add(
                    QualityAssessmentRecordORM(
                        id=f"qa_rm_{tag}",
                        dataset_id=f"ds_rm_{tag}",
                        source_snapshot_id=f"snap_rm_{tag}",
                        materialization_id=f"mat_rm_{tag}",
                        canonical_artifact_id=f"art_can_{tag}",
                        profile_id=f"prof_rm_{tag}",
                        profile_identity_fingerprint=hashlib.sha256(
                            f"p_{tag}".encode()
                        ).hexdigest(),
                        profile_result_sha256=hashlib.sha256(b"{}").hexdigest(),
                        canonical_artifact_sha256=hashlib.sha256(f"c_{tag}".encode()).hexdigest(),
                        canonical_schema_fingerprint="4" * 64,
                        profiling_configuration_fingerprint="5" * 64,
                        assessment_config_version="quality_assessment_config_v1",
                        assessment_configuration_fingerprint="6" * 64,
                        metric_registry_version="quality_metric_registry_v1",
                        algorithm_version="1.0.0",
                        result_schema_version="quality_assessment_result_v1",
                        evidence_trust_boundary="full_storage_and_artifact_verified",
                        assessment_identity_fingerprint=hashlib.sha256(
                            f"qa_{tag}".encode()
                        ).hexdigest(),
                        configuration_json="{}",
                        overall_outcome="observation_only",
                        is_observation_only=True,
                        total_configured_rules=0,
                        passed_rules=0,
                        failed_rules=0,
                        unevaluated_rules=0,
                        critical_failed_rules=0,
                        critical_unevaluated_rules=0,
                        observation_count=1,
                        assessment_json="{}",
                        assessment_result_sha256=hashlib.sha256(b"{}").hexdigest(),
                        assessment_byte_size=2,
                        created_at_utc=now,
                    )
                )
    finally:
        dispose_engine(eng_old)

    assert upgrade_database_to_head(db_path) == "g4b5c6d7e8f9"

    eng_head = create_sqlite_engine(db_path)
    try:
        with eng_head.connect() as conn:
            tables = set(inspect(conn).get_table_names())
            assert "recommendation_sets" in tables
            assert int(conn.execute(text("PRAGMA foreign_keys")).scalar_one()) == 1
            assert conn.execute(text("PRAGMA foreign_key_check")).fetchall() == []
            assert (
                int(
                    conn.execute(
                        text("SELECT COUNT(*) FROM quality_assessment_records")
                    ).scalar_one()
                )
                == 2
            )

            c_sha_a = hashlib.sha256(b"c_a").hexdigest()
            p_id_fp_a = hashlib.sha256(b"p_a").hexdigest()
            empty_sha = hashlib.sha256(b"{}").hexdigest()

            # Cross-dataset snapshot/profile/assessment FK violations must fail at SQLite level
            with pytest.raises(IntegrityError):
                conn.execute(
                    text(
                        "INSERT INTO recommendation_sets ("
                        "id, dataset_id, source_snapshot_id, materialization_id, "
                        "canonical_artifact_id, profile_id, assessment_id, "
                        "canonical_artifact_sha256, canonical_schema_fingerprint, "
                        "profile_identity_fingerprint, profile_result_sha256, "
                        "profiling_configuration_fingerprint, profiling_algorithm_version, "
                        "profiling_result_schema_version, assessment_identity_fingerprint, "
                        "assessment_result_sha256, config_version, configuration_fingerprint, "
                        "configuration_json, registry_version, engine_version, "
                        "result_schema_version, evidence_trust_boundary, "
                        "set_identity_fingerprint, total_recommendations, executable_count, "
                        "advisory_count, safety_warning_count, prerequisite_required_count, "
                        "insufficient_evidence_count, linked_failed_rule_count, "
                        "truncated_by_limit, recommendation_json, recommendation_result_sha256, "
                        "recommendation_byte_size, created_at_utc) VALUES ("
                        "'recset_cross', 'ds_rm_a', 'snap_rm_b', 'mat_rm_a', 'art_can_a', "
                        "'prof_rm_a', NULL, :csha, :s4, :pfp, :esha, :s5, "
                        "'polars_full_extended_aggregate_v2', 'extended_profile_v2', NULL, NULL, "
                        "'recommendation_config_v1', :s6, '{}', 'reg_v1', 'eng_v1', 'res_v1', "
                        "'full_storage_and_artifact_verified', :sfp, 0, 0, 0, 0, 0, 0, 0, 0, '{}', "
                        ":esha, 2, :ts)"
                    ),
                    {
                        "csha": c_sha_a,
                        "s4": "4" * 64,
                        "pfp": p_id_fp_a,
                        "esha": empty_sha,
                        "s5": "5" * 64,
                        "s6": "6" * 64,
                        "sfp": "9" * 64,
                        "ts": now.isoformat(),
                    },
                )
            conn.rollback()

            # Check constraint rejects partial nullable assessment binding (assessment_id set, hash NULL)
            with pytest.raises(IntegrityError):
                conn.execute(
                    text(
                        "INSERT INTO recommendation_sets ("
                        "id, dataset_id, source_snapshot_id, materialization_id, "
                        "canonical_artifact_id, profile_id, assessment_id, "
                        "canonical_artifact_sha256, canonical_schema_fingerprint, "
                        "profile_identity_fingerprint, profile_result_sha256, "
                        "profiling_configuration_fingerprint, profiling_algorithm_version, "
                        "profiling_result_schema_version, assessment_identity_fingerprint, "
                        "assessment_result_sha256, config_version, configuration_fingerprint, "
                        "configuration_json, registry_version, engine_version, "
                        "result_schema_version, evidence_trust_boundary, "
                        "set_identity_fingerprint, total_recommendations, executable_count, "
                        "advisory_count, safety_warning_count, prerequisite_required_count, "
                        "insufficient_evidence_count, linked_failed_rule_count, "
                        "truncated_by_limit, recommendation_json, recommendation_result_sha256, "
                        "recommendation_byte_size, created_at_utc) VALUES ("
                        "'recset_bad_ck', 'ds_rm_a', 'snap_rm_a', 'mat_rm_a', 'art_can_a', "
                        "'prof_rm_a', 'qa_rm_a', :csha, :s4, :pfp, :esha, :s5, "
                        "'polars_full_extended_aggregate_v2', 'extended_profile_v2', NULL, NULL, "
                        "'recommendation_config_v1', :s6, '{}', 'reg_v1', 'eng_v1', 'res_v1', "
                        "'full_storage_and_artifact_verified', :sfp, 0, 0, 0, 0, 0, 0, 0, 0, '{}', "
                        ":esha, 2, :ts)"
                    ),
                    {
                        "csha": c_sha_a,
                        "s4": "4" * 64,
                        "pfp": p_id_fp_a,
                        "esha": empty_sha,
                        "s5": "5" * 64,
                        "s6": "6" * 64,
                        "sfp": "8" * 64,
                        "ts": now.isoformat(),
                    },
                )
            conn.rollback()

            # Valid row prevents destructive downgrade
            conn.execute(
                text(
                    "INSERT INTO recommendation_sets ("
                    "id, dataset_id, source_snapshot_id, materialization_id, "
                    "canonical_artifact_id, profile_id, assessment_id, "
                    "canonical_artifact_sha256, canonical_schema_fingerprint, "
                    "profile_identity_fingerprint, profile_result_sha256, "
                    "profiling_configuration_fingerprint, profiling_algorithm_version, "
                    "profiling_result_schema_version, assessment_identity_fingerprint, "
                    "assessment_result_sha256, config_version, configuration_fingerprint, "
                    "configuration_json, registry_version, engine_version, "
                    "result_schema_version, evidence_trust_boundary, "
                    "set_identity_fingerprint, total_recommendations, executable_count, "
                    "advisory_count, safety_warning_count, prerequisite_required_count, "
                    "insufficient_evidence_count, linked_failed_rule_count, "
                    "truncated_by_limit, recommendation_json, recommendation_result_sha256, "
                    "recommendation_byte_size, created_at_utc) VALUES ("
                    "'recset_pop', 'ds_rm_a', 'snap_rm_a', 'mat_rm_a', 'art_can_a', "
                    "'prof_rm_a', 'qa_rm_a', :csha, :s4, :pfp, :esha, :s5, "
                    "'polars_full_extended_aggregate_v2', 'extended_profile_v2', :qafp, :esha, "
                    "'recommendation_config_v1', :s6, '{}', 'reg_v1', 'eng_v1', 'res_v1', "
                    "'full_storage_and_artifact_verified', :sfp, 0, 0, 0, 0, 0, 0, 0, 0, '{}', "
                    ":esha, 2, :ts)"
                ),
                {
                    "csha": c_sha_a,
                    "s4": "4" * 64,
                    "pfp": p_id_fp_a,
                    "esha": empty_sha,
                    "qafp": hashlib.sha256(b"qa_a").hexdigest(),
                    "s5": "5" * 64,
                    "s6": "6" * 64,
                    "sfp": "7" * 64,
                    "ts": now.isoformat(),
                },
            )
            conn.commit()
    finally:
        dispose_engine(eng_head)

    with pytest.raises(RuntimeError, match="Refusing destructive Alembic downgrade"):
        command.downgrade(alembic_cfg, "b8c9d0e1f2a3")

    eng_clr = create_sqlite_engine(db_path)
    try:
        with eng_clr.begin() as conn:
            conn.execute(text("DELETE FROM recommendation_sets"))
    finally:
        dispose_engine(eng_clr)

    command.downgrade(alembic_cfg, "b8c9d0e1f2a3")
    assert upgrade_database_to_head(db_path) == "g4b5c6d7e8f9"


# ---------------------------------------------------------------------------
# 2. HTTP Recommendation Generation, Persistence, History, Items & Previews
# ---------------------------------------------------------------------------


def test_http_recommendation_lifecycle_and_recommendation_previews(tmp_path: Path) -> None:
    secret = "SECRET_DONOR_VALUE_999"
    cfg = _cfg(tmp_path, "ws_http_34")
    app = create_app(cfg)
    csv_bytes = (
        b"clean_id,padded_num,note,amt\n"
        b"1,10,  Alice  ,100.50\n" + f"2, 42 ,,{secret}\n".encode() + b"1,10,  Alice  ,100.50\n"
    )

    with TestClient(app) as client:
        headers = _mut_headers(client)
        rheaders = _read_headers()
        seeded = _seed_dataset_and_profile(
            client,
            headers=headers,
            filename="donors.csv",
            csv_bytes=csv_bytes,
            dataset_name="Donor Audit 3.4",
            idem_prefix="http-34",
            with_assessment=True,
        )
        prof_id = seeded["profile_id"]
        mat_id = seeded["materialization_id"]
        qa_id = seeded["assessment_id"]
        canon_id = seeded["canonical_artifact_id"]

        # 1. Cross-origin rejected
        bad_origin = client.post(
            f"/api/v1/profiles/{prof_id}/recommendations",
            headers={**headers, "Origin": "https://evil.example"},
            json={},
        )
        assert bad_origin.status_code == 403

        # 2. Generate + persist recommendation set bound to verified profile & assessment
        gen1 = client.post(
            f"/api/v1/profiles/{prof_id}/recommendations",
            headers={**headers, "Content-Type": "application/json"},
            json={"assessment_id": qa_id, "include_advisories": True, "max_recommendations": 200},
        )
        assert gen1.status_code == 201, gen1.text
        assert "no-store" in gen1.headers["cache-control"]
        rec_sum = gen1.json()
        assert rec_sum["reused"] is False
        assert rec_sum["assessment_id"] == qa_id
        assert rec_sum["summary"]["linked_failed_rule_count"] >= 1
        rec_set_id = str(rec_sum["recommendation_set_id"])

        # Exact reuse returns 200 OK & identical fingerprint
        gen2 = client.post(
            f"/api/v1/profiles/{prof_id}/recommendations",
            headers={**headers, "Content-Type": "application/json"},
            json={"assessment_id": qa_id, "include_advisories": True, "max_recommendations": 200},
        )
        assert gen2.status_code == 200
        assert gen2.json()["reused"] is True
        assert gen2.json()["recommendation_set_id"] == rec_set_id
        assert gen2.json()["set_identity_fingerprint"] == rec_sum["set_identity_fingerprint"]

        # Second distinct config (no assessment, exclude advisories) -> new set
        gen_no_adv = client.post(
            f"/api/v1/profiles/{prof_id}/recommendations",
            headers={**headers, "Content-Type": "application/json"},
            json={"include_advisories": False, "max_recommendations": 100},
        )
        assert gen_no_adv.status_code == 201
        assert gen_no_adv.json()["summary"]["advisory_count"] == 0
        rec_set_no_adv = str(gen_no_adv.json()["recommendation_set_id"])

        # 3. History listing (profile + materialization) with keyset cursor
        h1 = client.get(
            f"/api/v1/profiles/{prof_id}/recommendations?limit=1",
            headers=rheaders,
        )
        assert h1.status_code == 200
        h1_j = h1.json()
        assert len(h1_j["items"]) == 1
        assert h1_j["items"][0]["recommendation_set_id"] == rec_set_no_adv
        assert h1_j["next_cursor"] is not None

        h2 = client.get(
            f"/api/v1/materializations/{mat_id}/recommendations?limit=1&cursor={h1_j['next_cursor']}",
            headers=rheaders,
        )
        assert h2.status_code == 200
        h2_j = h2.json()
        assert len(h2_j["items"]) == 1
        assert h2_j["items"][0]["recommendation_set_id"] == rec_set_id
        assert h2_j["next_cursor"] is None

        # 4. Summary + paginated item filtering & zero raw cell leakage
        get_sum = client.get(f"/api/v1/recommendation-sets/{rec_set_id}", headers=rheaders)
        assert get_sum.status_code == 200
        assert get_sum.json()["recommendation_set_id"] == rec_set_id

        bad_filter = client.get(
            f"/api/v1/recommendation-sets/{rec_set_id}/items?readiness=not_valid",
            headers=rheaders,
        )
        assert bad_filter.status_code == 400

        items_all = client.get(
            f"/api/v1/recommendation-sets/{rec_set_id}/items?limit=100",
            headers=rheaders,
        )
        assert items_all.status_code == 200
        items_body = items_all.json()
        assert secret not in json.dumps(items_body)
        assert "Alice" not in json.dumps(items_body)
        items = items_body["items"]
        assert len(items) == rec_sum["summary"]["total_recommendations"]

        exec_items = [i for i in items if i["readiness"] == "executable_single_step"]
        adv_items = [i for i in items if i["readiness"] != "executable_single_step"]
        assert exec_items and adv_items

        # 5. Recommendation-driven previews:
        #    (a) executable item (clean_id cast_column -> executable_verified)
        clean_item = next(i for i in exec_items if i["column_name"] == "clean_id")
        prev_clean = client.post(
            f"/api/v1/recommendation-sets/{rec_set_id}/items/{clean_item['recommendation_id']}/preview",
            headers={**headers, "Content-Type": "application/json"},
            json={},
        )
        assert prev_clean.status_code == 200, prev_clean.text
        pc = prev_clean.json()
        assert pc["recommendation_set_id"] == rec_set_id
        assert pc["recommendation_id"] == clean_item["recommendation_id"]
        assert pc["summary"]["status"] == "executable_verified"
        assert pc["summary"]["will_succeed_execution"] is True
        assert pc["authorization_required"] is True
        assert pc["authorization_issued"] is False
        assert pc["transformation_executed"] is False

        #    (b) padded_num whitespace trap caught as blocked_conversion_failure
        pad_item = next(i for i in exec_items if i["column_name"] == "padded_num")
        prev_pad = client.post(
            f"/api/v1/recommendation-sets/{rec_set_id}/items/{pad_item['recommendation_id']}/preview",
            headers=headers,
        )
        assert prev_pad.status_code == 200
        pp = prev_pad.json()
        assert pp["summary"]["status"] == "blocked_conversion_failure"
        assert pp["summary"]["will_succeed_execution"] is False
        assert pp["summary"]["rejected_row_count"] == 1
        assert secret not in json.dumps(pp)

        #    (c) non-executable advisory -> 409 CONFLICT
        prev_adv = client.post(
            f"/api/v1/recommendation-sets/{rec_set_id}/items/{adv_items[0]['recommendation_id']}/preview",
            headers=headers,
        )
        assert prev_adv.status_code == 409

        #    (d) caller cannot smuggle configuration overrides into item preview
        prev_override = client.post(
            f"/api/v1/recommendation-sets/{rec_set_id}/items/{clean_item['recommendation_id']}/preview",
            headers={**headers, "Content-Type": "application/json"},
            json={"configuration": {"operation": "remove_exact_duplicates"}},
        )
        assert prev_override.status_code == 400

        #    (e) missing recommendation_id -> 404
        prev_missing = client.post(
            f"/api/v1/recommendation-sets/{rec_set_id}/items/rec_0000000000000000/preview",
            headers=headers,
        )
        assert prev_missing.status_code == 404

        # 6. Manual transformation preview across ALL 6 Part 3.3 operations via HTTP
        all_ops = [
            {
                "operation": "rename_columns",
                "parameters": {"renames": [{"source": "note", "target": "donor_note"}]},
            },
            {"operation": "trim_whitespace", "parameters": {"columns": ["note"], "mode": "both"}},
            {
                "operation": "replace_values",
                "parameters": {
                    "column": "padded_num",
                    "replacements": [{"from": " 42 ", "to": "42"}],
                },
            },
            {
                "operation": "normalize_missing_values",
                "parameters": {
                    "column": "note",
                    "exact_markers": [],
                    "normalize_empty_string": True,
                },
            },
            {
                "operation": "cast_column",
                "parameters": {"column": "clean_id", "target_type": "Int64"},
            },
            {
                "operation": "remove_exact_duplicates",
                "parameters": {
                    "comparison": "full_row_exact",
                    "retention": "first_input_occurrence",
                },
            },
        ]
        for op_cfg in all_ops:
            pv = client.post(
                f"/api/v1/materializations/{mat_id}/transformations/preview",
                headers={**headers, "Content-Type": "application/json"},
                json={"configuration": op_cfg},
            )
            assert pv.status_code == 200, pv.text
            pv_j = pv.json()
            assert pv_j["summary"]["status"] == "executable_verified"
            assert pv_j["transformation_executed"] is False
            assert pv_j["authorization_issued"] is False
            assert secret not in json.dumps(pv_j)

        # Verify ZERO transformation executions, ZERO auth consumptions, ZERO processed outputs so far
        sf = cast(DbSessionFactory, app.state.session_factory)
        with sf() as s:
            assert int(s.scalar(select(func.count(TransformationExecutionORM.id))) or 0) == 0
            assert (
                int(
                    s.scalar(
                        select(
                            func.count(TransformationAuthorizationConsumptionORM.auth_nonce_sha256)
                        )
                    )
                    or 0
                )
                == 0
            )
            canon_row = s.get(ArtifactORM, canon_id)
            assert canon_row is not None
            assert (
                canon_row.sha256_hex
                == hashlib.sha256(
                    resolve_contained_path(cfg.layout.root, canon_row.relative_path).read_bytes()
                ).hexdigest()
            )

        # Explicit separate Part 3.3 authorize + execute succeeds cleanly after previews!
        exec_cfg = all_ops[5]
        auth_resp = client.post(
            f"/api/v1/materializations/{mat_id}/transformations/authorize",
            headers={**headers, "Content-Type": "application/json"},
            json={"configuration": exec_cfg, "explicit_confirmation": True},
        )
        assert auth_resp.status_code == 200, auth_resp.text
        exec_resp = client.post(
            f"/api/v1/materializations/{mat_id}/transformations/execute",
            headers={**headers, "Content-Type": "application/json"},
            json={
                "configuration": exec_cfg,
                "confirmation_token": auth_resp.json()["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert exec_resp.status_code == 201, exec_resp.text
        assert exec_resp.json()["accounting"]["removed_row_count"] == 1


# ---------------------------------------------------------------------------
# 3. Byte Budget, Invalid / Stale / Tampered Evidence & Rollback Safety
# ---------------------------------------------------------------------------


def test_recommendation_budget_tampering_staleness_and_mismatch_rejection(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_tamper_34")
    app = create_app(cfg)
    with TestClient(app) as client:
        headers = _mut_headers(client)
        rheaders = _read_headers()
        ds_a = _seed_dataset_and_profile(
            client,
            headers=headers,
            filename="a.csv",
            csv_bytes=(
                b"c1,c2,c3,c4,c5,c6\n"
                b"1,10.5,true,2026-01-15,  x  ,100\n"
                b"2,20.5,false,2026-02-20,  y  ,200\n"
                b"1,10.5,true,2026-01-15,  x  ,100\n"
            ),
            dataset_name="DS A",
            idem_prefix="tamp-a",
            with_assessment=True,
        )
        ds_b = _seed_dataset_and_profile(
            client,
            headers=headers,
            filename="b.csv",
            csv_bytes=b"id,val\n10,z\n20,w\n",
            dataset_name="DS B",
            idem_prefix="tamp-b",
            with_assessment=True,
        )

        # Cross-dataset / mismatched assessment rejected (409 StateConflictError)
        cross_gen = client.post(
            f"/api/v1/profiles/{ds_a['profile_id']}/recommendations",
            headers={**headers, "Content-Type": "application/json"},
            json={"assessment_id": ds_b["assessment_id"]},
        )
        assert cross_gen.status_code == 409

        # Policy limit exceeding -> 413
        sf = cast(DbSessionFactory, app.state.session_factory)
        with pytest.raises(Exception) as exc_info:
            low_cfg = _cfg(
                tmp_path,
                "ws_tamper_34",
                rec_policy=RecommendationPolicy(max_recommendations=5),
            )
            generate_and_persist_recommendations_sync(
                low_cfg,
                sf,
                profile_id=ProfileId(ds_a["profile_id"]),
            )
        assert exc_info.value.__class__.__name__ == "PayloadTooLargeError"

        # Aborted pre-commit hook leaves ZERO recommendation_sets rows
        with pytest.raises(RuntimeError, match="sim_crash"):
            generate_and_persist_recommendations_sync(
                cfg,
                sf,
                profile_id=ProfileId(ds_a["profile_id"]),
                before_commit_hook=lambda _s: (_ for _ in ()).throw(RuntimeError("sim_crash")),
            )
        with sf() as s:
            assert int(s.scalar(select(func.count(RecommendationSetRecordORM.id))) or 0) == 0

        # Valid persisted set created on A
        gen_ok = generate_and_persist_recommendations_sync(
            cfg,
            sf,
            profile_id=ProfileId(ds_a["profile_id"]),
            assessment_id=AssessmentId(ds_a["assessment_id"]),
        )
        rec_set_id = str(gen_ok.record.id)
        exec_item = next(i for i in gen_ok.result.recommendations if i.configuration is not None)

        # Byte-budget limit trimming verified on /items using small max_response_bytes policy
        budget_cfg = _cfg(
            tmp_path,
            "ws_tamper_34",
            rec_policy=RecommendationPolicy(max_response_bytes=4_096),
        )
        app.state.config = budget_cfg
        budget_resp = client.get(
            f"/api/v1/recommendation-sets/{rec_set_id}/items?limit=100",
            headers=rheaders,
        )
        assert budget_resp.status_code == 200
        bj = budget_resp.json()
        assert bj["response_budget_limited"] is True
        assert bj["returned_count"] < bj["total_count"]
        assert bj["has_more"] is True
        app.state.config = cfg

        # Tampered canonical Parquet -> generation AND preview reject (422)
        with sf() as s:
            art = s.get(ArtifactORM, ds_a["canonical_artifact_id"])
            assert art is not None
            canon_path = resolve_contained_path(cfg.layout.root, art.relative_path)
            orig_parquet = canon_path.read_bytes()
        canon_path.write_bytes(b"corrupted-parquet-bytes")
        prev_corrupt = client.post(
            f"/api/v1/recommendation-sets/{rec_set_id}/items/{exec_item.recommendation_id}/preview",
            headers=headers,
        )
        assert prev_corrupt.status_code == 422
        canon_path.write_bytes(orig_parquet)

        # Stale/tampered recommendation_json -> 422 DATA_INTEGRITY
        with sf() as s, s.begin():
            row = s.get(RecommendationSetRecordORM, rec_set_id)
            assert row is not None
            orig_json = row.recommendation_json
            row.recommendation_json = orig_json.replace(
                '"total_recommendations":', '"total_recommendations": '
            )
        with pytest.raises(DataIntegrityError):
            preview_recommendation_item_impact_sync(
                cfg,
                sf,
                recommendation_set_id=RecommendationSetId(rec_set_id),
                recommendation_id=exec_item.recommendation_id,
            )
        with sf() as s, s.begin():
            row = s.get(RecommendationSetRecordORM, rec_set_id)
            assert row is not None
            row.recommendation_json = orig_json

        # Unsupported legacy profiling v1 rejected cleanly
        with sf() as s, s.begin():
            p_b = s.get(ProfilingRecordORM, ds_b["profile_id"])
            assert p_b is not None
            p_b.algorithm_version = "polars_full_extended_aggregate_v1"
        with pytest.raises((ProfileIntegrityFailedError, DataIntegrityError)):
            generate_and_persist_recommendations_sync(
                cfg,
                sf,
                profile_id=ProfileId(ds_b["profile_id"]),
            )


# ---------------------------------------------------------------------------
# 4. Dataset Deletion Lifecycle, Concurrency Lock, & Worker Failure Recovery
# ---------------------------------------------------------------------------


def test_dataset_deletion_with_recommendations_and_worker_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _cfg(tmp_path, "ws_del_34")
    app = create_app(cfg)
    with TestClient(app) as client:
        headers = _mut_headers(client)
        rheaders = _read_headers()
        ds_target = _seed_dataset_and_profile(
            client,
            headers=headers,
            filename="target.csv",
            csv_bytes=b"id,val\n1,  foo  \n2,bar\n",
            dataset_name="Target Delete DS",
            idem_prefix="del34-t",
            with_assessment=True,
        )
        ds_keep = _seed_dataset_and_profile(
            client,
            headers=headers,
            filename="keep.csv",
            csv_bytes=b"id,val\n9,  baz  \n",
            dataset_name="Keep DS",
            idem_prefix="del34-k",
            with_assessment=True,
        )

        rec_target = client.post(
            f"/api/v1/profiles/{ds_target['profile_id']}/recommendations",
            headers={**headers, "Content-Type": "application/json"},
            json={"assessment_id": ds_target["assessment_id"]},
        ).json()["recommendation_set_id"]
        rec_keep = client.post(
            f"/api/v1/profiles/{ds_keep['profile_id']}/recommendations",
            headers={**headers, "Content-Type": "application/json"},
            json={"assessment_id": ds_keep["assessment_id"]},
        ).json()["recommendation_set_id"]

        sf = cast(DbSessionFactory, app.state.session_factory)
        # Lock contention during preview -> TransformationBusyError (409)
        with WorkspaceIngestionLock(
            cfg.layout, operation_id="busy_holder", conflict_on_same_key=False
        ):
            busy_resp = client.post(
                f"/api/v1/materializations/{ds_target['materialization_id']}/transformations/preview",
                headers={**headers, "Content-Type": "application/json"},
                json={
                    "configuration": {
                        "operation": "trim_whitespace",
                        "parameters": {"columns": ["val"], "mode": "both"},
                    }
                },
            )
            assert busy_resp.status_code == 409

        # Cancellation / worker timeout / crash during recommendation item preview cleans staging
        items = client.get(
            f"/api/v1/recommendation-sets/{rec_target}/items?limit=10", headers=rheaders
        ).json()["items"]
        exec_item = next(i for i in items if i["readiness"] == "executable_single_step")

        cancel_ev = threading.Event()
        with pytest.raises(TransformationCancelledError):
            preview_recommendation_item_impact_sync(
                cfg,
                sf,
                recommendation_set_id=RecommendationSetId(rec_target),
                recommendation_id=exec_item["recommendation_id"],
                cancel_event=cancel_ev,
                fault_hook=lambda st: cancel_ev.set() if st == "during_worker_running" else None,
            )
        assert [p.name for p in cfg.layout.staging_dir.iterdir() if p.name != ".ingest.lock"] == []

        src_root = str(Path(__file__).resolve().parents[1] / "src")
        slow_dir = tmp_path / "slow_34"
        slow_dir.mkdir(exist_ok=True)
        (slow_dir / "slow_34_w.py").write_text("import time\ntime.sleep(20)\n", encoding="utf-8")
        with monkeypatch.context() as mp:
            mp.setenv("PYTHONPATH", f"{slow_dir}{os.pathsep}{src_root}")
            slow_cfg = _cfg(
                tmp_path,
                "ws_del_34",
                tx_policy=TransformationPolicy(
                    worker_deadline_seconds=0.35, worker_kill_grace_seconds=0.3
                ),
            )
            with pytest.raises(WorkerTimeoutError):
                preview_recommendation_item_impact_sync(
                    slow_cfg,
                    sf,
                    recommendation_set_id=RecommendationSetId(rec_target),
                    recommendation_id=exec_item["recommendation_id"],
                    worker_module="slow_34_w",
                )
        assert [p.name for p in cfg.layout.staging_dir.iterdir() if p.name != ".ingest.lock"] == []

        # Active deletion journal blocks recommendation generation, retrieval, and preview (409)
        now_del = dt.datetime.now(dt.UTC)
        with sf() as s, s.begin():
            s.add(
                DeletionOperationORM(
                    id="del_active_blk34",
                    dataset_id=ds_target["dataset_id"],
                    plan_fingerprint="d" * 64,
                    auth_nonce_sha256="e" * 64,
                    auth_token_sha256=None,
                    eligibility="eligible",
                    status="staged",
                    metadata_committed=False,
                    staging_relpath="staging/del_active_blk34",
                    expected_snapshot_count=1,
                    expected_ingestion_count=1,
                    expected_materialization_count=1,
                    expected_artifact_count=2,
                    deleted_materialization_count=0,
                    deleted_ingestion_count=0,
                    deleted_snapshot_count=0,
                    deleted_artifact_count=0,
                    error_code=None,
                    created_at_utc=now_del,
                    updated_at_utc=now_del,
                    completed_at_utc=None,
                )
            )
        assert (
            client.post(
                f"/api/v1/profiles/{ds_target['profile_id']}/recommendations",
                headers={**headers, "Content-Type": "application/json"},
                json={},
            ).status_code
            == 409
        )
        assert (
            client.get(f"/api/v1/recommendation-sets/{rec_target}", headers=rheaders).status_code
            == 409
        )
        assert (
            client.post(
                f"/api/v1/recommendation-sets/{rec_target}/items/{exec_item['recommendation_id']}/preview",
                headers=headers,
            ).status_code
            == 409
        )
        with sf() as s, s.begin():
            row_del = s.get(DeletionOperationORM, "del_active_blk34")
            assert row_del is not None
            s.delete(row_del)

        # Dataset deletion plan discovers recommendation_set_count accurately
        plan = client.get(
            f"/api/v1/datasets/{ds_target['dataset_id']}/deletion-plan",
            headers=rheaders,
        )
        assert plan.status_code == 200
        plan_j = plan.json()
        assert plan_j["eligibility"] == "eligible"
        assert plan_j["impact"]["recommendation_set_count"] == 1

        # Stale deletion plan if a second recommendation set is created after planning
        client.post(
            f"/api/v1/profiles/{ds_target['profile_id']}/recommendations",
            headers={**headers, "Content-Type": "application/json"},
            json={"include_advisories": False},
        )
        auth_stale = client.post(
            f"/api/v1/datasets/{ds_target['dataset_id']}/deletion-authorization",
            headers={**headers, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": plan_j["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        )
        assert auth_stale.status_code == 409

        # Fresh deletion plan sees count=2, authorizes & deletes target cleanly, keeps ds_keep!
        plan2 = client.get(
            f"/api/v1/datasets/{ds_target['dataset_id']}/deletion-plan",
            headers=rheaders,
        ).json()
        assert plan2["impact"]["recommendation_set_count"] == 2
        auth_ok = client.post(
            f"/api/v1/datasets/{ds_target['dataset_id']}/deletion-authorization",
            headers={**headers, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": plan2["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        )
        assert auth_ok.status_code == 200
        del_exec = client.post(
            f"/api/v1/datasets/{ds_target['dataset_id']}/deletion-execution",
            headers={**headers, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": plan2["plan_fingerprint"],
                "confirmation_token": auth_ok.json()["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert del_exec.status_code == 200
        assert del_exec.json()["status"] == "completed"

        # Deleted dataset recommendations return 404; kept dataset recommendations stay 200 OK
        assert (
            client.get(f"/api/v1/recommendation-sets/{rec_target}", headers=rheaders).status_code
            == 404
        )
        assert (
            client.get(f"/api/v1/recommendation-sets/{rec_keep}", headers=rheaders).status_code
            == 200
        )

        with sf() as s:
            assert (
                int(
                    s.scalar(
                        select(func.count(RecommendationSetRecordORM.id)).where(
                            RecommendationSetRecordORM.dataset_id == ds_target["dataset_id"]
                        )
                    )
                    or 0
                )
                == 0
            )
            assert int(s.scalar(select(func.count(RecommendationSetRecordORM.id))) or 0) == 1

        # Crash worker cleanup leaves no orphan prv_ dirs after reconciliation
        crash_dir = tmp_path / "crash_34"
        crash_dir.mkdir(exist_ok=True)
        (crash_dir / "crash_34_w.py").write_text("import os\nos._exit(9)\n", encoding="utf-8")
        keep_items = client.get(
            f"/api/v1/recommendation-sets/{rec_keep}/items?limit=10", headers=rheaders
        ).json()["items"]
        keep_exec = next(i for i in keep_items if i["readiness"] == "executable_single_step")
        with monkeypatch.context() as mp:
            mp.setenv("PYTHONPATH", f"{crash_dir}{os.pathsep}{src_root}")
            with pytest.raises(WorkerFailedError):
                preview_recommendation_item_impact_sync(
                    cfg,
                    sf,
                    recommendation_set_id=RecommendationSetId(rec_keep),
                    recommendation_id=keep_exec["recommendation_id"],
                    worker_module="crash_34_w",
                )
        rep = reconcile_workspace_ingestion(cfg, sf)
        assert rep.storage_healthy
        assert [p.name for p in cfg.layout.staging_dir.iterdir() if p.name != ".ingest.lock"] == []
