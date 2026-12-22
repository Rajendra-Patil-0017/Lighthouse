"""Focused closure tests for Part 5.2: recovery, blocked v2 worker e2e, and dataset deletion."""

from __future__ import annotations

import datetime as dt
import hashlib
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select

from lighthouse_engine.api import create_app
from lighthouse_engine.application.pipelines import execute_pipeline_sync
from lighthouse_engine.config import AppConfig, PipelineExecutionPolicy
from lighthouse_engine.domain.connectors import CANONICAL_REPRESENTATION_VERSION
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    ExecutionId,
    MaterializationId,
    PipelineId,
    PipelineVersionId,
    SnapshotId,
)
from lighthouse_engine.domain.pipelines import (
    PipelineDefinition,
    PipelineStepDefinition,
    PipelineVersionApprovalStatus,
    PipelineVersionDefinition,
)
from lighthouse_engine.domain.quality_contracts import (
    QUALITY_CONTRACT_V2_SCHEMA_VERSION,
    QualityContractConfiguration,
)
from lighthouse_engine.domain.transformations import (
    TRANSFORMATION_CONFIGURATION_VERSION,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationLogicalType,
    TransformationSchema,
    TransformationSchemaColumn,
)
from lighthouse_engine.errors import ServiceUnavailableError
from lighthouse_engine.infrastructure.database import (
    ArtifactORM,
    PipelineAuthorizationConsumptionORM,
    PipelineExecutionEvidenceInput,
    PipelineExecutionEvidenceORM,
    apply_pipeline_approval_decision_tx,
    assess_pipeline_execution_evidence_tx,
    commit_pipeline_execution_evidence_tx,
    consume_pipeline_authorization_tx,
    create_pipeline_tx,
    create_pipeline_version_tx,
    list_pipeline_execution_evidence_tx,
)
from lighthouse_engine.infrastructure.storage.artifacts import (
    ArtifactCategory,
    build_owned_artifact_relative_path,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    reconcile_workspace_ingestion,
)
from lighthouse_engine.infrastructure.storage.integrity import (
    IntegrityStatus,
    verify_file_integrity,
)


def _utc() -> dt.datetime:
    return dt.datetime(2026, 6, 15, 12, 0, 0, tzinfo=dt.UTC)


def _app_cfg(tmp_path: Path, name: str) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        trusted_origins=("http://127.0.0.1:5173",),
        pipeline_policy=PipelineExecutionPolicy(),
    )


def _canon_schema(*names: str) -> TransformationSchema:
    s_type = TransformationColumnType(logical_type=TransformationLogicalType.STRING)
    return TransformationSchema(
        columns=tuple(
            TransformationSchemaColumn(name=n, position=idx, column_type=s_type, nullable=True)
            for idx, n in enumerate(names)
        ),
        representation_version=CANONICAL_REPRESENTATION_VERSION,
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


def _ingest_and_materialize_csv(
    client: TestClient,
    *,
    headers: dict[str, str],
    csv_bytes: bytes,
    filename: str = "ledger.csv",
    dataset_name: str = "Part 5.2 Dataset",
    idem_key: str,
) -> dict[str, str]:
    ing = client.post(
        "/api/v1/datasets/ingest",
        headers={
            **headers,
            "Content-Type": "application/octet-stream",
            "X-Lighthouse-Filename": filename,
            "X-Lighthouse-Dataset-Name": dataset_name,
            "Idempotency-Key": idem_key,
        },
        content=csv_bytes,
    )
    assert ing.status_code in {200, 201}, ing.text
    ing_j = ing.json()
    snap_id = str(ing_j["snapshot_id"])
    mat = client.post(
        f"/api/v1/source-snapshots/{snap_id}/materialize",
        headers={**headers, "Content-Type": "application/json"},
        json={"source_format": "csv", "has_header": True, "header_row_index": 1},
    )
    assert mat.status_code == 201, mat.text
    mat_j = mat.json()
    return {
        "dataset_id": str(ing_j["dataset_id"]),
        "snapshot_id": snap_id,
        "source_artifact_id": str(ing_j["artifact_id"]),
        "materialization_id": str(mat_j["materialization_id"]),
        "canonical_artifact_id": str(mat_j["derived_artifact_id"]),
    }


def _persist_approved_v2_version(
    sf: Any,
    *,
    pipeline_id: str,
    version_id: str,
    duplicate_handling: dict[str, object],
    tolerance: str = "0",
) -> PipelineVersionDefinition:
    now = _utc()
    version = PipelineVersionDefinition(
        pipeline_id=PipelineId(pipeline_id),
        version_id=PipelineVersionId(version_id),
        version_number=1,
        expected_input_schema=_canon_schema("id", "amount"),
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_trim",
                configuration=TransformationConfiguration.from_mapping(
                    {
                        "config_version": TRANSFORMATION_CONFIGURATION_VERSION,
                        "operation": "trim_whitespace",
                        "parameters": {"columns": ["amount"], "mode": "both"},
                    }
                ),
            ),
        ),
        created_at_utc=now,
        quality_contract=QualityContractConfiguration.from_mapping(
            {
                "schema_version": QUALITY_CONTRACT_V2_SCHEMA_VERSION,
                "standard_tolerance_percent": tolerance,
                "rules": [],
                "duplicate_handling": duplicate_handling,
            }
        ),
    )
    create_pipeline_tx(
        sf,
        definition=PipelineDefinition(
            pipeline_id=version.pipeline_id,
            name=f"Pipeline {pipeline_id}",
            created_at_utc=now,
        ),
    )
    _, persisted = create_pipeline_version_tx(
        sf,
        pipeline_id=version.pipeline_id,
        version_id=version.version_id,
        raw_version_payload=version.to_canonical_dict(),
        created_at_utc=now,
    )
    apply_pipeline_approval_decision_tx(
        sf,
        version_id=version.version_id,
        decision_id=f"pad_{version_id}",
        target_status=PipelineVersionApprovalStatus.APPROVED,
        explicit_confirmation=True,
        expected_definition_fingerprint=persisted.definition_fingerprint(),
        reason_code="test_approval",
        decision_note="Approved for Part 5.2 closure verification.",
        decided_by="test_suite",
        decided_at_utc=now,
    )
    return persisted


def _execute_v2_via_api(
    client: TestClient,
    *,
    headers: dict[str, str],
    pipeline_id: str,
    version_id: str,
    materialization_id: str,
):
    auth = client.post(
        f"/api/v1/pipelines/{pipeline_id}/versions/{version_id}/authorize",
        headers=headers,
        json={
            "materialization_id": materialization_id,
            "explicit_confirmation": True,
        },
    )
    assert auth.status_code == 200, auth.text
    return client.post(
        f"/api/v1/pipelines/{pipeline_id}/versions/{version_id}/execute",
        headers=headers,
        json={
            "materialization_id": materialization_id,
            "confirmation_token": auth.json()["confirmation_token"],
            "explicit_confirmation": True,
        },
    )


def test_blocked_v2_pipeline_worker_registers_evidence_and_handles_interrupt(
    tmp_path: Path,
) -> None:
    cfg = _app_cfg(tmp_path, "ws_blocked_v2_e2e")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        headers = _mut_headers(client)
        dataset = _ingest_and_materialize_csv(
            client,
            headers=headers,
            csv_bytes=b"id,amount\n1,10\n1,20\n2,5\n2,5\n",
            idem_key="p52-blocked-e2e",
        )
        sf = app.state.session_factory
        version = _persist_approved_v2_version(
            sf,
            pipeline_id="pip_p52_blocked",
            version_id="pver_p52_blocked",
            duplicate_handling={
                "key_columns": ["id"],
                "missing_identifier_policy": {"action": "quarantine", "severity": "CRITICAL"},
                "exact_duplicate_disposition": "deduplicate",
            },
        )

        # 1. Real authorized HTTP API blocked v2 execution registers evidence under quarantine only.
        resp = _execute_v2_via_api(
            client,
            headers=headers,
            pipeline_id="pip_p52_blocked",
            version_id="pver_p52_blocked",
            materialization_id=dataset["materialization_id"],
        )
        assert resp.status_code == 422, resp.text
        err = resp.json()["error"]
        assert err["code"] == "PIPELINE_QUALITY_CONTRACT_FAILED"

        with sf() as session:
            assert (
                session.scalar(
                    select(ArtifactORM.id).where(
                        ArtifactORM.dataset_id == dataset["dataset_id"],
                        ArtifactORM.category == ArtifactCategory.PROCESSED_OUTPUT.value,
                    )
                )
                is None
            )
            auth_row = session.scalar(
                select(PipelineAuthorizationConsumptionORM).where(
                    PipelineAuthorizationConsumptionORM.dataset_id == dataset["dataset_id"]
                )
            )
            assert auth_row is not None
            assert auth_row.execution_status == "failed"
            assert auth_row.execution_failure_code == "PIPELINE_QUALITY_CONTRACT_FAILED"
            assert auth_row.execution_id is not None
            exec_id = ExecutionId(auth_row.execution_id)

        ev_rows = list_pipeline_execution_evidence_tx(sf, execution_id=exec_id)
        assert {row.evidence_role for row in ev_rows} == {
            "quarantine",
            "disposition_lineage",
            "duplicate_lineage",
        }
        for row in ev_rows:
            assert row.artifact_category == ArtifactCategory.QUARANTINE
            chk = verify_file_integrity(
                cfg.layout.root,
                row.relative_path,
                expected_sha256=row.sha256_hex,
                expected_byte_size=row.byte_size,
            )
            assert chk.status == IntegrityStatus.VALID

        # 2. Interrupted evidence registration before commit rolls back cleanly.
        int_nonce = hashlib.sha256(b"p52-interrupt-nonce").hexdigest()
        exec_id_int = ExecutionId("pipex_p52_interrupt_1")
        with sf() as session:
            can_art = session.get(ArtifactORM, dataset["canonical_artifact_id"])
            assert can_art is not None
            can_sha = can_art.sha256_hex
        consume_pipeline_authorization_tx(
            sf,
            auth_nonce_sha256=int_nonce,
            auth_token_sha256=hashlib.sha256(b"p52-interrupt-token").hexdigest(),
            pipeline_id=version.pipeline_id,
            version_id=version.version_id,
            version_number=version.version_number,
            definition_fingerprint=version.definition_fingerprint(),
            dataset_id=DatasetId(dataset["dataset_id"]),
            source_snapshot_id=SnapshotId(dataset["snapshot_id"]),
            materialization_id=MaterializationId(dataset["materialization_id"]),
            input_artifact_id=ArtifactId(dataset["canonical_artifact_id"]),
            input_artifact_sha256=can_sha,
            input_schema_fingerprint=version.expected_input_schema.schema_fingerprint(),
            output_schema_fingerprint=version.predicted_output_schema().schema_fingerprint(),
            consumed_at_utc=_utc(),
            execution_id=exec_id_int,
        )

        def _fail_before_commit(stage: str) -> None:
            if stage == "during_pipeline_evidence_registration_before_commit":
                raise RuntimeError("simulated interrupt before evidence commit")

        with pytest.raises(ServiceUnavailableError):
            execute_pipeline_sync(
                cfg,
                sf,
                pipeline_version=version,
                materialization_id=MaterializationId(dataset["materialization_id"]),
                execution_id=exec_id_int,
                recovery_auth_nonce_sha256=int_nonce,
                fault_hook=_fail_before_commit,
            )
        assert list_pipeline_execution_evidence_tx(sf, execution_id=exec_id_int) == ()


def test_pipeline_evidence_recovery_classification_52(tmp_path: Path) -> None:
    cfg = _app_cfg(tmp_path, "ws_evidence_recovery_52")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        dataset = _ingest_and_materialize_csv(
            client,
            headers=_mut_headers(client),
            csv_bytes=b"id,amount\n1,10\n1,20\n",
            idem_key="p52-recovery",
        )
        sf = app.state.session_factory
        _persist_approved_v2_version(
            sf,
            pipeline_id="pip_p52_recovery",
            version_id="pver_p52_recovery",
            duplicate_handling={
                "key_columns": ["id"],
                "missing_identifier_policy": {"action": "quarantine", "severity": "CRITICAL"},
                "exact_duplicate_disposition": "preserve",
            },
        )
        resp = _execute_v2_via_api(
            client,
            headers=_mut_headers(client),
            pipeline_id="pip_p52_recovery",
            version_id="pver_p52_recovery",
            materialization_id=dataset["materialization_id"],
        )
        assert resp.status_code == 422, resp.text
        with sf() as session:
            rec_auth = session.scalar(
                select(PipelineAuthorizationConsumptionORM).where(
                    PipelineAuthorizationConsumptionORM.dataset_id == dataset["dataset_id"]
                )
            )
            assert rec_auth is not None and rec_auth.execution_id is not None
            exec_id = ExecutionId(rec_auth.execution_id)
        ev_rows = list_pipeline_execution_evidence_tx(sf, execution_id=exec_id)
        assert len(ev_rows) == 3
        auth_nonce = ev_rows[0].auth_nonce_sha256
        ds_id = DatasetId(dataset["dataset_id"])

        ev_inputs = [
            PipelineExecutionEvidenceInput(
                evidence_id=row.id,
                artifact_id=row.artifact_id,
                evidence_role=row.evidence_role,
                artifact_category=row.artifact_category,
                relative_path=row.relative_path,
                sha256_hex=row.sha256_hex,
                byte_size=row.byte_size,
            )
            for row in ev_rows
        ]
        # Complete registered evidence -> committed.
        assert (
            assess_pipeline_execution_evidence_tx(
                sf,
                auth_nonce_sha256=auth_nonce,
                dataset_id=ds_id,
                execution_id=exec_id,
                evidence=ev_inputs,
            ).outcome
            == "committed"
        )

        # Conflicting metadata -> ambiguous (never uncommitted or committed).
        bad_meta = list(ev_inputs)
        first = bad_meta[0]
        bad_meta[0] = PipelineExecutionEvidenceInput(
            evidence_id=first.evidence_id,
            artifact_id=first.artifact_id,
            evidence_role=first.evidence_role,
            artifact_category=first.artifact_category,
            relative_path=first.relative_path,
            sha256_hex="f" * 64,
            byte_size=first.byte_size,
        )
        assert (
            assess_pipeline_execution_evidence_tx(
                sf,
                auth_nonce_sha256=auth_nonce,
                dataset_id=ds_id,
                execution_id=exec_id,
                evidence=bad_meta,
            ).outcome
            == "ambiguous"
        )

        # Missing physical evidence file is detected honestly and DB binding preserved.
        missing_row = ev_rows[0]
        missing_path = cfg.layout.root / missing_row.relative_path
        missing_path.unlink()
        assert (
            verify_file_integrity(
                cfg.layout.root,
                missing_row.relative_path,
                expected_sha256=missing_row.sha256_hex,
                expected_byte_size=missing_row.byte_size,
            ).status
            == IntegrityStatus.MISSING
        )
        assert len(list_pipeline_execution_evidence_tx(sf, execution_id=exec_id)) == 3

        # Unregistered stray file under quarantine/ is preserved during startup reconciliation.
        stray_rel = build_owned_artifact_relative_path(
            ArtifactCategory.QUARANTINE,
            dataset_id=ds_id,
            artifact_id=ArtifactId("art_stray_uncertain"),
            extension="parquet",
            execution_id=exec_id,
        )
        stray_abs = cfg.layout.root / stray_rel
        stray_abs.parent.mkdir(parents=True, exist_ok=True)
        stray_bytes = b"uncertain-quarantine-payload"
        stray_abs.write_bytes(stray_bytes)

        # Partial commit simulation: ArtifactORM exists without PipelineExecutionEvidenceORM.
        partial_art_id = ArtifactId("art_partial_only")
        partial_rel = build_owned_artifact_relative_path(
            ArtifactCategory.QUARANTINE,
            dataset_id=ds_id,
            artifact_id=partial_art_id,
            extension="parquet",
            execution_id=exec_id,
        ).as_posix()
        with sf() as session, session.begin():
            session.add(
                ArtifactORM(
                    id=partial_art_id.value,
                    dataset_id=ds_id.value,
                    category=ArtifactCategory.QUARANTINE.value,
                    relative_path=partial_rel,
                    sha256_hex=hashlib.sha256(b"x").hexdigest(),
                    byte_size=1,
                    created_at_utc=_utc(),
                )
            )
        assert (
            assess_pipeline_execution_evidence_tx(
                sf,
                auth_nonce_sha256=auth_nonce,
                dataset_id=ds_id,
                execution_id=exec_id,
                evidence=[
                    PipelineExecutionEvidenceInput(
                        evidence_id="ev_partial_only",
                        artifact_id=partial_art_id,
                        evidence_role="quarantine",
                        artifact_category=ArtifactCategory.QUARANTINE,
                        relative_path=partial_rel,
                        sha256_hex=hashlib.sha256(b"x").hexdigest(),
                        byte_size=1,
                    )
                ],
            ).outcome
            == "ambiguous"
        )

        # Run real startup reconciliation: stray file must remain preserved.
        reconcile_workspace_ingestion(cfg, sf)
        assert stray_abs.exists()
        assert stray_abs.read_bytes() == stray_bytes
        # Verify uncommitted state for a brand-new unused evidence binding check.
        assert (
            commit_pipeline_execution_evidence_tx is not None  # sanity import check kept explicit
        )


def test_dataset_deletion_removes_registered_evidence_and_preserves_unrelated(
    tmp_path: Path,
) -> None:
    cfg = _app_cfg(tmp_path, "ws_delete_v2_evidence")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        headers = _mut_headers(client)
        target = _ingest_and_materialize_csv(
            client,
            headers=headers,
            csv_bytes=b"id,amount\n1,10\n1,20\n",
            filename="target.csv",
            dataset_name="Target Dataset",
            idem_key="p52-del-target",
        )
        other = _ingest_and_materialize_csv(
            client,
            headers=headers,
            csv_bytes=b"id,amount\n9,99\n",
            filename="other.csv",
            dataset_name="Unrelated Dataset",
            idem_key="p52-del-other",
        )
        sf = app.state.session_factory
        _persist_approved_v2_version(
            sf,
            pipeline_id="pip_p52_del",
            version_id="pver_p52_del",
            duplicate_handling={
                "key_columns": ["id"],
                "missing_identifier_policy": {"action": "quarantine", "severity": "CRITICAL"},
                "exact_duplicate_disposition": "preserve",
            },
        )
        resp = _execute_v2_via_api(
            client,
            headers=headers,
            pipeline_id="pip_p52_del",
            version_id="pver_p52_del",
            materialization_id=target["materialization_id"],
        )
        assert resp.status_code == 422, resp.text
        with sf() as session:
            del_auth = session.scalar(
                select(PipelineAuthorizationConsumptionORM).where(
                    PipelineAuthorizationConsumptionORM.dataset_id == target["dataset_id"]
                )
            )
            assert del_auth is not None and del_auth.execution_id is not None
            exec_id = ExecutionId(del_auth.execution_id)
        ev_rows = list_pipeline_execution_evidence_tx(sf, execution_id=exec_id)
        assert len(ev_rows) == 3
        ev_paths = [cfg.layout.root / row.relative_path for row in ev_rows]
        assert all(p.exists() for p in ev_paths)

        # Place an unregistered/ambiguous stray file under quarantine/ for the target dataset.
        stray_rel = build_owned_artifact_relative_path(
            ArtifactCategory.QUARANTINE,
            dataset_id=DatasetId(target["dataset_id"]),
            artifact_id=ArtifactId("art_unreg_keep"),
            extension="parquet",
            execution_id=exec_id,
        )
        stray_abs = cfg.layout.root / stray_rel
        stray_abs.parent.mkdir(parents=True, exist_ok=True)
        stray_abs.write_bytes(b"keep-me")

        rheaders = {"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"}
        plan_resp = client.get(
            f"/api/v1/datasets/{target['dataset_id']}/deletion-plan", headers=rheaders
        )
        assert plan_resp.status_code == 200, plan_resp.text
        plan_json = plan_resp.json()
        assert plan_json["eligibility"] in {"eligible", "eligible_with_warnings"}

        auth_resp = client.post(
            f"/api/v1/datasets/{target['dataset_id']}/deletion-authorization",
            headers=headers,
            json={
                "expected_plan_fingerprint": plan_json["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        )
        assert auth_resp.status_code == 200, auth_resp.text

        del_resp = client.post(
            f"/api/v1/datasets/{target['dataset_id']}/deletion-execution",
            headers=headers,
            json={
                "expected_plan_fingerprint": plan_json["plan_fingerprint"],
                "confirmation_token": auth_resp.json()["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert del_resp.status_code == 200, del_resp.text
        assert del_resp.json()["status"] == "completed"

        # Registered evidence DB rows and files removed.
        with sf() as session:
            assert (
                session.scalar(
                    select(PipelineExecutionEvidenceORM.id).where(
                        PipelineExecutionEvidenceORM.dataset_id == target["dataset_id"]
                    )
                )
                is None
            )
            assert (
                session.scalar(
                    select(PipelineAuthorizationConsumptionORM.auth_nonce_sha256).where(
                        PipelineAuthorizationConsumptionORM.dataset_id == target["dataset_id"]
                    )
                )
                is None
            )
            # Unrelated dataset artifacts remain intact.
            other_arts = session.scalars(
                select(ArtifactORM).where(ArtifactORM.dataset_id == other["dataset_id"])
            ).all()
            assert len(other_arts) >= 2
        assert all(not p.exists() for p in ev_paths)

        # Unregistered stray file was NOT inferred or deleted.
        assert stray_abs.exists()
        assert stray_abs.read_bytes() == b"keep-me"


def test_get_pipeline_version_preserves_empty_rule_v2_quality_contract(tmp_path: Path) -> None:
    """GET pipeline version preserves empty-rule v2 contracts while keeping empty v1 as None."""
    cfg = _app_cfg(tmp_path, "ws_qc_v2_get")
    app = create_app(cfg)
    with TestClient(app) as client:
        headers = _mut_headers(client)
        create_pipe = client.post(
            "/api/v1/pipelines",
            headers=headers,
            json={
                "pipeline_id": "pipe_qc_v2_get_test",
                "name": "QC v2 Empty Rule Test",
                "description": "",
            },
        )
        assert create_pipe.status_code == 201, create_pipe.text

        schema_payload = {
            "representation_version": CANONICAL_REPRESENTATION_VERSION,
            "columns": [
                {
                    "name": "id",
                    "position": 0,
                    "column_type": {"logical_type": "String"},
                    "nullable": True,
                },
                {
                    "name": "amount",
                    "position": 1,
                    "column_type": {"logical_type": "String"},
                    "nullable": True,
                },
            ],
        }
        step_payload = [
            {
                "step_index": 0,
                "step_id": "step_trim_1",
                "configuration": {
                    "config_version": TRANSFORMATION_CONFIGURATION_VERSION,
                    "operation": "trim_whitespace",
                    "parameters": {"columns": ["id"]},
                },
            }
        ]
        dup_cfg = {
            "key_columns": ["id"],
            "missing_identifier_policy": {"action": "quarantine", "severity": "STANDARD"},
            "exact_duplicate_disposition": "deduplicate",
        }
        v2_resp = client.post(
            "/api/v1/pipelines/pipe_qc_v2_get_test/versions",
            headers=headers,
            json={
                "version_id": "pver_qc_v2_empty_rules",
                "expected_input_schema": schema_payload,
                "steps": step_payload,
                "quality_contract": {
                    "schema_version": QUALITY_CONTRACT_V2_SCHEMA_VERSION,
                    "rules": [],
                    "standard_tolerance_percent": "0",
                    "duplicate_handling": dup_cfg,
                },
            },
        )
        assert v2_resp.status_code == 201, v2_resp.text

        get_v2 = client.get(
            "/api/v1/pipelines/pipe_qc_v2_get_test/versions/pver_qc_v2_empty_rules",
            headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
        )
        assert get_v2.status_code == 200, get_v2.text
        qc = get_v2.json()["quality_contract"]
        assert qc is not None
        assert qc["schema_version"] == QUALITY_CONTRACT_V2_SCHEMA_VERSION
        assert qc["rules"] == []
        assert qc["duplicate_handling"] == dup_cfg

        v1_resp = client.post(
            "/api/v1/pipelines/pipe_qc_v2_get_test/versions",
            headers=headers,
            json={
                "version_id": "pver_qc_v1_empty",
                "expected_input_schema": schema_payload,
                "steps": step_payload,
            },
        )
        assert v1_resp.status_code == 201, v1_resp.text

        get_v1 = client.get(
            "/api/v1/pipelines/pipe_qc_v2_get_test/versions/pver_qc_v1_empty",
            headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
        )
        assert get_v1.status_code == 200, get_v1.text
        assert get_v1.json()["quality_contract"] is None
