"""Part 4.3 pipeline approval, versioning, authorization, and API tests."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select, text, update
from sqlalchemy.exc import IntegrityError

from lighthouse_engine.api import create_app
from lighthouse_engine.application.pipelines import execute_authorized_pipeline_sync
from lighthouse_engine.config import AppConfig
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
    PipelineStepDefinition,
    PipelineVersionApprovalStatus,
    PipelineVersionDefinition,
    compute_pipeline_token_sha256,
    issue_pipeline_authorization_token,
    verify_pipeline_authorization_token,
)
from lighthouse_engine.domain.transformations import (
    TRANSFORMATION_CONFIGURATION_VERSION,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationInputIdentity,
    TransformationLogicalType,
    TransformationSchema,
    TransformationSchemaColumn,
)
from lighthouse_engine.errors import (
    InvalidPipelineAuthorizationError,
    PipelineAuthorizationConsumedError,
    PipelineCancelledError,
    PipelineIntegrityFailedError,
    StateConflictError,
    StorageWriteFailedError,
    WorkerFailedError,
    WorkerTimeoutError,
)
from lighthouse_engine.infrastructure.database import (
    ArtifactORM,
    PipelineApprovalDecisionORM,
    PipelineAuthorizationConsumptionORM,
    PipelineVersionORM,
    apply_pipeline_approval_decision_tx,
    consume_pipeline_authorization_tx,
    create_dataset,
    get_pipeline_version_bundle_tx,
    mark_pipeline_authorization_worker_started_tx,
    session_scope,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    WorkspaceIngestionLock,
    reconcile_workspace_ingestion,
)


def _utc() -> dt.datetime:
    return dt.datetime(2026, 12, 19, 12, 0, 0, tzinfo=dt.UTC)


def _cfg(tmp_path: Path, name: str) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "testserver"),
        trusted_origins=("http://127.0.0.1:5173",),
    )


def _mut_headers(client: TestClient) -> dict[str, str]:
    token = client.get(
        "/api/v1/security/mutation-token",
        headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
    )
    assert token.status_code == 200
    return {
        "Origin": "http://127.0.0.1:5173",
        "X-Lighthouse-Request": "1",
        "X-Lighthouse-Mutation-Token": token.json()["token"],
    }


def _read_headers() -> dict[str, str]:
    return {
        "Origin": "http://127.0.0.1:5173",
        "X-Lighthouse-Request": "1",
    }


def _ingest_and_materialize(
    client: TestClient,
    headers: dict[str, str],
    *,
    filename: str,
    idem_key: str,
    dataset_name: str,
) -> dict[str, object]:
    ingested = client.post(
        "/api/v1/datasets/ingest",
        headers={
            **headers,
            "Content-Type": "application/octet-stream",
            "X-Lighthouse-Filename": filename,
            "Idempotency-Key": idem_key,
            "X-Lighthouse-Dataset-Name": dataset_name,
        },
        content=b"id,num\n001,10\n002,20\n",
    )
    assert ingested.status_code == 201, ingested.text
    ing_body = ingested.json()
    materialized = client.post(
        f"/api/v1/source-snapshots/{ing_body['snapshot_id']}/materialize",
        headers={**headers, "Content-Type": "application/json"},
        json={"source_format": "csv"},
    )
    assert materialized.status_code == 201, materialized.text
    mat_body = materialized.json()
    mat_body["dataset_id"] = ing_body["dataset_id"]
    mat_body["snapshot_id"] = ing_body["snapshot_id"]
    mat_body["canonical_artifact_id"] = mat_body["derived_artifact_id"]
    mat_body["canonical_sha256"] = mat_body["artifact_sha256_hex"]
    return mat_body


def _version_payload() -> dict[str, object]:
    string_type = TransformationColumnType(logical_type=TransformationLogicalType.STRING)
    return {
        "version_id": "pver_43_api",
        "notes": "Initial explicit approval version",
        "expected_input_schema": {
            "representation_version": CANONICAL_REPRESENTATION_VERSION,
            "columns": [
                {
                    "name": "id",
                    "position": 0,
                    "column_type": {
                        "logical_type": string_type.logical_type.value,
                        "precision": None,
                        "scale": None,
                    },
                    "nullable": True,
                    "source_column_ref": "id",
                },
                {
                    "name": "num",
                    "position": 1,
                    "column_type": {
                        "logical_type": string_type.logical_type.value,
                        "precision": None,
                        "scale": None,
                    },
                    "nullable": True,
                    "source_column_ref": "num",
                },
            ],
        },
        "steps": [
            {
                "step_index": 0,
                "step_id": "step_trim",
                "configuration": {
                    "config_version": TRANSFORMATION_CONFIGURATION_VERSION,
                    "operation": "trim_whitespace",
                    "parameters": {"columns": ["id"], "mode": "both"},
                },
            }
        ],
    }


def test_pipeline_governance_api_approval_authorization_and_replay(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_43_api")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)

    with TestClient(app) as client:
        headers = _mut_headers(client)
        mat = _ingest_and_materialize(
            client,
            headers,
            filename="pipeline43.csv",
            idem_key="idem-pipeline43",
            dataset_name="Pipeline 4.3",
        )

        created = client.post(
            "/api/v1/pipelines",
            headers=headers,
            json={
                "pipeline_id": "pip_43_api",
                "name": "Pipeline 4.3 API",
                "description": "Explicit governance workflow",
            },
        )
        assert created.status_code == 201, created.text

        version = client.post(
            "/api/v1/pipelines/pip_43_api/versions",
            headers=headers,
            json=_version_payload(),
        )
        assert version.status_code == 201, version.text
        version_body = version.json()
        assert version_body["approval_status"] == "draft"

        detail = client.get(
            "/api/v1/pipelines/pip_43_api",
            headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
        )
        assert detail.status_code == 200

        approval = client.post(
            "/api/v1/pipelines/pip_43_api/versions/pver_43_api/approval",
            headers=headers,
            json={
                "target_status": "approved",
                "explicit_confirmation": True,
                "expected_definition_fingerprint": version_body["definition_fingerprint"],
                "reason_code": "developer_approval",
                "decision_note": "Approved for Part 4.3 API test",
                "decided_by": "test_suite",
            },
        )
        assert approval.status_code == 200, approval.text

        authorized = client.post(
            "/api/v1/pipelines/pip_43_api/versions/pver_43_api/authorize",
            headers=headers,
            json={
                "materialization_id": mat["materialization_id"],
                "explicit_confirmation": True,
            },
        )
        assert authorized.status_code == 200, authorized.text
        auth_body = authorized.json()
        assert auth_body["source_snapshot_id"] == mat["snapshot_id"]

        executed = client.post(
            "/api/v1/pipelines/pip_43_api/versions/pver_43_api/execute",
            headers=headers,
            json={
                "materialization_id": mat["materialization_id"],
                "confirmation_token": auth_body["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert executed.status_code == 200, executed.text
        assert executed.json()["integrity_verified"] is True
        execution_id = executed.json()["execution_id"]
        sf = app.state.session_factory
        assert sf is not None
        with session_scope(sf) as session:
            execution_auth = session.scalar(
                select(PipelineAuthorizationConsumptionORM).where(
                    PipelineAuthorizationConsumptionORM.auth_token_sha256
                    == compute_pipeline_token_sha256(auth_body["confirmation_token"])
                )
            )
            assert execution_auth is not None
            assert execution_auth.execution_status == "succeeded"
            assert execution_auth.execution_id == execution_id
            assert execution_auth.worker_pid is not None
            assert execution_auth.worker_started_at_utc is not None
            assert execution_auth.execution_finished_at_utc is not None

        replay = client.post(
            "/api/v1/pipelines/pip_43_api/versions/pver_43_api/execute",
            headers=headers,
            json={
                "materialization_id": mat["materialization_id"],
                "confirmation_token": auth_body["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert replay.status_code == 409
        assert replay.json()["error"]["code"] == "PIPELINE_AUTHORIZATION_CONSUMED"


def test_pipeline_governance_rejects_retired_and_tampered_tokens(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_43_governance")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)

    with TestClient(app) as client:
        headers = _mut_headers(client)
        mat = _ingest_and_materialize(
            client,
            headers,
            filename="pipeline-governance.csv",
            idem_key="idem-pipeline-governance",
            dataset_name="Governance",
        )
        sf = app.state.session_factory
        assert sf is not None

        created = client.post(
            "/api/v1/pipelines",
            headers=headers,
            json={
                "pipeline_id": "pip_43_governance",
                "name": "Governance rejection",
                "description": "",
            },
        )
        assert created.status_code == 201

        version = client.post(
            "/api/v1/pipelines/pip_43_governance/versions",
            headers=headers,
            json={
                **_version_payload(),
                "version_id": "pver_43_governance",
            },
        )
        assert version.status_code == 201
        definition_fingerprint = version.json()["definition_fingerprint"]

        approved = client.post(
            "/api/v1/pipelines/pip_43_governance/versions/pver_43_governance/approval",
            headers=headers,
            json={
                "target_status": "approved",
                "explicit_confirmation": True,
                "expected_definition_fingerprint": definition_fingerprint,
                "reason_code": "approve",
                "decision_note": "",
                "decided_by": "test_suite",
            },
        )
        assert approved.status_code == 200

        retired = client.post(
            "/api/v1/pipelines/pip_43_governance/versions/pver_43_governance/approval",
            headers=headers,
            json={
                "target_status": "retired",
                "explicit_confirmation": True,
                "expected_definition_fingerprint": definition_fingerprint,
                "reason_code": "retire",
                "decision_note": "",
                "decided_by": "test_suite",
            },
        )
        assert retired.status_code == 200

        unauthorized = client.post(
            "/api/v1/pipelines/pip_43_governance/versions/pver_43_governance/authorize",
            headers=headers,
            json={
                "materialization_id": mat["materialization_id"],
                "explicit_confirmation": True,
            },
        )
        assert unauthorized.status_code == 409
        assert unauthorized.json()["error"]["code"] == "PIPELINE_VERSION_NOT_APPROVED"


def test_pipeline_authorization_token_signature_expiry_and_snapshot_binding() -> None:
    string_type = TransformationColumnType(logical_type=TransformationLogicalType.STRING)
    input_schema = TransformationSchema(
        representation_version=CANONICAL_REPRESENTATION_VERSION,
        columns=(
            TransformationSchemaColumn(
                name="id",
                position=0,
                column_type=string_type,
                nullable=True,
                source_column_ref="id",
            ),
        ),
    )

    config = TransformationConfiguration.from_mapping(
        {
            "config_version": TRANSFORMATION_CONFIGURATION_VERSION,
            "operation": "trim_whitespace",
            "parameters": {"columns": ["id"], "mode": "both"},
        }
    )
    version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_43_token"),
        version_id=PipelineVersionId("pver_43_token"),
        version_number=1,
        expected_input_schema=input_schema,
        steps=(PipelineStepDefinition(0, "step_trim", config),),
        created_at_utc=_utc(),
    )
    identity = TransformationInputIdentity(
        dataset_id=DatasetId("ds_43_token"),
        input_artifact_id=ArtifactId("art_43_token"),
        input_artifact_sha256="a" * 64,
        input_representation_version=CANONICAL_REPRESENTATION_VERSION,
        input_schema_fingerprint=input_schema.schema_fingerprint(),
        source_snapshot_id=SnapshotId("snap_43_token"),
        source_materialization_id=MaterializationId("mat_43_token"),
    )
    token, _ = issue_pipeline_authorization_token(
        signing_secret=b"s" * 32,
        pipeline_version=version,
        approval_status=PipelineVersionApprovalStatus.APPROVED,
        materialization_id=MaterializationId("mat_43_token"),
        input_identity=identity,
        output_schema_fingerprint="2" * 64,
        explicit_confirmation=True,
        ttl_seconds=10,
        clock=lambda: 100.0,
    )

    with pytest.raises(InvalidPipelineAuthorizationError):
        verify_pipeline_authorization_token(
            token[:-1] + ("0" if token[-1] != "0" else "1"),
            signing_secret=b"s" * 32,
            expected_pipeline_version=version,
            expected_materialization_id=MaterializationId("mat_43_token"),
            expected_input_identity=identity,
            expected_output_schema_fingerprint="2" * 64,
            clock=lambda: 101.0,
        )

    with pytest.raises(InvalidPipelineAuthorizationError):
        verify_pipeline_authorization_token(
            token,
            signing_secret=b"s" * 32,
            expected_pipeline_version=version,
            expected_materialization_id=MaterializationId("mat_43_token"),
            expected_input_identity=identity,
            expected_output_schema_fingerprint="2" * 64,
            clock=lambda: 111.0,
        )

    mismatched_identity = TransformationInputIdentity(
        dataset_id=identity.dataset_id,
        input_artifact_id=identity.input_artifact_id,
        input_artifact_sha256=identity.input_artifact_sha256,
        input_representation_version=identity.input_representation_version,
        input_schema_fingerprint=identity.input_schema_fingerprint,
        source_snapshot_id=SnapshotId("snap_43_other"),
        source_materialization_id=identity.source_materialization_id,
    )
    with pytest.raises(InvalidPipelineAuthorizationError):
        verify_pipeline_authorization_token(
            token,
            signing_secret=b"s" * 32,
            expected_pipeline_version=version,
            expected_materialization_id=MaterializationId("mat_43_token"),
            expected_input_identity=mismatched_identity,
            expected_output_schema_fingerprint="2" * 64,
            clock=lambda: 101.0,
        )


def test_pipeline_authorization_repository_rejects_context_mismatch(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_43_repo")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)

    with TestClient(app) as client:
        headers = _mut_headers(client)
        mat = _ingest_and_materialize(
            client,
            headers,
            filename="pipeline-repository.csv",
            idem_key="idem-pipeline-repository",
            dataset_name="Repository",
        )
        sf = app.state.session_factory
        assert sf is not None

        created = client.post(
            "/api/v1/pipelines",
            headers=headers,
            json={
                "pipeline_id": "pip_43_repository",
                "name": "Repository context",
                "description": "",
            },
        )
        assert created.status_code == 201
        version = client.post(
            "/api/v1/pipelines/pip_43_repository/versions",
            headers=headers,
            json={
                **_version_payload(),
                "version_id": "pver_43_repository",
            },
        )
        assert version.status_code == 201
        fp = version.json()["definition_fingerprint"]
        apply_pipeline_approval_decision_tx(
            sf,
            version_id=PipelineVersionId("pver_43_repository"),
            decision_id="pad_43_repository",
            target_status=PipelineVersionApprovalStatus.APPROVED,
            explicit_confirmation=True,
            expected_definition_fingerprint=fp,
            reason_code="approve",
            decision_note="",
            decided_by="test_suite",
            decided_at_utc=_utc(),
        )

        consume_without_snapshot: Any = consume_pipeline_authorization_tx
        missing_snapshot_kwargs: dict[str, Any] = {
            "auth_nonce_sha256": "0" * 64,
            "auth_token_sha256": "0" * 64,
            "pipeline_id": PipelineId("pip_43_repository"),
            "version_id": PipelineVersionId("pver_43_repository"),
            "version_number": 1,
            "definition_fingerprint": fp,
            "dataset_id": DatasetId(str(mat["dataset_id"])),
            "materialization_id": MaterializationId(mat["materialization_id"]),
            "input_artifact_id": ArtifactId(str(mat["canonical_artifact_id"])),
            "input_artifact_sha256": str(mat["canonical_sha256"]),
            "input_schema_fingerprint": "1" * 64,
            "output_schema_fingerprint": "2" * 64,
            "consumed_at_utc": _utc(),
        }
        with pytest.raises(TypeError, match="source_snapshot_id"):
            consume_without_snapshot(sf, **missing_snapshot_kwargs)

        with pytest.raises(StateConflictError):
            consume_pipeline_authorization_tx(
                sf,
                auth_nonce_sha256="0" * 64,
                auth_token_sha256="0" * 64,
                pipeline_id=PipelineId("pip_43_repository"),
                version_id=PipelineVersionId("pver_43_repository"),
                version_number=1,
                definition_fingerprint=fp,
                dataset_id=DatasetId(str(mat["dataset_id"])),
                source_snapshot_id=SnapshotId("snap_mismatched"),
                materialization_id=MaterializationId(mat["materialization_id"]),
                input_artifact_id=ArtifactId(str(mat["canonical_artifact_id"])),
                input_artifact_sha256=str(mat["canonical_sha256"]),
                input_schema_fingerprint="1" * 64,
                output_schema_fingerprint="2" * 64,
                consumed_at_utc=_utc(),
                execution_id=ExecutionId("pipex_" + "0" * 24),
            )

        consume_pipeline_authorization_tx(
            sf,
            auth_nonce_sha256="1" * 64,
            auth_token_sha256="a" * 64,
            pipeline_id=PipelineId("pip_43_repository"),
            version_id=PipelineVersionId("pver_43_repository"),
            version_number=1,
            definition_fingerprint=fp,
            dataset_id=DatasetId(str(mat["dataset_id"])),
            source_snapshot_id=SnapshotId(str(mat["snapshot_id"])),
            materialization_id=MaterializationId(mat["materialization_id"]),
            input_artifact_id=ArtifactId(str(mat["canonical_artifact_id"])),
            input_artifact_sha256=str(mat["canonical_sha256"]),
            input_schema_fingerprint="1" * 64,
            output_schema_fingerprint="2" * 64,
            consumed_at_utc=_utc(),
            execution_id=ExecutionId("pipex_" + "1" * 24),
        )

        with pytest.raises(PipelineAuthorizationConsumedError):
            consume_pipeline_authorization_tx(
                sf,
                auth_nonce_sha256="1" * 64,
                auth_token_sha256="b" * 64,
                pipeline_id=PipelineId("pip_43_repository"),
                version_id=PipelineVersionId("pver_43_repository"),
                version_number=1,
                definition_fingerprint=fp,
                dataset_id=DatasetId(str(mat["dataset_id"])),
                source_snapshot_id=SnapshotId(str(mat["snapshot_id"])),
                materialization_id=MaterializationId(mat["materialization_id"]),
                input_artifact_id=ArtifactId(str(mat["canonical_artifact_id"])),
                input_artifact_sha256=str(mat["canonical_sha256"]),
                input_schema_fingerprint="1" * 64,
                output_schema_fingerprint="2" * 64,
                consumed_at_utc=_utc(),
                execution_id=ExecutionId("pipex_" + "1" * 24),
            )


def test_pipeline_authorization_concurrent_consumption_is_atomic(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_43_concurrent")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)

    with TestClient(app) as client:
        headers = _mut_headers(client)
        mat = _ingest_and_materialize(
            client,
            headers,
            filename="pipeline-concurrent.csv",
            idem_key="idem-pipeline-concurrent",
            dataset_name="Concurrent",
        )
        sf = app.state.session_factory
        assert sf is not None

        created = client.post(
            "/api/v1/pipelines",
            headers=headers,
            json={
                "pipeline_id": "pip_43_concurrent",
                "name": "Concurrent consumption",
                "description": "",
            },
        )
        assert created.status_code == 201
        version = client.post(
            "/api/v1/pipelines/pip_43_concurrent/versions",
            headers={
                **headers,
                "Content-Type": "application/json",
            },
            json={**_version_payload(), "version_id": "pver_43_concurrent"},
        )
        assert version.status_code == 201
        fp = version.json()["definition_fingerprint"]
        apply_pipeline_approval_decision_tx(
            sf,
            version_id=PipelineVersionId("pver_43_concurrent"),
            decision_id="pad_43_concurrent",
            target_status=PipelineVersionApprovalStatus.APPROVED,
            explicit_confirmation=True,
            expected_definition_fingerprint=fp,
            reason_code="approve",
            decision_note="",
            decided_by="test_suite",
            decided_at_utc=_utc(),
        )

        def consume(token_id: str) -> str:
            try:
                consume_pipeline_authorization_tx(
                    sf,
                    auth_nonce_sha256="4" * 64,
                    auth_token_sha256=token_id,
                    pipeline_id=PipelineId("pip_43_concurrent"),
                    version_id=PipelineVersionId("pver_43_concurrent"),
                    version_number=1,
                    definition_fingerprint=fp,
                    dataset_id=DatasetId(str(mat["dataset_id"])),
                    source_snapshot_id=SnapshotId(str(mat["snapshot_id"])),
                    materialization_id=MaterializationId(str(mat["materialization_id"])),
                    input_artifact_id=ArtifactId(str(mat["canonical_artifact_id"])),
                    input_artifact_sha256=str(mat["canonical_sha256"]),
                    input_schema_fingerprint="1" * 64,
                    output_schema_fingerprint="2" * 64,
                    consumed_at_utc=_utc(),
                    execution_id=ExecutionId("pipex_" + "4" * 24),
                )
                return "consumed"
            except PipelineAuthorizationConsumedError:
                return "duplicate"

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(consume, ("b" * 64, "c" * 64)))

        assert sorted(outcomes).count("consumed") == 1
        assert sorted(outcomes).count("duplicate") == 1


def test_persisted_pipeline_version_orm_fields_are_cross_checked(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_43_version_integrity")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)

    with TestClient(app) as client:
        headers = _mut_headers(client)
        for pipeline_id, name in (
            ("pip_43_integrity", "Integrity"),
            ("pip_43_integrity_other", "Integrity target"),
        ):
            created = client.post(
                "/api/v1/pipelines",
                headers=headers,
                json={"pipeline_id": pipeline_id, "name": name, "description": ""},
            )
            assert created.status_code == 201, created.text

        created_version = client.post(
            "/api/v1/pipelines/pip_43_integrity/versions",
            headers=headers,
            json={
                **_version_payload(),
                "version_id": "pver_43_integrity",
            },
        )
        assert created_version.status_code == 201, created_version.text
        sf = app.state.session_factory
        assert sf is not None
        bundle = get_pipeline_version_bundle_tx(
            sf,
            version_id=PipelineVersionId("pver_43_integrity"),
        )
        assert bundle is not None
        record = bundle[1]

        corruptions = (
            ("pipeline_id", "pip_43_integrity_other", "pip_43_integrity"),
            ("version_number", 2, 1),
            (
                "expected_input_schema_fingerprint",
                "e" * 64,
                record.expected_input_schema_fingerprint,
            ),
            ("expected_input_schema_json", "{}", record.expected_input_schema_json),
            (
                "predicted_output_schema_fingerprint",
                "f" * 64,
                record.predicted_output_schema_fingerprint,
            ),
            ("predicted_output_schema_json", "{}", record.predicted_output_schema_json),
            ("steps_json", "[]", record.steps_json),
            ("notes", "tampered", record.notes),
            ("definition_fingerprint", "a" * 64, record.definition_fingerprint),
            (
                "canonical_version_json",
                record.canonical_version_json.replace('"state":"draft"', '"state":"approved"'),
                record.canonical_version_json,
            ),
            (
                "canonical_version_json",
                record.canonical_version_json.replace(
                    '"version_id":"pver_43_integrity"',
                    '"version_id":"pver_43_other"',
                ),
                record.canonical_version_json,
            ),
            (
                "created_at_utc",
                dt.datetime(2026, 12, 20, 12, 0, tzinfo=dt.UTC),
                record.created_at_utc,
            ),
        )
        with session_scope(sf) as session:
            session.execute(text("DROP TRIGGER trg_pipeline_versions_immutable_update"))

        for field, corrupt_value, original_value in corruptions:
            with session_scope(sf) as session:
                if field == "created_at_utc":
                    session.execute(
                        update(PipelineVersionORM)
                        .where(PipelineVersionORM.id == "pver_43_integrity")
                        .values(created_at_utc=corrupt_value)
                    )
                else:
                    session.execute(
                        text(f"UPDATE pipeline_versions SET {field} = :value WHERE id = :id"),
                        {"value": corrupt_value, "id": "pver_43_integrity"},
                    )
            with pytest.raises(PipelineIntegrityFailedError):
                get_pipeline_version_bundle_tx(
                    sf,
                    version_id=PipelineVersionId("pver_43_integrity"),
                )
            with session_scope(sf) as session:
                if field == "created_at_utc":
                    session.execute(
                        update(PipelineVersionORM)
                        .where(PipelineVersionORM.id == "pver_43_integrity")
                        .values(created_at_utc=original_value)
                    )
                else:
                    session.execute(
                        text(f"UPDATE pipeline_versions SET {field} = :value WHERE id = :id"),
                        {"value": original_value, "id": "pver_43_integrity"},
                    )


def test_pipeline_approval_history_is_bound_and_append_only(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_43_approval_integrity")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)

    with TestClient(app) as client:
        headers = _mut_headers(client)
        created = client.post(
            "/api/v1/pipelines",
            headers=headers,
            json={
                "pipeline_id": "pip_43_decision_integrity",
                "name": "Decision integrity",
                "description": "",
            },
        )
        assert created.status_code == 201
        version = client.post(
            "/api/v1/pipelines/pip_43_decision_integrity/versions",
            headers=headers,
            json={
                **_version_payload(),
                "version_id": "pver_43_decision_integrity",
            },
        )
        assert version.status_code == 201
        decision = client.post(
            "/api/v1/pipelines/pip_43_decision_integrity/versions/"
            "pver_43_decision_integrity/approval",
            headers=headers,
            json={
                "target_status": "approved",
                "explicit_confirmation": True,
                "expected_definition_fingerprint": version.json()["definition_fingerprint"],
                "reason_code": "approved",
                "decision_note": "",
                "decided_by": "test_suite",
            },
        )
        assert decision.status_code == 200
        sf = app.state.session_factory
        assert sf is not None
        decision_id = decision.json()["decision_id"]
        bundle = get_pipeline_version_bundle_tx(
            sf,
            version_id=PipelineVersionId("pver_43_decision_integrity"),
        )
        assert bundle is not None
        approved_record = bundle[1]
        approved_decided_at = bundle[3][0].decided_at_utc

        with pytest.raises(IntegrityError):
            with session_scope(sf) as session:
                session.execute(
                    text(
                        "UPDATE pipeline_approval_decisions SET decision_note = 'rewritten' "
                        "WHERE id = :id"
                    ),
                    {"id": decision_id},
                )
        with pytest.raises(IntegrityError):
            with session_scope(sf) as session:
                session.execute(
                    text("DELETE FROM pipeline_approval_decisions WHERE id = :id"),
                    {"id": decision_id},
                )
        with pytest.raises(IntegrityError):
            with session_scope(sf) as session:
                session.execute(
                    update(PipelineVersionORM)
                    .where(PipelineVersionORM.id == "pver_43_decision_integrity")
                    .values(
                        approval_status="retired",
                        retired_at_utc=dt.datetime(2026, 12, 21, tzinfo=dt.UTC),
                    )
                )

        with session_scope(sf) as session:
            session.execute(text("DROP TRIGGER trg_pipeline_approval_decisions_immutable_update"))
            session.execute(text("DROP TRIGGER trg_pipeline_approval_pointer_matches_decision"))
            session.execute(
                update(PipelineApprovalDecisionORM)
                .where(PipelineApprovalDecisionORM.id == decision_id)
                .values(decided_at_utc=dt.datetime(2026, 12, 20, 12, 0, tzinfo=dt.UTC))
            )
        with pytest.raises(PipelineIntegrityFailedError):
            get_pipeline_version_bundle_tx(
                sf,
                version_id=PipelineVersionId("pver_43_decision_integrity"),
            )

        with session_scope(sf) as session:
            session.execute(
                update(PipelineApprovalDecisionORM)
                .where(PipelineApprovalDecisionORM.id == decision_id)
                .values(decided_at_utc=approved_decided_at)
            )
            session.execute(
                text(
                    "UPDATE pipeline_versions SET approval_decision_id = 'pad_missing' "
                    "WHERE id = :id"
                ),
                {"id": "pver_43_decision_integrity"},
            )
        with pytest.raises(PipelineIntegrityFailedError):
            get_pipeline_version_bundle_tx(
                sf,
                version_id=PipelineVersionId("pver_43_decision_integrity"),
            )

        with session_scope(sf) as session:
            session.execute(
                text(
                    "UPDATE pipeline_versions SET approval_decision_id = :decision_id "
                    "WHERE id = :id"
                ),
                {"decision_id": decision_id, "id": "pver_43_decision_integrity"},
            )
        with pytest.raises(IntegrityError):
            with session_scope(sf) as session:
                session.execute(
                    text(
                        "UPDATE pipeline_approval_decisions SET version_number = 99 WHERE id = :id"
                    ),
                    {"id": decision_id},
                )
        assert (
            get_pipeline_version_bundle_tx(
                sf,
                version_id=PipelineVersionId("pver_43_decision_integrity"),
            )
            is not None
        )
        assert approved_record.approval_decision_id == decision_id


def test_pipeline_public_api_rejects_cross_context_authorizations(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_43_cross_context")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)

    with TestClient(app) as client:
        headers = _mut_headers(client)
        mat_a = _ingest_and_materialize(
            client,
            headers,
            filename="cross-a.csv",
            idem_key="idem-cross-a",
            dataset_name="Cross A",
        )
        mat_b = _ingest_and_materialize(
            client,
            headers,
            filename="cross-b.csv",
            idem_key="idem-cross-b",
            dataset_name="Cross B",
        )
        created = client.post(
            "/api/v1/pipelines",
            headers=headers,
            json={
                "pipeline_id": "pip_43_cross_context",
                "name": "Cross context",
                "description": "",
            },
        )
        assert created.status_code == 201
        v1 = client.post(
            "/api/v1/pipelines/pip_43_cross_context/versions",
            headers=headers,
            json={**_version_payload(), "version_id": "pver_43_cross_a"},
        )
        assert v1.status_code == 201
        approval_body = {
            "target_status": "approved",
            "explicit_confirmation": True,
            "expected_definition_fingerprint": v1.json()["definition_fingerprint"],
            "reason_code": "approve",
            "decision_note": "",
            "decided_by": "test_suite",
        }
        approve_v1 = client.post(
            "/api/v1/pipelines/pip_43_cross_context/versions/pver_43_cross_a/approval",
            headers=headers,
            json=approval_body,
        )
        assert approve_v1.status_code == 200
        v2 = client.post(
            "/api/v1/pipelines/pip_43_cross_context/versions",
            headers=headers,
            json={**_version_payload(), "version_id": "pver_43_cross_b"},
        )
        assert v2.status_code == 201
        approve_v2 = client.post(
            "/api/v1/pipelines/pip_43_cross_context/versions/pver_43_cross_b/approval",
            headers=headers,
            json={
                **approval_body,
                "expected_definition_fingerprint": v2.json()["definition_fingerprint"],
            },
        )
        assert approve_v2.status_code == 200

        grant_response = client.post(
            "/api/v1/pipelines/pip_43_cross_context/versions/pver_43_cross_a/authorize",
            headers=headers,
            json={"materialization_id": mat_a["materialization_id"], "explicit_confirmation": True},
        )
        assert grant_response.status_code == 200, grant_response.text
        grant = grant_response.json()

        def execute(version_id: str, materialization_id: str, token: str):
            return client.post(
                f"/api/v1/pipelines/pip_43_cross_context/versions/{version_id}/execute",
                headers=headers,
                json={
                    "materialization_id": materialization_id,
                    "confirmation_token": token,
                    "explicit_confirmation": True,
                },
            )

        cross_dataset = execute(
            "pver_43_cross_a",
            str(mat_b["materialization_id"]),
            str(grant["confirmation_token"]),
        )
        cross_version = execute(
            "pver_43_cross_b",
            str(mat_a["materialization_id"]),
            str(grant["confirmation_token"]),
        )

        sf = app.state.session_factory
        assert sf is not None
        version_bundle = get_pipeline_version_bundle_tx(
            sf,
            version_id=PipelineVersionId("pver_43_cross_a"),
        )
        assert version_bundle is not None
        identity = TransformationInputIdentity(
            dataset_id=DatasetId(str(grant["dataset_id"])),
            input_artifact_id=ArtifactId(str(grant["input_artifact_id"])),
            input_artifact_sha256=str(grant["input_artifact_sha256"]),
            input_representation_version=CANONICAL_REPRESENTATION_VERSION,
            input_schema_fingerprint=str(grant["input_schema_fingerprint"]),
            source_snapshot_id=SnapshotId(str(grant["source_snapshot_id"])),
            source_materialization_id=MaterializationId(str(grant["materialization_id"])),
        )
        secret = app.state.pipeline_signing_secret

        def issue_for(changed_identity: TransformationInputIdentity) -> str:
            token, _ = issue_pipeline_authorization_token(
                signing_secret=secret,
                pipeline_version=version_bundle[2],
                approval_status=PipelineVersionApprovalStatus.APPROVED,
                materialization_id=MaterializationId(str(grant["materialization_id"])),
                input_identity=changed_identity,
                output_schema_fingerprint=str(grant["output_schema_fingerprint"]),
                explicit_confirmation=True,
                ttl_seconds=cfg.pipeline_policy.authorization_ttl_seconds,
                token_version=cfg.pipeline_policy.token_version,
            )
            return token

        cross_snapshot = execute(
            "pver_43_cross_a",
            str(mat_a["materialization_id"]),
            issue_for(
                replace(
                    identity,
                    source_snapshot_id=SnapshotId("snap_other_context"),
                )
            ),
        )
        cross_artifact = execute(
            "pver_43_cross_a",
            str(mat_a["materialization_id"]),
            issue_for(replace(identity, input_artifact_id=ArtifactId("art_other_context"))),
        )
        for response in (cross_dataset, cross_version, cross_snapshot, cross_artifact):
            assert response.status_code != 200
            assert response.json()["error"]["code"] == "INVALID_PIPELINE_AUTHORIZATION"
        with session_scope(sf) as session:
            assert (
                session.scalar(
                    select(PipelineAuthorizationConsumptionORM.auth_nonce_sha256).where(
                        PipelineAuthorizationConsumptionORM.dataset_id == str(mat_a["dataset_id"])
                    )
                )
                is None
            )


def test_pipeline_rejection_history_and_listing_pagination_api(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_43_rejection_listing")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)

    with TestClient(app) as client:
        headers = _mut_headers(client)
        mat = _ingest_and_materialize(
            client,
            headers,
            filename="rejection.csv",
            idem_key="idem-rejection",
            dataset_name="Rejection",
        )
        for pipeline_id in ("pip_43_page_a", "pip_43_page_b"):
            created = client.post(
                "/api/v1/pipelines",
                headers=headers,
                json={"pipeline_id": pipeline_id, "name": pipeline_id, "description": ""},
            )
            assert created.status_code == 201
        first_page = client.get("/api/v1/pipelines?limit=1", headers=_read_headers())
        assert first_page.status_code == 200
        first = first_page.json()
        assert len(first["items"]) == 1
        assert first["next_cursor"]
        second_page = client.get(
            "/api/v1/pipelines",
            headers=_read_headers(),
            params={"limit": 1, "cursor": first["next_cursor"]},
        )
        assert second_page.status_code == 200
        second = second_page.json()
        assert len(second["items"]) == 1
        assert first["items"][0]["pipeline_id"] != second["items"][0]["pipeline_id"]

        version = client.post(
            "/api/v1/pipelines/pip_43_page_a/versions",
            headers=headers,
            json={**_version_payload(), "version_id": "pver_43_page_a"},
        )
        assert version.status_code == 201
        rejected = client.post(
            "/api/v1/pipelines/pip_43_page_a/versions/pver_43_page_a/approval",
            headers=headers,
            json={
                "target_status": "rejected",
                "explicit_confirmation": True,
                "expected_definition_fingerprint": version.json()["definition_fingerprint"],
                "reason_code": "rejected_in_test",
                "decision_note": "Rejected explicitly",
                "decided_by": "test_suite",
            },
        )
        assert rejected.status_code == 200
        assert rejected.json()["new_status"] == "rejected"
        detail = client.get(
            "/api/v1/pipelines/pip_43_page_a/versions/pver_43_page_a",
            headers=_read_headers(),
        )
        assert detail.status_code == 200
        assert detail.json()["approval_history"][0]["new_status"] == "rejected"
        authorize_rejected = client.post(
            "/api/v1/pipelines/pip_43_page_a/versions/pver_43_page_a/authorize",
            headers=headers,
            json={
                "materialization_id": mat["materialization_id"],
                "explicit_confirmation": True,
            },
        )
        assert authorize_rejected.status_code == 409
        assert authorize_rejected.json()["error"]["code"] == "PIPELINE_VERSION_NOT_APPROVED"


def test_pipeline_concurrent_approval_decisions_are_serialized(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_43_approval_race")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)

    with TestClient(app) as client:
        headers = _mut_headers(client)
        created = client.post(
            "/api/v1/pipelines",
            headers=headers,
            json={"pipeline_id": "pip_43_race", "name": "Race", "description": ""},
        )
        assert created.status_code == 201
        version = client.post(
            "/api/v1/pipelines/pip_43_race/versions",
            headers=headers,
            json={**_version_payload(), "version_id": "pver_43_race"},
        )
        assert version.status_code == 201
        payload = {
            "target_status": "approved",
            "explicit_confirmation": True,
            "expected_definition_fingerprint": version.json()["definition_fingerprint"],
            "reason_code": "concurrent_approval",
            "decision_note": "",
            "decided_by": "test_suite",
        }

        def approve(_: int) -> int:
            return client.post(
                "/api/v1/pipelines/pip_43_race/versions/pver_43_race/approval",
                headers=headers,
                json=payload,
            ).status_code

        with ThreadPoolExecutor(max_workers=2) as pool:
            statuses = list(pool.map(approve, (1, 2)))
        assert statuses.count(200) == 1
        assert statuses.count(409) == 1
        detail = client.get(
            "/api/v1/pipelines/pip_43_race/versions/pver_43_race",
            headers=_read_headers(),
        )
        assert detail.status_code == 200
        assert len(detail.json()["approval_history"]) == 1


def test_failed_authorized_execution_is_terminal_and_auditable(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_43_failed_execution")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)

    with TestClient(app) as client:
        headers = _mut_headers(client)
        mat = _ingest_and_materialize(
            client,
            headers,
            filename="failed-execution.csv",
            idem_key="idem-failed-execution",
            dataset_name="Failed execution",
        )
        created = client.post(
            "/api/v1/pipelines",
            headers=headers,
            json={"pipeline_id": "pip_43_failure", "name": "Failure", "description": ""},
        )
        assert created.status_code == 201
        version = client.post(
            "/api/v1/pipelines/pip_43_failure/versions",
            headers=headers,
            json={**_version_payload(), "version_id": "pver_43_failure"},
        )
        assert version.status_code == 201
        approval = client.post(
            "/api/v1/pipelines/pip_43_failure/versions/pver_43_failure/approval",
            headers=headers,
            json={
                "target_status": "approved",
                "explicit_confirmation": True,
                "expected_definition_fingerprint": version.json()["definition_fingerprint"],
                "reason_code": "approve",
                "decision_note": "",
                "decided_by": "test_suite",
            },
        )
        assert approval.status_code == 200

        sf = app.state.session_factory
        assert sf is not None
        bundle = get_pipeline_version_bundle_tx(
            sf,
            version_id=PipelineVersionId("pver_43_failure"),
        )
        assert bundle is not None
        trusted_version = bundle[2]
        secret = app.state.pipeline_signing_secret
        scenarios = (
            (
                "worker-failed",
                "WORKER_FAILED",
                "missing.pipeline.worker",
                None,
                None,
                WorkerFailedError,
                False,
            ),
            ("worker-timeout", "WORKER_TIMEOUT", None, None, None, WorkerTimeoutError, True),
            (
                "cancelled",
                "PIPELINE_CANCELLED",
                None,
                None,
                threading.Event(),
                PipelineCancelledError,
                False,
            ),
            (
                "publication-failed",
                "STORAGE_WRITE_FAILED",
                None,
                StorageWriteFailedError,
                None,
                StorageWriteFailedError,
                False,
            ),
        )
        for (
            suffix,
            expected_code,
            worker_module,
            injected_error,
            cancellation,
            expected_exception,
            slow_timeout,
        ) in scenarios:
            authorized = client.post(
                "/api/v1/pipelines/pip_43_failure/versions/pver_43_failure/authorize",
                headers=headers,
                json={
                    "materialization_id": mat["materialization_id"],
                    "explicit_confirmation": True,
                },
            )
            assert authorized.status_code == 200, authorized.text
            token = str(authorized.json()["confirmation_token"])

            def fault_hook(
                stage: str,
                error_type: type[Exception] | None = injected_error,
                failure_code: str = expected_code,
                is_slow_timeout: bool = slow_timeout,
            ) -> None:
                if error_type is not None and (
                    failure_code == "STORAGE_WRITE_FAILED"
                    and stage == "after_worker_before_publish"
                ):
                    raise error_type("controlled pipeline failure")
                if is_slow_timeout and stage == "during_worker_running":
                    time.sleep(0.2)

            if cancellation is not None:
                cancellation.set()
            execution_config = (
                replace(
                    cfg,
                    pipeline_policy=replace(
                        cfg.pipeline_policy,
                        worker_deadline_seconds=0.1,
                    ),
                )
                if slow_timeout
                else cfg
            )
            with pytest.raises(expected_exception):
                execute_authorized_pipeline_sync(
                    execution_config,
                    sf,
                    pipeline_version=trusted_version,
                    materialization_id=MaterializationId(str(mat["materialization_id"])),
                    confirmation_token=token,
                    explicit_confirmation=True,
                    signing_secret=secret,
                    worker_module=(
                        worker_module or "lighthouse_engine.infrastructure.connectors.worker_runner"
                    ),
                    fault_hook=fault_hook if injected_error is not None or slow_timeout else None,
                    cancel_event=cancellation,
                    now_utc_fn=_utc,
                )
            token_digest = compute_pipeline_token_sha256(token)
            with session_scope(sf) as session:
                consumption = session.scalar(
                    select(PipelineAuthorizationConsumptionORM).where(
                        PipelineAuthorizationConsumptionORM.auth_token_sha256 == token_digest
                    )
                )
                assert consumption is not None
                assert consumption.execution_status == "failed"
                assert consumption.execution_id is not None
                assert consumption.execution_finished_at_utc is not None
                assert consumption.execution_failure_code == expected_code
                if suffix in {"worker-failed", "worker-timeout", "publication-failed"}:
                    assert consumption.worker_pid is not None
                    assert consumption.worker_started_at_utc is not None
                else:
                    assert consumption.worker_pid is None
                    assert consumption.worker_started_at_utc is None

            if suffix == "worker-failed":
                with pytest.raises(PipelineAuthorizationConsumedError):
                    execute_authorized_pipeline_sync(
                        cfg,
                        sf,
                        pipeline_version=trusted_version,
                        materialization_id=MaterializationId(str(mat["materialization_id"])),
                        confirmation_token=token,
                        explicit_confirmation=True,
                        signing_secret=secret,
                        now_utc_fn=_utc,
                    )


def test_pipeline_execution_recovery_is_fail_closed_and_idempotent(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _cfg(tmp_path, "ws_44_recovery")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)

    with TestClient(app) as client:
        headers = _mut_headers(client)
        mat = _ingest_and_materialize(
            client,
            headers,
            filename="recovery.csv",
            idem_key="idem-pipeline-recovery",
            dataset_name="Pipeline recovery",
        )
        pipeline_id = PipelineId("pip_44_recovery")
        version_id = PipelineVersionId("pver_44_recovery")
        assert (
            client.post(
                "/api/v1/pipelines",
                headers=headers,
                json={"pipeline_id": pipeline_id.value, "name": "Recovery", "description": ""},
            ).status_code
            == 201
        )
        version_response = client.post(
            f"/api/v1/pipelines/{pipeline_id.value}/versions",
            headers=headers,
            json={**_version_payload(), "version_id": version_id.value},
        )
        assert version_response.status_code == 201, version_response.text
        fingerprint = str(version_response.json()["definition_fingerprint"])
        approval = client.post(
            f"/api/v1/pipelines/{pipeline_id.value}/versions/{version_id.value}/approval",
            headers=headers,
            json={
                "target_status": "approved",
                "explicit_confirmation": True,
                "expected_definition_fingerprint": fingerprint,
                "reason_code": "approve",
                "decision_note": "",
                "decided_by": "test_suite",
            },
        )
        assert approval.status_code == 200, approval.text

        sf = app.state.session_factory
        assert sf is not None
        dataset_id = DatasetId(str(mat["dataset_id"]))
        snapshot_id = SnapshotId(str(mat["snapshot_id"]))
        materialization_id = MaterializationId(str(mat["materialization_id"]))
        input_artifact_id = ArtifactId(str(mat["canonical_artifact_id"]))
        input_sha = str(mat["canonical_sha256"])
        version = get_pipeline_version_bundle_tx(sf, version_id=version_id)
        assert version is not None
        definition = version[2]

        def consume(execution_id: ExecutionId, nonce: str) -> None:
            consume_pipeline_authorization_tx(
                sf,
                auth_nonce_sha256=nonce,
                auth_token_sha256=hashlib.sha256(nonce.encode()).hexdigest(),
                pipeline_id=pipeline_id,
                version_id=version_id,
                version_number=definition.version_number,
                definition_fingerprint=definition.definition_fingerprint(),
                dataset_id=dataset_id,
                source_snapshot_id=snapshot_id,
                materialization_id=materialization_id,
                input_artifact_id=input_artifact_id,
                input_artifact_sha256=input_sha,
                input_schema_fingerprint=str(mat["schema_fingerprint"]),
                output_schema_fingerprint="2" * 64,
                consumed_at_utc=_utc(),
                execution_id=execution_id,
            )

        recoverable_id = ExecutionId("pipex_" + "a" * 24)
        ambiguous_id = ExecutionId("pipex_" + "b" * 24)
        active_id = ExecutionId("pipex_" + "c" * 24)
        terminated_id = ExecutionId("pipex_" + "d" * 24)
        unsafe_manifest_id = ExecutionId("pipex_" + "e" * 24)
        metadata_conflict_id = ExecutionId("pipex_" + "f" * 24)
        path_conflict_id = ExecutionId("pipex_" + "g" * 24)
        partial_metadata_id = ExecutionId("pipex_" + "h" * 24)
        recoverable_nonce = "a" * 64
        ambiguous_nonce = "b" * 64
        active_nonce = "c" * 64
        terminated_nonce = "d" * 64
        unsafe_manifest_nonce = "e" * 64
        metadata_conflict_nonce = "f" * 64
        path_conflict_nonce = "g" * 64
        partial_metadata_nonce = "h" * 64
        consume(recoverable_id, recoverable_nonce)
        consume(ambiguous_id, ambiguous_nonce)
        consume(active_id, active_nonce)
        consume(terminated_id, terminated_nonce)
        consume(unsafe_manifest_id, unsafe_manifest_nonce)
        consume(metadata_conflict_id, metadata_conflict_nonce)
        consume(path_conflict_id, path_conflict_nonce)
        consume(partial_metadata_id, partial_metadata_nonce)
        terminated_worker = subprocess.Popen(
            [sys.executable, "-c", "pass"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        terminated_worker.wait(timeout=10)
        mark_pipeline_authorization_worker_started_tx(
            sf,
            auth_nonce_sha256=terminated_nonce,
            execution_id=terminated_id,
            worker_pid=terminated_worker.pid,
            worker_started_at_utc=_utc(),
        )

        artifact_id = ArtifactId("art_44_recovery")
        output_rel = (
            Path("outputs")
            / dataset_id.value
            / recoverable_id.value
            / f"{artifact_id.value}.parquet"
        )
        output_path = cfg.layout.root / output_rel
        output_path.parent.mkdir(parents=True)
        output_path.write_bytes(b"partial output")
        stage_path = cfg.layout.staging_dir / f"pipex_{recoverable_id.value}"
        stage_path.mkdir()
        manifest = {
            "operation_type": "pipeline_execution",
            "execution_id": recoverable_id.value,
            "dataset_id": dataset_id.value,
            "artifacts": [
                {
                    "artifact_id": artifact_id.value,
                    "final_relpath": output_rel.as_posix(),
                    "sha256_hex": hashlib.sha256(b"partial output").hexdigest(),
                    "byte_size": len(b"partial output"),
                }
            ],
        }
        (stage_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

        ambiguous_output = (
            cfg.layout.outputs_dir / dataset_id.value / ambiguous_id.value / "unverified.parquet"
        )
        ambiguous_output.parent.mkdir(parents=True)
        ambiguous_output.write_bytes(b"must be preserved")

        unsafe_manifest_stage = cfg.layout.staging_dir / f"pipex_{unsafe_manifest_id.value}"
        unsafe_manifest_stage.mkdir()
        unsafe_manifest_path = unsafe_manifest_stage / "manifest.json"
        misbound_execution_id = ExecutionId("pipex_" + "j" * 24)
        unsafe_artifact_id = ArtifactId("art_44_misbound_manifest")
        unsafe_output_content = b"must be preserved"
        unsafe_output_rel = (
            Path("outputs")
            / dataset_id.value
            / misbound_execution_id.value
            / f"{unsafe_artifact_id.value}.parquet"
        )
        unsafe_manifest_path.write_text(
            json.dumps(
                {
                    "operation_type": "pipeline_execution",
                    "execution_id": misbound_execution_id.value,
                    "dataset_id": dataset_id.value,
                    "artifacts": [
                        {
                            "artifact_id": unsafe_artifact_id.value,
                            "final_relpath": unsafe_output_rel.as_posix(),
                            "sha256_hex": hashlib.sha256(unsafe_output_content).hexdigest(),
                            "byte_size": len(unsafe_output_content),
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )
        unsafe_manifest_output = cfg.layout.root / unsafe_output_rel
        unsafe_manifest_output.parent.mkdir(parents=True)
        unsafe_manifest_output.write_bytes(unsafe_output_content)

        def write_pipeline_manifest(
            execution_id: ExecutionId,
            artifact_files: list[tuple[ArtifactId, bytes]],
        ) -> tuple[Path, list[Path]]:
            stage = cfg.layout.staging_dir / f"pipex_{execution_id.value}"
            stage.mkdir()
            manifest_items: list[dict[str, object]] = []
            outputs: list[Path] = []
            for output_artifact_id, content in artifact_files:
                relative_path = (
                    Path("outputs")
                    / dataset_id.value
                    / execution_id.value
                    / f"{output_artifact_id.value}.parquet"
                )
                output_path = cfg.layout.root / relative_path
                output_path.parent.mkdir(parents=True, exist_ok=True)
                output_path.write_bytes(content)
                outputs.append(output_path)
                manifest_items.append(
                    {
                        "artifact_id": output_artifact_id.value,
                        "final_relpath": relative_path.as_posix(),
                        "sha256_hex": hashlib.sha256(content).hexdigest(),
                        "byte_size": len(content),
                    }
                )
            (stage / "manifest.json").write_text(
                json.dumps(
                    {
                        "operation_type": "pipeline_execution",
                        "execution_id": execution_id.value,
                        "dataset_id": dataset_id.value,
                        "artifacts": manifest_items,
                    }
                ),
                encoding="utf-8",
            )
            return stage, outputs

        metadata_conflict_artifact = ArtifactId("art_44_metadata_conflict")
        metadata_conflict_content = b"conflicting database ownership must be preserved"
        metadata_conflict_stage, metadata_conflict_outputs = write_pipeline_manifest(
            metadata_conflict_id,
            [(metadata_conflict_artifact, metadata_conflict_content)],
        )
        path_conflict_artifact = ArtifactId("art_44_path_conflict")
        path_conflict_content = b"conflicting database path must be preserved"
        path_conflict_stage, path_conflict_outputs = write_pipeline_manifest(
            path_conflict_id,
            [(path_conflict_artifact, path_conflict_content)],
        )
        partial_first_artifact = ArtifactId("art_44_partial_first")
        partial_second_artifact = ArtifactId("art_44_partial_second")
        partial_first_content = b"first partial artifact remains"
        partial_second_content = b"second partial artifact remains"
        partial_stage, partial_outputs = write_pipeline_manifest(
            partial_metadata_id,
            [
                (partial_first_artifact, partial_first_content),
                (partial_second_artifact, partial_second_content),
            ],
        )

        other_dataset_id = DatasetId("ds_44_other_owner")
        with session_scope(sf) as session:
            create_dataset(
                session,
                dataset_id=other_dataset_id,
                name="Other artifact owner",
                now_utc=_utc(),
            )
            session.add(
                ArtifactORM(
                    id="art_44_wrong_id",
                    dataset_id=other_dataset_id.value,
                    category="canonical_dataset",
                    relative_path=metadata_conflict_outputs[0]
                    .relative_to(cfg.layout.root)
                    .as_posix(),
                    sha256_hex="f" * 64,
                    byte_size=len(metadata_conflict_content) + 1,
                    created_at_utc=_utc(),
                )
            )
            session.add(
                ArtifactORM(
                    id=path_conflict_artifact.value,
                    dataset_id=dataset_id.value,
                    category="processed_output",
                    relative_path=(
                        f"outputs/{dataset_id.value}/canonical/"
                        f"{path_conflict_artifact.value}.parquet"
                    ),
                    sha256_hex="e" * 64,
                    byte_size=len(path_conflict_content) + 1,
                    created_at_utc=_utc(),
                )
            )
            session.add(
                ArtifactORM(
                    id=partial_first_artifact.value,
                    dataset_id=dataset_id.value,
                    category="processed_output",
                    relative_path=partial_outputs[0].relative_to(cfg.layout.root).as_posix(),
                    sha256_hex=hashlib.sha256(partial_first_content).hexdigest(),
                    byte_size=len(partial_first_content),
                    created_at_utc=_utc(),
                )
            )

        unbound_id = ExecutionId("pipex_" + "i" * 24)
        unbound_artifact_id = ArtifactId("art_44_unbound")
        unbound_stage, unbound_outputs = write_pipeline_manifest(
            unbound_id,
            [(unbound_artifact_id, b"unbound stage must be preserved")],
        )

        active_stage = cfg.layout.staging_dir / f"pipex_{active_id.value}"
        active_stage.mkdir()
        from lighthouse_engine.infrastructure.connectors.worker_runner import (
            _acquire_worker_lock,
            _release_worker_lock,
        )

        active_worker_lock = _acquire_worker_lock(active_stage)
        try:
            with WorkspaceIngestionLock(
                cfg.layout,
                operation_id="recovery_test_lock",
                conflict_on_same_key=False,
            ):
                busy_report = reconcile_workspace_ingestion(cfg, sf)
                assert busy_report.skipped_busy is True
            original_is_symlink = Path.is_symlink

            def mark_manifest_as_symlink(path: Path) -> bool:
                return path == unsafe_manifest_path or original_is_symlink(path)

            monkeypatch.setattr(Path, "is_symlink", mark_manifest_as_symlink)
            report = reconcile_workspace_ingestion(cfg, sf)
            assert report.reconciled_pipeline_execution_failures == 2
            assert report.indeterminate_pipeline_executions == 6
            assert "active_worker:" + active_stage.name in report.integrity_failures
        finally:
            _release_worker_lock(active_worker_lock)

        assert not stage_path.exists()
        assert not output_path.exists()
        assert ambiguous_output.read_bytes() == b"must be preserved"
        assert unsafe_manifest_stage.exists()
        assert unsafe_manifest_output.read_bytes() == b"must be preserved"
        assert metadata_conflict_stage.exists()
        assert metadata_conflict_outputs[0].read_bytes() == metadata_conflict_content
        assert path_conflict_stage.exists()
        assert path_conflict_outputs[0].read_bytes() == path_conflict_content
        assert partial_stage.exists()
        assert [path.read_bytes() for path in partial_outputs] == [
            partial_first_content,
            partial_second_content,
        ]
        assert unbound_stage.exists()
        assert unbound_outputs[0].read_bytes() == b"unbound stage must be preserved"
        assert active_stage.exists()
        with session_scope(sf) as session:
            recovered = session.get(PipelineAuthorizationConsumptionORM, recoverable_nonce)
            ambiguous = session.get(PipelineAuthorizationConsumptionORM, ambiguous_nonce)
            active = session.get(PipelineAuthorizationConsumptionORM, active_nonce)
            terminated = session.get(PipelineAuthorizationConsumptionORM, terminated_nonce)
            unsafe_manifest = session.get(
                PipelineAuthorizationConsumptionORM,
                unsafe_manifest_nonce,
            )
            metadata_conflict = session.get(
                PipelineAuthorizationConsumptionORM,
                metadata_conflict_nonce,
            )
            path_conflict = session.get(
                PipelineAuthorizationConsumptionORM,
                path_conflict_nonce,
            )
            partial_metadata = session.get(
                PipelineAuthorizationConsumptionORM,
                partial_metadata_nonce,
            )
            assert recovered is not None
            assert recovered.execution_status == "failed"
            assert recovered.execution_failure_code == "PARENT_INTERRUPTED_BEFORE_FINALIZATION"
            assert recovered.execution_finished_at_utc is not None
            assert ambiguous is not None
            assert ambiguous.execution_status == "indeterminate"
            assert ambiguous.execution_recovery_code == "PUBLISHED_OUTPUT_WITHOUT_FINALIZATION"
            assert active is not None
            assert active.execution_status == "indeterminate"
            assert active.execution_recovery_code == "WORKER_ACTIVE_AFTER_PARENT_EXIT"
            assert terminated is not None
            assert terminated.execution_status == "failed"
            assert terminated.execution_failure_code == "WORKER_TERMINATED_UNEXPECTEDLY"
            assert unsafe_manifest is not None
            assert unsafe_manifest.execution_status == "indeterminate"
            assert unsafe_manifest.execution_recovery_code == "PIPELINE_MANIFEST_IDENTITY_MISMATCH"
            for indeterminate in (metadata_conflict, path_conflict, partial_metadata):
                assert indeterminate is not None
                assert indeterminate.execution_status == "indeterminate"
                assert (
                    indeterminate.execution_recovery_code == "PIPELINE_ARTIFACT_METADATA_AMBIGUOUS"
                )

        with pytest.raises(PipelineAuthorizationConsumedError):
            consume(
                recoverable_id,
                recoverable_nonce,
            )
        with pytest.raises(PipelineAuthorizationConsumedError):
            consume(
                ambiguous_id,
                ambiguous_nonce,
            )

        repeated = reconcile_workspace_ingestion(cfg, sf)
        assert repeated.reconciled_pipeline_execution_failures == 0
        assert repeated.indeterminate_pipeline_executions == 0
        assert active_stage.exists()
        assert unsafe_manifest_stage.exists()
        assert ambiguous_output.read_bytes() == b"must be preserved"
        assert metadata_conflict_stage.exists()
        assert path_conflict_stage.exists()
        assert partial_stage.exists()
        assert unbound_stage.exists()
