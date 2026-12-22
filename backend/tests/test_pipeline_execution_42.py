# ruff: noqa: E501
# mypy: ignore_missing_imports
"""Focused integration, resource, cancellation, and cleanup tests for Part 4.2."""

from __future__ import annotations

import asyncio
import datetime as dt
import errno
import hashlib
import os
import shutil
import subprocess
import sys
import threading
from decimal import Decimal
from pathlib import Path
from typing import Any, cast

import polars as pl
import pytest
from alembic import command
from fastapi.testclient import TestClient
from sqlalchemy import inspect, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

import lighthouse_engine.infrastructure.connectors.worker as worker_supervisor
import lighthouse_engine.infrastructure.storage.ingestion_store as ingestion_store
from lighthouse_engine.api import create_app
from lighthouse_engine.application.deletion import execute_dataset_deletion
from lighthouse_engine.application.pipelines import execute_pipeline_async, execute_pipeline_sync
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
    PIPELINE_EXECUTION_ENGINE_VERSION,
    PIPELINE_EXECUTION_RESULT_VERSION,
    PipelineDefinition,
    PipelineExecutionProvenance,
    PipelineStepDefinition,
    PipelineStepExecutionOutcome,
    PipelineVersionApprovalStatus,
    PipelineVersionDefinition,
)
from lighthouse_engine.domain.quality_contracts import QualityContractConfiguration
from lighthouse_engine.domain.transformations import (
    TRANSFORMATION_CONFIGURATION_VERSION,
    TRANSFORMED_REPRESENTATION_VERSION,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationDispositionSummary,
    TransformationInputIdentity,
    TransformationLineageContract,
    TransformationLogicalType,
    TransformationOperationId,
    TransformationSchema,
    TransformationSchemaColumn,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    InvalidInputError,
    PayloadTooLargeError,
    PipelineBusyError,
    PipelineCancelledError,
    PipelineIntegrityFailedError,
    PipelineQualityContractFailedError,
    PipelineVersionNotApprovedError,
    ResourceNotFoundError,
    ServiceUnavailableError,
    StateConflictError,
    StorageWriteFailedError,
    WorkerTimeoutError,
)
from lighthouse_engine.infrastructure.database import (
    ArtifactORM,
    ConnectorMaterializationORM,
    PipelineAuthorizationConsumptionORM,
    PipelineOutputArtifactInput,
    apply_pipeline_approval_decision_tx,
    assess_pipeline_output_artifacts_tx,
    build_alembic_config,
    commit_pipeline_output_artifacts_tx,
    consume_pipeline_authorization_tx,
    create_artifact,
    create_dataset,
    create_pipeline_tx,
    create_pipeline_version_tx,
    create_source_snapshot,
    create_sqlite_engine,
    dispose_engine,
    get_database_path,
    mark_pipeline_authorization_worker_started_tx,
    session_scope,
    upgrade_database_to_head,
)
from lighthouse_engine.infrastructure.pipelines import execute_linear_pipeline
from lighthouse_engine.infrastructure.storage.artifacts import resolve_contained_path
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    StagedPipelineWorkspace,
    WorkspaceIngestionLock,
    publish_staged_file_exclusively,
    reconcile_workspace_ingestion,
)


def _utc(hour: int = 12) -> dt.datetime:
    return dt.datetime(2026, 6, 15, hour, 0, 0, tzinfo=dt.UTC)


def _canon_schema(*names: str) -> TransformationSchema:
    s_type = TransformationColumnType(logical_type=TransformationLogicalType.STRING)
    return TransformationSchema(
        columns=tuple(
            TransformationSchemaColumn(name=n, position=idx, column_type=s_type, nullable=True)
            for idx, n in enumerate(names)
        ),
        representation_version=CANONICAL_REPRESENTATION_VERSION,
    )


def _cfg(operation: str, parameters: dict[str, Any]) -> TransformationConfiguration:
    return TransformationConfiguration.from_mapping(
        {
            "config_version": TRANSFORMATION_CONFIGURATION_VERSION,
            "operation": operation,
            "parameters": parameters,
        }
    )


def _canon_identity(
    schema: TransformationSchema,
    *,
    dataset_id: str = "ds_test_1",
    artifact_id: str = "art_canon_1",
    snapshot_id: str = "snap_1",
    materialization_id: str = "mat_1",
) -> TransformationInputIdentity:
    return TransformationInputIdentity(
        dataset_id=DatasetId(dataset_id),
        input_artifact_id=ArtifactId(artifact_id),
        input_artifact_sha256="a" * 64,
        input_representation_version=CANONICAL_REPRESENTATION_VERSION,
        input_schema_fingerprint=schema.schema_fingerprint(),
        source_snapshot_id=SnapshotId(snapshot_id),
        source_materialization_id=MaterializationId(materialization_id),
    )


def _app_cfg(
    tmp_path: Path,
    name: str = "ws_pipe42",
    *,
    pipeline_policy: PipelineExecutionPolicy | None = None,
) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        trusted_origins=("http://127.0.0.1:5173",),
        pipeline_policy=pipeline_policy or PipelineExecutionPolicy(),
    )


def _persist_draft_version(
    sf: Any, version: PipelineVersionDefinition
) -> PipelineVersionDefinition:
    """Persist a new pipeline definition and immutable draft version."""
    create_pipeline_tx(
        sf,
        definition=PipelineDefinition(
            pipeline_id=version.pipeline_id,
            name=f"Test pipeline {version.pipeline_id}",
            created_at_utc=version.created_at_utc,
        ),
    )
    _, persisted = create_pipeline_version_tx(
        sf,
        pipeline_id=version.pipeline_id,
        version_id=version.version_id,
        raw_version_payload=version.to_canonical_dict(),
        created_at_utc=version.created_at_utc,
    )
    return persisted


def _persist_approved_version(
    sf: Any, version: PipelineVersionDefinition
) -> PipelineVersionDefinition:
    """Persist a pipeline definition/version and explicitly approve it for execution."""
    persisted = _persist_draft_version(sf, version)
    apply_pipeline_approval_decision_tx(
        sf,
        version_id=version.version_id,
        decision_id=f"pad_{version.version_id.value}",
        target_status=PipelineVersionApprovalStatus.APPROVED,
        explicit_confirmation=True,
        expected_definition_fingerprint=version.definition_fingerprint(),
        reason_code="test_approval",
        decision_note="Approved in focused Part 4.2 test.",
        decided_by="test_suite",
        decided_at_utc=version.created_at_utc,
    )
    return persisted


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


def _ingest_and_materialize_csv(
    client: TestClient,
    *,
    headers: dict[str, str],
    csv_bytes: bytes,
    filename: str = "ledger.csv",
    dataset_name: str = "Monthly Donations",
    idem_key: str = "pipe-42-ing",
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
        "canonical_sha256": str(mat_j["artifact_sha256_hex"]),
    }


def test_execute_linear_pipeline_all_six_ops_preservation_and_provenance() -> None:
    schema = _canon_schema("Donor ID", "Amount ", "Status")
    version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_donations"),
        version_id=PipelineVersionId("pver_0001"),
        version_number=1,
        expected_input_schema=schema,
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_rename",
                configuration=_cfg(
                    "rename_columns",
                    {
                        "renames": [
                            {"source": "Donor ID", "target": "donor_id"},
                            {"source": "Amount ", "target": "amount"},
                            {"source": "Status", "target": "status"},
                        ]
                    },
                ),
            ),
            PipelineStepDefinition(
                step_index=1,
                step_id="step_trim",
                configuration=_cfg(
                    "trim_whitespace",
                    {"columns": ["donor_id", "amount", "status"], "mode": "both"},
                ),
            ),
            PipelineStepDefinition(
                step_index=2,
                step_id="step_replace",
                configuration=_cfg(
                    "replace_values",
                    {"column": "status", "replacements": [{"from": "OK", "to": "verified"}]},
                ),
            ),
            PipelineStepDefinition(
                step_index=3,
                step_id="step_missing",
                configuration=_cfg(
                    "normalize_missing_values",
                    {
                        "column": "status",
                        "exact_markers": ["N/A"],
                        "normalize_empty_string": True,
                        "normalize_whitespace_only": True,
                    },
                ),
            ),
            PipelineStepDefinition(
                step_index=4,
                step_id="step_cast_amount",
                configuration=_cfg(
                    "cast_column",
                    {"column": "amount", "target_type": "Decimal", "precision": 12, "scale": 2},
                ),
            ),
            PipelineStepDefinition(
                step_index=5,
                step_id="step_dedup",
                configuration=_cfg(
                    "remove_exact_duplicates",
                    {"comparison": "full_row_exact", "retention": "first_input_occurrence"},
                ),
            ),
        ),
        created_at_utc=_utc(),
    )

    frame = pl.DataFrame(
        {
            "Donor ID": [" 00042 ", "00042", "00099", "00100"],
            "Amount ": ["125.50 ", "125.50", "-0.25", None],
            "Status": ["OK ", " OK", "N/A", ""],
        },
        schema={"Donor ID": pl.String, "Amount ": pl.String, "Status": pl.String},
    )

    res = execute_linear_pipeline(
        frame,
        pipeline_version=version,
        input_schema=schema,
        input_identity=_canon_identity(schema),
    )

    assert res.output_schema.representation_version == TRANSFORMED_REPRESENTATION_VERSION
    assert res.output_frame.columns == ["donor_id", "amount", "status"]
    assert res.output_frame.height == 3
    rows = res.output_frame.to_dicts()
    assert rows[0] == {"donor_id": "00042", "amount": Decimal("125.50"), "status": "verified"}
    assert rows[1] == {"donor_id": "00099", "amount": Decimal("-0.25"), "status": None}
    assert rows[2] == {"donor_id": "00100", "amount": None, "status": None}

    prov = res.provenance
    assert prov.engine_version == PIPELINE_EXECUTION_ENGINE_VERSION
    assert prov.execution_result_version == PIPELINE_EXECUTION_RESULT_VERSION
    assert prov.completed_step_count == 6
    assert prov.input_row_count == 4
    assert prov.output_row_count == 3
    assert prov.step_outcomes[0].input_representation_version == CANONICAL_REPRESENTATION_VERSION
    assert prov.step_outcomes[1].input_representation_version == TRANSFORMED_REPRESENTATION_VERSION
    assert prov.step_outcomes[5].disposition.removed_row_count == 1
    assert prov.step_outcomes[5].lineage.lineage_strategy == "explicit_survivor_map"


def test_mid_pipeline_failure_blocks_completion_and_hides_cell_values() -> None:
    schema = _canon_schema("id", "qty")
    version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_fail"),
        version_id=PipelineVersionId("pver_1"),
        version_number=1,
        expected_input_schema=schema,
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_rename",
                configuration=_cfg(
                    "rename_columns", {"renames": [{"source": "qty", "target": "quantity"}]}
                ),
            ),
            PipelineStepDefinition(
                step_index=1,
                step_id="step_trim",
                configuration=_cfg("trim_whitespace", {"columns": ["quantity"], "mode": "both"}),
            ),
            PipelineStepDefinition(
                step_index=2,
                step_id="step_cast_int",
                configuration=_cfg("cast_column", {"column": "quantity", "target_type": "Int64"}),
            ),
        ),
        created_at_utc=_utc(),
    )

    frame = pl.DataFrame(
        {"id": ["1", "2"], "qty": ["10", "SECRET_CELL_999"]},
        schema={"id": pl.String, "qty": pl.String},
    )

    with pytest.raises(DataIntegrityError) as exc_info:
        execute_linear_pipeline(
            frame,
            pipeline_version=version,
            input_schema=schema,
            input_identity=_canon_identity(schema),
        )

    err = exc_info.value
    assert err.context["failed_step_index"] == 2
    assert err.context["failed_step_id"] == "step_cast_int"
    assert err.context["failed_operation"] == "cast_column"
    assert err.context["completed_steps"] == 2
    assert "SECRET_CELL_999" not in str(err)
    assert "SECRET_CELL_999" not in str(err.to_public_dict())

    # Partially completed outcome count cannot be disguised as completed provenance.
    out_schema = version.predicted_output_schema()
    step0_outcome = PipelineStepExecutionOutcome(
        step_index=0,
        step_id="step_rename",
        operation=TransformationOperationId.RENAME_COLUMNS,
        configuration_fingerprint=version.steps[0].configuration.config_fingerprint(),
        execution_identity_fingerprint="b" * 64,
        input_representation_version=CANONICAL_REPRESENTATION_VERSION,
        input_schema_fingerprint=schema.schema_fingerprint(),
        output_representation_version=TRANSFORMED_REPRESENTATION_VERSION,
        output_schema_fingerprint=out_schema.schema_fingerprint(),
        disposition=TransformationDispositionSummary(
            operation=TransformationOperationId.RENAME_COLUMNS,
            input_row_count=2,
            output_row_count=2,
            retained_row_count=2,
            removed_row_count=0,
            changed_column_count=1,
        ),
        lineage=TransformationLineageContract(
            parent_artifact_id=ArtifactId("art_canon_1"),
            parent_row_count=2,
            retained_row_count=2,
            removed_row_count=0,
            lineage_strategy="identity_ordinal_preserving",
        ),
    )
    with pytest.raises(DataIntegrityError):
        PipelineExecutionProvenance(
            pipeline_id=PipelineId("pip_fail"),
            version_id=PipelineVersionId("pver_1"),
            version_number=1,
            definition_fingerprint=version.definition_fingerprint(),
            dataset_id=DatasetId("ds_test_1"),
            source_snapshot_id=SnapshotId("snap_1"),
            source_materialization_id=MaterializationId("mat_1"),
            input_artifact_id=ArtifactId("art_canon_1"),
            input_artifact_sha256="a" * 64,
            input_representation_version=CANONICAL_REPRESENTATION_VERSION,
            input_schema_fingerprint=schema.schema_fingerprint(),
            output_representation_version=TRANSFORMED_REPRESENTATION_VERSION,
            output_schema=out_schema,
            output_schema_fingerprint=out_schema.schema_fingerprint(),
            completed_step_count=3,
            step_outcomes=(step0_outcome,),
        )


def test_execute_linear_pipeline_rejects_mismatched_schema_and_respects_order() -> None:
    expected_schema = _canon_schema("id", "amount")
    version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_order"),
        version_id=PipelineVersionId("pver_1"),
        version_number=1,
        expected_input_schema=expected_schema,
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_trim",
                configuration=_cfg("trim_whitespace", {"columns": ["amount"], "mode": "both"}),
            ),
            PipelineStepDefinition(
                step_index=1,
                step_id="step_cast",
                configuration=_cfg("cast_column", {"column": "amount", "target_type": "Int64"}),
            ),
        ),
        created_at_utc=_utc(),
    )

    wrong_schema = _canon_schema("id", "amount_renamed")
    wrong_frame = pl.DataFrame(
        {"id": ["1"], "amount_renamed": [" 42 "]},
        schema={"id": pl.String, "amount_renamed": pl.String},
    )
    with pytest.raises(StateConflictError):
        execute_linear_pipeline(
            wrong_frame,
            pipeline_version=version,
            input_schema=wrong_schema,
            input_identity=_canon_identity(wrong_schema),
        )

    # Order matters: trim before cast succeeds on " 42 ".
    good_frame = pl.DataFrame(
        {"id": ["1"], "amount": [" 42 "]},
        schema={"id": pl.String, "amount": pl.String},
    )
    ok_res = execute_linear_pipeline(
        good_frame,
        pipeline_version=version,
        input_schema=expected_schema,
        input_identity=_canon_identity(expected_schema),
    )
    assert ok_res.output_frame.to_dicts() == [{"id": "1", "amount": 42}]


def test_execute_linear_pipeline_cancellation_and_resource_bounds() -> None:
    schema = _canon_schema("id", "status")
    version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_bounds"),
        version_id=PipelineVersionId("pver_1"),
        version_number=1,
        expected_input_schema=schema,
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_trim",
                configuration=_cfg("trim_whitespace", {"columns": ["status"], "mode": "both"}),
            ),
            PipelineStepDefinition(
                step_index=1,
                step_id="step_replace",
                configuration=_cfg(
                    "replace_values",
                    {"column": "status", "replacements": [{"from": "a", "to": "b"}]},
                ),
            ),
        ),
        created_at_utc=_utc(),
    )
    frame = pl.DataFrame(
        {"id": ["1", "2", "3"], "status": [" a ", " b ", " c "]},
        schema={"id": pl.String, "status": pl.String},
    )

    cancel = threading.Event()

    def _cancel_after_first(step_idx: int, phase: str) -> None:
        if step_idx == 0 and phase == "after_step":
            cancel.set()

    with pytest.raises(PipelineCancelledError) as cancel_exc:
        execute_linear_pipeline(
            frame,
            pipeline_version=version,
            input_schema=schema,
            input_identity=_canon_identity(schema),
            cancel_event=cancel,
            step_fault_hook=_cancel_after_first,
        )
    assert cancel_exc.value.context["completed_steps"] == 1

    with pytest.raises(InvalidInputError):
        execute_linear_pipeline(
            frame,
            pipeline_version=version,
            input_schema=schema,
            input_identity=_canon_identity(schema),
            max_steps=1,
        )

    with pytest.raises(PayloadTooLargeError):
        execute_linear_pipeline(
            frame,
            pipeline_version=version,
            input_schema=schema,
            input_identity=_canon_identity(schema),
            max_rows=2,
        )


def test_workspace_pipeline_execution_immutable_noncanonical_and_repeatable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _app_cfg(
        tmp_path,
        "ws_e2e_pipe",
        pipeline_policy=PipelineExecutionPolicy(max_inline_lineage_rows=2),
    )
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)

    csv_bytes = (
        b"donor_id,amount,status\n0001,10.50 ,OK\n0001, 10.50,OK\n0002,25.00,N/A\n0003,0.75,\n"
    )

    with TestClient(app) as client:
        headers = _mut_headers(client)
        ds = _ingest_and_materialize_csv(
            client,
            headers=headers,
            csv_bytes=csv_bytes,
            idem_key="e2e-pipe-1",
        )
        sf = app.state.session_factory

        schema = _canon_schema("donor_id", "amount", "status")
        version = PipelineVersionDefinition(
            pipeline_id=PipelineId("pip_e2e"),
            version_id=PipelineVersionId("pver_1"),
            version_number=1,
            expected_input_schema=schema,
            steps=(
                PipelineStepDefinition(
                    step_index=0,
                    step_id="step_trim",
                    configuration=_cfg(
                        "trim_whitespace",
                        {"columns": ["amount", "status"], "mode": "both"},
                    ),
                ),
                PipelineStepDefinition(
                    step_index=1,
                    step_id="step_missing",
                    configuration=_cfg(
                        "normalize_missing_values",
                        {
                            "column": "status",
                            "exact_markers": ["N/A"],
                            "normalize_empty_string": True,
                            "normalize_whitespace_only": True,
                        },
                    ),
                ),
                PipelineStepDefinition(
                    step_index=2,
                    step_id="step_cast",
                    configuration=_cfg(
                        "cast_column",
                        {"column": "amount", "target_type": "Decimal", "precision": 10, "scale": 2},
                    ),
                ),
                PipelineStepDefinition(
                    step_index=3,
                    step_id="step_dedup",
                    configuration=_cfg(
                        "remove_exact_duplicates",
                        {"comparison": "full_row_exact", "retention": "first_input_occurrence"},
                    ),
                ),
            ),
            created_at_utc=_utc(),
        )

        version = _persist_approved_version(sf, version)

        r1 = execute_pipeline_sync(
            cfg,
            sf,
            pipeline_version=version,
            materialization_id=MaterializationId(ds["materialization_id"]),
        )
        r2 = asyncio.run(
            execute_pipeline_async(
                cfg,
                sf,
                pipeline_version=version,
                materialization_id=MaterializationId(ds["materialization_id"]),
            )
        )

        assert r1.integrity_verified is True
        assert r2.integrity_verified is True
        assert r1.execution_id != r2.execution_id
        assert r1.output_artifact_id != r2.output_artifact_id
        assert r1.output_relative_path != r2.output_relative_path
        assert "/canonical/" not in r1.output_relative_path
        assert "/canonical/" not in r2.output_relative_path
        assert r1.output_representation_version == TRANSFORMED_REPRESENTATION_VERSION
        assert r1.output_sha256_hex == r2.output_sha256_hex

        # Sidecar lineage produced for 4-row dedup step under max_inline_lineage_rows=2.
        assert len(r1.sidecar_lineage_artifacts) == 1
        assert r1.sidecar_lineage_artifacts[0].step_index == 3
        assert r1.provenance.step_outcomes[3].sidecar_lineage_relpath == (
            r1.sidecar_lineage_artifacts[0].relative_path
        )

        expected_artifacts = [
            PipelineOutputArtifactInput(
                artifact_id=r1.output_artifact_id,
                relative_path=r1.output_relative_path,
                sha256_hex=r1.output_sha256_hex,
                byte_size=r1.output_byte_size,
            ),
            *(
                PipelineOutputArtifactInput(
                    artifact_id=artifact.artifact_id,
                    relative_path=artifact.relative_path,
                    sha256_hex=artifact.sha256_hex,
                    byte_size=artifact.byte_size,
                )
                for artifact in r1.sidecar_lineage_artifacts
            ),
        ]
        commit_pipeline_output_artifacts_tx(
            sf,
            dataset_id=r1.dataset_id,
            execution_id=r1.execution_id,
            artifacts=expected_artifacts,
            committed_at_utc=r1.completed_at_utc,
        )
        all_output_artifacts = [
            r1.output_artifact_id,
            *(artifact.artifact_id for artifact in r1.sidecar_lineage_artifacts),
            r2.output_artifact_id,
            *(artifact.artifact_id for artifact in r2.sidecar_lineage_artifacts),
        ]
        with sf() as session:
            registered = session.scalars(
                select(ArtifactORM).where(
                    ArtifactORM.id.in_([str(v) for v in all_output_artifacts])
                )
            ).all()
        assert {row.id for row in registered} == {str(v) for v in all_output_artifacts}
        assert all(row.dataset_id == ds["dataset_id"] for row in registered)
        assert all(row.category == "processed_output" for row in registered)
        assert len({row.relative_path for row in registered}) == len(all_output_artifacts)

        # Output Parquet preserves identifiers, Decimal scale, and exact deduplicated rows.
        out_abs_1 = resolve_contained_path(cfg.layout.root, r1.output_relative_path)
        out_df = pl.read_parquet(out_abs_1)
        assert out_df.to_dicts() == [
            {"donor_id": "0001", "amount": Decimal("10.50"), "status": "OK"},
            {"donor_id": "0002", "amount": Decimal("25.00"), "status": None},
            {"donor_id": "0003", "amount": Decimal("0.75"), "status": None},
        ]

        # Canonical Parquet & source snapshot remain completely immutable; staging is clean.
        canon_path = (
            cfg.layout.outputs_dir
            / ds["dataset_id"]
            / "canonical"
            / f"{ds['canonical_artifact_id']}.parquet"
        )
        assert hashlib.sha256(canon_path.read_bytes()).hexdigest() == ds["canonical_sha256"]
        snap_path = cfg.layout.snapshots_dir / ds["dataset_id"] / f"{ds['source_artifact_id']}.csv"
        assert snap_path.read_bytes() == csv_bytes
        assert [p for p in cfg.layout.staging_dir.iterdir() if p.name != ".ingest.lock"] == []

        original_output = out_abs_1.read_bytes()
        outside_file = tmp_path / "pipeline-output-outside.parquet"
        outside_file.write_bytes(original_output)
        out_abs_1.unlink()
        created_symlink = False
        try:
            os.symlink(outside_file, out_abs_1)
            created_symlink = True
        except OSError:
            out_abs_1.write_bytes(original_output)
            real_is_junction = Path.is_junction
            monkeypatch.setattr(
                Path,
                "is_junction",
                lambda path: path == out_abs_1 or real_is_junction(path),
            )

        unsafe_plan = client.get(
            f"/api/v1/datasets/{ds['dataset_id']}/deletion-plan", headers=_read_headers()
        )
        assert unsafe_plan.status_code == 200
        assert unsafe_plan.json()["eligibility"] == "blocked"
        assert any(
            blocker["code"] == "ARTIFACT_UNSAFE_PATH" for blocker in unsafe_plan.json()["blockers"]
        )
        assert outside_file.read_bytes() == original_output
        monkeypatch.undo()
        if created_symlink:
            out_abs_1.unlink()
            out_abs_1.write_bytes(original_output)

        plan = client.get(
            f"/api/v1/datasets/{ds['dataset_id']}/deletion-plan", headers=_read_headers()
        )
        assert plan.status_code == 200, plan.text
        authorization = client.post(
            f"/api/v1/datasets/{ds['dataset_id']}/deletion-authorization",
            headers=headers,
            json={
                "expected_plan_fingerprint": plan.json()["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        )
        assert authorization.status_code == 200, authorization.text
        deletion = client.post(
            f"/api/v1/datasets/{ds['dataset_id']}/deletion-execution",
            headers=headers,
            json={
                "expected_plan_fingerprint": plan.json()["plan_fingerprint"],
                "confirmation_token": authorization.json()["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert deletion.status_code == 200, deletion.text
        assert deletion.json()["status"] == "completed"
        for relative_path in (
            r1.output_relative_path,
            *(artifact.relative_path for artifact in r1.sidecar_lineage_artifacts),
            r2.output_relative_path,
            *(artifact.relative_path for artifact in r2.sidecar_lineage_artifacts),
        ):
            assert not (cfg.layout.root / Path(relative_path)).exists()
        with sf() as session:
            assert (
                session.scalar(
                    select(ArtifactORM.id).where(
                        ArtifactORM.id.in_([str(v) for v in all_output_artifacts])
                    )
                )
                is None
            )


@pytest.mark.parametrize(
    "failure_stage",
    [
        pytest.param("between_pipeline_output_and_lineage_publication", id="publish"),
        pytest.param("during_pipeline_artifact_registration_before_commit", id="register"),
    ],
)
def test_pipeline_publication_and_artifact_registration_failures_leave_no_unowned_files(
    tmp_path: Path,
    failure_stage: str,
) -> None:
    cfg = _app_cfg(
        tmp_path,
        "ws_pipe_artifact_failure",
        pipeline_policy=PipelineExecutionPolicy(max_inline_lineage_rows=1),
    )
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    schema = _canon_schema("id", "num")
    version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_artifact_failure"),
        version_id=PipelineVersionId("pver_artifact_failure"),
        version_number=1,
        expected_input_schema=schema,
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_dedup",
                configuration=_cfg(
                    "remove_exact_duplicates",
                    {"comparison": "full_row_exact", "retention": "first_input_occurrence"},
                ),
            ),
        ),
        created_at_utc=_utc(),
    )
    with TestClient(app) as client:
        dataset = _ingest_and_materialize_csv(
            client,
            headers=_mut_headers(client),
            csv_bytes=b"id,num\n001,10\n001,10\n002,20\n",
            idem_key=f"artifact-failure-{failure_stage}",
        )
        sf = app.state.session_factory
        version = _persist_approved_version(sf, version)
        reached_failure = False

        def _fail_at_target_stage(stage: str) -> None:
            nonlocal reached_failure
            if stage == failure_stage:
                reached_failure = True
                raise RuntimeError("Injected pipeline output failure")

        with pytest.raises(ServiceUnavailableError):
            execute_pipeline_sync(
                cfg,
                sf,
                pipeline_version=version,
                materialization_id=MaterializationId(dataset["materialization_id"]),
                execution_id=ExecutionId("pipex_artifact_failure"),
                fault_hook=_fail_at_target_stage,
            )

        assert reached_failure is True
        with sf() as session:
            assert (
                session.scalar(
                    select(ArtifactORM.id).where(
                        ArtifactORM.dataset_id == dataset["dataset_id"],
                        ArtifactORM.category == "processed_output",
                    )
                )
                is None
            )
        assert [p.name for p in (cfg.layout.outputs_dir / dataset["dataset_id"]).iterdir()] == [
            "canonical"
        ]
        assert [p for p in cfg.layout.staging_dir.iterdir() if p.name != ".ingest.lock"] == []

        invalid_artifact = PipelineOutputArtifactInput(
            artifact_id=ArtifactId("art_wrong_owner_42"),
            relative_path=(
                f"outputs/other_dataset/{ExecutionId('pipex_artifact_failure').value}/"
                "art_wrong_owner_42.parquet"
            ),
            sha256_hex="a" * 64,
            byte_size=1,
        )
        with pytest.raises(DataIntegrityError):
            commit_pipeline_output_artifacts_tx(
                sf,
                dataset_id=DatasetId(dataset["dataset_id"]),
                execution_id=ExecutionId("pipex_artifact_failure"),
                artifacts=[invalid_artifact],
                committed_at_utc=_utc(),
            )


@pytest.mark.parametrize("recovery_mode", ["success", "cleanup_failure", "extra_link"])
def test_pipeline_registered_outputs_survive_staging_reconciliation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    recovery_mode: str,
) -> None:
    # Explicit ended-worker recovery scenario: the worker has exited before startup
    # reconciliation, regardless of PID reuse or platform-specific liveness probes.
    monkeypatch.setattr(ingestion_store, "_is_process_active", lambda process_id: False)
    cfg = _app_cfg(
        tmp_path,
        "ws_pipe_artifact_recovery",
        pipeline_policy=PipelineExecutionPolicy(max_inline_lineage_rows=1),
    )
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    schema = _canon_schema("id", "num")
    version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_artifact_recovery"),
        version_id=PipelineVersionId("pver_artifact_recovery"),
        version_number=1,
        expected_input_schema=schema,
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_dedup",
                configuration=_cfg(
                    "remove_exact_duplicates",
                    {"comparison": "full_row_exact", "retention": "first_input_occurrence"},
                ),
            ),
        ),
        created_at_utc=_utc(),
    )
    with TestClient(app) as client:
        dataset = _ingest_and_materialize_csv(
            client,
            headers=_mut_headers(client),
            csv_bytes=b"id,num\n001,10\n001,10\n002,20\n",
            idem_key="artifact-recovery",
        )
        base_sf = app.state.session_factory
        version = _persist_approved_version(base_sf, version)
        commit_outcome_uncertain = False
        artifact_commit_started = False

        class CommitAcknowledgementLossSession(Session):
            def commit(self) -> None:
                nonlocal commit_outcome_uncertain
                super().commit()
                if artifact_commit_started and not commit_outcome_uncertain:
                    commit_outcome_uncertain = True
                    raise RuntimeError("Simulated lost commit acknowledgement")

        sf = sessionmaker(
            bind=base_sf.kw["bind"],
            autoflush=False,
            expire_on_commit=False,
            class_=CommitAcknowledgementLossSession,
        )

        execution_id = ExecutionId("a" * 24)
        auth_nonce_sha256 = "b" * 64
        consume_pipeline_authorization_tx(
            sf,
            auth_nonce_sha256=auth_nonce_sha256,
            auth_token_sha256="c" * 64,
            pipeline_id=version.pipeline_id,
            version_id=version.version_id,
            version_number=version.version_number,
            definition_fingerprint=version.definition_fingerprint(),
            dataset_id=DatasetId(dataset["dataset_id"]),
            source_snapshot_id=SnapshotId(dataset["snapshot_id"]),
            materialization_id=MaterializationId(dataset["materialization_id"]),
            input_artifact_id=ArtifactId(dataset["canonical_artifact_id"]),
            input_artifact_sha256=dataset["canonical_sha256"],
            input_schema_fingerprint="d" * 64,
            output_schema_fingerprint=version.predicted_output_schema().schema_fingerprint(),
            consumed_at_utc=_utc(),
            execution_id=execution_id,
        )

        def _interrupt_after_artifact_commit(stage: str) -> None:
            nonlocal artifact_commit_started
            if stage == "during_pipeline_artifact_registration_before_commit":
                artifact_commit_started = True
            if stage == "after_artifact_registration_before_cleanup":
                raise RuntimeError("Injected interruption after artifact commit")

        with pytest.raises(ServiceUnavailableError):
            execute_pipeline_sync(
                cfg,
                sf,
                pipeline_version=version,
                materialization_id=MaterializationId(dataset["materialization_id"]),
                fault_hook=_interrupt_after_artifact_commit,
                execution_id=execution_id,
                recovery_auth_nonce_sha256=auth_nonce_sha256,
                on_worker_started=lambda worker_pid: mark_pipeline_authorization_worker_started_tx(
                    sf,
                    auth_nonce_sha256=auth_nonce_sha256,
                    execution_id=execution_id,
                    worker_pid=worker_pid,
                    worker_started_at_utc=_utc(),
                ),
            )
        assert commit_outcome_uncertain is True
        with sf() as session:
            before_recovery = session.get(
                PipelineAuthorizationConsumptionORM,
                auth_nonce_sha256,
            )
            assert before_recovery is not None
            assert before_recovery.execution_status == "running"
            assert before_recovery.execution_id == execution_id.value
            assert before_recovery.worker_pid is not None

        with sf() as session:
            committed = session.scalars(
                select(ArtifactORM).where(
                    ArtifactORM.dataset_id == dataset["dataset_id"],
                    ArtifactORM.category == "processed_output",
                )
            ).all()
        assert len(committed) == 2
        pipeline_stages = [
            path for path in cfg.layout.staging_dir.iterdir() if path.name.startswith("pipex_")
        ]
        assert len(pipeline_stages) == 1
        assert (pipeline_stages[0] / "manifest.json").is_file()
        for artifact in committed:
            path = resolve_contained_path(cfg.layout.root, artifact.relative_path)
            assert path.is_file()
            assert hashlib.sha256(path.read_bytes()).hexdigest() == artifact.sha256_hex

        if recovery_mode == "cleanup_failure":
            real_rmtree = ingestion_store.shutil.rmtree

            def fail_pipeline_staging_cleanup(
                path: object, *args: object, **kwargs: object
            ) -> None:
                resolved = Path(str(path))
                if resolved.name.startswith("pipex_"):
                    raise PermissionError("controlled pipeline staging cleanup failure")
                real_rmtree(path, *args, **kwargs)

            monkeypatch.setattr(ingestion_store.shutil, "rmtree", fail_pipeline_staging_cleanup)
        else:
            # Model the crash window: cleanup completed and removed staging, but
            # success persistence/acknowledgement has not completed.
            for pipeline_stage in pipeline_stages:
                if pipeline_stage.exists():
                    shutil.rmtree(pipeline_stage)
            for artifact in committed:
                target = resolve_contained_path(cfg.layout.root, artifact.relative_path)
                assert target.lstat().st_nlink == 1
            if recovery_mode == "extra_link":
                extra_link = committed[0].relative_path
                extra_link_target = resolve_contained_path(cfg.layout.root, extra_link)
                extra_link_path = extra_link_target.with_name("unexpected-extra-link.parquet")
                try:
                    os.link(extra_link_target, extra_link_path)
                except OSError as exc:
                    pytest.skip(f"hard links unavailable in test environment: {exc}")
                assert extra_link_target.lstat().st_nlink == 2

        report = reconcile_workspace_ingestion(cfg, sf)
        if recovery_mode == "cleanup_failure":
            assert report.storage_healthy is False
            assert report.cleaned_staging_dirs == 0
            assert any(
                "pipeline_staging_cleanup_failed:" in item for item in report.integrity_failures
            )
            with sf() as session:
                recovered = session.get(PipelineAuthorizationConsumptionORM, auth_nonce_sha256)
                assert recovered is not None
                assert recovered.execution_status == "indeterminate"
                assert recovered.execution_recovery_code == "PIPELINE_STAGING_CLEANUP_INCOMPLETE"
                assert recovered.execution_finished_at_utc is not None
            repeated = reconcile_workspace_ingestion(cfg, sf)
            assert repeated.cleaned_staging_dirs == 0
        elif recovery_mode == "extra_link":
            assert report.storage_healthy is False
            assert report.cleaned_staging_dirs == 0
            with sf() as session:
                recovered = session.get(PipelineAuthorizationConsumptionORM, auth_nonce_sha256)
                assert recovered is not None
                assert recovered.execution_status == "indeterminate"
                assert recovered.execution_recovery_code == "PIPELINE_RECOVERY_EVIDENCE_AMBIGUOUS"
            for artifact in committed:
                target = resolve_contained_path(cfg.layout.root, artifact.relative_path)
                assert target.is_file()
            assert extra_link_path.is_file()
            assert extra_link_target.lstat().st_nlink == 2
            marker = next(
                cfg.layout.staging_dir.glob(".pipeline-recovery-*"),
                None,
            )
            assert marker is not None
            assert marker.is_file()
            repeated = reconcile_workspace_ingestion(cfg, sf)
            assert repeated.cleaned_staging_dirs == 0
            assert extra_link_path.is_file()
            assert extra_link_target.lstat().st_nlink == 2
            assert marker.is_file()
        else:
            assert report.storage_healthy is True, report.integrity_failures
            assert report.cleaned_staging_dirs == 0
            assert [p for p in cfg.layout.staging_dir.iterdir() if p.name != ".ingest.lock"] == []
            for artifact in committed:
                assert resolve_contained_path(cfg.layout.root, artifact.relative_path).is_file()
            with sf() as session:
                recovered = session.get(PipelineAuthorizationConsumptionORM, auth_nonce_sha256)
                assert recovered is not None
                assert recovered.execution_status == "succeeded"
                assert recovered.execution_failure_code is None
                assert recovered.execution_recovery_code is None
                assert recovered.execution_finished_at_utc is not None

            repeated = reconcile_workspace_ingestion(cfg, sf)
            assert repeated.cleaned_staging_dirs == 0
            assert repeated.cleaned_uncommitted_artifacts == 0
            with sf() as session:
                assert (
                    session.scalar(
                        select(ArtifactORM.id).where(
                            ArtifactORM.dataset_id == dataset["dataset_id"],
                            ArtifactORM.category == "processed_output",
                        )
                    )
                    is not None
                )


def test_pipeline_artifact_reconciliation_rejects_unexpected_execution_prefix_row(
    tmp_path: Path,
) -> None:
    cfg = _app_cfg(tmp_path, "ws_pipe_unexpected_artifact")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app):
        sf = app.state.session_factory
        assert sf is not None
        dataset_id = DatasetId("ds_pipe_unexpected")
        execution_id = ExecutionId("pipex_" + "u" * 24)
        now = _utc()
        with session_scope(sf) as session:
            create_dataset(session, dataset_id=dataset_id, name="Unexpected artifact", now_utc=now)

        expected_artifact = PipelineOutputArtifactInput(
            artifact_id=ArtifactId("art_pipe_expected"),
            relative_path=f"outputs/{dataset_id.value}/{execution_id.value}/art_pipe_expected.parquet",
            sha256_hex="a" * 64,
            byte_size=10,
        )
        with session_scope(sf) as session:
            session.add(
                ArtifactORM(
                    id="art_pipe_expected",
                    dataset_id=dataset_id.value,
                    category="processed_output",
                    relative_path=expected_artifact.relative_path,
                    sha256_hex=expected_artifact.sha256_hex,
                    byte_size=expected_artifact.byte_size,
                    created_at_utc=now,
                )
            )
            session.add(
                ArtifactORM(
                    id="art_pipe_unexpected",
                    dataset_id=dataset_id.value,
                    category="canonical_dataset",
                    relative_path=(
                        f"outputs/{dataset_id.value}/{execution_id.value}/"
                        "art_pipe_unexpected.parquet"
                    ),
                    sha256_hex="b" * 64,
                    byte_size=11,
                    created_at_utc=now,
                )
            )

        assessment = assess_pipeline_output_artifacts_tx(
            sf,
            dataset_id=dataset_id,
            execution_id=execution_id,
            artifacts=[expected_artifact],
        )
        assert assessment.outcome == "ambiguous"


def test_pipeline_stage_absent_recovery_rejects_extra_hard_link(
    tmp_path: Path,
) -> None:
    cfg = _app_cfg(tmp_path, "ws_pipe_recovery_extra_link")
    cfg.initialize_workspace()
    artifact = PipelineOutputArtifactInput(
        artifact_id=ArtifactId("art_stage_absent_extra_link"),
        relative_path="outputs/ds_stage_absent/pipex_stage_absent/art_stage_absent_extra_link.parquet",
        sha256_hex=hashlib.sha256(b"pipeline-output").hexdigest(),
        byte_size=len(b"pipeline-output"),
    )
    target = resolve_contained_path(cfg.layout.root, artifact.relative_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(b"pipeline-output")
    extra_link = target.with_name("unexpected-extra-link.parquet")
    try:
        os.link(target, extra_link)
    except OSError as exc:
        pytest.skip(f"hard links unavailable in test environment: {exc}")

    assert target.lstat().st_nlink == 2
    assert not ingestion_store._pipeline_recovery_files_valid(cfg.layout, (artifact,))


def test_pipeline_stage_absent_recovery_accepts_exclusive_copy(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _app_cfg(tmp_path, "ws_pipe_recovery_copy")
    cfg.initialize_workspace()
    cfg.layout.staging_dir.mkdir(parents=True, exist_ok=True)
    staged = cfg.layout.staging_dir / "copy-source.parquet"
    payload = b"exclusive-copy-output"
    staged.write_bytes(payload)
    artifact = PipelineOutputArtifactInput(
        artifact_id=ArtifactId("art_stage_absent_copy"),
        relative_path="outputs/ds_stage_absent/pipex_stage_absent_copy/art_stage_absent_copy.parquet",
        sha256_hex=hashlib.sha256(payload).hexdigest(),
        byte_size=len(payload),
    )

    def deny_hard_link(src: object, dst: object) -> None:
        raise PermissionError(errno.EACCES, "force copy fallback")

    monkeypatch.setattr(os, "link", deny_hard_link)
    target = publish_staged_file_exclusively(
        layout=cfg.layout,
        staged_file_abs=staged,
        final_rel=Path(artifact.relative_path),
        byte_size=artifact.byte_size,
        sha256_hex=artifact.sha256_hex,
        policy=cfg.ingestion_policy,
    )
    assert target.lstat().st_nlink == 1
    assert ingestion_store._pipeline_recovery_files_valid(cfg.layout, (artifact,))


def test_workspace_failure_timeout_cancellation_busy_and_crash_cleanup(tmp_path: Path) -> None:
    cfg = _app_cfg(tmp_path, "ws_fail_pipe")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)

    csv_bytes = b"id,num\n001,10\n002,bad_num\n"
    schema = _canon_schema("id", "num")

    bad_cast_version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_bad_cast"),
        version_id=PipelineVersionId("pver_bad_cast"),
        version_number=1,
        expected_input_schema=schema,
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_trim",
                configuration=_cfg("trim_whitespace", {"columns": ["id"], "mode": "both"}),
            ),
            PipelineStepDefinition(
                step_index=1,
                step_id="step_cast",
                configuration=_cfg("cast_column", {"column": "num", "target_type": "Int64"}),
            ),
        ),
        created_at_utc=_utc(),
    )

    valid_version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_ok"),
        version_id=PipelineVersionId("pver_valid"),
        version_number=1,
        expected_input_schema=schema,
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_trim",
                configuration=_cfg("trim_whitespace", {"columns": ["id", "num"], "mode": "both"}),
            ),
        ),
        created_at_utc=_utc(),
    )

    with TestClient(app) as client:
        headers = _mut_headers(client)
        ds = _ingest_and_materialize_csv(
            client,
            headers=headers,
            csv_bytes=csv_bytes,
            idem_key="fail-pipe-1",
        )
        sf = app.state.session_factory
        mat_id = MaterializationId(ds["materialization_id"])
        bad_cast_version = _persist_approved_version(sf, bad_cast_version)
        valid_version = _persist_approved_version(sf, valid_version)

        # 1. Step 1 cast failure publishes nothing and cleans staging.
        with pytest.raises(DataIntegrityError) as cast_err:
            execute_pipeline_sync(
                cfg,
                sf,
                pipeline_version=bad_cast_version,
                materialization_id=mat_id,
            )
        assert cast_err.value.context["failed_step_index"] == 1
        assert "bad_num" not in str(cast_err.value)
        assert [p for p in cfg.layout.staging_dir.iterdir() if p.name != ".ingest.lock"] == []
        ds_out_dirs = [p.name for p in (cfg.layout.outputs_dir / ds["dataset_id"]).iterdir()]
        assert ds_out_dirs == ["canonical"]

        # 2. Worker cancellation cleans staging and publishes nothing.
        cancel = threading.Event()

        def _cancel_running(stage: str) -> None:
            if stage == "during_worker_running":
                cancel.set()

        with pytest.raises(PipelineCancelledError):
            execute_pipeline_sync(
                cfg,
                sf,
                pipeline_version=valid_version,
                materialization_id=mat_id,
                cancel_event=cancel,
                fault_hook=_cancel_running,
            )
        assert [p for p in cfg.layout.staging_dir.iterdir() if p.name != ".ingest.lock"] == []
        assert [p.name for p in (cfg.layout.outputs_dir / ds["dataset_id"]).iterdir()] == [
            "canonical"
        ]

        # 3. Worker timeout kills isolated subprocess and cleans staging.
        timeout_cfg = AppConfig.from_env(
            workspace_override=cfg.workspace_root,
            environment="test",
            pipeline_policy=PipelineExecutionPolicy(
                worker_deadline_seconds=0.1,
                worker_kill_grace_seconds=0.2,
            ),
        )
        with pytest.raises(WorkerTimeoutError):
            execute_pipeline_sync(
                timeout_cfg,
                sf,
                pipeline_version=valid_version,
                materialization_id=mat_id,
                fault_hook=lambda stage: (
                    __import__("time").sleep(0.25) if stage == "during_worker_running" else None
                ),
            )
        assert [p for p in cfg.layout.staging_dir.iterdir() if p.name != ".ingest.lock"] == []

        # 4. Concurrent workspace lock conflict returns PipelineBusyError.
        with WorkspaceIngestionLock(
            cfg.layout, operation_id="other_op", conflict_on_same_key=False
        ):
            with pytest.raises(PipelineBusyError):
                execute_pipeline_sync(
                    cfg,
                    sf,
                    pipeline_version=valid_version,
                    materialization_id=mat_id,
                )

    # 5. Simulated abrupt crash after publication before staging cleanup is reconciled cleanly.
    crash_script = (
        "import os\n"
        "from lighthouse_engine.application.pipelines import execute_pipeline_sync\n"
        "from lighthouse_engine.config import AppConfig\n"
        "from lighthouse_engine.domain.connectors import CANONICAL_REPRESENTATION_VERSION\n"
        "from lighthouse_engine.domain.identifiers import MaterializationId, PipelineId, PipelineVersionId\n"
        "from lighthouse_engine.domain.pipelines import PipelineDefinition, PipelineStepDefinition, PipelineVersionApprovalStatus, PipelineVersionDefinition\n"
        "from lighthouse_engine.domain.transformations import TRANSFORMATION_CONFIGURATION_VERSION, TransformationColumnType, TransformationConfiguration, TransformationLogicalType, TransformationSchema, TransformationSchemaColumn\n"
        "from lighthouse_engine.infrastructure.database import apply_pipeline_approval_decision_tx, create_pipeline_tx, create_pipeline_version_tx, create_sqlite_engine, dispose_engine, get_database_path\n"
        "from sqlalchemy.orm import sessionmaker\n"
        "import datetime as dt\n"
        f"cfg = AppConfig.from_env(workspace_override={str(cfg.workspace_root)!r}, environment='test')\n"
        "engine = create_sqlite_engine(get_database_path(cfg))\n"
        "sf = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)\n"
        "s_type = TransformationColumnType(TransformationLogicalType.STRING)\n"
        "schema = TransformationSchema(columns=(TransformationSchemaColumn('id', 0, s_type), TransformationSchemaColumn('num', 1, s_type)), representation_version=CANONICAL_REPRESENTATION_VERSION)\n"
        "created = dt.datetime(2026,6,15,tzinfo=dt.UTC)\n"
        "ver = PipelineVersionDefinition(PipelineId('pip_crash'), PipelineVersionId('pver_crash'), 1, schema, (PipelineStepDefinition(0, 'step_0', TransformationConfiguration.from_mapping({'config_version': TRANSFORMATION_CONFIGURATION_VERSION, 'operation': 'trim_whitespace', 'parameters': {'columns': ['id'], 'mode': 'both'}})),), created)\n"
        "create_pipeline_tx(sf, definition=PipelineDefinition(PipelineId('pip_crash'), 'Crash pipeline', created))\n"
        "create_pipeline_version_tx(sf, pipeline_id=PipelineId('pip_crash'), version_id=PipelineVersionId('pver_crash'), raw_version_payload=ver.to_canonical_dict(), created_at_utc=created)\n"
        "apply_pipeline_approval_decision_tx(sf, version_id=PipelineVersionId('pver_crash'), decision_id='pad_crash', target_status=PipelineVersionApprovalStatus.APPROVED, explicit_confirmation=True, expected_definition_fingerprint=ver.definition_fingerprint(), reason_code='test', decision_note='', decided_by='test', decided_at_utc=created)\n"
        "def crash_hook(stage):\n"
        "    if stage == 'after_publication_before_cleanup':\n"
        "        os._exit(9)\n"
        "execute_pipeline_sync(cfg, sf, pipeline_version=ver, materialization_id=MaterializationId("
        f"{ds['materialization_id']!r}), fault_hook=crash_hook)\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", crash_script],
        cwd=str(Path(__file__).resolve().parents[1]),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 9

    engine = create_sqlite_engine(get_database_path(cfg))
    try:
        from sqlalchemy.orm import sessionmaker

        sf_recover = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        report = reconcile_workspace_ingestion(cfg, sf_recover)
        assert report.storage_healthy is False
        assert report.cleaned_staging_dirs == 0
        assert report.cleaned_uncommitted_artifacts == 0
        pipeline_stages = [
            path for path in cfg.layout.staging_dir.iterdir() if path.name.startswith("pipex_")
        ]
        assert len(pipeline_stages) == 1
        assert (pipeline_stages[0] / "manifest.json").is_file()
        published_files = list(
            (cfg.layout.outputs_dir / ds["dataset_id"]).glob("pipex_*/*.parquet")
        )
        assert len(published_files) == 1

        repeated = reconcile_workspace_ingestion(cfg, sf_recover)
        assert repeated.cleaned_staging_dirs == 0
        assert repeated.cleaned_uncommitted_artifacts == 0
        assert (pipeline_stages[0] / "manifest.json").is_file()
        assert published_files[0].is_file()
    finally:
        dispose_engine(engine)


def test_staged_pipeline_workspace_uncommitted_rollback(tmp_path: Path) -> None:
    cfg = _app_cfg(tmp_path, "ws_stage_pipe")
    cfg.initialize_workspace()
    exec_id = ExecutionId("pipex_unit_rollback")
    with pytest.raises(RuntimeError):
        with StagedPipelineWorkspace(
            cfg.layout, execution_id=exec_id, policy=cfg.ingestion_policy
        ) as ws:
            assert ws.staging_dir_abs is not None
            assert ws.staging_dir_abs.is_dir()
            raise RuntimeError("boom")
    assert not (cfg.layout.staging_dir / f"pipex_{exec_id.value}").exists()


def test_publish_staged_file_exclusively_guards_exclusive_and_windows_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = _app_cfg(tmp_path, "ws_publish_unit")
    cfg.initialize_workspace()
    staged = cfg.layout.staging_dir / "staged_probe.parquet"
    payload = b"staged-parquet-payload"
    staged.write_bytes(payload)
    digest = hashlib.sha256(payload).hexdigest()
    final_rel = Path("outputs/ds_probe/exec_probe/probe.parquet")

    target = publish_staged_file_exclusively(
        layout=cfg.layout,
        staged_file_abs=staged,
        final_rel=final_rel,
        byte_size=len(payload),
        sha256_hex=digest,
        policy=cfg.ingestion_policy,
    )
    assert target.read_bytes() == payload

    with pytest.raises(StateConflictError):
        publish_staged_file_exclusively(
            layout=cfg.layout,
            staged_file_abs=staged,
            final_rel=final_rel,
            byte_size=len(payload),
            sha256_hex=digest,
            policy=cfg.ingestion_policy,
        )
    assert target.read_bytes() == payload

    def _deny_link(src: object, dst: object) -> None:
        raise PermissionError(errno.EACCES, "simulated hard-link denial")

    monkeypatch.setattr(os, "link", _deny_link)
    staged_copy = cfg.layout.staging_dir / "staged_probe_copy.parquet"
    payload_copy = b"windows-fallback-copy-payload"
    staged_copy.write_bytes(payload_copy)
    copy_rel = Path("outputs/ds_probe/exec_copy/probe_copy.parquet")
    copied_target = publish_staged_file_exclusively(
        layout=cfg.layout,
        staged_file_abs=staged_copy,
        final_rel=copy_rel,
        byte_size=len(payload_copy),
        sha256_hex=hashlib.sha256(payload_copy).hexdigest(),
        policy=cfg.ingestion_policy,
    )
    assert copied_target.read_bytes() == payload_copy
    assert staged_copy.read_bytes() == payload_copy

    def _missing_link(src: object, dst: object) -> None:
        raise FileNotFoundError(errno.ENOENT, "simulated missing source")

    monkeypatch.setattr(os, "link", _missing_link)
    staged_no_link = cfg.layout.staging_dir / "staged_probe_no_link.parquet"
    payload_no_link = b"no-fallback-on-filenotfound"
    staged_no_link.write_bytes(payload_no_link)
    no_link_rel = Path("outputs/ds_probe/exec_no_link/probe_no_link.parquet")
    with pytest.raises(StorageWriteFailedError):
        publish_staged_file_exclusively(
            layout=cfg.layout,
            staged_file_abs=staged_no_link,
            final_rel=no_link_rel,
            byte_size=len(payload_no_link),
            sha256_hex=hashlib.sha256(payload_no_link).hexdigest(),
            policy=cfg.ingestion_policy,
        )
    assert not (cfg.layout.root / no_link_rel).exists()
    assert staged_no_link.exists()

    missing_rel = Path("outputs/ds_probe/exec_missing/probe_missing.parquet")
    with pytest.raises(StorageWriteFailedError):
        publish_staged_file_exclusively(
            layout=cfg.layout,
            staged_file_abs=cfg.layout.staging_dir / "missing.parquet",
            final_rel=missing_rel,
            byte_size=len(payload),
            sha256_hex=digest,
            policy=cfg.ingestion_policy,
        )
    assert not (cfg.layout.root / missing_rel).exists()


def test_pipeline_staged_output_survives_until_publication_and_is_cleaned(
    tmp_path: Path,
) -> None:
    cfg = _app_cfg(tmp_path, "ws_pipe_lifecycle")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    csv_bytes = b"id,num\n001,10\n002,20\n"
    schema = _canon_schema("id", "num")
    version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_lifecycle"),
        version_id=PipelineVersionId("pver_lifecycle"),
        version_number=1,
        expected_input_schema=schema,
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_trim",
                configuration=_cfg("trim_whitespace", {"columns": ["id"], "mode": "both"}),
            ),
        ),
        created_at_utc=_utc(),
    )
    observed: dict[str, bytes] = {}

    with TestClient(app) as client:
        headers = _mut_headers(client)
        ds = _ingest_and_materialize_csv(
            client,
            headers=headers,
            csv_bytes=csv_bytes,
            idem_key="lifecycle-pipe-1",
        )
        sf = app.state.session_factory
        version = _persist_approved_version(sf, version)

        def _observe(stage: str) -> None:
            if stage == "after_worker_before_publish":
                stage_dirs = [
                    p
                    for p in cfg.layout.staging_dir.iterdir()
                    if p.is_dir() and p.name.startswith("pipex_")
                ]
                assert len(stage_dirs) == 1
                staged_output = stage_dirs[0] / "output.parquet"
                assert staged_output.is_file()
                observed["staged_output"] = staged_output.read_bytes()
                ds_dirs = sorted(
                    p.name for p in (cfg.layout.outputs_dir / ds["dataset_id"]).iterdir()
                )
                assert ds_dirs == ["canonical"]

        receipt = execute_pipeline_sync(
            cfg,
            sf,
            pipeline_version=version,
            materialization_id=MaterializationId(ds["materialization_id"]),
            fault_hook=_observe,
        )

        assert observed["staged_output"]
        assert hashlib.sha256(observed["staged_output"]).hexdigest() == receipt.output_sha256_hex
        assert [p for p in cfg.layout.staging_dir.iterdir() if p.name != ".ingest.lock"] == []


def test_pipeline_missing_staged_output_fails_safely_and_preserves_artifacts(
    tmp_path: Path,
) -> None:
    cfg = _app_cfg(tmp_path, "ws_pipe_missing_staged")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    csv_bytes = b"id,num\n001,10\n002,20\n"
    schema = _canon_schema("id", "num")
    version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_missing_staged"),
        version_id=PipelineVersionId("pver_missing_staged"),
        version_number=1,
        expected_input_schema=schema,
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_trim",
                configuration=_cfg("trim_whitespace", {"columns": ["id"], "mode": "both"}),
            ),
        ),
        created_at_utc=_utc(),
    )

    with TestClient(app) as client:
        headers = _mut_headers(client)
        ds = _ingest_and_materialize_csv(
            client,
            headers=headers,
            csv_bytes=csv_bytes,
            idem_key="missing-staged-pipe-1",
        )
        sf = app.state.session_factory
        version = _persist_approved_version(sf, version)
        mat_id = MaterializationId(ds["materialization_id"])

        first = execute_pipeline_sync(
            cfg,
            sf,
            pipeline_version=version,
            materialization_id=mat_id,
        )
        first_abs = resolve_contained_path(cfg.layout.root, first.output_relative_path)
        first_bytes = first_abs.read_bytes()
        unrelated = cfg.layout.outputs_dir / ds["dataset_id"] / "keep_unrelated.txt"
        unrelated.write_text("preserve-me", encoding="utf-8")

        def _delete_staged_output(stage: str) -> None:
            if stage == "after_worker_before_publish":
                for staged_output in cfg.layout.staging_dir.glob("pipex_*/output.parquet"):
                    staged_output.unlink()

        with pytest.raises(StorageWriteFailedError):
            execute_pipeline_sync(
                cfg,
                sf,
                pipeline_version=version,
                materialization_id=mat_id,
                fault_hook=_delete_staged_output,
            )

        assert first_abs.read_bytes() == first_bytes
        assert unrelated.read_text(encoding="utf-8") == "preserve-me"
        assert [p for p in cfg.layout.staging_dir.iterdir() if p.name != ".ingest.lock"] == []
        ds_output_dirs = sorted(
            p.name for p in (cfg.layout.outputs_dir / ds["dataset_id"]).iterdir()
        )
        assert ds_output_dirs == sorted(
            ["canonical", first.execution_id.value, "keep_unrelated.txt"]
        )


def test_d0_migration_pipeline_authorization_ownership_and_downgrade_guard(
    tmp_path: Path,
) -> None:
    cfg = _app_cfg(tmp_path, "ws_d0_mig")
    cfg.initialize_workspace()
    db_path = get_database_path(cfg)
    alembic_cfg = build_alembic_config(db_path)

    command.upgrade(alembic_cfg, "c9d0e1f2a3b4")
    now = dt.datetime.now(dt.UTC)
    eng_old = create_sqlite_engine(db_path)
    try:
        sf_old = sessionmaker(bind=eng_old, autoflush=False, expire_on_commit=False)
        with sf_old() as session, session.begin():
            for tag in ("a", "b"):
                ds_id = DatasetId(f"ds_mig42_{tag}")
                snap_id = SnapshotId(f"snap_mig42_{tag}")
                src_art = ArtifactId(f"art_mig42_src_{tag}")
                can_art = ArtifactId(f"art_mig42_can_{tag}")
                mat_id = MaterializationId(f"mat_mig42_{tag}")
                src_sha = hashlib.sha256(f"src_{tag}".encode()).hexdigest()
                can_sha = hashlib.sha256(f"can_{tag}".encode()).hexdigest()
                create_dataset(session, dataset_id=ds_id, name=f"Migration {tag}", now_utc=now)
                create_artifact(
                    session,
                    artifact_id=src_art,
                    dataset_id=ds_id,
                    category="source_snapshot",
                    relative_path=f"snapshots/ds_mig42_{tag}/art_mig42_src_{tag}.csv",
                    byte_size=10,
                    sha256_hex=src_sha,
                    now_utc=now,
                )
                create_source_snapshot(
                    session,
                    snapshot_id=snap_id,
                    dataset_id=ds_id,
                    source_artifact_id=src_art,
                    original_filename="mig.csv",
                    source_format="csv",
                    sha256_hex=src_sha,
                    byte_size=10,
                    now_utc=now,
                )
                create_artifact(
                    session,
                    artifact_id=can_art,
                    dataset_id=ds_id,
                    category="canonical_dataset",
                    relative_path=f"outputs/ds_mig42_{tag}/canonical/art_mig42_can_{tag}.parquet",
                    byte_size=20,
                    sha256_hex=can_sha,
                    now_utc=now,
                )
                session.add(
                    ConnectorMaterializationORM(
                        id=mat_id.value,
                        dataset_id=ds_id.value,
                        source_snapshot_id=snap_id.value,
                        source_artifact_id=src_art.value,
                        source_sha256_hex=src_sha,
                        derived_artifact_id=can_art.value,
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
    finally:
        dispose_engine(eng_old)

    assert upgrade_database_to_head(db_path) == "g4b5c6d7e8f9"
    version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_mig42"),
        version_id=PipelineVersionId("pver_mig42"),
        version_number=1,
        expected_input_schema=_canon_schema("id", "num"),
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_trim",
                configuration=_cfg("trim_whitespace", {"columns": ["id"], "mode": "both"}),
            ),
        ),
        created_at_utc=now,
    )
    eng_head = create_sqlite_engine(db_path)
    try:
        sf_head = sessionmaker(bind=eng_head, autoflush=False, expire_on_commit=False)
        persisted = _persist_approved_version(sf_head, version)
        insert_sql = text(
            "INSERT INTO pipeline_authorization_consumptions ("
            "auth_nonce_sha256, auth_token_sha256, pipeline_id, version_id, "
            "version_number, definition_fingerprint, dataset_id, source_snapshot_id, "
            "materialization_id, input_artifact_id, input_artifact_sha256, "
            "input_schema_fingerprint, output_schema_fingerprint, consumed_at_utc, execution_id"
            ") VALUES ("
            ":nonce, :token, :pipeline_id, :version_id, :version_number, "
            ":definition_fingerprint, :dataset_id, :snapshot_id, :materialization_id, "
            ":artifact_id, :input_sha, :input_schema, :output_schema, :consumed_at, :execution_id"
            ")"
        )

        def _insert_consumption(
            nonce: str,
            token: str,
            dataset_id: str,
            snapshot_id: str,
            materialization_id: str,
            artifact_id: str,
        ) -> None:
            with eng_head.begin() as conn:
                conn.execute(
                    insert_sql,
                    {
                        "nonce": nonce,
                        "token": token,
                        "pipeline_id": str(persisted.pipeline_id),
                        "version_id": str(persisted.version_id),
                        "version_number": persisted.version_number,
                        "definition_fingerprint": persisted.definition_fingerprint(),
                        "dataset_id": dataset_id,
                        "snapshot_id": snapshot_id,
                        "materialization_id": materialization_id,
                        "artifact_id": artifact_id,
                        "input_sha": "f" * 64,
                        "input_schema": "a" * 64,
                        "output_schema": "b" * 64,
                        "consumed_at": now.isoformat(),
                        "execution_id": f"pipex_{nonce[:24]}",
                    },
                )

        with eng_head.connect() as conn:
            assert int(conn.execute(text("PRAGMA foreign_keys")).scalar_one()) == 1
            assert conn.execute(text("PRAGMA foreign_key_check")).fetchall() == []

        _insert_consumption(
            "1" * 64,
            "a" * 64,
            "ds_mig42_a",
            "snap_mig42_a",
            "mat_mig42_a",
            "art_mig42_can_a",
        )
        for nonce, token, ds, snap, mat, art in (
            ("2" * 64, "b" * 64, "ds_mig42_b", "snap_mig42_a", "mat_mig42_a", "art_mig42_can_a"),
            ("3" * 64, "c" * 64, "ds_mig42_a", "snap_mig42_b", "mat_mig42_a", "art_mig42_can_a"),
            ("4" * 64, "d" * 64, "ds_mig42_a", "snap_mig42_a", "mat_mig42_a", "art_mig42_can_b"),
        ):
            with pytest.raises(IntegrityError):
                _insert_consumption(nonce, token, ds, snap, mat, art)

        with eng_head.connect() as conn:
            assert int(conn.execute(text("PRAGMA foreign_keys")).scalar_one()) == 1
            assert conn.execute(text("PRAGMA foreign_key_check")).fetchall() == []
            assert (
                int(
                    conn.execute(
                        text("SELECT COUNT(*) FROM pipeline_authorization_consumptions")
                    ).scalar_one()
                )
                == 1
            )
    finally:
        dispose_engine(eng_head)

    with pytest.raises(RuntimeError, match="Refusing to remove pipeline execution lifecycle"):
        command.downgrade(alembic_cfg, "d1e2f3a4b5c6")

    eng_auth = create_sqlite_engine(db_path)
    try:
        with eng_auth.begin() as conn:
            conn.execute(text("DELETE FROM pipeline_authorization_consumptions"))
    finally:
        dispose_engine(eng_auth)
    command.downgrade(alembic_cfg, "d1e2f3a4b5c6")
    with pytest.raises(RuntimeError, match="Refusing destructive Alembic downgrade"):
        command.downgrade(alembic_cfg, "c9d0e1f2a3b4")

    eng_clr = create_sqlite_engine(db_path)
    try:
        with eng_clr.begin() as conn:
            conn.execute(text("DROP TRIGGER trg_pipeline_approval_decisions_immutable_delete"))
            conn.execute(text("DROP TRIGGER trg_pipeline_versions_immutable_delete"))
            for table in (
                "pipeline_authorization_consumptions",
                "pipeline_approval_decisions",
                "pipeline_versions",
                "pipelines",
            ):
                conn.execute(text(f"DELETE FROM {table}"))
    finally:
        dispose_engine(eng_clr)

    command.downgrade(alembic_cfg, "c9d0e1f2a3b4")
    eng_down = create_sqlite_engine(db_path)
    try:
        with eng_down.connect() as conn:
            tables = set(inspect(conn).get_table_names())
            assert "pipelines" not in tables
            assert "pipeline_versions" not in tables
            assert "pipeline_approval_decisions" not in tables
            assert "pipeline_authorization_consumptions" not in tables
    finally:
        dispose_engine(eng_down)

    assert upgrade_database_to_head(db_path) == "g4b5c6d7e8f9"


def test_pipeline_execution_rejects_unapproved_tampered_and_context_mismatch(
    tmp_path: Path,
) -> None:
    cfg = _app_cfg(tmp_path, "ws_pipe_approval")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    schema = _canon_schema("id", "num")

    def _version(
        pipeline_id: str,
        version_id: str,
        *,
        step_id: str = "step_trim",
        mode: str = "both",
    ) -> PipelineVersionDefinition:
        return PipelineVersionDefinition(
            pipeline_id=PipelineId(pipeline_id),
            version_id=PipelineVersionId(version_id),
            version_number=1,
            expected_input_schema=schema,
            steps=(
                PipelineStepDefinition(
                    step_index=0,
                    step_id=step_id,
                    configuration=_cfg("trim_whitespace", {"columns": ["id"], "mode": mode}),
                ),
            ),
            created_at_utc=_utc(),
        )

    with TestClient(app) as client:
        headers = _mut_headers(client)
        ds_a = _ingest_and_materialize_csv(
            client,
            headers=headers,
            csv_bytes=b"id,num\n001,10\n002,20\n",
            idem_key="approval-pipe-a",
        )
        ds_b = _ingest_and_materialize_csv(
            client,
            headers=headers,
            csv_bytes=b"alpha,beta\nx,y\n",
            filename="other.csv",
            dataset_name="Other schema",
            idem_key="approval-pipe-b",
        )
        sf = app.state.session_factory
        mat_a = MaterializationId(ds_a["materialization_id"])
        mat_b = MaterializationId(ds_b["materialization_id"])

        draft = _persist_draft_version(sf, _version("pip_draft42", "pver_draft42"))
        with pytest.raises(PipelineVersionNotApprovedError):
            execute_pipeline_sync(cfg, sf, pipeline_version=draft, materialization_id=mat_a)

        rejected = _persist_draft_version(sf, _version("pip_rej42", "pver_rej42"))
        apply_pipeline_approval_decision_tx(
            sf,
            version_id=rejected.version_id,
            decision_id="pad_rej42",
            target_status=PipelineVersionApprovalStatus.REJECTED,
            explicit_confirmation=True,
            expected_definition_fingerprint=rejected.definition_fingerprint(),
            reason_code="test_reject",
            decision_note="Rejected in approval enforcement test.",
            decided_by="test_suite",
            decided_at_utc=_utc(),
        )
        with pytest.raises(PipelineVersionNotApprovedError):
            execute_pipeline_sync(cfg, sf, pipeline_version=rejected, materialization_id=mat_a)

        retired = _persist_approved_version(sf, _version("pip_ret42", "pver_ret42"))
        apply_pipeline_approval_decision_tx(
            sf,
            version_id=retired.version_id,
            decision_id="pad_ret42",
            target_status=PipelineVersionApprovalStatus.RETIRED,
            explicit_confirmation=True,
            expected_definition_fingerprint=retired.definition_fingerprint(),
            reason_code="test_retire",
            decision_note="Retired in approval enforcement test.",
            decided_by="test_suite",
            decided_at_utc=_utc(),
        )
        with pytest.raises(PipelineVersionNotApprovedError):
            execute_pipeline_sync(cfg, sf, pipeline_version=retired, materialization_id=mat_a)

        approved = _persist_approved_version(sf, _version("pip_fp42", "pver_fp42"))
        tampered = _version("pip_fp42", "pver_fp42", step_id="step_tampered", mode="leading")
        assert tampered.definition_fingerprint() != approved.definition_fingerprint()
        with pytest.raises(PipelineVersionNotApprovedError):
            execute_pipeline_sync(cfg, sf, pipeline_version=tampered, materialization_id=mat_a)

        unpersisted = _version("pip_unpersisted42", "pver_unpersisted42")
        with pytest.raises(PipelineIntegrityFailedError):
            execute_pipeline_sync(cfg, sf, pipeline_version=unpersisted, materialization_id=mat_a)

        with pytest.raises(StateConflictError):
            execute_pipeline_sync(cfg, sf, pipeline_version=approved, materialization_id=mat_b)
        with pytest.raises(ResourceNotFoundError):
            execute_pipeline_sync(
                cfg,
                sf,
                pipeline_version=approved,
                materialization_id=MaterializationId("mat_missing_42"),
            )

        assert [p for p in cfg.layout.staging_dir.iterdir() if p.name != ".ingest.lock"] == []
        assert [p.name for p in (cfg.layout.outputs_dir / ds_a["dataset_id"]).iterdir()] == [
            "canonical"
        ]

        receipt = execute_pipeline_sync(
            cfg, sf, pipeline_version=approved, materialization_id=mat_a
        )
        assert receipt.integrity_verified is True
        assert receipt.version_id == PipelineVersionId("pver_fp42")
        assert [p for p in cfg.layout.staging_dir.iterdir() if p.name != ".ingest.lock"] == []


def test_dataset_deletion_removes_pipeline_auth_consumptions_and_preserves_governance(
    tmp_path: Path,
) -> None:
    cfg = _app_cfg(tmp_path, "ws_pipe_del")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    schema = _canon_schema("id", "num")
    version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_del42"),
        version_id=PipelineVersionId("pver_del42"),
        version_number=1,
        expected_input_schema=schema,
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_trim",
                configuration=_cfg("trim_whitespace", {"columns": ["id"], "mode": "both"}),
            ),
        ),
        created_at_utc=_utc(),
    )
    with TestClient(app) as client:
        headers = _mut_headers(client)
        rheaders = _read_headers()
        ds_a = _ingest_and_materialize_csv(
            client,
            headers=headers,
            csv_bytes=b"id,num\n001,10\n",
            idem_key="pipe-del-a",
        )
        ds_b = _ingest_and_materialize_csv(
            client,
            headers=headers,
            csv_bytes=b"id,num\n002,20\n",
            filename="keep.csv",
            dataset_name="Keep dataset",
            idem_key="pipe-del-b",
        )
        sf = app.state.session_factory
        version = _persist_approved_version(sf, version)
        output_a = execute_pipeline_sync(
            cfg,
            sf,
            pipeline_version=version,
            materialization_id=MaterializationId(ds_a["materialization_id"]),
        )
        output_b = execute_pipeline_sync(
            cfg,
            sf,
            pipeline_version=version,
            materialization_id=MaterializationId(ds_b["materialization_id"]),
        )
        output_a_path = resolve_contained_path(cfg.layout.root, output_a.output_relative_path)
        output_b_path = resolve_contained_path(cfg.layout.root, output_b.output_relative_path)
        assert output_a_path.is_file()
        assert output_b_path.is_file()

        def _consume(ds: dict[str, str], nonce: str, token: str) -> None:
            consume_pipeline_authorization_tx(
                sf,
                auth_nonce_sha256=nonce,
                auth_token_sha256=token,
                pipeline_id=version.pipeline_id,
                version_id=version.version_id,
                version_number=version.version_number,
                definition_fingerprint=version.definition_fingerprint(),
                dataset_id=DatasetId(ds["dataset_id"]),
                source_snapshot_id=SnapshotId(ds["snapshot_id"]),
                materialization_id=MaterializationId(ds["materialization_id"]),
                input_artifact_id=ArtifactId(ds["canonical_artifact_id"]),
                input_artifact_sha256=ds["canonical_sha256"],
                input_schema_fingerprint="1" * 64,
                output_schema_fingerprint="2" * 64,
                consumed_at_utc=_utc(),
                execution_id=ExecutionId(f"pipex_{nonce[:24]}"),
            )

        _consume(ds_a, "1" * 64, "a" * 64)
        _consume(ds_b, "2" * 64, "b" * 64)
        plan = client.get(f"/api/v1/datasets/{ds_a['dataset_id']}/deletion-plan", headers=rheaders)
        assert plan.status_code == 200, plan.text
        plan_json = plan.json()
        assert plan_json["impact"]["pipeline_auth_count"] == 1

        _consume(ds_a, "3" * 64, "c" * 64)
        stale_auth = client.post(
            f"/api/v1/datasets/{ds_a['dataset_id']}/deletion-authorization",
            headers=headers,
            json={
                "expected_plan_fingerprint": plan_json["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        )
        assert stale_auth.status_code == 409

        fresh_plan = client.get(
            f"/api/v1/datasets/{ds_a['dataset_id']}/deletion-plan", headers=rheaders
        )
        assert fresh_plan.status_code == 200, fresh_plan.text
        fresh_json = fresh_plan.json()
        assert fresh_json["impact"]["pipeline_auth_count"] == 2

        auth = client.post(
            f"/api/v1/datasets/{ds_a['dataset_id']}/deletion-authorization",
            headers=headers,
            json={
                "expected_plan_fingerprint": fresh_json["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        )
        assert auth.status_code == 200, auth.text
        execution = client.post(
            f"/api/v1/datasets/{ds_a['dataset_id']}/deletion-execution",
            headers=headers,
            json={
                "expected_plan_fingerprint": fresh_json["plan_fingerprint"],
                "confirmation_token": auth.json()["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert execution.status_code == 200, execution.text
        assert execution.json()["status"] == "completed"
        assert not output_a_path.exists()
        assert output_b_path.is_file()

        with sf() as session:
            assert session.get(ArtifactORM, str(output_a.output_artifact_id)) is None
            assert session.get(ArtifactORM, str(output_b.output_artifact_id)) is not None
            assert (
                int(
                    session.execute(
                        text(
                            "SELECT COUNT(*) FROM pipeline_authorization_consumptions "
                            "WHERE dataset_id = :ds"
                        ),
                        {"ds": ds_a["dataset_id"]},
                    ).scalar_one()
                )
                == 0
            )
            assert (
                int(
                    session.execute(
                        text(
                            "SELECT COUNT(*) FROM pipeline_authorization_consumptions "
                            "WHERE dataset_id = :ds"
                        ),
                        {"ds": ds_b["dataset_id"]},
                    ).scalar_one()
                )
                == 1
            )
            assert (
                int(
                    session.execute(
                        text("SELECT COUNT(*) FROM pipelines WHERE id = :id"),
                        {"id": str(version.pipeline_id)},
                    ).scalar_one()
                )
                == 1
            )
            assert (
                int(
                    session.execute(
                        text("SELECT COUNT(*) FROM pipeline_versions WHERE id = :id"),
                        {"id": str(version.version_id)},
                    ).scalar_one()
                )
                == 1
            )


def test_same_count_pipeline_auth_identity_change_invalidates_deletion_plan_at_commit(
    tmp_path: Path,
) -> None:
    cfg = _app_cfg(tmp_path, "ws_pipe_id_swap")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_swap42"),
        version_id=PipelineVersionId("pver_swap42"),
        version_number=1,
        expected_input_schema=_canon_schema("id", "num"),
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_trim",
                configuration=_cfg("trim_whitespace", {"columns": ["id"], "mode": "both"}),
            ),
        ),
        created_at_utc=_utc(),
    )
    with TestClient(app) as client:
        headers = _mut_headers(client)
        rheaders = _read_headers()
        ds_a = _ingest_and_materialize_csv(
            client,
            headers=headers,
            csv_bytes=b"id,num\n001,10\n",
            idem_key="swap-del-a",
        )
        ds_b = _ingest_and_materialize_csv(
            client,
            headers=headers,
            csv_bytes=b"id,num\n002,20\n",
            filename="keep.csv",
            dataset_name="Keep dataset",
            idem_key="swap-del-b",
        )
        sf = app.state.session_factory
        version = _persist_approved_version(sf, version)

        def _consume(ds: dict[str, str], nonce: str, token: str) -> None:
            consume_pipeline_authorization_tx(
                sf,
                auth_nonce_sha256=nonce,
                auth_token_sha256=token,
                pipeline_id=version.pipeline_id,
                version_id=version.version_id,
                version_number=version.version_number,
                definition_fingerprint=version.definition_fingerprint(),
                dataset_id=DatasetId(ds["dataset_id"]),
                source_snapshot_id=SnapshotId(ds["snapshot_id"]),
                materialization_id=MaterializationId(ds["materialization_id"]),
                input_artifact_id=ArtifactId(ds["canonical_artifact_id"]),
                input_artifact_sha256=ds["canonical_sha256"],
                input_schema_fingerprint="1" * 64,
                output_schema_fingerprint="2" * 64,
                consumed_at_utc=_utc(),
                execution_id=ExecutionId(f"pipex_{nonce[:24]}"),
            )

        _consume(ds_a, "1" * 64, "a" * 64)
        _consume(ds_b, "2" * 64, "b" * 64)
        plan_resp = client.get(
            f"/api/v1/datasets/{ds_a['dataset_id']}/deletion-plan", headers=rheaders
        )
        assert plan_resp.status_code == 200, plan_resp.text
        plan_json = plan_resp.json()
        auth_resp = client.post(
            f"/api/v1/datasets/{ds_a['dataset_id']}/deletion-authorization",
            headers=headers,
            json={
                "expected_plan_fingerprint": plan_json["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        )
        assert auth_resp.status_code == 200, auth_resp.text

        swapped = False

        def _swap_identity(stage: str, _artifact_id: str | None) -> None:
            nonlocal swapped
            if stage == "before_metadata_commit" and not swapped:
                swapped = True
                with session_scope(sf) as session:
                    session.execute(text("DROP TRIGGER trg_pipeline_auth_identity_immutable"))
                    result = session.execute(
                        text(
                            "UPDATE pipeline_authorization_consumptions "
                            "SET auth_nonce_sha256 = :new WHERE auth_nonce_sha256 = :old "
                            "AND dataset_id = :ds"
                        ),
                        {
                            "new": "9" * 64,
                            "old": "1" * 64,
                            "ds": ds_a["dataset_id"],
                        },
                    )
                    assert result.rowcount == 1

        with pytest.raises(StateConflictError):
            execute_dataset_deletion(
                cfg,
                sf,
                dataset_id=DatasetId(ds_a["dataset_id"]),
                expected_plan_fingerprint=str(plan_json["plan_fingerprint"]),
                confirmation_token=str(auth_resp.json()["confirmation_token"]),
                explicit_confirmation=True,
                signing_secret=app.state.deletion_signing_secret,
                failure_hook=_swap_identity,
            )

        assert swapped is True
        assert client.get(f"/api/v1/datasets/{ds_a['dataset_id']}").status_code == 200
        with sf() as session:
            nonces_a = set(
                session.execute(
                    text(
                        "SELECT auth_nonce_sha256 FROM pipeline_authorization_consumptions "
                        "WHERE dataset_id = :ds"
                    ),
                    {"ds": ds_a["dataset_id"]},
                )
                .scalars()
                .all()
            )
            nonces_b = set(
                session.execute(
                    text(
                        "SELECT auth_nonce_sha256 FROM pipeline_authorization_consumptions "
                        "WHERE dataset_id = :ds"
                    ),
                    {"ds": ds_b["dataset_id"]},
                )
                .scalars()
                .all()
            )
            assert nonces_a == {"9" * 64}
            assert nonces_b == {"2" * 64}
            assert (
                session.execute(
                    text("SELECT status FROM deletion_operations WHERE plan_fingerprint = :fp"),
                    {"fp": plan_json["plan_fingerprint"]},
                ).scalar_one()
                == "rolled_back"
            )

        fresh_plan = client.get(
            f"/api/v1/datasets/{ds_a['dataset_id']}/deletion-plan", headers=rheaders
        )
        assert fresh_plan.status_code == 200, fresh_plan.text
        assert fresh_plan.json()["plan_fingerprint"] != plan_json["plan_fingerprint"]
        assert fresh_plan.json()["impact"]["pipeline_auth_count"] == 1


def test_failed_metadata_deletion_rolls_back_pipeline_auth_deletions(tmp_path: Path) -> None:
    cfg = _app_cfg(
        tmp_path,
        "ws_pipe_rollback",
        pipeline_policy=PipelineExecutionPolicy(max_inline_lineage_rows=1),
    )
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_rb42"),
        version_id=PipelineVersionId("pver_rb42"),
        version_number=1,
        expected_input_schema=_canon_schema("id", "num"),
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_dedup",
                configuration=_cfg(
                    "remove_exact_duplicates",
                    {"comparison": "full_row_exact", "retention": "first_input_occurrence"},
                ),
            ),
        ),
        created_at_utc=_utc(),
    )
    with TestClient(app) as client:
        headers = _mut_headers(client)
        rheaders = _read_headers()
        ds_a = _ingest_and_materialize_csv(
            client,
            headers=headers,
            csv_bytes=b"id,num\n001,10\n001,10\n",
            idem_key="rb-del-a",
        )
        ds_b = _ingest_and_materialize_csv(
            client,
            headers=headers,
            csv_bytes=b"id,num\n002,20\n",
            filename="keep.csv",
            dataset_name="Keep dataset",
            idem_key="rb-del-b",
        )
        sf = app.state.session_factory
        version = _persist_approved_version(sf, version)
        output = execute_pipeline_sync(
            cfg,
            sf,
            pipeline_version=version,
            materialization_id=MaterializationId(ds_a["materialization_id"]),
        )
        output_path = resolve_contained_path(cfg.layout.root, output.output_relative_path)
        assert output_path.is_file()
        assert len(output.sidecar_lineage_artifacts) == 1
        sidecar_path = resolve_contained_path(
            cfg.layout.root,
            output.sidecar_lineage_artifacts[0].relative_path,
        )
        assert sidecar_path.is_file()

        def _consume(ds: dict[str, str], nonce: str, token: str) -> None:
            consume_pipeline_authorization_tx(
                sf,
                auth_nonce_sha256=nonce,
                auth_token_sha256=token,
                pipeline_id=version.pipeline_id,
                version_id=version.version_id,
                version_number=version.version_number,
                definition_fingerprint=version.definition_fingerprint(),
                dataset_id=DatasetId(ds["dataset_id"]),
                source_snapshot_id=SnapshotId(ds["snapshot_id"]),
                materialization_id=MaterializationId(ds["materialization_id"]),
                input_artifact_id=ArtifactId(ds["canonical_artifact_id"]),
                input_artifact_sha256=ds["canonical_sha256"],
                input_schema_fingerprint="1" * 64,
                output_schema_fingerprint="2" * 64,
                consumed_at_utc=_utc(),
                execution_id=ExecutionId(f"pipex_{nonce[:24]}"),
            )

        _consume(ds_a, "1" * 64, "a" * 64)
        _consume(ds_b, "2" * 64, "b" * 64)
        plan_resp = client.get(
            f"/api/v1/datasets/{ds_a['dataset_id']}/deletion-plan", headers=rheaders
        )
        assert plan_resp.status_code == 200, plan_resp.text
        plan_json = plan_resp.json()
        auth_resp = client.post(
            f"/api/v1/datasets/{ds_a['dataset_id']}/deletion-authorization",
            headers=headers,
            json={
                "expected_plan_fingerprint": plan_json["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        )
        assert auth_resp.status_code == 200, auth_resp.text

        failed = False

        def _fail_during_transaction(stage: str, _artifact_id: str | None) -> None:
            nonlocal failed
            if stage == "during_metadata_transaction_before_commit" and not failed:
                failed = True
                raise RuntimeError("Injected metadata transaction failure")

        with pytest.raises(ServiceUnavailableError):
            execute_dataset_deletion(
                cfg,
                sf,
                dataset_id=DatasetId(ds_a["dataset_id"]),
                expected_plan_fingerprint=str(plan_json["plan_fingerprint"]),
                confirmation_token=str(auth_resp.json()["confirmation_token"]),
                explicit_confirmation=True,
                signing_secret=app.state.deletion_signing_secret,
                failure_hook=_fail_during_transaction,
            )

        assert failed is True
        assert client.get(f"/api/v1/datasets/{ds_a['dataset_id']}").status_code == 200
        assert output_path.is_file()
        assert hashlib.sha256(output_path.read_bytes()).hexdigest() == output.output_sha256_hex
        assert sidecar_path.is_file()
        assert (
            hashlib.sha256(sidecar_path.read_bytes()).hexdigest()
            == output.sidecar_lineage_artifacts[0].sha256_hex
        )
        with sf() as session:
            persisted_output = session.get(ArtifactORM, str(output.output_artifact_id))
            assert persisted_output is not None
            assert persisted_output.dataset_id == ds_a["dataset_id"]
            assert persisted_output.relative_path == output.output_relative_path
            assert persisted_output.sha256_hex == output.output_sha256_hex
            persisted_sidecar = session.get(
                ArtifactORM,
                str(output.sidecar_lineage_artifacts[0].artifact_id),
            )
            assert persisted_sidecar is not None
            assert (
                persisted_sidecar.relative_path == output.sidecar_lineage_artifacts[0].relative_path
            )
            assert persisted_sidecar.sha256_hex == output.sidecar_lineage_artifacts[0].sha256_hex
            nonces_a = set(
                session.execute(
                    text(
                        "SELECT auth_nonce_sha256 FROM pipeline_authorization_consumptions "
                        "WHERE dataset_id = :ds"
                    ),
                    {"ds": ds_a["dataset_id"]},
                )
                .scalars()
                .all()
            )
            nonces_b = set(
                session.execute(
                    text(
                        "SELECT auth_nonce_sha256 FROM pipeline_authorization_consumptions "
                        "WHERE dataset_id = :ds"
                    ),
                    {"ds": ds_b["dataset_id"]},
                )
                .scalars()
                .all()
            )
            assert nonces_a == {"1" * 64}
            assert nonces_b == {"2" * 64}
            assert (
                session.execute(
                    text("SELECT COUNT(*) FROM pipelines WHERE id = :id"),
                    {"id": str(version.pipeline_id)},
                ).scalar_one()
                == 1
            )
            assert (
                session.execute(
                    text("SELECT COUNT(*) FROM pipeline_versions WHERE id = :id"),
                    {"id": str(version.version_id)},
                ).scalar_one()
                == 1
            )
            assert (
                session.execute(
                    text("SELECT status FROM deletion_operations WHERE plan_fingerprint = :fp"),
                    {"fp": plan_json["plan_fingerprint"]},
                ).scalar_one()
                == "rolled_back"
            )
        assert not [p for p in cfg.layout.staging_dir.iterdir() if p.name.startswith("del_")]


def test_pipeline_lifecycle_migration_preserves_d1_authorization_rows(tmp_path: Path) -> None:
    cfg = _app_cfg(tmp_path, "ws_pipe_lifecycle_migration")
    cfg.initialize_workspace()
    db_path = get_database_path(cfg)
    alembic_cfg = build_alembic_config(db_path)
    command.upgrade(alembic_cfg, "d1e2f3a4b5c6")
    now = _utc()
    engine = create_sqlite_engine(db_path)
    try:
        sf = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        ds_id = DatasetId("ds_lifecycle_migration")
        snap_id = SnapshotId("snap_lifecycle_migration")
        source_artifact_id = ArtifactId("art_lifecycle_source")
        canonical_artifact_id = ArtifactId("art_lifecycle_canonical")
        materialization_id = MaterializationId("mat_lifecycle_migration")
        source_sha = hashlib.sha256(b"source").hexdigest()
        canonical_sha = hashlib.sha256(b"canonical").hexdigest()
        with sf() as session, session.begin():
            create_dataset(
                session,
                dataset_id=ds_id,
                name="Lifecycle migration",
                now_utc=now,
            )
            create_artifact(
                session,
                artifact_id=source_artifact_id,
                dataset_id=ds_id,
                category="source_snapshot",
                relative_path="snapshots/ds_lifecycle_migration/art_lifecycle_source.csv",
                byte_size=6,
                sha256_hex=source_sha,
                now_utc=now,
            )
            create_source_snapshot(
                session,
                snapshot_id=snap_id,
                dataset_id=ds_id,
                source_artifact_id=source_artifact_id,
                original_filename="source.csv",
                source_format="csv",
                sha256_hex=source_sha,
                byte_size=6,
                now_utc=now,
            )
            create_artifact(
                session,
                artifact_id=canonical_artifact_id,
                dataset_id=ds_id,
                category="canonical_dataset",
                relative_path=(
                    "outputs/ds_lifecycle_migration/canonical/art_lifecycle_canonical.parquet"
                ),
                byte_size=9,
                sha256_hex=canonical_sha,
                now_utc=now,
            )
            session.add(
                ConnectorMaterializationORM(
                    id=materialization_id.value,
                    dataset_id=ds_id.value,
                    source_snapshot_id=snap_id.value,
                    source_artifact_id=source_artifact_id.value,
                    source_sha256_hex=source_sha,
                    derived_artifact_id=canonical_artifact_id.value,
                    connector_version="1.0.0",
                    canonical_version="canonical_v1",
                    source_format="csv",
                    config_fingerprint="1" * 64,
                    config_json="{}",
                    status="succeeded",
                    derived_byte_size=9,
                    derived_sha256_hex=canonical_sha,
                    row_count=1,
                    column_count=1,
                    schema_fingerprint="2" * 64,
                    schema_json="{}",
                    provenance_json="{}",
                    diagnostics_json="{}",
                    error_code=None,
                    created_at_utc=now,
                    completed_at_utc=now,
                )
            )

        version = PipelineVersionDefinition(
            pipeline_id=PipelineId("pip_lifecycle_migration"),
            version_id=PipelineVersionId("pver_lifecycle_migration"),
            version_number=1,
            expected_input_schema=_canon_schema("id", "num"),
            steps=(
                PipelineStepDefinition(
                    step_index=0,
                    step_id="step_trim",
                    configuration=_cfg(
                        "trim_whitespace",
                        {"columns": ["id"], "mode": "both"},
                    ),
                ),
            ),
            created_at_utc=now,
        )
        persisted = _persist_approved_version(sf, version)
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO pipeline_authorization_consumptions ("
                    "auth_nonce_sha256, auth_token_sha256, pipeline_id, version_id, "
                    "version_number, definition_fingerprint, dataset_id, source_snapshot_id, "
                    "materialization_id, input_artifact_id, input_artifact_sha256, "
                    "input_schema_fingerprint, output_schema_fingerprint, consumed_at_utc, "
                    "execution_status"
                    ") VALUES ("
                    ":nonce, :token, :pipeline_id, :version_id, :version_number, "
                    ":fingerprint, :dataset_id, :snapshot_id, :materialization_id, "
                    ":artifact_id, :artifact_sha, :input_schema, :output_schema, :consumed_at, "
                    "'started')"
                ),
                {
                    "nonce": "a" * 64,
                    "token": "b" * 64,
                    "pipeline_id": str(persisted.pipeline_id),
                    "version_id": str(persisted.version_id),
                    "version_number": persisted.version_number,
                    "fingerprint": persisted.definition_fingerprint(),
                    "dataset_id": ds_id.value,
                    "snapshot_id": snap_id.value,
                    "materialization_id": materialization_id.value,
                    "artifact_id": canonical_artifact_id.value,
                    "artifact_sha": canonical_sha,
                    "input_schema": "c" * 64,
                    "output_schema": "d" * 64,
                    "consumed_at": now.isoformat(),
                },
            )
    finally:
        dispose_engine(engine)

    assert upgrade_database_to_head(db_path) == "g4b5c6d7e8f9"
    engine = create_sqlite_engine(db_path)
    try:
        with pytest.raises(IntegrityError):
            with engine.begin() as conn:
                conn.execute(
                    text(
                        "UPDATE pipeline_authorization_consumptions "
                        "SET execution_status = 'succeeded', execution_finished_at_utc = :finished "
                        "WHERE auth_nonce_sha256 = :nonce"
                    ),
                    {"finished": now.isoformat(), "nonce": "a" * 64},
                )
        with engine.connect() as conn:
            migrated = conn.execute(
                text(
                    "SELECT execution_status, execution_finished_at_utc, execution_id "
                    "FROM pipeline_authorization_consumptions WHERE auth_nonce_sha256 = :nonce"
                ),
                {"nonce": "a" * 64},
            ).one()
            assert migrated.execution_status == "started"
            assert migrated.execution_finished_at_utc is None
            assert migrated.execution_id is None
            assert (
                conn.execute(
                    text("SELECT COUNT(*) FROM pipeline_versions WHERE id = :id"),
                    {"id": "pver_lifecycle_migration"},
                ).scalar_one()
                == 1
            )
    finally:
        dispose_engine(engine)

    command.downgrade(alembic_cfg, "d1e2f3a4b5c6")
    engine = create_sqlite_engine(db_path)
    try:
        with engine.connect() as conn:
            columns = {
                column["name"]
                for column in inspect(conn).get_columns("pipeline_authorization_consumptions")
            }
            assert "execution_id" not in columns
            assert (
                conn.execute(
                    text(
                        "SELECT execution_status FROM pipeline_authorization_consumptions "
                        "WHERE auth_nonce_sha256 = :nonce"
                    ),
                    {"nonce": "a" * 64},
                ).scalar_one()
                == "started"
            )
    finally:
        dispose_engine(engine)

    assert upgrade_database_to_head(db_path) == "g4b5c6d7e8f9"
    engine = create_sqlite_engine(db_path)
    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO pipeline_authorization_consumptions ("
                    "auth_nonce_sha256, auth_token_sha256, pipeline_id, version_id, "
                    "version_number, definition_fingerprint, dataset_id, source_snapshot_id, "
                    "materialization_id, input_artifact_id, input_artifact_sha256, "
                    "input_schema_fingerprint, output_schema_fingerprint, consumed_at_utc, "
                    "execution_status, execution_id"
                    ") VALUES ("
                    ":nonce, :token, :pipeline_id, :version_id, :version_number, "
                    ":fingerprint, :dataset_id, :snapshot_id, :materialization_id, "
                    ":artifact_id, :artifact_sha, :input_schema, :output_schema, :consumed_at, "
                    "'started', :execution_id)"
                ),
                {
                    "nonce": "e" * 64,
                    "token": "f" * 64,
                    "pipeline_id": str(persisted.pipeline_id),
                    "version_id": str(persisted.version_id),
                    "version_number": persisted.version_number,
                    "fingerprint": persisted.definition_fingerprint(),
                    "dataset_id": ds_id.value,
                    "snapshot_id": snap_id.value,
                    "materialization_id": materialization_id.value,
                    "artifact_id": canonical_artifact_id.value,
                    "artifact_sha": canonical_sha,
                    "input_schema": "c" * 64,
                    "output_schema": "d" * 64,
                    "consumed_at": now.isoformat(),
                    "execution_id": "pipex_" + "f" * 24,
                },
            )
    finally:
        dispose_engine(engine)

    engine = create_sqlite_engine(db_path)
    try:
        mark_pipeline_authorization_worker_started_tx(
            sessionmaker(bind=engine, autoflush=False, expire_on_commit=False),
            auth_nonce_sha256="e" * 64,
            execution_id=ExecutionId("pipex_" + "f" * 24),
            worker_pid=os.getpid(),
            worker_started_at_utc=now,
        )
    finally:
        dispose_engine(engine)
    with pytest.raises(RuntimeError, match="Refusing to remove pipeline execution lifecycle"):
        command.downgrade(alembic_cfg, "d1e2f3a4b5c6")


def test_pipeline_workspace_surfaces_rollback_cleanup_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _app_cfg(tmp_path, "ws_pipe_cleanup_failure")
    cfg.initialize_workspace()
    execution_id = ExecutionId("pipex_" + "e" * 24)

    with StagedPipelineWorkspace(
        cfg.layout,
        execution_id=execution_id,
        policy=cfg.ingestion_policy,
    ) as workspace:
        assert workspace.staging_dir_abs is not None
        output = cfg.layout.outputs_dir / "ds_cleanup_failure" / execution_id.value / "out.parquet"
        output.parent.mkdir(parents=True)
        output.write_bytes(b"uncommitted")
        workspace.final_files_abs.append(output)
        original_rmtree = ingestion_store.shutil.rmtree

        def fail_stage_cleanup(path: Path, *args: object, **kwargs: object) -> None:
            if Path(path) == workspace.staging_dir_abs:
                raise PermissionError("controlled staging cleanup failure")
            original_rmtree(path, *args, **kwargs)

        monkeypatch.setattr(
            "lighthouse_engine.infrastructure.storage.ingestion_store.shutil.rmtree",
            fail_stage_cleanup,
        )
        with pytest.raises(StorageWriteFailedError, match="fully roll back"):
            workspace.rollback_uncommitted_files()
        assert not output.exists()
        assert workspace.staging_dir_abs.exists()

    second_id = ExecutionId("pipex_" + "f" * 24)
    with StagedPipelineWorkspace(
        cfg.layout,
        execution_id=second_id,
        policy=cfg.ingestion_policy,
    ) as workspace:
        assert workspace.staging_dir_abs is not None
        output = cfg.layout.outputs_dir / "ds_cleanup_failure" / second_id.value / "out.parquet"
        output.parent.mkdir(parents=True)
        output.write_bytes(b"preserve ownership evidence")
        workspace.final_files_abs.append(output)
        manifest_path = workspace.staging_dir_abs / "manifest.json"
        manifest_path.write_text('{"operation_type":"pipeline_execution"}', encoding="utf-8")
        original_unlink = Path.unlink

        def fail_output_unlink(path: Path, missing_ok: bool = False) -> None:
            if path == output:
                raise PermissionError("controlled output cleanup failure")
            original_unlink(path, missing_ok=missing_ok)

        monkeypatch.setattr(Path, "unlink", fail_output_unlink)
        with pytest.raises(StorageWriteFailedError, match="fully roll back"):
            workspace.rollback_uncommitted_files()
        assert output.read_bytes() == b"preserve ownership evidence"
        assert manifest_path.exists()
        assert workspace.staging_dir_abs.exists()


def test_worker_supervisor_terminates_process_when_startup_setup_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    staging_dir = tmp_path / "worker_startup_failure"
    staging_dir.mkdir()
    processes: list[subprocess.Popen[bytes]] = []
    real_popen = worker_supervisor.subprocess.Popen

    popen = cast(Any, real_popen)

    def tracking_popen(*args: Any, **kwargs: Any) -> subprocess.Popen[bytes]:
        process = cast(subprocess.Popen, popen(*args, **kwargs))
        processes.append(process)
        return process

    def fail_job_attachment(_pid: int, **_kwargs: Any) -> None:
        raise RuntimeError("controlled job attachment failure")

    monkeypatch.setattr(worker_supervisor.subprocess, "Popen", tracking_popen)
    monkeypatch.setattr(
        worker_supervisor,
        "_attach_win32_kill_on_close_job",
        fail_job_attachment,
    )
    with pytest.raises(RuntimeError, match="controlled job attachment failure"):
        worker_supervisor._supervise_worker_json_ipc(
            request_payload={"operation": "other"},
            staging_dir=staging_dir,
            deadline_seconds=1.0,
            kill_grace_seconds=0.1,
            polars_max_threads=1,
            max_worker_output_bytes=4_096,
            worker_module="builtins",
        )
    assert len(processes) == 1
    assert processes[0].poll() is not None


@pytest.mark.parametrize(
    ("severity", "blocked"),
    [
        ("CRITICAL", True),
        ("STANDARD", True),
        ("WARNING", False),
    ],
)
def test_pipeline_contract_gates_publication_before_artifact_registration(
    tmp_path: Path,
    severity: str,
    blocked: bool,
) -> None:
    cfg = _app_cfg(tmp_path, f"ws_quality_contract_{severity.lower()}")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        dataset = _ingest_and_materialize_csv(
            client,
            headers=_mut_headers(client),
            csv_bytes=b"id,status\n001,unexpected\n001,unexpected\n002,accepted\n",
            idem_key=f"quality-contract-{severity.lower()}",
        )
        input_schema = _canon_schema("id", "status")
        version = PipelineVersionDefinition(
            pipeline_id=PipelineId(f"pip_contract_{severity.lower()}"),
            version_id=PipelineVersionId(f"pver_contract_{severity.lower()}"),
            version_number=1,
            expected_input_schema=input_schema,
            steps=(
                PipelineStepDefinition(
                    step_index=0,
                    step_id="step_trim",
                    configuration=_cfg(
                        "trim_whitespace",
                        {"columns": ["status"], "mode": "both"},
                    ),
                ),
                PipelineStepDefinition(
                    step_index=1,
                    step_id="step_deduplicate",
                    configuration=_cfg(
                        "remove_exact_duplicates",
                        {
                            "comparison": "full_row_exact",
                            "retention": "first_input_occurrence",
                        },
                    ),
                ),
            ),
            created_at_utc=_utc(),
            quality_contract=QualityContractConfiguration.from_mapping(
                {
                    "rules": [
                        {
                            "rule_id": "rule_status",
                            "column_name": "status",
                            "severity": severity,
                            "predicate": "allowed_values",
                            "values": ["accepted"],
                        }
                    ]
                }
            ),
        )
        sf = app.state.session_factory
        version = _persist_approved_version(sf, version)

        if blocked:
            with pytest.raises(PipelineQualityContractFailedError) as failure:
                execute_pipeline_sync(
                    cfg,
                    sf,
                    pipeline_version=version,
                    materialization_id=MaterializationId(dataset["materialization_id"]),
                    execution_id=ExecutionId(f"pipex_quality_{severity.lower()}"),
                )
            assert failure.value.context["total_source_records"] == 3
            assert failure.value.context["affected_source_records"] == 2
            assert failure.value.context["failing_rule_count"] == 1
            with sf() as session:
                assert (
                    session.scalar(
                        select(ArtifactORM.id).where(
                            ArtifactORM.dataset_id == dataset["dataset_id"],
                            ArtifactORM.category == "processed_output",
                        )
                    )
                    is None
                )
            assert [
                path.name for path in (cfg.layout.outputs_dir / dataset["dataset_id"]).iterdir()
            ] == ["canonical"]
        else:
            receipt = execute_pipeline_sync(
                cfg,
                sf,
                pipeline_version=version,
                materialization_id=MaterializationId(dataset["materialization_id"]),
                execution_id=ExecutionId("pipex_quality_warning"),
            )
            assert receipt.quality_contract_result is not None
            assert receipt.quality_contract_result.warning_source_records == 2
            assert receipt.quality_contract_result.total_source_records == 3
            assert receipt.quality_contract_result.affected_source_records == 2
            assert receipt.quality_contract_result.publishable is True
            with sf() as session:
                assert (
                    session.scalar(
                        select(ArtifactORM.id).where(
                            ArtifactORM.dataset_id == dataset["dataset_id"],
                            ArtifactORM.category == "processed_output",
                        )
                    )
                    is not None
                )


def test_pipeline_quality_contract_api_roundtrip_and_warning_receipt(tmp_path: Path) -> None:
    cfg = _app_cfg(tmp_path, "ws_quality_contract_api")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        headers = _mut_headers(client)
        dataset = _ingest_and_materialize_csv(
            client,
            headers=headers,
            csv_bytes=b"id,status\n001,unexpected\n",
            idem_key="quality-contract-api",
        )
        created = client.post(
            "/api/v1/pipelines",
            headers=headers,
            json={
                "pipeline_id": "pip_quality_api",
                "name": "Quality contract API",
            },
        )
        assert created.status_code == 201, created.text

        schema = _canon_schema("id", "status")
        version = client.post(
            "/api/v1/pipelines/pip_quality_api/versions",
            headers=headers,
            json={
                "version_id": "pver_quality_api",
                "expected_input_schema": schema.to_canonical_dict(),
                "steps": [
                    {
                        "step_index": 0,
                        "step_id": "step_trim",
                        "configuration": _cfg(
                            "trim_whitespace",
                            {"columns": ["status"], "mode": "both"},
                        ).to_canonical_dict(),
                    }
                ],
                "quality_contract": {
                    "rules": [
                        {
                            "rule_id": "rule_status",
                            "column_name": "status",
                            "severity": "WARNING",
                            "predicate": "allowed_values",
                            "values": ["accepted"],
                        }
                    ]
                },
            },
        )
        assert version.status_code == 201, version.text
        version_body = version.json()
        detail = client.get(
            "/api/v1/pipelines/pip_quality_api/versions/pver_quality_api",
            headers=_read_headers(),
        )
        assert detail.status_code == 200, detail.text
        assert detail.json()["quality_contract"]["rules"][0]["rule_id"] == "rule_status"

        approved = client.post(
            "/api/v1/pipelines/pip_quality_api/versions/pver_quality_api/approval",
            headers=headers,
            json={
                "target_status": "approved",
                "explicit_confirmation": True,
                "expected_definition_fingerprint": version_body["definition_fingerprint"],
                "reason_code": "approved_contract_test",
                "decided_by": "test_suite",
            },
        )
        assert approved.status_code == 200, approved.text

        authorized = client.post(
            "/api/v1/pipelines/pip_quality_api/versions/pver_quality_api/authorize",
            headers=headers,
            json={
                "materialization_id": dataset["materialization_id"],
                "explicit_confirmation": True,
            },
        )
        assert authorized.status_code == 200, authorized.text
        executed = client.post(
            "/api/v1/pipelines/pip_quality_api/versions/pver_quality_api/execute",
            headers=headers,
            json={
                "materialization_id": dataset["materialization_id"],
                "confirmation_token": authorized.json()["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert executed.status_code == 200, executed.text
        result = executed.json()["quality_contract_result"]
        assert result["warning_source_records"] == 1
        assert result["affected_source_records"] == 1
        assert result["publishable"] is True
