"""Workspace-safe sequential pipeline execution orchestration (Part 4.2)."""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import threading
from collections.abc import Callable, Mapping
from contextlib import nullcontext
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

from lighthouse_engine.application.datasets import parse_registered_schema_metadata
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.deletion import DeletionOperationStatus
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    ExecutionId,
    MaterializationId,
    PipelineId,
    PipelineVersionId,
    SnapshotId,
)
from lighthouse_engine.domain.models import ensure_utc_datetime
from lighthouse_engine.domain.pipelines import (
    PIPELINE_EXECUTION_ENGINE_VERSION,
    PIPELINE_EXECUTION_RESULT_VERSION,
    PipelineDefinition,
    PipelineExecutionProvenance,
    PipelineStepExecutionOutcome,
    PipelineVersionApprovalStatus,
    PipelineVersionDefinition,
    compute_pipeline_nonce_sha256,
    compute_pipeline_token_sha256,
    issue_pipeline_authorization_token,
    validate_linear_pipeline_schema_chain,
    verify_pipeline_authorization_token,
)
from lighthouse_engine.domain.quality_contracts import QualityContractResult
from lighthouse_engine.domain.recovery import (
    RECOVERY_DEFAULT_TTL_SECONDS,
    ProposedColumnMapping,
    RecoveryApprovalBinding,
    apply_column_mapping_to_schema,
    compute_recovery_nonce_sha256,
    issue_recovery_approval_token,
    verify_recovery_approval_token,
)
from lighthouse_engine.domain.schema_drift import (
    SchemaDriftReport,
    detect_schema_drift,
)
from lighthouse_engine.domain.transformations import (
    CANONICAL_REPRESENTATION_VERSION,
    TRANSFORMED_REPRESENTATION_VERSION,
    DuplicateSurvivorMapping,
    TransformationColumnType,
    TransformationDispositionSummary,
    TransformationInputIdentity,
    TransformationLineageContract,
    TransformationLogicalType,
    TransformationOperationId,
    TransformationSchema,
    TransformationSchemaColumn,
)
from lighthouse_engine.errors import (
    DeletionInProgressError,
    DeletionRecoveryBlockedError,
    IngestionBusyError,
    InvalidInputError,
    LighthouseError,
    PayloadTooLargeError,
    PipelineBusyError,
    PipelineCancelledError,
    PipelineIntegrityFailedError,
    PipelineQualityContractFailedError,
    PipelineVersionNotApprovedError,
    ResourceNotFoundError,
    ServiceUnavailableError,
    StateConflictError,
)
from lighthouse_engine.infrastructure.connectors import run_isolated_pipeline_worker
from lighthouse_engine.infrastructure.database import (
    DbSessionFactory,
    PipelineApprovalDecisionRecord,
    PipelineExecutionEvidenceInput,
    PipelineOutputArtifactInput,
    PipelineRecord,
    PipelineRecoveryApprovalRecord,
    PipelineVersionRecord,
    apply_pipeline_approval_decision_tx,
    assess_pipeline_execution_evidence_tx,
    commit_pipeline_execution_evidence_tx,
    commit_pipeline_output_artifacts_tx,
    consume_pipeline_authorization_tx,
    consume_recovery_approval_tx,
    create_pipeline_tx,
    create_pipeline_version_tx,
    finish_pipeline_authorization_execution_tx,
    get_active_deletion_for_dataset_tx,
    get_pipeline_version_bundle_tx,
    get_pipeline_with_versions_tx,
    get_recovery_approval_tx,
    has_recovery_blocked_deletion_tx,
    inspect_ambiguous_pipeline_artifact_commit_tx,
    list_pipelines_tx,
    mark_pipeline_authorization_worker_started_tx,
    record_recovery_approval_tx,
)
from lighthouse_engine.infrastructure.storage.artifacts import (
    ArtifactCategory,
    build_owned_artifact_relative_path,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    StagedPipelineWorkspace,
    WorkspaceIngestionLock,
    _resolve_verified_canonical_metadata,
    remove_pipeline_recovery_marker,
)
from lighthouse_engine.infrastructure.storage.integrity import (
    IntegrityStatus,
    verify_file_integrity,
)


@dataclass(frozen=True, slots=True)
class PipelineStepLineageArtifactReceipt:
    """Published bounded-sidecar Parquet lineage receipt for a deduplication step."""

    step_index: int
    step_id: str
    artifact_id: ArtifactId
    relative_path: str
    sha256_hex: str
    byte_size: int


@dataclass(frozen=True, slots=True)
class PipelineExecutionReceipt:
    """Verified completed execution receipt with non-canonical output and provenance."""

    execution_id: ExecutionId
    pipeline_id: PipelineId
    version_id: PipelineVersionId
    version_number: int
    definition_fingerprint: str
    dataset_id: DatasetId
    source_snapshot_id: SnapshotId
    materialization_id: MaterializationId
    output_artifact_id: ArtifactId
    output_relative_path: str
    output_sha256_hex: str
    output_byte_size: int
    output_representation_version: str
    output_schema_fingerprint: str
    sidecar_lineage_artifacts: tuple[PipelineStepLineageArtifactReceipt, ...]
    provenance: PipelineExecutionProvenance
    integrity_verified: bool
    completed_at_utc: dt.datetime
    sampled_peak_rss_bytes: int | None = None
    duration_ms: float | None = None
    quality_contract_result: QualityContractResult | None = None


@dataclass(frozen=True, slots=True)
class PipelineAuthorizationGrant:
    """Short-lived signed execution authorization for one exact pipeline context."""

    confirmation_token: str
    token_version: int
    purpose: str
    pipeline_id: PipelineId
    version_id: PipelineVersionId
    version_number: int
    definition_fingerprint: str
    dataset_id: DatasetId
    source_snapshot_id: SnapshotId
    materialization_id: MaterializationId
    input_artifact_id: ArtifactId
    input_artifact_sha256: str
    input_schema_fingerprint: str
    output_schema_fingerprint: str
    explicit_confirmation: bool
    issued_at_utc: dt.datetime
    expires_at_utc: dt.datetime
    ttl_seconds: int


def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _require_session_factory(session_factory: DbSessionFactory | None) -> DbSessionFactory:
    if session_factory is None:
        raise ServiceUnavailableError(
            "Metadata database is unavailable.",
            context={"component": "database"},
        )
    return session_factory


def _assert_dataset_not_blocked_by_deletion(
    sf: DbSessionFactory,
    dataset_id: DatasetId,
) -> None:
    if has_recovery_blocked_deletion_tx(sf):
        raise DeletionRecoveryBlockedError(
            "An unresolved deletion recovery operation blocks pipeline execution."
        )
    active_del = get_active_deletion_for_dataset_tx(sf, dataset_id)
    if active_del is not None:
        if active_del.status == DeletionOperationStatus.RECOVERY_BLOCKED:
            raise DeletionRecoveryBlockedError(
                "An unresolved deletion recovery operation blocks pipeline execution."
            )
        raise DeletionInProgressError(
            "Dataset is currently undergoing deletion and cannot run pipelines.",
            context={"status": str(active_del.status)},
        )


def _stage_and_publish_v2_evidence_files(
    *,
    layout_root: Path,
    staging_dir_rel: Path,
    dataset_id: DatasetId,
    execution_id: ExecutionId,
    evidence_files: tuple[dict[str, Any], ...],
) -> list[PipelineExecutionEvidenceInput]:
    """Verify staged v2 evidence files and move them atomically to ArtifactCategory.QUARANTINE."""
    published: list[PipelineExecutionEvidenceInput] = []
    for raw in evidence_files:
        role = str(raw.get("evidence_role", ""))
        staged_name = str(raw.get("staged_relpath", ""))
        sha_hex = str(raw.get("sha256_hex", ""))
        byte_size = int(raw.get("byte_size", -1))
        if role not in {"quarantine", "disposition_lineage", "duplicate_lineage"}:
            raise PipelineIntegrityFailedError(
                "Pipeline worker returned unsupported evidence role."
            )
        if not staged_name or "/" in staged_name or "\\" in staged_name or ".." in staged_name:
            raise PipelineIntegrityFailedError("Pipeline worker returned unsafe evidence path.")
        staged_rel = f"{staging_dir_rel.as_posix()}/{staged_name}"
        staged_check = verify_file_integrity(
            layout_root,
            staged_rel,
            expected_sha256=sha_hex,
            expected_byte_size=byte_size,
        )
        if staged_check.status != IntegrityStatus.VALID:
            raise PipelineIntegrityFailedError(
                "Staged v2 evidence file failed integrity verification.",
                context={"evidence_role": role, "status": str(staged_check.status)},
            )
        art_id = ArtifactId(f"art_{uuid4().hex[:24]}")
        ev_id = f"ev_{uuid4().hex[:24]}"
        final_rel = build_owned_artifact_relative_path(
            ArtifactCategory.QUARANTINE,
            dataset_id=dataset_id,
            artifact_id=art_id,
            extension="parquet",
            execution_id=execution_id,
        )
        src_abs = layout_root / staged_rel
        dst_abs = layout_root / final_rel
        dst_abs.parent.mkdir(parents=True, exist_ok=True)
        if dst_abs.exists():
            raise PipelineIntegrityFailedError(
                "Refusing to overwrite existing quarantine evidence artifact."
            )
        os.replace(src_abs, dst_abs)
        final_check = verify_file_integrity(
            layout_root,
            final_rel,
            expected_sha256=sha_hex,
            expected_byte_size=byte_size,
        )
        if final_check.status != IntegrityStatus.VALID:
            raise PipelineIntegrityFailedError(
                "Published v2 evidence file failed integrity verification.",
                context={"evidence_role": role, "status": str(final_check.status)},
            )
        published.append(
            PipelineExecutionEvidenceInput(
                evidence_id=ev_id,
                artifact_id=art_id,
                evidence_role=role,
                artifact_category=ArtifactCategory.QUARANTINE,
                relative_path=final_rel.as_posix(),
                sha256_hex=sha_hex,
                byte_size=byte_size,
            )
        )
    return published


def _pipeline_policy_dict(config: AppConfig) -> dict[str, Any]:
    p = config.pipeline_policy
    return {
        "max_concurrent_executions": p.max_concurrent_executions,
        "max_steps": p.max_steps,
        "max_rows": p.max_rows,
        "max_columns": p.max_columns,
        "max_cells": p.max_cells,
        "max_decoded_utf8_bytes": p.max_decoded_utf8_bytes,
        "max_output_parquet_bytes": p.max_output_parquet_bytes,
        "max_inline_lineage_rows": p.max_inline_lineage_rows,
        "max_lineage_bytes": p.max_lineage_bytes,
        "max_lineage_parquet_bytes": p.max_lineage_parquet_bytes,
        "worker_deadline_seconds": p.worker_deadline_seconds,
        "worker_kill_grace_seconds": p.worker_kill_grace_seconds,
        "windows_process_memory_limit_bytes": p.windows_process_memory_limit_bytes,
        "polars_max_threads": p.polars_max_threads,
        "max_worker_output_bytes": p.max_worker_output_bytes,
    }


def _reconstruct_worker_provenance(
    raw_prov: dict[str, Any],
    *,
    pipeline_version: PipelineVersionDefinition,
    input_identity: TransformationInputIdentity,
    expected_output_schema: TransformationSchema,
    sidecar_rel_by_step: dict[int, str],
) -> PipelineExecutionProvenance:
    if (
        raw_prov.get("engine_version") != PIPELINE_EXECUTION_ENGINE_VERSION
        or raw_prov.get("execution_result_version") != PIPELINE_EXECUTION_RESULT_VERSION
        or raw_prov.get("pipeline_id") != str(pipeline_version.pipeline_id)
        or raw_prov.get("version_id") != str(pipeline_version.version_id)
        or raw_prov.get("version_number") != pipeline_version.version_number
        or raw_prov.get("definition_fingerprint") != pipeline_version.definition_fingerprint()
    ):
        raise PipelineIntegrityFailedError(
            "Pipeline worker returned mismatched pipeline identity or provenance."
        )

    raw_steps = raw_prov.get("step_outcomes")
    if not isinstance(raw_steps, list) or len(raw_steps) != len(pipeline_version.steps):
        raise PipelineIntegrityFailedError(
            "Pipeline worker returned incomplete or unexpected step outcomes."
        )

    outcomes: list[PipelineStepExecutionOutcome] = []
    for raw_step, expected_step in zip(raw_steps, pipeline_version.steps, strict=True):
        if not isinstance(raw_step, dict):
            raise PipelineIntegrityFailedError("Pipeline worker step outcome must be a mapping.")
        disp_raw = raw_step.get("disposition")
        lin_raw = raw_step.get("lineage")
        if not isinstance(disp_raw, dict) or not isinstance(lin_raw, dict):
            raise PipelineIntegrityFailedError(
                "Pipeline worker step outcome is missing disposition or lineage."
            )

        op = TransformationOperationId(str(raw_step["operation"]))
        disposition = TransformationDispositionSummary(
            operation=op,
            input_row_count=int(disp_raw["input_row_count"]),
            output_row_count=int(disp_raw["output_row_count"]),
            retained_row_count=int(disp_raw["retained_row_count"]),
            removed_row_count=int(disp_raw["removed_row_count"]),
            quarantined_row_count=int(disp_raw["quarantined_row_count"]),
            affected_row_count=disp_raw.get("affected_row_count"),
            changed_cell_count=disp_raw.get("changed_cell_count"),
            changed_column_count=disp_raw.get("changed_column_count"),
        )
        lineage_strategy = str(lin_raw["lineage_strategy"])
        retained_ordinals: tuple[int, ...] | None = None
        lineage_mappings: tuple[DuplicateSurvivorMapping, ...] = ()
        if lineage_strategy == "explicit_survivor_map":
            raw_retained = lin_raw.get("retained_input_ordinals")
            raw_mappings = lin_raw.get("sample_or_bounded_mappings")
            if (
                not isinstance(raw_mappings, list)
                or (raw_retained is not None and not isinstance(raw_retained, list))
                or (disposition.removed_row_count > 0 and raw_retained is None)
            ):
                raise PipelineIntegrityFailedError(
                    "Pipeline worker returned incomplete inline duplicate lineage."
                )
            mapping_items: list[DuplicateSurvivorMapping] = []
            for pair in raw_mappings:
                if (
                    not isinstance(pair, list)
                    or len(pair) != 2
                    or any(isinstance(value, bool) or not isinstance(value, int) for value in pair)
                ):
                    raise PipelineIntegrityFailedError(
                        "Pipeline worker returned malformed inline duplicate lineage."
                    )
                mapping_items.append(
                    DuplicateSurvivorMapping(
                        removed_input_ordinal=pair[0],
                        survivor_input_ordinal=pair[1],
                    )
                )
            if raw_retained is not None:
                if any(
                    isinstance(value, bool) or not isinstance(value, int) for value in raw_retained
                ):
                    raise PipelineIntegrityFailedError(
                        "Pipeline worker returned malformed retained row ordinals."
                    )
                retained_ordinals = tuple(raw_retained)
            lineage_mappings = tuple(mapping_items)
        elif "retained_input_ordinals" in lin_raw or "sample_or_bounded_mappings" in lin_raw:
            raise PipelineIntegrityFailedError(
                "Pipeline worker returned inline lineage for a non-inline strategy."
            )
        lineage = TransformationLineageContract(
            parent_artifact_id=ArtifactId(str(lin_raw["parent_artifact_id"])),
            parent_row_count=int(lin_raw["parent_row_count"]),
            retained_row_count=int(lin_raw["retained_row_count"]),
            removed_row_count=int(lin_raw["removed_row_count"]),
            lineage_strategy=lineage_strategy,
            sample_or_bounded_mappings=lineage_mappings,
            retained_input_ordinals=retained_ordinals,
        )
        step_idx = int(raw_step["step_index"])
        outcomes.append(
            PipelineStepExecutionOutcome(
                step_index=step_idx,
                step_id=str(raw_step["step_id"]),
                operation=op,
                configuration_fingerprint=str(raw_step["configuration_fingerprint"]),
                execution_identity_fingerprint=str(raw_step["execution_identity_fingerprint"]),
                input_representation_version=str(raw_step["input_representation_version"]),
                input_schema_fingerprint=str(raw_step["input_schema_fingerprint"]),
                output_representation_version=str(raw_step["output_representation_version"]),
                output_schema_fingerprint=str(raw_step["output_schema_fingerprint"]),
                disposition=disposition,
                lineage=lineage,
                sidecar_lineage_relpath=sidecar_rel_by_step.get(step_idx),
            )
        )
        if outcomes[-1].step_id != expected_step.step_id:
            raise PipelineIntegrityFailedError("Pipeline worker executed unexpected step identity.")
        if (
            outcomes[-1].configuration_fingerprint
            != expected_step.configuration.config_fingerprint()
        ):
            raise PipelineIntegrityFailedError(
                "Pipeline worker executed unexpected step configuration."
            )

    assert input_identity.source_snapshot_id is not None
    assert input_identity.source_materialization_id is not None
    return PipelineExecutionProvenance(
        pipeline_id=pipeline_version.pipeline_id,
        version_id=pipeline_version.version_id,
        version_number=pipeline_version.version_number,
        definition_fingerprint=pipeline_version.definition_fingerprint(),
        dataset_id=input_identity.dataset_id,
        source_snapshot_id=input_identity.source_snapshot_id,
        source_materialization_id=input_identity.source_materialization_id,
        input_artifact_id=input_identity.input_artifact_id,
        input_artifact_sha256=input_identity.input_artifact_sha256,
        input_representation_version=CANONICAL_REPRESENTATION_VERSION,
        input_schema_fingerprint=input_identity.input_schema_fingerprint,
        output_representation_version=TRANSFORMED_REPRESENTATION_VERSION,
        output_schema=expected_output_schema,
        output_schema_fingerprint=expected_output_schema.schema_fingerprint(),
        completed_step_count=len(outcomes),
        step_outcomes=tuple(outcomes),
    )


def create_pipeline_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    pipeline_id: PipelineId,
    name: str,
    description: str = "",
    created_at_utc: dt.datetime | None = None,
) -> PipelineRecord:
    """Create a new dataset-agnostic pipeline container."""
    sf = _require_session_factory(session_factory)
    definition = PipelineDefinition(
        pipeline_id=pipeline_id,
        name=name,
        description=description,
        created_at_utc=created_at_utc or _utc_now(),
    )
    return create_pipeline_tx(sf, definition=definition)


def list_pipelines_sync(
    session_factory: DbSessionFactory | None,
    *,
    limit: int,
    cursor_created_at: dt.datetime | None = None,
    cursor_id: str | None = None,
) -> tuple[list[PipelineRecord], bool]:
    """List persisted pipeline containers in keyset order."""
    sf = _require_session_factory(session_factory)
    return list_pipelines_tx(
        sf,
        limit=limit,
        cursor_created_at=cursor_created_at,
        cursor_id=cursor_id,
    )


def get_pipeline_sync(
    session_factory: DbSessionFactory | None,
    *,
    pipeline_id: PipelineId,
    limit: int,
) -> tuple[PipelineRecord, list[PipelineVersionRecord], int] | None:
    """Fetch a pipeline with bounded immutable-version summaries."""
    sf = _require_session_factory(session_factory)
    return get_pipeline_with_versions_tx(sf, pipeline_id=pipeline_id, limit=limit)


def create_pipeline_version_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    pipeline_id: PipelineId,
    version_id: PipelineVersionId,
    raw_version_payload: dict[str, Any],
    created_at_utc: dt.datetime | None = None,
) -> tuple[PipelineVersionRecord, PipelineVersionDefinition]:
    """Allocate and persist one complete immutable draft pipeline version."""
    sf = _require_session_factory(session_factory)
    ts = ensure_utc_datetime(created_at_utc or _utc_now())
    return create_pipeline_version_tx(
        sf,
        pipeline_id=pipeline_id,
        version_id=version_id,
        raw_version_payload=raw_version_payload,
        created_at_utc=ts,
    )


def get_pipeline_version_sync(
    session_factory: DbSessionFactory | None,
    *,
    version_id: PipelineVersionId,
) -> (
    tuple[
        PipelineRecord,
        PipelineVersionRecord,
        PipelineVersionDefinition,
        list[PipelineApprovalDecisionRecord],
    ]
    | None
):
    """Fetch a validated version and immutable approval history."""
    sf = _require_session_factory(session_factory)
    return get_pipeline_version_bundle_tx(sf, version_id=version_id)


def apply_pipeline_governance_decision_sync(
    session_factory: DbSessionFactory | None,
    *,
    version_id: PipelineVersionId,
    decision_id: str,
    target_status: PipelineVersionApprovalStatus,
    explicit_confirmation: bool,
    expected_definition_fingerprint: str | None,
    reason_code: str,
    decision_note: str,
    decided_by: str,
    decided_at_utc: dt.datetime | None = None,
) -> tuple[
    PipelineVersionRecord,
    PipelineVersionDefinition,
    PipelineApprovalDecisionRecord,
]:
    """Apply one explicit approval/rejection/retirement decision transactionally."""
    sf = _require_session_factory(session_factory)
    return apply_pipeline_approval_decision_tx(
        sf,
        version_id=version_id,
        decision_id=decision_id,
        target_status=target_status,
        explicit_confirmation=explicit_confirmation,
        expected_definition_fingerprint=expected_definition_fingerprint,
        reason_code=reason_code,
        decision_note=decision_note,
        decided_by=decided_by,
        decided_at_utc=decided_at_utc or _utc_now(),
    )


@dataclass(frozen=True, slots=True)
class _PipelineAuthorizationContext:
    pipeline_version: PipelineVersionDefinition
    dataset_id: DatasetId
    source_snapshot_id: SnapshotId
    materialization_id: MaterializationId
    input_identity: TransformationInputIdentity
    input_schema: TransformationSchema
    output_schema: TransformationSchema


def _build_pipeline_authorization_context(
    config: AppConfig,
    session_factory: DbSessionFactory,
    *,
    pipeline_version: PipelineVersionDefinition,
    materialization_id: MaterializationId,
) -> _PipelineAuthorizationContext:
    persisted = get_pipeline_version_bundle_tx(
        session_factory,
        version_id=pipeline_version.version_id,
    )
    if persisted is None:
        raise PipelineIntegrityFailedError("Pipeline version is not persisted.")
    _, version_record, trusted_version, _ = persisted
    if (
        version_record.approval_status != PipelineVersionApprovalStatus.APPROVED
        or trusted_version.definition_fingerprint() != pipeline_version.definition_fingerprint()
    ):
        raise PipelineVersionNotApprovedError(
            "Only the exact persisted approved pipeline version can be authorized."
        )

    mat, ds, snap, derived_art = _resolve_verified_canonical_metadata(
        session_factory,
        materialization_id=materialization_id,
    )
    _assert_dataset_not_blocked_by_deletion(session_factory, ds.id)
    if mat.canonical_version != CANONICAL_REPRESENTATION_VERSION:
        raise StateConflictError(
            "Pipeline authorization requires succeeded canonical_v1 input.",
            context={"entity_type": "materialization"},
        )

    p_policy = config.pipeline_policy
    if (
        mat.row_count > p_policy.max_rows
        or mat.column_count > p_policy.max_columns
        or mat.row_count * mat.column_count > p_policy.max_cells
    ):
        raise PayloadTooLargeError(
            "Canonical dataset exceeds configured pipeline resource limits.",
        )

    reg_schema = parse_registered_schema_metadata(mat, max_columns=p_policy.max_columns)
    input_schema = TransformationSchema(
        columns=tuple(
            TransformationSchemaColumn(
                name=col.name,
                position=col.position,
                column_type=TransformationColumnType(TransformationLogicalType.STRING),
                nullable=True,
                source_column_ref=col.source_column_ref,
            )
            for col in reg_schema.columns
        ),
        representation_version=CANONICAL_REPRESENTATION_VERSION,
    )
    compatibility = trusted_version.validate_incoming_canonical_schema(input_schema)
    if not compatibility.is_compatible:
        drift = detect_schema_drift(trusted_version.expected_input_schema, input_schema)
        raise StateConflictError(
            "Incoming canonical schema does not match the approved pipeline version.",
            context={
                "issue_count": len(compatibility.issues),
                "expected_schema_fingerprint": compatibility.expected_schema_fingerprint,
                "actual_schema_fingerprint": compatibility.actual_schema_fingerprint,
                "drift_status": drift.status.value,
                "requires_approval": drift.requires_approval,
                "auto_applied": drift.auto_applied,
                "missing_column_count": len(drift.missing_columns),
                "unexpected_column_count": len(drift.unexpected_columns),
                "reordered_column_count": len(drift.reordered_columns),
                "has_rename_candidate": drift.rename_candidate is not None,
            },
        )
    output_schema = validate_linear_pipeline_schema_chain(
        input_schema,
        trusted_version.steps,
    )[-1].output_schema
    input_identity = TransformationInputIdentity(
        dataset_id=ds.id,
        input_artifact_id=derived_art.id,
        input_artifact_sha256=derived_art.sha256_hex,
        input_representation_version=CANONICAL_REPRESENTATION_VERSION,
        input_schema_fingerprint=input_schema.schema_fingerprint(),
        source_snapshot_id=snap.id,
        source_materialization_id=mat.id,
    )
    return _PipelineAuthorizationContext(
        pipeline_version=trusted_version,
        dataset_id=ds.id,
        source_snapshot_id=snap.id,
        materialization_id=mat.id,
        input_identity=input_identity,
        input_schema=input_schema,
        output_schema=output_schema,
    )


def inspect_pipeline_schema_drift_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    pipeline_id: PipelineId,
    version_id: PipelineVersionId,
    materialization_id: MaterializationId,
) -> SchemaDriftReport:
    """Read-only comparison of an incoming materialization schema against a pipeline version."""
    sf = _require_session_factory(session_factory)
    persisted = get_pipeline_version_bundle_tx(sf, version_id=version_id)
    if persisted is None:
        raise ResourceNotFoundError(
            "Requested pipeline version was not found.",
            context={"entity_type": "pipeline_version"},
        )
    pipe, _, trusted_version, _ = persisted
    if pipe.id != pipeline_id:
        raise StateConflictError("Pipeline version does not belong to the requested pipeline.")

    mat, ds, _, _ = _resolve_verified_canonical_metadata(
        sf,
        materialization_id=materialization_id,
    )
    _assert_dataset_not_blocked_by_deletion(sf, ds.id)
    p_policy = config.pipeline_policy
    reg_schema = parse_registered_schema_metadata(mat, max_columns=p_policy.max_columns)
    incoming_schema = TransformationSchema(
        columns=tuple(
            TransformationSchemaColumn(
                name=col.name,
                position=col.position,
                column_type=TransformationColumnType(TransformationLogicalType.STRING),
                nullable=True,
                source_column_ref=col.source_column_ref,
            )
            for col in reg_schema.columns
        ),
        representation_version=mat.canonical_version,
    )
    return detect_schema_drift(trusted_version.expected_input_schema, incoming_schema)


@dataclass(frozen=True, slots=True)
class PipelineRecoveryDecisionResult:
    """Result of recording an explicit human approve/reject drift recovery decision."""

    record: PipelineRecoveryApprovalRecord
    recovery_token: str | None = None
    mapped_schema_fingerprint: str | None = None


def decide_pipeline_recovery_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    pipeline_id: PipelineId,
    version_id: PipelineVersionId,
    materialization_id: MaterializationId,
    proposed_mapping: Mapping[str, str],
    decision: str,
    explicit_confirmation: bool,
    decided_by: str,
    signing_secret: bytes,
    decision_note: str = "",
    recovery_id: str | None = None,
    now_utc: dt.datetime | None = None,
    ttl_seconds: int = RECOVERY_DEFAULT_TTL_SECONDS,
) -> PipelineRecoveryDecisionResult:
    """Record an explicit human approve/reject decision for schema-drift recovery."""
    if explicit_confirmation is not True:
        raise InvalidInputError(
            "Explicit confirmation is required for schema-drift recovery decisions.",
            context={"field": "explicit_confirmation"},
        )
    if decision not in {"approve", "reject"}:
        raise InvalidInputError("decision must be 'approve' or 'reject'.")
    if not isinstance(decided_by, str) or not decided_by.strip() or len(decided_by) > 64:
        raise InvalidInputError("decided_by must be a non-empty identifier up to 64 chars.")

    sf = _require_session_factory(session_factory)
    persisted = get_pipeline_version_bundle_tx(sf, version_id=version_id)
    if persisted is None:
        raise ResourceNotFoundError(
            "Requested pipeline version was not found.",
            context={"entity_type": "pipeline_version"},
        )
    pipe, version_record, trusted_version, _ = persisted
    if pipe.id != pipeline_id:
        raise StateConflictError("Pipeline version does not belong to the requested pipeline.")
    if version_record.approval_status != PipelineVersionApprovalStatus.APPROVED:
        raise PipelineVersionNotApprovedError(
            "Only an approved pipeline version can receive a drift recovery decision."
        )

    mat, ds, snap, derived_art = _resolve_verified_canonical_metadata(
        sf, materialization_id=materialization_id
    )
    _assert_dataset_not_blocked_by_deletion(sf, ds.id)

    p_policy = config.pipeline_policy
    reg_schema = parse_registered_schema_metadata(mat, max_columns=p_policy.max_columns)
    incoming_schema = TransformationSchema(
        columns=tuple(
            TransformationSchemaColumn(
                name=col.name,
                position=col.position,
                column_type=TransformationColumnType(TransformationLogicalType.STRING),
                nullable=True,
                source_column_ref=col.source_column_ref,
            )
            for col in reg_schema.columns
        ),
        representation_version=mat.canonical_version,
    )
    drift = detect_schema_drift(trusted_version.expected_input_schema, incoming_schema)
    mapping_obj = ProposedColumnMapping.from_mapping(proposed_mapping)
    mapped_schema_fp: str | None = None
    if decision == "approve":
        mapped_schema = apply_column_mapping_to_schema(
            trusted_version.expected_input_schema,
            incoming_schema,
            mapping_obj,
        )
        mapped_schema_fp = mapped_schema.schema_fingerprint()

    now = ensure_utc_datetime(now_utc) if now_utc is not None else _utc_now()
    rec_id = recovery_id or f"prec_{uuid4().hex[:20]}"
    expires_at = now + dt.timedelta(seconds=ttl_seconds)
    token: str | None = None
    nonce_sha: str | None = None
    if decision == "approve":
        nonce = uuid4().hex
        nonce_sha = compute_recovery_nonce_sha256(nonce)
        token, _ = issue_recovery_approval_token(
            signing_secret=signing_secret,
            recovery_id=rec_id,
            pipeline_id=pipe.id,
            version_id=trusted_version.version_id,
            version_number=trusted_version.version_number,
            definition_fingerprint=trusted_version.definition_fingerprint(),
            dataset_id=ds.id,
            source_snapshot_id=snap.id,
            materialization_id=mat.id,
            input_artifact_id=derived_art.id,
            input_artifact_sha256=derived_art.sha256_hex,
            expected_schema_fingerprint=drift.expected_schema_fingerprint,
            actual_schema_fingerprint=drift.actual_schema_fingerprint,
            drift_status=drift.status.value,
            mapping_fingerprint=mapping_obj.fingerprint(),
            nonce=nonce,
            issued_at_utc=now,
            ttl_seconds=ttl_seconds,
        )

    record = record_recovery_approval_tx(
        sf,
        recovery_id=rec_id,
        pipeline_id=pipe.id,
        version_id=trusted_version.version_id,
        version_number=trusted_version.version_number,
        definition_fingerprint=trusted_version.definition_fingerprint(),
        dataset_id=ds.id,
        source_snapshot_id=snap.id,
        materialization_id=mat.id,
        input_artifact_id=derived_art.id,
        input_artifact_sha256=derived_art.sha256_hex,
        expected_schema_fingerprint=drift.expected_schema_fingerprint,
        actual_schema_fingerprint=drift.actual_schema_fingerprint,
        drift_status=drift.status.value,
        proposed_mapping_json=mapping_obj.canonical_json(),
        mapping_fingerprint=mapping_obj.fingerprint(),
        status="approved" if decision == "approve" else "rejected",
        token_nonce_sha256=nonce_sha,
        explicit_confirmation=True,
        decided_by=decided_by.strip(),
        decision_note=decision_note,
        decided_at_utc=now,
        expires_at_utc=expires_at,
    )
    return PipelineRecoveryDecisionResult(
        record=record,
        recovery_token=token,
        mapped_schema_fingerprint=mapped_schema_fp,
    )


def get_pipeline_recovery_approval_sync(
    session_factory: DbSessionFactory | None,
    *,
    recovery_id: str,
) -> PipelineRecoveryApprovalRecord | None:
    """Fetch a persisted human recovery decision by ID."""
    return get_recovery_approval_tx(
        _require_session_factory(session_factory), recovery_id=recovery_id
    )


def consume_pipeline_recovery_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    recovery_id: str,
    recovery_token: str,
    pipeline_id: PipelineId,
    version_id: PipelineVersionId,
    materialization_id: MaterializationId,
    execution_id: ExecutionId,
    proposed_mapping: Mapping[str, str],
    signing_secret: bytes,
    now_utc: dt.datetime | None = None,
) -> tuple[PipelineRecoveryApprovalRecord, RecoveryApprovalBinding]:
    """Verify and atomically consume an approved, unexpired drift recovery token once."""
    sf = _require_session_factory(session_factory)
    persisted = get_pipeline_version_bundle_tx(sf, version_id=version_id)
    if persisted is None:
        raise ResourceNotFoundError("Requested pipeline version was not found.")
    pipe, version_record, trusted_version, _ = persisted
    if pipe.id != pipeline_id:
        raise StateConflictError("Pipeline version does not belong to the requested pipeline.")
    if version_record.approval_status != PipelineVersionApprovalStatus.APPROVED:
        raise PipelineVersionNotApprovedError("Pipeline version is not approved.")

    mat, ds, _, derived_art = _resolve_verified_canonical_metadata(
        sf, materialization_id=materialization_id
    )
    _assert_dataset_not_blocked_by_deletion(sf, ds.id)

    p_policy = config.pipeline_policy
    reg_schema = parse_registered_schema_metadata(mat, max_columns=p_policy.max_columns)
    incoming_schema = TransformationSchema(
        columns=tuple(
            TransformationSchemaColumn(
                name=col.name,
                position=col.position,
                column_type=TransformationColumnType(TransformationLogicalType.STRING),
                nullable=True,
                source_column_ref=col.source_column_ref,
            )
            for col in reg_schema.columns
        ),
        representation_version=mat.canonical_version,
    )
    mapping_obj = ProposedColumnMapping.from_mapping(proposed_mapping)
    now = ensure_utc_datetime(now_utc) if now_utc is not None else _utc_now()

    binding = verify_recovery_approval_token(
        recovery_token,
        signing_secret=signing_secret,
        expected_recovery_id=recovery_id,
        expected_pipeline_id=pipe.id,
        expected_version_id=trusted_version.version_id,
        expected_definition_fingerprint=trusted_version.definition_fingerprint(),
        expected_dataset_id=ds.id,
        expected_materialization_id=mat.id,
        expected_input_artifact_sha256=derived_art.sha256_hex,
        expected_actual_schema_fingerprint=incoming_schema.schema_fingerprint(),
        expected_mapping_fingerprint=mapping_obj.fingerprint(),
        now_utc=now,
    )
    nonce_sha = compute_recovery_nonce_sha256(binding.nonce)
    consumed = consume_recovery_approval_tx(
        sf,
        recovery_id=recovery_id,
        token_nonce_sha256=nonce_sha,
        execution_id=execution_id,
        now_utc=now,
    )
    return consumed, binding


def execute_pipeline_with_recovery_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    pipeline_id: PipelineId,
    version_id: PipelineVersionId,
    materialization_id: MaterializationId,
    recovery_id: str,
    recovery_token: str,
    proposed_mapping: Mapping[str, str],
    explicit_confirmation: bool,
    signing_secret: bytes,
    now_utc: dt.datetime | None = None,
    execution_id: ExecutionId | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Callable[[str], None] | None = None,
) -> PipelineExecutionReceipt:
    """Verify, atomically consume, and execute a drift-recovery mapping in the isolated worker."""
    if explicit_confirmation is not True:
        raise InvalidInputError(
            "Explicit confirmation is required to execute drift recovery.",
            context={"field": "explicit_confirmation"},
        )
    sf = _require_session_factory(session_factory)
    persisted = get_pipeline_version_bundle_tx(sf, version_id=version_id)
    if persisted is None:
        raise ResourceNotFoundError("Requested pipeline version was not found.")
    pipe, version_record, trusted_version, _ = persisted
    if pipe.id != pipeline_id:
        raise StateConflictError("Pipeline version does not belong to the requested pipeline.")
    if version_record.approval_status != PipelineVersionApprovalStatus.APPROVED:
        raise PipelineVersionNotApprovedError(
            "Only an approved pipeline version can execute drift recovery."
        )

    exec_id = execution_id or ExecutionId(f"pipex_{uuid4().hex[:16]}")
    clock = now_utc or _utc_now()

    with WorkspaceIngestionLock(
        config.layout,
        operation_id=exec_id.value,
        conflict_on_same_key=False,
    ):
        mat, ds, snap, derived_art = _resolve_verified_canonical_metadata(
            sf, materialization_id=materialization_id
        )
        _assert_dataset_not_blocked_by_deletion(sf, ds.id)

        p_policy = config.pipeline_policy
        if (
            mat.row_count > p_policy.max_rows
            or mat.column_count > p_policy.max_columns
            or mat.row_count * mat.column_count > p_policy.max_cells
        ):
            raise PayloadTooLargeError(
                "Canonical dataset exceeds configured pipeline row, column, or cell limits."
            )

        reg_schema = parse_registered_schema_metadata(mat, max_columns=p_policy.max_columns)
        incoming_schema = TransformationSchema(
            columns=tuple(
                TransformationSchemaColumn(
                    name=col.name,
                    position=col.position,
                    column_type=TransformationColumnType(TransformationLogicalType.STRING),
                    nullable=True,
                    source_column_ref=col.source_column_ref,
                )
                for col in reg_schema.columns
            ),
            representation_version=mat.canonical_version,
        )
        mapping_obj = ProposedColumnMapping.from_mapping(proposed_mapping)
        mapped_schema = apply_column_mapping_to_schema(
            trusted_version.expected_input_schema,
            incoming_schema,
            mapping_obj,
        )
        predicted_output_schema = validate_linear_pipeline_schema_chain(
            mapped_schema, trusted_version.steps
        )[-1].output_schema

        # Verify HMAC token and exact context binding BEFORE consuming.
        binding = verify_recovery_approval_token(
            recovery_token,
            signing_secret=signing_secret,
            expected_recovery_id=recovery_id,
            expected_pipeline_id=pipe.id,
            expected_version_id=trusted_version.version_id,
            expected_definition_fingerprint=trusted_version.definition_fingerprint(),
            expected_dataset_id=ds.id,
            expected_materialization_id=mat.id,
            expected_input_artifact_sha256=derived_art.sha256_hex,
            expected_actual_schema_fingerprint=incoming_schema.schema_fingerprint(),
            expected_mapping_fingerprint=mapping_obj.fingerprint(),
            now_utc=clock,
        )
        nonce_sha = compute_recovery_nonce_sha256(binding.nonce)

        # Atomically consume approval BEFORE spawning worker so failures cannot re-arm it.
        consume_recovery_approval_tx(
            sf,
            recovery_id=recovery_id,
            token_nonce_sha256=nonce_sha,
            execution_id=exec_id,
            now_utc=clock,
        )

        input_identity = TransformationInputIdentity(
            dataset_id=ds.id,
            input_artifact_id=derived_art.id,
            input_artifact_sha256=derived_art.sha256_hex,
            input_representation_version=CANONICAL_REPRESENTATION_VERSION,
            input_schema_fingerprint=mapped_schema.schema_fingerprint(),
            source_snapshot_id=snap.id,
            source_materialization_id=mat.id,
        )

        with StagedPipelineWorkspace(
            config.layout,
            execution_id=exec_id,
            policy=config.ingestion_policy,
        ) as workspace:
            try:
                staged_in_parquet = workspace.prepare_verified_input(
                    derived_artifact_relpath=derived_art.relative_path,
                    expected_sha256=derived_art.sha256_hex,
                    expected_byte_size=derived_art.byte_size,
                )
                worker_out = run_isolated_pipeline_worker(
                    parquet_path=staged_in_parquet,
                    staging_dir=config.layout.root / workspace.staging_dir_rel,
                    output_parquet_path=config.layout.root / workspace.output_parquet_rel,
                    pipeline_version=trusted_version.to_canonical_dict(),
                    input_schema=mapped_schema.to_canonical_dict(),
                    input_identity=input_identity.to_canonical_dict(),
                    pipeline_policy=_pipeline_policy_dict(config),
                    worker_module=worker_module,
                    fault_hook=fault_hook,
                    approved_column_mapping=mapping_obj.as_dict(),
                )
                quality_contract_result = worker_out.quality_contract_result
                is_v2_contract = trusted_version.quality_contract.is_v2
                if (is_v2_contract or bool(trusted_version.quality_contract.rules)) != (
                    quality_contract_result is not None
                ):
                    raise PipelineIntegrityFailedError(
                        "Recovery worker quality contract result presence disagrees with "
                        "the approved version."
                    )
                if quality_contract_result is not None:
                    expected_rule_bindings = tuple(
                        (rule.rule_id, rule.severity)
                        for rule in trusted_version.quality_contract.rules
                    )
                    actual_rule_bindings = tuple(
                        (outcome.rule_id, outcome.severity)
                        for outcome in quality_contract_result.rule_outcomes
                    )
                    if (
                        quality_contract_result.total_source_records != mat.row_count
                        or expected_rule_bindings != actual_rule_bindings
                    ):
                        raise PipelineIntegrityFailedError(
                            "Recovery worker quality contract result disagrees with the "
                            "approved version or input record count."
                        )
                    if not quality_contract_result.publishable:
                        raise PipelineQualityContractFailedError(
                            "Quality contract violations block recovery pipeline publication.",
                            context={
                                "total_source_records": (
                                    quality_contract_result.total_source_records
                                ),
                                "affected_source_records": (
                                    quality_contract_result.affected_source_records
                                ),
                                "critical_source_records": (
                                    quality_contract_result.critical_source_records
                                ),
                                "standard_source_records": (
                                    quality_contract_result.standard_source_records
                                ),
                                "warning_source_records": (
                                    quality_contract_result.warning_source_records
                                ),
                                "quarantined_source_records": (
                                    quality_contract_result.quarantined_source_records
                                ),
                                "duplicate_source_records": (
                                    quality_contract_result.duplicate_source_records
                                ),
                                "failing_rule_count": sum(
                                    outcome.violating_source_records > 0
                                    for outcome in quality_contract_result.rule_outcomes
                                ),
                            },
                        )
                if worker_out.output_representation_version != TRANSFORMED_REPRESENTATION_VERSION:
                    raise PipelineIntegrityFailedError(
                        "Recovery output representation_version disagreed with contract."
                    )
                if (
                    worker_out.output_schema_fingerprint
                    != predicted_output_schema.schema_fingerprint()
                ):
                    raise PipelineIntegrityFailedError(
                        "Recovery output schema fingerprint disagreed with predicted schema."
                    )
                staged_check = verify_file_integrity(
                    config.layout.root,
                    workspace.output_parquet_rel,
                    expected_sha256=worker_out.output_sha256_hex,
                    expected_byte_size=worker_out.output_byte_size,
                )
                if staged_check.status != IntegrityStatus.VALID:
                    raise PipelineIntegrityFailedError(
                        "Recovery worker output failed staged integrity verification."
                    )

                output_artifact_id = ArtifactId(f"art_{uuid4().hex[:24]}")
                out_rel, _ = workspace.write_ownership_manifest(
                    dataset_id=ds.id,
                    output_artifact_id=output_artifact_id,
                    output_sha256_hex=worker_out.output_sha256_hex,
                    output_byte_size=worker_out.output_byte_size,
                    sidecar_entries=[],
                )
                workspace.publish_outputs(fault_hook=fault_hook)
                out_verify = verify_file_integrity(
                    config.layout.root,
                    out_rel,
                    expected_sha256=worker_out.output_sha256_hex,
                    expected_byte_size=worker_out.output_byte_size,
                )
                if out_verify.status != IntegrityStatus.VALID:
                    raise PipelineIntegrityFailedError(
                        "Published recovery output failed integrity verification."
                    )
                provenance = _reconstruct_worker_provenance(
                    worker_out.provenance,
                    pipeline_version=trusted_version,
                    input_identity=input_identity,
                    expected_output_schema=predicted_output_schema,
                    sidecar_rel_by_step={},
                )
                output_artifacts = [
                    PipelineOutputArtifactInput(
                        artifact_id=output_artifact_id,
                        relative_path=out_rel.as_posix(),
                        sha256_hex=worker_out.output_sha256_hex,
                        byte_size=worker_out.output_byte_size,
                    )
                ]
                workspace.preserve_artifact_on_ambiguous_commit = True
                try:
                    commit_pipeline_output_artifacts_tx(
                        sf,
                        dataset_id=ds.id,
                        execution_id=exec_id,
                        artifacts=output_artifacts,
                        committed_at_utc=clock,
                        before_commit_hook=fault_hook,
                    )
                except Exception as commit_exc:
                    assessment = inspect_ambiguous_pipeline_artifact_commit_tx(
                        sf,
                        dataset_id=ds.id,
                        execution_id=exec_id,
                        artifacts=output_artifacts,
                    )
                    if assessment.outcome == "committed":
                        workspace.sqlite_committed = True
                    elif assessment.outcome == "uncommitted":
                        workspace.preserve_artifact_on_ambiguous_commit = False
                        workspace.rollback_uncommitted_files()
                        if isinstance(commit_exc, LighthouseError):
                            raise
                        raise ServiceUnavailableError(
                            "Recovery artifact registration failed cleanly; published "
                            "outputs were rolled back.",
                            internal_detail=type(commit_exc).__name__,
                        ) from commit_exc
                    else:
                        raise ServiceUnavailableError(
                            "Recovery artifact registration outcome is ambiguous; published "
                            "outputs and recovery evidence were preserved.",
                            internal_detail=type(commit_exc).__name__,
                        ) from commit_exc
                else:
                    workspace.sqlite_committed = True
                workspace.cleanup_after_commit()

                return PipelineExecutionReceipt(
                    execution_id=exec_id,
                    pipeline_id=trusted_version.pipeline_id,
                    version_id=trusted_version.version_id,
                    version_number=trusted_version.version_number,
                    definition_fingerprint=trusted_version.definition_fingerprint(),
                    dataset_id=ds.id,
                    source_snapshot_id=snap.id,
                    materialization_id=mat.id,
                    output_artifact_id=output_artifact_id,
                    output_relative_path=out_rel.as_posix(),
                    output_sha256_hex=worker_out.output_sha256_hex,
                    output_byte_size=worker_out.output_byte_size,
                    output_representation_version=worker_out.output_representation_version,
                    output_schema_fingerprint=worker_out.output_schema_fingerprint,
                    sidecar_lineage_artifacts=(),
                    provenance=provenance,
                    integrity_verified=True,
                    completed_at_utc=clock,
                    sampled_peak_rss_bytes=worker_out.sampled_peak_rss_bytes,
                    duration_ms=worker_out.duration_ms,
                    quality_contract_result=worker_out.quality_contract_result,
                )
            except LighthouseError:
                workspace.rollback_uncommitted_files()
                raise
            except Exception as exc:
                workspace.rollback_uncommitted_files()
                raise ServiceUnavailableError(
                    "Recovery pipeline execution failed unexpectedly.",
                    internal_detail=type(exc).__name__,
                ) from exc


def authorize_pipeline_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    pipeline_version: PipelineVersionDefinition,
    materialization_id: MaterializationId,
    explicit_confirmation: bool,
    signing_secret: bytes,
    wall_clock: Callable[[], float] | None = None,
) -> PipelineAuthorizationGrant:
    """Issue a short-lived HMAC authorization for exact approved pipeline context."""
    if explicit_confirmation is not True:
        raise InvalidInputError(
            "Explicit confirmation is required to authorize pipeline execution.",
            context={"field": "explicit_confirmation"},
        )
    sf = _require_session_factory(session_factory)
    ctx = _build_pipeline_authorization_context(
        config,
        sf,
        pipeline_version=pipeline_version,
        materialization_id=materialization_id,
    )
    token, claims = issue_pipeline_authorization_token(
        signing_secret=signing_secret,
        pipeline_version=ctx.pipeline_version,
        approval_status=PipelineVersionApprovalStatus.APPROVED,
        materialization_id=ctx.materialization_id,
        input_identity=ctx.input_identity,
        output_schema_fingerprint=ctx.output_schema.schema_fingerprint(),
        explicit_confirmation=True,
        ttl_seconds=config.pipeline_policy.authorization_ttl_seconds,
        token_version=config.pipeline_policy.token_version,
        clock=wall_clock,
    )
    return PipelineAuthorizationGrant(
        confirmation_token=token,
        token_version=claims.token_version,
        purpose=claims.purpose,
        pipeline_id=ctx.pipeline_version.pipeline_id,
        version_id=ctx.pipeline_version.version_id,
        version_number=ctx.pipeline_version.version_number,
        definition_fingerprint=claims.definition_fingerprint,
        dataset_id=ctx.dataset_id,
        source_snapshot_id=ctx.source_snapshot_id,
        materialization_id=ctx.materialization_id,
        input_artifact_id=ctx.input_identity.input_artifact_id,
        input_artifact_sha256=ctx.input_identity.input_artifact_sha256,
        input_schema_fingerprint=claims.input_schema_fingerprint,
        output_schema_fingerprint=claims.output_schema_fingerprint,
        explicit_confirmation=True,
        issued_at_utc=dt.datetime.fromtimestamp(claims.issued_at_epoch, tz=dt.UTC),
        expires_at_utc=dt.datetime.fromtimestamp(claims.expires_at_epoch, tz=dt.UTC),
        ttl_seconds=config.pipeline_policy.authorization_ttl_seconds,
    )


def execute_authorized_pipeline_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    pipeline_version: PipelineVersionDefinition,
    materialization_id: MaterializationId,
    confirmation_token: str,
    explicit_confirmation: bool,
    signing_secret: bytes,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Callable[[str], None] | None = None,
    cancel_event: threading.Event | None = None,
    wall_clock: Callable[[], float] | None = None,
    now_utc_fn: Callable[[], dt.datetime] | None = None,
) -> PipelineExecutionReceipt:
    """Verify, atomically consume, and execute one exact pipeline authorization."""
    if explicit_confirmation is not True:
        raise InvalidInputError(
            "Explicit confirmation is required to execute an authorized pipeline.",
            context={"field": "explicit_confirmation"},
        )
    sf = _require_session_factory(session_factory)
    ctx = _build_pipeline_authorization_context(
        config,
        sf,
        pipeline_version=pipeline_version,
        materialization_id=materialization_id,
    )
    claims = verify_pipeline_authorization_token(
        confirmation_token,
        signing_secret=signing_secret,
        expected_pipeline_version=ctx.pipeline_version,
        expected_materialization_id=ctx.materialization_id,
        expected_input_identity=ctx.input_identity,
        expected_output_schema_fingerprint=ctx.output_schema.schema_fingerprint(),
        expected_token_version=config.pipeline_policy.token_version,
        max_token_length=config.pipeline_policy.max_confirmation_token_length,
        clock=wall_clock,
    )
    execution_id = ExecutionId(f"pipex_{uuid4().hex[:24]}")
    clock = now_utc_fn or _utc_now
    try:
        with WorkspaceIngestionLock(
            config.layout,
            operation_id=execution_id.value,
            conflict_on_same_key=False,
        ):
            consume_pipeline_authorization_tx(
                sf,
                auth_nonce_sha256=compute_pipeline_nonce_sha256(claims.nonce),
                auth_token_sha256=compute_pipeline_token_sha256(confirmation_token),
                pipeline_id=ctx.pipeline_version.pipeline_id,
                version_id=ctx.pipeline_version.version_id,
                version_number=ctx.pipeline_version.version_number,
                definition_fingerprint=ctx.pipeline_version.definition_fingerprint(),
                dataset_id=ctx.dataset_id,
                source_snapshot_id=ctx.source_snapshot_id,
                materialization_id=ctx.materialization_id,
                input_artifact_id=ctx.input_identity.input_artifact_id,
                input_artifact_sha256=ctx.input_identity.input_artifact_sha256,
                input_schema_fingerprint=ctx.input_identity.input_schema_fingerprint,
                output_schema_fingerprint=ctx.output_schema.schema_fingerprint(),
                consumed_at_utc=clock(),
                execution_id=execution_id,
            )
            try:
                receipt = execute_pipeline_sync(
                    config,
                    sf,
                    pipeline_version=ctx.pipeline_version,
                    materialization_id=materialization_id,
                    cancel_event=cancel_event,
                    worker_module=worker_module,
                    fault_hook=fault_hook,
                    now_utc_fn=now_utc_fn,
                    execution_id=execution_id,
                    workspace_lock_held=True,
                    recovery_auth_nonce_sha256=compute_pipeline_nonce_sha256(claims.nonce),
                    on_worker_started=lambda worker_pid: (
                        mark_pipeline_authorization_worker_started_tx(
                            sf,
                            auth_nonce_sha256=compute_pipeline_nonce_sha256(claims.nonce),
                            execution_id=execution_id,
                            worker_pid=worker_pid,
                            worker_started_at_utc=clock(),
                        )
                    ),
                )
            except Exception as exc:
                failure_code = (
                    exc.code.value
                    if isinstance(exc, LighthouseError)
                    else "PIPELINE_EXECUTION_FAILED"
                )
                finish_pipeline_authorization_execution_tx(
                    sf,
                    auth_nonce_sha256=compute_pipeline_nonce_sha256(claims.nonce),
                    finished_at_utc=clock(),
                    failure_code=failure_code,
                )
                raise
            finish_pipeline_authorization_execution_tx(
                sf,
                auth_nonce_sha256=compute_pipeline_nonce_sha256(claims.nonce),
                finished_at_utc=clock(),
                failure_code=None,
            )
            remove_pipeline_recovery_marker(config.layout, execution_id)
            return receipt
    except IngestionBusyError as exc:
        raise PipelineBusyError(
            "Another workspace operation is in progress; retry pipeline execution shortly.",
            context={"stage": "pipeline_execution"},
        ) from exc


def execute_pipeline_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    pipeline_version: PipelineVersionDefinition,
    materialization_id: MaterializationId,
    cancel_event: threading.Event | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Callable[[str], None] | None = None,
    now_utc_fn: Callable[[], dt.datetime] | None = None,
    execution_id: ExecutionId | None = None,
    workspace_lock_held: bool = False,
    recovery_auth_nonce_sha256: str | None = None,
    on_worker_started: Callable[[int], None] | None = None,
) -> PipelineExecutionReceipt:
    """Execute one linear pipeline sequentially in an isolated worker with no-clobber output."""
    if not isinstance(pipeline_version, PipelineVersionDefinition):
        raise InvalidInputError("pipeline_version must be a validated PipelineVersionDefinition.")
    if not isinstance(materialization_id, MaterializationId):
        raise InvalidInputError("materialization_id must be a MaterializationId.")

    sf = _require_session_factory(session_factory)
    p_policy = config.pipeline_policy
    if len(pipeline_version.steps) > p_policy.max_steps:
        raise InvalidInputError(
            "Pipeline step count exceeds configured pipeline execution policy.",
            context={"max_steps": p_policy.max_steps, "step_count": len(pipeline_version.steps)},
        )

    clock = now_utc_fn or _utc_now
    if sf is None:
        raise InvalidInputError("Pipeline execution requires persisted approval state.")
    persisted = get_pipeline_version_bundle_tx(sf, version_id=pipeline_version.version_id)
    if persisted is None:
        raise PipelineIntegrityFailedError("Pipeline version is not persisted.")
    _, version_record, trusted_version, _ = persisted
    if (
        version_record.approval_status != PipelineVersionApprovalStatus.APPROVED
        or trusted_version.definition_fingerprint() != pipeline_version.definition_fingerprint()
    ):
        from lighthouse_engine.errors import PipelineVersionNotApprovedError

        raise PipelineVersionNotApprovedError("Pipeline version lacks valid approval.")
    pipeline_version = trusted_version
    exec_id = execution_id or ExecutionId(f"pipex_{uuid4().hex[:24]}")
    if not isinstance(exec_id, ExecutionId):
        raise InvalidInputError("execution_id must be an ExecutionId.")
    if workspace_lock_held and execution_id is None:
        raise InvalidInputError("A held workspace lock requires a stable execution ID.")

    try:
        lock_context = (
            nullcontext()
            if workspace_lock_held
            else WorkspaceIngestionLock(
                config.layout,
                operation_id=exec_id.value,
                conflict_on_same_key=False,
            )
        )
        with lock_context:
            if cancel_event is not None and cancel_event.is_set():
                raise PipelineCancelledError("Pipeline execution was cancelled before start.")

            mat, ds, snap, derived_art = _resolve_verified_canonical_metadata(
                sf,
                materialization_id=materialization_id,
            )
            _assert_dataset_not_blocked_by_deletion(sf, ds.id)

            if mat.canonical_version != CANONICAL_REPRESENTATION_VERSION:
                raise StateConflictError(
                    "Pipeline execution requires succeeded canonical_v1 inputs.",
                    context={"entity_type": "materialization"},
                )

            if (
                mat.row_count > p_policy.max_rows
                or mat.column_count > p_policy.max_columns
                or mat.row_count * mat.column_count > p_policy.max_cells
            ):
                raise PayloadTooLargeError(
                    "Canonical dataset exceeds configured pipeline row, column, or cell limits.",
                    context={"max_rows": p_policy.max_rows, "max_columns": p_policy.max_columns},
                )

            reg_schema = parse_registered_schema_metadata(mat, max_columns=p_policy.max_columns)
            input_schema = TransformationSchema(
                columns=tuple(
                    TransformationSchemaColumn(
                        name=col.name,
                        position=col.position,
                        column_type=TransformationColumnType(TransformationLogicalType.STRING),
                        nullable=True,
                        source_column_ref=col.source_column_ref,
                    )
                    for col in reg_schema.columns
                ),
                representation_version=CANONICAL_REPRESENTATION_VERSION,
            )

            compatibility = pipeline_version.validate_incoming_canonical_schema(input_schema)
            if not compatibility.is_compatible:
                first_reason = (
                    compatibility.issues[0].reason.value if compatibility.issues else "unknown"
                )
                drift = detect_schema_drift(pipeline_version.expected_input_schema, input_schema)
                raise StateConflictError(
                    "Incoming canonical schema does not match pipeline expected_input_schema.",
                    context={
                        "reason": first_reason,
                        "issue_count": len(compatibility.issues),
                        "expected_schema_fingerprint": compatibility.expected_schema_fingerprint,
                        "actual_schema_fingerprint": compatibility.actual_schema_fingerprint,
                        "drift_status": drift.status.value,
                        "requires_approval": drift.requires_approval,
                        "auto_applied": drift.auto_applied,
                        "missing_column_count": len(drift.missing_columns),
                        "unexpected_column_count": len(drift.unexpected_columns),
                        "reordered_column_count": len(drift.reordered_columns),
                        "has_rename_candidate": drift.rename_candidate is not None,
                    },
                )

            predicted_output_schema = validate_linear_pipeline_schema_chain(
                input_schema, pipeline_version.steps
            )[-1].output_schema
            input_identity = TransformationInputIdentity(
                dataset_id=ds.id,
                input_artifact_id=derived_art.id,
                input_artifact_sha256=derived_art.sha256_hex,
                input_representation_version=CANONICAL_REPRESENTATION_VERSION,
                input_schema_fingerprint=input_schema.schema_fingerprint(),
                source_snapshot_id=snap.id,
                source_materialization_id=mat.id,
            )

            with StagedPipelineWorkspace(
                config.layout,
                execution_id=exec_id,
                policy=config.ingestion_policy,
            ) as workspace:
                try:
                    staged_in_parquet = workspace.prepare_verified_input(
                        derived_artifact_relpath=derived_art.relative_path,
                        expected_sha256=derived_art.sha256_hex,
                        expected_byte_size=derived_art.byte_size,
                    )
                    if callable(fault_hook):
                        fault_hook("after_input_staged")

                    assert workspace.staging_dir_abs is not None
                    assert workspace.output_parquet_abs is not None

                    worker_out = run_isolated_pipeline_worker(
                        parquet_path=staged_in_parquet,
                        staging_dir=workspace.staging_dir_abs,
                        output_parquet_path=workspace.output_parquet_abs,
                        pipeline_version=pipeline_version.to_canonical_dict(),
                        input_schema=input_schema.to_canonical_dict(),
                        input_identity=input_identity.to_canonical_dict(),
                        pipeline_policy=_pipeline_policy_dict(config),
                        cancel_event=cancel_event,
                        worker_module=worker_module,
                        fault_hook=fault_hook,
                        on_started=on_worker_started,
                    )
                    quality_contract_result = worker_out.quality_contract_result
                    is_v2_contract = pipeline_version.quality_contract.is_v2
                    if (is_v2_contract or bool(pipeline_version.quality_contract.rules)) != (
                        quality_contract_result is not None
                    ):
                        raise PipelineIntegrityFailedError(
                            "Pipeline worker quality contract result presence disagrees with "
                            "the approved version."
                        )
                    if quality_contract_result is not None:
                        expected_rule_bindings = tuple(
                            (rule.rule_id, rule.severity)
                            for rule in pipeline_version.quality_contract.rules
                        )
                        actual_rule_bindings = tuple(
                            (outcome.rule_id, outcome.severity)
                            for outcome in quality_contract_result.rule_outcomes
                        )
                        if (
                            quality_contract_result.total_source_records != mat.row_count
                            or expected_rule_bindings != actual_rule_bindings
                        ):
                            raise PipelineIntegrityFailedError(
                                "Pipeline worker quality contract result disagrees with "
                                "the approved version or input record count."
                            )
                        if not quality_contract_result.publishable:
                            blocked_evidence_ids: list[str] = []
                            if (
                                is_v2_contract
                                and recovery_auth_nonce_sha256 is not None
                                and worker_out.evidence_files
                            ):
                                blocked_ev_inputs = _stage_and_publish_v2_evidence_files(
                                    layout_root=config.layout.root,
                                    staging_dir_rel=workspace.staging_dir_rel,
                                    dataset_id=ds.id,
                                    execution_id=exec_id,
                                    evidence_files=worker_out.evidence_files,
                                )
                                workspace.preserve_artifact_on_ambiguous_commit = True
                                try:
                                    commit_pipeline_execution_evidence_tx(
                                        sf,
                                        auth_nonce_sha256=recovery_auth_nonce_sha256,
                                        dataset_id=ds.id,
                                        execution_id=exec_id,
                                        evidence=blocked_ev_inputs,
                                        committed_at_utc=clock(),
                                        before_commit_hook=fault_hook,
                                    )
                                except Exception as ev_exc:
                                    ev_assessment = assess_pipeline_execution_evidence_tx(
                                        sf,
                                        auth_nonce_sha256=recovery_auth_nonce_sha256,
                                        dataset_id=ds.id,
                                        execution_id=exec_id,
                                        evidence=blocked_ev_inputs,
                                    )
                                    if ev_assessment.outcome == "committed":
                                        workspace.sqlite_committed = True
                                    elif ev_assessment.outcome == "ambiguous":
                                        raise ServiceUnavailableError(
                                            "Blocked execution evidence registration is ambiguous; "
                                            "evidence files were preserved.",
                                            internal_detail=type(ev_exc).__name__,
                                        ) from ev_exc
                                    else:
                                        raise
                                else:
                                    workspace.sqlite_committed = True
                                blocked_evidence_ids = [
                                    str(item.artifact_id) for item in blocked_ev_inputs
                                ]
                                workspace.cleanup_after_commit()

                            blocked_ctx: dict[str, Any] = {
                                "total_source_records": (
                                    quality_contract_result.total_source_records
                                ),
                                "affected_source_records": (
                                    quality_contract_result.affected_source_records
                                ),
                                "critical_source_records": (
                                    quality_contract_result.critical_source_records
                                ),
                                "standard_source_records": (
                                    quality_contract_result.standard_source_records
                                ),
                                "warning_source_records": (
                                    quality_contract_result.warning_source_records
                                ),
                                "quarantined_source_records": (
                                    quality_contract_result.quarantined_source_records
                                ),
                                "duplicate_source_records": (
                                    quality_contract_result.duplicate_source_records
                                ),
                                "failing_rule_count": sum(
                                    outcome.violating_source_records > 0
                                    for outcome in quality_contract_result.rule_outcomes
                                ),
                            }
                            if quality_contract_result.accepted_source_records is not None:
                                blocked_ctx["accepted_source_records"] = (
                                    quality_contract_result.accepted_source_records
                                )
                                blocked_ctx["rejected_source_records"] = (
                                    quality_contract_result.rejected_source_records or 0
                                )
                                blocked_ctx["removed_duplicate_source_records"] = (
                                    quality_contract_result.removed_duplicate_source_records or 0
                                )
                            if blocked_evidence_ids:
                                blocked_ctx["evidence_artifact_ids"] = blocked_evidence_ids
                            raise PipelineQualityContractFailedError(
                                "Quality contract violations block pipeline publication.",
                                context=blocked_ctx,
                            )
                    if cancel_event is not None and cancel_event.is_set():
                        raise PipelineCancelledError(
                            "Pipeline execution was cancelled before output publication."
                        )

                    if (
                        worker_out.output_representation_version
                        != TRANSFORMED_REPRESENTATION_VERSION
                    ):
                        raise PipelineIntegrityFailedError(
                            "Pipeline output representation_version disagreed with "
                            "transformed contract."
                        )
                    if (
                        worker_out.output_schema_fingerprint
                        != predicted_output_schema.schema_fingerprint()
                    ):
                        raise PipelineIntegrityFailedError(
                            "Pipeline output schema fingerprint disagreed with predicted schema."
                        )
                    if worker_out.output_byte_size > p_policy.max_output_parquet_bytes:
                        raise PayloadTooLargeError(
                            "Processed pipeline output Parquet exceeds configured byte limit."
                        )

                    staged_out_check = verify_file_integrity(
                        config.layout.root,
                        workspace.output_parquet_rel,
                        expected_sha256=worker_out.output_sha256_hex,
                        expected_byte_size=worker_out.output_byte_size,
                    )
                    if staged_out_check.status != IntegrityStatus.VALID:
                        raise PipelineIntegrityFailedError(
                            "Pipeline worker output failed pre-publication staged verification.",
                            context={"status": str(staged_out_check.status)},
                        )

                    output_artifact_id = ArtifactId(f"art_{uuid4().hex[:24]}")
                    sidecar_entries: list[tuple[ArtifactId, str, str, int]] = []
                    sidecar_meta: list[tuple[int, str, ArtifactId, str, int]] = []
                    for sc in worker_out.sidecar_lineages:
                        sc_art_id = ArtifactId(f"art_{uuid4().hex[:24]}")
                        sc_step_idx = int(sc["step_index"])
                        sc_step_id = str(sc["step_id"])
                        sc_staged = str(sc["staged_relpath"])
                        sc_sha = str(sc["sha256_hex"])
                        sc_size = int(sc["byte_size"])
                        sc_staged_rel = f"{workspace.staging_dir_rel.as_posix()}/{sc_staged}"
                        sc_check = verify_file_integrity(
                            config.layout.root,
                            sc_staged_rel,
                            expected_sha256=sc_sha,
                            expected_byte_size=sc_size,
                        )
                        if sc_check.status != IntegrityStatus.VALID:
                            raise PipelineIntegrityFailedError(
                                "Pipeline worker sidecar output failed pre-publication staged "
                                "verification.",
                                context={
                                    "step_index": sc_step_idx,
                                    "status": str(sc_check.status),
                                },
                            )
                        sidecar_entries.append((sc_art_id, sc_staged, sc_sha, sc_size))
                        sidecar_meta.append((sc_step_idx, sc_step_id, sc_art_id, sc_sha, sc_size))

                    out_rel, sidecar_rels = workspace.write_ownership_manifest(
                        dataset_id=ds.id,
                        output_artifact_id=output_artifact_id,
                        output_sha256_hex=worker_out.output_sha256_hex,
                        output_byte_size=worker_out.output_byte_size,
                        sidecar_entries=sidecar_entries,
                    )
                    if callable(fault_hook):
                        fault_hook("after_worker_before_publish")

                    workspace.publish_outputs(fault_hook=fault_hook)
                    if callable(fault_hook):
                        fault_hook("after_publication_before_cleanup")

                    out_verify = verify_file_integrity(
                        config.layout.root,
                        out_rel,
                        expected_sha256=worker_out.output_sha256_hex,
                        expected_byte_size=worker_out.output_byte_size,
                    )
                    if out_verify.status != IntegrityStatus.VALID:
                        raise PipelineIntegrityFailedError(
                            "Published pipeline output failed integrity verification.",
                            context={"status": str(out_verify.status)},
                        )

                    sidecar_receipts: list[PipelineStepLineageArtifactReceipt] = []
                    sidecar_rel_by_step: dict[int, str] = {}
                    for (sc_idx, sc_id, sc_art_id, sc_sha, sc_size), final_rel in zip(
                        sidecar_meta, sidecar_rels, strict=True
                    ):
                        sc_verify = verify_file_integrity(
                            config.layout.root,
                            final_rel,
                            expected_sha256=sc_sha,
                            expected_byte_size=sc_size,
                        )
                        if sc_verify.status != IntegrityStatus.VALID:
                            raise PipelineIntegrityFailedError(
                                "Published pipeline sidecar lineage failed integrity verification.",
                                context={"step_index": sc_idx, "status": str(sc_verify.status)},
                            )
                        rel_posix = final_rel.as_posix()
                        sidecar_rel_by_step[sc_idx] = rel_posix
                        sidecar_receipts.append(
                            PipelineStepLineageArtifactReceipt(
                                step_index=sc_idx,
                                step_id=sc_id,
                                artifact_id=sc_art_id,
                                relative_path=rel_posix,
                                sha256_hex=sc_sha,
                                byte_size=sc_size,
                            )
                        )

                    provenance = _reconstruct_worker_provenance(
                        worker_out.provenance,
                        pipeline_version=pipeline_version,
                        input_identity=input_identity,
                        expected_output_schema=predicted_output_schema,
                        sidecar_rel_by_step=sidecar_rel_by_step,
                    )

                    output_artifacts = [
                        PipelineOutputArtifactInput(
                            artifact_id=output_artifact_id,
                            relative_path=out_rel.as_posix(),
                            sha256_hex=worker_out.output_sha256_hex,
                            byte_size=worker_out.output_byte_size,
                        ),
                        *(
                            PipelineOutputArtifactInput(
                                artifact_id=artifact.artifact_id,
                                relative_path=artifact.relative_path,
                                sha256_hex=artifact.sha256_hex,
                                byte_size=artifact.byte_size,
                            )
                            for artifact in sidecar_receipts
                        ),
                    ]
                    v2_evidence_inputs: list[PipelineExecutionEvidenceInput] = []
                    if (
                        is_v2_contract
                        and recovery_auth_nonce_sha256 is not None
                        and worker_out.evidence_files
                    ):
                        v2_evidence_inputs.extend(
                            _stage_and_publish_v2_evidence_files(
                                layout_root=config.layout.root,
                                staging_dir_rel=workspace.staging_dir_rel,
                                dataset_id=ds.id,
                                execution_id=exec_id,
                                evidence_files=worker_out.evidence_files,
                            )
                        )
                        v2_evidence_inputs.append(
                            PipelineExecutionEvidenceInput(
                                evidence_id=f"ev_{uuid4().hex[:24]}",
                                artifact_id=output_artifact_id,
                                evidence_role="processed_output",
                                artifact_category=ArtifactCategory.PROCESSED_OUTPUT,
                                relative_path=out_rel.as_posix(),
                                sha256_hex=worker_out.output_sha256_hex,
                                byte_size=worker_out.output_byte_size,
                            )
                        )

                    workspace.preserve_artifact_on_ambiguous_commit = True
                    try:
                        if v2_evidence_inputs and recovery_auth_nonce_sha256 is not None:
                            commit_pipeline_execution_evidence_tx(
                                sf,
                                auth_nonce_sha256=recovery_auth_nonce_sha256,
                                dataset_id=ds.id,
                                execution_id=exec_id,
                                evidence=v2_evidence_inputs,
                                committed_at_utc=clock(),
                                before_commit_hook=fault_hook,
                            )
                            if sidecar_receipts:
                                commit_pipeline_output_artifacts_tx(
                                    sf,
                                    dataset_id=ds.id,
                                    execution_id=exec_id,
                                    artifacts=[
                                        PipelineOutputArtifactInput(
                                            artifact_id=artifact.artifact_id,
                                            relative_path=artifact.relative_path,
                                            sha256_hex=artifact.sha256_hex,
                                            byte_size=artifact.byte_size,
                                        )
                                        for artifact in sidecar_receipts
                                    ],
                                    committed_at_utc=clock(),
                                    before_commit_hook=None,
                                )
                        else:
                            commit_pipeline_output_artifacts_tx(
                                sf,
                                dataset_id=ds.id,
                                execution_id=exec_id,
                                artifacts=output_artifacts,
                                committed_at_utc=clock(),
                                before_commit_hook=fault_hook,
                            )
                    except Exception as commit_exc:
                        assessment = (
                            assess_pipeline_execution_evidence_tx(
                                sf,
                                auth_nonce_sha256=recovery_auth_nonce_sha256,
                                dataset_id=ds.id,
                                execution_id=exec_id,
                                evidence=v2_evidence_inputs,
                            )
                            if v2_evidence_inputs and recovery_auth_nonce_sha256 is not None
                            else inspect_ambiguous_pipeline_artifact_commit_tx(
                                sf,
                                dataset_id=ds.id,
                                execution_id=exec_id,
                                artifacts=output_artifacts,
                            )
                        )
                        if assessment.outcome == "committed":
                            workspace.sqlite_committed = True
                            if recovery_auth_nonce_sha256 is not None:
                                workspace.write_pipeline_recovery_marker(
                                    auth_nonce_sha256=recovery_auth_nonce_sha256,
                                    dataset_id=ds.id,
                                    artifacts=output_artifacts,
                                )
                        elif assessment.outcome == "uncommitted":
                            workspace.preserve_artifact_on_ambiguous_commit = False
                            workspace.rollback_uncommitted_files()
                            if isinstance(commit_exc, LighthouseError):
                                raise
                            raise ServiceUnavailableError(
                                "Pipeline artifact registration failed cleanly; published "
                                "outputs were rolled back.",
                                internal_detail=type(commit_exc).__name__,
                            ) from commit_exc
                        else:
                            raise ServiceUnavailableError(
                                "Pipeline artifact registration outcome is ambiguous; published "
                                "outputs and recovery evidence were preserved.",
                                internal_detail=type(commit_exc).__name__,
                            ) from commit_exc
                    else:
                        workspace.sqlite_committed = True
                        if recovery_auth_nonce_sha256 is not None:
                            workspace.write_pipeline_recovery_marker(
                                auth_nonce_sha256=recovery_auth_nonce_sha256,
                                dataset_id=ds.id,
                                artifacts=output_artifacts,
                            )

                    if callable(fault_hook):
                        fault_hook("after_artifact_registration_before_cleanup")
                    workspace.cleanup_after_commit()

                    return PipelineExecutionReceipt(
                        execution_id=exec_id,
                        pipeline_id=pipeline_version.pipeline_id,
                        version_id=pipeline_version.version_id,
                        version_number=pipeline_version.version_number,
                        definition_fingerprint=pipeline_version.definition_fingerprint(),
                        dataset_id=ds.id,
                        source_snapshot_id=snap.id,
                        materialization_id=mat.id,
                        output_artifact_id=output_artifact_id,
                        output_relative_path=out_rel.as_posix(),
                        output_sha256_hex=worker_out.output_sha256_hex,
                        output_byte_size=worker_out.output_byte_size,
                        output_representation_version=worker_out.output_representation_version,
                        output_schema_fingerprint=worker_out.output_schema_fingerprint,
                        sidecar_lineage_artifacts=tuple(sidecar_receipts),
                        provenance=provenance,
                        integrity_verified=True,
                        completed_at_utc=clock(),
                        sampled_peak_rss_bytes=worker_out.sampled_peak_rss_bytes,
                        duration_ms=worker_out.duration_ms,
                        quality_contract_result=quality_contract_result,
                    )
                except LighthouseError:
                    workspace.rollback_uncommitted_files()
                    raise
                except Exception as exc:
                    workspace.rollback_uncommitted_files()
                    raise ServiceUnavailableError(
                        "Pipeline execution failed unexpectedly.",
                        internal_detail=type(exc).__name__,
                    ) from exc
    except IngestionBusyError as exc:
        raise PipelineBusyError(
            "Another workspace operation is in progress; retry pipeline execution shortly.",
            context={"stage": "pipeline_execution"},
        ) from exc


async def execute_pipeline_async(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    pipeline_version: PipelineVersionDefinition,
    materialization_id: MaterializationId,
    cancel_event: threading.Event | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Callable[[str], None] | None = None,
    now_utc_fn: Callable[[], dt.datetime] | None = None,
) -> PipelineExecutionReceipt:
    """Async wrapper delegating isolated pipeline execution cleanly off the event loop."""
    return await asyncio.to_thread(
        execute_pipeline_sync,
        config,
        session_factory,
        pipeline_version=pipeline_version,
        materialization_id=materialization_id,
        cancel_event=cancel_event,
        worker_module=worker_module,
        fault_hook=fault_hook,
        now_utc_fn=now_utc_fn,
    )
