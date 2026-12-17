"""Production safe transformation planning, manual authorization, execution, and lineage."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from lighthouse_engine.application.datasets import parse_registered_schema_metadata
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.deletion import DeletionOperationStatus
from lighthouse_engine.domain.identifiers import ArtifactId, ExecutionId, MaterializationId
from lighthouse_engine.domain.transformations import (
    CANONICAL_REPRESENTATION_VERSION,
    SAFE_TRANSFORMATION_ENGINE_VERSION,
    TRANSFORMATION_OPERATION_REGISTRY_VERSION,
    TRANSFORMATION_TOKEN_PURPOSE,
    TRANSFORMED_REPRESENTATION_VERSION,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationExecutionIdentity,
    TransformationInputIdentity,
    TransformationLogicalType,
    TransformationOperationDefinition,
    TransformationSchema,
    TransformationSchemaColumn,
    compute_transformation_nonce_sha256,
    compute_transformation_token_sha256,
    get_operation_definition,
    issue_transformation_confirmation_token,
    validate_and_predict_output_schema,
    verify_transformation_confirmation_token,
)
from lighthouse_engine.errors import (
    DeletionInProgressError,
    DeletionRecoveryBlockedError,
    InvalidInputError,
    LighthouseError,
    PayloadTooLargeError,
    ResourceNotFoundError,
    ServiceUnavailableError,
    StateConflictError,
    TransformationBusyError,
    TransformationCancelledError,
    TransformationIntegrityFailedError,
)
from lighthouse_engine.infrastructure.connectors import run_isolated_transformation_worker
from lighthouse_engine.infrastructure.database import (
    ArtifactRecord,
    ConnectorMaterializationRecord,
    DatasetRecord,
    DbSessionFactory,
    SourceSnapshotRecord,
    TransformationExecutionRecord,
    authorize_or_reuse_transformation_tx,
    commit_transformation_success_tx,
    get_active_deletion_for_dataset_tx,
    get_transformation_execution_tx,
    has_recovery_blocked_deletion_tx,
    inspect_ambiguous_transformation_commit_tx,
    list_transformation_executions_tx,
    lookup_succeeded_transformation_by_logical_id_tx,
    mark_transformation_failed_tx,
    validate_persisted_transformation_integrity,
)
from lighthouse_engine.infrastructure.storage.artifacts import resolve_contained_path
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    StagedTransformationWorkspace,
    WorkspaceIngestionLock,
    _resolve_verified_canonical_metadata,
    open_verified_canonical_artifact,
)
from lighthouse_engine.infrastructure.storage.integrity import (
    IntegrityStatus,
    verify_file_integrity,
)
from lighthouse_engine.infrastructure.transformations import read_verified_sidecar_lineage_page


def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _require_session_factory(session_factory: DbSessionFactory | None) -> DbSessionFactory:
    if session_factory is None:
        raise ServiceUnavailableError(
            "Metadata database is unavailable.",
            context={"component": "database"},
        )
    return session_factory


@dataclass(frozen=True, slots=True)
class _ValidatedTransformationPlanContext:
    materialization: ConnectorMaterializationRecord
    dataset: DatasetRecord
    source_snapshot: SourceSnapshotRecord
    input_artifact: ArtifactRecord
    input_schema: TransformationSchema
    output_schema: TransformationSchema
    configuration: TransformationConfiguration
    operation_definition: TransformationOperationDefinition
    input_identity: TransformationInputIdentity
    logical_execution_id: str


@dataclass(frozen=True, slots=True)
class TransformationPlanResult:
    """Verified non-mutating preview of input compatibility, predicted schema, and reuse state."""

    dataset_id: str
    source_snapshot_id: str
    materialization_id: str
    input_artifact_id: str
    input_artifact_sha256: str
    input_representation_version: str
    input_schema_fingerprint: str
    input_schema: dict[str, Any]
    output_representation_version: str
    output_schema_fingerprint: str
    output_schema: dict[str, Any]
    operation: str
    operation_version: str
    registry_version: str
    algorithm_version: str
    configuration_fingerprint: str
    logical_execution_id: str
    row_count: int
    input_column_count: int
    output_column_count: int
    preserves_rows: bool
    preserves_column_values: bool
    reusable_execution_id: str | None
    reusable_output_artifact_id: str | None
    planned_at_utc: dt.datetime


@dataclass(frozen=True, slots=True)
class TransformationAuthorizationGrant:
    """Server-issued signed manual authorization bound to one exact transformation target."""

    confirmation_token: str
    token_version: int
    purpose: str
    dataset_id: str
    materialization_id: str
    input_artifact_id: str
    input_artifact_sha256: str
    input_schema_fingerprint: str
    configuration_fingerprint: str
    execution_identity_fingerprint: str
    operation: str
    operation_version: str
    registry_version: str
    algorithm_version: str
    explicit_confirmation: bool
    issued_at_utc: dt.datetime
    expires_at_utc: dt.datetime
    ttl_seconds: int


@dataclass(frozen=True, slots=True)
class TransformationExecutionReceipt:
    """Completed immutable transformation metadata, output artifact refs, and accounting."""

    record: TransformationExecutionRecord
    reused: bool
    output_artifact: ArtifactRecord | None
    lineage_artifact: ArtifactRecord | None
    integrity_verified: bool
    sampled_peak_rss_bytes: int | None = None
    duration_ms: float | None = None


@dataclass(frozen=True, slots=True)
class TransformationHistoryPage:
    """Bounded paginated transformation history for one materialization."""

    items: tuple[TransformationExecutionRecord, ...]
    next_cursor: str | None


@dataclass(frozen=True, slots=True)
class TransformationLineagePage:
    """Bounded verified row-lineage slice for one succeeded transformation execution."""

    record: TransformationExecutionRecord
    lineage_strategy: str
    parent_row_count: int
    retained_row_count: int
    removed_row_count: int
    items: list[dict[str, Any]]
    limit: int
    offset: int
    total_count: int
    unfiltered_total_count: int
    has_more: bool
    next_offset: int | None
    response_budget_limited: bool


def _assert_dataset_not_blocked_by_deletion(
    sf: DbSessionFactory,
    dataset_id: Any,
) -> None:
    if has_recovery_blocked_deletion_tx(sf):
        raise DeletionRecoveryBlockedError(
            "An unresolved deletion recovery operation blocks transformations."
        )
    active_del = get_active_deletion_for_dataset_tx(sf, dataset_id)
    if active_del is not None:
        if active_del.status == DeletionOperationStatus.RECOVERY_BLOCKED:
            raise DeletionRecoveryBlockedError(
                "An unresolved deletion recovery operation blocks transformations."
            )
        raise DeletionInProgressError(
            "Dataset is currently undergoing deletion and cannot be transformed.",
            context={"status": str(active_del.status)},
        )


def _verify_succeeded_outputs_on_disk(
    config: AppConfig,
    *,
    record: TransformationExecutionRecord,
    input_artifact: ArtifactRecord | None,
    output_artifact: ArtifactRecord | None,
    lineage_artifact: ArtifactRecord | None,
) -> None:
    validate_persisted_transformation_integrity(
        record,
        input_artifact=input_artifact,
        output_artifact=output_artifact,
        lineage_artifact=lineage_artifact,
    )
    if record.status != "succeeded":
        return

    assert input_artifact is not None
    assert output_artifact is not None

    in_res = verify_file_integrity(
        config.layout.root,
        input_artifact.relative_path,
        expected_sha256=input_artifact.sha256_hex,
        expected_byte_size=input_artifact.byte_size,
    )
    if in_res.status != IntegrityStatus.VALID:
        raise TransformationIntegrityFailedError(
            "Canonical input Parquet file is missing or failed integrity verification.",
            context={"entity_type": "artifact", "status": str(in_res.status)},
        )

    out_res = verify_file_integrity(
        config.layout.root,
        output_artifact.relative_path,
        expected_sha256=output_artifact.sha256_hex,
        expected_byte_size=output_artifact.byte_size,
    )
    if out_res.status != IntegrityStatus.VALID:
        raise TransformationIntegrityFailedError(
            "Processed output Parquet artifact is missing or failed integrity verification.",
            context={"entity_type": "artifact", "status": str(out_res.status)},
        )

    if record.lineage_strategy == "bounded_sidecar_artifact":
        assert lineage_artifact is not None
        lin_res = verify_file_integrity(
            config.layout.root,
            lineage_artifact.relative_path,
            expected_sha256=lineage_artifact.sha256_hex,
            expected_byte_size=lineage_artifact.byte_size,
        )
        if lin_res.status != IntegrityStatus.VALID:
            raise TransformationIntegrityFailedError(
                "Sidecar lineage Parquet artifact is missing or failed integrity verification.",
                context={"entity_type": "artifact", "status": str(lin_res.status)},
            )


def _build_validated_plan_context(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
    raw_config: Mapping[str, Any],
) -> _ValidatedTransformationPlanContext:
    sf = _require_session_factory(session_factory)
    tx_policy = config.transformation_policy
    configuration = TransformationConfiguration.from_mapping(raw_config)
    op_defn = get_operation_definition(configuration.operation)

    mat, ds, snap, derived_art = _resolve_verified_canonical_metadata(
        sf,
        materialization_id=materialization_id,
    )
    _assert_dataset_not_blocked_by_deletion(sf, ds.id)

    if mat.canonical_version != CANONICAL_REPRESENTATION_VERSION:
        raise StateConflictError(
            "Standalone transformation execution is restricted to succeeded canonical_v1 inputs.",
            context={"entity_type": "materialization"},
        )

    if (
        mat.row_count > tx_policy.max_rows
        or mat.column_count > tx_policy.max_columns
        or mat.row_count * mat.column_count > tx_policy.max_cells
    ):
        raise PayloadTooLargeError(
            "Canonical dataset exceeds configured transformation row, column, or cell limits.",
            context={"max_rows": tx_policy.max_rows, "max_columns": tx_policy.max_columns},
        )

    reg_schema = parse_registered_schema_metadata(mat, max_columns=tx_policy.max_columns)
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
    output_schema = validate_and_predict_output_schema(configuration, input_schema)

    # Enforce Level 2 verified input SHA-256 before planning/authorizing/executing.
    with open_verified_canonical_artifact(config, sf, materialization_id=materialization_id):
        pass

    input_identity = TransformationInputIdentity(
        dataset_id=ds.id,
        input_artifact_id=derived_art.id,
        input_artifact_sha256=derived_art.sha256_hex,
        input_representation_version=CANONICAL_REPRESENTATION_VERSION,
        input_schema_fingerprint=input_schema.schema_fingerprint(),
        source_snapshot_id=snap.id,
        source_materialization_id=mat.id,
    )
    exec_identity = TransformationExecutionIdentity.for_input_and_config(
        input_identity=input_identity,
        configuration=configuration,
    )
    return _ValidatedTransformationPlanContext(
        materialization=mat,
        dataset=ds,
        source_snapshot=snap,
        input_artifact=derived_art,
        input_schema=input_schema,
        output_schema=output_schema,
        configuration=configuration,
        operation_definition=op_defn,
        input_identity=input_identity,
        logical_execution_id=exec_identity.fingerprint(),
    )


def plan_transformation_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
    raw_config: Mapping[str, Any],
    now_utc_fn: Callable[[], dt.datetime] | None = None,
) -> TransformationPlanResult:
    """Validate operation config, input compatibility, Level 2 input integrity, & predict schema."""
    sf = _require_session_factory(session_factory)
    ctx = _build_validated_plan_context(
        config,
        sf,
        materialization_id=materialization_id,
        raw_config=raw_config,
    )
    existing = lookup_succeeded_transformation_by_logical_id_tx(sf, ctx.logical_execution_id)
    reusable_exec_id: str | None = None
    reusable_out_art_id: str | None = None
    if existing is not None:
        rec, in_art, out_art, lin_art = existing
        _verify_succeeded_outputs_on_disk(
            config,
            record=rec,
            input_artifact=in_art,
            output_artifact=out_art,
            lineage_artifact=lin_art,
        )
        reusable_exec_id = str(rec.id)
        reusable_out_art_id = str(rec.output_artifact_id) if rec.output_artifact_id else None

    return TransformationPlanResult(
        dataset_id=str(ctx.dataset.id),
        source_snapshot_id=str(ctx.source_snapshot.id),
        materialization_id=str(ctx.materialization.id),
        input_artifact_id=str(ctx.input_artifact.id),
        input_artifact_sha256=ctx.input_artifact.sha256_hex,
        input_representation_version=CANONICAL_REPRESENTATION_VERSION,
        input_schema_fingerprint=ctx.input_schema.schema_fingerprint(),
        input_schema=ctx.input_schema.to_canonical_dict(),
        output_representation_version=TRANSFORMED_REPRESENTATION_VERSION,
        output_schema_fingerprint=ctx.output_schema.schema_fingerprint(),
        output_schema=ctx.output_schema.to_canonical_dict(),
        operation=str(ctx.configuration.operation),
        operation_version=ctx.configuration.operation_version,
        registry_version=ctx.configuration.registry_version,
        algorithm_version=ctx.configuration.engine_version,
        configuration_fingerprint=ctx.configuration.config_fingerprint(),
        logical_execution_id=ctx.logical_execution_id,
        row_count=ctx.materialization.row_count,
        input_column_count=len(ctx.input_schema.columns),
        output_column_count=len(ctx.output_schema.columns),
        preserves_rows=not ctx.operation_definition.changes_row_count,
        preserves_column_values=not ctx.operation_definition.changes_values,
        reusable_execution_id=reusable_exec_id,
        reusable_output_artifact_id=reusable_out_art_id,
        planned_at_utc=(now_utc_fn or _utc_now)(),
    )


def authorize_transformation_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
    raw_config: Mapping[str, Any],
    explicit_confirmation: bool,
    signing_secret: bytes,
    wall_clock: Callable[[], float] | None = None,
) -> tuple[TransformationPlanResult, TransformationAuthorizationGrant]:
    """Issue a signed HMAC-SHA256 confirmation token bound to one verified plan."""
    if explicit_confirmation is not True:
        raise InvalidInputError(
            "Explicit manual confirmation is required to authorize a transformation.",
            context={"field": "explicit_confirmation"},
        )
    sf = _require_session_factory(session_factory)
    ctx = _build_validated_plan_context(
        config,
        sf,
        materialization_id=materialization_id,
        raw_config=raw_config,
    )
    tx_policy = config.transformation_policy
    token, claims = issue_transformation_confirmation_token(
        signing_secret=signing_secret,
        materialization_id=ctx.materialization.id,
        input_identity=ctx.input_identity,
        configuration=ctx.configuration,
        explicit_confirmation=explicit_confirmation,
        ttl_seconds=tx_policy.authorization_ttl_seconds,
        token_version=tx_policy.token_version,
        clock=wall_clock,
    )
    plan = plan_transformation_sync(
        config,
        sf,
        materialization_id=materialization_id,
        raw_config=raw_config,
    )
    grant = TransformationAuthorizationGrant(
        confirmation_token=token,
        token_version=claims.token_version,
        purpose=TRANSFORMATION_TOKEN_PURPOSE,
        dataset_id=claims.dataset_id,
        materialization_id=claims.materialization_id,
        input_artifact_id=claims.input_artifact_id,
        input_artifact_sha256=claims.input_artifact_sha256,
        input_schema_fingerprint=claims.input_schema_fingerprint,
        configuration_fingerprint=claims.configuration_fingerprint,
        execution_identity_fingerprint=claims.execution_identity_fingerprint,
        operation=claims.operation,
        operation_version=claims.operation_version,
        registry_version=claims.registry_version,
        algorithm_version=claims.engine_version,
        explicit_confirmation=True,
        issued_at_utc=dt.datetime.fromtimestamp(claims.issued_at_epoch, tz=dt.UTC),
        expires_at_utc=dt.datetime.fromtimestamp(claims.expires_at_epoch, tz=dt.UTC),
        ttl_seconds=tx_policy.authorization_ttl_seconds,
    )
    return plan, grant


def _sanitized_error_detail_json(exc: LighthouseError) -> str:
    detail: dict[str, Any] = {
        "code": str(exc.code),
        "message": exc.public_message,
    }
    if isinstance(exc.context, dict):
        reason = exc.context.get("reason")
        if isinstance(reason, str):
            detail["reason"] = reason
    return json.dumps(detail, sort_keys=True, separators=(",", ":"))


def _worker_ipc_config_dict(cfg: TransformationConfiguration) -> dict[str, Any]:
    return {
        "config_version": cfg.config_version,
        "operation": str(cfg.operation),
        "parameters": cfg.parameters.to_canonical_dict(),
    }


def _worker_policy_dict(config: AppConfig) -> dict[str, Any]:
    p = config.transformation_policy
    return {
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


def execute_transformation_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
    raw_config: Mapping[str, Any],
    confirmation_token: str,
    explicit_confirmation: bool,
    signing_secret: bytes,
    cancel_event: threading.Event | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Callable[[str], None] | None = None,
    wall_clock: Callable[[], float] | None = None,
    now_utc_fn: Callable[[], dt.datetime] | None = None,
) -> TransformationExecutionReceipt:
    """Execute one manually authorized safe transformation inside supervised worker + stage."""
    if explicit_confirmation is not True:
        raise InvalidInputError(
            "Explicit manual confirmation is required before executing a transformation.",
            context={"field": "explicit_confirmation"},
        )
    sf = _require_session_factory(session_factory)
    clock = now_utc_fn or _utc_now
    exec_id = ExecutionId(f"tx_{uuid4().hex[:24]}")
    tx_policy = config.transformation_policy

    try:
        with WorkspaceIngestionLock(
            config.layout,
            operation_id=exec_id.value,
            conflict_on_same_key=False,
        ):
            ctx = _build_validated_plan_context(
                config,
                sf,
                materialization_id=materialization_id,
                raw_config=raw_config,
            )
            claims = verify_transformation_confirmation_token(
                confirmation_token,
                signing_secret=signing_secret,
                expected_materialization_id=ctx.materialization.id,
                expected_input_identity=ctx.input_identity,
                expected_configuration=ctx.configuration,
                expected_token_version=tx_policy.token_version,
                max_token_length=tx_policy.max_confirmation_token_length,
                clock=wall_clock,
            )

            nonce_sha = compute_transformation_nonce_sha256(claims.nonce)
            token_sha = compute_transformation_token_sha256(confirmation_token)
            cfg_json_str = ctx.configuration.canonical_bytes().decode("utf-8")

            record, started_new, reused = authorize_or_reuse_transformation_tx(
                sf,
                execution_id=exec_id,
                logical_execution_id=ctx.logical_execution_id,
                dataset_id=ctx.dataset.id,
                source_snapshot_id=ctx.source_snapshot.id,
                materialization_id=ctx.materialization.id,
                input_artifact_id=ctx.input_artifact.id,
                input_artifact_sha256=ctx.input_artifact.sha256_hex,
                input_representation_version=CANONICAL_REPRESENTATION_VERSION,
                input_schema_fingerprint=ctx.input_schema.schema_fingerprint(),
                operation=str(ctx.configuration.operation),
                operation_version=ctx.configuration.operation_version,
                registry_version=TRANSFORMATION_OPERATION_REGISTRY_VERSION,
                algorithm_version=SAFE_TRANSFORMATION_ENGINE_VERSION,
                configuration_fingerprint=ctx.configuration.config_fingerprint(),
                configuration_json=cfg_json_str,
                auth_nonce_sha256=nonce_sha,
                auth_token_sha256=token_sha,
                now_utc=clock(),
            )

            if reused and not started_new:
                loaded = get_transformation_execution_tx(sf, record.id)
                if loaded is None:
                    raise TransformationIntegrityFailedError(
                        "Reused transformation execution metadata could not be reloaded."
                    )
                loaded_rec, in_art, out_art, lin_art = loaded
                _verify_succeeded_outputs_on_disk(
                    config,
                    record=loaded_rec,
                    input_artifact=in_art,
                    output_artifact=out_art,
                    lineage_artifact=lin_art,
                )
                return TransformationExecutionReceipt(
                    record=loaded_rec,
                    reused=True,
                    output_artifact=out_art,
                    lineage_artifact=lin_art,
                    integrity_verified=True,
                )

            with StagedTransformationWorkspace(
                config.layout,
                execution_id=exec_id,
                policy=config.ingestion_policy,
            ) as workspace:
                try:
                    staged_in_parquet = workspace.prepare_verified_input(
                        derived_artifact_relpath=ctx.input_artifact.relative_path,
                        expected_sha256=ctx.input_artifact.sha256_hex,
                        expected_byte_size=ctx.input_artifact.byte_size,
                    )
                    if callable(fault_hook):
                        fault_hook("after_input_staged")

                    assert workspace.staging_dir_abs is not None
                    assert workspace.output_parquet_abs is not None
                    assert workspace.lineage_parquet_abs is not None

                    worker_out = run_isolated_transformation_worker(
                        parquet_path=staged_in_parquet,
                        staging_dir=workspace.staging_dir_abs,
                        output_parquet_path=workspace.output_parquet_abs,
                        lineage_parquet_path=workspace.lineage_parquet_abs,
                        input_schema=ctx.input_schema.to_canonical_dict(),
                        configuration=_worker_ipc_config_dict(ctx.configuration),
                        input_identity={
                            "dataset_id": str(ctx.dataset.id),
                            "input_artifact_id": str(ctx.input_artifact.id),
                            "input_artifact_sha256": ctx.input_artifact.sha256_hex,
                            "input_representation_version": CANONICAL_REPRESENTATION_VERSION,
                            "input_schema_fingerprint": ctx.input_schema.schema_fingerprint(),
                            "source_snapshot_id": str(ctx.source_snapshot.id),
                            "source_materialization_id": str(ctx.materialization.id),
                        },
                        explicit_confirmation=True,
                        transformation_policy=_worker_policy_dict(config),
                        cancel_event=cancel_event,
                        worker_module=worker_module,
                        fault_hook=fault_hook,
                    )
                    if cancel_event is not None and cancel_event.is_set():
                        raise TransformationCancelledError(
                            "Transformation cancelled before output publication."
                        )

                    if (
                        worker_out.output_representation_version
                        != TRANSFORMED_REPRESENTATION_VERSION
                    ):
                        raise TransformationIntegrityFailedError(
                            "Worker output representation_version disagreed with contract."
                        )
                    if (
                        worker_out.output_schema_fingerprint
                        != ctx.output_schema.schema_fingerprint()
                    ):
                        raise TransformationIntegrityFailedError(
                            "Worker output schema fingerprint disagreed with predicted schema."
                        )
                    if worker_out.output_byte_size > tx_policy.max_output_parquet_bytes:
                        raise PayloadTooLargeError(
                            "Processed output Parquet exceeds configured byte limit."
                        )

                    output_artifact_id = ArtifactId(f"art_{uuid4().hex[:24]}")
                    lineage_artifact_id = (
                        ArtifactId(f"art_{uuid4().hex[:24]}")
                        if worker_out.lineage_strategy == "bounded_sidecar_artifact"
                        else None
                    )

                    out_rel, lin_rel = workspace.write_ownership_manifest(
                        dataset_id=ctx.dataset.id,
                        output_artifact_id=output_artifact_id,
                        output_sha256_hex=worker_out.output_sha256_hex,
                        output_byte_size=worker_out.output_byte_size,
                        lineage_artifact_id=lineage_artifact_id,
                        lineage_sha256_hex=worker_out.lineage_sha256_hex,
                        lineage_byte_size=worker_out.lineage_byte_size,
                    )
                    if callable(fault_hook):
                        fault_hook("after_worker_before_publish")

                    workspace.publish_outputs(fault_hook=fault_hook)
                    if callable(fault_hook):
                        fault_hook("after_publication_before_commit")

                    out_schema_json = json.dumps(
                        worker_out.output_schema,
                        sort_keys=True,
                        separators=(",", ":"),
                    )
                    lin_json_str = (
                        json.dumps(
                            worker_out.lineage_payload,
                            sort_keys=True,
                            separators=(",", ":"),
                        )
                        if worker_out.lineage_payload is not None
                        else None
                    )
                    disp = worker_out.disposition
                    in_rows = int(disp["input_row_count"] or 0)
                    out_rows = int(disp["output_row_count"] or 0)
                    ret_rows = int(disp["retained_row_count"] or 0)
                    rem_rows = int(disp["removed_row_count"] or 0)
                    quar_rows = int(disp["quarantined_row_count"] or 0)

                    workspace.preserve_artifact_on_ambiguous_commit = True
                    committed_rec: TransformationExecutionRecord | None = None
                    try:
                        committed_rec = commit_transformation_success_tx(
                            sf,
                            execution_id=exec_id,
                            dataset_id=ctx.dataset.id,
                            output_artifact_id=output_artifact_id,
                            output_relative_path=out_rel.as_posix(),
                            output_sha256_hex=worker_out.output_sha256_hex,
                            output_byte_size=worker_out.output_byte_size,
                            output_representation_version=worker_out.output_representation_version,
                            output_schema_fingerprint=worker_out.output_schema_fingerprint,
                            output_schema_json=out_schema_json,
                            lineage_artifact_id=lineage_artifact_id,
                            lineage_relative_path=(
                                lin_rel.as_posix() if lin_rel is not None else None
                            ),
                            lineage_sha256_hex=worker_out.lineage_sha256_hex,
                            lineage_byte_size=worker_out.lineage_byte_size,
                            lineage_strategy=worker_out.lineage_strategy,
                            lineage_json=lin_json_str,
                            input_row_count=in_rows,
                            output_row_count=out_rows,
                            retained_row_count=ret_rows,
                            removed_row_count=rem_rows,
                            quarantined_row_count=quar_rows,
                            affected_row_count=disp.get("affected_row_count"),
                            changed_cell_count=disp.get("changed_cell_count"),
                            changed_column_count=disp.get("changed_column_count"),
                            completed_at_utc=clock(),
                            before_commit_hook=fault_hook,
                        )
                        workspace.sqlite_committed = True
                    except Exception as commit_exc:
                        assessment = inspect_ambiguous_transformation_commit_tx(
                            sf,
                            execution_id=exec_id,
                            output_artifact_id=output_artifact_id,
                        )
                        if assessment.outcome == "committed" and assessment.execution is not None:
                            committed_rec = assessment.execution
                            workspace.sqlite_committed = True
                        elif assessment.outcome == "uncommitted":
                            workspace.preserve_artifact_on_ambiguous_commit = False
                            workspace.rollback_uncommitted_files()
                            if isinstance(commit_exc, LighthouseError):
                                mark_transformation_failed_tx(
                                    sf,
                                    execution_id=exec_id,
                                    error_code=str(commit_exc.code),
                                    error_detail_json=_sanitized_error_detail_json(commit_exc),
                                    completed_at_utc=clock(),
                                )
                                raise
                            mark_transformation_failed_tx(
                                sf,
                                execution_id=exec_id,
                                error_code="COMMIT_FAILED",
                                error_detail_json=None,
                                completed_at_utc=clock(),
                            )
                            raise ServiceUnavailableError(
                                "Transformation metadata commit failed cleanly; uncommitted "
                                "outputs rolled back.",
                                internal_detail=type(commit_exc).__name__,
                            ) from commit_exc
                        else:
                            raise ServiceUnavailableError(
                                "Transformation commit outcome was ambiguous; committed "
                                "artifacts preserved.",
                                internal_detail=type(commit_exc).__name__,
                            ) from commit_exc

                    if callable(fault_hook):
                        fault_hook("after_commit_before_cleanup")
                    workspace.cleanup_after_commit()

                    assert committed_rec is not None
                    loaded = get_transformation_execution_tx(sf, committed_rec.id)
                    if loaded is None:
                        raise TransformationIntegrityFailedError(
                            "Committed transformation execution could not be reloaded."
                        )
                    loaded_rec, _, out_art, lin_art = loaded
                    return TransformationExecutionReceipt(
                        record=loaded_rec,
                        reused=False,
                        output_artifact=out_art,
                        lineage_artifact=lin_art,
                        integrity_verified=True,
                        sampled_peak_rss_bytes=worker_out.sampled_peak_rss_bytes,
                        duration_ms=worker_out.duration_ms,
                    )
                except LighthouseError as exc:
                    if (
                        not workspace.sqlite_committed
                        and not workspace.preserve_artifact_on_ambiguous_commit
                    ):
                        workspace.rollback_uncommitted_files()
                        try:
                            mark_transformation_failed_tx(
                                sf,
                                execution_id=exec_id,
                                error_code=str(exc.code),
                                error_detail_json=_sanitized_error_detail_json(exc),
                                completed_at_utc=clock(),
                            )
                        except Exception:  # noqa: BLE001
                            pass
                    raise
                except Exception as exc:
                    if (
                        not workspace.sqlite_committed
                        and not workspace.preserve_artifact_on_ambiguous_commit
                    ):
                        workspace.rollback_uncommitted_files()
                        try:
                            mark_transformation_failed_tx(
                                sf,
                                execution_id=exec_id,
                                error_code="WORKER_FAILED",
                                error_detail_json=None,
                                completed_at_utc=clock(),
                            )
                        except Exception:  # noqa: BLE001
                            pass
                    raise ServiceUnavailableError(
                        "Transformation execution failed unexpectedly.",
                        internal_detail=type(exc).__name__,
                    ) from exc
    except Exception as exc:
        from lighthouse_engine.errors import IngestionBusyError

        if isinstance(exc, IngestionBusyError):
            raise TransformationBusyError(
                "Another workspace operation is in progress; retry transformation shortly.",
                context={"stage": "transformation_execution"},
            ) from exc
        raise


def list_transformation_history_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
    limit: int | None = None,
    cursor_created_at: dt.datetime | None = None,
    cursor_id: str | None = None,
    status_filter: str | None = None,
) -> TransformationHistoryPage:
    """List keyset-paginated persisted transformation executions for one materialization."""
    sf = _require_session_factory(session_factory)
    tx_policy = config.transformation_policy
    eff_limit = tx_policy.default_history_limit if limit is None else limit
    if isinstance(eff_limit, bool) or not 1 <= eff_limit <= tx_policy.max_history_limit:
        raise InvalidInputError(
            "Transformation history limit is outside the configured range.",
            context={"field": "limit"},
        )
    if status_filter is not None and status_filter not in {"running", "succeeded", "failed"}:
        raise InvalidInputError(
            "Unsupported transformation status filter.",
            context={"field": "status"},
        )
    exists, items, has_more = list_transformation_executions_tx(
        sf,
        materialization_id=materialization_id,
        limit=eff_limit,
        cursor_created_at=cursor_created_at,
        cursor_id=cursor_id,
        status_filter=status_filter,
    )
    if not exists:
        raise ResourceNotFoundError(
            "Requested materialization was not found.",
            context={"entity_type": "materialization"},
        )
    next_cursor: str | None = None
    if has_more and items:
        last = items[-1]
        ts = last.created_at_utc.astimezone(dt.UTC).isoformat().replace("+00:00", "Z")
        next_cursor = f"{ts}|{str(last.id)}"
    return TransformationHistoryPage(items=items, next_cursor=next_cursor)


def get_transformation_detail_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    execution_id: ExecutionId,
) -> TransformationExecutionReceipt:
    """Retrieve one persisted transformation execution and verify succeeded artifacts on disk."""
    sf = _require_session_factory(session_factory)
    loaded = get_transformation_execution_tx(sf, execution_id)
    if loaded is None:
        raise ResourceNotFoundError(
            "Requested transformation execution was not found.",
            context={"entity_type": "transformation_execution"},
        )
    rec, in_art, out_art, lin_art = loaded
    _assert_dataset_not_blocked_by_deletion(sf, rec.dataset_id)
    _verify_succeeded_outputs_on_disk(
        config,
        record=rec,
        input_artifact=in_art,
        output_artifact=out_art,
        lineage_artifact=lin_art,
    )
    return TransformationExecutionReceipt(
        record=rec,
        reused=False,
        output_artifact=out_art,
        lineage_artifact=lin_art,
        integrity_verified=(rec.status == "succeeded"),
    )


def list_transformation_lineage_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    execution_id: ExecutionId,
    limit: int | None = None,
    offset: int = 0,
    role: str | None = None,
) -> TransformationLineagePage:
    """Return bounded, integrity-verified row lineage slice for one succeeded execution."""
    sf = _require_session_factory(session_factory)
    tx_policy = config.transformation_policy
    eff_limit = tx_policy.default_lineage_limit if limit is None else limit
    if isinstance(eff_limit, bool) or not 1 <= eff_limit <= tx_policy.max_lineage_limit:
        raise InvalidInputError(
            "Transformation lineage limit is outside the configured range.",
            context={"field": "limit"},
        )
    if isinstance(offset, bool) or offset < 0:
        raise InvalidInputError(
            "Transformation lineage offset must be non-negative.",
            context={"field": "offset"},
        )
    if role is not None and role not in {"retained", "removed"}:
        raise InvalidInputError(
            "Transformation lineage role filter must be 'retained' or 'removed'.",
            context={"field": "role"},
        )

    detail = get_transformation_detail_sync(config, sf, execution_id=execution_id)
    rec = detail.record
    if rec.status != "succeeded":
        raise StateConflictError(
            "Row lineage is only available for succeeded transformation executions.",
            context={"status": rec.status},
        )

    strat = rec.lineage_strategy or "identity_ordinal_preserving"
    parent_rows = int(rec.input_row_count or 0)
    retained_rows = int(rec.retained_row_count or 0)
    removed_rows = int(rec.removed_row_count or 0)

    if strat == "identity_ordinal_preserving":
        items: list[dict[str, Any]] = []
        total_count = 0
        unfiltered_total = 0
    elif strat == "explicit_survivor_map":
        if not rec.lineage_json:
            raise TransformationIntegrityFailedError(
                "Inline explicit_survivor_map lineage JSON is missing."
            )
        try:
            parsed = json.loads(rec.lineage_json)
        except ValueError as exc:
            raise TransformationIntegrityFailedError("Inline lineage JSON is malformed.") from exc
        if not isinstance(parsed, dict):
            raise TransformationIntegrityFailedError("Inline lineage JSON must be an object.")
        entries: list[dict[str, Any]] = []
        for ord_val in parsed.get("retained_input_ordinals", []):
            iv = int(ord_val)
            entries.append({"input_ordinal": iv, "role": "retained", "survivor_input_ordinal": iv})
        for mapping in parsed.get("mappings", []):
            rem = int(mapping["removed_input_ordinal"])
            surv = int(mapping["survivor_input_ordinal"])
            entries.append(
                {"input_ordinal": rem, "role": "removed", "survivor_input_ordinal": surv}
            )
        entries.sort(key=lambda item: int(item["input_ordinal"]))
        unfiltered_total = len(entries)
        filtered = [item for item in entries if role is None or item["role"] == role]
        total_count = len(filtered)
        items = filtered[offset : offset + eff_limit]
    elif strat == "bounded_sidecar_artifact":
        lin_art = detail.lineage_artifact
        if lin_art is None:
            raise TransformationIntegrityFailedError("Sidecar lineage artifact record is missing.")
        lin_path = resolve_contained_path(config.layout.root, lin_art.relative_path)
        unfiltered_total, total_count, items = read_verified_sidecar_lineage_page(
            lin_path,
            offset=offset,
            limit=eff_limit,
            role_filter=role,
        )
    else:
        raise TransformationIntegrityFailedError(f"Unsupported lineage_strategy: {strat}")

    has_more = offset + len(items) < total_count
    next_offset = offset + len(items) if has_more else None
    return TransformationLineagePage(
        record=rec,
        lineage_strategy=strat,
        parent_row_count=parent_rows,
        retained_row_count=retained_rows,
        removed_row_count=removed_rows,
        items=items,
        limit=eff_limit,
        offset=offset,
        total_count=total_count,
        unfiltered_total_count=unfiltered_total,
        has_more=has_more,
        next_offset=next_offset,
        response_budget_limited=False,
    )


async def execute_transformation_async(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
    raw_config: Mapping[str, Any],
    confirmation_token: str,
    explicit_confirmation: bool,
    signing_secret: bytes,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Callable[[str], None] | None = None,
) -> TransformationExecutionReceipt:
    """Run supervised transformation on a worker thread and cancel cleanly on disconnect."""
    cancel_event = threading.Event()
    worker_done = threading.Event()

    def _run() -> TransformationExecutionReceipt:
        try:
            return execute_transformation_sync(
                config,
                session_factory,
                materialization_id=materialization_id,
                raw_config=raw_config,
                confirmation_token=confirmation_token,
                explicit_confirmation=explicit_confirmation,
                signing_secret=signing_secret,
                cancel_event=cancel_event,
                worker_module=worker_module,
                fault_hook=fault_hook,
            )
        finally:
            worker_done.set()

    try:
        return await asyncio.to_thread(_run)
    except BaseException:
        cancel_event.set()
        while not worker_done.is_set():
            try:
                await asyncio.to_thread(worker_done.wait, 0.25)
            except BaseException:
                worker_done.wait()
        raise
