"""Read-only transformation impact simulation service for Part 3.4.2."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from lighthouse_engine.application.datasets import parse_registered_schema_metadata
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.deletion import DeletionOperationStatus
from lighthouse_engine.domain.identifiers import MaterializationId
from lighthouse_engine.domain.recommendations import (
    IMPACT_PREVIEW_PROTOCOL_VERSION,
    TransformationImpactPreviewResult,
    TransformationImpactStatus,
    TransformationImpactSummary,
)
from lighthouse_engine.domain.transformations import (
    CANONICAL_REPRESENTATION_VERSION,
    TRANSFORMATION_CONFIGURATION_VERSION,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationInputIdentity,
    TransformationLogicalType,
    TransformationOperationId,
    TransformationSchema,
    TransformationSchemaColumn,
    validate_and_predict_output_schema,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    DeletionInProgressError,
    DeletionRecoveryBlockedError,
    IngestionBusyError,
    PayloadTooLargeError,
    ServiceUnavailableError,
    StateConflictError,
    TransformationBusyError,
    TransformationCancelledError,
)
from lighthouse_engine.infrastructure.connectors import run_isolated_impact_preview_worker
from lighthouse_engine.infrastructure.database import (
    DbSessionFactory,
    get_active_deletion_for_dataset_tx,
    has_recovery_blocked_deletion_tx,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    WorkspaceIngestionLock,
    _resolve_verified_canonical_metadata,
    stage_verified_canonical_artifact,
)


def _require_session_factory(session_factory: DbSessionFactory | None) -> DbSessionFactory:
    if session_factory is None:
        raise ServiceUnavailableError(
            "Metadata database is unavailable.",
            context={"component": "database"},
        )
    return session_factory


@dataclass(frozen=True, slots=True)
class TransformationImpactPreviewReceipt:
    """Validated read-only simulation result plus non-sensitive worker resource telemetry."""

    result: TransformationImpactPreviewResult
    sampled_peak_rss_bytes: int | None
    duration_ms: float


def _assert_not_blocked_by_deletion(
    sf: DbSessionFactory,
    dataset_id: Any,
) -> None:
    if has_recovery_blocked_deletion_tx(sf):
        raise DeletionRecoveryBlockedError(
            "An unresolved deletion recovery operation blocks transformation impact preview."
        )
    active_del = get_active_deletion_for_dataset_tx(sf, dataset_id)
    if active_del is not None:
        if active_del.status == DeletionOperationStatus.RECOVERY_BLOCKED:
            raise DeletionRecoveryBlockedError(
                "An unresolved deletion recovery operation blocks transformation impact preview."
            )
        raise DeletionInProgressError(
            "Dataset is currently undergoing deletion; impact preview is unavailable.",
            context={"status": str(active_del.status)},
        )


def _preview_worker_policy_dict(config: AppConfig) -> dict[str, Any]:
    p = config.transformation_policy
    return {
        "max_rows": p.max_rows,
        "max_columns": p.max_columns,
        "max_cells": p.max_cells,
        "max_decoded_utf8_bytes": p.max_decoded_utf8_bytes,
        "max_inline_lineage_rows": p.max_inline_lineage_rows,
        "max_lineage_bytes": p.max_lineage_bytes,
        "worker_deadline_seconds": p.worker_deadline_seconds,
        "worker_kill_grace_seconds": p.worker_kill_grace_seconds,
        "windows_process_memory_limit_bytes": p.windows_process_memory_limit_bytes,
        "polars_max_threads": p.polars_max_threads,
        "max_worker_output_bytes": p.max_worker_output_bytes,
    }


def _reconstruct_impact_summary(raw: Mapping[str, Any]) -> TransformationImpactSummary:
    try:
        return TransformationImpactSummary(
            status=TransformationImpactStatus(str(raw["status"])),
            operation=TransformationOperationId(str(raw["operation"])),
            will_succeed_execution=bool(raw["will_succeed_execution"]),
            preview_completed=bool(raw["preview_completed"]),
            input_row_count=int(raw["input_row_count"]),
            expected_output_row_count=(
                int(raw["expected_output_row_count"])
                if raw.get("expected_output_row_count") is not None
                else None
            ),
            removed_row_count=int(raw["removed_row_count"]),
            affected_row_count=int(raw["affected_row_count"]),
            changed_row_count=int(raw["changed_row_count"]),
            unchanged_row_count=int(raw["unchanged_row_count"]),
            rejected_row_count=int(raw["rejected_row_count"]),
            convertible_row_count=int(raw["convertible_row_count"]),
            null_row_count=(
                int(raw["null_row_count"]) if raw.get("null_row_count") is not None else None
            ),
            changed_cell_count=(
                int(raw["changed_cell_count"])
                if raw.get("changed_cell_count") is not None
                else None
            ),
            changed_column_count=(
                int(raw["changed_column_count"])
                if raw.get("changed_column_count") is not None
                else None
            ),
            failure_reason_counts={
                str(k): int(v) for k, v in dict(raw.get("failure_reason_counts", {})).items()
            },
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise DataIntegrityError("Impact preview worker summary is invalid.") from exc


def preview_transformation_impact_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
    raw_config: Mapping[str, Any] | TransformationConfiguration,
    cancel_event: threading.Event | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Callable[[str], None] | None = None,
) -> TransformationImpactPreviewReceipt:
    """Simulate a proposed Part 3.3 transformation read-only in an isolated supervised worker."""
    sf = _require_session_factory(session_factory)
    if isinstance(raw_config, TransformationConfiguration):
        configuration = TransformationConfiguration.from_mapping(
            {
                "config_version": TRANSFORMATION_CONFIGURATION_VERSION,
                "operation": str(raw_config.operation),
                "parameters": raw_config.parameters.to_canonical_dict(),
            }
        )
    else:
        configuration = TransformationConfiguration.from_mapping(raw_config)

    tx_policy = config.transformation_policy
    preview_op_id = f"prv_{uuid4().hex[:16]}"

    try:
        with WorkspaceIngestionLock(
            config.layout,
            operation_id=preview_op_id,
            conflict_on_same_key=False,
        ):
            mat, ds, snap, canonical_art = _resolve_verified_canonical_metadata(
                sf,
                materialization_id=materialization_id,
            )
            _assert_not_blocked_by_deletion(sf, ds.id)

            if mat.canonical_version != CANONICAL_REPRESENTATION_VERSION:
                raise StateConflictError(
                    "Transformation impact preview requires a succeeded canonical_v1 "
                    "materialization.",
                    context={"entity_type": "materialization"},
                )

            if (
                mat.row_count > tx_policy.max_rows
                or mat.column_count > tx_policy.max_columns
                or mat.row_count * mat.column_count > tx_policy.max_cells
            ):
                raise PayloadTooLargeError(
                    "Canonical dataset exceeds configured transformation row, column, "
                    "or cell limits.",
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
            predicted_schema = validate_and_predict_output_schema(configuration, input_schema)
            input_identity = TransformationInputIdentity(
                dataset_id=ds.id,
                input_artifact_id=canonical_art.id,
                input_artifact_sha256=canonical_art.sha256_hex,
                input_representation_version=CANONICAL_REPRESENTATION_VERSION,
                input_schema_fingerprint=input_schema.schema_fingerprint(),
                source_snapshot_id=snap.id,
                source_materialization_id=mat.id,
            )

            with stage_verified_canonical_artifact(
                config,
                sf,
                materialization_id=materialization_id,
                preview_operation_id=preview_op_id,
            ) as staged:
                worker_out = run_isolated_impact_preview_worker(
                    parquet_path=staged.verified_parquet_abs,
                    staging_dir=staged.staging_dir_abs,
                    input_schema=input_schema.to_canonical_dict(),
                    configuration={
                        "config_version": configuration.config_version,
                        "operation": str(configuration.operation),
                        "parameters": configuration.parameters.to_canonical_dict(),
                    },
                    input_identity={
                        "dataset_id": str(input_identity.dataset_id),
                        "input_artifact_id": str(input_identity.input_artifact_id),
                        "input_artifact_sha256": input_identity.input_artifact_sha256,
                        "input_representation_version": input_identity.input_representation_version,
                        "input_schema_fingerprint": input_identity.input_schema_fingerprint,
                        "source_snapshot_id": str(input_identity.source_snapshot_id),
                        "source_materialization_id": str(input_identity.source_materialization_id),
                    },
                    transformation_policy=_preview_worker_policy_dict(config),
                    cancel_event=cancel_event,
                    worker_module=worker_module,
                    fault_hook=fault_hook,
                )
                if cancel_event is not None and cancel_event.is_set():
                    raise TransformationCancelledError(
                        "Transformation impact preview was cancelled."
                    )

            if (
                worker_out.predicted_output_schema.get("schema_fingerprint") is not None
                and worker_out.predicted_output_schema.get("schema_fingerprint")
                != predicted_schema.schema_fingerprint()
            ):
                raise DataIntegrityError(
                    "Impact preview worker output schema fingerprint disagreed with domain model."
                )

            summary = _reconstruct_impact_summary(worker_out.summary)
            result = TransformationImpactPreviewResult(
                preview_version=IMPACT_PREVIEW_PROTOCOL_VERSION,
                dataset_id=ds.id,
                materialization_id=mat.id,
                input_artifact_id=canonical_art.id,
                input_artifact_sha256=canonical_art.sha256_hex,
                configuration_fingerprint=configuration.config_fingerprint(),
                execution_identity_fingerprint=worker_out.execution_identity_fingerprint,
                summary=summary,
                input_schema=input_schema,
                predicted_output_schema=predicted_schema,
                warnings=worker_out.warnings,
                limitations=worker_out.limitations,
            )
            return TransformationImpactPreviewReceipt(
                result=result,
                sampled_peak_rss_bytes=worker_out.sampled_peak_rss_bytes,
                duration_ms=worker_out.duration_ms,
            )
    except IngestionBusyError as exc:
        raise TransformationBusyError(
            "Another workspace operation is in progress; retry impact preview shortly.",
            context={"stage": "transformation_impact_preview"},
        ) from exc


async def preview_transformation_impact_async(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
    raw_config: Mapping[str, Any] | TransformationConfiguration,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Callable[[str], None] | None = None,
) -> TransformationImpactPreviewReceipt:
    """Run isolated impact preview on a background thread and cancel cleanly on abort."""
    cancel_event = threading.Event()
    worker_done = threading.Event()

    def _run() -> TransformationImpactPreviewReceipt:
        try:
            return preview_transformation_impact_sync(
                config,
                session_factory,
                materialization_id=materialization_id,
                raw_config=raw_config,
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
