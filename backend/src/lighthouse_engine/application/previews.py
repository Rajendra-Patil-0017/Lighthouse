"""Read-only verified bounded Parquet preview orchestration with authoritative row provenance."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import logging
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, Literal
from uuid import uuid4

from lighthouse_engine.application.datasets import (
    SchemaColumnView,
    parse_registered_schema_metadata,
)
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.deletion import DeletionOperationStatus
from lighthouse_engine.domain.identifiers import MaterializationId
from lighthouse_engine.domain.metadata import ArtifactIntegrityStatus, IntegrityVerificationLevel
from lighthouse_engine.domain.previews import (
    SourceRowMapper,
    SourceRowPosition,
    parse_preview_limit,
    parse_preview_offset,
    select_preview_columns,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    DeletionInProgressError,
    DeletionRecoveryBlockedError,
    IngestionBusyError,
    InvalidInputError,
    PayloadTooLargeError,
    PreviewBusyError,
    ServiceUnavailableError,
)
from lighthouse_engine.infrastructure.connectors import run_isolated_preview_worker
from lighthouse_engine.infrastructure.database import (
    DbSessionFactory,
    get_active_deletion_for_dataset_tx,
    lookup_committed_materialization_by_id_tx,
)
from lighthouse_engine.infrastructure.logging import log_event
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    WorkspaceIngestionLock,
    stage_verified_canonical_artifact,
)


@dataclass(frozen=True, slots=True)
class PreviewRowView:
    """Single bounded canonical row with authoritative source coordinates."""

    canonical_row_index: int
    source_position: SourceRowPosition
    values: tuple[str | None, ...]


@dataclass(frozen=True, slots=True)
class TruncatedCellDescriptorView:
    """Explicit preview-only truncation indicator keeping value strings unaltered."""

    canonical_row_index: int
    projected_column_index: int
    original_utf8_bytes: int
    returned_utf8_bytes: int
    truncated: Literal[True]


@dataclass(frozen=True, slots=True)
class PreviewPerformanceMetrics:
    """Non-sensitive internal execution timings and sampled child peak RSS."""

    checksum_verification_ms: float
    provenance_mapping_ms: float
    worker_duration_ms: float
    serialization_ms: float
    total_duration_ms: float
    sampled_peak_rss_bytes: int | None
    canonical_artifact_bytes: int


@dataclass(frozen=True, slots=True)
class CanonicalPreviewResult:
    """Verified, size-enforced bounded preview response ready for wire transmission."""

    dataset_id: str
    source_snapshot_id: str
    materialization_id: str
    derived_artifact_id: str
    schema_fingerprint: str
    canonical_version: str
    connector_version: str
    source_format: Literal["csv", "xlsx"]
    integrity_check_level: Literal["level_2_checksum"]
    integrity_status: Literal["checksum_verified"]
    provenance_granularity: Literal[
        "csv_logical_record", "xlsx_worksheet_row_with_column_summary_only"
    ]
    total_rows: int
    total_columns: int
    selected_columns: tuple[SchemaColumnView, ...]
    default_columns_applied: bool
    omitted_default_columns: int
    offset: int
    requested_limit: int
    returned_rows: int
    rows: tuple[PreviewRowView, ...]
    truncated_cells: tuple[TruncatedCellDescriptorView, ...]
    has_more: bool
    next_offset: int | None
    response_budget_limited: bool
    serialized_bytes: int
    serialized_json_bytes: bytes
    metrics: PreviewPerformanceMetrics


def _load_authoritative_provenance(raw_provenance: str | None) -> dict[str, Any]:
    if raw_provenance is None:
        raise DataIntegrityError("Succeeded materialization is missing provenance metadata.")
    try:
        parsed = json.loads(raw_provenance)
    except (json.JSONDecodeError, TypeError) as exc:
        raise DataIntegrityError("Persisted provenance JSON is malformed.") from exc
    if not isinstance(parsed, dict):
        raise DataIntegrityError("Persisted provenance metadata must be a JSON object.")
    return parsed


def _encode_wire_bytes(payload: dict[str, Any]) -> bytes:
    """Serialize identically to FastAPI compact UTF-8 JSON without NaN/Infinity."""
    return json.dumps(
        payload,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    ).encode("utf-8")


def _build_and_measure_prefix(
    *,
    base_envelope: dict[str, Any],
    all_rows_json: list[dict[str, Any]],
    all_trunc_json: list[dict[str, Any]],
    offset: int,
    total_rows: int,
    prefix_len: int,
    worker_budget_trimmed: bool = False,
) -> tuple[bytes, int, bool, int | None, bool]:
    subset_rows = all_rows_json[:prefix_len]
    max_row_idx = offset + prefix_len
    subset_trunc = [t for t in all_trunc_json if t["canonical_row_index"] < max_row_idx]
    has_more = (offset + prefix_len) < total_rows
    next_offset = (offset + prefix_len) if has_more else None
    budget_limited = (prefix_len < len(all_rows_json)) or worker_budget_trimmed

    payload = {
        **base_envelope,
        "returned_rows": prefix_len,
        "rows": subset_rows,
        "truncated_cells": subset_trunc,
        "has_more": has_more,
        "next_offset": next_offset,
        "response_budget_limited": budget_limited,
        "serialized_bytes": 0,
    }
    raw = _encode_wire_bytes(payload)
    # Converge self-referential serialized_bytes width cleanly in <= 3 fast passes.
    measured = len(raw)
    for _ in range(3):
        payload["serialized_bytes"] = measured
        raw = _encode_wire_bytes(payload)
        if len(raw) == measured:
            break
        measured = len(raw)
    return raw, prefix_len, has_more, next_offset, budget_limited


def get_materialization_preview_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
    raw_offset: str | int | None = None,
    raw_limit: str | int | None = None,
    requested_columns: Sequence[str] | None = None,
    request_id: str | None = None,
    logger: logging.Logger | None = None,
    fault_hook: Callable[[str], None] | None = None,
    cancel_event: threading.Event | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
) -> CanonicalPreviewResult:
    """Execute verified, workspace-coordinated, size-bounded canonical Parquet preview."""
    t_total_start = time.perf_counter()
    if session_factory is None:
        raise ServiceUnavailableError("Metadata database is unavailable.")

    policy = config.preview_policy
    offset = parse_preview_offset(raw_offset, default=0, max_offset=policy.max_offset)
    limit = parse_preview_limit(
        raw_limit,
        default=policy.default_rows_per_page,
        max_limit=policy.max_rows_per_page,
    )
    if requested_columns is not None and len(requested_columns) > policy.max_selected_columns:
        raise InvalidInputError(
            f"Cannot select more than {policy.max_selected_columns} columns per preview.",
            context={"field": "columns", "max_selected_columns": policy.max_selected_columns},
        )

    prv_op_id = f"prv_{uuid4().hex[:16]}"
    lock = WorkspaceIngestionLock(
        config.layout,
        operation_id=prv_op_id,
        idempotency_key=None,
        conflict_on_same_key=False,
    )
    try:
        lock.acquire()
    except IngestionBusyError as exc:
        raise PreviewBusyError(
            "Another ingestion, materialization, or preview operation is active in this workspace."
        ) from exc

    try:
        mat_row = lookup_committed_materialization_by_id_tx(session_factory, materialization_id)
        if mat_row is not None:
            active_del = get_active_deletion_for_dataset_tx(session_factory, mat_row.dataset_id)
            if active_del is not None:
                if active_del.status == DeletionOperationStatus.RECOVERY_BLOCKED:
                    raise DeletionRecoveryBlockedError(
                        "Dataset has an unresolved deletion recovery operation."
                    )
                raise DeletionInProgressError(
                    "Dataset is currently undergoing deletion; previews are unavailable.",
                    context={"status": str(active_del.status)},
                )
        t_verify_start = time.perf_counter()
        with stage_verified_canonical_artifact(
            config,
            session_factory,
            materialization_id=materialization_id,
            preview_operation_id=prv_op_id,
        ) as staged:
            checksum_ms = round((time.perf_counter() - t_verify_start) * 1000.0, 3)
            if callable(fault_hook):
                fault_hook("after_verify_before_worker")

            mat = staged.materialization
            reg_schema = parse_registered_schema_metadata(
                mat, max_columns=policy.max_schema_columns
            )
            registered_names = [col.name for col in reg_schema.columns]
            selected_indices, default_applied, omitted_defaults = select_preview_columns(
                registered_names,
                requested_columns,
                default_columns=policy.default_columns,
                max_selected_columns=policy.max_selected_columns,
                max_column_param_bytes=policy.max_column_param_bytes,
            )

            requested_cells = limit * len(selected_indices)
            if requested_cells > policy.max_cells_per_preview:
                raise InvalidInputError(
                    "Requested rows * columns exceeds maximum allowed preview cell count.",
                    context={
                        "field": "limit",
                        "max_cells": policy.max_cells_per_preview,
                    },
                )

            t_map_start = time.perf_counter()
            raw_prov = _load_authoritative_provenance(mat.provenance_json)
            mapper = SourceRowMapper.from_provenance(
                raw_prov,
                source_format=reg_schema.source_format,
                expected_row_count=mat.row_count,
                has_header=reg_schema.has_header,
                header_row_index=reg_schema.header_row_index,
                selected_sheet_name=reg_schema.selected_sheet_name,
                max_ranges=policy.max_provenance_row_ranges,
            )
            mapping_ms = round((time.perf_counter() - t_map_start) * 1000.0, 3)

            worker_out = run_isolated_preview_worker(
                parquet_path=staged.verified_parquet_abs,
                staging_dir=staged.staging_dir_abs,
                expected_columns=registered_names,
                expected_row_count=mat.row_count,
                selected_col_indices=selected_indices,
                offset=offset,
                limit=limit,
                preview_policy=policy,
                cancel_event=cancel_event,
                worker_module=worker_module,
                fault_hook=fault_hook,
            )

            t_ser_start = time.perf_counter()
            selected_cols_view = tuple(reg_schema.columns[i] for i in selected_indices)
            selected_cols_json = [
                {
                    "name": col.name,
                    "position": col.position,
                    "source_column_ref": col.source_column_ref,
                    "dtype": col.dtype,
                    "nullable": col.nullable,
                }
                for col in selected_cols_view
            ]

            row_views: list[PreviewRowView] = []
            rows_json: list[dict[str, Any]] = []
            for row_offset, raw_values in enumerate(worker_out.rows):
                canon_idx = offset + row_offset
                src_pos = mapper.resolve_row(canon_idx)
                row_view = PreviewRowView(
                    canonical_row_index=canon_idx,
                    source_position=src_pos,
                    values=tuple(raw_values),
                )
                row_views.append(row_view)
                rows_json.append(
                    {
                        "canonical_row_index": canon_idx,
                        "source_position": {
                            "source_format": src_pos.source_format,
                            "logical_record_number": src_pos.logical_record_number,
                            "physical_line_number": src_pos.physical_line_number,
                            "physical_line_known": src_pos.physical_line_known,
                            "worksheet_name": src_pos.worksheet_name,
                            "worksheet_row_number": src_pos.worksheet_row_number,
                            "header_row_index": src_pos.header_row_index,
                            "has_header": src_pos.has_header,
                        },
                        "values": list(raw_values),
                    }
                )

            trunc_views: list[TruncatedCellDescriptorView] = []
            trunc_json: list[dict[str, Any]] = []
            for item in worker_out.truncated_cells:
                desc = TruncatedCellDescriptorView(
                    canonical_row_index=int(item["canonical_row_index"]),
                    projected_column_index=int(item["projected_column_index"]),
                    original_utf8_bytes=int(item["original_utf8_bytes"]),
                    returned_utf8_bytes=int(item["returned_utf8_bytes"]),
                    truncated=True,
                )
                trunc_views.append(desc)
                trunc_json.append(
                    {
                        "canonical_row_index": desc.canonical_row_index,
                        "projected_column_index": desc.projected_column_index,
                        "original_utf8_bytes": desc.original_utf8_bytes,
                        "returned_utf8_bytes": desc.returned_utf8_bytes,
                        "truncated": True,
                    }
                )

            prov_granularity: Literal[
                "csv_logical_record", "xlsx_worksheet_row_with_column_summary_only"
            ] = (
                "csv_logical_record"
                if reg_schema.source_format == "csv"
                else "xlsx_worksheet_row_with_column_summary_only"
            )
            _ = (
                ArtifactIntegrityStatus.CHECKSUM_VERIFIED,
                IntegrityVerificationLevel.LEVEL_2_CHECKSUM,
            )
            base_envelope: dict[str, Any] = {
                "dataset_id": staged.dataset.id.value,
                "source_snapshot_id": staged.source_snapshot.id.value,
                "materialization_id": mat.id.value,
                "derived_artifact_id": staged.derived_artifact.id.value,
                "schema_fingerprint": reg_schema.schema_fingerprint,
                "canonical_version": reg_schema.canonical_version,
                "connector_version": reg_schema.connector_version,
                "source_format": reg_schema.source_format,
                "integrity_check_level": IntegrityVerificationLevel.LEVEL_2_CHECKSUM.value,
                "integrity_status": ArtifactIntegrityStatus.CHECKSUM_VERIFIED.value,
                "provenance_granularity": prov_granularity,
                "total_rows": worker_out.actual_total_rows,
                "total_columns": reg_schema.column_count,
                "selected_columns": selected_cols_json,
                "default_columns_applied": default_applied,
                "omitted_default_columns": omitted_defaults,
                "offset": offset,
                "requested_limit": limit,
            }

            full_bytes, chosen_count, has_more, next_offset, budget_limited = (
                _build_and_measure_prefix(
                    base_envelope=base_envelope,
                    all_rows_json=rows_json,
                    all_trunc_json=trunc_json,
                    offset=offset,
                    total_rows=worker_out.actual_total_rows,
                    prefix_len=len(rows_json),
                    worker_budget_trimmed=worker_out.worker_budget_trimmed,
                )
            )

            if len(full_bytes) > policy.max_response_bytes:
                if len(rows_json) == 0:
                    raise PayloadTooLargeError(
                        "Preview metadata envelope exceeds configured serialized byte budget.",
                        context={"max_response_bytes": policy.max_response_bytes},
                    )
                min_bytes, _, _, _, _ = _build_and_measure_prefix(
                    base_envelope=base_envelope,
                    all_rows_json=rows_json,
                    all_trunc_json=trunc_json,
                    offset=offset,
                    total_rows=worker_out.actual_total_rows,
                    prefix_len=1,
                    worker_budget_trimmed=worker_out.worker_budget_trimmed,
                )
                if len(min_bytes) > policy.max_response_bytes:
                    raise PayloadTooLargeError(
                        "Single preview row exceeds response byte budget; select fewer columns.",
                        context={
                            "max_response_bytes": policy.max_response_bytes,
                            "row_index": offset,
                        },
                    )
                lo, hi = 1, len(rows_json) - 1
                best_tuple = (
                    min_bytes,
                    1,
                    offset + 1 < worker_out.actual_total_rows,
                    (offset + 1 if offset + 1 < worker_out.actual_total_rows else None),
                    True,
                )
                while lo <= hi:
                    mid = (lo + hi) // 2
                    cand = _build_and_measure_prefix(
                        base_envelope=base_envelope,
                        all_rows_json=rows_json,
                        all_trunc_json=trunc_json,
                        offset=offset,
                        total_rows=worker_out.actual_total_rows,
                        prefix_len=mid,
                        worker_budget_trimmed=worker_out.worker_budget_trimmed,
                    )
                    if len(cand[0]) <= policy.max_response_bytes:
                        best_tuple = cand
                        lo = mid + 1
                    else:
                        hi = mid - 1
                full_bytes, chosen_count, has_more, next_offset, budget_limited = best_tuple

            serialization_ms = round((time.perf_counter() - t_ser_start) * 1000.0, 3)
            total_ms = round((time.perf_counter() - t_total_start) * 1000.0, 3)
            kept_rows = tuple(row_views[:chosen_count])
            kept_truncs = tuple(
                t for t in trunc_views if t.canonical_row_index < offset + chosen_count
            )

            if logger is not None:
                log_event(
                    logger,
                    logging.INFO,
                    "PARQUET_PREVIEW_SUCCEEDED",
                    dataset_id=staged.dataset.id.value,
                    request_id=request_id,
                    metadata={
                        "stage": "preview",
                        "format": "parquet",
                        "row_count": chosen_count,
                        "column_count": len(selected_cols_view),
                        "byte_size": len(full_bytes),
                        "duration_ms": total_ms,
                        "event_outcome": "success",
                    },
                )

            return CanonicalPreviewResult(
                dataset_id=staged.dataset.id.value,
                source_snapshot_id=staged.source_snapshot.id.value,
                materialization_id=mat.id.value,
                derived_artifact_id=staged.derived_artifact.id.value,
                schema_fingerprint=reg_schema.schema_fingerprint,
                canonical_version=reg_schema.canonical_version,
                connector_version=reg_schema.connector_version,
                source_format=reg_schema.source_format,
                integrity_check_level="level_2_checksum",
                integrity_status="checksum_verified",
                provenance_granularity=prov_granularity,
                total_rows=worker_out.actual_total_rows,
                total_columns=reg_schema.column_count,
                selected_columns=selected_cols_view,
                default_columns_applied=default_applied,
                omitted_default_columns=omitted_defaults,
                offset=offset,
                requested_limit=limit,
                returned_rows=chosen_count,
                rows=kept_rows,
                truncated_cells=kept_truncs,
                has_more=has_more,
                next_offset=next_offset,
                response_budget_limited=budget_limited,
                serialized_bytes=len(full_bytes),
                serialized_json_bytes=full_bytes,
                metrics=PreviewPerformanceMetrics(
                    checksum_verification_ms=checksum_ms,
                    provenance_mapping_ms=mapping_ms,
                    worker_duration_ms=worker_out.duration_ms,
                    serialization_ms=serialization_ms,
                    total_duration_ms=total_ms,
                    sampled_peak_rss_bytes=worker_out.sampled_peak_rss_bytes,
                    canonical_artifact_bytes=staged.derived_artifact.byte_size,
                ),
            )
    finally:
        lock.release()


async def get_materialization_preview_async(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
    raw_offset: str | int | None = None,
    raw_limit: str | int | None = None,
    requested_columns: Sequence[str] | None = None,
    request_id: str | None = None,
    logger: logging.Logger | None = None,
    fault_hook: Callable[[str], None] | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
) -> CanonicalPreviewResult:
    """Async FastAPI boundary holding preview worker termination & lock release across cancel."""
    cancel_event = threading.Event()
    worker_done = threading.Event()

    def _run() -> CanonicalPreviewResult:
        try:
            return get_materialization_preview_sync(
                config,
                session_factory,
                materialization_id=materialization_id,
                raw_offset=raw_offset,
                raw_limit=raw_limit,
                requested_columns=requested_columns,
                request_id=request_id,
                logger=logger,
                fault_hook=fault_hook,
                cancel_event=cancel_event,
                worker_module=worker_module,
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


_ = dt  # preserve standard time typing import convention if extended
