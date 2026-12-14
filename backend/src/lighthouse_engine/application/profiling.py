"""Manual production profiling execution, reuse, retrieval and persistence."""

from __future__ import annotations

import asyncio
import datetime as dt
import hashlib
import json
import shutil
import threading
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from lighthouse_engine.application.datasets import parse_registered_schema_metadata
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.deletion import DeletionOperationStatus
from lighthouse_engine.domain.identifiers import MaterializationId, ProfileId
from lighthouse_engine.domain.profiling import (
    EXTENDED_PROFILING_PROFILE_VERSION,
    SEMANTIC_PROFILING_ALGORITHM_VERSION,
    SemanticProfilingConfiguration,
    validate_extended_profile_payload_contract,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    DeletionInProgressError,
    DeletionRecoveryBlockedError,
    ProfileIntegrityFailedError,
    ProfilingBusyError,
    ProfilingCancelledError,
    ProfilingInvalidResultError,
    ProfilingResourceLimitError,
    ResourceNotFoundError,
    ServiceUnavailableError,
    StateConflictError,
)
from lighthouse_engine.infrastructure.connectors import run_isolated_profiling_worker
from lighthouse_engine.infrastructure.database import (
    DbSessionFactory,
    ProfilingRecord,
    canonical_profile_payload_bytes,
    compute_profile_identity_fingerprint,
    get_active_deletion_for_dataset_tx,
    get_profile_record_tx,
    has_recovery_blocked_deletion_tx,
    insert_profile_record_tx,
    list_profile_summaries_tx,
    lookup_committed_materialization_by_id_tx,
    lookup_profile_by_identity_tx,
    validate_persisted_profile_integrity,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    WorkspaceIngestionLock,
    _is_worker_lock_active,
    stage_verified_canonical_artifact,
)


@dataclass(frozen=True, slots=True)
class ProfilingExecutionResult:
    record: ProfilingRecord
    reused: bool
    payload: dict[str, Any]


@dataclass(frozen=True, slots=True)
class ProfilingHistoryPage:
    items: tuple[ProfilingRecord, ...]
    next_cursor: str | None


def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _validate_extended_profile_payload(
    payload: dict[str, Any],
    *,
    expected_rows: int,
    expected_columns: tuple[str, ...],
    configuration_fingerprint: str,
) -> None:
    try:
        validate_extended_profile_payload_contract(
            payload,
            expected_rows=expected_rows,
            expected_columns=expected_columns,
            configuration_fingerprint=configuration_fingerprint,
        )
    except (DataIntegrityError, KeyError, TypeError, ValueError) as exc:
        raise ProfilingInvalidResultError(str(exc)) from exc


def execute_manual_profile_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
    configuration: SemanticProfilingConfiguration | None = None,
    cancel_event: threading.Event | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: object | None = None,
) -> ProfilingExecutionResult:
    if session_factory is None:
        raise ServiceUnavailableError("Metadata database is unavailable.")

    semantic_config = configuration or SemanticProfilingConfiguration()
    op_id = f"prof_{uuid4().hex[:16]}"
    lock = WorkspaceIngestionLock(
        config.layout,
        operation_id=op_id,
        idempotency_key=None,
        conflict_on_same_key=False,
    )
    try:
        lock.acquire()
    except Exception as exc:
        raise ProfilingBusyError(
            "Another ingestion, materialization, preview, profiling, "
            "or deletion operation is active."
        ) from exc

    try:
        if has_recovery_blocked_deletion_tx(session_factory):
            raise DeletionRecoveryBlockedError(
                "Workspace has an unresolved deletion recovery operation."
            )
        mat = lookup_committed_materialization_by_id_tx(session_factory, materialization_id)
        if mat is None:
            raise ResourceNotFoundError(
                "Requested materialization was not found.",
                context={"entity_type": "materialization"},
            )
        if mat.status != "succeeded":
            raise StateConflictError(
                "Only a succeeded materialization can be profiled.",
                context={"entity_type": "materialization", "status": mat.status},
            )
        active_del = get_active_deletion_for_dataset_tx(session_factory, mat.dataset_id)
        if active_del is not None:
            if active_del.status == DeletionOperationStatus.RECOVERY_BLOCKED:
                raise DeletionRecoveryBlockedError(
                    "Dataset has an unresolved deletion recovery operation."
                )
            raise DeletionInProgressError(
                "Dataset is currently undergoing deletion; profiling is unavailable.",
                context={"status": str(active_del.status)},
            )

        with stage_verified_canonical_artifact(
            config,
            session_factory,
            materialization_id=materialization_id,
            preview_operation_id=op_id,
        ) as staged:
            if callable(fault_hook):
                fault_hook("after_verify_before_worker")

            if staged.materialization.column_count > config.profiling_policy.max_columns:
                raise ProfilingResourceLimitError(
                    "Canonical profiling input exceeds the configured column limit.",
                    context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
                )
            _ = parse_registered_schema_metadata(
                staged.materialization,
                max_columns=config.profiling_policy.max_columns,
            )
            # Parsing above is deliberately bounded separately; the canonical schema is
            # reconstructed from validated persisted metadata for the worker envelope.
            schema_raw = json.loads(staged.materialization.schema_json or "")
            column_names = tuple(str(col["name"]) for col in schema_raw["columns"])
            if len(column_names) != staged.materialization.column_count:
                raise DataIntegrityError("Registered schema column count is inconsistent.")

            canonical_schema_fingerprint = staged.materialization.schema_fingerprint
            if not canonical_schema_fingerprint:
                raise DataIntegrityError("Succeeded materialization lacks a schema fingerprint.")

            identity = compute_profile_identity_fingerprint(
                dataset_id=str(staged.dataset.id),
                source_snapshot_id=str(staged.source_snapshot.id),
                materialization_id=str(staged.materialization.id),
                canonical_artifact_id=str(staged.derived_artifact.id),
                canonical_artifact_sha256=staged.derived_artifact.sha256_hex,
                canonical_schema_fingerprint=canonical_schema_fingerprint,
                configuration_fingerprint=semantic_config.fingerprint(),
                algorithm_version=SEMANTIC_PROFILING_ALGORITHM_VERSION,
                result_schema_version=EXTENDED_PROFILING_PROFILE_VERSION,
            )

            existing = lookup_profile_by_identity_tx(
                session_factory,
                identity_fingerprint=identity,
            )
            if existing is not None:
                payload = validate_persisted_profile_integrity(existing)
                _validate_extended_profile_payload(
                    payload,
                    expected_rows=staged.materialization.row_count,
                    expected_columns=column_names,
                    configuration_fingerprint=semantic_config.fingerprint(),
                )
                return ProfilingExecutionResult(
                    record=existing,
                    reused=True,
                    payload=payload,
                )

            policy = config.production_profiling_policy
            policy_dict = {
                "max_concurrent_profiles": policy.max_concurrent_profiles,
                "worker_deadline_seconds": policy.worker_deadline_seconds,
                "worker_kill_grace_seconds": policy.worker_kill_grace_seconds,
                "polars_max_threads": policy.polars_max_threads,
                "max_decoded_string_bytes": policy.max_decoded_string_bytes,
                "max_profile_json_bytes": policy.max_profile_json_bytes,
                "max_worker_request_bytes": policy.max_worker_request_bytes,
                "max_worker_response_bytes": policy.max_worker_response_bytes,
                "windows_process_memory_limit_bytes": policy.windows_process_memory_limit_bytes,
                "max_canonical_parquet_bytes": config.profiling_policy.max_parquet_bytes,
                "max_rows": config.profiling_policy.max_rows,
                "max_columns": config.profiling_policy.max_columns,
                "max_cells": config.profiling_policy.max_cells,
            }
            worker = run_isolated_profiling_worker(
                parquet_path=staged.verified_parquet_abs,
                staging_dir=staged.staging_dir_abs,
                expected_schema=schema_raw,
                expected_row_count=staged.materialization.row_count,
                semantic_configuration=semantic_config.to_canonical_dict(),
                profiling_policy=policy_dict,
                cancel_event=cancel_event,
                worker_module=worker_module,
                fault_hook=fault_hook if callable(fault_hook) else None,
            )
            if cancel_event is not None and cancel_event.is_set():
                raise ProfilingCancelledError(
                    "Profiling cancellation was established before profile publication."
                )

            payload = worker.profile
            _validate_extended_profile_payload(
                payload,
                expected_rows=staged.materialization.row_count,
                expected_columns=column_names,
                configuration_fingerprint=semantic_config.fingerprint(),
            )
            payload_bytes = canonical_profile_payload_bytes(payload)
            if len(payload_bytes) > policy.max_profile_json_bytes:
                raise ProfilingResourceLimitError(
                    "Validated profile serialization exceeds the configured result limit.",
                    context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
                )
            if len(payload_bytes) > policy.max_worker_response_bytes:
                raise ProfilingResourceLimitError(
                    "Validated profile serialization exceeds the worker response limit.",
                    context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
                )

            profile_json = payload_bytes.decode("utf-8")
            record = ProfilingRecord(
                id=ProfileId(f"prof_{uuid4().hex[:24]}"),
                dataset_id=staged.dataset.id,
                source_snapshot_id=staged.source_snapshot.id,
                materialization_id=staged.materialization.id,
                canonical_artifact_id=staged.derived_artifact.id,
                canonical_artifact_sha256=staged.derived_artifact.sha256_hex,
                canonical_schema_fingerprint=canonical_schema_fingerprint,
                configuration_fingerprint=semantic_config.fingerprint(),
                algorithm_version=SEMANTIC_PROFILING_ALGORITHM_VERSION,
                result_schema_version=EXTENDED_PROFILING_PROFILE_VERSION,
                profile_identity_fingerprint=identity,
                profile_json=profile_json,
                profile_result_sha256=hashlib.sha256(payload_bytes).hexdigest(),
                profile_byte_size=len(payload_bytes),
                created_at_utc=_utc_now(),
            )

            mat_recheck = lookup_committed_materialization_by_id_tx(
                session_factory,
                materialization_id,
            )
            if (
                mat_recheck is None
                or mat_recheck.status != "succeeded"
                or mat_recheck.dataset_id != staged.dataset.id
                or mat_recheck.derived_artifact_id != staged.derived_artifact.id
                or mat_recheck.derived_sha256_hex != staged.derived_artifact.sha256_hex
            ):
                raise DataIntegrityError(
                    "Materialization identity changed before profile publication."
                )

            try:
                persisted, created = insert_profile_record_tx(session_factory, record=record)
            except Exception as exc:
                committed = lookup_profile_by_identity_tx(
                    session_factory,
                    identity_fingerprint=identity,
                )
                if (
                    committed is not None
                    and committed.profile_result_sha256 == record.profile_result_sha256
                    and committed.canonical_artifact_id == record.canonical_artifact_id
                    and committed.configuration_fingerprint == record.configuration_fingerprint
                ):
                    validated = validate_persisted_profile_integrity(committed)
                    return ProfilingExecutionResult(
                        record=committed,
                        reused=False,
                        payload=validated,
                    )
                raise exc
            return ProfilingExecutionResult(
                record=persisted,
                reused=not created,
                payload=validate_persisted_profile_integrity(persisted),
            )
    finally:
        lock.release()


def get_profile_detail_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    profile_id: ProfileId,
) -> tuple[ProfilingRecord, dict[str, Any]]:
    if session_factory is None:
        raise ServiceUnavailableError("Metadata database is unavailable.")
    record = get_profile_record_tx(session_factory, profile_id=profile_id)
    if record is None:
        raise ResourceNotFoundError(
            "Requested profile was not found.",
            context={"entity_type": "profile"},
        )
    payload = validate_persisted_profile_integrity(record)
    mat = lookup_committed_materialization_by_id_tx(session_factory, record.materialization_id)
    if mat is None or mat.status != "succeeded" or mat.dataset_id != record.dataset_id:
        raise StateConflictError("Profile is not available for its materialization state.")
    active_del = get_active_deletion_for_dataset_tx(session_factory, record.dataset_id)
    if active_del is not None:
        if active_del.status == DeletionOperationStatus.RECOVERY_BLOCKED:
            raise DeletionRecoveryBlockedError(
                "Dataset has an unresolved deletion recovery operation."
            )
        raise DeletionInProgressError(
            "Dataset profile is unavailable while deletion is active.",
            context={"status": str(active_del.status)},
        )
    parsed_schema = parse_registered_schema_metadata(
        mat,
        max_columns=config.profiling_policy.max_columns,
    )
    column_names = tuple(column.name for column in parsed_schema.columns)
    try:
        validate_extended_profile_payload_contract(
            payload,
            expected_rows=mat.row_count,
            expected_columns=column_names,
            configuration_fingerprint=record.configuration_fingerprint,
        )
    except (DataIntegrityError, KeyError, TypeError, ValueError) as exc:
        raise ProfileIntegrityFailedError(
            "Persisted profile failed closed schema contract verification.",
            context={"profile_id": str(record.id)},
        ) from exc
    return record, payload


def reconcile_profiling_staging(config: AppConfig) -> dict[str, int]:
    """Safely remove only known idle operation-owned profiling staging directories."""
    removed = 0
    preserved = 0
    staging = config.layout.staging_dir
    if not staging.is_dir():
        return {"removed": 0, "preserved": 0}
    for entry in staging.iterdir():
        if not entry.is_dir() or not entry.name.startswith("prof_"):
            continue
        lock_path = entry / ".worker.lock"
        if lock_path.is_file():
            if _is_worker_lock_active(lock_path):
                preserved += 1
                continue
        allowed = {
            "verified.parquet",
            "worker_request.json",
            "worker_result.json",
            "worker_stderr.log",
            ".worker.lock",
            ".profiling_job_release",
        }
        if any(item.name not in allowed for item in entry.iterdir()):
            preserved += 1
            continue
        shutil.rmtree(entry, ignore_errors=True)
        if not entry.exists():
            removed += 1
        else:
            preserved += 1
    return {"removed": removed, "preserved": preserved}


def list_profile_history_sync(
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
    limit: int,
    cursor_created_at: dt.datetime | None = None,
    cursor_id: str | None = None,
) -> ProfilingHistoryPage:
    if session_factory is None:
        raise ServiceUnavailableError("Metadata database is unavailable.")
    mat = lookup_committed_materialization_by_id_tx(session_factory, materialization_id)
    if mat is None:
        raise ResourceNotFoundError(
            "Requested materialization was not found.",
            context={"entity_type": "materialization"},
        )
    active_del = get_active_deletion_for_dataset_tx(session_factory, mat.dataset_id)
    if active_del is not None:
        if active_del.status == DeletionOperationStatus.RECOVERY_BLOCKED:
            raise DeletionRecoveryBlockedError(
                "Dataset has an unresolved deletion recovery operation."
            )
        raise DeletionInProgressError(
            "Dataset profile history is unavailable while deletion is active.",
            context={"status": str(active_del.status)},
        )
    records = list_profile_summaries_tx(
        session_factory,
        materialization_id=materialization_id,
        limit=limit + 1,
        cursor_created_at=cursor_created_at,
        cursor_id=cursor_id,
    )
    has_more = len(records) > limit
    items = records[:limit]
    next_cursor = None
    if has_more and items:
        last = items[-1]
        ts_utc = last.created_at_utc.astimezone(dt.UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        next_cursor = f"{ts_utc}|{str(last.id)}"
    return ProfilingHistoryPage(items=items, next_cursor=next_cursor)


async def execute_manual_profile_async(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
    configuration: SemanticProfilingConfiguration | None = None,
    fault_hook: object | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
) -> ProfilingExecutionResult:
    """Run profiling in a thread while cancellation prevents unsafe publication."""
    cancel_event = threading.Event()
    worker_done = threading.Event()

    def _run() -> ProfilingExecutionResult:
        try:
            return execute_manual_profile_sync(
                config,
                session_factory,
                materialization_id=materialization_id,
                configuration=configuration,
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
