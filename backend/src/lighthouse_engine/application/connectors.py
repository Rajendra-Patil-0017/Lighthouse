"""Production connector discovery, isolated materialization orchestration, and recovery hooks."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import logging
import tempfile
import threading
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.connectors import (
    CONNECTOR_VERSION,
    ConnectorConfig,
    ConnectorDiagnostic,
    WorkbookDiscovery,
    WorksheetDescriptor,
)
from lighthouse_engine.domain.deletion import DeletionOperationStatus
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    MaterializationId,
    SnapshotId,
)
from lighthouse_engine.errors import (
    ConnectorBusyError,
    ConnectorSelectionRequiredError,
    ConnectorValidationError,
    DataIntegrityError,
    DeletionInProgressError,
    DeletionRecoveryBlockedError,
    IngestionBusyError,
    LighthouseError,
    ResourceNotFoundError,
    ServiceUnavailableError,
    WorkerFailedError,
    WorkerTimeoutError,
)
from lighthouse_engine.infrastructure.connectors import (
    detect_csv_delimiter,
    discover_xlsx_workbook,
    run_isolated_connector_worker,
    verify_parquet_roundtrip,
)
from lighthouse_engine.infrastructure.database import (
    DbSessionFactory,
    commit_materialization_bundle_tx,
    get_active_deletion_for_dataset_tx,
    has_recovery_blocked_deletion_tx,
    lookup_committed_materialization_by_id_tx,
    lookup_snapshot_by_id_tx,
    lookup_succeeded_materialization_tx,
    record_failed_materialization_tx,
)
from lighthouse_engine.infrastructure.logging import log_event
from lighthouse_engine.infrastructure.storage.artifacts import (
    ArtifactCategory,
    build_owned_artifact_relative_path,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    StagedMaterializationWorkspace,
    WorkspaceIngestionLock,
    check_disk_headroom,
    open_verified_source_snapshot,
)
from lighthouse_engine.infrastructure.storage.integrity import (
    IntegrityStatus,
    compute_file_integrity,
    verify_file_integrity,
)

MATERIALIZATION_FAILURE_BOUNDARIES: tuple[str, ...] = (
    "before_staging",
    "after_verified_input_copy",
    "during_worker_running",
    "after_worker_before_publication",
    "after_publication_before_commit",
    "during_transaction_before_commit",
    "after_commit_before_cleanup",
    "after_commit_before_response",
)


@dataclass(frozen=True, slots=True)
class ConnectorDiscoveryResult:
    """Safe read-only discovery summary for a verified committed source snapshot."""

    snapshot_id: str
    dataset_id: str
    original_filename: str
    source_format: Literal["csv", "xlsx"]
    connector_version: str
    selection_required: bool
    date_system: Literal["1900", "1904"] | None
    worksheets: tuple[WorksheetDescriptor, ...]
    default_config: dict[str, Any]
    diagnostics: tuple[ConnectorDiagnostic, ...]


@dataclass(frozen=True, slots=True)
class MaterializationReceipt:
    """Safe receipt returned upon committed or reused derived Parquet materialization."""

    dataset_id: str
    source_snapshot_id: str
    materialization_id: str
    derived_artifact_id: str
    connector_version: str
    canonical_version: str
    config_fingerprint: str
    schema_fingerprint: str
    row_count: int
    column_count: int
    canonical_data_format: Literal["parquet"]
    artifact_sha256_hex: str
    byte_size: int
    warning_summary: dict[str, Any]
    reused: bool
    schema: dict[str, Any]
    provenance: dict[str, Any]
    sampled_peak_rss_bytes: int | None
    created_at_utc: dt.datetime


def _assert_connector_dataset_available(
    session_factory: DbSessionFactory,
    dataset_id: DatasetId,
    *,
    is_mutation: bool,
) -> None:
    if is_mutation and has_recovery_blocked_deletion_tx(session_factory):
        raise DeletionRecoveryBlockedError(
            "An unresolved deletion recovery operation blocks connector materialization."
        )
    active_del = get_active_deletion_for_dataset_tx(session_factory, dataset_id)
    if active_del is not None:
        if active_del.status == DeletionOperationStatus.RECOVERY_BLOCKED:
            raise DeletionRecoveryBlockedError(
                "Dataset has an unresolved deletion recovery operation."
            )
        raise DeletionInProgressError(
            "Dataset is currently undergoing deletion and is unavailable.",
            context={"status": str(active_del.status)},
        )


def _trigger_fault(fault_hook: Callable[[str], None] | None, boundary: str) -> None:
    if fault_hook is not None:
        fault_hook(boundary)


def discover_snapshot_connector_info(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    snapshot_id: SnapshotId,
) -> ConnectorDiscoveryResult:
    """Read-only inspection of verified snapshot structure without mutating DB or artifacts."""
    if session_factory is None:
        raise ServiceUnavailableError("Metadata database is not initialized.")

    lock = WorkspaceIngestionLock(
        config.layout,
        operation_id="discover",
        idempotency_key=None,
        conflict_on_same_key=False,
    )
    try:
        lock.acquire()
    except IngestionBusyError as exc:
        raise ConnectorBusyError(
            "Another active workspace operation prevents inspecting this snapshot right now."
        ) from exc

    try:
        ds, snap, _art = lookup_snapshot_by_id_tx(session_factory, snapshot_id)
        if ds is None or snap is None:
            raise ResourceNotFoundError(
                "Requested source snapshot was not found.",
                context={"entity_type": "source_snapshot"},
            )
        _assert_connector_dataset_available(session_factory, ds.id, is_mutation=False)

        with open_verified_source_snapshot(
            config,
            session_factory,
            dataset_id=ds.id,
            snapshot_id=snap.id,
        ) as verified:
            with tempfile.TemporaryDirectory(prefix="lighthouse_discover_") as tmp_dir:
                temp_path = Path(tmp_dir) / f"verified.{verified.source_format}"
                with temp_path.open("wb") as out_handle:
                    while True:
                        chunk = verified.handle.read(config.ingestion_policy.stream_chunk_bytes)
                        if not chunk:
                            break
                        out_handle.write(chunk)

                if verified.source_format == "csv":
                    try:
                        delim = detect_csv_delimiter(temp_path, policy=config.connector_policy)
                        default_cfg = ConnectorConfig(
                            source_format="csv",
                            csv_delimiter_mode="explicit",
                            csv_delimiter=delim,
                        ).to_canonical_dict()
                        return ConnectorDiscoveryResult(
                            snapshot_id=snap.id.value,
                            dataset_id=ds.id.value,
                            original_filename=snap.original_filename,
                            source_format="csv",
                            connector_version=CONNECTOR_VERSION,
                            selection_required=False,
                            date_system=None,
                            worksheets=(),
                            default_config=default_cfg,
                            diagnostics=(),
                        )
                    except ConnectorSelectionRequiredError:
                        default_cfg = ConnectorConfig(
                            source_format="csv",
                            csv_delimiter_mode="auto",
                        ).to_canonical_dict()
                        return ConnectorDiscoveryResult(
                            snapshot_id=snap.id.value,
                            dataset_id=ds.id.value,
                            original_filename=snap.original_filename,
                            source_format="csv",
                            connector_version=CONNECTOR_VERSION,
                            selection_required=True,
                            date_system=None,
                            worksheets=(),
                            default_config=default_cfg,
                            diagnostics=(
                                ConnectorDiagnostic(
                                    code="AMBIGUOUS_DELIMITER",
                                    severity="warning",
                                    message=(
                                        "Delimiter auto-detection is ambiguous; "
                                        "specify csv_delimiter explicitly."
                                    ),
                                ),
                            ),
                        )
                    except ConnectorValidationError as exc:
                        default_cfg = ConnectorConfig(source_format="csv").to_canonical_dict()
                        return ConnectorDiscoveryResult(
                            snapshot_id=snap.id.value,
                            dataset_id=ds.id.value,
                            original_filename=snap.original_filename,
                            source_format="csv",
                            connector_version=CONNECTOR_VERSION,
                            selection_required=False,
                            date_system=None,
                            worksheets=(),
                            default_config=default_cfg,
                            diagnostics=(
                                ConnectorDiagnostic(
                                    code=str(exc.context.get("diagnostic_code", "CSV_INVALID")),
                                    severity="error",
                                    message=exc.public_message,
                                ),
                            ),
                        )
                else:
                    discovery: WorkbookDiscovery = discover_xlsx_workbook(
                        temp_path,
                        ingestion_policy=config.ingestion_policy,
                        connector_policy=config.connector_policy,
                    )
                    default_cfg = ConnectorConfig(
                        source_format="xlsx",
                        xlsx_sheet_name=discovery.selected_sheet_name,
                    ).to_canonical_dict()
                    return ConnectorDiscoveryResult(
                        snapshot_id=snap.id.value,
                        dataset_id=ds.id.value,
                        original_filename=snap.original_filename,
                        source_format="xlsx",
                        connector_version=CONNECTOR_VERSION,
                        selection_required=discovery.selection_required,
                        date_system=discovery.date_system,
                        worksheets=discovery.worksheets,
                        default_config=default_cfg,
                        diagnostics=discovery.diagnostics,
                    )
    finally:
        lock.release()


def execute_materialization_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    snapshot_id: SnapshotId,
    connector_config: ConnectorConfig,
    request_id: str | None = None,
    logger: logging.Logger | None = None,
    fault_hook: Callable[[str], None] | None = None,
    cancel_event: threading.Event | None = None,
) -> MaterializationReceipt:
    """Verify source snapshot, run isolated worker, validate Parquet, and publish atomically."""
    if session_factory is None:
        raise ServiceUnavailableError("Metadata database is not initialized.")

    started_utc = dt.datetime.now(dt.UTC)
    mat_id = MaterializationId(f"mat_{uuid4().hex[:16]}")
    lock = WorkspaceIngestionLock(
        config.layout,
        operation_id=mat_id.value,
        idempotency_key=None,
        conflict_on_same_key=False,
    )
    try:
        lock.acquire()
    except IngestionBusyError as exc:
        raise ConnectorBusyError(
            "Another ingestion or connector operation is active for this workspace."
        ) from exc

    stage: StagedMaterializationWorkspace | None = None
    try:
        ds, snap, src_art = lookup_snapshot_by_id_tx(session_factory, snapshot_id)
        if ds is None or snap is None or src_art is None:
            raise ResourceNotFoundError(
                "Requested source snapshot was not found.",
                context={"entity_type": "source_snapshot"},
            )
        _assert_connector_dataset_available(session_factory, ds.id, is_mutation=True)
        if snap.source_format != connector_config.source_format:
            raise ConnectorValidationError(
                "Connector source_format does not match target source snapshot format.",
                context={"diagnostic_code": "FORMAT_MISMATCH"},
            )

        with open_verified_source_snapshot(
            config,
            session_factory,
            dataset_id=ds.id,
            snapshot_id=snap.id,
        ) as verified:
            config_fp = connector_config.config_fingerprint()
            config_json = json.dumps(
                connector_config.to_canonical_dict(), sort_keys=True, separators=(",", ":")
            )

            existing_mat, existing_art = lookup_succeeded_materialization_tx(
                session_factory,
                source_snapshot_id=snap.id,
                source_sha256_hex=verified.sha256_hex,
                config_fingerprint=config_fp,
                connector_version=connector_config.connector_version,
                canonical_version=connector_config.canonical_version,
            )
            if existing_mat is not None:
                if (
                    existing_art is None
                    or existing_art.category != str(ArtifactCategory.CANONICAL_DATASET)
                    or existing_art.dataset_id != ds.id
                    or existing_art.sha256_hex != existing_mat.derived_sha256_hex
                    or existing_art.byte_size != existing_mat.derived_byte_size
                ):
                    raise DataIntegrityError(
                        "Committed derived artifact metadata is missing or inconsistent."
                    )
                integrity = verify_file_integrity(
                    config.layout.root,
                    existing_art.relative_path,
                    expected_sha256=existing_art.sha256_hex,
                    expected_byte_size=existing_art.byte_size,
                )
                if integrity.status != IntegrityStatus.VALID:
                    raise DataIntegrityError(
                        "Previously committed derived Parquet failed integrity verification.",
                        context={"entity_type": "artifact"},
                    )
                if existing_mat.schema_json is None or existing_mat.provenance_json is None:
                    raise DataIntegrityError("Committed materialization metadata is incomplete.")
                parsed_schema = json.loads(existing_mat.schema_json)
                expected_cols = [str(c["name"]) for c in parsed_schema["columns"]]
                derived_abs = config.layout.root / existing_art.relative_path
                verify_parquet_roundtrip(
                    derived_abs,
                    expected_columns=expected_cols,
                    expected_row_count=existing_mat.row_count,
                )
                if logger is not None:
                    log_event(
                        logger,
                        logging.INFO,
                        "MATERIALIZATION_REUSED",
                        dataset_id=ds.id.value,
                        request_id=request_id,
                        metadata={
                            "stage": "materialization",
                            "status": "reused",
                            "format": snap.source_format,
                            "row_count": existing_mat.row_count,
                            "column_count": existing_mat.column_count,
                            "byte_size": existing_art.byte_size,
                            "event_outcome": "replayed",
                        },
                    )
                return MaterializationReceipt(
                    dataset_id=ds.id.value,
                    source_snapshot_id=snap.id.value,
                    materialization_id=existing_mat.id.value,
                    derived_artifact_id=existing_art.id.value,
                    connector_version=existing_mat.connector_version,
                    canonical_version=existing_mat.canonical_version,
                    config_fingerprint=existing_mat.config_fingerprint,
                    schema_fingerprint=existing_mat.schema_fingerprint or "",
                    row_count=existing_mat.row_count,
                    column_count=existing_mat.column_count,
                    canonical_data_format="parquet",
                    artifact_sha256_hex=existing_art.sha256_hex,
                    byte_size=existing_art.byte_size,
                    warning_summary=json.loads(existing_mat.diagnostics_json),
                    reused=True,
                    schema=parsed_schema,
                    provenance=json.loads(existing_mat.provenance_json),
                    sampled_peak_rss_bytes=None,
                    created_at_utc=existing_mat.created_at_utc,
                )

            check_disk_headroom(
                config.layout.staging_dir,
                required_additional_bytes=verified.byte_size,
                policy=config.ingestion_policy,
            )
            _trigger_fault(fault_hook, "before_staging")

            stage = StagedMaterializationWorkspace(
                config.layout,
                materialization_id=mat_id,
                source_format=snap.source_format,
                policy=config.ingestion_policy,
            )
            stage_dir = stage.open_staging()
            input_path = stage.prepare_verified_input_copy(
                verified.handle,
                expected_sha256=verified.sha256_hex,
                expected_byte_size=verified.byte_size,
            )
            _trigger_fault(fault_hook, "after_verified_input_copy")

        # Source snapshot handle is closed safely; worker sees only controlled staging input copy.
        assert stage.output_parquet_abs is not None
        try:
            worker_out = run_isolated_connector_worker(
                input_path=input_path,
                staging_dir=stage_dir,
                target_parquet_path=stage.output_parquet_abs,
                connector_config=connector_config,
                ingestion_policy=config.ingestion_policy,
                connector_policy=config.connector_policy,
                cancel_event=cancel_event,
                fault_hook=fault_hook,
            )
        except (
            ConnectorValidationError,
            ConnectorSelectionRequiredError,
            WorkerTimeoutError,
            WorkerFailedError,
        ) as exc:
            try:
                record_failed_materialization_tx(
                    session_factory,
                    materialization_id=mat_id,
                    dataset_id=ds.id,
                    source_snapshot_id=snap.id,
                    source_artifact_id=src_art.id,
                    source_sha256_hex=snap.sha256_hex,
                    connector_version=connector_config.connector_version,
                    canonical_version=connector_config.canonical_version,
                    source_format=snap.source_format,
                    config_fingerprint=config_fp,
                    config_json=config_json,
                    diagnostics_json=json.dumps(
                        {
                            "items": [
                                {
                                    "code": str(exc.context.get("diagnostic_code", str(exc.code))),
                                    "severity": "error",
                                    "message": exc.public_message,
                                }
                            ],
                            "omitted_count": 0,
                        },
                        separators=(",", ":"),
                    ),
                    error_code=str(exc.code),
                    created_at_utc=started_utc,
                    completed_at_utc=dt.datetime.now(dt.UTC),
                )
            except Exception:  # noqa: BLE001
                pass
            raise

        _trigger_fault(fault_hook, "after_worker_before_publication")

        # Independent parent roundtrip & checksum verification BEFORE publishing derived artifact
        expected_cols = [str(col["name"]) for col in worker_out.schema["columns"]]
        verify_parquet_roundtrip(
            stage.output_parquet_abs,
            expected_columns=expected_cols,
            expected_row_count=worker_out.row_count,
        )
        derived_chk = compute_file_integrity(config.layout.root, stage.output_parquet_rel)
        if derived_chk.byte_size > config.connector_policy.max_parquet_bytes:
            raise ConnectorValidationError(
                "Derived Parquet output exceeds configured maximum artifact byte limit."
            )

        derived_art_id = ArtifactId(f"art_{uuid4().hex[:16]}")
        derived_rel = build_owned_artifact_relative_path(
            ArtifactCategory.CANONICAL_DATASET,
            dataset_id=ds.id,
            artifact_id=derived_art_id,
            extension="parquet",
        ).as_posix()

        stage.write_ownership_manifest(
            dataset_id=ds.id,
            source_snapshot_id=snap.id,
            derived_artifact_id=derived_art_id,
            derived_sha256_hex=derived_chk.sha256_hex,
            derived_byte_size=derived_chk.byte_size,
        )
        stage.finalize_derived_parquet()
        _trigger_fault(fault_hook, "after_publication_before_commit")

        completed_utc = dt.datetime.now(dt.UTC)
        try:
            committed = commit_materialization_bundle_tx(
                session_factory,
                materialization_id=mat_id,
                dataset_id=ds.id,
                source_snapshot_id=snap.id,
                source_artifact_id=src_art.id,
                source_sha256_hex=snap.sha256_hex,
                derived_artifact_id=derived_art_id,
                derived_relative_path=derived_rel,
                derived_sha256_hex=derived_chk.sha256_hex,
                derived_byte_size=derived_chk.byte_size,
                connector_version=connector_config.connector_version,
                canonical_version=connector_config.canonical_version,
                source_format=snap.source_format,
                config_fingerprint=config_fp,
                config_json=config_json,
                schema_fingerprint=worker_out.schema_fingerprint,
                schema_json=json.dumps(worker_out.schema, sort_keys=True, separators=(",", ":")),
                provenance_json=json.dumps(
                    worker_out.provenance, sort_keys=True, separators=(",", ":")
                ),
                diagnostics_json=json.dumps(
                    worker_out.diagnostics, sort_keys=True, separators=(",", ":")
                ),
                row_count=worker_out.row_count,
                column_count=worker_out.column_count,
                created_at_utc=started_utc,
                completed_at_utc=completed_utc,
                before_commit_hook=fault_hook,
            )
        except Exception:
            try:
                verified_commit = lookup_committed_materialization_by_id_tx(session_factory, mat_id)
            except Exception:  # noqa: BLE001
                stage.preserve_artifact_on_ambiguous_commit = True
            else:
                if verified_commit is not None:
                    stage.sqlite_committed = True
                    stage.cleanup_after_commit()
            raise

        stage.sqlite_committed = True
        _trigger_fault(fault_hook, "after_commit_before_cleanup")
        stage.cleanup_after_commit()
        _trigger_fault(fault_hook, "after_commit_before_response")

        if logger is not None:
            log_event(
                logger,
                logging.INFO,
                "MATERIALIZATION_SUCCEEDED",
                dataset_id=ds.id.value,
                request_id=request_id,
                metadata={
                    "stage": "materialization",
                    "status": "materialized",
                    "format": snap.source_format,
                    "row_count": committed.row_count,
                    "column_count": committed.column_count,
                    "byte_size": derived_chk.byte_size,
                    "duration_ms": worker_out.duration_ms,
                    "event_outcome": "success",
                },
            )

        return MaterializationReceipt(
            dataset_id=ds.id.value,
            source_snapshot_id=snap.id.value,
            materialization_id=committed.id.value,
            derived_artifact_id=derived_art_id.value,
            connector_version=committed.connector_version,
            canonical_version=committed.canonical_version,
            config_fingerprint=committed.config_fingerprint,
            schema_fingerprint=committed.schema_fingerprint or worker_out.schema_fingerprint,
            row_count=committed.row_count,
            column_count=committed.column_count,
            canonical_data_format="parquet",
            artifact_sha256_hex=derived_chk.sha256_hex,
            byte_size=derived_chk.byte_size,
            warning_summary=worker_out.diagnostics,
            reused=False,
            schema=worker_out.schema,
            provenance=worker_out.provenance,
            sampled_peak_rss_bytes=worker_out.sampled_peak_rss_bytes,
            created_at_utc=committed.completed_at_utc,
        )
    except LighthouseError:
        if stage is not None:
            stage.rollback_uncommitted_files()
        raise
    except BaseException:
        if stage is not None:
            stage.rollback_uncommitted_files()
        raise
    finally:
        lock.release()


async def execute_materialization_async(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    snapshot_id: SnapshotId,
    connector_config: ConnectorConfig,
    request_id: str | None = None,
    logger: logging.Logger | None = None,
    fault_hook: Callable[[str], None] | None = None,
) -> MaterializationReceipt:
    """Async FastAPI boundary holding worker exit guarantee across asyncio cancellation."""
    cancel_event = threading.Event()
    worker_done = threading.Event()

    def _run() -> MaterializationReceipt:
        try:
            return execute_materialization_sync(
                config,
                session_factory,
                snapshot_id=snapshot_id,
                connector_config=connector_config,
                request_id=request_id,
                logger=logger,
                fault_hook=fault_hook,
                cancel_event=cancel_event,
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
