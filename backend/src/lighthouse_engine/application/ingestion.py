"""Production secure source-file ingestion orchestration and failure-injection hooks."""

from __future__ import annotations

import datetime as dt
import logging
import threading
from collections.abc import AsyncIterator, Callable, Iterable
from dataclasses import dataclass
from typing import Literal
from uuid import uuid4

from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.identifiers import ArtifactId, DatasetId, IngestionId, SnapshotId
from lighthouse_engine.domain.ingestion import (
    ValidatedSourceFilename,
    compute_ingestion_fingerprint,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    DeletionInProgressError,
    DeletionRecoveryBlockedError,
    EmptyUploadError,
    IdempotencyConflictError,
    PayloadTooLargeError,
    ResourceNotFoundError,
    ServiceUnavailableError,
)
from lighthouse_engine.infrastructure.database import (
    DbSessionFactory,
    commit_ingestion_bundle_tx,
    get_active_deletion_for_dataset_tx,
    has_recovery_blocked_deletion_tx,
    lookup_committed_artifact_tx,
    lookup_ingestion_and_dataset_tx,
)
from lighthouse_engine.infrastructure.logging import log_event
from lighthouse_engine.infrastructure.storage.artifacts import (
    ArtifactCategory,
    build_owned_artifact_relative_path,
)
from lighthouse_engine.infrastructure.storage.envelopes import validate_source_envelope
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    StagedIngestionWriter,
    WorkspaceIngestionLock,
    check_disk_headroom,
)
from lighthouse_engine.infrastructure.storage.integrity import (
    IntegrityStatus,
    verify_file_integrity,
)

FAILURE_BOUNDARIES: tuple[str, ...] = (
    "before_staging",
    "during_streaming",
    "after_staging_before_validation",
    "after_validation_before_finalization",
    "after_finalization_before_commit",
    "during_transaction_before_commit",
    "after_commit_before_cleanup",
    "after_commit_before_response",
)


@dataclass(frozen=True, slots=True)
class IngestionRequestSpec:
    """Validated non-content metadata required to run one ingestion operation."""

    validated_file: ValidatedSourceFilename
    dataset_name: str
    idempotency_key: str
    target_dataset_id: DatasetId | None = None
    declared_content_length: int | None = None
    request_id: str | None = None


@dataclass(frozen=True, slots=True)
class IngestionReceipt:
    """Public receipt returned upon committed or idempotently replayed source ingestion."""

    dataset_id: str
    snapshot_id: str
    artifact_id: str
    dataset_name: str
    original_filename: str
    source_format: Literal["csv", "xlsx"]
    byte_size: int
    sha256_hex: str
    created_at_utc: dt.datetime
    ingestion_status: Literal["accepted"]
    parsing_status: Literal["not_parsed"]
    idempotent_replay: bool


def _receipt_from_record(
    *,
    dataset_id: str,
    snapshot_id: str,
    artifact_id: str,
    dataset_name: str,
    original_filename: str,
    source_format: Literal["csv", "xlsx"],
    byte_size: int,
    sha256_hex: str,
    created_at_utc: dt.datetime,
    idempotent_replay: bool,
) -> IngestionReceipt:
    return IngestionReceipt(
        dataset_id=dataset_id,
        snapshot_id=snapshot_id,
        artifact_id=artifact_id,
        dataset_name=dataset_name,
        original_filename=original_filename,
        source_format=source_format,
        byte_size=byte_size,
        sha256_hex=sha256_hex,
        created_at_utc=created_at_utc,
        ingestion_status="accepted",
        parsing_status="not_parsed",
        idempotent_replay=idempotent_replay,
    )


def _trigger_fault(fault_hook: Callable[[str], None] | None, boundary: str) -> None:
    if fault_hook is not None:
        fault_hook(boundary)


def _ensure_deletion_allows_ingestion(
    session_factory: DbSessionFactory,
    spec: IngestionRequestSpec,
) -> None:
    if has_recovery_blocked_deletion_tx(session_factory):
        raise DeletionRecoveryBlockedError(
            "An unresolved deletion recovery operation blocks new ingestion mutations."
        )
    if spec.target_dataset_id is not None:
        active_del = get_active_deletion_for_dataset_tx(session_factory, spec.target_dataset_id)
        if active_del is not None:
            raise DeletionInProgressError(
                "Target dataset has an active deletion operation and cannot accept new snapshots.",
                context={"status": str(active_del.status)},
            )


def _preflight_checks(
    config: AppConfig,
    spec: IngestionRequestSpec,
) -> None:
    policy = config.ingestion_policy
    if spec.declared_content_length is not None:
        if spec.declared_content_length == 0:
            raise EmptyUploadError("Uploaded file must not be empty.")
        if spec.declared_content_length > policy.max_source_bytes:
            raise PayloadTooLargeError(
                "Declared Content-Length exceeds maximum allowed source size.",
                context={"max_bytes": policy.max_source_bytes},
            )

    expected_write = spec.declared_content_length or policy.stream_chunk_bytes
    check_disk_headroom(
        config.layout.staging_dir,
        required_additional_bytes=expected_write,
        policy=policy,
    )


def execute_ingestion_from_sync_chunks(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    spec: IngestionRequestSpec,
    chunks: Iterable[bytes],
    logger: logging.Logger | None = None,
    fault_hook: Callable[[str], None] | None = None,
) -> IngestionReceipt:
    """Synchronous ingestion entry point intended for unit, crash, and worker tests."""
    if session_factory is None:
        raise ServiceUnavailableError("Metadata database is not initialized.")

    operation_id = IngestionId(f"ingest_{uuid4().hex[:16]}")
    layout = config.layout

    with WorkspaceIngestionLock(
        layout,
        operation_id=operation_id.value,
        idempotency_key=spec.idempotency_key,
    ):
        _ensure_deletion_allows_ingestion(session_factory, spec)
        _preflight_checks(config, spec)
        _trigger_fault(fault_hook, "before_staging")

        stage = StagedIngestionWriter(
            layout,
            operation_id=operation_id,
            source_format=spec.validated_file.source_format,
            policy=config.ingestion_policy,
        )
        try:
            stage.open_staging()
            for idx, chunk in enumerate(chunks):
                if chunk:
                    stage.write_chunk(chunk)
                if idx == 0:
                    _trigger_fault(fault_hook, "during_streaming")

            if stage.byte_size == 0:
                raise EmptyUploadError("Uploaded source payload is empty.")

            sha256_hex, byte_size = stage.close_and_sync_stage()
            _trigger_fault(fault_hook, "after_staging_before_validation")

            return _validate_finalize_and_commit(
                config=config,
                session_factory=session_factory,
                spec=spec,
                operation_id=operation_id,
                stage=stage,
                sha256_hex=sha256_hex,
                byte_size=byte_size,
                logger=logger,
                fault_hook=fault_hook,
            )
        except Exception:
            stage.rollback_uncommitted_files()
            raise


async def execute_ingestion_from_async_stream(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    spec: IngestionRequestSpec,
    chunk_stream: AsyncIterator[bytes],
    logger: logging.Logger | None = None,
    fault_hook: Callable[[str], None] | None = None,
) -> IngestionReceipt:
    """Async streaming ingestion enforcing idle/total timeouts without full-body buffering."""
    import asyncio
    import time

    from lighthouse_engine.errors import RequestTimeoutError

    if session_factory is None:
        raise ServiceUnavailableError("Metadata database is not initialized.")

    policy = config.ingestion_policy
    operation_id = IngestionId(f"ingest_{uuid4().hex[:16]}")
    layout = config.layout

    lock = WorkspaceIngestionLock(
        layout,
        operation_id=operation_id.value,
        idempotency_key=spec.idempotency_key,
    )
    await asyncio.to_thread(lock.acquire)
    stage: StagedIngestionWriter | None = None
    try:
        await asyncio.to_thread(_ensure_deletion_allows_ingestion, session_factory, spec)
        await asyncio.to_thread(_preflight_checks, config, spec)
        _trigger_fault(fault_hook, "before_staging")

        stage = StagedIngestionWriter(
            layout,
            operation_id=operation_id,
            source_format=spec.validated_file.source_format,
            policy=policy,
        )
        await asyncio.to_thread(stage.open_staging)

        deadline = time.monotonic() + policy.max_upload_seconds
        wrote_any_chunk = False
        while True:
            remaining_total = deadline - time.monotonic()
            if remaining_total <= 0:
                raise RequestTimeoutError("Source file upload exceeded total duration limit.")
            chunk_budget = min(policy.idle_chunk_seconds, remaining_total)
            try:
                chunk = await asyncio.wait_for(chunk_stream.__anext__(), timeout=chunk_budget)
            except StopAsyncIteration:
                break
            except TimeoutError as exc:
                raise RequestTimeoutError("Source file upload timed out waiting for data.") from exc

            if chunk:
                await asyncio.to_thread(stage.write_chunk, chunk)
                if not wrote_any_chunk:
                    wrote_any_chunk = True
                    _trigger_fault(fault_hook, "during_streaming")

        if stage.byte_size == 0:
            raise EmptyUploadError("Uploaded source payload is empty.")

        sha256_hex, byte_size = await asyncio.to_thread(stage.close_and_sync_stage)
        _trigger_fault(fault_hook, "after_staging_before_validation")

        cancel_event = threading.Event()
        worker_done = threading.Event()

        def _run_worker() -> IngestionReceipt:
            try:
                return _validate_finalize_and_commit(
                    config=config,
                    session_factory=session_factory,
                    spec=spec,
                    operation_id=operation_id,
                    stage=stage,
                    sha256_hex=sha256_hex,
                    byte_size=byte_size,
                    logger=logger,
                    fault_hook=fault_hook,
                    cancel_event=cancel_event,
                )
            finally:
                worker_done.set()

        try:
            return await asyncio.to_thread(_run_worker)
        except BaseException:
            # Signal cooperative stop and ensure the OS thread finishes before cleanup/unlock.
            cancel_event.set()
            while not worker_done.is_set():
                try:
                    await asyncio.to_thread(worker_done.wait, 0.25)
                except BaseException:
                    worker_done.wait()
            raise
    except BaseException:
        if stage is not None:
            await asyncio.to_thread(stage.rollback_uncommitted_files)
        raise
    finally:
        await asyncio.to_thread(lock.release)


def _validate_finalize_and_commit(
    *,
    config: AppConfig,
    session_factory: DbSessionFactory,
    spec: IngestionRequestSpec,
    operation_id: IngestionId,
    stage: StagedIngestionWriter,
    sha256_hex: str,
    byte_size: int,
    logger: logging.Logger | None,
    fault_hook: Callable[[str], None] | None,
    cancel_event: threading.Event | None = None,
) -> IngestionReceipt:
    if stage.staged_file_abs is None:
        raise ServiceUnavailableError("Staged payload path is missing.")

    operation_scope = "add_snapshot" if spec.target_dataset_id is not None else "create_dataset"
    target_dataset_str = (
        spec.target_dataset_id.value if spec.target_dataset_id is not None else None
    )
    fingerprint = compute_ingestion_fingerprint(
        operation_scope=operation_scope,
        target_dataset_id=target_dataset_str,
        dataset_name=spec.dataset_name,
        original_filename=spec.validated_file.original_filename,
        source_format=spec.validated_file.source_format,
        sha256_hex=sha256_hex,
        byte_size=byte_size,
    )

    existing, existing_ds = lookup_ingestion_and_dataset_tx(
        session_factory,
        idempotency_key=spec.idempotency_key,
        target_dataset_id=spec.target_dataset_id,
    )
    if existing is not None:
        if existing.request_fingerprint != fingerprint:
            raise IdempotencyConflictError(
                "Idempotency-Key was already used for a different ingestion request."
            )
        committed_art = lookup_committed_artifact_tx(session_factory, existing.artifact_id)
        if (
            committed_art is None
            or committed_art.sha256_hex != existing.sha256_hex
            or committed_art.byte_size != existing.byte_size
        ):
            raise DataIntegrityError(
                "Committed artifact metadata for this idempotency key is missing or inconsistent."
            )
        integrity = verify_file_integrity(
            config.layout.root,
            committed_art.relative_path,
            expected_sha256=existing.sha256_hex,
            expected_byte_size=existing.byte_size,
        )
        if integrity.status != IntegrityStatus.VALID:
            raise DataIntegrityError(
                "Committed source snapshot artifact failed integrity verification on replay.",
                context={"entity_type": "artifact"},
            )
        stage.rollback_uncommitted_files()
        if logger is not None:
            log_event(
                logger,
                logging.INFO,
                "INGESTION_REPLAYED",
                dataset_id=existing.dataset_id.value,
                request_id=spec.request_id,
                metadata={
                    "stage": "ingestion",
                    "status": "replayed",
                    "format": existing.source_format,
                    "byte_size": existing.byte_size,
                    "event_outcome": "replayed",
                },
            )
        fmt: Literal["csv", "xlsx"] = "xlsx" if existing.source_format == "xlsx" else "csv"
        return _receipt_from_record(
            dataset_id=existing.dataset_id.value,
            snapshot_id=existing.snapshot_id.value,
            artifact_id=existing.artifact_id.value,
            dataset_name=existing.dataset_name,
            original_filename=existing.original_filename,
            source_format=fmt,
            byte_size=existing.byte_size,
            sha256_hex=existing.sha256_hex,
            created_at_utc=existing.created_at_utc,
            idempotent_replay=True,
        )

    if spec.target_dataset_id is not None and existing_ds is None:
        raise ResourceNotFoundError(
            "Target dataset was not found.",
            context={"entity_type": "dataset"},
        )

    validate_source_envelope(
        stage.staged_file_abs,
        source_format=spec.validated_file.source_format,
        policy=config.ingestion_policy,
        cancel_event=cancel_event,
    )
    _trigger_fault(fault_hook, "after_validation_before_finalization")

    dataset_id = spec.target_dataset_id or DatasetId(f"ds_{uuid4().hex[:16]}")
    snapshot_id = SnapshotId(f"snap_{uuid4().hex[:16]}")
    artifact_id = ArtifactId(f"art_{uuid4().hex[:16]}")

    stage.write_ownership_manifest(
        dataset_id=dataset_id,
        snapshot_id=snapshot_id,
        artifact_id=artifact_id,
    )
    stage.finalize_snapshot_artifact()
    _trigger_fault(fault_hook, "after_finalization_before_commit")

    final_rel = build_owned_artifact_relative_path(
        ArtifactCategory.SOURCE_SNAPSHOT,
        dataset_id=dataset_id,
        artifact_id=artifact_id,
        extension=spec.validated_file.source_format,
    ).as_posix()

    now_utc = dt.datetime.now(dt.UTC)
    committed_name: str
    try:
        committed_name = commit_ingestion_bundle_tx(
            session_factory,
            operation_id=operation_id,
            idempotency_key=spec.idempotency_key,
            request_fingerprint=fingerprint,
            operation_scope=operation_scope,
            create_new_dataset=(spec.target_dataset_id is None),
            dataset_id=dataset_id,
            dataset_name=spec.dataset_name,
            snapshot_id=snapshot_id,
            artifact_id=artifact_id,
            artifact_category=str(ArtifactCategory.SOURCE_SNAPSHOT),
            artifact_relative_path=final_rel,
            original_filename=spec.validated_file.original_filename,
            source_format=spec.validated_file.source_format,
            sha256_hex=sha256_hex,
            byte_size=byte_size,
            now_utc=now_utc,
            before_commit_hook=fault_hook,
        )
    except Exception:
        # Verify committed state using a fresh DB session before ever deleting finalized files.
        try:
            verified = lookup_committed_artifact_tx(session_factory, artifact_id)
        except Exception:  # noqa: BLE001
            stage.preserve_artifact_on_ambiguous_commit = True
        else:
            if verified is not None:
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
            "INGESTION_ACCEPTED",
            dataset_id=dataset_id.value,
            request_id=spec.request_id,
            metadata={
                "stage": "ingestion",
                "status": "accepted",
                "format": spec.validated_file.source_format,
                "byte_size": byte_size,
                "event_outcome": "success",
            },
        )

    return _receipt_from_record(
        dataset_id=dataset_id.value,
        snapshot_id=snapshot_id.value,
        artifact_id=artifact_id.value,
        dataset_name=committed_name,
        original_filename=spec.validated_file.original_filename,
        source_format=spec.validated_file.source_format,
        byte_size=byte_size,
        sha256_hex=sha256_hex,
        created_at_utc=now_utc,
        idempotent_replay=False,
    )
