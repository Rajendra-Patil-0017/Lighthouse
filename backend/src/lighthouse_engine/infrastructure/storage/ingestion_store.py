"""Workspace ingestion concurrency lock, disk headroom, exclusive staging, and recovery."""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import json
import os
import shutil
import stat
import sys
import threading
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import IO, Any, BinaryIO

from lighthouse_engine.config import AppConfig, IngestionPolicy, WorkspaceLayout
from lighthouse_engine.domain.connectors import CANONICAL_REPRESENTATION_VERSION
from lighthouse_engine.domain.deletion import ArtifactOwnershipCheck, ArtifactSafetyStatus
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    ExecutionId,
    IngestionId,
    MaterializationId,
    SnapshotId,
)
from lighthouse_engine.domain.metadata import (
    ArtifactIntegrityStatus,
    IntegrityVerificationLevel,
)
from lighthouse_engine.domain.models import SHA256_HEX_RE
from lighthouse_engine.errors import (
    DataIntegrityError,
    IdempotencyConflictError,
    IngestionBusyError,
    InsufficientStorageError,
    InvalidInputError,
    PayloadTooLargeError,
    ResourceNotFoundError,
    StateConflictError,
    StorageWriteFailedError,
    UnsafePathError,
)
from lighthouse_engine.infrastructure.database import (
    ArtifactRecord,
    ConnectorMaterializationRecord,
    DatasetRecord,
    DbSessionFactory,
    PipelineAuthorizationExecutionRecord,
    PipelineOutputArtifactInput,
    SourceSnapshotRecord,
    assess_pipeline_output_artifacts_tx,
    finish_pipeline_authorization_execution_tx,
    get_materialization_detail_bundle_tx,
    get_pipeline_authorization_execution_tx,
    list_committed_canonical_artifacts_tx,
    list_committed_materializations_with_artifacts_tx,
    list_committed_processed_output_artifacts_tx,
    list_committed_snapshot_artifacts_tx,
    list_committed_snapshots_with_artifacts_tx,
    list_incomplete_deletion_operations_tx,
    list_incomplete_pipeline_authorization_executions_tx,
    list_running_transformation_executions_tx,
    lookup_committed_artifact_tx,
    lookup_committed_snapshot_bundle_tx,
    mark_transformation_failed_tx,
    reconcile_pipeline_authorization_execution_tx,
)
from lighthouse_engine.infrastructure.paths import ensure_safe_relative_path, resolve_contained_path
from lighthouse_engine.infrastructure.storage.artifacts import (
    RESERVED_FUTURE_CATEGORIES,
    ArtifactCategory,
    _assert_no_case_collision,
    build_owned_artifact_relative_path,
    resolve_owned_artifact_path,
)
from lighthouse_engine.infrastructure.storage.integrity import (
    IntegrityStatus,
    copy_verified_file_to_destination,
    open_verified_file_handle,
    verify_file_integrity,
)

LOCK_FILENAME = ".ingest.lock"
MANIFEST_FILENAME = "manifest.json"
MANIFEST_RELPATH_PREFIX = "staging/"
PIPELINE_RECOVERY_MARKER_PREFIX = ".pipeline-recovery-"
PIPELINE_RECOVERY_MARKER_SUFFIX = ".json"

_PROCESS_LOCKS_GUARD = threading.Lock()
_PROCESS_WORKSPACE_LOCKS: dict[Path, threading.Lock] = {}


def _get_process_lock(workspace_root: Path) -> threading.Lock:
    resolved = workspace_root.resolve()
    with _PROCESS_LOCKS_GUARD:
        lock = _PROCESS_WORKSPACE_LOCKS.get(resolved)
        if lock is None:
            lock = threading.Lock()
            _PROCESS_WORKSPACE_LOCKS[resolved] = lock
        return lock


def _os_try_lock(handle: IO[bytes]) -> bool:
    if sys.platform == "win32":
        import msvcrt

        handle.seek(0)
        try:
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            return True
        except OSError:
            return False
    else:
        import fcntl

        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except OSError:
            return False


def _os_unlock(handle: IO[bytes]) -> None:
    if sys.platform == "win32":
        import msvcrt

        try:
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        except OSError:
            pass
    else:
        import fcntl

        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass


def _read_lock_holder_idempotency_key(lock_path: Path) -> str | None:
    try:
        with lock_path.open("rb") as handle:
            handle.seek(1)
            raw = handle.read(512).decode("utf-8", errors="ignore").strip("\x00\r\n ")
        if not raw:
            return None
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            key = parsed.get("idempotency_key")
            return key if isinstance(key, str) else None
    except (OSError, json.JSONDecodeError):
        return None
    return None


class WorkspaceIngestionLock:
    """Exclusive per-workspace ingestion lock combining thread mutex and OS advisory file lock."""

    def __init__(
        self,
        layout: WorkspaceLayout,
        *,
        operation_id: str,
        idempotency_key: str | None = None,
        conflict_on_same_key: bool = True,
    ) -> None:
        self._layout = layout
        self._operation_id = operation_id
        self._idempotency_key = idempotency_key
        self._conflict_on_same_key = conflict_on_same_key
        self._thread_lock = _get_process_lock(layout.root)
        self._thread_acquired = False
        self._file_handle: IO[bytes] | None = None

    def acquire(self) -> None:
        self._layout.staging_dir.mkdir(parents=True, exist_ok=True)
        lock_path = resolve_contained_path(
            self._layout.root,
            ensure_safe_relative_path(f"staging/{LOCK_FILENAME}"),
        )

        if not self._thread_lock.acquire(blocking=False):
            active_key = _read_lock_holder_idempotency_key(lock_path)
            if (
                self._conflict_on_same_key
                and self._idempotency_key is not None
                and active_key == self._idempotency_key
            ):
                raise IdempotencyConflictError(
                    "An ingestion with this idempotency key is already in progress."
                )
            raise IngestionBusyError(
                "Another ingestion operation is currently active for this workspace."
            )
        self._thread_acquired = True

        try:
            lock_flags = os.O_CREAT | os.O_RDWR
            if hasattr(os, "O_BINARY"):
                lock_flags |= os.O_BINARY
            lock_fd = os.open(lock_path, lock_flags, 0o600)
            handle = os.fdopen(lock_fd, "r+b", buffering=0)
            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write(b"\x00")
                handle.flush()
            if not _os_try_lock(handle):
                handle.close()
                active_key = _read_lock_holder_idempotency_key(lock_path)
                if (
                    self._conflict_on_same_key
                    and self._idempotency_key is not None
                    and active_key == self._idempotency_key
                ):
                    raise IdempotencyConflictError(
                        "An ingestion with this idempotency key is already in progress."
                    )
                raise IngestionBusyError(
                    "Another ingestion operation is currently active for this workspace."
                )
            self._file_handle = handle

            # Write advisory metadata starting at byte offset 1 (keeping byte 0 locked cleanly).
            meta = json.dumps(
                {
                    "operation_id": self._operation_id,
                    "idempotency_key": self._idempotency_key,
                },
                separators=(",", ":"),
            ).encode("utf-8")
            handle.seek(1)
            handle.truncate(1)
            handle.write(meta[:500])
            handle.flush()
        except Exception:
            self.release()
            raise

    def release(self) -> None:
        if self._file_handle is not None:
            try:
                self._file_handle.seek(1)
                self._file_handle.truncate(1)
                self._file_handle.flush()
            except OSError:
                pass
            _os_unlock(self._file_handle)
            try:
                self._file_handle.close()
            except OSError:
                pass
            self._file_handle = None
        if self._thread_acquired:
            self._thread_lock.release()
            self._thread_acquired = False

    def __enter__(self) -> WorkspaceIngestionLock:
        self.acquire()
        return self

    def __exit__(self, *_exc: object) -> None:
        self.release()


def check_disk_headroom(
    directory: Path,
    *,
    required_additional_bytes: int,
    policy: IngestionPolicy,
) -> None:
    """Verify advisory free disk space against required additional write and headroom."""
    try:
        usage = shutil.disk_usage(directory)
    except OSError as exc:
        raise StorageWriteFailedError(
            "Unable to inspect available workspace filesystem space.",
            internal_detail=type(exc).__name__,
        ) from exc

    needed = max(0, required_additional_bytes) + policy.min_free_disk_headroom_bytes
    if usage.free < needed:
        raise InsufficientStorageError(
            "Insufficient free workspace storage headroom to safely accept this file."
        )


def _write_all_fd(fd: int, data: bytes) -> None:
    view = memoryview(data)
    written = 0
    while written < len(view):
        written += os.write(fd, view[written:])


def _fsync_directory_best_effort(directory: Path) -> None:
    if sys.platform == "win32":
        return
    flags = os.O_RDONLY
    try:
        dir_fd = os.open(directory, flags)
    except OSError:
        return
    try:
        os.fsync(dir_fd)
    except OSError:
        pass
    finally:
        os.close(dir_fd)


class StagedIngestionWriter:
    """Bounded chunked writer creating an exclusively owned staged payload inside staging/."""

    def __init__(
        self,
        layout: WorkspaceLayout,
        *,
        operation_id: IngestionId,
        source_format: str,
        policy: IngestionPolicy,
    ) -> None:
        self.layout = layout
        self.operation_id = operation_id
        self.source_format = source_format
        self.policy = policy
        self.staging_dir_rel = ensure_safe_relative_path(f"staging/{operation_id.value}")
        self.staged_file_rel = ensure_safe_relative_path(
            f"staging/{operation_id.value}/payload.{source_format}"
        )
        self.manifest_rel = ensure_safe_relative_path(
            f"staging/{operation_id.value}/{MANIFEST_FILENAME}"
        )
        self.staging_dir_abs: Path | None = None
        self.staged_file_abs: Path | None = None
        self.final_file_rel: Path | None = None
        self.final_file_abs: Path | None = None
        self._fd: int | None = None
        self._digest = hashlib.sha256()
        self.byte_size = 0
        self.sha256_hex: str | None = None
        self._headroom_check_accumulator = 0
        self.sqlite_committed = False
        self.preserve_artifact_on_ambiguous_commit = False

    def open_staging(self) -> Path:
        """Reserve staging/ingest_<op>/ and open payload file with O_CREAT|O_EXCL."""
        self.layout.staging_dir.mkdir(parents=True, exist_ok=True)
        stage_dir = resolve_owned_artifact_path(self.layout, self.staging_dir_rel)
        try:
            stage_dir.mkdir(parents=False, exist_ok=False)
        except FileExistsError as exc:
            raise StateConflictError(
                "Ingestion staging directory already exists.",
                context={"entity_type": "staging"},
            ) from exc
        except OSError as exc:
            raise StorageWriteFailedError(
                "Could not reserve ingestion staging directory.",
                internal_detail=type(exc).__name__,
            ) from exc
        self.staging_dir_abs = stage_dir

        staged_target = resolve_owned_artifact_path(self.layout, self.staged_file_rel)
        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        try:
            self._fd = os.open(staged_target, flags, 0o600)
        except OSError as exc:
            raise StorageWriteFailedError(
                "Could not create exclusive ingestion staging file.",
                internal_detail=type(exc).__name__,
            ) from exc
        self.staged_file_abs = staged_target
        return staged_target

    def write_chunk(self, chunk: bytes) -> None:
        """Hash and write a single incoming chunk while enforcing exact max_source_bytes."""
        if not chunk:
            return
        if self._fd is None or self.staging_dir_abs is None:
            raise StorageWriteFailedError("Staging file is not open.")

        next_size = self.byte_size + len(chunk)
        if next_size > self.policy.max_source_bytes:
            raise PayloadTooLargeError(
                "Uploaded file exceeds maximum allowed source size.",
                context={"max_bytes": self.policy.max_source_bytes},
            )

        self._headroom_check_accumulator += len(chunk)
        if self._headroom_check_accumulator >= self.policy.stream_chunk_bytes:
            check_disk_headroom(
                self.staging_dir_abs,
                required_additional_bytes=len(chunk),
                policy=self.policy,
            )
            self._headroom_check_accumulator = 0

        try:
            _write_all_fd(self._fd, chunk)
        except OSError as exc:
            if exc.errno == errno.ENOSPC:
                raise InsufficientStorageError(
                    "Workspace storage ran out of space during ingestion."
                ) from exc
            raise StorageWriteFailedError(
                "Failed writing streamed upload chunk to workspace staging.",
                internal_detail=type(exc).__name__,
            ) from exc

        self._digest.update(chunk)
        self.byte_size = next_size

    def close_and_sync_stage(self) -> tuple[str, int]:
        """Flush, fsync, and close the staged payload file returning (sha256_hex, byte_size)."""
        if self._fd is not None:
            try:
                os.fsync(self._fd)
            except OSError as exc:
                if exc.errno == errno.ENOSPC:
                    raise InsufficientStorageError(
                        "Workspace storage ran out of space while flushing staged file."
                    ) from exc
                raise StorageWriteFailedError(
                    "Failed flushing staged file.",
                    internal_detail=type(exc).__name__,
                ) from exc
            finally:
                try:
                    os.close(self._fd)
                except OSError:
                    pass
                self._fd = None

        self.sha256_hex = self._digest.hexdigest()
        return self.sha256_hex, self.byte_size

    def write_ownership_manifest(
        self,
        *,
        dataset_id: DatasetId,
        snapshot_id: SnapshotId,
        artifact_id: ArtifactId,
    ) -> Path:
        """Persist explicit ownership manifest in staging BEFORE finalizing destination artifact."""
        if self.sha256_hex is None:
            raise StorageWriteFailedError("Staged payload must be closed before manifest creation.")

        final_rel = build_owned_artifact_relative_path(
            ArtifactCategory.SOURCE_SNAPSHOT,
            dataset_id=dataset_id,
            artifact_id=artifact_id,
            extension=self.source_format,
        )
        self.final_file_rel = final_rel
        manifest_abs = resolve_owned_artifact_path(self.layout, self.manifest_rel)
        payload = json.dumps(
            {
                "operation_id": self.operation_id.value,
                "dataset_id": dataset_id.value,
                "snapshot_id": snapshot_id.value,
                "artifact_id": artifact_id.value,
                "staged_relpath": self.staged_file_rel.as_posix(),
                "final_relpath": final_rel.as_posix(),
                "sha256_hex": self.sha256_hex,
                "byte_size": self.byte_size,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")

        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        try:
            fd = os.open(manifest_abs, flags, 0o600)
            try:
                _write_all_fd(fd, payload)
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError as exc:
            raise StorageWriteFailedError(
                "Could not write staging ownership manifest.",
                internal_detail=type(exc).__name__,
            ) from exc
        return manifest_abs

    def finalize_snapshot_artifact(self) -> Path:
        """Atomically reserve destination snapshot path without overwrite and verify integrity."""
        if self.staged_file_abs is None or self.final_file_rel is None or self.sha256_hex is None:
            raise StorageWriteFailedError("Staging session is incomplete before finalization.")

        final_target = publish_staged_file_exclusively(
            layout=self.layout,
            staged_file_abs=self.staged_file_abs,
            final_rel=self.final_file_rel,
            byte_size=self.byte_size,
            sha256_hex=self.sha256_hex,
            policy=self.policy,
            on_target_reserved=lambda p: setattr(self, "final_file_abs", p),
        )
        self.final_file_abs = final_target
        return final_target

    def cleanup_after_commit(self) -> None:
        """Remove temporary staging directory strictly AFTER SQLite metadata commit."""
        if self._fd is not None:
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = None
        if self.staging_dir_abs is not None and self.staging_dir_abs.exists():
            shutil.rmtree(self.staging_dir_abs, ignore_errors=True)

    def rollback_uncommitted_files(self) -> None:
        """Clean staged payload and uncommitted final artifact unless commit is uncertain."""
        if self.sqlite_committed or self.preserve_artifact_on_ambiguous_commit:
            return
        if self._fd is not None:
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = None
        if self.final_file_abs is not None and self.final_file_abs.exists():
            try:
                self.final_file_abs.unlink()
            except OSError:
                pass
        if self.staging_dir_abs is not None and self.staging_dir_abs.exists():
            shutil.rmtree(self.staging_dir_abs, ignore_errors=True)


def publish_staged_file_exclusively(
    *,
    layout: WorkspaceLayout,
    staged_file_abs: Path,
    final_rel: Path,
    byte_size: int,
    sha256_hex: str,
    policy: IngestionPolicy,
    on_target_reserved: Any | None = None,
) -> Path:
    """Place staged artifact at final_rel without overwrite via link or O_EXCL copy."""
    if staged_file_abs.is_symlink() or not staged_file_abs.is_file():
        raise StorageWriteFailedError(
            "Staged artifact is missing before exclusive publication.",
            internal_detail="MISSING",
        )
    try:
        staged_size = staged_file_abs.stat().st_size
    except OSError as exc:
        raise StorageWriteFailedError(
            "Staged artifact could not be inspected before exclusive publication.",
            internal_detail=type(exc).__name__,
        ) from exc
    if staged_size != byte_size:
        raise StorageWriteFailedError(
            "Staged artifact byte size disagrees before exclusive publication.",
            internal_detail="SIZE_MISMATCH",
        )

    final_target = resolve_owned_artifact_path(layout, final_rel)
    final_target.parent.mkdir(parents=True, exist_ok=True)
    final_target = resolve_owned_artifact_path(layout, final_rel)

    linked = False
    try:
        os.link(staged_file_abs, final_target)
        linked = True
        if callable(on_target_reserved):
            on_target_reserved(final_target)
    except FileExistsError as exc:
        raise StateConflictError(
            "Destination artifact already exists; refusing to overwrite.",
            context={"entity_type": "artifact"},
        ) from exc
    except OSError as exc:
        if exc.errno not in {errno.EXDEV, errno.EACCES, errno.EPERM}:
            raise StorageWriteFailedError(
                "Failed placing staged artifact.",
                internal_detail=type(exc).__name__,
            ) from exc

    if not linked:
        check_disk_headroom(
            final_target.parent,
            required_additional_bytes=byte_size,
            policy=policy,
        )
        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        try:
            dst_fd = os.open(final_target, flags, 0o600)
        except FileExistsError as exc:
            raise StateConflictError(
                "Destination artifact already exists; refusing to overwrite.",
                context={"entity_type": "artifact"},
            ) from exc
        except OSError as exc:
            raise StorageWriteFailedError(
                "Failed reserving destination artifact.",
                internal_detail=type(exc).__name__,
            ) from exc

        if callable(on_target_reserved):
            on_target_reserved(final_target)
        copy_ok = False
        try:
            with staged_file_abs.open("rb") as src:
                while True:
                    chunk = src.read(policy.stream_chunk_bytes)
                    if not chunk:
                        break
                    _write_all_fd(dst_fd, chunk)
            os.fsync(dst_fd)
            copy_ok = True
        except OSError as exc:
            if exc.errno == errno.ENOSPC:
                raise InsufficientStorageError(
                    "Workspace storage ran out of space while finalizing artifact."
                ) from exc
            raise StorageWriteFailedError(
                "Failed writing destination artifact.",
                internal_detail=type(exc).__name__,
            ) from exc
        finally:
            os.close(dst_fd)
            if not copy_ok and final_target.exists():
                try:
                    final_target.unlink()
                except OSError:
                    pass

    _fsync_directory_best_effort(final_target.parent)

    verification = verify_file_integrity(
        layout.root,
        final_rel,
        expected_sha256=sha256_hex,
        expected_byte_size=byte_size,
    )
    if verification.status != IntegrityStatus.VALID:
        if final_target.exists():
            try:
                final_target.unlink()
            except OSError:
                pass
        raise StorageWriteFailedError(
            "Finalized artifact failed post-write integrity verification.",
            internal_detail=str(verification.status),
        )
    return final_target


class StagedMaterializationWorkspace:
    """Exclusive staging workspace for verified source handoff and derived Parquet output."""

    def __init__(
        self,
        layout: WorkspaceLayout,
        *,
        materialization_id: MaterializationId,
        source_format: str,
        policy: IngestionPolicy,
    ) -> None:
        self.layout = layout
        self.materialization_id = materialization_id
        self.source_format = source_format
        self.policy = policy
        self.staging_dir_rel = ensure_safe_relative_path(f"staging/{materialization_id.value}")
        self.input_rel = ensure_safe_relative_path(
            f"staging/{materialization_id.value}/input.{source_format}"
        )
        self.output_parquet_rel = ensure_safe_relative_path(
            f"staging/{materialization_id.value}/canonical.parquet"
        )
        self.manifest_rel = ensure_safe_relative_path(
            f"staging/{materialization_id.value}/{MANIFEST_FILENAME}"
        )
        self.staging_dir_abs: Path | None = None
        self.input_abs: Path | None = None
        self.output_parquet_abs: Path | None = None
        self.final_file_rel: Path | None = None
        self.final_file_abs: Path | None = None
        self.derived_sha256_hex: str | None = None
        self.derived_byte_size: int = 0
        self.sqlite_committed = False
        self.preserve_artifact_on_ambiguous_commit = False

    def open_staging(self) -> Path:
        self.layout.staging_dir.mkdir(parents=True, exist_ok=True)
        stage_dir = resolve_owned_artifact_path(self.layout, self.staging_dir_rel)
        try:
            stage_dir.mkdir(parents=False, exist_ok=False)
        except FileExistsError as exc:
            raise StateConflictError(
                "Materialization staging directory already exists.",
                context={"entity_type": "staging"},
            ) from exc
        except OSError as exc:
            raise StorageWriteFailedError(
                "Could not reserve materialization staging directory.",
                internal_detail=type(exc).__name__,
            ) from exc
        self.staging_dir_abs = stage_dir
        self.input_abs = resolve_owned_artifact_path(self.layout, self.input_rel)
        self.output_parquet_abs = resolve_owned_artifact_path(self.layout, self.output_parquet_rel)
        return stage_dir

    def prepare_verified_input_copy(
        self,
        source_handle: BinaryIO,
        *,
        expected_sha256: str,
        expected_byte_size: int,
    ) -> Path:
        """Stream an already-verified open source handle into worker staging & re-verify hash."""
        if self.staging_dir_abs is None or self.input_abs is None:
            raise StorageWriteFailedError("Materialization staging is not open.")

        check_disk_headroom(
            self.staging_dir_abs,
            required_additional_bytes=expected_byte_size,
            policy=self.policy,
        )
        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        try:
            fd = os.open(self.input_abs, flags, 0o600)
        except OSError as exc:
            raise StorageWriteFailedError(
                "Could not create worker input copy in staging.",
                internal_detail=type(exc).__name__,
            ) from exc

        digest = hashlib.sha256()
        written = 0
        try:
            while True:
                chunk = source_handle.read(self.policy.stream_chunk_bytes)
                if not chunk:
                    break
                _write_all_fd(fd, chunk)
                digest.update(chunk)
                written += len(chunk)
            os.fsync(fd)
        except OSError as exc:
            if exc.errno == errno.ENOSPC:
                raise InsufficientStorageError(
                    "Workspace storage ran out of space preparing worker input."
                ) from exc
            raise StorageWriteFailedError(
                "Failed writing verified worker input copy.",
                internal_detail=type(exc).__name__,
            ) from exc
        finally:
            os.close(fd)

        if written != expected_byte_size or digest.hexdigest() != expected_sha256:
            raise DataIntegrityError(
                "Source bytes changed during verified worker input preparation.",
                context={"entity_type": "source_snapshot"},
            )
        return self.input_abs

    def write_ownership_manifest(
        self,
        *,
        dataset_id: DatasetId,
        source_snapshot_id: SnapshotId,
        derived_artifact_id: ArtifactId,
        derived_sha256_hex: str,
        derived_byte_size: int,
    ) -> Path:
        if self.output_parquet_abs is None:
            raise StorageWriteFailedError("Materialization workspace is not open.")
        final_rel = build_owned_artifact_relative_path(
            ArtifactCategory.CANONICAL_DATASET,
            dataset_id=dataset_id,
            artifact_id=derived_artifact_id,
            extension="parquet",
        )
        self.final_file_rel = final_rel
        self.derived_sha256_hex = derived_sha256_hex
        self.derived_byte_size = derived_byte_size

        manifest_abs = resolve_owned_artifact_path(self.layout, self.manifest_rel)
        payload = json.dumps(
            {
                "operation_type": "materialization",
                "materialization_id": self.materialization_id.value,
                "dataset_id": dataset_id.value,
                "source_snapshot_id": source_snapshot_id.value,
                "derived_artifact_id": derived_artifact_id.value,
                "final_relpath": final_rel.as_posix(),
                "sha256_hex": derived_sha256_hex,
                "byte_size": derived_byte_size,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")

        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        try:
            fd = os.open(manifest_abs, flags, 0o600)
            try:
                _write_all_fd(fd, payload)
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError as exc:
            raise StorageWriteFailedError(
                "Could not write materialization ownership manifest.",
                internal_detail=type(exc).__name__,
            ) from exc
        return manifest_abs

    def finalize_derived_parquet(self) -> Path:
        if (
            self.output_parquet_abs is None
            or self.final_file_rel is None
            or self.derived_sha256_hex is None
        ):
            raise StorageWriteFailedError(
                "Derived Parquet staging is incomplete before publication."
            )
        final_target = publish_staged_file_exclusively(
            layout=self.layout,
            staged_file_abs=self.output_parquet_abs,
            final_rel=self.final_file_rel,
            byte_size=self.derived_byte_size,
            sha256_hex=self.derived_sha256_hex,
            policy=self.policy,
            on_target_reserved=lambda p: setattr(self, "final_file_abs", p),
        )
        self.final_file_abs = final_target
        return final_target

    def cleanup_after_commit(self) -> None:
        if self.staging_dir_abs is not None and self.staging_dir_abs.exists():
            shutil.rmtree(self.staging_dir_abs, ignore_errors=True)

    def rollback_uncommitted_files(self) -> None:
        if self.sqlite_committed or self.preserve_artifact_on_ambiguous_commit:
            return
        if self.final_file_abs is not None and self.final_file_abs.exists():
            try:
                self.final_file_abs.unlink()
            except OSError:
                pass
        if self.staging_dir_abs is not None and self.staging_dir_abs.exists():
            shutil.rmtree(self.staging_dir_abs, ignore_errors=True)


class StagedTransformationWorkspace:
    """Exclusive staging & multi-artifact publication workspace for Part 3.3.4 transformations."""

    def __init__(
        self,
        layout: WorkspaceLayout,
        *,
        execution_id: ExecutionId,
        policy: IngestionPolicy,
    ) -> None:
        self.layout = layout
        self.execution_id = execution_id
        self.policy = policy
        prefix = f"tx_{execution_id.value}"
        self.staging_dir_rel = ensure_safe_relative_path(f"staging/{prefix}")
        self.input_parquet_rel = ensure_safe_relative_path(f"staging/{prefix}/input.parquet")
        self.output_parquet_rel = ensure_safe_relative_path(f"staging/{prefix}/output.parquet")
        self.lineage_parquet_rel = ensure_safe_relative_path(f"staging/{prefix}/lineage.parquet")
        self.manifest_rel = ensure_safe_relative_path(f"staging/{prefix}/{MANIFEST_FILENAME}")
        self.staging_dir_abs: Path | None = None
        self.input_parquet_abs: Path | None = None
        self.output_parquet_abs: Path | None = None
        self.lineage_parquet_abs: Path | None = None
        self.published_entries: list[tuple[Path, str, int, Path]] = []
        self.final_files_abs: list[Path] = []
        self.sqlite_committed: bool = False
        self.preserve_artifact_on_ambiguous_commit: bool = False

    def __enter__(self) -> StagedTransformationWorkspace:
        self.layout.staging_dir.mkdir(parents=True, exist_ok=True)
        stage_dir = resolve_owned_artifact_path(self.layout, self.staging_dir_rel)
        try:
            stage_dir.mkdir(exist_ok=False)
        except OSError as exc:
            raise StorageWriteFailedError(
                "Could not reserve transformation staging directory.",
                internal_detail=type(exc).__name__,
            ) from exc
        self.staging_dir_abs = stage_dir
        self.input_parquet_abs = resolve_owned_artifact_path(self.layout, self.input_parquet_rel)
        self.output_parquet_abs = resolve_owned_artifact_path(self.layout, self.output_parquet_rel)
        self.lineage_parquet_abs = resolve_owned_artifact_path(
            self.layout, self.lineage_parquet_rel
        )
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        if not self.sqlite_committed and not self.preserve_artifact_on_ambiguous_commit:
            self.rollback_uncommitted_files()

    def prepare_verified_input(
        self,
        *,
        derived_artifact_relpath: str,
        expected_sha256: str,
        expected_byte_size: int,
    ) -> Path:
        if self.staging_dir_abs is None or self.input_parquet_abs is None:
            raise StorageWriteFailedError("Transformation staging workspace is not open.")
        check_disk_headroom(
            self.staging_dir_abs,
            required_additional_bytes=expected_byte_size * 2,
            policy=self.policy,
        )
        copy_verified_file_to_destination(
            self.layout.root,
            derived_artifact_relpath,
            destination_path=self.input_parquet_abs,
            expected_sha256=expected_sha256,
            expected_byte_size=expected_byte_size,
            chunk_size=self.policy.stream_chunk_bytes,
        )
        return self.input_parquet_abs

    def write_ownership_manifest(
        self,
        *,
        dataset_id: DatasetId,
        output_artifact_id: ArtifactId,
        output_sha256_hex: str,
        output_byte_size: int,
        lineage_artifact_id: ArtifactId | None,
        lineage_sha256_hex: str | None,
        lineage_byte_size: int,
    ) -> tuple[Path, Path | None]:
        if self.output_parquet_abs is None or self.lineage_parquet_abs is None:
            raise StorageWriteFailedError("Transformation workspace is not open.")

        out_rel = build_owned_artifact_relative_path(
            ArtifactCategory.PROCESSED_OUTPUT,
            dataset_id=dataset_id,
            artifact_id=output_artifact_id,
            extension="parquet",
            execution_id=self.execution_id,
        )
        entries: list[tuple[Path, str, int, Path]] = [
            (self.output_parquet_abs, output_sha256_hex, output_byte_size, out_rel)
        ]
        manifest_items: list[dict[str, Any]] = [
            {
                "artifact_id": output_artifact_id.value,
                "final_relpath": out_rel.as_posix(),
                "sha256_hex": output_sha256_hex,
                "byte_size": output_byte_size,
            }
        ]
        lin_rel: Path | None = None
        if lineage_artifact_id is not None and lineage_sha256_hex is not None:
            lin_rel = build_owned_artifact_relative_path(
                ArtifactCategory.PROCESSED_OUTPUT,
                dataset_id=dataset_id,
                artifact_id=lineage_artifact_id,
                extension="parquet",
                execution_id=self.execution_id,
            )
            entries.append(
                (self.lineage_parquet_abs, lineage_sha256_hex, lineage_byte_size, lin_rel)
            )
            manifest_items.append(
                {
                    "artifact_id": lineage_artifact_id.value,
                    "final_relpath": lin_rel.as_posix(),
                    "sha256_hex": lineage_sha256_hex,
                    "byte_size": lineage_byte_size,
                }
            )
        self.published_entries = entries

        manifest_abs = resolve_owned_artifact_path(self.layout, self.manifest_rel)
        payload = json.dumps(
            {
                "operation_type": "transformation",
                "execution_id": self.execution_id.value,
                "dataset_id": dataset_id.value,
                "artifacts": manifest_items,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        try:
            fd = os.open(manifest_abs, flags, 0o600)
            try:
                _write_all_fd(fd, payload)
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError as exc:
            raise StorageWriteFailedError(
                "Could not write transformation ownership manifest.",
                internal_detail=type(exc).__name__,
            ) from exc
        return out_rel, lin_rel

    def publish_outputs(self, *, fault_hook: Any | None = None) -> None:
        if not self.published_entries:
            raise StorageWriteFailedError(
                "Transformation ownership manifest missing before publish."
            )
        for idx, (staged_abs, sha256_hex, byte_size, final_rel) in enumerate(
            self.published_entries
        ):
            if idx == 1 and callable(fault_hook):
                fault_hook("between_output_and_lineage_publication")
            final_target = publish_staged_file_exclusively(
                layout=self.layout,
                staged_file_abs=staged_abs,
                final_rel=final_rel,
                byte_size=byte_size,
                sha256_hex=sha256_hex,
                policy=self.policy,
                on_target_reserved=lambda p: self.final_files_abs.append(p),
            )
            if final_target not in self.final_files_abs:
                self.final_files_abs.append(final_target)

    def cleanup_after_commit(self) -> None:
        if self.staging_dir_abs is not None and self.staging_dir_abs.exists():
            shutil.rmtree(self.staging_dir_abs, ignore_errors=True)

    def rollback_uncommitted_files(self) -> None:
        if self.sqlite_committed or self.preserve_artifact_on_ambiguous_commit:
            return
        for path in self.final_files_abs:
            if path.exists():
                try:
                    path.unlink()
                    if not any(path.parent.iterdir()):
                        path.parent.rmdir()
                except OSError:
                    pass
        if self.staging_dir_abs is not None and self.staging_dir_abs.exists():
            shutil.rmtree(self.staging_dir_abs, ignore_errors=True)


class StagedPipelineWorkspace:
    """Exclusive staging and non-canonical publication workspace for Part 4.2 pipeline runs."""

    def __init__(
        self,
        layout: WorkspaceLayout,
        *,
        execution_id: ExecutionId,
        policy: IngestionPolicy,
    ) -> None:
        self.layout = layout
        self.execution_id = execution_id
        self.policy = policy
        prefix = f"pipex_{execution_id.value}"
        self.staging_dir_rel = ensure_safe_relative_path(f"staging/{prefix}")
        self.input_parquet_rel = ensure_safe_relative_path(f"staging/{prefix}/input.parquet")
        self.output_parquet_rel = ensure_safe_relative_path(f"staging/{prefix}/output.parquet")
        self.manifest_rel = ensure_safe_relative_path(f"staging/{prefix}/{MANIFEST_FILENAME}")
        self.staging_dir_abs: Path | None = None
        self.input_parquet_abs: Path | None = None
        self.output_parquet_abs: Path | None = None
        self.published_entries: list[tuple[Path, str, int, Path]] = []
        self.final_files_abs: list[Path] = []
        self.completed: bool = False
        self.rollback_attempted: bool = False
        self.sqlite_committed: bool = False
        self.preserve_artifact_on_ambiguous_commit: bool = False

    def __enter__(self) -> StagedPipelineWorkspace:
        self.layout.staging_dir.mkdir(parents=True, exist_ok=True)
        stage_dir = resolve_owned_artifact_path(self.layout, self.staging_dir_rel)
        try:
            stage_dir.mkdir(exist_ok=False)
        except OSError as exc:
            raise StorageWriteFailedError(
                "Could not reserve pipeline staging directory.",
                internal_detail=type(exc).__name__,
            ) from exc
        self.staging_dir_abs = stage_dir
        self.input_parquet_abs = resolve_owned_artifact_path(self.layout, self.input_parquet_rel)
        self.output_parquet_abs = resolve_owned_artifact_path(self.layout, self.output_parquet_rel)
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        if not self.completed and not self.rollback_attempted:
            self.rollback_uncommitted_files()

    def prepare_verified_input(
        self,
        *,
        derived_artifact_relpath: str,
        expected_sha256: str,
        expected_byte_size: int,
    ) -> Path:
        if self.staging_dir_abs is None or self.input_parquet_abs is None:
            raise StorageWriteFailedError("Pipeline staging workspace is not open.")
        check_disk_headroom(
            self.staging_dir_abs,
            required_additional_bytes=expected_byte_size * 2,
            policy=self.policy,
        )
        copy_verified_file_to_destination(
            self.layout.root,
            derived_artifact_relpath,
            destination_path=self.input_parquet_abs,
            expected_sha256=expected_sha256,
            expected_byte_size=expected_byte_size,
            chunk_size=self.policy.stream_chunk_bytes,
        )
        return self.input_parquet_abs

    def write_ownership_manifest(
        self,
        *,
        dataset_id: DatasetId,
        output_artifact_id: ArtifactId,
        output_sha256_hex: str,
        output_byte_size: int,
        sidecar_entries: Sequence[tuple[ArtifactId, str, str, int]] = (),
    ) -> tuple[Path, tuple[Path, ...]]:
        if self.staging_dir_abs is None or self.output_parquet_abs is None:
            raise StorageWriteFailedError("Pipeline staging workspace is not open.")

        out_rel = build_owned_artifact_relative_path(
            ArtifactCategory.PROCESSED_OUTPUT,
            dataset_id=dataset_id,
            artifact_id=output_artifact_id,
            extension="parquet",
            execution_id=self.execution_id,
        )
        entries: list[tuple[Path, str, int, Path]] = [
            (self.output_parquet_abs, output_sha256_hex, output_byte_size, out_rel)
        ]
        manifest_items: list[dict[str, Any]] = [
            {
                "artifact_id": output_artifact_id.value,
                "final_relpath": out_rel.as_posix(),
                "sha256_hex": output_sha256_hex,
                "byte_size": output_byte_size,
            }
        ]
        sidecar_rels: list[Path] = []
        for lin_art_id, staged_relname, lin_sha, lin_size in sidecar_entries:
            staged_sidecar_rel = ensure_safe_relative_path(
                f"{self.staging_dir_rel.as_posix()}/{staged_relname}"
            )
            staged_sidecar_abs = resolve_owned_artifact_path(self.layout, staged_sidecar_rel)
            final_lin_rel = build_owned_artifact_relative_path(
                ArtifactCategory.PROCESSED_OUTPUT,
                dataset_id=dataset_id,
                artifact_id=lin_art_id,
                extension="parquet",
                execution_id=self.execution_id,
            )
            entries.append((staged_sidecar_abs, lin_sha, lin_size, final_lin_rel))
            sidecar_rels.append(final_lin_rel)
            manifest_items.append(
                {
                    "artifact_id": lin_art_id.value,
                    "final_relpath": final_lin_rel.as_posix(),
                    "sha256_hex": lin_sha,
                    "byte_size": lin_size,
                }
            )
        self.published_entries = entries

        manifest_abs = resolve_owned_artifact_path(self.layout, self.manifest_rel)
        payload = json.dumps(
            {
                "operation_type": "pipeline_execution",
                "execution_id": self.execution_id.value,
                "dataset_id": dataset_id.value,
                "artifacts": manifest_items,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        try:
            fd = os.open(manifest_abs, flags, 0o600)
            try:
                _write_all_fd(fd, payload)
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError as exc:
            raise StorageWriteFailedError(
                "Could not write pipeline ownership manifest.",
                internal_detail=type(exc).__name__,
            ) from exc
        return out_rel, tuple(sidecar_rels)

    def publish_outputs(self, *, fault_hook: Any | None = None) -> None:
        if not self.published_entries:
            raise StorageWriteFailedError("Pipeline ownership manifest missing before publish.")
        for idx, (staged_abs, sha256_hex, byte_size, final_rel) in enumerate(
            self.published_entries
        ):
            if idx == 1 and callable(fault_hook):
                fault_hook("between_pipeline_output_and_lineage_publication")
            final_target = publish_staged_file_exclusively(
                layout=self.layout,
                staged_file_abs=staged_abs,
                final_rel=final_rel,
                byte_size=byte_size,
                sha256_hex=sha256_hex,
                policy=self.policy,
                on_target_reserved=lambda p: self.final_files_abs.append(p),
            )
            if final_target not in self.final_files_abs:
                self.final_files_abs.append(final_target)

    def cleanup_after_commit(self) -> None:
        if self.staging_dir_abs is not None and self.staging_dir_abs.exists():
            try:
                shutil.rmtree(self.staging_dir_abs)
            except OSError as exc:
                raise StorageWriteFailedError(
                    "Could not remove pipeline execution staging data.",
                    internal_detail=type(exc).__name__,
                ) from exc
        self.completed = True

    def write_pipeline_recovery_marker(
        self,
        *,
        auth_nonce_sha256: str,
        dataset_id: DatasetId,
        artifacts: Sequence[PipelineOutputArtifactInput],
    ) -> None:
        if (
            not isinstance(auth_nonce_sha256, str)
            or len(auth_nonce_sha256) != 64
            or any(ch not in "0123456789abcdef" for ch in auth_nonce_sha256)
        ):
            raise StorageWriteFailedError(
                "Pipeline recovery marker authorization identity is invalid.",
            )
        if not artifacts:
            raise StorageWriteFailedError("Pipeline recovery marker requires artifacts.")

        marker_items: list[dict[str, object]] = []
        seen_ids: set[str] = set()
        seen_paths: set[str] = set()
        for artifact in artifacts:
            artifact_id = str(artifact.artifact_id)
            expected_path = build_owned_artifact_relative_path(
                ArtifactCategory.PROCESSED_OUTPUT,
                dataset_id=dataset_id,
                artifact_id=artifact.artifact_id,
                extension="parquet",
                execution_id=self.execution_id,
            ).as_posix()
            if (
                artifact.relative_path != expected_path
                or not SHA256_HEX_RE.fullmatch(artifact.sha256_hex)
                or isinstance(artifact.byte_size, bool)
                or not isinstance(artifact.byte_size, int)
                or artifact.byte_size < 0
                or artifact_id in seen_ids
                or artifact.relative_path in seen_paths
            ):
                raise StorageWriteFailedError(
                    "Pipeline recovery marker artifact metadata is invalid.",
                )
            seen_ids.add(artifact_id)
            seen_paths.add(artifact.relative_path)
            marker_items.append(
                {
                    "artifact_id": artifact_id,
                    "final_relpath": artifact.relative_path,
                    "sha256_hex": artifact.sha256_hex,
                    "byte_size": artifact.byte_size,
                }
            )

        marker_name = (
            f"{PIPELINE_RECOVERY_MARKER_PREFIX}"
            f"{self.execution_id.value}{PIPELINE_RECOVERY_MARKER_SUFFIX}"
        )
        marker_path = self.layout.staging_dir / marker_name
        temp_path = marker_path.with_name(marker_path.name + ".tmp")
        payload = json.dumps(
            {
                "record_type": "pipeline_cleanup_complete_v1",
                "execution_id": self.execution_id.value,
                "dataset_id": dataset_id.value,
                "auth_nonce_sha256": auth_nonce_sha256,
                "artifacts": marker_items,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        try:
            if temp_path.exists():
                temp_path.unlink()
            fd = os.open(temp_path, flags, 0o600)
            try:
                _write_all_fd(fd, payload)
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(temp_path, marker_path)
            _fsync_directory_best_effort(self.layout.staging_dir)
        except OSError as exc:
            raise StorageWriteFailedError(
                "Could not write pipeline cleanup recovery marker.",
                internal_detail=type(exc).__name__,
            ) from exc

    def remove_pipeline_recovery_marker(self) -> None:
        marker_name = (
            f"{PIPELINE_RECOVERY_MARKER_PREFIX}"
            f"{self.execution_id.value}{PIPELINE_RECOVERY_MARKER_SUFFIX}"
        )
        marker_path = self.layout.staging_dir / marker_name
        if marker_path.is_symlink():
            return
        if marker_path.exists():
            try:
                marker_path.unlink()
                _fsync_directory_best_effort(self.layout.staging_dir)
            except OSError:
                return

    def rollback_uncommitted_files(self) -> None:
        if self.completed or self.sqlite_committed or self.preserve_artifact_on_ambiguous_commit:
            return
        self.rollback_attempted = True
        cleanup_errors: list[OSError] = []
        output_cleanup_failed = False
        for path in self.final_files_abs:
            if path.exists():
                try:
                    path.unlink()
                    if not any(path.parent.iterdir()):
                        path.parent.rmdir()
                except OSError as exc:
                    cleanup_errors.append(exc)
                    output_cleanup_failed = True
        if (
            not output_cleanup_failed
            and self.staging_dir_abs is not None
            and self.staging_dir_abs.exists()
        ):
            try:
                shutil.rmtree(self.staging_dir_abs)
            except OSError as exc:
                cleanup_errors.append(exc)
        if cleanup_errors:
            raise StorageWriteFailedError(
                "Could not fully roll back pipeline execution files.",
                internal_detail=",".join(type(exc).__name__ for exc in cleanup_errors),
            ) from cleanup_errors[0]


@dataclass(frozen=True, slots=True)
class ReconciliationReport:
    """Summary of idempotent interrupted-ingestion reconciliation."""

    skipped_busy: bool
    cleaned_staging_dirs: int
    cleaned_uncommitted_artifacts: int
    cleaned_postcommit_remnants: int
    integrity_failures: tuple[str, ...]
    reconciled_deletion_rollbacks: int = 0
    reconciled_deletion_purges: int = 0
    reconciled_pipeline_execution_failures: int = 0
    indeterminate_pipeline_executions: int = 0

    @property
    def storage_healthy(self) -> bool:
        return not self.integrity_failures


def _is_worker_lock_active(worker_lock_path: Path) -> bool:
    """Return True if an OS process currently holds the byte-0 advisory lock on .worker.lock."""
    if not worker_lock_path.is_file() or worker_lock_path.is_symlink():
        return False
    try:
        with worker_lock_path.open("r+b", buffering=0) as handle:
            if not _os_try_lock(handle):
                return True
            _os_unlock(handle)
            return False
    except OSError:
        return True


def _is_process_active(process_id: int | None) -> bool:
    """Conservatively check a persisted worker PID when its staging lock is not yet visible."""
    if process_id is None or process_id <= 0:
        return False
    try:
        os.kill(process_id, 0)
    except ProcessLookupError:
        return False
    except OSError:
        return True
    return True


def _parse_manifest_safely(manifest_path: Path) -> dict[str, Any] | None:
    try:
        raw = manifest_path.read_text(encoding="utf-8")
        data = json.loads(raw)
        if not isinstance(data, dict):
            return None
        return data
    except (OSError, json.JSONDecodeError, UnicodeDecodeError):
        return None


def _pipeline_recovery_marker_path(layout: WorkspaceLayout, execution_id: ExecutionId) -> Path:
    return (
        layout.staging_dir
        / f"{PIPELINE_RECOVERY_MARKER_PREFIX}{execution_id.value}{PIPELINE_RECOVERY_MARKER_SUFFIX}"
    )


def remove_pipeline_recovery_marker(layout: WorkspaceLayout, execution_id: ExecutionId) -> None:
    marker_path = _pipeline_recovery_marker_path(layout, execution_id)
    if marker_path.is_symlink():
        return
    if marker_path.exists():
        try:
            marker_path.unlink()
            _fsync_directory_best_effort(layout.staging_dir)
        except OSError:
            return


def _parse_pipeline_recovery_marker(
    layout: WorkspaceLayout,
    execution_id: ExecutionId,
) -> tuple[str, DatasetId, tuple[PipelineOutputArtifactInput, ...]] | None:
    marker_path = _pipeline_recovery_marker_path(layout, execution_id)
    if not marker_path.is_file() or marker_path.is_symlink() or marker_path.is_junction():
        return None
    try:
        raw = json.loads(marker_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeDecodeError):
        return None
    if not isinstance(raw, dict) or set(raw) != {
        "record_type",
        "execution_id",
        "dataset_id",
        "auth_nonce_sha256",
        "artifacts",
    }:
        return None
    if raw.get("record_type") != "pipeline_cleanup_complete_v1":
        return None
    if raw.get("execution_id") != execution_id.value:
        return None
    auth_nonce = raw.get("auth_nonce_sha256")
    if (
        not isinstance(auth_nonce, str)
        or len(auth_nonce) != 64
        or any(ch not in "0123456789abcdef" for ch in auth_nonce)
    ):
        return None
    try:
        dataset_id = DatasetId(str(raw["dataset_id"]))
    except (KeyError, InvalidInputError):
        return None
    raw_artifacts = raw.get("artifacts")
    if not isinstance(raw_artifacts, list) or not raw_artifacts:
        return None
    artifacts: list[PipelineOutputArtifactInput] = []
    seen_ids: set[str] = set()
    seen_paths: set[str] = set()
    for item in raw_artifacts:
        if not isinstance(item, dict) or set(item) != {
            "artifact_id",
            "final_relpath",
            "sha256_hex",
            "byte_size",
        }:
            return None
        try:
            artifact_id = ArtifactId(str(item["artifact_id"]))
            relative_path = str(item["final_relpath"])
            sha256_hex = str(item["sha256_hex"])
            byte_size = item["byte_size"]
            expected_path = build_owned_artifact_relative_path(
                ArtifactCategory.PROCESSED_OUTPUT,
                dataset_id=dataset_id,
                artifact_id=artifact_id,
                extension="parquet",
                execution_id=execution_id,
            ).as_posix()
        except (InvalidInputError, UnsafePathError):
            return None
        if (
            relative_path != expected_path
            or not SHA256_HEX_RE.fullmatch(sha256_hex)
            or isinstance(byte_size, bool)
            or not isinstance(byte_size, int)
            or byte_size < 0
            or artifact_id.value in seen_ids
            or relative_path in seen_paths
        ):
            return None
        seen_ids.add(artifact_id.value)
        seen_paths.add(relative_path)
        artifacts.append(
            PipelineOutputArtifactInput(
                artifact_id=artifact_id,
                relative_path=relative_path,
                sha256_hex=sha256_hex,
                byte_size=byte_size,
            )
        )
    return auth_nonce, dataset_id, tuple(artifacts)


def _pipeline_recovery_files_valid(
    layout: WorkspaceLayout,
    artifacts: Sequence[PipelineOutputArtifactInput],
) -> bool:
    for artifact in artifacts:
        target = resolve_owned_artifact_path(layout, artifact.relative_path)
        try:
            target_stat = target.lstat()
        except OSError:
            return False
        if (
            stat.S_ISLNK(target_stat.st_mode)
            or target.is_junction()
            or not stat.S_ISREG(target_stat.st_mode)
            or target_stat.st_nlink != 1
        ):
            return False
        verification = verify_file_integrity(
            layout.root,
            artifact.relative_path,
            expected_sha256=artifact.sha256_hex,
            expected_byte_size=artifact.byte_size,
        )
        if verification.status != IntegrityStatus.VALID:
            return False
    return True


def _pipeline_manifest_matches_execution(
    manifest: dict[str, Any] | None,
    *,
    execution_id: ExecutionId,
    dataset_id: DatasetId,
) -> bool:
    if (
        manifest is None
        or manifest.get("operation_type") != "pipeline_execution"
        or manifest.get("execution_id") != execution_id.value
        or manifest.get("dataset_id") != dataset_id.value
    ):
        return False
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list) or not artifacts:
        return False
    seen_artifact_ids: set[str] = set()
    seen_paths: set[str] = set()
    for item in artifacts:
        if not isinstance(item, dict):
            return False
        artifact_id_raw = item.get("artifact_id")
        final_relpath = item.get("final_relpath")
        sha256_hex = item.get("sha256_hex")
        byte_size = item.get("byte_size")
        if (
            not isinstance(artifact_id_raw, str)
            or not isinstance(final_relpath, str)
            or not isinstance(sha256_hex, str)
            or len(sha256_hex) != 64
            or any(ch not in "0123456789abcdef" for ch in sha256_hex)
            or isinstance(byte_size, bool)
            or not isinstance(byte_size, int)
            or byte_size < 0
        ):
            return False
        try:
            artifact_id = ArtifactId(artifact_id_raw)
            safe_path = ensure_safe_relative_path(final_relpath)
            expected_path = build_owned_artifact_relative_path(
                ArtifactCategory.PROCESSED_OUTPUT,
                dataset_id=dataset_id,
                artifact_id=artifact_id,
                extension="parquet",
                execution_id=execution_id,
            ).as_posix()
        except (InvalidInputError, UnsafePathError):
            return False
        if (
            PurePosixPath(final_relpath).as_posix() != final_relpath
            or safe_path.as_posix() != expected_path
            or artifact_id.value in seen_artifact_ids
            or final_relpath in seen_paths
        ):
            return False
        seen_artifact_ids.add(artifact_id.value)
        seen_paths.add(final_relpath)
    return True


def _directory_has_entries(path: Path) -> bool:
    if not path.is_dir() or path.is_symlink() or path.is_junction():
        return False
    try:
        return next(path.iterdir(), None) is not None
    except OSError:
        return True


def reconcile_workspace_ingestion(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
) -> ReconciliationReport:
    """Reconcile interrupted ingestions and deletion journals without harming active work."""
    from lighthouse_engine.infrastructure.storage.deletion_store import (
        reconcile_deletion_operations,
    )

    layout = config.layout
    has_incomplete_deletions = session_factory is not None and bool(
        list_incomplete_deletion_operations_tx(session_factory)
    )
    has_running_transformations = session_factory is not None and bool(
        list_running_transformation_executions_tx(session_factory)
    )
    has_incomplete_pipeline_executions = session_factory is not None and bool(
        list_incomplete_pipeline_authorization_executions_tx(session_factory)
    )
    if (
        not layout.staging_dir.is_dir()
        and not has_incomplete_deletions
        and not has_running_transformations
        and not has_incomplete_pipeline_executions
    ):
        return ReconciliationReport(
            skipped_busy=False,
            cleaned_staging_dirs=0,
            cleaned_uncommitted_artifacts=0,
            cleaned_postcommit_remnants=0,
            integrity_failures=(),
        )

    lock = WorkspaceIngestionLock(
        layout,
        operation_id="reconcile",
        idempotency_key=None,
        conflict_on_same_key=False,
    )
    try:
        lock.acquire()
    except IngestionBusyError:
        return ReconciliationReport(
            skipped_busy=True,
            cleaned_staging_dirs=0,
            cleaned_uncommitted_artifacts=0,
            cleaned_postcommit_remnants=0,
            integrity_failures=(),
        )

    cleaned_staging = 0
    cleaned_uncommitted = 0
    cleaned_remnants = 0
    reconciled_del_rollbacks = 0
    reconciled_del_purges = 0
    reconciled_pipeline_failures = 0
    indeterminate_pipeline_executions = 0
    integrity_failures: list[str] = []
    pending_pipeline_recovery: dict[str, tuple[Any, Path, Path]] = {}
    reconciled_pipeline_successes: set[str] = set()
    protected_pipeline_workers: set[str] = set()
    protected_pipeline_stages: set[str] = set()

    try:
        if session_factory is not None:
            for marker_path in sorted(
                layout.staging_dir.glob(
                    f"{PIPELINE_RECOVERY_MARKER_PREFIX}*{PIPELINE_RECOVERY_MARKER_SUFFIX}"
                ),
                key=lambda p: p.name,
            ):
                raw_execution_id = marker_path.name[
                    len(PIPELINE_RECOVERY_MARKER_PREFIX) : -len(PIPELINE_RECOVERY_MARKER_SUFFIX)
                ]
                try:
                    marker_execution_id = ExecutionId(raw_execution_id)
                except InvalidInputError:
                    continue
                parsed = _parse_pipeline_recovery_marker(layout, marker_execution_id)
                if parsed is None:
                    continue
                marker_auth_nonce, marker_dataset_id, marker_artifacts = parsed
                authorization = get_pipeline_authorization_execution_tx(
                    session_factory,
                    execution_id=marker_execution_id,
                )
                if (
                    authorization is None
                    or authorization.auth_nonce_sha256 != marker_auth_nonce
                    or authorization.dataset_id != marker_dataset_id
                    or authorization.execution_status != "succeeded"
                ):
                    continue
                assessment = assess_pipeline_output_artifacts_tx(
                    session_factory,
                    dataset_id=marker_dataset_id,
                    execution_id=marker_execution_id,
                    artifacts=marker_artifacts,
                )
                if assessment.outcome == "committed" and _pipeline_recovery_files_valid(
                    layout, marker_artifacts
                ):
                    remove_pipeline_recovery_marker(layout, marker_execution_id)
        if session_factory is not None:
            for execution in list_incomplete_pipeline_authorization_executions_tx(session_factory):
                if (
                    execution.execution_status == "indeterminate"
                    and execution.execution_recovery_code == "WORKER_ACTIVE_AFTER_PARENT_EXIT"
                ):
                    if _is_process_active(execution.worker_pid):
                        if execution.execution_id is not None:
                            protected_pipeline_workers.add(f"pipex_{execution.execution_id.value}")
                    continue
                if execution.execution_id is None:
                    updated = reconcile_pipeline_authorization_execution_tx(
                        session_factory,
                        auth_nonce_sha256=execution.auth_nonce_sha256,
                        finished_at_utc=dt.datetime.now(dt.UTC),
                        failure_code="LEGACY_EXECUTION_INTERRUPTED",
                        recovery_code=None,
                        terminal_status="failed",
                    )
                    reconciled_pipeline_failures += int(updated)
                    continue

                stage_name = f"pipex_{execution.execution_id.value}"
                stage_path = resolve_owned_artifact_path(layout, f"staging/{stage_name}")
                stage_exists = stage_path.exists() or stage_path.is_symlink()
                if stage_path.is_symlink() or stage_path.is_junction():
                    recovery_status = "indeterminate"
                    failure_code = "UNSAFE_STAGING_ENTRY"
                    recovery_code = "UNSAFE_PIPELINE_STAGING_PATH"
                elif not stage_exists:
                    marker = _parse_pipeline_recovery_marker(layout, execution.execution_id)
                    if marker is not None:
                        marker_auth_nonce, marker_dataset_id, marker_artifacts = marker
                        if (
                            marker_auth_nonce != execution.auth_nonce_sha256
                            or marker_dataset_id != execution.dataset_id
                            or _is_process_active(execution.worker_pid)
                        ):
                            recovery_status = "indeterminate"
                            failure_code = "PIPELINE_RECOVERY_EVIDENCE_AMBIGUOUS"
                            recovery_code = "PIPELINE_RECOVERY_EVIDENCE_AMBIGUOUS"
                        else:
                            assessment = assess_pipeline_output_artifacts_tx(
                                session_factory,
                                dataset_id=execution.dataset_id,
                                execution_id=execution.execution_id,
                                artifacts=marker_artifacts,
                            )
                            if (
                                assessment.outcome != "committed"
                                or not _pipeline_recovery_files_valid(layout, marker_artifacts)
                            ):
                                recovery_status = "indeterminate"
                                failure_code = "PIPELINE_RECOVERY_EVIDENCE_AMBIGUOUS"
                                recovery_code = "PIPELINE_RECOVERY_EVIDENCE_AMBIGUOUS"
                            elif execution.execution_status == "running":
                                finish_pipeline_authorization_execution_tx(
                                    session_factory,
                                    auth_nonce_sha256=execution.auth_nonce_sha256,
                                    finished_at_utc=dt.datetime.now(dt.UTC),
                                    failure_code=None,
                                )
                                remove_pipeline_recovery_marker(layout, execution.execution_id)
                                continue
                            else:
                                recovery_status = "indeterminate"
                                failure_code = "PIPELINE_RECOVERY_EVIDENCE_INVALID_STATE"
                                recovery_code = "PIPELINE_RECOVERY_EVIDENCE_INVALID_STATE"
                    else:
                        output_path = resolve_owned_artifact_path(
                            layout,
                            f"outputs/{execution.dataset_id.value}/{execution.execution_id.value}",
                        )
                        if (
                            output_path.is_symlink()
                            or output_path.is_junction()
                            or (output_path.exists() and not output_path.is_dir())
                        ):
                            recovery_status = "indeterminate"
                            failure_code = "UNSAFE_OUTPUT_ENTRY"
                            recovery_code = "UNSAFE_PIPELINE_OUTPUT_PATH"
                        elif _directory_has_entries(output_path):
                            recovery_status = "indeterminate"
                            failure_code = "OUTPUT_WITHOUT_STAGING"
                            recovery_code = "PUBLISHED_OUTPUT_WITHOUT_FINALIZATION"
                        else:
                            recovery_status = "failed"
                            failure_code = (
                                "WORKER_TERMINATED_UNEXPECTEDLY"
                                if execution.execution_status == "running"
                                else "EXECUTION_INTERRUPTED_BEFORE_OUTPUT"
                            )
                            recovery_code = None
                elif _is_worker_lock_active(stage_path / ".worker.lock") or _is_process_active(
                    execution.worker_pid
                ):
                    protected_pipeline_workers.add(stage_name)
                    recovery_status = "indeterminate"
                    failure_code = "ORPHANED_WORKER_ACTIVE"
                    recovery_code = "WORKER_ACTIVE_AFTER_PARENT_EXIT"
                else:
                    manifest_path = stage_path / MANIFEST_FILENAME
                    manifest = (
                        _parse_manifest_safely(manifest_path)
                        if manifest_path.is_file()
                        and not manifest_path.is_symlink()
                        and not manifest_path.is_junction()
                        else None
                    )
                    if (
                        manifest_path.is_symlink()
                        or manifest_path.is_junction()
                        or not manifest_path.is_file()
                        or not _pipeline_manifest_matches_execution(
                            manifest,
                            execution_id=execution.execution_id,
                            dataset_id=execution.dataset_id,
                        )
                    ):
                        protected_pipeline_stages.add(stage_name)
                        recovery_status = "indeterminate"
                        failure_code = "INVALID_STAGING_MANIFEST"
                        recovery_code = "PIPELINE_MANIFEST_IDENTITY_MISMATCH"
                    else:
                        output_path = resolve_owned_artifact_path(
                            layout,
                            f"outputs/{execution.dataset_id.value}/{execution.execution_id.value}",
                        )
                        pending_pipeline_recovery[stage_name] = (
                            execution,
                            stage_path,
                            output_path,
                        )
                        continue

                updated = reconcile_pipeline_authorization_execution_tx(
                    session_factory,
                    auth_nonce_sha256=execution.auth_nonce_sha256,
                    finished_at_utc=dt.datetime.now(dt.UTC),
                    failure_code=failure_code,
                    recovery_code=recovery_code,
                    terminal_status=recovery_status,
                )
                if recovery_status == "failed":
                    reconciled_pipeline_failures += int(updated)
                elif updated:
                    indeterminate_pipeline_executions += 1
                    integrity_failures.append(
                        f"pipeline_execution_indeterminate:{execution.execution_id.value}"
                    )

        del_summary = reconcile_deletion_operations(layout, session_factory)
        reconciled_del_rollbacks = del_summary.rolled_back_operations
        reconciled_del_purges = del_summary.purged_operations
        for blocked_id in del_summary.blocked_operations:
            integrity_failures.append(f"deletion_recovery_blocked:{blocked_id}")
        for unknown_dir in del_summary.unknown_staging_dirs:
            integrity_failures.append(f"unknown_deletion_staging:{unknown_dir}")

        if layout.staging_dir.is_dir():
            for entry in sorted(layout.staging_dir.iterdir(), key=lambda p: p.name):
                if not entry.is_dir() or not (
                    entry.name.startswith("ingest_")
                    or entry.name.startswith("mat_")
                    or entry.name.startswith("prv_")
                    or entry.name.startswith("tx_")
                    or entry.name.startswith("pipex_")
                ):
                    continue
                if entry.is_symlink() or entry.is_junction():
                    continue

                if entry.name in protected_pipeline_stages:
                    continue

                if entry.name in protected_pipeline_workers or _is_worker_lock_active(
                    entry / ".worker.lock"
                ):
                    integrity_failures.append(f"active_worker:{entry.name}")
                    continue

                manifest_path = entry / MANIFEST_FILENAME
                manifest = (
                    _parse_manifest_safely(manifest_path)
                    if manifest_path.is_file()
                    and not manifest_path.is_symlink()
                    and not manifest_path.is_junction()
                    else None
                )
                pipeline_stage = entry.name.startswith("pipex_")
                if pipeline_stage:
                    stage_execution_id: ExecutionId | None = None
                    if session_factory is not None:
                        try:
                            stage_execution_id = ExecutionId(entry.name.removeprefix("pipex_"))
                        except InvalidInputError:
                            pass

                    authorization = (
                        get_pipeline_authorization_execution_tx(
                            session_factory,
                            execution_id=stage_execution_id,
                        )
                        if session_factory is not None and stage_execution_id is not None
                        else None
                    )

                    def preserve_pipeline_stage(
                        *,
                        failure_code: str,
                        recovery_code: str,
                        failure_detail: str,
                        authorization_record: PipelineAuthorizationExecutionRecord | None = (
                            authorization
                        ),
                    ) -> None:
                        nonlocal indeterminate_pipeline_executions
                        integrity_failures.append(failure_detail)
                        if (
                            session_factory is None
                            or authorization_record is None
                            or authorization_record.execution_status not in {"started", "running"}
                        ):
                            return
                        updated = reconcile_pipeline_authorization_execution_tx(
                            session_factory,
                            auth_nonce_sha256=authorization_record.auth_nonce_sha256,
                            finished_at_utc=dt.datetime.now(dt.UTC),
                            failure_code=failure_code,
                            recovery_code=recovery_code,
                            terminal_status="indeterminate",
                        )
                        if updated:
                            indeterminate_pipeline_executions += 1

                    manifest_dataset_id: DatasetId | None = None
                    if isinstance(manifest, dict):
                        try:
                            manifest_dataset_id = DatasetId(str(manifest["dataset_id"]))
                        except (KeyError, InvalidInputError):
                            pass
                    expected_dataset_id = (
                        authorization.dataset_id
                        if authorization is not None
                        else manifest_dataset_id
                    )
                    manifest_is_bound = (
                        stage_execution_id is not None
                        and entry.name == f"pipex_{stage_execution_id.value}"
                        and (
                            authorization is None
                            or authorization.execution_id == stage_execution_id
                        )
                        and expected_dataset_id is not None
                        and (
                            authorization is None or manifest_dataset_id == authorization.dataset_id
                        )
                        and not manifest_path.is_symlink()
                        and not manifest_path.is_junction()
                        and manifest_path.is_file()
                    )
                    if (
                        manifest_is_bound
                        and stage_execution_id is not None
                        and expected_dataset_id is not None
                    ):
                        manifest_is_bound = _pipeline_manifest_matches_execution(
                            manifest,
                            execution_id=stage_execution_id,
                            dataset_id=expected_dataset_id,
                        )
                    if not manifest_is_bound:
                        preserve_pipeline_stage(
                            failure_code="INVALID_STAGING_MANIFEST",
                            recovery_code="PIPELINE_MANIFEST_IDENTITY_MISMATCH",
                            failure_detail=f"invalid_pipeline_manifest:{entry.name}",
                        )
                        continue

                    if session_factory is None or expected_dataset_id is None:
                        integrity_failures.append(f"unbound_pipeline_manifest:{entry.name}")
                        continue

                    assert stage_execution_id is not None
                    assert isinstance(manifest, dict)
                    artifacts_raw = manifest["artifacts"]
                    artifacts = [
                        PipelineOutputArtifactInput(
                            artifact_id=ArtifactId(item["artifact_id"]),
                            relative_path=item["final_relpath"],
                            sha256_hex=item["sha256_hex"],
                            byte_size=item["byte_size"],
                        )
                        for item in artifacts_raw
                    ]
                    assessment = assess_pipeline_output_artifacts_tx(
                        session_factory,
                        dataset_id=expected_dataset_id,
                        execution_id=stage_execution_id,
                        artifacts=artifacts,
                    )
                    if (
                        assessment.outcome == "ambiguous"
                        or authorization is None
                        and assessment.outcome != "committed"
                        or authorization is not None
                        and authorization.execution_status == "succeeded"
                        and assessment.outcome != "committed"
                    ):
                        preserve_pipeline_stage(
                            failure_code="PIPELINE_ARTIFACT_METADATA_CONFLICT",
                            recovery_code="PIPELINE_ARTIFACT_METADATA_AMBIGUOUS",
                            failure_detail=f"pipeline_artifact_metadata_ambiguous:{entry.name}",
                        )
                        continue

                    targets_to_remove: list[Path] = []
                    output_integrity_ok = True
                    for artifact in artifacts:
                        target = resolve_owned_artifact_path(layout, artifact.relative_path)
                        try:
                            target_stat = target.lstat()
                        except FileNotFoundError:
                            if assessment.outcome == "committed":
                                output_integrity_ok = False
                                integrity_failures.append(
                                    f"pipeline_committed_output_missing:{artifact.artifact_id.value}"
                                )
                                break
                            continue
                        except OSError as exc:
                            output_integrity_ok = False
                            integrity_failures.append(
                                f"pipeline_output_inspection_failed:"
                                f"{artifact.artifact_id.value}:{type(exc).__name__}"
                            )
                            break

                        if (
                            stat.S_ISLNK(target_stat.st_mode)
                            or target.is_junction()
                            or not stat.S_ISREG(target_stat.st_mode)
                            or target_stat.st_nlink not in {1, 2}
                        ):
                            output_integrity_ok = False
                            integrity_failures.append(
                                f"pipeline_output_ownership_unsafe:{artifact.artifact_id.value}"
                            )
                            break

                        if target_stat.st_nlink == 2:
                            try:
                                staged_links = [
                                    candidate
                                    for candidate in entry.iterdir()
                                    if not candidate.is_symlink()
                                    and not candidate.is_junction()
                                    and candidate.is_file()
                                    and os.path.samefile(candidate, target)
                                ]
                            except OSError as exc:
                                output_integrity_ok = False
                                integrity_failures.append(
                                    "pipeline_staged_link_inspection_failed:"
                                    f"{artifact.artifact_id.value}:{type(exc).__name__}"
                                )
                                break
                            if len(staged_links) != 1:
                                output_integrity_ok = False
                                integrity_failures.append(
                                    f"pipeline_output_ownership_unsafe:{artifact.artifact_id.value}"
                                )
                                break
                            staged_relpath = staged_links[0].relative_to(layout.root).as_posix()
                            staged_verification = verify_file_integrity(
                                layout.root,
                                staged_relpath,
                                expected_sha256=artifact.sha256_hex,
                                expected_byte_size=artifact.byte_size,
                            )
                            if staged_verification.status != IntegrityStatus.VALID:
                                output_integrity_ok = False
                                integrity_failures.append(
                                    f"pipeline_staged_output_integrity_failed:"
                                    f"{artifact.artifact_id.value}"
                                )
                                break

                        verification = verify_file_integrity(
                            layout.root,
                            artifact.relative_path,
                            expected_sha256=artifact.sha256_hex,
                            expected_byte_size=artifact.byte_size,
                        )
                        if verification.status != IntegrityStatus.VALID:
                            output_integrity_ok = False
                            integrity_failures.append(
                                f"pipeline_output_integrity_failed:{artifact.artifact_id.value}"
                            )
                            break
                        if assessment.outcome == "uncommitted":
                            targets_to_remove.append(target)

                    if not output_integrity_ok:
                        preserve_pipeline_stage(
                            failure_code="PIPELINE_OUTPUT_INTEGRITY_UNCERTAIN",
                            recovery_code="PIPELINE_OUTPUT_PRESERVED",
                            failure_detail=f"pipeline_output_preserved:{entry.name}",
                        )
                        continue

                    cleanup_failed = False
                    for target in targets_to_remove:
                        try:
                            target.unlink()
                            cleaned_uncommitted += 1
                            try:
                                if not any(target.parent.iterdir()):
                                    target.parent.rmdir()
                            except OSError as exc:
                                integrity_failures.append(
                                    "pipeline_output_directory_cleanup_failed:"
                                    f"{target.name}:{type(exc).__name__}"
                                )
                        except OSError as exc:
                            cleanup_failed = True
                            integrity_failures.append(
                                f"pipeline_output_cleanup_failed:{target.name}:{type(exc).__name__}"
                            )
                            break

                    if cleanup_failed:
                        preserve_pipeline_stage(
                            failure_code="PIPELINE_RECOVERY_CLEANUP_INCOMPLETE",
                            recovery_code="PIPELINE_OUTPUT_CLEANUP_INCOMPLETE",
                            failure_detail=f"pipeline_output_preserved:{entry.name}",
                        )
                        continue

                    try:
                        shutil.rmtree(entry)
                        cleaned_staging += 1
                        if assessment.outcome == "committed":
                            cleaned_remnants += len(artifacts)
                    except OSError as exc:
                        preserve_pipeline_stage(
                            failure_code="PIPELINE_RECOVERY_CLEANUP_INCOMPLETE",
                            recovery_code="PIPELINE_STAGING_CLEANUP_INCOMPLETE",
                            failure_detail=(
                                f"pipeline_staging_cleanup_failed:{entry.name}:{type(exc).__name__}"
                            ),
                        )
                        continue

                    if (
                        assessment.outcome == "committed"
                        and authorization is not None
                        and authorization.execution_status == "running"
                    ):
                        finish_pipeline_authorization_execution_tx(
                            session_factory,
                            auth_nonce_sha256=authorization.auth_nonce_sha256,
                            finished_at_utc=dt.datetime.now(dt.UTC),
                            failure_code=None,
                        )
                        reconciled_pipeline_successes.add(entry.name)
                    continue

                if manifest is not None and session_factory is not None:
                    items_raw = manifest.get("artifacts")
                    if isinstance(items_raw, list):
                        pairs = [
                            (item.get("artifact_id"), item.get("final_relpath"))
                            for item in items_raw
                            if isinstance(item, dict)
                        ]
                    else:
                        pairs = [
                            (
                                manifest.get("artifact_id") or manifest.get("derived_artifact_id"),
                                manifest.get("final_relpath"),
                            )
                        ]
                    for art_id_raw, final_rel_raw in pairs:
                        if isinstance(art_id_raw, str) and isinstance(final_rel_raw, str):
                            committed = lookup_committed_artifact_tx(
                                session_factory, ArtifactId(art_id_raw)
                            )
                            if committed is None:
                                # Crashed before commit -> clean owned unreferenced target
                                try:
                                    target = resolve_contained_path(layout.root, final_rel_raw)
                                    if target.is_file():
                                        target.unlink()
                                        cleaned_uncommitted += 1
                                        try:
                                            if not any(target.parent.iterdir()):
                                                target.parent.rmdir()
                                        except OSError as exc:
                                            if pipeline_stage:
                                                integrity_failures.append(
                                                    "pipeline_output_directory_cleanup_failed:"
                                                    f"{art_id_raw}:{type(exc).__name__}"
                                                )
                                except Exception:  # noqa: BLE001
                                    integrity_failures.append(art_id_raw)
                            else:
                                # Crashed after commit before cleanup -> verify artifact & clean
                                res = verify_file_integrity(
                                    layout.root,
                                    committed.relative_path,
                                    expected_sha256=committed.sha256_hex,
                                    expected_byte_size=committed.byte_size,
                                )
                                if res.status != IntegrityStatus.VALID:
                                    integrity_failures.append(committed.id.value)
                                cleaned_remnants += 1

                if entry.name.startswith("tx_") and session_factory is not None:
                    raw_exec_id = (
                        str(manifest.get("execution_id"))
                        if isinstance(manifest, dict) and manifest.get("execution_id")
                        else entry.name.removeprefix("tx_")
                    )
                    try:
                        mark_transformation_failed_tx(
                            session_factory,
                            execution_id=ExecutionId(raw_exec_id),
                            error_code="WORKER_FAILED",
                            error_detail_json=None,
                            completed_at_utc=dt.datetime.now(dt.UTC),
                        )
                    except Exception:  # noqa: BLE001
                        pass

                if pipeline_stage:
                    try:
                        shutil.rmtree(entry)
                        cleaned_staging += 1
                    except OSError:
                        integrity_failures.append(f"pipeline_staging_cleanup_failed:{entry.name}")
                else:
                    shutil.rmtree(entry, ignore_errors=True)
                    cleaned_staging += 1

        if pending_pipeline_recovery:
            assert session_factory is not None
            for execution, stage_path, output_path in pending_pipeline_recovery.values():
                stage_name = f"pipex_{execution.execution_id.value}"
                if stage_name in reconciled_pipeline_successes:
                    continue
                if stage_path.exists() or _directory_has_entries(output_path):
                    updated = reconcile_pipeline_authorization_execution_tx(
                        session_factory,
                        auth_nonce_sha256=execution.auth_nonce_sha256,
                        finished_at_utc=dt.datetime.now(dt.UTC),
                        failure_code="PIPELINE_RECOVERY_CLEANUP_INCOMPLETE",
                        recovery_code="STAGING_OR_OUTPUT_REMAINS",
                        terminal_status="indeterminate",
                    )
                    if updated:
                        indeterminate_pipeline_executions += 1
                        integrity_failures.append(
                            f"pipeline_execution_indeterminate:{execution.execution_id.value}"
                        )
                else:
                    updated = reconcile_pipeline_authorization_execution_tx(
                        session_factory,
                        auth_nonce_sha256=execution.auth_nonce_sha256,
                        finished_at_utc=dt.datetime.now(dt.UTC),
                        failure_code="PARENT_INTERRUPTED_BEFORE_FINALIZATION",
                        recovery_code=None,
                        terminal_status="failed",
                    )
                    reconciled_pipeline_failures += int(updated)

        # Reconcile any orphaned RUNNING transformation attempts without active workers.
        if session_factory is not None:
            for running_tx in list_running_transformation_executions_tx(session_factory):
                stage_dir = layout.staging_dir / f"tx_{running_tx.id.value}"
                if _is_worker_lock_active(stage_dir / ".worker.lock"):
                    continue
                mark_transformation_failed_tx(
                    session_factory,
                    execution_id=running_tx.id,
                    error_code="WORKER_FAILED",
                    error_detail_json=None,
                    completed_at_utc=dt.datetime.now(dt.UTC),
                )

        # Verify committed source snapshots, canonical, and processed_output artifacts cleanly
        if session_factory is not None:
            committed_artifacts = (
                list_committed_snapshot_artifacts_tx(session_factory)
                + list_committed_canonical_artifacts_tx(session_factory)
                + list_committed_processed_output_artifacts_tx(session_factory)
            )
            for art in committed_artifacts:
                if art.id.value in integrity_failures:
                    continue
                res = verify_file_integrity(
                    layout.root,
                    art.relative_path,
                    expected_sha256=art.sha256_hex,
                    expected_byte_size=art.byte_size,
                )
                if res.status != IntegrityStatus.VALID:
                    integrity_failures.append(art.id.value)
    finally:
        lock.release()

    return ReconciliationReport(
        skipped_busy=False,
        cleaned_staging_dirs=cleaned_staging,
        cleaned_uncommitted_artifacts=cleaned_uncommitted,
        cleaned_postcommit_remnants=cleaned_remnants,
        integrity_failures=tuple(integrity_failures),
        reconciled_deletion_rollbacks=reconciled_del_rollbacks,
        reconciled_deletion_purges=reconciled_del_purges,
        reconciled_pipeline_execution_failures=reconciled_pipeline_failures,
        indeterminate_pipeline_executions=indeterminate_pipeline_executions,
    )


@dataclass(frozen=True, slots=True)
class VerifiedSourceSnapshot:
    """Integrity-verified open binary stream and metadata boundary for Part 2.2 connectors."""

    dataset_id: DatasetId
    snapshot_id: SnapshotId
    artifact_id: ArtifactId
    source_format: str
    original_filename: str
    sha256_hex: str
    byte_size: int
    handle: BinaryIO


@contextmanager
def open_verified_source_snapshot(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    dataset_id: DatasetId,
    snapshot_id: SnapshotId,
) -> Iterator[VerifiedSourceSnapshot]:
    """Verify ownership, metadata parity, containment, and SHA-256 over one open handle."""
    if session_factory is None:
        raise DataIntegrityError("Metadata database is unavailable for snapshot verification.")

    ds, snap, art = lookup_committed_snapshot_bundle_tx(
        session_factory,
        dataset_id=dataset_id,
        snapshot_id=snapshot_id,
    )
    if ds is None or snap is None or art is None:
        raise ResourceNotFoundError(
            "Requested source snapshot or backing artifact was not found.",
            context={"entity_type": "source_snapshot"},
        )
    if snap.dataset_id != dataset_id or art.dataset_id != dataset_id:
        raise DataIntegrityError(
            "Snapshot or artifact ownership does not match target dataset.",
            context={"entity_type": "source_snapshot"},
        )
    if art.category != str(ArtifactCategory.SOURCE_SNAPSHOT):
        raise DataIntegrityError(
            "Backing artifact category is not a source snapshot.",
            context={"entity_type": "artifact"},
        )
    if snap.sha256_hex != art.sha256_hex or snap.byte_size != art.byte_size:
        raise DataIntegrityError(
            "Snapshot and backing artifact checksum or byte-size metadata disagree.",
            context={"entity_type": "source_snapshot"},
        )

    handle = open_verified_file_handle(
        config.layout.root,
        art.relative_path,
        expected_sha256=snap.sha256_hex,
        expected_byte_size=snap.byte_size,
    )
    try:
        yield VerifiedSourceSnapshot(
            dataset_id=dataset_id,
            snapshot_id=snapshot_id,
            artifact_id=art.id,
            source_format=snap.source_format,
            original_filename=snap.original_filename,
            sha256_hex=snap.sha256_hex,
            byte_size=snap.byte_size,
            handle=handle,
        )
    finally:
        handle.close()


def inspect_committed_snapshot_presence(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
) -> bool:
    """Level 1 readiness check: verify snapshot and canonical artifact parity and size."""
    if session_factory is None:
        return True
    try:
        pairs = list_committed_snapshots_with_artifacts_tx(session_factory)
        for snap, art in pairs:
            if (
                art is None
                or art.category != str(ArtifactCategory.SOURCE_SNAPSHOT)
                or art.dataset_id != snap.dataset_id
                or art.sha256_hex != snap.sha256_hex
                or art.byte_size != snap.byte_size
            ):
                return False
            target = resolve_contained_path(config.layout.root, art.relative_path)
            if target.is_symlink() or target.is_junction() or not target.is_file():
                return False
            if target.stat().st_size != art.byte_size:
                return False

        mat_pairs = list_committed_materializations_with_artifacts_tx(session_factory)
        for mat, derived_art in mat_pairs:
            if (
                derived_art is None
                or derived_art.category != str(ArtifactCategory.CANONICAL_DATASET)
                or derived_art.dataset_id != mat.dataset_id
                or derived_art.sha256_hex != mat.derived_sha256_hex
                or derived_art.byte_size != mat.derived_byte_size
            ):
                return False
            derived_target = resolve_contained_path(config.layout.root, derived_art.relative_path)
            if (
                derived_target.is_symlink()
                or derived_target.is_junction()
                or not derived_target.is_file()
            ):
                return False
            if derived_target.stat().st_size != derived_art.byte_size:
                return False
    except Exception:  # noqa: BLE001
        return False
    return True


def inspect_artifact_level1_presence(
    layout_root: Path,
    artifact: ArtifactRecord | None,
    *,
    expected_dataset_id: DatasetId,
    expected_category: ArtifactCategory,
    expected_sha256: str | None = None,
    expected_byte_size: int | None = None,
) -> tuple[ArtifactIntegrityStatus, IntegrityVerificationLevel]:
    """Bounded Level 1 presence and metadata parity check without disk SHA-256 hashing."""
    if artifact is None:
        return ArtifactIntegrityStatus.MISSING, IntegrityVerificationLevel.LEVEL_1_PRESENCE
    if artifact.dataset_id != expected_dataset_id or artifact.category != str(expected_category):
        return (
            ArtifactIntegrityStatus.INVALID_METADATA,
            IntegrityVerificationLevel.LEVEL_1_PRESENCE,
        )
    if expected_sha256 is not None and artifact.sha256_hex != expected_sha256:
        return (
            ArtifactIntegrityStatus.INVALID_METADATA,
            IntegrityVerificationLevel.LEVEL_1_PRESENCE,
        )
    if expected_byte_size is not None and artifact.byte_size != expected_byte_size:
        return (
            ArtifactIntegrityStatus.INVALID_METADATA,
            IntegrityVerificationLevel.LEVEL_1_PRESENCE,
        )

    try:
        target = resolve_contained_path(layout_root, artifact.relative_path)
        if target.is_symlink() or target.is_junction() or not target.is_file():
            return ArtifactIntegrityStatus.MISSING, IntegrityVerificationLevel.LEVEL_1_PRESENCE
        actual_size = target.stat().st_size
    except OSError:
        return ArtifactIntegrityStatus.MISSING, IntegrityVerificationLevel.LEVEL_1_PRESENCE
    except Exception:  # noqa: BLE001
        return ArtifactIntegrityStatus.INVALID_METADATA, IntegrityVerificationLevel.LEVEL_1_PRESENCE

    if actual_size != artifact.byte_size:
        return ArtifactIntegrityStatus.SIZE_MISMATCH, IntegrityVerificationLevel.LEVEL_1_PRESENCE
    return ArtifactIntegrityStatus.PRESENCE_VERIFIED, IntegrityVerificationLevel.LEVEL_1_PRESENCE


@dataclass(frozen=True, slots=True)
class VerifiedCanonicalArtifact:
    """Integrity-verified canonical Parquet handle and validated metadata boundary."""

    materialization: ConnectorMaterializationRecord
    dataset: DatasetRecord
    source_snapshot: SourceSnapshotRecord
    derived_artifact: ArtifactRecord
    handle: BinaryIO


@dataclass(frozen=True, slots=True)
class StagedCanonicalPreview:
    """Operation-owned staged verified Parquet copy ready for isolated worker scanning."""

    materialization: ConnectorMaterializationRecord
    dataset: DatasetRecord
    source_snapshot: SourceSnapshotRecord
    derived_artifact: ArtifactRecord
    staging_dir_abs: Path
    verified_parquet_abs: Path


def _resolve_verified_canonical_metadata(
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
) -> tuple[
    ConnectorMaterializationRecord,
    DatasetRecord,
    SourceSnapshotRecord,
    ArtifactRecord,
]:
    if session_factory is None:
        raise DataIntegrityError("Metadata database is unavailable for canonical verification.")
    bundle = get_materialization_detail_bundle_tx(session_factory, materialization_id)
    if bundle is None:
        raise ResourceNotFoundError(
            "Requested materialization was not found.",
            context={"entity_type": "materialization"},
        )
    mat = bundle.materialization
    ds = bundle.dataset
    snap = bundle.snapshot
    derived_art = bundle.derived_artifact
    if mat.status != "succeeded":
        raise StateConflictError(
            "Requested materialization did not succeed and cannot be previewed.",
            context={"entity_type": "materialization", "status": mat.status},
        )
    if ds is None or snap is None or snap.dataset_id != ds.id or mat.dataset_id != ds.id:
        raise DataIntegrityError(
            "Materialization, dataset, and source snapshot relationships are inconsistent.",
            context={"entity_type": "materialization"},
        )
    if mat.source_snapshot_id != snap.id:
        raise DataIntegrityError(
            "Materialization source_snapshot_id does not match committed snapshot.",
            context={"entity_type": "materialization"},
        )
    if mat.canonical_version != CANONICAL_REPRESENTATION_VERSION:
        raise DataIntegrityError(
            "Unsupported canonical representation version on materialization record.",
            context={"entity_type": "materialization"},
        )
    if mat.derived_artifact_id is None:
        raise DataIntegrityError(
            "Succeeded materialization is missing derived_artifact_id.",
            context={"entity_type": "materialization"},
        )
    if derived_art is None:
        raise ResourceNotFoundError(
            "Derived canonical artifact metadata record was not found.",
            context={"entity_type": "artifact"},
        )
    if derived_art.dataset_id != mat.dataset_id or derived_art.id != mat.derived_artifact_id:
        raise DataIntegrityError(
            "Derived artifact ownership disagrees with committed materialization.",
            context={"entity_type": "artifact"},
        )
    if derived_art.category != str(ArtifactCategory.CANONICAL_DATASET):
        raise DataIntegrityError(
            "Artifact category is not canonical_dataset.",
            context={"entity_type": "artifact"},
        )
    if (
        mat.derived_sha256_hex is None
        or len(mat.derived_sha256_hex) != 64
        or derived_art.sha256_hex != mat.derived_sha256_hex
        or derived_art.byte_size != mat.derived_byte_size
    ):
        raise DataIntegrityError(
            "Derived artifact checksum or byte-size metadata disagrees with materialization.",
            context={"entity_type": "artifact"},
        )
    return mat, ds, snap, derived_art


@contextmanager
def open_verified_canonical_artifact(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
) -> Iterator[VerifiedCanonicalArtifact]:
    """Enforce all Level 2 metadata/ownership/checksum guards and yield verified open handle."""
    mat, ds, snap, derived_art = _resolve_verified_canonical_metadata(
        session_factory,
        materialization_id=materialization_id,
    )
    handle = open_verified_file_handle(
        config.layout.root,
        derived_art.relative_path,
        expected_sha256=derived_art.sha256_hex,
        expected_byte_size=derived_art.byte_size,
        chunk_size=config.ingestion_policy.stream_chunk_bytes,
    )
    try:
        yield VerifiedCanonicalArtifact(
            materialization=mat,
            dataset=ds,
            source_snapshot=snap,
            derived_artifact=derived_art,
            handle=handle,
        )
    finally:
        handle.close()


@contextmanager
def stage_verified_canonical_artifact(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
    preview_operation_id: str,
) -> Iterator[StagedCanonicalPreview]:
    """Verify canonical Parquet SHA-256 in one descriptor pass into exclusive preview staging."""
    mat, ds, snap, derived_art = _resolve_verified_canonical_metadata(
        session_factory,
        materialization_id=materialization_id,
    )
    layout = config.layout
    staging_dir_rel = ensure_safe_relative_path(f"staging/{preview_operation_id}")
    verified_parquet_rel = ensure_safe_relative_path(
        f"staging/{preview_operation_id}/verified.parquet"
    )
    layout.staging_dir.mkdir(parents=True, exist_ok=True)
    stage_dir = resolve_owned_artifact_path(layout, staging_dir_rel)
    try:
        stage_dir.mkdir(exist_ok=False)
    except OSError as exc:
        raise StorageWriteFailedError(
            "Could not reserve preview staging directory.",
            internal_detail=type(exc).__name__,
        ) from exc

    try:
        check_disk_headroom(
            stage_dir,
            required_additional_bytes=derived_art.byte_size,
            policy=config.ingestion_policy,
        )
        verified_abs = resolve_owned_artifact_path(layout, verified_parquet_rel)
        copy_verified_file_to_destination(
            layout.root,
            derived_art.relative_path,
            destination_path=verified_abs,
            expected_sha256=derived_art.sha256_hex,
            expected_byte_size=derived_art.byte_size,
            chunk_size=config.ingestion_policy.stream_chunk_bytes,
        )
        yield StagedCanonicalPreview(
            materialization=mat,
            dataset=ds,
            source_snapshot=snap,
            derived_artifact=derived_art,
            staging_dir_abs=stage_dir,
            verified_parquet_abs=verified_abs,
        )
    finally:
        if stage_dir.exists():
            shutil.rmtree(stage_dir, ignore_errors=True)


def _matches_category_owned_location(
    *,
    category: ArtifactCategory,
    dataset_id: str,
    artifact_id: str,
    rel_posix: str,
) -> bool:
    """Verify relative path strictly conforms to Lighthouse's per-category ownership layout."""
    parts = PurePosixPath(rel_posix).parts
    if not parts:
        return False
    filename = parts[-1]
    name_parts = filename.split(".")
    if len(name_parts) != 2 or name_parts[0] != artifact_id or not name_parts[1].isalnum():
        return False

    if category == ArtifactCategory.SOURCE_SNAPSHOT:
        return len(parts) == 3 and parts[0] == "snapshots" and parts[1] == dataset_id
    if category == ArtifactCategory.CANONICAL_DATASET:
        return (
            len(parts) == 4
            and parts[0] == "outputs"
            and parts[1] == dataset_id
            and parts[2] == "canonical"
        )
    if category == ArtifactCategory.ORPHAN:
        return len(parts) == 3 and parts[0] == "orphan_artifacts" and parts[1] == dataset_id
    if category == ArtifactCategory.PREVIEW:
        return len(parts) == 3 and parts[0] == "cache" and parts[1] == dataset_id
    if category == ArtifactCategory.STAGING:
        return len(parts) == 3 and parts[0] == "staging" and bool(parts[1])
    if category == ArtifactCategory.PROCESSED_OUTPUT:
        return (
            len(parts) == 4
            and parts[0] == "outputs"
            and parts[1] == dataset_id
            and bool(parts[2])
            and parts[2] != "canonical"
        )
    if category == ArtifactCategory.QUARANTINE:
        return (
            len(parts) == 4
            and parts[0] == "quarantine"
            and parts[1] == dataset_id
            and bool(parts[2])
        )
    return False


def inspect_deletion_artifacts_safety(
    layout: WorkspaceLayout,
    *,
    dataset_id: str,
    artifacts: Sequence[ArtifactRecord],
) -> tuple[ArtifactOwnershipCheck, ...]:
    """Perform non-destructive Level 1 ownership and filesystem safety checks per artifact."""
    normalized_keys: list[str | None] = []
    location_counts: dict[str, int] = {}

    for art in artifacts:
        try:
            safe_rel = ensure_safe_relative_path(art.relative_path)
            key = safe_rel.as_posix().lower()
            normalized_keys.append(key)
            location_counts[key] = location_counts.get(key, 0) + 1
        except UnsafePathError:
            normalized_keys.append(None)

    results: list[ArtifactOwnershipCheck] = []
    for art, loc_key in zip(artifacts, normalized_keys, strict=True):
        art_id_str = str(art.id)
        art_ds_str = str(art.dataset_id)

        try:
            category = ArtifactCategory(art.category)
        except ValueError:
            results.append(
                ArtifactOwnershipCheck(
                    artifact_id=art_id_str,
                    dataset_id=art_ds_str,
                    category=art.category,
                    relative_path=art.relative_path,
                    sha256_hex=art.sha256_hex,
                    registered_byte_size=art.byte_size,
                    observed_byte_size=None,
                    safety_status=ArtifactSafetyStatus.UNSUPPORTED_CATEGORY,
                    detail_code="unsupported_artifact_category",
                    reserved_future_category=False,
                )
            )
            continue

        reserved_cat = category in RESERVED_FUTURE_CATEGORIES

        if art_ds_str != dataset_id:
            results.append(
                ArtifactOwnershipCheck(
                    artifact_id=art_id_str,
                    dataset_id=art_ds_str,
                    category=art.category,
                    relative_path=art.relative_path,
                    sha256_hex=art.sha256_hex,
                    registered_byte_size=art.byte_size,
                    observed_byte_size=None,
                    safety_status=ArtifactSafetyStatus.UNSAFE_OWNERSHIP,
                    detail_code="cross_dataset_artifact_row",
                    reserved_future_category=reserved_cat,
                )
            )
            continue

        if loc_key is not None and location_counts.get(loc_key, 0) > 1:
            results.append(
                ArtifactOwnershipCheck(
                    artifact_id=art_id_str,
                    dataset_id=art_ds_str,
                    category=art.category,
                    relative_path=art.relative_path,
                    sha256_hex=art.sha256_hex,
                    registered_byte_size=art.byte_size,
                    observed_byte_size=None,
                    safety_status=ArtifactSafetyStatus.DUPLICATE_LOCATION,
                    detail_code="duplicate_artifact_location",
                    reserved_future_category=reserved_cat,
                )
            )
            continue

        try:
            safe_rel = ensure_safe_relative_path(art.relative_path)
            target = resolve_contained_path(layout.root, safe_rel)
        except UnsafePathError:
            results.append(
                ArtifactOwnershipCheck(
                    artifact_id=art_id_str,
                    dataset_id=art_ds_str,
                    category=art.category,
                    relative_path=art.relative_path,
                    sha256_hex=art.sha256_hex,
                    registered_byte_size=art.byte_size,
                    observed_byte_size=None,
                    safety_status=ArtifactSafetyStatus.UNSAFE_PATH,
                    detail_code="unsafe_path_or_symlink",
                    reserved_future_category=reserved_cat,
                )
            )
            continue
        except PermissionError:
            results.append(
                ArtifactOwnershipCheck(
                    artifact_id=art_id_str,
                    dataset_id=art_ds_str,
                    category=art.category,
                    relative_path=art.relative_path,
                    sha256_hex=art.sha256_hex,
                    registered_byte_size=art.byte_size,
                    observed_byte_size=None,
                    safety_status=ArtifactSafetyStatus.INACCESSIBLE,
                    detail_code="path_inaccessible",
                    reserved_future_category=reserved_cat,
                )
            )
            continue
        except OSError:
            results.append(
                ArtifactOwnershipCheck(
                    artifact_id=art_id_str,
                    dataset_id=art_ds_str,
                    category=art.category,
                    relative_path=art.relative_path,
                    sha256_hex=art.sha256_hex,
                    registered_byte_size=art.byte_size,
                    observed_byte_size=None,
                    safety_status=ArtifactSafetyStatus.INACCESSIBLE,
                    detail_code="path_resolution_os_error",
                    reserved_future_category=reserved_cat,
                )
            )
            continue

        if not _matches_category_owned_location(
            category=category,
            dataset_id=dataset_id,
            artifact_id=art_id_str,
            rel_posix=safe_rel.as_posix(),
        ):
            results.append(
                ArtifactOwnershipCheck(
                    artifact_id=art_id_str,
                    dataset_id=art_ds_str,
                    category=art.category,
                    relative_path=art.relative_path,
                    sha256_hex=art.sha256_hex,
                    registered_byte_size=art.byte_size,
                    observed_byte_size=None,
                    safety_status=ArtifactSafetyStatus.UNSAFE_OWNERSHIP,
                    detail_code="unexpected_artifact_location",
                    reserved_future_category=reserved_cat,
                )
            )
            continue

        try:
            _assert_no_case_collision(layout.root, safe_rel)
        except StateConflictError:
            results.append(
                ArtifactOwnershipCheck(
                    artifact_id=art_id_str,
                    dataset_id=art_ds_str,
                    category=art.category,
                    relative_path=art.relative_path,
                    sha256_hex=art.sha256_hex,
                    registered_byte_size=art.byte_size,
                    observed_byte_size=None,
                    safety_status=ArtifactSafetyStatus.UNSAFE_OWNERSHIP,
                    detail_code="case_collision",
                    reserved_future_category=reserved_cat,
                )
            )
            continue
        except PermissionError:
            results.append(
                ArtifactOwnershipCheck(
                    artifact_id=art_id_str,
                    dataset_id=art_ds_str,
                    category=art.category,
                    relative_path=art.relative_path,
                    sha256_hex=art.sha256_hex,
                    registered_byte_size=art.byte_size,
                    observed_byte_size=None,
                    safety_status=ArtifactSafetyStatus.INACCESSIBLE,
                    detail_code="directory_inaccessible",
                    reserved_future_category=reserved_cat,
                )
            )
            continue
        except OSError:
            results.append(
                ArtifactOwnershipCheck(
                    artifact_id=art_id_str,
                    dataset_id=art_ds_str,
                    category=art.category,
                    relative_path=art.relative_path,
                    sha256_hex=art.sha256_hex,
                    registered_byte_size=art.byte_size,
                    observed_byte_size=None,
                    safety_status=ArtifactSafetyStatus.INACCESSIBLE,
                    detail_code="directory_inspection_error",
                    reserved_future_category=reserved_cat,
                )
            )
            continue

        try:
            if target.is_symlink() or target.is_junction():
                results.append(
                    ArtifactOwnershipCheck(
                        artifact_id=art_id_str,
                        dataset_id=art_ds_str,
                        category=art.category,
                        relative_path=art.relative_path,
                        sha256_hex=art.sha256_hex,
                        registered_byte_size=art.byte_size,
                        observed_byte_size=None,
                        safety_status=ArtifactSafetyStatus.UNSAFE_PATH,
                        detail_code="symlink_or_junction",
                        reserved_future_category=reserved_cat,
                    )
                )
                continue
            lstat_res = os.lstat(target)
        except FileNotFoundError:
            results.append(
                ArtifactOwnershipCheck(
                    artifact_id=art_id_str,
                    dataset_id=art_ds_str,
                    category=art.category,
                    relative_path=art.relative_path,
                    sha256_hex=art.sha256_hex,
                    registered_byte_size=art.byte_size,
                    observed_byte_size=None,
                    safety_status=ArtifactSafetyStatus.MISSING,
                    detail_code="file_missing",
                    reserved_future_category=reserved_cat,
                )
            )
            continue
        except NotADirectoryError:
            results.append(
                ArtifactOwnershipCheck(
                    artifact_id=art_id_str,
                    dataset_id=art_ds_str,
                    category=art.category,
                    relative_path=art.relative_path,
                    sha256_hex=art.sha256_hex,
                    registered_byte_size=art.byte_size,
                    observed_byte_size=None,
                    safety_status=ArtifactSafetyStatus.UNSUPPORTED_OBJECT,
                    detail_code="non_directory_parent",
                    reserved_future_category=reserved_cat,
                )
            )
            continue
        except PermissionError:
            results.append(
                ArtifactOwnershipCheck(
                    artifact_id=art_id_str,
                    dataset_id=art_ds_str,
                    category=art.category,
                    relative_path=art.relative_path,
                    sha256_hex=art.sha256_hex,
                    registered_byte_size=art.byte_size,
                    observed_byte_size=None,
                    safety_status=ArtifactSafetyStatus.INACCESSIBLE,
                    detail_code="stat_inaccessible",
                    reserved_future_category=reserved_cat,
                )
            )
            continue
        except OSError:
            results.append(
                ArtifactOwnershipCheck(
                    artifact_id=art_id_str,
                    dataset_id=art_ds_str,
                    category=art.category,
                    relative_path=art.relative_path,
                    sha256_hex=art.sha256_hex,
                    registered_byte_size=art.byte_size,
                    observed_byte_size=None,
                    safety_status=ArtifactSafetyStatus.INACCESSIBLE,
                    detail_code="stat_os_error",
                    reserved_future_category=reserved_cat,
                )
            )
            continue

        if stat.S_ISLNK(lstat_res.st_mode):
            status = ArtifactSafetyStatus.UNSAFE_PATH
            detail = "symlink_or_junction"
            observed: int | None = None
        elif not stat.S_ISREG(lstat_res.st_mode):
            status = ArtifactSafetyStatus.UNSUPPORTED_OBJECT
            detail = "non_regular_file_object"
            observed = None
        elif lstat_res.st_nlink > 1:
            status = ArtifactSafetyStatus.UNSAFE_OWNERSHIP
            detail = "multiple_hard_links"
            observed = int(lstat_res.st_size)
        elif lstat_res.st_size != art.byte_size:
            status = ArtifactSafetyStatus.SIZE_MISMATCH
            detail = "byte_size_mismatch"
            observed = int(lstat_res.st_size)
        else:
            status = ArtifactSafetyStatus.PRESENT
            detail = "verified_presence"
            observed = int(lstat_res.st_size)

        results.append(
            ArtifactOwnershipCheck(
                artifact_id=art_id_str,
                dataset_id=art_ds_str,
                category=art.category,
                relative_path=art.relative_path,
                sha256_hex=art.sha256_hex,
                registered_byte_size=art.byte_size,
                observed_byte_size=observed,
                safety_status=status,
                detail_code=detail,
                reserved_future_category=reserved_cat,
            )
        )

    return tuple(results)
