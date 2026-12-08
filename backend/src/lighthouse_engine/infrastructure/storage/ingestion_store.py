"""Workspace ingestion concurrency lock, disk headroom, exclusive staging, and recovery."""

from __future__ import annotations

import errno
import hashlib
import json
import os
import shutil
import sys
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Any

from lighthouse_engine.config import AppConfig, IngestionPolicy, WorkspaceLayout
from lighthouse_engine.domain.identifiers import ArtifactId, DatasetId, IngestionId, SnapshotId
from lighthouse_engine.errors import (
    IdempotencyConflictError,
    IngestionBusyError,
    InsufficientStorageError,
    PayloadTooLargeError,
    StateConflictError,
    StorageWriteFailedError,
)
from lighthouse_engine.infrastructure.database import (
    DbSessionFactory,
    list_committed_snapshot_artifacts_tx,
    lookup_committed_artifact_tx,
)
from lighthouse_engine.infrastructure.paths import ensure_safe_relative_path, resolve_contained_path
from lighthouse_engine.infrastructure.storage.artifacts import (
    ArtifactCategory,
    build_owned_artifact_relative_path,
    resolve_owned_artifact_path,
)
from lighthouse_engine.infrastructure.storage.integrity import (
    IntegrityStatus,
    verify_file_integrity,
)

LOCK_FILENAME = ".ingest.lock"
MANIFEST_FILENAME = "manifest.json"
MANIFEST_RELPATH_PREFIX = "staging/"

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

        final_target = resolve_owned_artifact_path(self.layout, self.final_file_rel)
        final_target.parent.mkdir(parents=True, exist_ok=True)
        final_target = resolve_owned_artifact_path(self.layout, self.final_file_rel)

        # Try zero-copy hardlink first (never overwrites existing targets); fall back cleanly to
        # O_CREAT|O_EXCL bounded copy when hardlinks are OS/policy restricted or cross-device.
        linked = False
        try:
            os.link(self.staged_file_abs, final_target)
            linked = True
            self.final_file_abs = final_target
        except FileExistsError as exc:
            raise StateConflictError(
                "Destination snapshot artifact already exists; refusing to overwrite.",
                context={"entity_type": "artifact"},
            ) from exc
        except OSError as exc:
            if exc.errno not in {errno.EXDEV, errno.EACCES, errno.EPERM}:
                raise StorageWriteFailedError(
                    "Failed placing source snapshot artifact.",
                    internal_detail=type(exc).__name__,
                ) from exc

        if not linked:
            check_disk_headroom(
                final_target.parent,
                required_additional_bytes=self.byte_size,
                policy=self.policy,
            )
            flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
            if hasattr(os, "O_BINARY"):
                flags |= os.O_BINARY
            try:
                dst_fd = os.open(final_target, flags, 0o600)
            except FileExistsError as exc:
                raise StateConflictError(
                    "Destination snapshot artifact already exists; refusing to overwrite.",
                    context={"entity_type": "artifact"},
                ) from exc
            except OSError as exc:
                raise StorageWriteFailedError(
                    "Failed reserving destination snapshot artifact.",
                    internal_detail=type(exc).__name__,
                ) from exc

            self.final_file_abs = final_target
            try:
                with self.staged_file_abs.open("rb") as src:
                    while True:
                        chunk = src.read(self.policy.stream_chunk_bytes)
                        if not chunk:
                            break
                        _write_all_fd(dst_fd, chunk)
                os.fsync(dst_fd)
            except OSError as exc:
                if exc.errno == errno.ENOSPC:
                    raise InsufficientStorageError(
                        "Workspace storage ran out of space while finalizing snapshot."
                    ) from exc
                raise StorageWriteFailedError(
                    "Failed writing destination snapshot artifact.",
                    internal_detail=type(exc).__name__,
                ) from exc
            finally:
                os.close(dst_fd)

        _fsync_directory_best_effort(final_target.parent)

        verification = verify_file_integrity(
            self.layout.root,
            self.final_file_rel,
            expected_sha256=self.sha256_hex,
            expected_byte_size=self.byte_size,
        )
        if verification.status != IntegrityStatus.VALID:
            raise StorageWriteFailedError(
                "Finalized snapshot artifact failed post-write integrity verification.",
                internal_detail=str(verification.status),
            )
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
        """Clean staged payload and any uncommitted final artifact created by this operation."""
        if self.sqlite_committed:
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


@dataclass(frozen=True, slots=True)
class ReconciliationReport:
    """Summary of idempotent interrupted-ingestion reconciliation."""

    skipped_busy: bool
    cleaned_staging_dirs: int
    cleaned_uncommitted_artifacts: int
    cleaned_postcommit_remnants: int
    integrity_failures: tuple[str, ...]

    @property
    def storage_healthy(self) -> bool:
        return not self.integrity_failures


def _parse_manifest_safely(manifest_path: Path) -> dict[str, Any] | None:
    try:
        raw = manifest_path.read_text(encoding="utf-8")
        data = json.loads(raw)
        if not isinstance(data, dict):
            return None
        return data
    except (OSError, json.JSONDecodeError, UnicodeDecodeError):
        return None


def reconcile_workspace_ingestion(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
) -> ReconciliationReport:
    """Reconcile interrupted ingestions without deleting unrelated or active files."""
    layout = config.layout
    if not layout.staging_dir.is_dir():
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
    integrity_failures: list[str] = []

    try:
        for entry in sorted(layout.staging_dir.iterdir(), key=lambda p: p.name):
            if not entry.is_dir() or not entry.name.startswith("ingest_"):
                continue
            if entry.is_symlink() or entry.is_junction():
                continue

            manifest_path = entry / MANIFEST_FILENAME
            manifest = _parse_manifest_safely(manifest_path) if manifest_path.is_file() else None

            if manifest is not None and session_factory is not None:
                art_id_raw = manifest.get("artifact_id")
                final_rel_raw = manifest.get("final_relpath")
                if isinstance(art_id_raw, str) and isinstance(final_rel_raw, str):
                    committed = lookup_committed_artifact_tx(
                        session_factory, ArtifactId(art_id_raw)
                    )
                    if committed is None:
                        # Crashed before SQLite commit -> clean only owned unreferenced target
                        try:
                            target = resolve_contained_path(layout.root, final_rel_raw)
                            if target.is_file():
                                target.unlink()
                                cleaned_uncommitted += 1
                                try:
                                    if not any(target.parent.iterdir()):
                                        target.parent.rmdir()
                                except OSError:
                                    pass
                        except Exception:  # noqa: BLE001
                            integrity_failures.append(art_id_raw)
                    else:
                        # Crashed after commit before cleanup -> verify artifact and remove remnant
                        res = verify_file_integrity(
                            layout.root,
                            committed.relative_path,
                            expected_sha256=committed.sha256_hex,
                            expected_byte_size=committed.byte_size,
                        )
                        if res.status != IntegrityStatus.VALID:
                            integrity_failures.append(committed.id.value)
                        cleaned_remnants += 1

            shutil.rmtree(entry, ignore_errors=True)
            cleaned_staging += 1

        # Verify committed source snapshots on disk without modifying/deleting evidence
        if session_factory is not None:
            committed_artifacts = list_committed_snapshot_artifacts_tx(session_factory)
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
    )


def inspect_committed_snapshot_presence(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
) -> bool:
    """Fast non-hashing check that committed snapshots exist with expected sizes."""
    if session_factory is None:
        return True
    try:
        artifacts = list_committed_snapshot_artifacts_tx(session_factory)
        for art in artifacts:
            target = resolve_contained_path(config.layout.root, art.relative_path)
            if not target.is_file() or target.stat().st_size != art.byte_size:
                return False
    except Exception:  # noqa: BLE001
        return False
    return True
