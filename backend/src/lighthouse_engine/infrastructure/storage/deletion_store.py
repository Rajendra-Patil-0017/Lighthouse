"""Operation-owned deletion staging, non-overwriting relocation, rollback, purge, and recovery."""

from __future__ import annotations

import datetime as dt
import errno
import json
import os
import stat
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from lighthouse_engine.config import WorkspaceLayout
from lighthouse_engine.domain.deletion import ArtifactTransferState, DeletionOperationStatus
from lighthouse_engine.domain.identifiers import DatasetId, DeletionOperationId
from lighthouse_engine.errors import (
    StateConflictError,
    StorageWriteFailedError,
    UnsafePathError,
)
from lighthouse_engine.infrastructure.database import (
    DbSessionFactory,
    DeletionOperationArtifactRecord,
    DeletionOperationRecord,
    dataset_row_exists_tx,
    finalize_completed_deletion_tx,
    finalize_rolled_back_deletion_tx,
    list_deletion_operation_artifacts_tx,
    list_incomplete_deletion_operations_tx,
    transition_deletion_operation_tx,
    update_deletion_artifact_transfer_tx,
)
from lighthouse_engine.infrastructure.paths import ensure_safe_relative_path, resolve_contained_path
from lighthouse_engine.infrastructure.storage.artifacts import (
    _assert_no_case_collision,
    resolve_owned_artifact_path,
)

DELETION_STAGING_PREFIX = "del_"
DELETION_MANIFEST_FILENAME = "manifest.json"
DELETION_ARTIFACTS_SUBDIR = "artifacts"


@dataclass(frozen=True, slots=True)
class DeletionRecoverySummary:
    """Summary of deletion-journal recovery executed during startup reconciliation."""

    rolled_back_operations: int
    purged_operations: int
    blocked_operations: tuple[str, ...]
    unknown_staging_dirs: tuple[str, ...]


def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _is_posix_filesystem() -> bool:
    """Report the relocation implementation's filesystem family without changing global os.name."""
    return os.name != "nt"


def _fsync_directory_best_effort(directory: Path) -> None:
    if not _is_posix_filesystem():
        return
    flags = getattr(os, "O_RDONLY", 0)
    try:
        fd = os.open(directory, flags)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _write_all_fd(fd: int, data: bytes) -> None:
    view = memoryview(data)
    written = 0
    while written < len(view):
        written += os.write(fd, view[written:])


def _lstat_regular_owned_file(
    layout: WorkspaceLayout,
    relpath: str,
    *,
    expected_device_id: str | None = None,
    expected_inode: str | None = None,
) -> tuple[Path, os.stat_result]:
    """Validate containment, no symlinks/junctions, S_ISREG, st_nlink==1, and optional identity."""
    safe_rel = ensure_safe_relative_path(relpath)
    target = resolve_contained_path(layout.root, safe_rel)
    _assert_no_case_collision(layout.root, safe_rel)
    if target.is_symlink() or target.is_junction():
        raise UnsafePathError("Target file cannot be a symbolic link or junction.")
    lstat_res = os.lstat(target)
    if stat.S_ISLNK(lstat_res.st_mode):
        raise UnsafePathError("Target file cannot be a symbolic link.")
    if not stat.S_ISREG(lstat_res.st_mode):
        raise StateConflictError("Target path is not a regular file.")
    if lstat_res.st_nlink > 1:
        raise StateConflictError("Target file has multiple hard links.")
    if expected_device_id is not None and str(lstat_res.st_dev) != expected_device_id:
        raise StateConflictError("Target file device identity does not match recorded journal.")
    if expected_inode is not None and str(lstat_res.st_ino) != expected_inode:
        raise StateConflictError("Target file inode identity does not match recorded journal.")
    return target, lstat_res


def _inspect_interrupted_relocation_pair(
    layout: WorkspaceLayout,
    *,
    operation: DeletionOperationRecord,
    artifact: DeletionOperationArtifactRecord,
) -> tuple[Path, os.stat_result, Path, os.stat_result]:
    """Validate the legitimate POSIX link-created/source-not-unlinked intermediate state."""
    if not _is_posix_filesystem():
        raise StateConflictError("Interrupted hard-link relocation is only recoverable on POSIX.")

    expected_staging_relpath = (
        f"staging/del_{operation.id.value}/{DELETION_ARTIFACTS_SUBDIR}/{artifact.artifact_id}.art"
    )
    if artifact.staging_relpath != expected_staging_relpath:
        raise StateConflictError(
            "Deletion staging path disagrees with the durable operation journal."
        )

    safe_original = ensure_safe_relative_path(artifact.original_relpath)
    safe_staging = ensure_safe_relative_path(artifact.staging_relpath)
    original_abs = resolve_contained_path(layout.root, safe_original)
    staging_abs = resolve_contained_path(layout.root, safe_staging)
    _assert_no_case_collision(layout.root, safe_original)
    _assert_no_case_collision(layout.root, safe_staging)

    if (
        original_abs.is_symlink()
        or original_abs.is_junction()
        or staging_abs.is_symlink()
        or staging_abs.is_junction()
    ):
        raise UnsafePathError("Interrupted relocation paths cannot be symbolic links or junctions.")

    try:
        original_stat = os.lstat(original_abs)
        staging_stat = os.lstat(staging_abs)
    except OSError as exc:
        raise StateConflictError(
            "Interrupted relocation identity could not be re-lstat'ed."
        ) from exc

    for target_stat in (original_stat, staging_stat):
        if stat.S_ISLNK(target_stat.st_mode):
            raise UnsafePathError("Interrupted relocation target cannot be a symbolic link.")
        if not stat.S_ISREG(target_stat.st_mode):
            raise StateConflictError("Interrupted relocation target is not a regular file.")

    if (
        original_stat.st_nlink != 2
        or staging_stat.st_nlink != 2
        or original_stat.st_dev != staging_stat.st_dev
        or original_stat.st_ino != staging_stat.st_ino
    ):
        raise StateConflictError(
            "Interrupted relocation paths do not represent exactly one authorized two-link file."
        )
    if artifact.file_device_id is not None and str(original_stat.st_dev) != artifact.file_device_id:
        raise StateConflictError(
            "Interrupted relocation device identity does not match the journal."
        )
    if artifact.file_inode is not None and str(original_stat.st_ino) != artifact.file_inode:
        raise StateConflictError(
            "Interrupted relocation inode identity does not match the journal."
        )
    if (
        original_stat.st_size != artifact.expected_byte_size
        or staging_stat.st_size != artifact.expected_byte_size
    ):
        raise StateConflictError("Interrupted relocation size does not match the journal.")

    return original_abs, original_stat, staging_abs, staging_stat


def relocate_file_non_overwriting(
    layout: WorkspaceLayout,
    *,
    src_relpath: str,
    dst_relpath: str,
    expected_device_id: str | None = None,
    expected_inode: str | None = None,
) -> tuple[str, str, int]:
    """Relocate a workspace-contained file atomically on same filesystem without overwriting."""
    src_abs, src_stat = _lstat_regular_owned_file(
        layout,
        src_relpath,
        expected_device_id=expected_device_id,
        expected_inode=expected_inode,
    )
    dst_safe_rel = ensure_safe_relative_path(dst_relpath)
    dst_abs = resolve_owned_artifact_path(layout, dst_safe_rel)
    dst_parent = dst_abs.parent
    if not dst_parent.is_dir() or dst_parent.is_symlink() or dst_parent.is_junction():
        raise StorageWriteFailedError("Relocation destination parent directory is invalid.")
    dst_parent_stat = os.lstat(dst_parent)
    if src_stat.st_dev != dst_parent_stat.st_dev:
        raise StorageWriteFailedError(
            "Cross-filesystem relocation is disallowed without an explicit safe protocol."
        )

    try:
        os.lstat(dst_abs)
    except FileNotFoundError:
        pass
    except OSError as exc:
        raise StorageWriteFailedError(
            "Could not inspect relocation destination.",
            internal_detail=type(exc).__name__,
        ) from exc
    else:
        raise StateConflictError(
            "Relocation destination already exists; refusing to overwrite.",
            context={"entity_type": "artifact"},
        )

    if not _is_posix_filesystem():
        # Windows CPython os.rename uses MoveFileExW without MOVEFILE_REPLACE_EXISTING or COPY.
        try:
            os.rename(src_abs, dst_abs)
        except FileExistsError as exc:
            raise StateConflictError(
                "Relocation destination already exists; refusing to overwrite.",
                context={"entity_type": "artifact"},
            ) from exc
        except OSError as exc:
            if exc.errno == errno.EXDEV:
                raise StorageWriteFailedError(
                    "Cross-volume relocation is not supported cleanly."
                ) from exc
            raise StorageWriteFailedError(
                "Failed relocating artifact cleanly on Windows.",
                internal_detail=type(exc).__name__,
            ) from exc
    else:
        # POSIX atomic link(2) fails with FileExistsError and never silently overwrites dst.
        try:
            os.link(src_abs, dst_abs)
        except FileExistsError as exc:
            raise StateConflictError(
                "Relocation destination already exists; refusing to overwrite.",
                context={"entity_type": "artifact"},
            ) from exc
        except OSError as exc:
            raise StorageWriteFailedError(
                "Failed creating non-overwriting hard link for relocation.",
                internal_detail=type(exc).__name__,
            ) from exc

        try:
            linked_stat = os.lstat(dst_abs)
            if linked_stat.st_dev != src_stat.st_dev or linked_stat.st_ino != src_stat.st_ino:
                raise StateConflictError("Relocated file identity verification mismatch.")
        except Exception:
            try:
                if dst_abs.exists():
                    os.unlink(dst_abs)
            except OSError:
                pass
            raise

        _fsync_directory_best_effort(dst_parent)
        try:
            os.unlink(src_abs)
        except OSError as exc:
            raise StorageWriteFailedError(
                "Failed unlinking original after creating staging link.",
                internal_detail=type(exc).__name__,
            ) from exc

    _fsync_directory_best_effort(dst_parent)
    _fsync_directory_best_effort(src_abs.parent)
    moved_stat = os.lstat(dst_abs)
    return str(moved_stat.st_dev), str(moved_stat.st_ino), int(moved_stat.st_size)


def open_deletion_staging(
    layout: WorkspaceLayout,
    *,
    operation_id: DeletionOperationId,
    dataset_id: DatasetId,
    plan_fingerprint: str,
) -> Path:
    """Create exclusive operation-owned staging directory and minimal ownership manifest."""
    layout.staging_dir.mkdir(parents=True, exist_ok=True)
    if layout.staging_dir.is_symlink() or layout.staging_dir.is_junction():
        raise UnsafePathError("Staging root directory cannot be a symlink or junction.")

    op_rel = ensure_safe_relative_path(f"staging/{DELETION_STAGING_PREFIX}{operation_id.value}")
    op_dir = resolve_owned_artifact_path(layout, op_rel)
    try:
        op_dir.mkdir(parents=False, exist_ok=False)
    except FileExistsError as exc:
        raise StateConflictError("Deletion staging directory already exists.") from exc
    except OSError as exc:
        raise StorageWriteFailedError(
            "Could not create deletion staging directory.",
            internal_detail=type(exc).__name__,
        ) from exc

    art_subdir_rel = ensure_safe_relative_path(
        f"staging/{DELETION_STAGING_PREFIX}{operation_id.value}/{DELETION_ARTIFACTS_SUBDIR}"
    )
    art_subdir = resolve_owned_artifact_path(layout, art_subdir_rel)
    art_subdir.mkdir(parents=False, exist_ok=False)

    manifest_rel = ensure_safe_relative_path(
        f"staging/{DELETION_STAGING_PREFIX}{operation_id.value}/{DELETION_MANIFEST_FILENAME}"
    )
    manifest_abs = resolve_owned_artifact_path(layout, manifest_rel)
    manifest_payload = json.dumps(
        {
            "operation_type": "dataset_deletion",
            "operation_id": operation_id.value,
            "dataset_id": dataset_id.value,
            "plan_fingerprint": plan_fingerprint,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")

    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
    if hasattr(os, "O_BINARY"):
        flags |= os.O_BINARY
    fd = os.open(manifest_abs, flags, 0o600)
    try:
        _write_all_fd(fd, manifest_payload)
        os.fsync(fd)
    finally:
        os.close(fd)
    _fsync_directory_best_effort(op_dir)
    return op_dir


def _cleanup_empty_deletion_staging(
    layout: WorkspaceLayout,
    *,
    operation_id: DeletionOperationId,
) -> bool:
    """Remove known manifest & empty deletion staging dirs without recursive deletion."""
    op_rel_str = f"staging/{DELETION_STAGING_PREFIX}{operation_id.value}"
    op_dir = resolve_contained_path(layout.root, ensure_safe_relative_path(op_rel_str))
    if not op_dir.exists():
        return True
    if op_dir.is_symlink() or op_dir.is_junction() or not op_dir.is_dir():
        return False

    artifacts_dir = op_dir / DELETION_ARTIFACTS_SUBDIR
    if artifacts_dir.exists():
        if artifacts_dir.is_symlink() or artifacts_dir.is_junction() or not artifacts_dir.is_dir():
            return False
        try:
            artifacts_dir.rmdir()
        except OSError:
            return False

    manifest_file = op_dir / DELETION_MANIFEST_FILENAME
    if manifest_file.exists():
        if manifest_file.is_symlink() or manifest_file.is_junction() or not manifest_file.is_file():
            return False
        try:
            manifest_file.unlink()
        except OSError:
            return False

    try:
        op_dir.rmdir()
    except OSError:
        return False
    return True


def _prune_empty_dataset_leaf_directories(
    layout: WorkspaceLayout,
    *,
    dataset_id: str,
    artifacts: tuple[DeletionOperationArtifactRecord, ...],
) -> None:
    """Safely rmdir empty dataset-owned artifact directories without touching unregistered items."""
    candidate_dirs: set[Path] = set()
    ws_root = layout.root.resolve()
    for art in artifacts:
        try:
            target = resolve_contained_path(layout.root, art.original_relpath)
        except Exception:  # noqa: BLE001
            continue
        cur = target.parent
        while cur != ws_root and cur.is_relative_to(ws_root):
            if cur.name == dataset_id or (cur.parent != ws_root and cur.parent.name == dataset_id):
                candidate_dirs.add(cur)
                if cur.name == dataset_id:
                    break
                cur = cur.parent
            else:
                break

    # Remove deepest subdirectories first via non-recursive rmdir()
    for path in sorted(candidate_dirs, key=lambda p: len(p.parts), reverse=True):
        try:
            if path.is_dir() and not path.is_symlink() and not path.is_junction():
                path.rmdir()
        except OSError:
            pass


def stage_deletion_artifacts(
    layout: WorkspaceLayout,
    session_factory: DbSessionFactory,
    *,
    operation: DeletionOperationRecord,
    artifacts: tuple[DeletionOperationArtifactRecord, ...],
    stage_hook: Callable[[str, str | None], None] | None = None,
    now_utc_fn: Callable[[], dt.datetime] | None = None,
) -> DeletionOperationRecord:
    """Stage authorized dataset artifacts into operation-owned staging without overwriting."""
    clock = now_utc_fn or _utc_now
    current_op = transition_deletion_operation_tx(
        session_factory,
        operation.id,
        target_status=DeletionOperationStatus.STAGING,
        now_utc=clock(),
    )
    open_deletion_staging(
        layout,
        operation_id=operation.id,
        dataset_id=DatasetId(operation.dataset_id),
        plan_fingerprint=operation.plan_fingerprint,
    )
    if callable(stage_hook):
        stage_hook("before_first_relocation", None)

    for art in artifacts:
        if art.initial_safety_status == "missing":
            orig_abs = resolve_contained_path(layout.root, art.original_relpath)
            if orig_abs.exists() or orig_abs.is_symlink() or orig_abs.is_junction():
                raise StateConflictError(
                    "Previously missing artifact unexpectedly appeared before deletion execution."
                )
            continue

        _, orig_stat = _lstat_regular_owned_file(layout, art.original_relpath)
        dev_id = str(orig_stat.st_dev)
        inode = str(orig_stat.st_ino)
        update_deletion_artifact_transfer_tx(
            session_factory,
            operation_id=operation.id,
            artifact_id=art.artifact_id,
            transfer_state=ArtifactTransferState.STAGING_INITIATED,
            file_device_id=dev_id,
            file_inode=inode,
        )
        if callable(stage_hook):
            stage_hook("before_relocation", art.artifact_id)

        relocate_file_non_overwriting(
            layout,
            src_relpath=art.original_relpath,
            dst_relpath=art.staging_relpath,
            expected_device_id=dev_id,
            expected_inode=inode,
        )
        if callable(stage_hook):
            stage_hook("after_relocation_before_progress", art.artifact_id)

        update_deletion_artifact_transfer_tx(
            session_factory,
            operation_id=operation.id,
            artifact_id=art.artifact_id,
            transfer_state=ArtifactTransferState.STAGED,
            file_device_id=dev_id,
            file_inode=inode,
        )
        if callable(stage_hook):
            stage_hook("after_artifact_staged", art.artifact_id)

    current_op = transition_deletion_operation_tx(
        session_factory,
        operation.id,
        target_status=DeletionOperationStatus.STAGED,
        now_utc=clock(),
    )
    if callable(stage_hook):
        stage_hook("after_full_staging", None)
    return current_op


def rollback_deletion_staging(
    layout: WorkspaceLayout,
    session_factory: DbSessionFactory,
    *,
    operation: DeletionOperationRecord,
    error_code: str | None = None,
    rollback_hook: Callable[[str, str | None], None] | None = None,
    now_utc_fn: Callable[[], dt.datetime] | None = None,
) -> DeletionOperationRecord:
    """Conservatively restore staged artifacts pre-commit or mark recovery_blocked on conflict."""
    if operation.metadata_committed or operation.status not in {
        DeletionOperationStatus.AUTHORIZED,
        DeletionOperationStatus.STAGING,
        DeletionOperationStatus.STAGED,
        DeletionOperationStatus.ROLLBACK_PENDING,
    }:
        raise StateConflictError("Cannot roll back after dataset metadata commit.")
    clock = now_utc_fn or _utc_now

    op = transition_deletion_operation_tx(
        session_factory,
        operation.id,
        target_status=DeletionOperationStatus.ROLLBACK_PENDING,
        error_code=error_code,
        now_utc=clock(),
    )
    artifacts = list_deletion_operation_artifacts_tx(session_factory, op.id)
    restored_count = 0
    had_conflict = False

    for art in artifacts:
        if art.transfer_state in {
            ArtifactTransferState.PENDING,
            ArtifactTransferState.MISSING_AT_PLAN,
            ArtifactTransferState.RESTORED,
        }:
            if art.transfer_state == ArtifactTransferState.RESTORED:
                restored_count += 1
            continue

        if art.transfer_state not in {
            ArtifactTransferState.STAGING_INITIATED,
            ArtifactTransferState.STAGED,
        }:
            had_conflict = True
            update_deletion_artifact_transfer_tx(
                session_factory,
                operation_id=op.id,
                artifact_id=art.artifact_id,
                transfer_state=ArtifactTransferState.BLOCKED,
            )
            continue

        if callable(rollback_hook):
            rollback_hook("before_restore", art.artifact_id)

        try:
            orig_abs = resolve_contained_path(layout.root, art.original_relpath)
            stage_abs = resolve_contained_path(layout.root, art.staging_relpath)
            orig_exists = orig_abs.exists() or orig_abs.is_symlink() or orig_abs.is_junction()
            stage_exists = stage_abs.exists() or stage_abs.is_symlink() or stage_abs.is_junction()
        except Exception:  # noqa: BLE001
            had_conflict = True
            update_deletion_artifact_transfer_tx(
                session_factory,
                operation_id=op.id,
                artifact_id=art.artifact_id,
                transfer_state=ArtifactTransferState.BLOCKED,
            )
            continue

        if (
            art.transfer_state == ArtifactTransferState.STAGING_INITIATED
            and orig_exists
            and not stage_exists
        ):
            try:
                _lstat_regular_owned_file(
                    layout,
                    art.original_relpath,
                    expected_device_id=art.file_device_id,
                    expected_inode=art.file_inode,
                )
                update_deletion_artifact_transfer_tx(
                    session_factory,
                    operation_id=op.id,
                    artifact_id=art.artifact_id,
                    transfer_state=ArtifactTransferState.RESTORED,
                )
                restored_count += 1
            except Exception:  # noqa: BLE001
                had_conflict = True
                update_deletion_artifact_transfer_tx(
                    session_factory,
                    operation_id=op.id,
                    artifact_id=art.artifact_id,
                    transfer_state=ArtifactTransferState.BLOCKED,
                )
            continue

        if stage_exists and not orig_exists:
            try:
                orig_abs.parent.mkdir(parents=True, exist_ok=True)
                relocate_file_non_overwriting(
                    layout,
                    src_relpath=art.staging_relpath,
                    dst_relpath=art.original_relpath,
                    expected_device_id=art.file_device_id,
                    expected_inode=art.file_inode,
                )
                update_deletion_artifact_transfer_tx(
                    session_factory,
                    operation_id=op.id,
                    artifact_id=art.artifact_id,
                    transfer_state=ArtifactTransferState.RESTORED,
                )
                restored_count += 1
            except Exception:  # noqa: BLE001
                had_conflict = True
                update_deletion_artifact_transfer_tx(
                    session_factory,
                    operation_id=op.id,
                    artifact_id=art.artifact_id,
                    transfer_state=ArtifactTransferState.BLOCKED,
                )
            continue

        if (
            _is_posix_filesystem()
            and art.transfer_state == ArtifactTransferState.STAGING_INITIATED
            and orig_exists
            and stage_exists
        ):
            try:
                (
                    original_abs,
                    original_stat,
                    staging_abs,
                    staging_stat,
                ) = _inspect_interrupted_relocation_pair(
                    layout,
                    operation=op,
                    artifact=art,
                )
                staging_abs.unlink()
                _fsync_directory_best_effort(staging_abs.parent)
                remaining_stat = os.lstat(original_abs)
                if (
                    remaining_stat.st_dev != original_stat.st_dev
                    or remaining_stat.st_ino != original_stat.st_ino
                    or remaining_stat.st_nlink != 1
                    or remaining_stat.st_size != staging_stat.st_size
                ):
                    raise StateConflictError(
                        "Original artifact identity changed while resolving interrupted relocation."
                    )
                update_deletion_artifact_transfer_tx(
                    session_factory,
                    operation_id=op.id,
                    artifact_id=art.artifact_id,
                    transfer_state=ArtifactTransferState.RESTORED,
                )
                restored_count += 1
            except Exception:  # noqa: BLE001
                had_conflict = True
                update_deletion_artifact_transfer_tx(
                    session_factory,
                    operation_id=op.id,
                    artifact_id=art.artifact_id,
                    transfer_state=ArtifactTransferState.BLOCKED,
                )
            continue

        # Either both occupied, or both missing for a staged item -> never guess or overwrite
        had_conflict = True
        update_deletion_artifact_transfer_tx(
            session_factory,
            operation_id=op.id,
            artifact_id=art.artifact_id,
            transfer_state=ArtifactTransferState.BLOCKED,
        )

    if had_conflict or not _cleanup_empty_deletion_staging(layout, operation_id=op.id):
        return transition_deletion_operation_tx(
            session_factory,
            op.id,
            target_status=DeletionOperationStatus.RECOVERY_BLOCKED,
            error_code="DELETION_RECOVERY_BLOCKED",
            restored_file_count=restored_count,
            now_utc=clock(),
        )

    return finalize_rolled_back_deletion_tx(
        session_factory,
        operation_id=op.id,
        restored_file_count=restored_count,
        error_code=error_code,
        now_utc=clock(),
    )


def purge_deletion_staging(
    layout: WorkspaceLayout,
    session_factory: DbSessionFactory,
    *,
    operation: DeletionOperationRecord,
    purge_hook: Callable[[str, str | None], None] | None = None,
    now_utc_fn: Callable[[], dt.datetime] | None = None,
) -> DeletionOperationRecord:
    """Purge staged artifacts post-commit without deleting unregistered files."""
    if not operation.metadata_committed:
        raise StateConflictError("Refusing to purge staged artifacts prior to metadata commit.")
    clock = now_utc_fn or _utc_now

    op = operation
    if op.status == DeletionOperationStatus.METADATA_COMMITTED:
        op = transition_deletion_operation_tx(
            session_factory,
            op.id,
            target_status=DeletionOperationStatus.PURGING,
            now_utc=clock(),
        )

    artifacts = list_deletion_operation_artifacts_tx(session_factory, op.id)
    purged_count = 0
    missing_count = 0
    blocked = False

    if callable(purge_hook):
        purge_hook("before_first_purge", None)

    for art in artifacts:
        if art.transfer_state == ArtifactTransferState.PURGED:
            purged_count += 1
            continue
        if art.transfer_state in {
            ArtifactTransferState.MISSING_AT_PLAN,
            ArtifactTransferState.MISSING_AT_PURGE,
        }:
            if art.transfer_state == ArtifactTransferState.MISSING_AT_PLAN:
                update_deletion_artifact_transfer_tx(
                    session_factory,
                    operation_id=op.id,
                    artifact_id=art.artifact_id,
                    transfer_state=ArtifactTransferState.MISSING_AT_PURGE,
                )
            missing_count += 1
            continue

        if art.transfer_state not in {
            ArtifactTransferState.STAGED,
            ArtifactTransferState.STAGING_INITIATED,
        }:
            blocked = True
            continue

        try:
            stage_abs = resolve_contained_path(layout.root, art.staging_relpath)
            stage_exists = stage_abs.exists() or stage_abs.is_symlink() or stage_abs.is_junction()
        except Exception:  # noqa: BLE001
            blocked = True
            continue

        if not stage_exists:
            # Already removed in prior post-commit attempt -> treat idempotently
            update_deletion_artifact_transfer_tx(
                session_factory,
                operation_id=op.id,
                artifact_id=art.artifact_id,
                transfer_state=ArtifactTransferState.MISSING_AT_PURGE,
            )
            missing_count += 1
            continue

        try:
            verified_abs, _ = _lstat_regular_owned_file(
                layout,
                art.staging_relpath,
                expected_device_id=art.file_device_id,
                expected_inode=art.file_inode,
            )
            if callable(purge_hook):
                purge_hook("before_unlink_staged", art.artifact_id)
            verified_abs.unlink()
            _fsync_directory_best_effort(verified_abs.parent)
            if callable(purge_hook):
                purge_hook("after_unlink_before_progress", art.artifact_id)
            update_deletion_artifact_transfer_tx(
                session_factory,
                operation_id=op.id,
                artifact_id=art.artifact_id,
                transfer_state=ArtifactTransferState.PURGED,
            )
            purged_count += 1
        except (PermissionError, OSError):
            blocked = True
            break
        except StateConflictError:
            blocked = True
            update_deletion_artifact_transfer_tx(
                session_factory,
                operation_id=op.id,
                artifact_id=art.artifact_id,
                transfer_state=ArtifactTransferState.BLOCKED,
            )
            break

    if blocked:
        return transition_deletion_operation_tx(
            session_factory,
            op.id,
            target_status=DeletionOperationStatus.RECOVERY_BLOCKED,
            error_code="DELETION_RECOVERY_BLOCKED",
            purged_file_count=purged_count,
            missing_file_count=missing_count,
            now_utc=clock(),
        )

    if callable(purge_hook):
        purge_hook("after_files_purged_before_dir_cleanup", None)

    if not _cleanup_empty_deletion_staging(layout, operation_id=op.id):
        return transition_deletion_operation_tx(
            session_factory,
            op.id,
            target_status=DeletionOperationStatus.RECOVERY_BLOCKED,
            error_code="UNEXPECTED_STAGING_CONTENTS",
            purged_file_count=purged_count,
            missing_file_count=missing_count,
            now_utc=clock(),
        )

    _prune_empty_dataset_leaf_directories(
        layout,
        dataset_id=op.dataset_id,
        artifacts=artifacts,
    )
    if callable(purge_hook):
        purge_hook("after_dir_cleanup_before_finalize", None)

    return finalize_completed_deletion_tx(
        session_factory,
        operation_id=op.id,
        purged_file_count=purged_count,
        missing_file_count=missing_count,
        now_utc=clock(),
    )


def reconcile_deletion_operations(
    layout: WorkspaceLayout,
    session_factory: DbSessionFactory | None,
) -> DeletionRecoverySummary:
    """Reconcile durable deletion journals and inspect staging/del_* under workspace lock."""
    rolled_back = 0
    purged = 0
    blocked_ops: list[str] = []
    unknown_dirs: list[str] = []
    known_active_dir_names: set[str] = set()

    if session_factory is not None:
        incomplete = list_incomplete_deletion_operations_tx(session_factory)
        for op in incomplete:
            if op.staging_relpath:
                known_active_dir_names.add(Path(op.staging_relpath).name)

            if op.status == DeletionOperationStatus.RECOVERY_BLOCKED:
                blocked_ops.append(op.id.value)
                continue

            if op.metadata_committed:
                # Verify DB agrees metadata is actually absent
                ds_still_exists = dataset_row_exists_tx(
                    session_factory,
                    DatasetId(op.dataset_id),
                )
                if ds_still_exists:
                    transition_deletion_operation_tx(
                        session_factory,
                        op.id,
                        target_status=DeletionOperationStatus.RECOVERY_BLOCKED,
                        error_code="DELETION_METADATA_MISMATCH",
                        now_utc=_utc_now(),
                    )
                    blocked_ops.append(op.id.value)
                    continue
                res_op = purge_deletion_staging(layout, session_factory, operation=op)
                if res_op.status == DeletionOperationStatus.COMPLETED:
                    purged += 1
                else:
                    blocked_ops.append(op.id.value)
            else:
                res_op = rollback_deletion_staging(
                    layout,
                    session_factory,
                    operation=op,
                    error_code="INTERRUPTED_PRE_COMMIT",
                )
                if res_op.status == DeletionOperationStatus.ROLLED_BACK:
                    rolled_back += 1
                else:
                    blocked_ops.append(op.id.value)

    if layout.staging_dir.is_dir():
        for entry in sorted(layout.staging_dir.iterdir(), key=lambda p: p.name):
            if not entry.name.startswith(DELETION_STAGING_PREFIX):
                continue
            if entry.name not in known_active_dir_names:
                # Never auto-delete unknown or orphaned del_* directory without journal
                unknown_dirs.append(entry.name)

    return DeletionRecoverySummary(
        rolled_back_operations=rolled_back,
        purged_operations=purged,
        blocked_operations=tuple(blocked_ops),
        unknown_staging_dirs=tuple(unknown_dirs),
    )
