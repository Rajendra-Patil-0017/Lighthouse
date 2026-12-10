"""Bounded-memory SHA-256 checksum and file-integrity verification utilities."""

from __future__ import annotations

import hashlib
import os
import stat
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import BinaryIO

from lighthouse_engine.errors import (
    DataIntegrityError,
    InsufficientStorageError,
    ResourceNotFoundError,
    ServiceUnavailableError,
    StorageWriteFailedError,
)
from lighthouse_engine.infrastructure.paths import resolve_contained_path


class IntegrityStatus(StrEnum):
    """Integrity verification outcomes for workspace-contained files."""

    VALID = "VALID"
    MISSING = "MISSING"
    CHECKSUM_MISMATCH = "CHECKSUM_MISMATCH"
    SIZE_MISMATCH = "SIZE_MISMATCH"
    INACCESSIBLE = "INACCESSIBLE"


@dataclass(frozen=True, slots=True)
class FileChecksumResult:
    """SHA-256 digest and byte size computed via bounded streaming reads."""

    sha256_hex: str
    byte_size: int


@dataclass(frozen=True, slots=True)
class IntegrityVerificationResult:
    """Structured outcome from verifying a stored file against expected metadata."""

    status: IntegrityStatus
    actual_sha256_hex: str | None = None
    actual_byte_size: int | None = None


def compute_file_integrity(
    workspace_root: Path,
    relative_path: str | Path,
    *,
    chunk_size: int = 65536,
) -> FileChecksumResult:
    """Compute SHA-256 and byte size in bounded chunks without reading whole files into RAM."""
    target = resolve_contained_path(workspace_root, relative_path)
    digest = hashlib.sha256()
    total_bytes = 0
    try:
        with target.open("rb") as handle:
            while True:
                chunk = handle.read(chunk_size)
                if not chunk:
                    break
                digest.update(chunk)
                total_bytes += len(chunk)
    except FileNotFoundError as exc:
        raise ResourceNotFoundError(
            "Artifact file does not exist.",
            context={"entity_type": "artifact"},
        ) from exc
    except OSError as exc:
        raise ServiceUnavailableError(
            "Artifact file is unavailable for reading.",
            context={"entity_type": "artifact"},
            internal_detail=type(exc).__name__,
        ) from exc

    return FileChecksumResult(sha256_hex=digest.hexdigest(), byte_size=total_bytes)


def verify_file_integrity(
    workspace_root: Path,
    relative_path: str | Path,
    *,
    expected_sha256: str,
    expected_byte_size: int | None = None,
) -> IntegrityVerificationResult:
    """Verify file existence, optional byte size, and SHA-256 digest safely."""
    try:
        measured = compute_file_integrity(workspace_root, relative_path)
    except ResourceNotFoundError:
        return IntegrityVerificationResult(status=IntegrityStatus.MISSING)
    except ServiceUnavailableError:
        return IntegrityVerificationResult(status=IntegrityStatus.INACCESSIBLE)

    if expected_byte_size is not None and measured.byte_size != expected_byte_size:
        return IntegrityVerificationResult(
            status=IntegrityStatus.SIZE_MISMATCH,
            actual_sha256_hex=measured.sha256_hex,
            actual_byte_size=measured.byte_size,
        )
    if measured.sha256_hex != expected_sha256:
        return IntegrityVerificationResult(
            status=IntegrityStatus.CHECKSUM_MISMATCH,
            actual_sha256_hex=measured.sha256_hex,
            actual_byte_size=measured.byte_size,
        )
    return IntegrityVerificationResult(
        status=IntegrityStatus.VALID,
        actual_sha256_hex=measured.sha256_hex,
        actual_byte_size=measured.byte_size,
    )


def open_verified_file_handle(
    workspace_root: Path,
    relative_path: str | Path,
    *,
    expected_sha256: str,
    expected_byte_size: int,
    chunk_size: int = 65536,
) -> BinaryIO:
    """Open one descriptor, verify exact byte size & SHA-256 on it, and rewind to offset 0."""
    target = resolve_contained_path(workspace_root, relative_path)
    flags = os.O_RDONLY
    if hasattr(os, "O_BINARY"):
        flags |= os.O_BINARY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW

    try:
        fd = os.open(target, flags)
    except FileNotFoundError as exc:
        raise ResourceNotFoundError(
            "Committed artifact file is missing from workspace storage.",
            context={"entity_type": "artifact"},
        ) from exc
    except OSError as exc:
        raise ServiceUnavailableError(
            "Committed artifact file could not be opened safely.",
            context={"entity_type": "artifact"},
            internal_detail=type(exc).__name__,
        ) from exc

    handle: BinaryIO | None = None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise DataIntegrityError(
                "Committed artifact path is not a regular file.",
                context={"entity_type": "artifact"},
            )
        handle = os.fdopen(fd, "rb")
        fd = -1  # Ownership transferred to handle.
        digest = hashlib.sha256()
        total_bytes = 0
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
            total_bytes += len(chunk)

        if total_bytes != expected_byte_size:
            raise DataIntegrityError(
                "Committed artifact byte size does not match registered metadata.",
                context={"entity_type": "artifact"},
            )
        if digest.hexdigest() != expected_sha256:
            raise DataIntegrityError(
                "Committed artifact SHA-256 checksum does not match registered metadata.",
                context={"entity_type": "artifact"},
            )
        handle.seek(0)
        return handle
    except Exception:
        if handle is not None:
            handle.close()
        elif fd >= 0:
            os.close(fd)
        raise


def copy_verified_file_to_destination(
    workspace_root: Path,
    relative_path: str | Path,
    *,
    destination_path: Path,
    expected_sha256: str,
    expected_byte_size: int,
    chunk_size: int = 65536,
) -> None:
    """Open one source descriptor, stream-hash to exclusive destination, and verify SHA-256."""
    import errno

    target = resolve_contained_path(workspace_root, relative_path)
    src_flags = os.O_RDONLY
    dst_flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
    if hasattr(os, "O_BINARY"):
        src_flags |= os.O_BINARY
        dst_flags |= os.O_BINARY
    if hasattr(os, "O_NOFOLLOW"):
        src_flags |= os.O_NOFOLLOW

    try:
        src_fd = os.open(target, src_flags)
    except FileNotFoundError as exc:
        raise ResourceNotFoundError(
            "Committed artifact file is missing from workspace storage.",
            context={"entity_type": "artifact"},
        ) from exc
    except OSError as exc:
        raise ServiceUnavailableError(
            "Committed artifact file could not be opened safely.",
            context={"entity_type": "artifact"},
            internal_detail=type(exc).__name__,
        ) from exc

    dst_fd = -1
    src_closed = False
    try:
        st = os.fstat(src_fd)
        if not stat.S_ISREG(st.st_mode):
            raise DataIntegrityError(
                "Committed artifact path is not a regular file.",
                context={"entity_type": "artifact"},
            )
        dst_fd = os.open(destination_path, dst_flags, 0o600)
        digest = hashlib.sha256()
        total_bytes = 0
        with os.fdopen(src_fd, "rb") as handle:
            src_closed = True
            while True:
                chunk = handle.read(chunk_size)
                if not chunk:
                    break
                digest.update(chunk)
                total_bytes += len(chunk)
                view = memoryview(chunk)
                written = 0
                while written < len(view):
                    written += os.write(dst_fd, view[written:])
        os.fsync(dst_fd)
        os.close(dst_fd)
        dst_fd = -1

        if total_bytes != expected_byte_size:
            raise DataIntegrityError(
                "Committed artifact byte size does not match registered metadata.",
                context={"entity_type": "artifact"},
            )
        if digest.hexdigest() != expected_sha256:
            raise DataIntegrityError(
                "Committed artifact SHA-256 checksum does not match registered metadata.",
                context={"entity_type": "artifact"},
            )
    except OSError as exc:
        destination_path.unlink(missing_ok=True)
        if exc.errno == errno.ENOSPC:
            raise InsufficientStorageError(
                "Workspace storage ran out of space preparing verified artifact copy."
            ) from exc
        raise StorageWriteFailedError(
            "Failed preparing verified canonical artifact copy.",
            internal_detail=type(exc).__name__,
        ) from exc
    except Exception:
        destination_path.unlink(missing_ok=True)
        raise
    finally:
        if dst_fd >= 0:
            try:
                os.close(dst_fd)
            except OSError:
                pass
        if not src_closed and src_fd >= 0:
            try:
                os.close(src_fd)
            except OSError:
                pass
