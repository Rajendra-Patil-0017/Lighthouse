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
    ResourceNotFoundError,
    ServiceUnavailableError,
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
