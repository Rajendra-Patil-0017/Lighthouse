"""Bounded-memory SHA-256 checksum and file-integrity verification utilities."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from lighthouse_engine.errors import ResourceNotFoundError, ServiceUnavailableError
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
