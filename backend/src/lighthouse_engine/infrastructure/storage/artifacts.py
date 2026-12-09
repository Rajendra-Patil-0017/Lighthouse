"""Owned artifact storage path construction and exclusive-create primitives."""

from __future__ import annotations

import os
import re
from enum import StrEnum
from pathlib import Path

from lighthouse_engine.config import WorkspaceLayout
from lighthouse_engine.domain.identifiers import ArtifactId, DatasetId, ExecutionId
from lighthouse_engine.errors import InvalidInputError, StateConflictError
from lighthouse_engine.infrastructure.paths import ensure_safe_relative_path, resolve_contained_path

SAFE_EXTENSION_RE = re.compile(r"^[a-z0-9]{1,12}$")


class ArtifactCategory(StrEnum):
    """Supported and reserved workspace artifact ownership categories."""

    SOURCE_SNAPSHOT = "source_snapshot"
    CANONICAL_DATASET = "canonical_dataset"
    # Reserved for future phases (Phases 3–5); not implemented as full workflows in Part 2.2
    PROCESSED_OUTPUT = "processed_output"
    QUARANTINE = "quarantine"
    STAGING = "staging"
    ORPHAN = "orphan"
    PREVIEW = "preview"


RESERVED_FUTURE_CATEGORIES: frozenset[ArtifactCategory] = frozenset(
    {
        ArtifactCategory.PROCESSED_OUTPUT,
        ArtifactCategory.QUARANTINE,
        ArtifactCategory.STAGING,
        ArtifactCategory.ORPHAN,
        ArtifactCategory.PREVIEW,
    }
)


def validate_extension(extension: str) -> str:
    """Normalize and validate a simple lowercase alphanumeric file extension."""
    cleaned = extension.lstrip(".").lower() if isinstance(extension, str) else ""
    if not SAFE_EXTENSION_RE.fullmatch(cleaned):
        raise InvalidInputError(
            "Invalid artifact file extension.",
            context={"field": "extension"},
        )
    return cleaned


def build_owned_artifact_relative_path(
    category: ArtifactCategory,
    *,
    dataset_id: DatasetId,
    artifact_id: ArtifactId,
    extension: str,
    execution_id: ExecutionId | None = None,
) -> Path:
    """Build portable workspace-relative path solely from validated opaque IDs."""
    ext = validate_extension(extension)
    filename = f"{artifact_id.value}.{ext}"

    if category == ArtifactCategory.SOURCE_SNAPSHOT:
        return Path("snapshots") / dataset_id.value / filename
    if category == ArtifactCategory.CANONICAL_DATASET:
        return Path("outputs") / dataset_id.value / "canonical" / filename
    if category == ArtifactCategory.ORPHAN:
        return Path("orphan_artifacts") / dataset_id.value / filename
    if category == ArtifactCategory.PREVIEW:
        return Path("cache") / dataset_id.value / filename
    if category == ArtifactCategory.STAGING:
        if execution_id is None:
            raise InvalidInputError("execution_id is required for staging artifacts.")
        return Path("staging") / execution_id.value / filename
    if category == ArtifactCategory.PROCESSED_OUTPUT:
        if execution_id is None:
            raise InvalidInputError("execution_id is required for processed outputs.")
        return Path("outputs") / dataset_id.value / execution_id.value / filename
    if category == ArtifactCategory.QUARANTINE:
        if execution_id is None:
            raise InvalidInputError("execution_id is required for quarantine artifacts.")
        return Path("quarantine") / dataset_id.value / execution_id.value / filename
    raise InvalidInputError("Unsupported artifact category.")


def _assert_no_case_collision(workspace_root: Path, rel_path: Path) -> None:
    """Prevent Windows/macOS case-insensitive collisions across existing directories/files."""
    cursor = workspace_root.resolve()
    for part in rel_path.parts:
        if not cursor.exists():
            break
        lowered = part.lower()
        for existing in cursor.iterdir():
            if existing.name.lower() == lowered and existing.name != part:
                raise StateConflictError(
                    "Artifact destination collides case-insensitively with an existing entry.",
                    context={"entity_type": "artifact"},
                )
        cursor = cursor / part


def resolve_owned_artifact_path(layout: WorkspaceLayout, relative_path: str | Path) -> Path:
    """Validate containment and check case-collision inside the configured workspace."""
    safe_rel = ensure_safe_relative_path(relative_path)
    target = resolve_contained_path(layout.root, safe_rel)
    _assert_no_case_collision(layout.root, safe_rel)
    return target


def write_exclusive_artifact_bytes(
    layout: WorkspaceLayout,
    relative_path: str | Path,
    payload: bytes,
) -> Path:
    """Write bytes to a non-existent destination using atomic O_CREAT|O_EXCL no-clobber."""
    target = resolve_owned_artifact_path(layout, relative_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    # Re-validate after mkdir to reduce window before open
    target = resolve_owned_artifact_path(layout, relative_path)

    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
    if hasattr(os, "O_BINARY"):
        flags |= os.O_BINARY

    try:
        fd = os.open(target, flags, 0o600)
    except FileExistsError as exc:
        raise StateConflictError(
            "Destination artifact already exists; refusing to overwrite.",
            context={"entity_type": "artifact"},
        ) from exc

    try:
        view = memoryview(payload)
        written = 0
        while written < len(view):
            written += os.write(fd, view[written:])
        os.fsync(fd)
    finally:
        os.close(fd)

    return target
