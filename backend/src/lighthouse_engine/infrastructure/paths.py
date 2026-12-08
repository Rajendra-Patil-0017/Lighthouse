"""Safe workspace path containment primitives."""

from __future__ import annotations

import os
import re
from pathlib import Path, PurePosixPath, PureWindowsPath

from lighthouse_engine.domain.identifiers import WINDOWS_RESERVED_DEVICE_NAMES
from lighthouse_engine.errors import UnsafePathError

WINDOWS_DRIVE_PREFIX_RE = re.compile(r"^[A-Za-z]:")


def ensure_safe_relative_path(relative_path: str | Path) -> Path:
    """Validate that relative_path is non-empty, strictly relative, and free of traversal."""
    raw = os.fspath(relative_path)
    if not isinstance(raw, str) or not raw.strip():
        raise UnsafePathError("Relative path must be non-empty.")
    if "\x00" in raw:
        raise UnsafePathError("Path contains NUL byte.")
    if raw.startswith(("/", "\\")) or WINDOWS_DRIVE_PREFIX_RE.match(raw):
        raise UnsafePathError("Absolute, UNC, and drive-qualified paths are not permitted.")

    posix_parts = PurePosixPath(raw.replace("\\", "/")).parts
    win_parts = PureWindowsPath(raw).parts
    for parts in (posix_parts, win_parts):
        if not parts or any(part in {"..", ""} for part in parts):
            raise UnsafePathError("Path traversal segments are not permitted.")
        for part in parts:
            if part.startswith(("\\\\", "//")) or ":" in part:
                raise UnsafePathError("Drive, ADS, or UNC path components are not permitted.")
            if part != part.rstrip(". "):
                raise UnsafePathError(
                    "Trailing dots and spaces are not permitted in path segments."
                )
            stem = part.split(".", 1)[0].upper()
            if stem in WINDOWS_RESERVED_DEVICE_NAMES:
                raise UnsafePathError("Reserved Windows device names are not permitted in paths.")

    candidate = Path(*[p for p in posix_parts if p != "."])
    if not candidate.parts:
        raise UnsafePathError("Relative path must reference a child location.")
    return candidate


def resolve_contained_path(workspace_root: Path, relative_path: str | Path) -> Path:
    """Resolve relative_path inside workspace_root while rejecting symlinks/escapes."""
    if not isinstance(workspace_root, Path):
        raise UnsafePathError("workspace_root must be a pathlib.Path.")

    rel = ensure_safe_relative_path(relative_path)
    if workspace_root.is_symlink() or workspace_root.is_junction():
        raise UnsafePathError("Workspace root must not be a symbolic link or junction.")

    root_resolved = workspace_root.resolve()

    # Check every existing intermediate path component for symlinks/junctions prior to resolve()
    cursor = root_resolved
    for part in rel.parts:
        cursor = cursor / part
        if cursor.exists() and (cursor.is_symlink() or cursor.is_junction()):
            raise UnsafePathError(
                "Symbolic links or junctions are not permitted in workspace paths."
            )

    target_resolved = (root_resolved / rel).resolve()
    if target_resolved == root_resolved or not target_resolved.is_relative_to(root_resolved):
        raise UnsafePathError("Resolved path escapes workspace root.")
    return target_resolved
