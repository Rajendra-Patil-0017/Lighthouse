"""Tests for application configuration, workspace isolation, and safe path containment."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from lighthouse_engine.config import OWNED_SUBDIRECTORIES, AppConfig, default_workspace_root
from lighthouse_engine.errors import InvalidConfigurationError, UnsafePathError
from lighthouse_engine.infrastructure.paths import ensure_safe_relative_path, resolve_contained_path


def test_config_override_env_platform_defaults_and_isolation(tmp_path: Path) -> None:
    """Verify explicit workspace overrides, env selection, isolation, and explicit init."""
    ws_a = tmp_path / "ws_a"
    ws_b = tmp_path / "ws_b"

    cfg_a = AppConfig.from_env(workspace_override=ws_a, environment="test")
    cfg_b = AppConfig.from_env(env={"LIGHTHOUSE_WORKSPACE": str(ws_b)}, environment="test")

    # Constructing AppConfig must NOT create directories implicitly
    assert cfg_a.layout.root != cfg_b.layout.root
    assert not ws_a.exists()
    assert not ws_b.exists()

    layout_a = cfg_a.initialize_workspace()
    assert layout_a.root.is_dir()
    assert all((layout_a.root / name).is_dir() for name in OWNED_SUBDIRECTORIES)
    assert not ws_b.exists()

    # Verify platform defaults without touching host paths
    win_root = default_workspace_root(
        system_name="Windows",
        env={"LOCALAPPDATA": "D:\\Users\\Example\\AppData\\Local"},
    )
    assert win_root.name == "Lighthouse"
    mac_root = default_workspace_root(system_name="Darwin", home=Path("/Users/example"))
    assert mac_root.parts[-2:] == ("Application Support", "Lighthouse")
    linux_root = default_workspace_root(
        system_name="Linux",
        env={"XDG_DATA_HOME": "/home/example/.data"},
    )
    assert linux_root.as_posix() == "/home/example/.data/lighthouse"


def test_invalid_configuration_rejected(tmp_path: Path) -> None:
    """Verify relative roots, filesystem roots, blank overrides, and invalid envs fail."""
    with pytest.raises(InvalidConfigurationError):
        AppConfig(workspace_root=Path("relative/workspace"))

    with pytest.raises(InvalidConfigurationError):
        AppConfig(workspace_root=Path(tmp_path.anchor))

    with pytest.raises(InvalidConfigurationError):
        AppConfig.from_env(workspace_override="   ")

    with pytest.raises(InvalidConfigurationError):
        AppConfig(workspace_root=tmp_path / "ws", environment="production_cloud")


def test_safe_relative_paths_and_containment(tmp_path: Path) -> None:
    """Verify safe relative resolution and rejection of traversal/absolute/UNC/drive paths."""
    ws = tmp_path / "ws"
    ws.mkdir()

    resolved = resolve_contained_path(ws, "snapshots/ds_01/source.csv")
    assert resolved == (ws / "snapshots" / "ds_01" / "source.csv").resolve()

    for unsafe in (
        "",
        "   ",
        ".",
        "../outside.txt",
        "snapshots/../../outside.txt",
        "/etc/passwd",
        "\\Windows\\System32",
        "C:\\temp\\evil.csv",
        "C:relative.csv",
        "\\\\server\\share\\file.csv",
        "//server/share/file.csv",
        "snapshots/bad\x00.csv",
        "CON",
        "PRN",
        "AUX",
        "NUL",
        "COM1",
        "LPT1",
        "snapshots/con.parquet",
        "snapshots/nul.txt",
        "snapshots/file.txt.",
        "snapshots/file.txt ",
        "snapshots/file.txt:stream",
    ):
        with pytest.raises(UnsafePathError):
            ensure_safe_relative_path(unsafe)
        with pytest.raises(UnsafePathError):
            resolve_contained_path(ws, unsafe)


def test_external_link_and_escape_containment_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify symlink/junction components and resolved outside targets are rejected."""
    ws = tmp_path / "ws"
    ws.mkdir()
    outside = tmp_path / "outside_dir"
    outside.mkdir()
    link_dir = ws / "escape_link"
    link_dir.mkdir()

    # If the host permits real symlinks, exercise a real OS link too
    real_link = ws / "real_os_link"
    try:
        os.symlink(outside, real_link, target_is_directory=True)
    except OSError:
        pass
    else:
        with pytest.raises(UnsafePathError):
            resolve_contained_path(ws, "real_os_link/secret.txt")

    # Deterministically verify both junction detection and resolved-escape guard
    monkeypatch.setattr(Path, "is_junction", lambda self: self == link_dir)
    with pytest.raises(UnsafePathError, match="Symbolic links or junctions"):
        resolve_contained_path(ws, "escape_link/secret.txt")

    monkeypatch.undo()
    orig_resolve = Path.resolve

    def _mock_escape_resolve(self: Path, strict: bool = False) -> Path:
        if self.name == "secret.txt":
            return outside / "secret.txt"
        return orig_resolve(self, strict=strict)

    monkeypatch.setattr(Path, "resolve", _mock_escape_resolve)
    with pytest.raises(UnsafePathError, match="escapes workspace root"):
        resolve_contained_path(ws, "escape_link/secret.txt")
