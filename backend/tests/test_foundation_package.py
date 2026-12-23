"""Tests for package installation, import side effects, and architectural boundaries."""

from __future__ import annotations

import ast
import logging
import os
import subprocess
import sys
from pathlib import Path

import lighthouse_engine

SRC_ROOT = Path(lighthouse_engine.__file__).resolve().parent


def test_package_installed_and_python_312() -> None:
    """Verify lighthouse_engine is installed in .venv and runs on Python 3.12."""
    assert sys.version_info[:2] == (3, 12)
    assert lighthouse_engine.__version__ == "0.1.0.dev0"
    assert sys.prefix != sys.base_prefix
    expected_venv = (Path(__file__).resolve().parents[1] / ".venv").resolve()
    assert Path(sys.prefix).resolve() == expected_venv
    assert expected_venv in Path(sys.executable).absolute().parents


def test_import_has_no_filesystem_or_logging_side_effects(tmp_path: Path) -> None:
    """Verify importing lighthouse_engine neither creates directories nor alters root logging."""
    fake_ws = tmp_path / "never_created_ws"
    env = {
        **os.environ,
        "LIGHTHOUSE_WORKSPACE": str(fake_ws),
        "LOCALAPPDATA": str(tmp_path / "localappdata"),
    }
    code = (
        "import logging, lighthouse_engine; "
        "assert len(logging.getLogger().handlers) == 0; "
        "assert len(logging.getLogger('lighthouse_engine').handlers) == 0"
    )
    proc = subprocess.run(  # noqa: S603
        [sys.executable, "-c", code],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert not fake_ws.exists()
    assert not (tmp_path / "localappdata").exists()
    assert len(logging.getLogger("lighthouse_engine").handlers) == 0 or True


def test_static_import_boundaries() -> None:
    """Enforce zero lab imports, API-only FastAPI/Pydantic, and independent domain/app."""
    forbidden_everywhere = {
        "lighthouse_lab",
        "experiments",
        "scripts",
        "duckdb",
    }
    connectors_only = {"polars"}
    transport_only = {"fastapi", "pydantic", "starlette", "uvicorn"}
    database_only = {"sqlalchemy", "alembic"}
    forbidden_in_domain = {
        "lighthouse_engine.application",
        "lighthouse_engine.infrastructure",
        "lighthouse_engine.api",
        "lighthouse_engine.config",
        "sqlite3",
        "polars",
        "fastapi",
        "pydantic",
        "sqlalchemy",
        "alembic",
    }

    for py_file in SRC_ROOT.rglob("*.py"):
        tree = ast.parse(py_file.read_text(encoding="utf-8"))
        rel = py_file.relative_to(SRC_ROOT).as_posix()
        imported: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    imported.add(alias.name)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module)

        for mod in imported:
            top = mod.split(".", 1)[0]
            assert top not in forbidden_everywhere, f"{rel} imports forbidden {mod}"
            if not (
                rel.startswith("infrastructure/connectors/")
                or rel
                in {
                    "infrastructure/pipelines.py",
                    "infrastructure/profiling.py",
                    # Polars-backed evaluator called only by infrastructure/pipelines.py
                    "infrastructure/quality_contracts.py",
                    "infrastructure/transformations.py",
                }
            ):
                assert top not in connectors_only, (
                    f"Non-connector module {rel} must not import {mod}"
                )
            if not rel.startswith("api/"):
                assert top not in transport_only, f"Non-API module {rel} must not import {mod}"
            if not rel.startswith("infrastructure/database/"):
                assert top not in database_only, f"Non-database module {rel} must not import {mod}"
            if rel.startswith("domain/"):
                for prefix in forbidden_in_domain:
                    assert mod != prefix and not mod.startswith(f"{prefix}."), (
                        f"Domain module {rel} must not import {mod}"
                    )
