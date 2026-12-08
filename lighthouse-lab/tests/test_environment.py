"""Isolated environment smoke tests for the Lighthouse laboratory."""

import ast
import hashlib
import platform
import sqlite3
import sys
from decimal import Decimal
from pathlib import Path

import pytest

LAB_ROOT = Path(__file__).resolve().parents[1]


def test_supported_python_runtime() -> None:
    """Verify Python 3.12 is active and matches the pinned .python-version."""
    assert sys.version_info[:2] == (3, 12)
    pinned_version = (LAB_ROOT / ".python-version").read_text(encoding="utf-8").strip()
    assert platform.python_version() == pinned_version


def test_virtual_environment_isolation() -> None:
    """Verify execution inside the isolated laboratory virtual environment."""
    assert sys.prefix != sys.base_prefix
    prefix_path = Path(sys.prefix).resolve()
    assert prefix_path == (LAB_ROOT / ".venv").resolve()

    pyvenv_cfg = prefix_path / "pyvenv.cfg"
    assert pyvenv_cfg.is_file()
    cfg_text = pyvenv_cfg.read_text(encoding="utf-8")
    assert "include-system-site-packages = false" in cfg_text

    pytest_path = Path(pytest.__file__).resolve()
    base_path = Path(sys.base_prefix).resolve()
    assert prefix_path in pytest_path.parents
    assert base_path not in pytest_path.parents


def test_exact_decimal_arithmetic() -> None:
    """Verify exact Decimal arithmetic without binary floating-point drift."""
    assert Decimal("0.1") + Decimal("0.2") == Decimal("0.3")
    assert Decimal("2500.50") + Decimal("499.50") == Decimal("3000.00")
    assert Decimal("100.25") - Decimal("0.25") == Decimal("100.00")


def test_sqlite_transaction_commit() -> None:
    """Verify in-memory SQLite table creation, insertion, commit, and retrieval."""
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute("CREATE TABLE test_records (id INTEGER PRIMARY KEY, value TEXT NOT NULL)")
        conn.execute("INSERT INTO test_records VALUES (?, ?)", (1, "Lighthouse"))
        conn.commit()
        row = conn.execute("SELECT value FROM test_records WHERE id = 1").fetchone()
        assert row == ("Lighthouse",)
    finally:
        conn.close()


def test_sqlite_transaction_rollback() -> None:
    """Verify rolled-back SQLite inserts do not persist."""
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute("CREATE TABLE test_records (id INTEGER PRIMARY KEY, value TEXT NOT NULL)")
        conn.execute("INSERT INTO test_records VALUES (?, ?)", (1, "Committed"))
        conn.commit()
        conn.execute("INSERT INTO test_records VALUES (?, ?)", (2, "RolledBack"))
        conn.rollback()
        rows = conn.execute("SELECT id, value FROM test_records").fetchall()
        assert rows == [(1, "Committed")]
    finally:
        conn.close()


def test_temporary_filesystem_and_sha256(tmp_path: Path) -> None:
    """Verify temporary file I/O and SHA-256 digest consistency."""
    payload = b"lighthouse-synthetic-smoke-check\n"
    artifact = tmp_path / "sample.bin"
    artifact.write_bytes(payload)

    assert artifact.is_file()
    read_back = artifact.read_bytes()
    assert read_back == payload
    assert hashlib.sha256(read_back).hexdigest() == hashlib.sha256(payload).hexdigest()
    assert LAB_ROOT not in artifact.resolve().parents


def test_environment_integrity_self_contained() -> None:
    """Verify smoke tests contain no machine-specific paths or production DB files."""
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    string_literals = [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    ]
    assert not any(
        len(val) >= 3 and val[0].isalpha() and val[1] == ":" and val[2] in ("/", "\\")
        for val in string_literals
    )
    assert not list(LAB_ROOT.glob("*.db"))
    assert not list(LAB_ROOT.glob("*.sqlite*"))
    assert not list(LAB_ROOT.glob(".env*"))
