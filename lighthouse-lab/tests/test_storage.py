"""Automated tests for Part 0.4 Parquet storage, round-trip integrity, and SQLite."""

from __future__ import annotations

from pathlib import Path

from experiments.storage import (
    run_exp_03e_csv_vs_parquet,
    run_exp_03f_parquet_roundtrip_and_probes,
    run_exp_03g_sqlite_metadata,
)
from scripts.generate_benchmark_fixtures import generate_benchmark_suite


def test_csv_vs_parquet_compression_and_roundtrip(tmp_path: Path) -> None:
    """Verify CSV and Parquet (uncompressed, zstd, snappy) logical equivalence."""
    meta = generate_benchmark_suite(tmp_path / "data", row_counts=[100])
    csv_path = Path(meta["clean"]["100"]["path"])

    res = run_exp_03e_csv_vs_parquet(csv_path, tmp_path / "storage")
    assert res["row_count"] == 100
    formats = {(f["format"], f["compression"]): f for f in res["formats"]}
    assert formats[("parquet", "zstd")]["logical_roundtrip_ok"] is True
    assert formats[("parquet", "snappy")]["logical_roundtrip_ok"] is True
    assert formats[("parquet", "uncompressed")]["logical_roundtrip_ok"] is True
    assert formats[("parquet", "zstd")]["file_bytes"] < formats[("csv", "none")]["file_bytes"]


def test_parquet_roundtrip_types_and_failure_probes(tmp_path: Path) -> None:
    """Verify exact Decimal, Date, Unicode, empty-vs-null, and corrupt-file errors."""
    res = run_exp_03f_parquet_roundtrip_and_probes(tmp_path)
    assert res["schema_matches"] is True
    assert res["logical_values_equal"] is True
    assert res["exact_decimal_sum_matches"] is True
    assert res["notes_distinguishes_empty_and_null"] is True
    assert len(res["failure_probes"]) == 4
    assert all(probe["failed"] is True for probe in res["failure_probes"])


def test_sqlite_file_backed_metadata_constraints_and_wal(tmp_path: Path) -> None:
    """Verify SQLite persistence, PK/FK enforcement, rollback, JSON, and WAL mode."""
    res = run_exp_03g_sqlite_metadata(tmp_path)
    assert res["foreign_keys_pragma"] == 1
    assert res["journal_mode"].lower() == "wal"
    assert res["rollback_verified"] is True
    assert res["primary_key_enforced"] is True
    assert res["foreign_key_enforced"] is True
    assert res["persisted_completed_runs"] == [("run_01", "COMPLETED")]
    assert res["json_config_roundtrip_ok"] is True
    assert res["artifact_count_after_reopen"] == 1
