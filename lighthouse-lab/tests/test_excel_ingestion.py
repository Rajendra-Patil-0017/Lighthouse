"""Automated tests for Part 0.3 fastexcel-backed Polars Excel ingestion."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import fastexcel
import polars as pl
import pytest

from experiments.ingestion import sha256_file
from scripts.generate_ingestion_fixtures import generate_all_fixtures


@pytest.fixture
def excel_fixtures(tmp_path: Path) -> dict[str, Path]:
    """Generate isolated deterministic Excel fixtures inside tmp_path."""
    return generate_all_fixtures(tmp_path)


def test_multisheet_discovery_and_selection(excel_fixtures: dict[str, Path]) -> None:
    """Verify worksheet enumeration, explicit sheet read, and source immutability."""
    wb_path = excel_fixtures["donations_multisheet.xlsx"]
    digest_before = sha256_file(wb_path)

    reader = fastexcel.read_excel(wb_path)
    assert reader.sheet_names == [
        "Donations",
        "Summary",
        "EmptySheet",
        "HeaderOnly",
        "DupHeaders",
        "MixedAndMerged",
    ]

    df = pl.read_excel(wb_path, sheet_name="Donations")
    assert df.shape == (2, 7)
    assert df["donation_id_text"].to_list() == ["000001", "000002"]
    assert df["donation_id_num_fmt"].to_list() == [1, 2]
    assert df["donor_name"].to_list() == ["Meera Krishnan — मीरा", "José Álvarez"]
    assert df["donation_date"].to_list() == [dt.date(2026, 1, 5), dt.date(2026, 1, 6)]
    assert df["notes"].to_list() == ["Clean row", None]
    assert sha256_file(wb_path) == digest_before


def test_excel_missing_empty_and_header_only_sheets(excel_fixtures: dict[str, Path]) -> None:
    """Verify missing worksheet, empty worksheet, and header-only worksheet outcomes."""
    wb_path = excel_fixtures["donations_multisheet.xlsx"]

    with pytest.raises(ValueError, match="NonExistent"):
        pl.read_excel(wb_path, sheet_name="NonExistent")

    with pytest.raises(pl.exceptions.NoDataError):
        pl.read_excel(wb_path, sheet_name="EmptySheet")

    hdr_df = pl.read_excel(wb_path, sheet_name="HeaderOnly")
    assert hdr_df.shape == (0, 2)
    assert hdr_df.columns == ["donation_id", "amount"]


def test_excel_formula_duplicate_headers_and_merged_cells(
    excel_fixtures: dict[str, Path],
) -> None:
    """Verify observed behavior for formulas, duplicate headers, and merged headers."""
    wb_path = excel_fixtures["donations_multisheet.xlsx"]

    summary_df = pl.read_excel(wb_path, sheet_name="Summary")
    # Cached formula result is returned; uncached formula reads as 0 (not formula string)
    assert summary_df["cached_sum"].to_list() == [2500.6]
    assert summary_df["uncached_sum"].to_list() == [0]

    dup_df = pl.read_excel(wb_path, sheet_name="DupHeaders")
    assert dup_df.columns == ["donation_id", "amount", "amount_1"]

    merged_df = pl.read_excel(wb_path, sheet_name="MixedAndMerged")
    assert merged_df.columns == ["MergedBanner", "__UNNAMED__1"]
    assert merged_df.height == 3
