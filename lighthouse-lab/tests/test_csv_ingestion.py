"""Automated tests for Part 0.3 CSV ingestion and schema behavior."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from experiments.ingestion import sha256_file
from scripts.generate_ingestion_fixtures import (
    CLEAN_ROWS,
    SCHEMA_COLUMNS,
    generate_all_fixtures,
)


@pytest.fixture
def csv_fixtures(tmp_path: Path) -> dict[str, Path]:
    """Generate isolated deterministic CSV fixtures inside tmp_path."""
    return generate_all_fixtures(tmp_path)


def test_valid_csv_raw_string_and_lazy_parity(csv_fixtures: dict[str, Path]) -> None:
    """Verify clean CSV row/column counts, order, values, and lazy parity."""
    clean_path = csv_fixtures["clean_donations.csv"]
    digest_before = sha256_file(clean_path)

    raw_df = pl.read_csv(clean_path, infer_schema=False, empty_string_is_null=False)
    lazy_df = pl.scan_csv(clean_path, infer_schema=False, empty_string_is_null=False).collect()

    assert raw_df.shape == (5, 9)
    assert raw_df.columns == SCHEMA_COLUMNS
    assert all(dtype == pl.String for dtype in raw_df.schema.values())
    assert raw_df.to_dicts() == CLEAN_ROWS
    assert lazy_df.equals(raw_df)
    assert sha256_file(clean_path) == digest_before


def test_leading_zero_identifier_inferred_vs_explicit(csv_fixtures: dict[str, Path]) -> None:
    """Confirm default inference strips leading zeros while explicit String preserves them."""
    lz_path = csv_fixtures["leading_zero_min.csv"]

    inferred = pl.read_csv(lz_path)
    assert inferred.schema["donation_id"] == pl.Int64
    assert inferred["donation_id"].to_list() == [1, 2]

    explicit = pl.read_csv(lz_path, schema_overrides={"donation_id": pl.String})
    assert explicit.schema["donation_id"] == pl.String
    assert explicit["donation_id"].to_list() == ["000001", "000002"]


def test_csv_unicode_bom_and_quoted_multiline(csv_fixtures: dict[str, Path]) -> None:
    """Verify UTF-8 Unicode, BOM stripping, quoted commas, and embedded newlines."""
    uni_df = pl.read_csv(csv_fixtures["utf8_unicode.csv"], infer_schema=False)
    assert uni_df["donor_name"].to_list() == ["Meera Krishnan — मीरा", "José Álvarez"]
    assert uni_df["notes"].to_list() == ["Café & Relief 🌿", "Educación"]

    bom_df = pl.read_csv(csv_fixtures["utf8_bom.csv"], infer_schema=False)
    assert bom_df.columns == ["donation_id", "donor_name", "amount"]
    assert bom_df["donation_id"].to_list() == ["000001"]

    quoted_df = pl.read_csv(csv_fixtures["quoted_and_newlines.csv"], infer_schema=False)
    assert quoted_df.shape == (2, 4)
    assert quoted_df["donor_name"].to_list() == ["Rao, Chitra", "Sen, Bikram"]
    assert quoted_df["notes"].to_list() == ["Line 1\nLine 2", "Normal, note"]


def test_csv_empty_string_vs_null_and_semicolon(csv_fixtures: dict[str, Path]) -> None:
    """Verify quoted empty vs unquoted missing behavior and semicolon separator."""
    default_null = pl.read_csv(csv_fixtures["missing_vs_empty.csv"], infer_schema=False)
    assert default_null["notes"].to_list() == ["", None, "  "]

    keep_empty = pl.read_csv(
        csv_fixtures["missing_vs_empty.csv"],
        infer_schema=False,
        empty_string_is_null=False,
    )
    assert keep_empty["notes"].to_list() == ["", "", "  "]

    semi_df = pl.read_csv(
        csv_fixtures["semicolon_delimited.csv"],
        infer_schema=False,
        separator=";",
    )
    assert semi_df.shape == (2, 3)
    assert semi_df["amount"].to_list() == ["100.00", "200.50"]
