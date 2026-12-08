"""Automated tests for Part 0.3 edge cases, financial precision, and round trips."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest
import xlsxwriter

from experiments.ingestion import sha256_file
from scripts.generate_ingestion_fixtures import (
    FINANCIAL_TEST_VALUES,
    INVALID_FINANCIAL_VALUES,
    generate_all_fixtures,
)


@pytest.fixture
def edge_fixtures(tmp_path: Path) -> dict[str, Path]:
    """Generate isolated deterministic fixtures inside tmp_path."""
    return generate_all_fixtures(tmp_path)


def test_csv_unsafe_defaults_and_malformed_failures(edge_fixtures: dict[str, Path]) -> None:
    """Verify observed Polars behavior on malformed, duplicate, and ragged CSVs."""
    with pytest.raises(pl.exceptions.NoDataError):
        pl.read_csv(edge_fixtures["empty_file.csv"], infer_schema=False)

    with pytest.raises(pl.exceptions.ComputeError):
        pl.read_csv(edge_fixtures["malformed_quotes.csv"], infer_schema=False)

    with pytest.raises(pl.exceptions.ComputeError):
        pl.read_csv(edge_fixtures["invalid_encoding.csv"], infer_schema=False, encoding="utf8")

    with pytest.raises(pl.exceptions.ComputeError):
        pl.read_csv(edge_fixtures["inconsistent_row_lengths.csv"], infer_schema=False)

    # Documented unsafe defaults: Polars renames duplicates and accepts empty header names
    dup_df = pl.read_csv(edge_fixtures["duplicate_headers.csv"], infer_schema=False)
    assert dup_df.columns == ["donation_id", "amount", "amount_duplicated_0"]

    missing_hdr = pl.read_csv(edge_fixtures["missing_header_name.csv"], infer_schema=False)
    assert missing_hdr.columns == ["donation_id", "", "amount"]

    mixed_df = pl.read_csv(edge_fixtures["mixed_types.csv"])
    assert mixed_df.schema["amount"] == pl.String


def test_malformed_and_unsupported_excel_failures(edge_fixtures: dict[str, Path]) -> None:
    """Verify non-silent failures on empty, corrupt, fake, and missing Excel files."""
    for key in ("empty_workbook.xlsx", "not_an_excel.xlsx", "truncated.xlsx", "unsupported.txt"):
        with pytest.raises(Exception) as exc_info:
            pl.read_excel(edge_fixtures[key])
        assert type(exc_info.value).__name__ == "CalamineError"

    with pytest.raises(FileNotFoundError):
        pl.read_excel(edge_fixtures["clean_donations.csv"].parent / "missing.xlsx")


def test_decimal_precision_csv_and_excel(edge_fixtures: dict[str, Path]) -> None:
    """Verify exact Decimal sums, invalid-string rejection, and scale behavior."""
    expected_2dp = sum(Decimal(v) for v in FINANCIAL_TEST_VALUES if v != "12.345")
    expected_all = sum(Decimal(v) for v in FINANCIAL_TEST_VALUES)

    fin_csv = pl.read_csv(edge_fixtures["financial_valid.csv"], infer_schema=False)
    exact_2dp = fin_csv.filter(pl.col("amount") != "12.345").select(
        pl.col("amount").cast(pl.Decimal(18, 2), strict=True)
    )
    assert exact_2dp["amount"].sum() == expected_2dp

    exact_3dp = fin_csv.select(pl.col("amount").str.to_decimal(scale=3))
    assert exact_3dp["amount"].sum() == expected_all

    # Documented Polars behavior: strict Decimal(18, 2) truncates 12.345 -> 12.34 without error
    truncated = (
        pl.DataFrame({"amount": ["12.345"]})
        .select(pl.col("amount").cast(pl.Decimal(18, 2), strict=True))
        .item(0, 0)
    )
    assert truncated == Decimal("12.34")

    # Overflow raises InvalidOperationError under strict=True
    with pytest.raises(pl.exceptions.InvalidOperationError):
        pl.DataFrame({"amount": ["9" * 25 + ".00"]}).select(
            pl.col("amount").cast(pl.Decimal(18, 2), strict=True)
        )

    # All invalid financial strings fail strict Decimal cast rather than coercing to 0
    for bad in INVALID_FINANCIAL_VALUES:
        with pytest.raises(pl.exceptions.InvalidOperationError):
            pl.DataFrame({"amount": [bad]}).select(
                pl.col("amount").cast(pl.Decimal(18, 2), strict=True)
            )

    # Excel text column preserves exact 2dp sum
    fin_xlsx = pl.read_excel(
        edge_fixtures["financial_precision.xlsx"],
        schema_overrides={"amount_text": pl.String, "amount_num": pl.Float64},
    )
    xlsx_2dp = fin_xlsx.filter(pl.col("amount_text") != "12.345").select(
        pl.col("amount_text").cast(pl.Decimal(18, 2), strict=True)
    )
    assert xlsx_2dp["amount_text"].sum() == expected_2dp


def test_csv_and_excel_roundtrip_and_formula_safety(
    edge_fixtures: dict[str, Path], tmp_path: Path
) -> None:
    """Verify CSV/Excel round-trip logical equality and formula-string preservation."""
    clean_csv = edge_fixtures["clean_donations.csv"]
    digest_before = sha256_file(clean_csv)

    src_df = pl.read_csv(clean_csv, infer_schema=False, empty_string_is_null=False)
    rt_csv = tmp_path / "rt.csv"
    src_df.write_csv(rt_csv)
    rt_df = pl.read_csv(rt_csv, infer_schema=False, empty_string_is_null=False)
    assert rt_df.equals(src_df)
    assert sha256_file(clean_csv) == digest_before

    typed_df = pl.DataFrame(
        {
            "donation_id": ["000001", "000002"],
            "donor_name": ["Meera — मीरा", "José Álvarez"],
            "donation_date": [dt.date(2026, 1, 5), dt.date(2026, 1, 6)],
            "amount_text": ["2500.50", "0.10"],
            "notes": ["Line", None],
        }
    )
    rt_xlsx = tmp_path / "rt.xlsx"
    typed_df.write_excel(rt_xlsx, worksheet="Export")
    rt_xlsx_df = pl.read_excel(
        rt_xlsx,
        sheet_name="Export",
        schema_overrides={"donation_id": pl.String, "amount_text": pl.String},
    )
    assert rt_xlsx_df.equals(typed_df)

    # Formula-like strings remain literal text in XlsxWriter with strings_to_formulas=False
    formula_like = ["=1+1", "+SUM(A1:A2)", "-100.25", "@cmd"]
    safe_xlsx = tmp_path / "safe_formula_strings.xlsx"
    wb = xlsxwriter.Workbook(str(safe_xlsx), {"strings_to_formulas": False})
    ws = wb.add_worksheet("Probe")
    ws.write_string(0, 0, "val")
    for idx, text in enumerate(formula_like, start=1):
        ws.write_string(idx, 0, text)
    wb.close()
    assert pl.read_excel(safe_xlsx, sheet_name="Probe")["val"].to_list() == formula_like
