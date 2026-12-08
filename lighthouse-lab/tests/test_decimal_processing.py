"""Automated tests for Part 0.4 exact Decimal validation and minor-unit checks."""

from __future__ import annotations

from decimal import Decimal

import polars as pl

from experiments.processing import (
    classify_decimal_text,
    run_exp_03d_decimal_experiments,
    validate_decimal_column,
)


def test_decimal_precast_guard_blocks_excess_scale_and_overflow() -> None:
    """Verify pre-cast validation rejects 12.345 before Polars can truncate it."""
    assert classify_decimal_text("12.345")["status"] == "excess_scale"
    assert classify_decimal_text("9" * 25)["status"] == "precision_overflow"
    assert classify_decimal_text("NaN")["status"] == "unsupported_format"
    assert classify_decimal_text("Infinity")["status"] == "unsupported_format"
    assert classify_decimal_text("1,000.50")["status"] == "unsupported_format"
    assert classify_decimal_text("₹500")["status"] == "unsupported_format"
    assert classify_decimal_text("invalid")["status"] == "invalid_syntax"
    assert classify_decimal_text("")["status"] == "missing"
    assert classify_decimal_text(None)["status"] == "missing"
    assert classify_decimal_text("-0.00")["valid"] is True
    assert classify_decimal_text("+10.50")["valid"] is True
    assert classify_decimal_text("0.10")["valid"] is True


def test_validate_decimal_column_exact_sums_and_no_truncation() -> None:
    """Verify valid rows cast cleanly while invalid rows are separated without coercion."""
    df = pl.DataFrame(
        {
            "raw_amount": pl.Series(
                ["0.10", "0.20", "2500.50", "-100.25", "12.345", "invalid", None],
                dtype=pl.String,
            )
        }
    )
    res = validate_decimal_column(df, "raw_amount")
    assert res["valid_df"].height == 4
    assert res["rejected_df"].height == 3
    assert res["valid_df"]["raw_amount_decimal"].sum() == Decimal("2400.55")
    assert res["rejected_df"]["raw_amount"].to_list() == ["12.345", "invalid", None]


def test_exp03d_python_polars_and_minor_unit_parity() -> None:
    """Verify Python Decimal, Polars Decimal(18,2), and Int64 minor units agree exactly."""
    out = run_exp_03d_decimal_experiments()
    assert out["polars_matches_python_decimal"] is True
    assert out["minor_unit_matches_python_decimal"] is True
    assert out["excess_scale_12_345_blocked"] is True
    assert out["python_decimal_sum"] == "3511.10"
    assert out["minor_unit_sum_paise"] == 351110
