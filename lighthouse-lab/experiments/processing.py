"""Part 0.4 processing, transformation, and exact Decimal feasibility experiments."""

from __future__ import annotations

import datetime as dt
import re
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import polars as pl

PROVISIONAL_DECIMAL_PRECISION = 18
PROVISIONAL_DECIMAL_SCALE = 2
DECIMAL_GRAMMAR_RE = re.compile(r"^[+-]?(?:[0-9]+)(?:\.([0-9]+))?$")


def classify_decimal_text(
    raw_value: str | None,
    precision: int = PROVISIONAL_DECIMAL_PRECISION,
    scale: int = PROVISIONAL_DECIMAL_SCALE,
) -> dict[str, Any]:
    """Pre-cast validation distinguishing missing, invalid, unsupported, scale, and overflow."""
    if raw_value is None or raw_value == "":
        return {"status": "missing", "valid": False, "value": None}

    if raw_value != raw_value.strip():
        return {"status": "unsupported_format", "valid": False, "reason": "untrimmed_whitespace"}

    lowered = raw_value.lower()
    if lowered in {
        "nan",
        "+nan",
        "-nan",
        "inf",
        "+inf",
        "-inf",
        "infinity",
        "+infinity",
        "-infinity",
    }:
        return {"status": "unsupported_format", "valid": False, "reason": "non_finite_literal"}

    match = DECIMAL_GRAMMAR_RE.fullmatch(raw_value)
    if match is None:
        if any(ch in raw_value for ch in (",", "₹", "$", "€", "_")):
            return {"status": "unsupported_format", "valid": False, "reason": "formatting_symbol"}
        return {"status": "invalid_syntax", "valid": False, "reason": "grammar_mismatch"}

    frac = match.group(1) or ""
    if len(frac) > scale:
        return {
            "status": "excess_scale",
            "valid": False,
            "reason": f"fractional_digits_{len(frac)}_exceeds_{scale}",
        }

    try:
        dec = Decimal(raw_value)
    except InvalidOperation:
        return {"status": "invalid_syntax", "valid": False, "reason": "decimal_parse_error"}

    int_part = raw_value.lstrip("+-").split(".", 1)[0].lstrip("0")
    max_int_digits = precision - scale
    if len(int_part) > max_int_digits:
        return {
            "status": "precision_overflow",
            "valid": False,
            "reason": f"integer_digits_{len(int_part)}_exceeds_{max_int_digits}",
        }

    # Normalize -0.00 to Decimal("0.00") only for value check while tracking valid status
    return {"status": "valid", "valid": True, "value": dec}


def validate_decimal_column(
    df: pl.DataFrame,
    column: str,
    precision: int = PROVISIONAL_DECIMAL_PRECISION,
    scale: int = PROVISIONAL_DECIMAL_SCALE,
) -> dict[str, Any]:
    """Validate every raw value in a Polars String column before casting to pl.Decimal."""
    classifications = [
        classify_decimal_text(val, precision=precision, scale=scale) for val in df[column].to_list()
    ]
    valid_mask = [item["valid"] for item in classifications]
    statuses = [item["status"] for item in classifications]
    annotated = df.with_columns(
        pl.Series("_dec_status", statuses),
        pl.Series("_dec_valid", valid_mask),
    )
    valid_df = annotated.filter(pl.col("_dec_valid")).with_columns(
        pl.col(column).cast(pl.Decimal(precision, scale), strict=True).alias(f"{column}_decimal")
    )
    rejected_df = annotated.filter(~pl.col("_dec_valid"))
    return {
        "valid_df": valid_df.drop(["_dec_status", "_dec_valid"]),
        "rejected_df": rejected_df.drop("_dec_valid"),
        "status_counts": {s: statuses.count(s) for s in sorted(set(statuses))},
    }


def run_exp_03d_decimal_experiments() -> dict[str, Any]:
    """EXP-03D: Evaluate pre-cast safeguards, Decimal(18,2), and minor-unit comparison."""
    samples = [
        "0.10",
        "0.20",
        "0.30",
        "2500.50",
        "499.50",
        "100.25",
        "-100.25",
        "0.00",
        "-0.00",
        "+10.50",
        "500",
        "12.345",
        "9999999999999999999999999",
        "NaN",
        "Infinity",
        "invalid",
        "1,000.50",
        "₹500",
        "",
        None,
    ]
    raw_df = pl.DataFrame({"raw_amount": pl.Series(samples, dtype=pl.String)})
    validated = validate_decimal_column(raw_df, "raw_amount")
    valid_df: pl.DataFrame = validated["valid_df"]
    rejected_df: pl.DataFrame = validated["rejected_df"]

    valid_inputs = [
        Decimal(x)
        for x, item in zip(samples, [classify_decimal_text(s) for s in samples], strict=True)
        if item["valid"]
    ]
    py_sum = sum(valid_inputs, Decimal("0.00"))
    polars_sum = valid_df["raw_amount_decimal"].sum()

    # Minor-unit Int64 representation for exact same valid items
    minor_units = [int(d * 100) for d in valid_inputs]
    minor_df = pl.DataFrame({"paise": pl.Series(minor_units, dtype=pl.Int64)})
    minor_sum_paise = minor_df["paise"].sum()

    # Check Int64 vs Decimal(18,2) overflow ceiling comparison
    int64_max_paise = (2**63) - 1
    dec_18_2_max_paise = (10**18) - 1

    p_type = f"Decimal({PROVISIONAL_DECIMAL_PRECISION}, {PROVISIONAL_DECIMAL_SCALE})"
    return {
        "grammar": DECIMAL_GRAMMAR_RE.pattern,
        "provisional_type": p_type,
        "input_count": len(samples),
        "valid_count": valid_df.height,
        "rejected_count": rejected_df.height,
        "status_counts": validated["status_counts"],
        "rejected_details": rejected_df.to_dicts(),
        "python_decimal_sum": str(py_sum),
        "polars_decimal_sum": str(polars_sum),
        "polars_matches_python_decimal": polars_sum == py_sum,
        "minor_unit_sum_paise": minor_sum_paise,
        "minor_unit_matches_python_decimal": Decimal(minor_sum_paise) / Decimal(100) == py_sum,
        "excess_scale_12_345_blocked": "12.345" in rejected_df["raw_amount"].to_list(),
        "int64_minor_unit_max_rupees": str(Decimal(int64_max_paise) / Decimal(100)),
        "decimal_18_2_max_rupees": str(Decimal(dec_18_2_max_paise) / Decimal(100)),
    }


def op_trim_whitespace(df: pl.DataFrame, columns: list[str]) -> pl.DataFrame:
    """Candidate Op 1: Trim leading/trailing whitespace on selected String columns."""
    return df.with_columns([pl.col(c).str.strip_chars().alias(c) for c in columns])


def op_normalize_mapping(df: pl.DataFrame, column: str, mapping: dict[str, str]) -> pl.DataFrame:
    """Candidate Op 2: Normalize selected text values using an explicit dictionary."""
    lowered = {k.lower(): v for k, v in mapping.items()}
    return df.with_columns(
        pl.col(column)
        .str.to_lowercase()
        .replace_strict(lowered, default=pl.col(column))
        .alias(column)
    )


def op_fill_missing(df: pl.DataFrame, column: str, fill_value: str) -> pl.DataFrame:
    """Candidate Op 4: Replace null or empty string in a text column deterministically."""
    return df.with_columns(
        pl.when(pl.col(column).is_null() | (pl.col(column) == ""))
        .then(pl.lit(fill_value))
        .otherwise(pl.col(column))
        .alias(column)
    )


def detect_conflicts_and_dedup(df: pl.DataFrame, key_col: str) -> dict[str, Any]:
    """Candidate Op 5: Quarantine conflicting key groups before removing exact duplicates."""
    distinct_rows = df.unique(maintain_order=True)
    conflict_keys = distinct_rows.group_by(key_col).len().filter(pl.col("len") > 1).select(key_col)
    conflicting = df.join(conflict_keys, on=key_col, how="semi")
    non_conflicting = df.join(conflict_keys, on=key_col, how="anti")
    deduped = non_conflicting.unique(maintain_order=True)
    removed_identical_count = non_conflicting.height - deduped.height
    return {
        "clean_df": deduped,
        "conflicting_df": conflicting,
        "removed_identical_count": removed_identical_count,
    }


def op_filter_positive_amounts(df: pl.DataFrame, amount_col: str) -> tuple[pl.DataFrame, int]:
    """Candidate Op 6: Filter out zero/negative records while accounting for removed count."""
    retained = df.filter(pl.col(amount_col) > Decimal("0.00"))
    return retained, df.height - retained.height


def run_exp_03c_transformations(dirty_csv_path: Path) -> dict[str, Any]:
    """EXP-03C: Run six candidate operations on dirty fixture with exact row accounting."""
    raw_df = pl.read_csv(dirty_csv_path, infer_schema=False, empty_string_is_null=False)
    input_count = raw_df.height

    # Step 1 & 2: Trim & normalize before conflict detection (or preserve raw conflict visibility)
    trimmed = op_trim_whitespace(raw_df, ["donor_name", "payment_method", "notes"])
    normalized = op_normalize_mapping(
        trimmed,
        "payment_method",
        {"upi": "UPI", "card": "Card", "cash": "Cash", "banktransfer": "BankTransfer"},
    )
    filled = op_fill_missing(normalized, "notes", "N/A")

    # Detect ID conflicts BEFORE any cast/filter removes evidence of conflicting siblings
    dup_res = detect_conflicts_and_dedup(filled, "donation_id")
    conflicting_df: pl.DataFrame = dup_res["conflicting_df"]
    removed_dups: int = dup_res["removed_identical_count"]
    candidates_df: pl.DataFrame = dup_res["clean_df"]

    # Step 3: Explicit Decimal pre-cast guard + Date cast
    dec_res = validate_decimal_column(candidates_df, "amount")
    rejected_decimal_df: pl.DataFrame = dec_res["rejected_df"]
    valid_dec_df: pl.DataFrame = dec_res["valid_df"].with_columns(
        pl.col("donation_date").str.to_date("%Y-%m-%d", strict=True)
    )

    # Step 6: Deterministic filter (> 0.00)
    retained_df, filtered_out_count = op_filter_positive_amounts(valid_dec_df, "amount_decimal")

    retained_count = retained_df.height
    removed_count = removed_dups + filtered_out_count
    rejected_count = conflicting_df.height + rejected_decimal_df.height
    accounting_holds = input_count == (retained_count + removed_count + rejected_count)

    # Repeatability check on identical input
    repeat_trimmed = op_trim_whitespace(raw_df, ["donor_name", "payment_method", "notes"])
    repeatable = repeat_trimmed.equals(trimmed)

    return {
        "input_records": input_count,
        "retained_records": retained_count,
        "removed_identical_duplicates": removed_dups,
        "removed_filtered_zero_or_neg": filtered_out_count,
        "removed_records_total": removed_count,
        "rejected_conflicting_ids": conflicting_df.height,
        "rejected_invalid_decimals": rejected_decimal_df.height,
        "rejected_records_total": rejected_count,
        "accounting_invariant_holds": accounting_holds,
        "repeatable_transform": repeatable,
        "retained_donation_ids": retained_df["donation_id"].to_list(),
        "conflicting_donation_ids": conflicting_df["donation_id"].to_list(),
        "rejected_decimal_rows": rejected_decimal_df.select(
            ["donation_id", "amount", "_dec_status"]
        ).to_dicts(),
    }


def _build_workload_lazy(lf: pl.LazyFrame) -> pl.LazyFrame:
    """Representative pipeline workload on clean NGO benchmark CSV."""
    cols = [
        "donation_id",
        "donor_name",
        "donation_date",
        "amount",
        "payment_method",
        "region",
        "notes",
    ]
    return (
        lf.select(cols)
        .with_columns(
            pl.col("donor_name").str.strip_chars().alias("donor_name"),
            pl.col("amount").cast(pl.Decimal(18, 2), strict=True).alias("amount_dec"),
            pl.col("donation_date").str.to_date("%Y-%m-%d", strict=True).alias("donation_date"),
            (pl.col("notes") == "").alias("notes_empty"),
        )
        .filter(pl.col("amount_dec") > Decimal("0.00"))
        .unique(subset=["donation_id", "amount_dec"], maintain_order=False)
        .group_by("region")
        .agg(
            pl.len().alias("tx_count"),
            pl.col("amount_dec").sum().alias("total_amount"),
            pl.col("notes_empty").sum().alias("empty_notes"),
        )
        .sort("region")
    )


def run_exp_03b_eager_vs_lazy(csv_path: Path) -> dict[str, Any]:
    """EXP-03B: Verify logical equivalence across eager, lazy, and streaming modes."""
    raw_df = pl.read_csv(csv_path, infer_schema=False, empty_string_is_null=False)
    cols = [
        "donation_id",
        "donor_name",
        "donation_date",
        "amount",
        "payment_method",
        "region",
        "notes",
    ]
    eager_df = (
        raw_df.select(cols)
        .with_columns(
            pl.col("donor_name").str.strip_chars().alias("donor_name"),
            pl.col("amount").cast(pl.Decimal(18, 2), strict=True).alias("amount_dec"),
            pl.col("donation_date").str.to_date("%Y-%m-%d", strict=True).alias("donation_date"),
            (pl.col("notes") == "").alias("notes_empty"),
        )
        .filter(pl.col("amount_dec") > Decimal("0.00"))
        .unique(subset=["donation_id", "amount_dec"], maintain_order=False)
        .group_by("region")
        .agg(
            pl.len().alias("tx_count"),
            pl.col("amount_dec").sum().alias("total_amount"),
            pl.col("notes_empty").sum().alias("empty_notes"),
        )
        .sort("region")
    )

    lf = _build_workload_lazy(pl.scan_csv(csv_path, infer_schema=False, empty_string_is_null=False))
    lazy_df = lf.collect()
    streaming_df = lf.collect(engine="streaming")
    streaming_plan = lf.explain(engine="streaming")

    return {
        "input_rows": raw_df.height,
        "output_rows": eager_df.height,
        "eager_equals_lazy": eager_df.equals(lazy_df),
        "eager_equals_streaming": eager_df.equals(streaming_df),
        "region_summary": [
            {
                "region": row["region"],
                "tx_count": row["tx_count"],
                "total_amount": str(row["total_amount"]),
                "empty_notes": row["empty_notes"],
            }
            for row in eager_df.to_dicts()
        ],
        "streaming_plan_preview": streaming_plan[:600],
    }


def parse_iso_date(val: str) -> dt.date:
    """Parse strict ISO-8601 date string."""
    return dt.date.fromisoformat(val)
