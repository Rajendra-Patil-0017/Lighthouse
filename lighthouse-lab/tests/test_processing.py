"""Automated tests for Part 0.4 processing, transformations, and Part 0.3 XML corrections."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import polars as pl

from experiments.ingestion import sha256_file
from experiments.processing import (
    detect_conflicts_and_dedup,
    op_fill_missing,
    op_filter_positive_amounts,
    op_normalize_mapping,
    op_trim_whitespace,
    run_exp_03b_eager_vs_lazy,
    run_exp_03c_transformations,
)
from experiments.storage import run_part03_xml_audit
from scripts.generate_benchmark_fixtures import generate_benchmark_suite


def test_part03_xml_audit_formula_and_export_safety(tmp_path: Path) -> None:
    """Verify XML formula caching distinction and absence of <f> in safe Excel exports."""
    audit = run_part03_xml_audit(tmp_path)

    default_by_ref = {c["ref"]: c for c in audit["writer_default_xml_cells"]}
    assert default_by_ref["C2"]["cached_v"] == "2500.6"
    assert default_by_ref["D2"]["cached_v"] == "0"
    assert audit["writer_default_read"][0]["writer_default"] == 0

    uncached_by_ref = {c["ref"]: c for c in audit["truly_uncached_xml_cells"]}
    assert uncached_by_ref["D2"]["formula"] == "A2+B2"
    assert uncached_by_ref["D2"]["cached_v"] is None
    assert audit["truly_uncached_read"][0]["writer_default"] is None

    assert audit["polars_write_excel_has_formula_elements"] is False
    assert audit["xlsxwriter_safe_has_formula_elements"] is False


def test_eager_lazy_streaming_equivalence_and_source_integrity(tmp_path: Path) -> None:
    """Verify eager, lazy, and streaming parity against independent expected totals."""
    meta = generate_benchmark_suite(tmp_path, row_counts=[100])
    csv_path = Path(meta["clean"]["100"]["path"])
    digest_before = sha256_file(csv_path)

    res = run_exp_03b_eager_vs_lazy(csv_path)
    assert res["input_rows"] == 100
    assert res["output_rows"] == 5
    assert res["eager_equals_lazy"] is True
    assert res["eager_equals_streaming"] is True

    actual_by_region = {row["region"]: row["total_amount"] for row in res["region_summary"]}
    assert actual_by_region == meta["clean"]["100"]["expected_region_totals_decimal"]
    assert sha256_file(csv_path) == digest_before


def test_candidate_transformations_and_conflict_accounting(tmp_path: Path) -> None:
    """Verify 6 transformation candidates, conflict preservation, and row accounting."""
    meta = generate_benchmark_suite(tmp_path, row_counts=[10])
    dirty_path = Path(meta["dirty"]["path"])
    digest_before = sha256_file(dirty_path)

    res = run_exp_03c_transformations(dirty_path)
    assert res["input_records"] == 8
    assert res["retained_records"] == 2
    assert res["removed_identical_duplicates"] == 1
    assert res["removed_filtered_zero_or_neg"] == 1
    assert res["rejected_conflicting_ids"] == 2
    assert res["rejected_invalid_decimals"] == 2
    assert res["accounting_invariant_holds"] is True
    assert res["repeatable_transform"] is True
    assert res["retained_donation_ids"] == ["000001", "000002"]
    assert res["conflicting_donation_ids"] == ["000003", "000003"]
    assert sha256_file(dirty_path) == digest_before


def test_conflict_detection_never_resolves_arbitrarily_with_nulls() -> None:
    """Verify conflicting IDs with null fields are all quarantined rather than deduplicated."""
    df = pl.DataFrame(
        {
            "donation_id": ["000010", "000010", "000011", "000011"],
            "amount": ["100.00", "200.00", "50.00", "50.00"],
            "notes": [None, "revised", None, None],
        }
    )
    trimmed = op_trim_whitespace(df, ["amount"])
    normalized = op_normalize_mapping(trimmed, "amount", {"50.00": "50.00"})
    filled = op_fill_missing(normalized, "notes", "NONE")
    res = detect_conflicts_and_dedup(filled, "donation_id")

    assert res["conflicting_df"]["donation_id"].to_list() == ["000010", "000010"]
    assert res["clean_df"]["donation_id"].to_list() == ["000011"]
    assert res["removed_identical_count"] == 1

    filtered, dropped = op_filter_positive_amounts(
        pl.DataFrame({"amount": [Decimal("10.00"), Decimal("0.00"), Decimal("-5.00")]}),
        "amount",
    )
    assert filtered.height == 1
    assert dropped == 2
