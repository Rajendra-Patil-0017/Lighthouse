"""Automated tests for EXP-04D quality contracts, quarantine, and financial boundaries."""

from __future__ import annotations

from decimal import Decimal
from fractions import Fraction
from pathlib import Path

from experiments.reliability import (
    evaluate_donations_contract,
    run_financial_boundary_probe,
    write_quarantine_artifact,
)


def test_quality_contract_severities_and_threshold_boundaries(tmp_path: Path) -> None:
    """Verify Critical, Standard (0%, <5%, ==5%, >5%), Warning, empty, and all-quarantined."""
    # Empty dataset -> blocked, no ZeroDivisionError
    empty = evaluate_donations_contract([], execution_id="r_empty")
    assert empty["eligible_to_publish"] is False
    assert empty["accounting_holds"] is True

    # Warning only -> eligible
    warn = evaluate_donations_contract(
        [{"donation_id": "1", "donor_name": "Asha", "amount": "10.00", "notes": ""}],
        execution_id="r_warn",
    )
    assert warn["eligible_to_publish"] is True
    assert len(warn["warnings"]) == 1

    # Single record violating Critical + Standard -> counted once in distinct accounting
    both = evaluate_donations_contract(
        [
            {"donation_id": "1", "donor_name": "", "amount": "bad", "notes": "N"},
            {"donation_id": "2", "donor_name": "Bikram", "amount": "10.00", "notes": "N"},
        ],
        execution_id="r_both",
        standard_threshold=Fraction(1, 2),
    )
    assert both["eligible_to_publish"] is False
    assert both["quarantined_records"] == 1
    assert both["accounting_holds"] is True

    # 1 of 20 rows has standard-only violation (exact 5% == 1/20)
    rows_20 = [
        {"donation_id": "000001", "donor_name": "", "amount": "10.00", "notes": "N"},
        *[
            {"donation_id": f"{i:06d}", "donor_name": "Donor", "amount": "10.00", "notes": "N"}
            for i in range(2, 21)
        ],
    ]
    assert (
        evaluate_donations_contract(
            rows_20, execution_id="r_eq", standard_threshold=Fraction(1, 20)
        )["eligible_to_publish"]
        is True
    )
    assert (
        evaluate_donations_contract(
            rows_20, execution_id="r_zero", standard_threshold=Fraction(0, 1)
        )["eligible_to_publish"]
        is False
    )

    # All records quarantined -> never publishable even with 100% standard tolerance
    all_bad = evaluate_donations_contract(
        [{"donation_id": "1", "donor_name": "", "amount": "10.00", "notes": "N"}],
        execution_id="r_all_bad",
        standard_threshold=Fraction(1, 1),
    )
    assert all_bad["all_quarantined"] is True
    assert all_bad["eligible_to_publish"] is False

    # Quarantine artifact written cleanly
    q_path = tmp_path / "quarantine" / "r_all_bad.ndjson"
    digest = write_quarantine_artifact(q_path, all_bad["quarantine_rows"])
    assert len(digest) == 64
    assert q_path.is_file()


def test_duplicate_conflicts_never_masked_by_invalid_or_missing_values() -> None:
    """Verify 3-row conflicts and invalid/excess-scale/missing conflicts are all quarantined."""
    rows = [
        {"donation_id": "000001", "donor_name": "A", "amount": "10.00", "notes": "N"},
        {"donation_id": "000001", "donor_name": "A", "amount": "10.00", "notes": "N"},
        {"donation_id": "000001", "donor_name": "A", "amount": "20.00", "notes": "N"},
        {"donation_id": "000002", "donor_name": "B", "amount": "12.345", "notes": "N"},
        {"donation_id": "000002", "donor_name": "B", "amount": None, "notes": "N"},
        {"donation_id": "000003", "donor_name": "C", "amount": "50.00", "notes": "N"},
        {"donation_id": "000003", "donor_name": "C", "amount": "50.00", "notes": "N"},
    ]
    res = evaluate_donations_contract(rows, execution_id="r_dup", dedup_identical_policy=True)
    assert res["retained_records"] == 1
    assert res["removed_records"] == 1
    assert res["quarantined_records"] == 5
    assert res["accounting_holds"] is True
    assert res["eligible_to_publish"] is False


def test_financial_boundary_widening_overflow_and_ascii_grammar() -> None:
    """Verify Polars Decimal widening/overflow, Int64 wrap, and Unicode digit rejection."""
    probe = run_financial_boundary_probe()
    assert probe["polars_dec18_sum_widened_dtype"] == "Decimal(precision=38, scale=2)"
    assert Decimal(probe["polars_dec18_sum_value"]) == Decimal("19999999999999999.98")
    assert probe["polars_dec18_sum_matches_python"] is True
    assert probe["polars_dec38_overflow_error"] is not None
    assert probe["polars_int64_minor_unit_wrapped_value"] == -(2**63)
    assert probe["grammar_probes"]["12.345"] == "excess_scale"
    assert probe["grammar_probes"]["५००.००"] == "invalid_syntax"
