"""Automated tests for EXP-04B schema drift detection and EXP-04C human approvals."""

from __future__ import annotations

import datetime as dt

import pytest

from experiments.reliability import (
    ApprovalError,
    ApprovalRecord,
    detect_schema_drift,
    parse_raw_csv_headers,
)

EXPECTED_SCHEMA = {
    "donation_id": "string",
    "donor_name": "string",
    "donation_date": "date",
    "amount": "decimal",
    "currency": "string",
}

BASE_ROW = {
    "donation_id": "000001",
    "donor_name": "Asha Nair",
    "donation_date": "2026-01-05",
    "amount": "500.00",
    "currency": "INR",
}


def test_schema_drift_scenarios_and_raw_header_guards() -> None:
    """Verify unchanged, reordered, rename candidate, ambiguous, conflict, and raw headers."""
    assert (
        detect_schema_drift(EXPECTED_SCHEMA, list(EXPECTED_SCHEMA.keys()), [BASE_ROW])["status"]
        == "UNCHANGED"
    )
    assert (
        detect_schema_drift(
            EXPECTED_SCHEMA,
            ["currency", "amount", "donation_date", "donor_name", "donation_id"],
            [BASE_ROW],
        )["status"]
        == "REORDERED_ONLY"
    )

    rename_res = detect_schema_drift(
        EXPECTED_SCHEMA,
        ["donation_id", "donor_name", "donation_date", "donation_amount", "currency"],
        [{**BASE_ROW, "donation_amount": "500.00"}],
    )
    assert rename_res["status"] == "RENAME_CANDIDATE"
    assert rename_res["rename_candidate"] == {"from": "donation_amount", "to": "amount"}
    assert rename_res["requires_approval"] is True
    assert rename_res["auto_applied"] is False

    # Ambiguous (2 missing, 2 unexpected) must not suggest auto-mapping
    ambiguous = detect_schema_drift(
        EXPECTED_SCHEMA,
        ["donation_id", "donor_full_name", "donation_date", "donation_amount", "currency"],
        [{**BASE_ROW, "donor_full_name": "Asha", "donation_amount": "500.00"}],
    )
    assert ambiguous["status"] == "AMBIGUOUS_DRIFT"
    assert ambiguous["rename_candidate"] is None

    # Incompatible candidate type
    incompat = detect_schema_drift(
        EXPECTED_SCHEMA,
        ["donation_id", "donor_name", "donation_date", "bad_amt", "currency"],
        [{**BASE_ROW, "bad_amt": "not_decimal"}],
    )
    assert incompat["status"] == "TYPE_INCOMPATIBLE_CANDIDATE"

    # Raw duplicate & blank header detection before library auto-renaming
    dup_hdr = detect_schema_drift(
        EXPECTED_SCHEMA, parse_raw_csv_headers("donation_id,amount,amount\n"), [BASE_ROW]
    )
    assert dup_hdr["status"] == "STRUCTURAL_ERROR"
    assert dup_hdr["duplicate_headers"] == ["amount"]

    blank_hdr = detect_schema_drift(
        EXPECTED_SCHEMA, parse_raw_csv_headers("donation_id,,amount\n"), [BASE_ROW]
    )
    assert blank_hdr["status"] == "STRUCTURAL_ERROR"
    assert blank_hdr["blank_header_indices"] == [1]


def test_approval_binding_expiration_rejection_and_replay() -> None:
    """Verify approval binding, 24h boundary expiry, rejection, and anti-replay checks."""
    t0 = dt.datetime(2026, 1, 5, 10, 0, tzinfo=dt.UTC)
    mapping = {"donation_amount": "amount"}

    def _new_req(exec_id: str = "run_1") -> ApprovalRecord:
        return ApprovalRecord.create(
            execution_id=exec_id,
            snapshot_id="snap_1",
            snapshot_checksum="chk_1",
            pipeline_version_id="pipe_1",
            expected_schema_fingerprint="fp_1",
            proposed_mapping=mapping,
            now_utc=t0,
        )

    rec = _new_req()
    assert (
        rec.decide(
            "APPROVED",
            now_utc=t0 + dt.timedelta(minutes=1),
            execution_id="run_1",
            snapshot_id="snap_1",
            snapshot_checksum="chk_1",
            pipeline_version_id="pipe_1",
            proposed_mapping=mapping,
        )
        == "APPROVED"
    )
    # Idempotent identical approval
    assert (
        rec.decide(
            "APPROVED",
            now_utc=t0 + dt.timedelta(minutes=2),
            execution_id="run_1",
            snapshot_id="snap_1",
            snapshot_checksum="chk_1",
            pipeline_version_id="pipe_1",
            proposed_mapping=mapping,
        )
        == "APPROVED"
    )

    # Cannot reuse in another execution, different snapshot, pipeline, or changed mapping
    for bad_kwargs in (
        {"execution_id": "run_other"},
        {"snapshot_id": "snap_other"},
        {"current_snapshot_checksum": "chk_changed"},
        {"pipeline_version_id": "pipe_other"},
        {"proposed_mapping": {"other": "amount"}},
        {"schema_still_compatible": False},
    ):
        kw = {
            "now_utc": t0 + dt.timedelta(hours=1),
            "execution_id": "run_1",
            "snapshot_id": "snap_1",
            "current_snapshot_checksum": "chk_1",
            "pipeline_version_id": "pipe_1",
            "proposed_mapping": mapping,
            **bad_kwargs,
        }
        with pytest.raises(ApprovalError):
            rec.revalidate_for_execution(**kw)

    # Exact 24h boundary expires
    with pytest.raises(ApprovalError, match="expired"):
        rec.revalidate_for_execution(
            now_utc=t0 + dt.timedelta(hours=24),
            execution_id="run_1",
            snapshot_id="snap_1",
            current_snapshot_checksum="chk_1",
            pipeline_version_id="pipe_1",
            proposed_mapping=mapping,
        )

    # Rejection blocks subsequent approval
    rej = _new_req("run_rej")
    rej.decide(
        "REJECTED",
        now_utc=t0 + dt.timedelta(minutes=5),
        execution_id="run_rej",
        snapshot_id="snap_1",
        snapshot_checksum="chk_1",
        pipeline_version_id="pipe_1",
        proposed_mapping=mapping,
    )
    with pytest.raises(ApprovalError):
        rej.decide(
            "APPROVED",
            now_utc=t0 + dt.timedelta(minutes=6),
            execution_id="run_rej",
            snapshot_id="snap_1",
            snapshot_checksum="chk_1",
            pipeline_version_id="pipe_1",
            proposed_mapping=mapping,
        )
