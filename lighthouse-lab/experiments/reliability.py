"""Part 0.5 reliability experiments: lifecycle, schema drift, approvals, contracts, finance."""

from __future__ import annotations

import csv
import datetime as dt
import hashlib
import io
import json
from dataclasses import dataclass, field
from decimal import Decimal
from enum import StrEnum
from fractions import Fraction
from pathlib import Path
from typing import Any

import polars as pl

from experiments.processing import classify_decimal_text


class ExecutionState(StrEnum):
    """Experimental execution lifecycle states."""

    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    REVALIDATING = "REVALIDATING"
    PUBLISHING = "PUBLISHING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"
    CANCELLED = "CANCELLED"


TERMINAL_STATES: frozenset[ExecutionState] = frozenset(
    {
        ExecutionState.SUCCEEDED,
        ExecutionState.FAILED,
        ExecutionState.REJECTED,
        ExecutionState.EXPIRED,
        ExecutionState.CANCELLED,
    }
)

ALLOWED_TRANSITIONS: dict[ExecutionState, frozenset[ExecutionState]] = {
    ExecutionState.QUEUED: frozenset(
        {ExecutionState.RUNNING, ExecutionState.CANCELLED, ExecutionState.FAILED}
    ),
    ExecutionState.RUNNING: frozenset(
        {
            ExecutionState.AWAITING_APPROVAL,
            ExecutionState.PUBLISHING,
            ExecutionState.FAILED,
            ExecutionState.CANCELLED,
        }
    ),
    ExecutionState.AWAITING_APPROVAL: frozenset(
        {
            ExecutionState.REVALIDATING,
            ExecutionState.REJECTED,
            ExecutionState.EXPIRED,
            ExecutionState.CANCELLED,
        }
    ),
    ExecutionState.REVALIDATING: frozenset(
        {
            ExecutionState.RUNNING,
            ExecutionState.FAILED,
            ExecutionState.REJECTED,
            ExecutionState.EXPIRED,
            ExecutionState.CANCELLED,
        }
    ),
    # Cancellation is disallowed once PUBLISHING starts to prevent contradictory terminal states
    ExecutionState.PUBLISHING: frozenset({ExecutionState.SUCCEEDED, ExecutionState.FAILED}),
    ExecutionState.SUCCEEDED: frozenset(),
    ExecutionState.FAILED: frozenset(),
    ExecutionState.REJECTED: frozenset(),
    ExecutionState.EXPIRED: frozenset(),
    ExecutionState.CANCELLED: frozenset(),
}


class InvalidTransitionError(ValueError):
    """Raised when an execution lifecycle transition is disallowed."""


@dataclass
class ExecutionLifecycle:
    """Deterministic state machine with validation-before-publish enforcement."""

    execution_id: str
    state: ExecutionState = ExecutionState.QUEUED
    validated: bool = False
    history: list[dict[str, str]] = field(default_factory=list)

    def transition(
        self, target: ExecutionState, reason: str, when: dt.datetime | None = None
    ) -> ExecutionState:
        """Transition to target state if allowed, rejecting terminal or invalid hops."""
        ts = (when or dt.datetime.now(dt.UTC)).isoformat()
        if self.state in TERMINAL_STATES:
            raise InvalidTransitionError(
                f"Cannot transition from terminal state {self.state} to {target}"
            )
        if target == self.state:
            raise InvalidTransitionError(f"Duplicate transition to current state {target}")
        if target not in ALLOWED_TRANSITIONS[self.state]:
            raise InvalidTransitionError(f"Disallowed transition: {self.state} -> {target}")
        if target == ExecutionState.PUBLISHING and not self.validated:
            raise InvalidTransitionError("Cannot enter PUBLISHING before validation succeeds")

        prev = self.state
        self.state = target
        self.history.append({"from": prev, "to": target, "reason": reason, "at": ts})
        return self.state


# ---------------------------------------------------------------------------
# EXP-04B: Conservative schema drift detection
# ---------------------------------------------------------------------------


def parse_raw_csv_headers(raw_csv_text: str) -> list[str]:
    """Extract raw header names before any DataFrame reader auto-renames them."""
    reader = csv.reader(io.StringIO(raw_csv_text))
    return next(reader, [])


def detect_schema_drift(
    expected_schema: dict[str, str],
    incoming_headers: list[str],
    incoming_rows: list[dict[str, str]],
) -> dict[str, Any]:
    """Compare incoming raw headers & sample rows conservatively against expected schema."""
    blanks = [idx for idx, h in enumerate(incoming_headers) if h.strip() == ""]
    seen: set[str] = set()
    duplicates: list[str] = []
    for h in incoming_headers:
        if h in seen and h not in duplicates:
            duplicates.append(h)
        seen.add(h)

    if blanks or duplicates:
        return {
            "status": "STRUCTURAL_ERROR",
            "blank_header_indices": blanks,
            "duplicate_headers": duplicates,
            "rename_candidate": None,
            "requires_approval": False,
        }

    expected_cols = list(expected_schema.keys())
    expected_set = set(expected_cols)
    incoming_set = set(incoming_headers)

    missing = [c for c in expected_cols if c not in incoming_set]
    unexpected = [c for c in incoming_headers if c not in expected_set]

    if not missing and not unexpected:
        type_mismatches = _check_column_types(expected_schema, incoming_rows)
        if type_mismatches["incompatible"]:
            return {
                "status": "TYPE_INCOMPATIBLE",
                "mismatches": type_mismatches,
                "rename_candidate": None,
                "requires_approval": False,
            }
        if type_mismatches["compatible_changes"]:
            return {
                "status": "COMPATIBLE_TYPE_CHANGE",
                "mismatches": type_mismatches,
                "rename_candidate": None,
                "requires_approval": False,
            }
        reordered = incoming_headers != expected_cols
        return {
            "status": "REORDERED_ONLY" if reordered else "UNCHANGED",
            "reordered": reordered,
            "rename_candidate": None,
            "requires_approval": False,
        }

    # Conservative rename suggestion: strictly 1 missing, strictly 1 unexpected
    if len(missing) == 1 and len(unexpected) == 1:
        src_col = unexpected[0]
        dst_col = missing[0]
        if dst_col in incoming_set:
            return {
                "status": "DESTINATION_CONFLICT",
                "missing": missing,
                "unexpected": unexpected,
                "rename_candidate": None,
                "requires_approval": False,
            }
        expected_type = expected_schema[dst_col]
        compatible = _values_match_expected_type(
            [row.get(src_col) for row in incoming_rows], expected_type
        )
        if compatible:
            return {
                "status": "RENAME_CANDIDATE",
                "missing": missing,
                "unexpected": unexpected,
                "rename_candidate": {"from": src_col, "to": dst_col},
                "requires_approval": True,
                "auto_applied": False,
            }
        return {
            "status": "TYPE_INCOMPATIBLE_CANDIDATE",
            "missing": missing,
            "unexpected": unexpected,
            "rename_candidate": None,
            "requires_approval": False,
        }

    return {
        "status": "AMBIGUOUS_DRIFT" if (missing and unexpected) else "COLUMN_SET_MISMATCH",
        "missing": missing,
        "unexpected": unexpected,
        "rename_candidate": None,
        "requires_approval": False,
    }


def _values_match_expected_type(values: list[str | None], expected_type: str) -> bool:
    non_empty = [v for v in values if v is not None and v != ""]
    if not non_empty:
        return False
    if expected_type == "decimal":
        return all(classify_decimal_text(v)["valid"] for v in non_empty)
    if expected_type == "date":
        for v in non_empty:
            try:
                dt.date.fromisoformat(v)
            except ValueError:
                return False
        return True
    return True


def _check_column_types(
    expected_schema: dict[str, str], rows: list[dict[str, str]]
) -> dict[str, list[str]]:
    incompatible: list[str] = []
    compatible_changes: list[str] = []
    for col, exp_type in expected_schema.items():
        vals = [r.get(col) for r in rows]
        if not _values_match_expected_type(vals, exp_type):
            incompatible.append(col)
        elif exp_type == "decimal":
            # Integer-only strings like "500" are compatible with decimal(18,2)
            non_empty = [v for v in vals if v is not None and v != ""]
            if non_empty and all("." not in v for v in non_empty):
                compatible_changes.append(col)
    return {"incompatible": incompatible, "compatible_changes": compatible_changes}


# ---------------------------------------------------------------------------
# EXP-04C: Human recovery approval & expiration
# ---------------------------------------------------------------------------


PROVISIONAL_APPROVAL_TTL = dt.timedelta(hours=24)


class ApprovalError(ValueError):
    """Raised when an approval operation violates binding, state, or expiry."""


@dataclass
class ApprovalRecord:
    """Bound recovery approval request using timezone-aware UTC timestamps."""

    execution_id: str
    snapshot_id: str
    snapshot_checksum: str
    pipeline_version_id: str
    expected_schema_fingerprint: str
    proposed_mapping: dict[str, str]
    created_at: dt.datetime
    expires_at: dt.datetime
    status: str = "PENDING"
    decided_at: dt.datetime | None = None

    @classmethod
    def create(
        cls,
        execution_id: str,
        snapshot_id: str,
        snapshot_checksum: str,
        pipeline_version_id: str,
        expected_schema_fingerprint: str,
        proposed_mapping: dict[str, str],
        now_utc: dt.datetime,
    ) -> ApprovalRecord:
        """Create a pending recovery approval bound to execution and snapshot."""
        return cls(
            execution_id=execution_id,
            snapshot_id=snapshot_id,
            snapshot_checksum=snapshot_checksum,
            pipeline_version_id=pipeline_version_id,
            expected_schema_fingerprint=expected_schema_fingerprint,
            proposed_mapping=dict(proposed_mapping),
            created_at=now_utc,
            expires_at=now_utc + PROVISIONAL_APPROVAL_TTL,
        )

    def _validate_binding(
        self,
        execution_id: str,
        snapshot_id: str,
        snapshot_checksum: str,
        pipeline_version_id: str,
        proposed_mapping: dict[str, str],
    ) -> None:
        if execution_id != self.execution_id:
            raise ApprovalError("Execution ID mismatch")
        if snapshot_id != self.snapshot_id or snapshot_checksum != self.snapshot_checksum:
            raise ApprovalError("Snapshot binding mismatch")
        if pipeline_version_id != self.pipeline_version_id:
            raise ApprovalError("Pipeline version mismatch")
        if proposed_mapping != self.proposed_mapping:
            raise ApprovalError("Proposed mapping changed after request creation")

    def decide(
        self,
        decision: str,
        *,
        now_utc: dt.datetime,
        execution_id: str,
        snapshot_id: str,
        snapshot_checksum: str,
        pipeline_version_id: str,
        proposed_mapping: dict[str, str],
    ) -> str:
        """Atomically record APPROVE or REJECT with strict boundary & idempotency checks."""
        if decision not in {"APPROVED", "REJECTED"}:
            raise ApprovalError(f"Unsupported decision: {decision}")

        self._validate_binding(
            execution_id, snapshot_id, snapshot_checksum, pipeline_version_id, proposed_mapping
        )

        # Boundary: exact expires_at or later is expired
        if now_utc >= self.expires_at:
            if self.status == "PENDING":
                self.status = "EXPIRED"
            raise ApprovalError("Approval window expired")

        if self.status == "PENDING":
            self.status = decision
            self.decided_at = now_utc
            return self.status

        # Repeated identical APPROVED submission is idempotent; conflicting decisions fail
        if self.status == decision == "APPROVED":
            return self.status

        raise ApprovalError(f"Cannot apply {decision} when status is {self.status}")

    def revalidate_for_execution(
        self,
        *,
        now_utc: dt.datetime,
        execution_id: str,
        snapshot_id: str,
        current_snapshot_checksum: str,
        pipeline_version_id: str,
        proposed_mapping: dict[str, str],
        schema_still_compatible: bool = True,
    ) -> bool:
        """Revalidate approval prior to execution; raises ApprovalError on stale/expired state."""
        self._validate_binding(
            execution_id,
            snapshot_id,
            current_snapshot_checksum,
            pipeline_version_id,
            proposed_mapping,
        )
        if now_utc >= self.expires_at:
            self.status = "EXPIRED"
            raise ApprovalError("Approval expired before revalidation")
        if self.status != "APPROVED":
            raise ApprovalError(f"Approval is not active (status={self.status})")
        if not schema_still_compatible:
            raise ApprovalError("Revalidation failed against current snapshot")
        return True


# ---------------------------------------------------------------------------
# EXP-04D: Quality contracts, quarantine accounting & duplicate conflicts
# ---------------------------------------------------------------------------


def evaluate_donations_contract(
    raw_rows: list[dict[str, str | None]],
    *,
    execution_id: str,
    standard_threshold: Fraction = Fraction(0, 1),
    dedup_identical_policy: bool = False,
) -> dict[str, Any]:
    """Evaluate Critical/Standard/Warning rules on raw rows with distinct accounting."""
    total_input = len(raw_rows)
    if total_input == 0:
        return {
            "eligible_to_publish": False,
            "reason": "empty_dataset",
            "total_input_records": 0,
            "retained_records": 0,
            "removed_records": 0,
            "quarantined_records": 0,
            "quarantine_rate": "0/1",
            "warnings": [],
            "quarantine_rows": [],
            "accounting_holds": True,
        }

    # Step 1: Identify conflicting ID groups on RAW rows before any cast/filter/dedup
    rows_by_id: dict[str, list[int]] = {}
    for idx, row in enumerate(raw_rows):
        tx_id = row.get("donation_id")
        if tx_id is not None and tx_id != "":
            rows_by_id.setdefault(tx_id, []).append(idx)

    conflicting_indices: set[int] = set()
    identical_dup_remove_indices: set[int] = set()
    for _tx_id, indices in rows_by_id.items():
        if len(indices) <= 1:
            continue
        distinct_tuples = {tuple(sorted(raw_rows[i].items())) for i in indices}
        if len(distinct_tuples) > 1:
            conflicting_indices.update(indices)
        elif dedup_identical_policy:
            # Keep earliest index, explicitly remove identical duplicates
            identical_dup_remove_indices.update(indices[1:])

    critical_violations: dict[int, list[str]] = {}
    standard_violations: dict[int, list[str]] = {}
    warning_records: list[dict[str, Any]] = []

    for idx in conflicting_indices:
        critical_violations.setdefault(idx, []).append("CRITICAL_CONFLICTING_TX_ID")

    for idx, row in enumerate(raw_rows):
        if idx in identical_dup_remove_indices:
            continue
        # Critical rule: amount must pass strict decimal validation
        amt_res = classify_decimal_text(row.get("amount"))
        if not amt_res["valid"]:
            critical_violations.setdefault(idx, []).append(
                f"CRITICAL_INVALID_AMOUNT:{amt_res['status']}"
            )
        # Standard rule: donor_name must be non-empty
        if not (row.get("donor_name") or "").strip():
            standard_violations.setdefault(idx, []).append("STANDARD_MISSING_DONOR_NAME")
        # Warning rule: empty notes recorded without blocking
        if not (row.get("notes") or "").strip():
            warning_records.append({"row_index": idx, "rule": "WARN_EMPTY_NOTES"})

    # Mutually exclusive distinct affected-record sets
    quarantined_indices = set(critical_violations.keys()) | set(standard_violations.keys())
    retained_indices = {
        idx
        for idx in range(total_input)
        if idx not in quarantined_indices and idx not in identical_dup_remove_indices
    }

    # Standard threshold denominator = total_input; count only distinct standard-affected
    # (critical blocks publication regardless of threshold)
    standard_only_count = len(set(standard_violations.keys()))
    quarantine_ratio = Fraction(standard_only_count, total_input)
    has_critical = len(critical_violations) > 0
    within_threshold = quarantine_ratio <= standard_threshold
    all_quarantined = len(retained_indices) == 0

    eligible = (not has_critical) and within_threshold and (not all_quarantined)

    quarantine_rows: list[dict[str, Any]] = []
    for idx in sorted(quarantined_indices):
        reasons = critical_violations.get(idx, []) + standard_violations.get(idx, [])
        quarantine_rows.append(
            {
                "execution_id": execution_id,
                "source_row_index": idx,
                "rule_ids": reasons,
                "original_values": raw_rows[idx],
            }
        )

    accounting_holds = total_input == (
        len(retained_indices) + len(identical_dup_remove_indices) + len(quarantined_indices)
    )

    return {
        "eligible_to_publish": eligible,
        "has_critical_violations": has_critical,
        "within_standard_threshold": within_threshold,
        "all_quarantined": all_quarantined,
        "total_input_records": total_input,
        "retained_records": len(retained_indices),
        "removed_records": len(identical_dup_remove_indices),
        "quarantined_records": len(quarantined_indices),
        "standard_affected_distinct": standard_only_count,
        "quarantine_rate": f"{quarantine_ratio.numerator}/{quarantine_ratio.denominator}",
        "threshold": f"{standard_threshold.numerator}/{standard_threshold.denominator}",
        "warnings": warning_records,
        "quarantine_rows": quarantine_rows,
        "accounting_holds": accounting_holds,
    }


def write_quarantine_artifact(path: Path, quarantine_rows: list[dict[str, Any]]) -> str:
    """Persist quarantined records to an isolated NDJSON artifact and return SHA-256."""
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = "\n".join(json.dumps(r, ensure_ascii=False) for r in quarantine_rows)
    if payload:
        payload += "\n"
    path.write_text(payload, encoding="utf-8")
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# Task 8: Additional financial boundary verification
# ---------------------------------------------------------------------------


def run_financial_boundary_probe() -> dict[str, Any]:
    """Probe Decimal(18,2), Decimal(38,2) widening/overflow, Int64 wrap, and grammar."""
    max_18_2 = Decimal("9999999999999999.99")
    min_18_2 = Decimal("-9999999999999999.99")

    # Polars Decimal(18, 2) sum near upper bound
    df_18 = pl.DataFrame({"amt": pl.Series([max_18_2, max_18_2], dtype=pl.Decimal(18, 2))})
    sum_18 = df_18.select(pl.col("amt").sum())
    sum_18_dtype = str(sum_18.schema["amt"])
    sum_18_val = sum_18.item(0, 0)

    # Polars Decimal(38, 2) aggregate overflow
    max_38_2 = Decimal("9" * 36 + ".99")
    df_38 = pl.DataFrame({"amt": pl.Series([max_38_2, max_38_2], dtype=pl.Decimal(38, 2))})
    dec38_overflow_error: str | None = None
    try:
        df_38.select(pl.col("amt").sum())
    except Exception as exc:  # noqa: BLE001
        dec38_overflow_error = f"{type(exc).__name__}: {exc}"

    # Int64 minor-unit overflow wraps silently in Polars!
    i64_wrapped = (
        pl.DataFrame({"paise": pl.Series([(2**63) - 1, 1], dtype=pl.Int64)})
        .select(pl.col("paise").sum())
        .item(0, 0)
    )

    grammar_probes = {
        val: classify_decimal_text(val)["status"]
        for val in (
            "9999999999999999.99",
            "-9999999999999999.99",
            "12.345",
            "+42.50",
            "10.00",
            "-0.00",
            "५००.००",
            "",
        )
    }

    return {
        "max_decimal_18_2": str(max_18_2),
        "min_decimal_18_2": str(min_18_2),
        "polars_dec18_sum_widened_dtype": sum_18_dtype,
        "polars_dec18_sum_value": str(sum_18_val),
        "polars_dec18_sum_matches_python": sum_18_val == (max_18_2 + max_18_2),
        "polars_dec38_overflow_error": dec38_overflow_error,
        "polars_int64_minor_unit_wrapped_value": i64_wrapped,
        "grammar_probes": grammar_probes,
    }
