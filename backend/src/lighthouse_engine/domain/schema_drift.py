"""Conservative, deterministic canonical schema drift detection (Part 5.3 / EXP-04B)."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from lighthouse_engine.domain.pipelines import (
    PipelineSchemaIssue,
    PipelineSchemaMismatchReason,
    compare_expected_canonical_schema,
)
from lighthouse_engine.domain.transformations import TransformationSchema


class SchemaDriftStatus(StrEnum):
    """Conservative classification of incoming vs expected canonical_v1 schemas."""

    MATCHED = "matched"
    REORDERED_ONLY = "reordered_only"
    COMPATIBLE_RENAME_CANDIDATE = "compatible_rename_candidate"
    AMBIGUOUS_DRIFT = "ambiguous_drift"
    INCOMPATIBLE_DRIFT = "incompatible_drift"


@dataclass(frozen=True, slots=True)
class SchemaRenameCandidate:
    """Single 1-missing/1-unexpected compatible rename candidate (never auto-applied)."""

    expected_column_name: str
    incoming_column_name: str
    expected_position: int
    incoming_position: int
    expected_logical_type: str
    incoming_logical_type: str
    nullable_compatible: bool
    confidence_note: str
    requires_approval: bool = True
    auto_applied: bool = False

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "expected_column_name": self.expected_column_name,
            "incoming_column_name": self.incoming_column_name,
            "expected_position": self.expected_position,
            "incoming_position": self.incoming_position,
            "expected_logical_type": self.expected_logical_type,
            "incoming_logical_type": self.incoming_logical_type,
            "nullable_compatible": self.nullable_compatible,
            "confidence_note": self.confidence_note,
            "requires_approval": self.requires_approval,
            "auto_applied": self.auto_applied,
        }


@dataclass(frozen=True, slots=True)
class SchemaDriftReport:
    """Non-mutating, human-reviewable drift assessment between expected and incoming schemas."""

    status: SchemaDriftStatus
    is_compatible: bool
    requires_approval: bool
    auto_applied: bool
    expected_schema_fingerprint: str
    actual_schema_fingerprint: str
    missing_columns: tuple[str, ...]
    unexpected_columns: tuple[str, ...]
    reordered_columns: tuple[str, ...]
    type_mismatches: tuple[str, ...]
    nullability_mismatches: tuple[str, ...]
    representation_mismatch: bool
    rename_candidate: SchemaRenameCandidate | None
    issues: tuple[PipelineSchemaIssue, ...]

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "status": self.status.value,
            "is_compatible": self.is_compatible,
            "requires_approval": self.requires_approval,
            "auto_applied": self.auto_applied,
            "expected_schema_fingerprint": self.expected_schema_fingerprint,
            "actual_schema_fingerprint": self.actual_schema_fingerprint,
            "missing_columns": list(self.missing_columns),
            "unexpected_columns": list(self.unexpected_columns),
            "reordered_columns": list(self.reordered_columns),
            "type_mismatches": list(self.type_mismatches),
            "nullability_mismatches": list(self.nullability_mismatches),
            "representation_mismatch": self.representation_mismatch,
            "rename_candidate": (
                self.rename_candidate.to_canonical_dict()
                if self.rename_candidate is not None
                else None
            ),
            "issues": [
                {
                    "reason": issue.reason.value,
                    "column_name": issue.column_name,
                    "expected_position": issue.expected_position,
                    "actual_position": issue.actual_position,
                    "detail": issue.detail,
                }
                for issue in self.issues
            ],
        }


def detect_schema_drift(
    expected: TransformationSchema,
    actual: TransformationSchema,
) -> SchemaDriftReport:
    """Classify canonical schema drift conservatively without ever auto-mapping columns.

    Rules follow EXP-04B, DF-T008, and DF-T009:
    - Exact match -> ``MATCHED`` (compatible, no approval needed).
    - Same column names/types/nullability with position changes only -> ``REORDERED_ONLY``
      (requires explicit approval).
    - Exactly 1 missing expected column and 1 unexpected incoming column with matching
      type and nullability (and no representation/type/nullability mismatches elsewhere)
      -> ``COMPATIBLE_RENAME_CANDIDATE`` (suggests one candidate; ``requires_approval=True``,
      ``auto_applied=False``). Note that type parity does NOT prove semantic equivalence
      (e.g., ``donor_age`` vs ``amount``).
    - Multiple missing and/or unexpected columns present simultaneously (e.g., 2 missing and
      1+ unexpected, or 1+ missing and 2+ unexpected) -> ``AMBIGUOUS_DRIFT`` (no suggestion,
      no automatic mapping).
    - Representation mismatch, type/nullability mismatch, missing-only, extra-only, or
      incompatible 1-to-1 pair -> ``INCOMPATIBLE_DRIFT``.
    """
    compat = compare_expected_canonical_schema(expected, actual)

    representation_mismatch = False
    missing: list[str] = []
    unexpected: list[str] = []
    reordered: list[str] = []
    type_mismatches: list[str] = []
    nullability_mismatches: list[str] = []

    for issue in compat.issues:
        if issue.reason == PipelineSchemaMismatchReason.REPRESENTATION_MISMATCH:
            representation_mismatch = True
        elif (
            issue.reason == PipelineSchemaMismatchReason.MISSING_EXPECTED_COLUMN
            and issue.column_name is not None
        ):
            missing.append(issue.column_name)
        elif (
            issue.reason == PipelineSchemaMismatchReason.UNEXPECTED_EXTRA_COLUMN
            and issue.column_name is not None
        ):
            unexpected.append(issue.column_name)
        elif (
            issue.reason == PipelineSchemaMismatchReason.COLUMN_ORDER_MISMATCH
            and issue.column_name is not None
        ):
            reordered.append(issue.column_name)
        elif (
            issue.reason == PipelineSchemaMismatchReason.COLUMN_TYPE_MISMATCH
            and issue.column_name is not None
        ):
            type_mismatches.append(issue.column_name)
        elif (
            issue.reason == PipelineSchemaMismatchReason.NULLABILITY_MISMATCH
            and issue.column_name is not None
        ):
            nullability_mismatches.append(issue.column_name)

    missing_t = tuple(sorted(missing))
    unexpected_t = tuple(sorted(unexpected))
    reordered_t = tuple(sorted(reordered))
    type_t = tuple(sorted(type_mismatches))
    null_t = tuple(sorted(nullability_mismatches))

    rename_candidate: SchemaRenameCandidate | None = None
    if compat.is_compatible:
        status = SchemaDriftStatus.MATCHED
        requires_approval = False
    elif representation_mismatch or type_t or null_t:
        status = SchemaDriftStatus.INCOMPATIBLE_DRIFT
        requires_approval = True
    elif not missing_t and not unexpected_t and reordered_t:
        status = SchemaDriftStatus.REORDERED_ONLY
        requires_approval = True
    elif len(missing_t) == 1 and len(unexpected_t) == 1:
        exp_col = expected.column_by_name(missing_t[0])
        act_col = actual.column_by_name(unexpected_t[0])
        if (
            exp_col is not None
            and act_col is not None
            and exp_col.column_type == act_col.column_type
            and exp_col.nullable == act_col.nullable
        ):
            status = SchemaDriftStatus.COMPATIBLE_RENAME_CANDIDATE
            requires_approval = True
            rename_candidate = SchemaRenameCandidate(
                expected_column_name=exp_col.name,
                incoming_column_name=act_col.name,
                expected_position=exp_col.position,
                incoming_position=act_col.position,
                expected_logical_type=exp_col.column_type.logical_type.value,
                incoming_logical_type=act_col.column_type.logical_type.value,
                nullable_compatible=True,
                confidence_note=(
                    "Single type-compatible column substitution detected; type parity does not "
                    "prove semantic equivalence (human approval required)."
                ),
                requires_approval=True,
                auto_applied=False,
            )
        else:
            status = SchemaDriftStatus.INCOMPATIBLE_DRIFT
            requires_approval = True
    elif len(missing_t) >= 1 and len(unexpected_t) >= 1:
        # DF-T009: Multiple candidates -> ambiguous drift, never auto-map.
        status = SchemaDriftStatus.AMBIGUOUS_DRIFT
        requires_approval = True
    else:
        status = SchemaDriftStatus.INCOMPATIBLE_DRIFT
        requires_approval = True

    return SchemaDriftReport(
        status=status,
        is_compatible=compat.is_compatible,
        requires_approval=requires_approval,
        auto_applied=False,
        expected_schema_fingerprint=compat.expected_schema_fingerprint,
        actual_schema_fingerprint=compat.actual_schema_fingerprint,
        missing_columns=missing_t,
        unexpected_columns=unexpected_t,
        reordered_columns=reordered_t,
        type_mismatches=type_t,
        nullability_mismatches=null_t,
        representation_mismatch=representation_mismatch,
        rename_candidate=rename_candidate,
        issues=compat.issues,
    )
