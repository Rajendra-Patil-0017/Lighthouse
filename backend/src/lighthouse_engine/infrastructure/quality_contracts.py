"""Bounded Polars evaluation of version-bound pipeline quality contracts."""

from __future__ import annotations

import hashlib
import hmac
import secrets
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Any

import polars as pl

from lighthouse_engine.domain.models import ContractSeverity
from lighthouse_engine.domain.quality_contracts import (
    ExactDuplicateDisposition,
    MissingIdentifierAction,
    MissingIdentifierPolicy,
    QualityContractConfiguration,
    QualityContractOperator,
    QualityContractPredicate,
    QualityContractResult,
    QualityContractRuleOutcome,
    RecordTerminalDisposition,
    TimestampCanonicalizationPolicy,
    encode_canonical_tuple,
)
from lighthouse_engine.domain.transformations import (
    TransformationLogicalType,
    TransformationSchema,
)
from lighthouse_engine.errors import DataIntegrityError, InvalidInputError


def _expected_dtype(
    logical_type: TransformationLogicalType,
    *,
    precision: int | None,
    scale: int | None,
) -> pl.DataType:
    if logical_type == TransformationLogicalType.STRING:
        return pl.String()
    if logical_type == TransformationLogicalType.INT64:
        return pl.Int64()
    if logical_type == TransformationLogicalType.DECIMAL:
        if precision is None or scale is None:
            raise DataIntegrityError("Decimal contract column has no precision or scale.")
        return pl.Decimal(precision=precision, scale=scale)
    if logical_type == TransformationLogicalType.BOOLEAN:
        return pl.Boolean()
    if logical_type == TransformationLogicalType.DATE:
        return pl.Date()
    raise DataIntegrityError("Quality contract column has an unsupported logical type.")


def _predicate_mask(
    series: pl.Series,
    *,
    predicate: QualityContractPredicate,
    operator: QualityContractOperator | None,
    threshold: str | int | None,
    values: tuple[str | int | bool, ...],
) -> pl.Series:
    if predicate == QualityContractPredicate.NOT_NULL:
        return series.is_null()

    if predicate == QualityContractPredicate.NUMERIC_COMPARISON:
        if operator is None or threshold is None:
            raise DataIntegrityError("Numeric contract rule is missing a comparison.")
        literal: int | Decimal
        if series.dtype == pl.Int64:
            if isinstance(threshold, bool) or not isinstance(threshold, int):
                raise DataIntegrityError("Int64 contract threshold is not canonical.")
            literal = threshold
        elif isinstance(series.dtype, pl.Decimal):
            if not isinstance(threshold, str):
                raise DataIntegrityError("Decimal contract threshold is not canonical.")
            literal = Decimal(threshold)
        else:
            raise DataIntegrityError("Numeric contract rule targets a non-numeric column.")
        passed = {
            QualityContractOperator.EQ: series == literal,
            QualityContractOperator.NE: series != literal,
            QualityContractOperator.GT: series > literal,
            QualityContractOperator.GTE: series >= literal,
            QualityContractOperator.LT: series < literal,
            QualityContractOperator.LTE: series <= literal,
        }[operator]
        return ~passed.fill_null(False)

    if predicate == QualityContractPredicate.ALLOWED_VALUES:
        if series.dtype == pl.Decimal:
            typed_values: list[object] = [Decimal(str(value)) for value in values]
        elif series.dtype == pl.Date:
            typed_values = [date.fromisoformat(str(value)) for value in values]
        else:
            typed_values = list(values)
        try:
            allowed = pl.Series("_quality_contract_allowed", typed_values, dtype=series.dtype)
            passed = series.is_in(allowed.implode())
        except (TypeError, ValueError, pl.exceptions.PolarsError) as exc:
            raise DataIntegrityError(
                "Quality contract values do not match the output column type."
            ) from exc
        return ~passed.fill_null(False)

    raise InvalidInputError("Unsupported quality contract predicate.")


def evaluate_quality_contract(
    frame: pl.DataFrame,
    *,
    schema: TransformationSchema,
    configuration: QualityContractConfiguration,
    total_source_records: int,
    source_record_counts: Sequence[int] | None = None,
) -> QualityContractResult:
    """Evaluate rules after transformations without returning source values or row identities."""
    if not isinstance(frame, pl.DataFrame):
        raise InvalidInputError("Quality contract evaluation requires a Polars DataFrame.")
    if not isinstance(schema, TransformationSchema):
        raise InvalidInputError("Quality contract evaluation requires a TransformationSchema.")
    if not isinstance(configuration, QualityContractConfiguration):
        raise InvalidInputError("Quality contract configuration must be validated.")
    if isinstance(total_source_records, bool) or not isinstance(total_source_records, int):
        raise DataIntegrityError("Total source record count must be an integer.")
    if source_record_counts is None:
        weights = [1] * frame.height
    else:
        weights = list(source_record_counts)
    if (
        len(weights) != frame.height
        or any(
            isinstance(weight, bool) or not isinstance(weight, int) or weight < 1
            for weight in weights
        )
        or sum(weights) != total_source_records
    ):
        raise DataIntegrityError(
            "Source record lineage counts are inconsistent with pipeline output."
        )
    expected_names = [column.name for column in schema.columns]
    if frame.columns != expected_names:
        raise DataIntegrityError("Quality contract frame columns disagree with output schema.")
    for column in schema.columns:
        expected = _expected_dtype(
            column.column_type.logical_type,
            precision=column.column_type.precision,
            scale=column.column_type.scale,
        )
        if frame.get_column(column.name).dtype != expected:
            raise DataIntegrityError("Quality contract frame type disagrees with output schema.")

    typed_configuration = configuration.for_schema(schema)
    weight_series = pl.Series("_quality_contract_source_records", weights, dtype=pl.UInt64)
    empty_mask = pl.Series("_quality_contract_affected", [False] * frame.height, dtype=pl.Boolean)
    affected_mask = empty_mask
    severity_masks = {
        severity: empty_mask
        for severity in (
            ContractSeverity.CRITICAL,
            ContractSeverity.STANDARD,
            ContractSeverity.WARNING,
        )
    }
    outcomes: list[QualityContractRuleOutcome] = []

    for rule in typed_configuration.rules:
        series = frame.get_column(rule.column_name)
        failed_mask = _predicate_mask(
            series,
            predicate=rule.predicate,
            operator=rule.operator,
            threshold=rule.threshold,
            values=rule.values,
        )
        if failed_mask.dtype != pl.Boolean or len(failed_mask) != frame.height:
            raise DataIntegrityError("Quality contract predicate returned an invalid row mask.")
        failed_mask = failed_mask.fill_null(True)
        violating_count = int(weight_series.filter(failed_mask).sum() or 0)
        outcomes.append(
            QualityContractRuleOutcome(
                rule_id=rule.rule_id,
                severity=rule.severity,
                violating_source_records=violating_count,
            )
        )
        affected_mask = affected_mask | failed_mask
        severity_masks[rule.severity] = severity_masks[rule.severity] | failed_mask

    duplicate_handling = configuration.duplicate_handling
    duplicate_count = 0
    if duplicate_handling is not None:
        key_columns = tuple(duplicate_handling["key_columns"])
        unknown = [column for column in key_columns if column not in frame.columns]
        if unknown:
            raise DataIntegrityError("Duplicate handling references unknown output columns.")
        rows = frame.to_dicts()
        groups: dict[tuple[Any, ...], list[int]] = {}
        missing_mask = [False] * frame.height
        for row_index, row in enumerate(rows):
            key = tuple(row[column] for column in key_columns)
            if any(
                value is None or (isinstance(value, str) and value.strip() == "") for value in key
            ):
                missing_mask[row_index] = True
                continue
            groups.setdefault(key, []).append(row_index)
        conflicting_mask = [False] * frame.height
        for indexes in groups.values():
            signatures = {_canonical_row_signature(rows[index]) for index in indexes}
            if len(signatures) > 1:
                for index in indexes:
                    conflicting_mask[index] = True
        duplicate_mask = pl.Series(
            "_quality_contract_duplicate",
            [
                missing or conflicting
                for missing, conflicting in zip(missing_mask, conflicting_mask, strict=True)
            ],
            dtype=pl.Boolean,
        )
        affected_mask = affected_mask | duplicate_mask
        severity_masks[ContractSeverity.CRITICAL] = (
            severity_masks[ContractSeverity.CRITICAL] | duplicate_mask
        )
        duplicate_count = int(weight_series.filter(duplicate_mask).sum() or 0)

    affected_count = int(weight_series.filter(affected_mask).sum() or 0)
    critical_count = int(weight_series.filter(severity_masks[ContractSeverity.CRITICAL]).sum() or 0)
    standard_count = int(weight_series.filter(severity_masks[ContractSeverity.STANDARD]).sum() or 0)
    warning_count = int(weight_series.filter(severity_masks[ContractSeverity.WARNING]).sum() or 0)
    standard_ratio = (
        Decimal(standard_count) * Decimal(100) / Decimal(total_source_records)
        if total_source_records
        else Decimal(0)
    )
    tolerance = Decimal(configuration.standard_tolerance_percent)
    publishable = critical_count == 0 and standard_ratio <= tolerance
    return QualityContractResult(
        total_source_records=total_source_records,
        affected_source_records=affected_count,
        critical_source_records=critical_count,
        standard_source_records=standard_count,
        warning_source_records=warning_count,
        publishable=publishable,
        rule_outcomes=tuple(outcomes),
        standard_tolerance_percent=configuration.standard_tolerance_percent,
        quarantined_source_records=(standard_count if publishable and standard_count > 0 else 0),
        duplicate_source_records=duplicate_count,
    )


def _canonical_row_signature(row: dict[str, Any]) -> tuple[tuple[str, str, str], ...]:
    return tuple(sorted((name, type(value).__name__, str(value)) for name, value in row.items()))


@dataclass(frozen=True, slots=True)
class SourceDuplicateEvaluation:
    """Pre-transform canonical source duplicate and missing-identifier evaluation (Part 5.2)."""

    source_ordinals: tuple[int, ...]
    missing_identifier_mask: tuple[bool, ...]
    missing_identifier_severity: ContractSeverity | None
    conflicting_identifier_mask: tuple[bool, ...]
    removed_duplicate_mask: tuple[bool, ...]
    preserved_duplicate_mask: tuple[bool, ...]
    survivor_source_ordinals: tuple[int | None, ...]
    key_group_ids: tuple[str | None, ...]
    duplicate_lineage_frame: pl.DataFrame


@dataclass(frozen=True, slots=True)
class QualityContractV2Evaluation:
    """Complete v2 quality-contract outcome plus quarantine and lineage frames."""

    result: QualityContractResult
    accepted_source_ordinals: tuple[int, ...]
    disposition_lineage_frame: pl.DataFrame
    quarantine_frame: pl.DataFrame
    duplicate_lineage_frame: pl.DataFrame


def _opaque_group_id(key_bytes: bytes, *, hmac_key: bytes) -> str:
    """Derive a non-reversible per-execution keyed HMAC-SHA-256 group identifier."""
    return hmac.new(hmac_key, b"lh_dup_group_v1:" + key_bytes, hashlib.sha256).hexdigest()


def _validate_frame_matches_schema(
    frame: pl.DataFrame,
    schema: TransformationSchema,
    *,
    label: str,
) -> None:
    if not isinstance(frame, pl.DataFrame):
        raise InvalidInputError(f"{label} evaluation requires a Polars DataFrame.")
    if not isinstance(schema, TransformationSchema):
        raise InvalidInputError(f"{label} evaluation requires a TransformationSchema.")
    expected_names = [column.name for column in schema.columns]
    if frame.columns != expected_names:
        raise DataIntegrityError(f"{label} frame columns disagree with schema.")
    for column in schema.columns:
        expected = _expected_dtype(
            column.column_type.logical_type,
            precision=column.column_type.precision,
            scale=column.column_type.scale,
        )
        if frame.get_column(column.name).dtype != expected:
            raise DataIntegrityError(f"{label} frame type disagrees with schema.")


def _empty_duplicate_lineage_frame() -> pl.DataFrame:
    return pl.DataFrame(
        schema={
            "source_ordinal": pl.Int64,
            "relation": pl.String,
            "survivor_source_ordinal": pl.Int64,
            "key_group_id": pl.String,
        }
    )


def evaluate_source_duplicates(
    source_frame: pl.DataFrame,
    *,
    source_schema: TransformationSchema,
    duplicate_handling: dict[str, Any] | None,
    group_hmac_key: bytes | None = None,
) -> SourceDuplicateEvaluation:
    """Evaluate missing, conflicting, and exact duplicates on canonical source rows (1-based)."""
    _validate_frame_matches_schema(source_frame, source_schema, label="Source duplicate")
    height = source_frame.height
    ordinals = tuple(range(1, height + 1))
    if duplicate_handling is None:
        false_mask = (False,) * height
        none_mask: tuple[int | None, ...] = (None,) * height
        none_groups: tuple[str | None, ...] = (None,) * height
        return SourceDuplicateEvaluation(
            source_ordinals=ordinals,
            missing_identifier_mask=false_mask,
            missing_identifier_severity=None,
            conflicting_identifier_mask=false_mask,
            removed_duplicate_mask=false_mask,
            preserved_duplicate_mask=false_mask,
            survivor_source_ordinals=none_mask,
            key_group_ids=none_groups,
            duplicate_lineage_frame=_empty_duplicate_lineage_frame(),
        )

    key_columns = tuple(duplicate_handling["key_columns"])
    unknown = [column for column in key_columns if column not in source_frame.columns]
    if unknown:
        raise DataIntegrityError("Duplicate handling references unknown canonical source columns.")
    missing_policy = MissingIdentifierPolicy.from_mapping(
        duplicate_handling["missing_identifier_policy"]
    )
    exact_disposition = ExactDuplicateDisposition(duplicate_handling["exact_duplicate_disposition"])
    ts_policy_raw = duplicate_handling.get("timestamp_canonicalization")
    ts_policy = (
        TimestampCanonicalizationPolicy.from_mapping(ts_policy_raw)
        if ts_policy_raw is not None
        else None
    )

    hmac_key = group_hmac_key if group_hmac_key is not None else secrets.token_bytes(32)
    if not isinstance(hmac_key, bytes) or len(hmac_key) < 16:
        raise InvalidInputError("group_hmac_key must be at least 16 random bytes.")

    # Fail closed on unsupported column types before scanning rows.
    for col_name in source_frame.columns:
        dtype = source_frame.get_column(col_name).dtype
        if isinstance(dtype, pl.Datetime) and ts_policy is None:
            raise DataIntegrityError(
                "Canonical duplicate comparison requires explicit timestamp_canonicalization "
                "for timestamp columns."
            )

    all_cols = list(source_frame.columns)
    key_col_indexes = [all_cols.index(name) for name in key_columns]
    missing_mask = [False] * height
    conflicting_mask = [False] * height
    removed_mask = [False] * height
    preserved_mask = [False] * height
    survivor_ordinals: list[int | None] = [None] * height
    group_ids: list[str | None] = [None] * height
    groups: dict[bytes, list[tuple[int, bytes]]] = {}

    for row_idx, row_values in enumerate(source_frame.iter_rows()):
        key_values = tuple(row_values[idx] for idx in key_col_indexes)
        if any(val is None or (isinstance(val, str) and val.strip() == "") for val in key_values):
            missing_mask[row_idx] = True
            continue
        key_bytes = encode_canonical_tuple(key_values, timestamp_policy=ts_policy)
        row_bytes = encode_canonical_tuple(row_values, timestamp_policy=ts_policy)
        groups.setdefault(key_bytes, []).append((row_idx, row_bytes))

    lineage_rows: list[dict[str, Any]] = []
    for key_bytes, members in groups.items():
        if len(members) == 1:
            continue
        unique_row_bytes = {row_bytes for _, row_bytes in members}
        gid = _opaque_group_id(key_bytes, hmac_key=hmac_key)
        if len(unique_row_bytes) > 1:
            # Conflicting identifiers are CRITICAL and take precedence over exact deduplication.
            for row_idx, _ in members:
                conflicting_mask[row_idx] = True
                group_ids[row_idx] = gid
                lineage_rows.append(
                    {
                        "source_ordinal": row_idx + 1,
                        "relation": "conflicting_identifier",
                        "survivor_source_ordinal": None,
                        "key_group_id": gid,
                    }
                )
        else:
            earliest_idx = members[0][0]
            earliest_ordinal = earliest_idx + 1
            for member_pos, (row_idx, _) in enumerate(members):
                group_ids[row_idx] = gid
                if exact_disposition == ExactDuplicateDisposition.DEDUPLICATE:
                    if member_pos == 0:
                        survivor_ordinals[row_idx] = earliest_ordinal
                        lineage_rows.append(
                            {
                                "source_ordinal": row_idx + 1,
                                "relation": "exact_duplicate_survivor",
                                "survivor_source_ordinal": earliest_ordinal,
                                "key_group_id": gid,
                            }
                        )
                    else:
                        removed_mask[row_idx] = True
                        survivor_ordinals[row_idx] = earliest_ordinal
                        lineage_rows.append(
                            {
                                "source_ordinal": row_idx + 1,
                                "relation": "exact_duplicate_removed",
                                "survivor_source_ordinal": earliest_ordinal,
                                "key_group_id": gid,
                            }
                        )
                else:
                    preserved_mask[row_idx] = True
                    lineage_rows.append(
                        {
                            "source_ordinal": row_idx + 1,
                            "relation": "exact_duplicate_preserved",
                            "survivor_source_ordinal": None,
                            "key_group_id": gid,
                        }
                    )

    lineage_rows.sort(key=lambda item: int(item["source_ordinal"]))
    dup_lineage_frame = (
        pl.DataFrame(
            lineage_rows,
            schema={
                "source_ordinal": pl.Int64,
                "relation": pl.String,
                "survivor_source_ordinal": pl.Int64,
                "key_group_id": pl.String,
            },
        )
        if lineage_rows
        else _empty_duplicate_lineage_frame()
    )
    missing_sev = (
        missing_policy.severity
        if missing_policy.action == MissingIdentifierAction.QUARANTINE
        else None
    )
    return SourceDuplicateEvaluation(
        source_ordinals=ordinals,
        missing_identifier_mask=tuple(missing_mask),
        missing_identifier_severity=missing_sev,
        conflicting_identifier_mask=tuple(conflicting_mask),
        removed_duplicate_mask=tuple(removed_mask),
        preserved_duplicate_mask=tuple(preserved_mask),
        survivor_source_ordinals=tuple(survivor_ordinals),
        key_group_ids=tuple(group_ids),
        duplicate_lineage_frame=dup_lineage_frame,
    )


def evaluate_quality_contract_v2(
    output_frame: pl.DataFrame,
    *,
    output_schema: TransformationSchema,
    configuration: QualityContractConfiguration,
    total_source_records: int,
    source_duplicate_evaluation: SourceDuplicateEvaluation,
    output_row_source_ordinals: Sequence[tuple[int, ...]] | None = None,
    source_frame: pl.DataFrame | None = None,
) -> QualityContractV2Evaluation:
    """Evaluate pipeline_quality_contract_v2 with unique terminal source-record dispositions."""
    if not configuration.is_v2:
        raise InvalidInputError("evaluate_quality_contract_v2 requires a v2 configuration.")
    _validate_frame_matches_schema(output_frame, output_schema, label="Quality contract v2")
    if isinstance(total_source_records, bool) or not isinstance(total_source_records, int):
        raise DataIntegrityError("Total source record count must be an integer.")
    if len(source_duplicate_evaluation.source_ordinals) != total_source_records:
        raise DataIntegrityError(
            "Source duplicate evaluation count disagrees with total_source_records."
        )
    if output_row_source_ordinals is None:
        row_groups: list[tuple[int, ...]] = [(i + 1,) for i in range(output_frame.height)]
    else:
        row_groups = [tuple(group) for group in output_row_source_ordinals]
    if len(row_groups) != output_frame.height:
        raise DataIntegrityError("Output row source-ordinal lineage disagrees with frame height.")

    # Track per-source-ordinal reason codes and severities (0-based index = source_ordinal - 1).
    reasons: list[set[str]] = [set() for _ in range(total_source_records)]
    has_critical = [False] * total_source_records
    has_standard = [False] * total_source_records
    has_warning = [False] * total_source_records
    has_rule_critical = [False] * total_source_records
    has_rule_standard = [False] * total_source_records
    has_dup_quarantine_critical = [False] * total_source_records
    has_dup_quarantine_standard = [False] * total_source_records
    output_idx_for_ordinal: list[int | None] = [None] * total_source_records
    seen_active_ordinals: set[int] = set()

    for out_idx, group in enumerate(row_groups):
        for ordinal in group:
            if not (1 <= ordinal <= total_source_records):
                raise DataIntegrityError("Source ordinal in lineage is out of bounds.")
            if ordinal in seen_active_ordinals:
                raise DataIntegrityError("Source ordinal appears multiple times in output lineage.")
            if source_duplicate_evaluation.removed_duplicate_mask[ordinal - 1]:
                raise DataIntegrityError(
                    "Pre-transform removed duplicate unexpectedly remained in output lineage."
                )
            seen_active_ordinals.add(ordinal)
            output_idx_for_ordinal[ordinal - 1] = out_idx

    # Every non-removed source record must appear in output lineage.
    for ordinal in range(1, total_source_records + 1):
        idx = ordinal - 1
        if source_duplicate_evaluation.removed_duplicate_mask[idx]:
            reasons[idx].add("exact_duplicate_removed")
            continue
        if ordinal not in seen_active_ordinals:
            raise DataIntegrityError(
                "Non-removed canonical source ordinal is missing from output lineage."
            )
        if source_duplicate_evaluation.conflicting_identifier_mask[idx]:
            reasons[idx].add("conflicting_identifier")
            has_critical[idx] = True
            has_dup_quarantine_critical[idx] = True
        if source_duplicate_evaluation.missing_identifier_mask[idx]:
            sev = source_duplicate_evaluation.missing_identifier_severity
            if sev == ContractSeverity.CRITICAL:
                reasons[idx].add("missing_identifier")
                has_critical[idx] = True
                has_dup_quarantine_critical[idx] = True
            elif sev == ContractSeverity.STANDARD:
                reasons[idx].add("missing_identifier")
                has_standard[idx] = True
                has_dup_quarantine_standard[idx] = True

    typed_configuration = configuration.for_schema(output_schema)
    outcomes: list[QualityContractRuleOutcome] = []
    for rule in typed_configuration.rules:
        series = output_frame.get_column(rule.column_name)
        failed_mask = _predicate_mask(
            series,
            predicate=rule.predicate,
            operator=rule.operator,
            threshold=rule.threshold,
            values=rule.values,
        )
        if failed_mask.dtype != pl.Boolean or len(failed_mask) != output_frame.height:
            raise DataIntegrityError("Quality contract predicate returned an invalid row mask.")
        failed_list = failed_mask.fill_null(True).to_list()
        violating_ordinals: set[int] = set()
        for out_idx, failed in enumerate(failed_list):
            if not failed:
                continue
            for ordinal in row_groups[out_idx]:
                idx = ordinal - 1
                violating_ordinals.add(ordinal)
                reasons[idx].add(f"quality_rule:{rule.rule_id}")
                if rule.severity == ContractSeverity.CRITICAL:
                    has_critical[idx] = True
                    has_rule_critical[idx] = True
                elif rule.severity == ContractSeverity.STANDARD:
                    has_standard[idx] = True
                    has_rule_standard[idx] = True
                else:
                    has_warning[idx] = True
        outcomes.append(
            QualityContractRuleOutcome(
                rule_id=rule.rule_id,
                severity=rule.severity,
                violating_source_records=len(violating_ordinals),
            )
        )

    # Assign exactly one mutually exclusive terminal disposition per source record.
    accepted_ordinals: list[int] = []
    quarantined_ordinals: list[int] = []
    rejected_count = 0
    removed_dup_count = 0
    dup_source_count = 0
    affected_count = 0
    critical_count = 0
    standard_tolerance_count = 0
    warning_count = 0

    lineage_records: list[dict[str, Any]] = []
    quarantine_records: list[dict[str, Any]] = []
    source_rows = source_frame.to_dicts() if source_frame is not None else None

    for ordinal in range(1, total_source_records + 1):
        idx = ordinal - 1
        if source_duplicate_evaluation.removed_duplicate_mask[idx]:
            removed_dup_count += 1
            disposition = RecordTerminalDisposition.REMOVED_DUPLICATE
            sev_label = "NONE"
        else:
            if has_dup_quarantine_critical[idx] or has_dup_quarantine_standard[idx]:
                dup_source_count += 1
            if has_critical[idx]:
                critical_count += 1
                affected_count += 1
                sev_label = ContractSeverity.CRITICAL.value
                # Conflicting/missing identifier records are QUARANTINED;
                # rule-critical violations are REJECTED.
                if has_dup_quarantine_critical[idx] and not has_rule_critical[idx]:
                    disposition = RecordTerminalDisposition.QUARANTINED
                    quarantined_ordinals.append(ordinal)
                else:
                    disposition = RecordTerminalDisposition.REJECTED
                    rejected_count += 1
            elif has_standard[idx]:
                # Standard count for tolerance excludes records that already have Critical reasons.
                standard_tolerance_count += 1
                affected_count += 1
                sev_label = ContractSeverity.STANDARD.value
                disposition = RecordTerminalDisposition.QUARANTINED
                quarantined_ordinals.append(ordinal)
            elif has_warning[idx]:
                affected_count += 1
                sev_label = ContractSeverity.WARNING.value
                disposition = RecordTerminalDisposition.ACCEPTED
                accepted_ordinals.append(ordinal)
            else:
                sev_label = "NONE"
                disposition = RecordTerminalDisposition.ACCEPTED
                accepted_ordinals.append(ordinal)
            if has_warning[idx]:
                warning_count += 1

        reason_str = ",".join(sorted(reasons[idx]))
        gid = source_duplicate_evaluation.key_group_ids[idx]
        survivor = source_duplicate_evaluation.survivor_source_ordinals[idx]
        lineage_records.append(
            {
                "source_ordinal": ordinal,
                "terminal_disposition": disposition.value,
                "reason_codes": reason_str,
                "severity": sev_label,
                "survivor_source_ordinal": survivor,
                "key_group_id": gid,
                "output_row_index": output_idx_for_ordinal[idx],
            }
        )
        if disposition == RecordTerminalDisposition.QUARANTINED:
            q_entry: dict[str, Any] = {
                "source_ordinal": ordinal,
                "quarantine_severity": sev_label,
                "reason_codes": reason_str,
                "key_group_id": gid,
            }
            if source_rows is not None:
                for col_name, col_val in source_rows[idx].items():
                    q_entry[f"src__{col_name}"] = None if col_val is None else str(col_val)
            quarantine_records.append(q_entry)

    # Check exact tolerance & non-empty accepted publication gate (DF-T015).
    standard_ratio = (
        Decimal(standard_tolerance_count) * Decimal(100) / Decimal(total_source_records)
        if total_source_records
        else Decimal(0)
    )
    tolerance = Decimal(configuration.standard_tolerance_percent)
    publishable = (
        critical_count == 0 and standard_ratio <= tolerance and len(accepted_ordinals) >= 1
    )

    result = QualityContractResult(
        total_source_records=total_source_records,
        affected_source_records=affected_count,
        critical_source_records=critical_count,
        standard_source_records=standard_tolerance_count,
        warning_source_records=warning_count,
        publishable=publishable,
        rule_outcomes=tuple(outcomes),
        standard_tolerance_percent=configuration.standard_tolerance_percent,
        quarantined_source_records=len(quarantined_ordinals),
        duplicate_source_records=dup_source_count,
        accepted_source_records=len(accepted_ordinals),
        rejected_source_records=rejected_count,
        removed_duplicate_source_records=removed_dup_count,
    )

    disposition_frame = (
        pl.DataFrame(
            lineage_records,
            schema={
                "source_ordinal": pl.Int64,
                "terminal_disposition": pl.String,
                "reason_codes": pl.String,
                "severity": pl.String,
                "survivor_source_ordinal": pl.Int64,
                "key_group_id": pl.String,
                "output_row_index": pl.Int64,
            },
        )
        if lineage_records
        else pl.DataFrame(
            schema={
                "source_ordinal": pl.Int64,
                "terminal_disposition": pl.String,
                "reason_codes": pl.String,
                "severity": pl.String,
                "survivor_source_ordinal": pl.Int64,
                "key_group_id": pl.String,
                "output_row_index": pl.Int64,
            }
        )
    )
    q_schema: dict[str, pl.DataType] = {
        "source_ordinal": pl.Int64(),
        "quarantine_severity": pl.String(),
        "reason_codes": pl.String(),
        "key_group_id": pl.String(),
    }
    if source_frame is not None:
        for col_name in source_frame.columns:
            q_schema[f"src__{col_name}"] = pl.String()
    quarantine_frame = (
        pl.DataFrame(quarantine_records, schema=q_schema)
        if quarantine_records
        else pl.DataFrame(schema=q_schema)
    )

    return QualityContractV2Evaluation(
        result=result,
        accepted_source_ordinals=tuple(accepted_ordinals),
        disposition_lineage_frame=disposition_frame,
        quarantine_frame=quarantine_frame,
        duplicate_lineage_frame=source_duplicate_evaluation.duplicate_lineage_frame,
    )
