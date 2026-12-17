"""Internal Polars execution engine for Part 3.3.2–3.3.3 safe transformations."""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import polars as pl

from lighthouse_engine.domain.profiling import FIXED_WHITESPACE_CHARACTERS
from lighthouse_engine.domain.recommendations import (
    TransformationImpactStatus,
    TransformationImpactSummary,
)
from lighthouse_engine.domain.transformations import (
    SUPPORTED_DATE_MAX_YEAR,
    SUPPORTED_DATE_MIN_YEAR,
    CastColumnParameters,
    CastTargetType,
    DuplicateComparisonMode,
    DuplicateRetentionPolicy,
    DuplicateSurvivorMapping,
    ExplicitDateFormat,
    NormalizeMissingValuesParameters,
    RemoveExactDuplicatesParameters,
    RenameColumnsParameters,
    ReplaceValuesParameters,
    TransformationAuthorizationBinding,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationDispositionSummary,
    TransformationExecutionIdentity,
    TransformationFailureEvidence,
    TransformationFailureReason,
    TransformationInputIdentity,
    TransformationLineageContract,
    TransformationLogicalType,
    TransformationOperationId,
    TransformationSchema,
    TrimWhitespaceMode,
    TrimWhitespaceParameters,
    validate_and_predict_output_schema,
    validate_boolean_literal,
    validate_date_literal,
    validate_decimal_literal,
    validate_int64_literal,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    InvalidInputError,
    PayloadTooLargeError,
    UnsupportedOperationError,
)

# Provisional defaults aligned with ConnectorResourcePolicy and ProductionProfilingPolicy.
DEFAULT_MAX_ROWS = 250_000
DEFAULT_MAX_COLUMNS = 256
DEFAULT_MAX_CELLS = 5_000_000
DEFAULT_MAX_DECODED_UTF8_BYTES = 134_217_728
DEFAULT_MAX_INLINE_LINEAGE_ROWS = 4_096
DEFAULT_MAX_LINEAGE_BYTES = 16_777_216

_INT64_CAST_ASCII_REGEX = r"^[+-]?[0-9]+\z"
_DECIMAL_CAST_ASCII_REGEX = r"^[+-]?[0-9]+(?:\.[0-9]+)?\z"
_ISO_DATE_ASCII_REGEX = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}\z"
_SLASH_DATE_ASCII_REGEX = r"^[0-9]{2}/[0-9]{2}/[0-9]{4}\z"

_SUPPORTED_OPERATIONS = frozenset(
    {
        TransformationOperationId.RENAME_COLUMNS,
        TransformationOperationId.TRIM_WHITESPACE,
        TransformationOperationId.REPLACE_VALUES,
        TransformationOperationId.NORMALIZE_MISSING_VALUES,
        TransformationOperationId.CAST_COLUMN,
        TransformationOperationId.REMOVE_EXACT_DUPLICATES,
    }
)


@dataclass(frozen=True, slots=True)
class DuplicateLineageEvidence:
    """Compact Arrow-backed complete ordinal lineage for exact duplicate removal."""

    retained_ordinals: pl.Series
    removed_to_survivor: pl.DataFrame
    estimated_bytes: int
    is_inline: bool

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, DuplicateLineageEvidence):
            return NotImplemented
        return (
            self.estimated_bytes == other.estimated_bytes
            and self.is_inline == other.is_inline
            and self.retained_ordinals.equals(other.retained_ordinals, null_equal=True)
            and self.removed_to_survivor.equals(other.removed_to_survivor, null_equal=True)
        )


@dataclass(frozen=True, slots=True)
class TransformationExecutionResult:
    """Cohesive output of one standalone Part 3.3.2–3.3.3 internal transformation."""

    transformed_frame: pl.DataFrame
    output_schema: TransformationSchema
    disposition_summary: TransformationDispositionSummary
    lineage_contract: TransformationLineageContract
    execution_identity: TransformationExecutionIdentity
    # Domain binding checks in-memory identity consistency; signed auth & L2 I/O are Part 3.3.4.
    trust_boundary: str = "in_memory_identity_consistency_only"
    duplicate_lineage_evidence: DuplicateLineageEvidence | None = None


def _expected_polars_dtype(col_type: TransformationColumnType) -> pl.DataType:
    if col_type.logical_type == TransformationLogicalType.STRING:
        return pl.String()
    if col_type.logical_type == TransformationLogicalType.INT64:
        return pl.Int64()
    if col_type.logical_type == TransformationLogicalType.DECIMAL:
        if col_type.precision is None or col_type.scale is None:
            raise DataIntegrityError("Decimal schema column requires precision and scale.")
        return pl.Decimal(col_type.precision, col_type.scale)
    if col_type.logical_type == TransformationLogicalType.BOOLEAN:
        return pl.Boolean()
    if col_type.logical_type == TransformationLogicalType.DATE:
        return pl.Date()
    raise DataIntegrityError("Unsupported logical type in transformation schema.")


def _validate_physical_frame_schema(
    frame: pl.DataFrame,
    expected_schema: TransformationSchema,
    *,
    max_rows: int,
    max_columns: int,
    max_cells: int,
    error_context: str,
) -> None:
    if frame.width != len(expected_schema.columns):
        raise DataIntegrityError(
            f"{error_context} column count disagrees with schema.",
            context={
                "expected_columns": len(expected_schema.columns),
                "actual_columns": frame.width,
            },
        )
    if frame.width > max_columns:
        raise PayloadTooLargeError(
            "Frame column count exceeds configured resource policy.",
            context={"max_columns": max_columns},
        )
    if frame.height > max_rows:
        raise PayloadTooLargeError(
            "Frame row count exceeds configured resource policy.",
            context={"max_rows": max_rows},
        )
    if frame.height * frame.width > max_cells:
        raise PayloadTooLargeError(
            "Frame cell count exceeds configured resource policy.",
            context={"max_cells": max_cells},
        )

    actual_names = list(frame.columns)
    expected_names = [col.name for col in expected_schema.columns]
    if actual_names != expected_names:
        raise DataIntegrityError(f"{error_context} column names or ordering disagree with schema.")

    for col in expected_schema.columns:
        actual_dtype = frame.schema[col.name]
        expected_dtype = _expected_polars_dtype(col.column_type)
        if actual_dtype != expected_dtype:
            raise DataIntegrityError(
                f"{error_context} physical dtype disagrees with schema contract.",
                context={"position": col.position},
            )


def _check_replacement_expansion_preflight(
    frame: pl.DataFrame,
    *,
    col_pos: int,
    params: ReplaceValuesParameters,
    max_decoded_utf8_bytes: int,
) -> None:
    """Bound logical UTF-8 byte expansion before allocating replaced string output."""
    if frame.height == 0:
        return
    col_expr = pl.nth(col_pos)
    current_bytes = int(frame.select(col_expr.str.len_bytes().sum().fill_null(0)).item())
    if current_bytes > max_decoded_utf8_bytes:
        raise PayloadTooLargeError(
            "Input column logical UTF-8 size exceeds configured decoded limit.",
            context={"max_decoded_utf8_bytes": max_decoded_utf8_bytes},
        )

    expanding = {
        item.source: len(item.target.encode("utf-8")) - len(item.source.encode("utf-8"))
        for item in params.replacements
        if len(item.target.encode("utf-8")) > len(item.source.encode("utf-8"))
    }
    net_expansion = 0
    if expanding:
        matched_counts = (
            frame.filter(col_expr.is_in(list(expanding.keys())).fill_null(False))
            .select(col_expr.alias("_k"))
            .group_by("_k")
            .len()
        )
        for src_val, row_cnt in matched_counts.iter_rows():
            net_expansion += int(row_cnt) * expanding[str(src_val)]

    if current_bytes + net_expansion > max_decoded_utf8_bytes:
        raise PayloadTooLargeError(
            "Projected value replacement output exceeds logical UTF-8 byte limit.",
            context={"max_decoded_utf8_bytes": max_decoded_utf8_bytes},
        )


def _check_string_byte_budget(
    frame: pl.DataFrame,
    input_schema: TransformationSchema,
    *,
    max_decoded_utf8_bytes: int,
) -> None:
    """Bound total logical UTF-8 bytes across String columns before heavy operations."""
    if frame.height == 0:
        return
    string_positions = [
        col.position
        for col in input_schema.columns
        if col.column_type.logical_type == TransformationLogicalType.STRING
    ]
    if not string_positions:
        return
    total_exprs = [pl.nth(pos).str.len_bytes().sum().fill_null(0) for pos in string_positions]
    total_bytes = sum(int(val) for val in frame.select(total_exprs).row(0))
    if total_bytes > max_decoded_utf8_bytes:
        raise PayloadTooLargeError(
            "Input String columns exceed configured decoded UTF-8 byte limit.",
            context={"max_decoded_utf8_bytes": max_decoded_utf8_bytes},
        )


def _compute_value_change_accounting_vectorized(
    input_frame: pl.DataFrame,
    output_frame: pl.DataFrame,
    *,
    selected_positions: Sequence[int],
) -> tuple[int, int, int]:
    """Compute null-aware changed cells, distinct affected rows, and changed columns in Polars."""
    if input_frame.height == 0:
        return 0, 0, 0

    diff_series_list = [
        input_frame.to_series(pos).ne_missing(output_frame.to_series(pos))
        for pos in selected_positions
    ]
    changed_cells = 0
    changed_cols = 0
    any_row_changed: pl.Series | None = None

    for diff_series in diff_series_list:
        col_count = int(diff_series.sum())
        if col_count > 0:
            changed_cells += col_count
            changed_cols += 1
        any_row_changed = (
            diff_series if any_row_changed is None else (any_row_changed | diff_series)
        )

    affected_rows = int(any_row_changed.sum()) if any_row_changed is not None else 0
    return changed_cells, affected_rows, changed_cols


def _execute_rename_columns(
    frame: pl.DataFrame,
    input_schema: TransformationSchema,
    predicted_schema: TransformationSchema,
) -> tuple[pl.DataFrame, int]:
    exprs = [
        pl.nth(in_col.position).alias(out_col.name)
        for in_col, out_col in zip(input_schema.columns, predicted_schema.columns, strict=True)
    ]
    changed_columns = sum(
        1
        for in_col, out_col in zip(input_schema.columns, predicted_schema.columns, strict=True)
        if in_col.name != out_col.name
    )
    return frame.select(exprs), changed_columns


def _execute_trim_whitespace(
    frame: pl.DataFrame,
    input_schema: TransformationSchema,
    params: TrimWhitespaceParameters,
) -> tuple[pl.DataFrame, list[int]]:
    selected_set = frozenset(params.columns)
    selected_positions = [col.position for col in input_schema.columns if col.name in selected_set]
    exprs: list[pl.Expr] = []
    for col in input_schema.columns:
        base = pl.nth(col.position)
        if col.name in selected_set:
            if params.mode == TrimWhitespaceMode.LEADING:
                exprs.append(
                    base.str.strip_chars_start(FIXED_WHITESPACE_CHARACTERS).alias(col.name)
                )
            elif params.mode == TrimWhitespaceMode.TRAILING:
                exprs.append(base.str.strip_chars_end(FIXED_WHITESPACE_CHARACTERS).alias(col.name))
            else:
                exprs.append(base.str.strip_chars(FIXED_WHITESPACE_CHARACTERS).alias(col.name))
        else:
            exprs.append(base.alias(col.name))
    return frame.select(exprs), selected_positions


def _execute_replace_values(
    frame: pl.DataFrame,
    input_schema: TransformationSchema,
    params: ReplaceValuesParameters,
    *,
    max_decoded_utf8_bytes: int,
) -> tuple[pl.DataFrame, list[int]]:
    target_col = input_schema.column_by_name(params.column)
    if target_col is None:
        raise InvalidInputError("Unknown target column in replace_values.")
    _check_replacement_expansion_preflight(
        frame,
        col_pos=target_col.position,
        params=params,
        max_decoded_utf8_bytes=max_decoded_utf8_bytes,
    )
    mapping = {item.source: item.target for item in params.replacements}
    exprs: list[pl.Expr] = []
    for col in input_schema.columns:
        base = pl.nth(col.position)
        if col.position == target_col.position:
            exprs.append(
                base.replace_strict(mapping, default=base, return_dtype=pl.String).alias(col.name)
            )
        else:
            exprs.append(base.alias(col.name))
    return frame.select(exprs), [target_col.position]


def _execute_normalize_missing_values(
    frame: pl.DataFrame,
    input_schema: TransformationSchema,
    params: NormalizeMissingValuesParameters,
) -> tuple[pl.DataFrame, list[int]]:
    target_col = input_schema.column_by_name(params.column)
    if target_col is None:
        raise InvalidInputError("Unknown target column in normalize_missing_values.")

    exprs: list[pl.Expr] = []
    for col in input_schema.columns:
        base = pl.nth(col.position)
        if col.position != target_col.position:
            exprs.append(base.alias(col.name))
            continue

        cond: pl.Expr | None = None
        if params.exact_markers:
            marker_cond = base.is_in(list(params.exact_markers)).fill_null(False)
            cond = marker_cond
        if params.normalize_empty_string:
            empty_cond = (base == "").fill_null(False)
            cond = empty_cond if cond is None else (cond | empty_cond)
        if params.normalize_whitespace_only:
            # Exclude "" explicitly (len_bytes > 0) and apply exact 25-codepoint whitespace set.
            ws_cond = (
                base.is_not_null()
                & (base.str.len_bytes() > 0)
                & (base.str.strip_chars(FIXED_WHITESPACE_CHARACTERS).str.len_bytes() == 0)
            ).fill_null(False)
            cond = ws_cond if cond is None else (cond | ws_cond)

        assert cond is not None
        exprs.append(
            pl.when(cond).then(pl.lit(None, dtype=pl.String)).otherwise(base).alias(col.name)
        )
    return frame.select(exprs), [target_col.position]


def _raise_cast_failure(
    frame: pl.DataFrame,
    *,
    col_pos: int,
    invalid_mask: pl.Expr,
    params: CastColumnParameters,
) -> None:
    """Classify failure reason with domain validators and raise sanitized DataIntegrityError."""
    bad_rows = frame.filter(invalid_mask).select(pl.nth(col_pos).alias("_bad"))
    failure_count = bad_rows.height
    if failure_count < 1:
        raise DataIntegrityError("Unexpected empty cast failure set.")
    first_bad = bad_rows.row(0)[0]
    raw_val = first_bad if isinstance(first_bad, str) or first_bad is None else str(first_bad)

    reason: TransformationFailureReason | None = None
    if params.target_type == CastTargetType.INT64:
        reason = validate_int64_literal(
            raw_val,
            allow_plus_sign=params.allow_plus_sign,
            allow_negative_zero=params.allow_negative_zero,
        )
    elif params.target_type == CastTargetType.DECIMAL:
        assert params.precision is not None and params.scale is not None
        reason = validate_decimal_literal(raw_val, precision=params.precision, scale=params.scale)
    elif params.target_type == CastTargetType.BOOLEAN:
        reason = validate_boolean_literal(
            raw_val,
            true_tokens=frozenset(params.true_tokens or ()),
            false_tokens=frozenset(params.false_tokens or ()),
        )
    else:
        assert params.date_format is not None
        reason = validate_date_literal(raw_val, date_format=params.date_format)

    if reason is None:
        raise DataIntegrityError("Cast pre-validation disagreed with domain literal validator.")

    evidence = TransformationFailureEvidence(
        operation=TransformationOperationId.CAST_COLUMN,
        failure_reason=reason,
        conversion_failure_count=failure_count,
        affected_column_name=params.column,
    )
    raise DataIntegrityError(
        "Strict column type conversion failed all-or-nothing validation.",
        context={
            "operation": str(evidence.operation),
            "reason": str(evidence.failure_reason),
            "failure_count": evidence.conversion_failure_count,
            "position": col_pos,
        },
    )


def _execute_cast_column(
    frame: pl.DataFrame,
    input_schema: TransformationSchema,
    params: CastColumnParameters,
) -> tuple[pl.DataFrame, list[int], int]:
    """Validate every non-null cell strictly before casting target column."""
    target_col = input_schema.column_by_name(params.column)
    if target_col is None:
        raise InvalidInputError("Unknown target column in cast_column.")
    pos = target_col.position
    base = pl.nth(pos)

    if params.target_type == CastTargetType.INT64:
        digits = base.str.strip_chars_start("+-")
        dlen = digits.str.len_bytes()
        max_abs = (
            pl.when(base.str.starts_with("-"))
            .then(pl.lit("9223372036854775808"))
            .otherwise(pl.lit("9223372036854775807"))
        )
        valid = (
            base.str.contains(_INT64_CAST_ASCII_REGEX)
            & (~((dlen > 1) & digits.str.starts_with("0")))
            & ((dlen < 19) | ((dlen == 19) & (digits <= max_abs)))
        )
        if not params.allow_plus_sign:
            valid = valid & (~base.str.starts_with("+"))
        if not params.allow_negative_zero:
            valid = valid & (base != "-0")
        cast_expr = (
            pl.when(base.is_null())
            .then(pl.lit(None, dtype=pl.Int64))
            .otherwise(base.cast(pl.Int64, strict=True))
        )
    elif params.target_type == CastTargetType.DECIMAL:
        assert params.precision is not None and params.scale is not None
        unsigned = base.str.strip_chars_start("+-")
        parts = unsigned.str.split_exact(".", 1)
        int_digits = parts.struct.field("field_0")
        frac_digits = parts.struct.field("field_1").fill_null("")
        max_int_digits = params.precision - params.scale
        valid = (
            base.str.contains(_DECIMAL_CAST_ASCII_REGEX)
            & (~((int_digits.str.len_bytes() > 1) & int_digits.str.starts_with("0")))
            & (frac_digits.str.len_bytes() <= params.scale)
            & (int_digits.str.strip_chars_start("0").str.len_bytes() <= max_int_digits)
        )
        target_dtype = pl.Decimal(params.precision, params.scale)
        cast_expr = (
            pl.when(base.is_null())
            .then(pl.lit(None, dtype=target_dtype))
            .otherwise(base.cast(target_dtype, strict=True))
        )
    elif params.target_type == CastTargetType.BOOLEAN:
        t_list = list(params.true_tokens or ())
        f_list = list(params.false_tokens or ())
        is_true = base.is_in(t_list).fill_null(False)
        is_false = base.is_in(f_list).fill_null(False)
        valid = is_true | is_false
        cast_expr = (
            pl.when(base.is_null())
            .then(pl.lit(None, dtype=pl.Boolean))
            .when(is_true)
            .then(pl.lit(True, dtype=pl.Boolean))
            .otherwise(pl.lit(False, dtype=pl.Boolean))
        )
    else:
        assert params.date_format is not None
        if params.date_format == ExplicitDateFormat.ISO_YYYY_MM_DD:
            ascii_re, strptime_fmt = _ISO_DATE_ASCII_REGEX, "%Y-%m-%d"
        elif params.date_format == ExplicitDateFormat.DMY_SLASH:
            ascii_re, strptime_fmt = _SLASH_DATE_ASCII_REGEX, "%d/%m/%Y"
        else:
            ascii_re, strptime_fmt = _SLASH_DATE_ASCII_REGEX, "%m/%d/%Y"
        parsed_date = base.str.to_date(strptime_fmt, strict=False, exact=True)
        valid = (
            base.str.contains(ascii_re)
            & parsed_date.is_not_null()
            & (parsed_date.dt.year() >= SUPPORTED_DATE_MIN_YEAR)
            & (parsed_date.dt.year() <= SUPPORTED_DATE_MAX_YEAR)
        )
        cast_expr = pl.when(base.is_null()).then(pl.lit(None, dtype=pl.Date)).otherwise(parsed_date)

    if frame.height > 0:
        invalid_mask = base.is_not_null() & (~valid.fill_null(False))
        if bool(frame.select(invalid_mask.any()).item()):
            _raise_cast_failure(frame, col_pos=pos, invalid_mask=invalid_mask, params=params)

    exprs = [
        cast_expr.alias(col.name) if col.position == pos else pl.nth(col.position).alias(col.name)
        for col in input_schema.columns
    ]
    out_frame = frame.select(exprs)
    # Nulls remain unchanged; only converted non-null values count as changed cells.
    changed_non_null = int(frame.select(base.is_not_null().sum()).item()) if frame.height > 0 else 0
    return out_frame, [pos], changed_non_null


def _as_int(value: object) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise DataIntegrityError("Expected integer ordinal bound.")
    return value


def verify_duplicate_lineage_evidence(
    input_frame: pl.DataFrame,
    output_frame: pl.DataFrame,
    lineage_contract: TransformationLineageContract,
    evidence: DuplicateLineageEvidence,
) -> None:
    """Verify complete non-hash multi-column equality, disjointness, order, and partition."""
    n_in = input_frame.height
    if lineage_contract.parent_row_count != n_in:
        raise DataIntegrityError("Lineage parent_row_count disagrees with input height.")
    if lineage_contract.retained_row_count != output_frame.height:
        raise DataIntegrityError("Lineage retained_row_count disagrees with output height.")
    if lineage_contract.retained_row_count + lineage_contract.removed_row_count != n_in:
        raise DataIntegrityError("Duplicate lineage counts violate record conservation.")

    ret = evidence.retained_ordinals
    rem_df = evidence.removed_to_survivor
    if (
        ret.dtype != pl.Int64
        or ret.null_count() != 0
        or ret.len() != lineage_contract.retained_row_count
    ):
        raise DataIntegrityError("retained_ordinals violates dtype, nullability, or length.")
    if list(rem_df.columns) != ["removed_input_ordinal", "survivor_input_ordinal"]:
        raise DataIntegrityError("removed_to_survivor schema mismatch.")
    if (
        rem_df.schema["removed_input_ordinal"] != pl.Int64
        or rem_df.schema["survivor_input_ordinal"] != pl.Int64
        or rem_df.height != lineage_contract.removed_row_count
    ):
        raise DataIntegrityError("removed_to_survivor dtype or row count mismatch.")

    if ret.len() > 0:
        if _as_int(ret.min()) < 0 or _as_int(ret.max()) >= n_in:
            raise DataIntegrityError("Retained ordinal is outside input row bounds.")
        if ret.len() > 1 and not (ret.diff().drop_nulls() > 0).all():
            raise DataIntegrityError("Retained ordinals must be strictly ascending.")

    if rem_df.height > 0:
        rem_ords = rem_df["removed_input_ordinal"]
        surv_ords = rem_df["survivor_input_ordinal"]
        if rem_ords.null_count() != 0 or surv_ords.null_count() != 0:
            raise DataIntegrityError("Duplicate lineage mapping contains nulls.")
        if rem_ords.n_unique() != rem_df.height:
            raise DataIntegrityError("Duplicate removed_input_ordinal in lineage evidence.")
        if _as_int(rem_ords.min()) < 0 or _as_int(rem_ords.max()) >= n_in:
            raise DataIntegrityError("Removed ordinal is outside input row bounds.")
        if _as_int(surv_ords.min()) < 0 or not (surv_ords < rem_ords).all():
            raise DataIntegrityError("Survivor ordinal must precede removed ordinal (>= 0).")
        ret_list = ret.implode()
        if rem_ords.is_in(ret_list).any():
            raise DataIntegrityError("Retained and removed ordinal sets overlap.")
        if not surv_ords.is_in(ret_list).all():
            raise DataIntegrityError("Every survivor ordinal must belong to retained ordinals.")

        # Non-hash full-row exactness proof across all columns and every removed row.
        for col_pos in range(input_frame.width):
            col_series = input_frame.to_series(col_pos)
            rem_vals = col_series.gather(rem_ords)
            surv_vals = col_series.gather(surv_ords)
            if not rem_vals.eq_missing(surv_vals).all():
                raise DataIntegrityError(
                    "Removed row does not match its mapped survivor across all columns.",
                    context={"position": col_pos},
                )

    # Full partition completeness check (every 0..N-1 accounted for once).
    if n_in > 0:
        combined = pl.concat([ret, rem_df["removed_input_ordinal"]]) if rem_df.height > 0 else ret
        if combined.len() != n_in or combined.n_unique() != n_in:
            raise DataIntegrityError("Retained and removed ordinals fail to partition input rows.")

    # Verify output rows strictly match gathered retained input rows.
    for col_pos in range(input_frame.width):
        expected_out = input_frame.to_series(col_pos).gather(ret)
        if not output_frame.to_series(col_pos).equals(expected_out, null_equal=True):
            raise DataIntegrityError(
                "Output rows disagree with retained input rows.",
                context={"position": col_pos},
            )

    # Enforce exactly one retained representative per exact full-row equality group.
    if output_frame.height > 1 and output_frame.n_unique() != output_frame.height:
        raise DataIntegrityError(
            "Retained output rows contain multiple identical full-row representatives."
        )

    # Verify inline contract parity when explicit_survivor_map is emitted.
    if lineage_contract.lineage_strategy == "explicit_survivor_map":
        if lineage_contract.retained_input_ordinals != tuple(ret.to_list()):
            raise DataIntegrityError("Inline retained_input_ordinals disagrees with evidence.")
        expected_pairs = tuple(
            DuplicateSurvivorMapping(removed_input_ordinal=r, survivor_input_ordinal=s)
            for r, s in rem_df.iter_rows()
        )
        if lineage_contract.sample_or_bounded_mappings != expected_pairs:
            raise DataIntegrityError("Inline sample_or_bounded_mappings disagrees with evidence.")


def _execute_remove_exact_duplicates(
    frame: pl.DataFrame,
    input_schema: TransformationSchema,
    *,
    input_identity: TransformationInputIdentity,
    params: RemoveExactDuplicatesParameters,
    max_inline_lineage_rows: int = DEFAULT_MAX_INLINE_LINEAGE_ROWS,
    max_lineage_bytes: int = DEFAULT_MAX_LINEAGE_BYTES,
) -> tuple[
    pl.DataFrame,
    TransformationDispositionSummary,
    TransformationLineageContract,
    DuplicateLineageEvidence,
]:
    if (
        params.comparison != DuplicateComparisonMode.FULL_ROW_EXACT
        or params.retention != DuplicateRetentionPolicy.FIRST_INPUT_OCCURRENCE
    ):
        raise UnsupportedOperationError("Unsupported deduplication comparison or retention mode.")

    n_in = frame.height
    width = len(input_schema.columns)
    if n_in == 0:
        out_frame = frame.select(
            [pl.nth(col.position).alias(col.name) for col in input_schema.columns]
        )
        retained_ords = pl.Series("retained_input_ordinal", [], dtype=pl.Int64)
        removed_pairs = pl.DataFrame(
            schema={"removed_input_ordinal": pl.Int64, "survivor_input_ordinal": pl.Int64}
        )
    else:
        key_cols = [f"__c{idx}" for idx in range(width)]
        work = frame.select(
            [
                pl.nth(col.position).alias(f"__c{idx}")
                for idx, col in enumerate(input_schema.columns)
            ]
        ).with_row_index("__ord")
        survivors = work.unique(subset=key_cols, keep="first", maintain_order=True).select(
            pl.col("__ord").cast(pl.Int64).alias("__surv_ord"),
            *[pl.col(k) for k in key_cols],
        )
        mapped = work.join(survivors, on=key_cols, how="left", nulls_equal=True)
        if mapped.height != n_in or mapped["__surv_ord"].null_count() != 0:
            raise DataIntegrityError("Exact duplicate survivor join violated row mapping.")
        retained_ords = survivors["__surv_ord"].alias("retained_input_ordinal")
        removed_pairs = (
            mapped.filter(pl.col("__ord").cast(pl.Int64) != pl.col("__surv_ord"))
            .select(
                pl.col("__ord").cast(pl.Int64).alias("removed_input_ordinal"),
                pl.col("__surv_ord").alias("survivor_input_ordinal"),
            )
            .sort("removed_input_ordinal")
        )
        out_frame = survivors.select(
            [pl.col(f"__c{idx}").alias(col.name) for idx, col in enumerate(input_schema.columns)]
        )

    est_bytes = int(retained_ords.estimated_size() + removed_pairs.estimated_size())
    if est_bytes > max_lineage_bytes:
        raise PayloadTooLargeError(
            "Complete duplicate survivor lineage exceeds configured memory budget.",
            context={"max_lineage_bytes": max_lineage_bytes},
        )

    is_inline = n_in <= max_inline_lineage_rows
    evidence = DuplicateLineageEvidence(
        retained_ordinals=retained_ords,
        removed_to_survivor=removed_pairs,
        estimated_bytes=est_bytes,
        is_inline=is_inline,
    )

    retained_count = out_frame.height
    removed_count = removed_pairs.height
    if is_inline:
        mappings = tuple(
            DuplicateSurvivorMapping(removed_input_ordinal=r, survivor_input_ordinal=s)
            for r, s in removed_pairs.iter_rows()
        )
        lineage = TransformationLineageContract(
            parent_artifact_id=input_identity.input_artifact_id,
            parent_row_count=n_in,
            retained_row_count=retained_count,
            removed_row_count=removed_count,
            lineage_strategy="explicit_survivor_map",
            sample_or_bounded_mappings=mappings,
            retained_input_ordinals=tuple(retained_ords.to_list()),
        )
    else:
        lineage = TransformationLineageContract(
            parent_artifact_id=input_identity.input_artifact_id,
            parent_row_count=n_in,
            retained_row_count=retained_count,
            removed_row_count=removed_count,
            lineage_strategy="bounded_sidecar_artifact",
        )

    verify_duplicate_lineage_evidence(frame, out_frame, lineage, evidence)

    disposition = TransformationDispositionSummary(
        operation=TransformationOperationId.REMOVE_EXACT_DUPLICATES,
        input_row_count=n_in,
        output_row_count=retained_count,
        retained_row_count=retained_count,
        removed_row_count=removed_count,
        quarantined_row_count=0,
        affected_row_count=removed_count,
        changed_cell_count=None,
        changed_column_count=None,
    )
    return out_frame, disposition, lineage, evidence


def _verify_output_preservation(
    input_frame: pl.DataFrame,
    output_frame: pl.DataFrame,
    *,
    operation: TransformationOperationId,
    input_schema: TransformationSchema,
    predicted_schema: TransformationSchema,
    selected_positions: Sequence[int],
    max_rows: int,
    max_columns: int,
    max_cells: int,
) -> None:
    _validate_physical_frame_schema(
        output_frame,
        predicted_schema,
        max_rows=max_rows,
        max_columns=max_columns,
        max_cells=max_cells,
        error_context="Transformed output frame",
    )
    if operation == TransformationOperationId.REMOVE_EXACT_DUPLICATES:
        if output_frame.height > input_frame.height:
            raise DataIntegrityError("Deduplication cannot increase output row count.")
        return

    if output_frame.height != input_frame.height:
        raise DataIntegrityError(
            "Non-row-removing transformation altered output row count.",
            context={"input_rows": input_frame.height, "output_rows": output_frame.height},
        )

    if operation == TransformationOperationId.RENAME_COLUMNS:
        for idx in range(len(input_schema.columns)):
            if not output_frame.to_series(idx).equals(input_frame.to_series(idx), null_equal=True):
                raise DataIntegrityError("Column renaming altered cell values or row order.")
        return

    selected_set = frozenset(selected_positions)
    for col in input_schema.columns:
        if col.position not in selected_set:
            if not output_frame.to_series(col.position).equals(
                input_frame.to_series(col.position), null_equal=True
            ):
                raise DataIntegrityError(
                    "Value transformation unexpectedly altered an unselected column.",
                    context={"position": col.position},
                )
        elif operation == TransformationOperationId.CAST_COLUMN:
            if (
                not output_frame.to_series(col.position)
                .is_null()
                .equals(input_frame.to_series(col.position).is_null())
            ):
                raise DataIntegrityError(
                    "Strict cast altered null positions.",
                    context={"position": col.position},
                )


def execute_transformation(
    frame: pl.DataFrame,
    *,
    input_schema: TransformationSchema,
    configuration: TransformationConfiguration,
    input_identity: TransformationInputIdentity,
    authorization_binding: TransformationAuthorizationBinding,
    max_rows: int = DEFAULT_MAX_ROWS,
    max_columns: int = DEFAULT_MAX_COLUMNS,
    max_cells: int = DEFAULT_MAX_CELLS,
    max_decoded_utf8_bytes: int = DEFAULT_MAX_DECODED_UTF8_BYTES,
    max_inline_lineage_rows: int = DEFAULT_MAX_INLINE_LINEAGE_ROWS,
    max_lineage_bytes: int = DEFAULT_MAX_LINEAGE_BYTES,
) -> TransformationExecutionResult:
    """Execute one approved Part 3.3.2–3.3.3 operation deterministically on an in-memory frame."""
    if not isinstance(frame, pl.DataFrame):
        raise InvalidInputError("frame must be an eager Polars DataFrame.")
    if not isinstance(input_schema, TransformationSchema):
        raise InvalidInputError("input_schema must be a validated TransformationSchema.")
    if not isinstance(configuration, TransformationConfiguration):
        raise InvalidInputError("configuration must be a validated TransformationConfiguration.")
    if not isinstance(input_identity, TransformationInputIdentity):
        raise InvalidInputError("input_identity must be a validated TransformationInputIdentity.")
    if not isinstance(authorization_binding, TransformationAuthorizationBinding):
        raise InvalidInputError(
            "authorization_binding must be a validated TransformationAuthorizationBinding."
        )

    for name, val in (
        ("max_rows", max_rows),
        ("max_columns", max_columns),
        ("max_cells", max_cells),
        ("max_decoded_utf8_bytes", max_decoded_utf8_bytes),
        ("max_inline_lineage_rows", max_inline_lineage_rows),
        ("max_lineage_bytes", max_lineage_bytes),
    ):
        if isinstance(val, bool) or not isinstance(val, int) or val < 1:
            raise InvalidInputError(f"{name} must be a positive integer.", context={"field": name})

    if input_identity.input_representation_version != input_schema.representation_version:
        raise DataIntegrityError(
            "input_identity representation_version disagrees with input_schema."
        )
    if input_identity.input_schema_fingerprint != input_schema.schema_fingerprint():
        raise DataIntegrityError("input_identity schema_fingerprint disagrees with input_schema.")

    authorization_binding.assert_matches(
        input_identity=input_identity,
        configuration=configuration,
    )

    if configuration.operation not in _SUPPORTED_OPERATIONS:
        raise UnsupportedOperationError(
            "Transformation operation is not supported by executor.",
            context={"operation": str(configuration.operation)},
        )

    _validate_physical_frame_schema(
        frame,
        input_schema,
        max_rows=max_rows,
        max_columns=max_columns,
        max_cells=max_cells,
        error_context="Input frame",
    )
    _check_string_byte_budget(
        frame,
        input_schema,
        max_decoded_utf8_bytes=max_decoded_utf8_bytes,
    )

    predicted_schema = validate_and_predict_output_schema(configuration, input_schema)
    execution_identity = TransformationExecutionIdentity.for_input_and_config(
        input_identity=input_identity,
        configuration=configuration,
    )

    params = configuration.parameters
    selected_positions: list[int] = []
    lineage_evidence: DuplicateLineageEvidence | None = None

    if configuration.operation == TransformationOperationId.RENAME_COLUMNS:
        assert isinstance(params, RenameColumnsParameters)
        out_frame, changed_col_count = _execute_rename_columns(
            frame, input_schema, predicted_schema
        )
        disposition = TransformationDispositionSummary(
            operation=configuration.operation,
            input_row_count=frame.height,
            output_row_count=frame.height,
            retained_row_count=frame.height,
            removed_row_count=0,
            quarantined_row_count=0,
            affected_row_count=None,
            changed_cell_count=None,
            changed_column_count=changed_col_count,
        )
        lineage = TransformationLineageContract(
            parent_artifact_id=input_identity.input_artifact_id,
            parent_row_count=frame.height,
            retained_row_count=frame.height,
            removed_row_count=0,
            lineage_strategy="identity_ordinal_preserving",
        )
    elif configuration.operation == TransformationOperationId.REMOVE_EXACT_DUPLICATES:
        assert isinstance(params, RemoveExactDuplicatesParameters)
        out_frame, disposition, lineage, lineage_evidence = _execute_remove_exact_duplicates(
            frame,
            input_schema,
            input_identity=input_identity,
            params=params,
            max_inline_lineage_rows=max_inline_lineage_rows,
            max_lineage_bytes=max_lineage_bytes,
        )
    elif configuration.operation == TransformationOperationId.CAST_COLUMN:
        assert isinstance(params, CastColumnParameters)
        out_frame, selected_positions, changed_cells = _execute_cast_column(
            frame, input_schema, params
        )
        disposition = TransformationDispositionSummary(
            operation=configuration.operation,
            input_row_count=frame.height,
            output_row_count=frame.height,
            retained_row_count=frame.height,
            removed_row_count=0,
            quarantined_row_count=0,
            affected_row_count=changed_cells,
            changed_cell_count=changed_cells,
            changed_column_count=1,
        )
        lineage = TransformationLineageContract(
            parent_artifact_id=input_identity.input_artifact_id,
            parent_row_count=frame.height,
            retained_row_count=frame.height,
            removed_row_count=0,
            lineage_strategy="identity_ordinal_preserving",
        )
    else:
        if configuration.operation == TransformationOperationId.TRIM_WHITESPACE:
            assert isinstance(params, TrimWhitespaceParameters)
            out_frame, selected_positions = _execute_trim_whitespace(frame, input_schema, params)
        elif configuration.operation == TransformationOperationId.REPLACE_VALUES:
            assert isinstance(params, ReplaceValuesParameters)
            out_frame, selected_positions = _execute_replace_values(
                frame,
                input_schema,
                params,
                max_decoded_utf8_bytes=max_decoded_utf8_bytes,
            )
        else:
            assert isinstance(params, NormalizeMissingValuesParameters)
            out_frame, selected_positions = _execute_normalize_missing_values(
                frame, input_schema, params
            )

        changed_cells, affected_rows, changed_col_count = (
            _compute_value_change_accounting_vectorized(
                frame, out_frame, selected_positions=selected_positions
            )
        )
        disposition = TransformationDispositionSummary(
            operation=configuration.operation,
            input_row_count=frame.height,
            output_row_count=frame.height,
            retained_row_count=frame.height,
            removed_row_count=0,
            quarantined_row_count=0,
            affected_row_count=affected_rows,
            changed_cell_count=changed_cells,
            changed_column_count=changed_col_count,
        )
        lineage = TransformationLineageContract(
            parent_artifact_id=input_identity.input_artifact_id,
            parent_row_count=frame.height,
            retained_row_count=frame.height,
            removed_row_count=0,
            lineage_strategy="identity_ordinal_preserving",
        )

    _verify_output_preservation(
        frame,
        out_frame,
        operation=configuration.operation,
        input_schema=input_schema,
        predicted_schema=predicted_schema,
        selected_positions=selected_positions,
        max_rows=max_rows,
        max_columns=max_columns,
        max_cells=max_cells,
    )

    return TransformationExecutionResult(
        transformed_frame=out_frame,
        output_schema=predicted_schema,
        disposition_summary=disposition,
        lineage_contract=lineage,
        execution_identity=execution_identity,
        duplicate_lineage_evidence=lineage_evidence,
    )


def _sha256_and_size(path: Path, *, chunk_size: int = 65_536) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def write_and_verify_typed_parquet(
    *,
    expected_frame: pl.DataFrame,
    expected_schema: TransformationSchema,
    output_parquet_path: Path,
    max_output_parquet_bytes: int,
) -> tuple[int, str]:
    """Write Zstd typed Parquet output, enforce byte cap, and verify full schema/null parity."""
    expected_frame.write_parquet(output_parquet_path, compression="zstd")
    byte_size = output_parquet_path.stat().st_size
    if byte_size > max_output_parquet_bytes:
        output_parquet_path.unlink(missing_ok=True)
        raise PayloadTooLargeError(
            "Transformed Parquet output exceeds configured maximum byte size.",
            context={"max_output_parquet_bytes": max_output_parquet_bytes},
        )
    if not output_parquet_path.is_file():
        raise DataIntegrityError("Transformed Parquet output file is missing after write.")
    try:
        reopened = pl.read_parquet(output_parquet_path)
    except Exception as exc:  # noqa: BLE001
        raise DataIntegrityError("Transformed Parquet output could not be reopened.") from exc

    _validate_physical_frame_schema(
        reopened,
        expected_schema,
        max_rows=DEFAULT_MAX_ROWS,
        max_columns=DEFAULT_MAX_COLUMNS,
        max_cells=DEFAULT_MAX_CELLS,
        error_context="Reopened transformed Parquet output",
    )
    if reopened.height != expected_frame.height:
        raise DataIntegrityError("Reopened Parquet row count disagrees with executed output.")
    for col in expected_schema.columns:
        if not reopened.to_series(col.position).equals(
            expected_frame.to_series(col.position), null_equal=True
        ):
            raise DataIntegrityError(
                "Reopened Parquet output values or null positions disagree with executed output.",
                context={"position": col.position},
            )
    sha256_hex, verified_size = _sha256_and_size(output_parquet_path)
    if verified_size != byte_size:
        raise DataIntegrityError("Transformed Parquet file size shifted during verification.")
    return verified_size, sha256_hex


def write_and_verify_sidecar_lineage_parquet(
    *,
    input_frame: pl.DataFrame,
    output_frame: pl.DataFrame,
    lineage_contract: TransformationLineageContract,
    evidence: DuplicateLineageEvidence,
    lineage_parquet_path: Path,
    max_lineage_parquet_bytes: int,
) -> tuple[int, str]:
    """Persist complete 0..N-1 survivor mapping sidecar Parquet and verify reconstructed proof."""
    retained_df = pl.DataFrame(
        {
            "input_ordinal": evidence.retained_ordinals,
            "role": pl.Series(
                "role", ["retained"] * evidence.retained_ordinals.len(), dtype=pl.String
            ),
            "survivor_input_ordinal": evidence.retained_ordinals.alias("survivor_input_ordinal"),
        }
    )
    rem_df = evidence.removed_to_survivor.select(
        pl.col("removed_input_ordinal").alias("input_ordinal"),
        pl.lit("removed", dtype=pl.String).alias("role"),
        pl.col("survivor_input_ordinal"),
    )
    combined = (
        pl.concat([retained_df, rem_df]).sort("input_ordinal")
        if rem_df.height > 0
        else retained_df.sort("input_ordinal")
    )
    combined.write_parquet(lineage_parquet_path, compression="zstd")
    byte_size = lineage_parquet_path.stat().st_size
    if byte_size > max_lineage_parquet_bytes:
        lineage_parquet_path.unlink(missing_ok=True)
        raise PayloadTooLargeError(
            "Sidecar lineage Parquet artifact exceeds configured byte limit.",
            context={"max_lineage_parquet_bytes": max_lineage_parquet_bytes},
        )
    try:
        reopened = pl.read_parquet(lineage_parquet_path)
    except Exception as exc:  # noqa: BLE001
        raise DataIntegrityError("Sidecar lineage Parquet could not be reopened.") from exc

    if list(reopened.columns) != ["input_ordinal", "role", "survivor_input_ordinal"]:
        raise DataIntegrityError("Sidecar lineage Parquet schema mismatch.")
    if reopened.height != input_frame.height:
        raise DataIntegrityError("Sidecar lineage Parquet row count mismatch.")

    re_retained = reopened.filter(pl.col("role") == "retained")["input_ordinal"].alias(
        "retained_input_ordinal"
    )
    re_removed = reopened.filter(pl.col("role") == "removed").select(
        pl.col("input_ordinal").alias("removed_input_ordinal"),
        pl.col("survivor_input_ordinal"),
    )
    reconstructed = DuplicateLineageEvidence(
        retained_ordinals=re_retained,
        removed_to_survivor=re_removed,
        estimated_bytes=int(re_retained.estimated_size() + re_removed.estimated_size()),
        is_inline=False,
    )
    verify_duplicate_lineage_evidence(input_frame, output_frame, lineage_contract, reconstructed)
    sha256_hex, verified_size = _sha256_and_size(lineage_parquet_path)
    if verified_size != byte_size:
        raise DataIntegrityError("Sidecar lineage file size shifted during verification.")
    return verified_size, sha256_hex


def _classify_cast_column_failures(
    frame: pl.DataFrame,
    *,
    col_pos: int,
    params: CastColumnParameters,
) -> tuple[int, int, int, dict[str, int]]:
    """Count nulls, convertible rows, and per-reason rejected rows using domain validators."""
    series = frame.to_series(col_pos)
    null_rows = int(series.null_count())
    total_rows = frame.height
    non_null_rows = total_rows - null_rows
    if non_null_rows == 0:
        return null_rows, 0, 0, {}

    counts_df = frame.select(pl.nth(col_pos).alias("_v")).drop_nulls().group_by("_v").len()
    reason_counts: dict[str, int] = {}
    convertible_rows = 0
    rejected_rows = 0

    for raw_val, count_raw in counts_df.iter_rows():
        cnt = int(count_raw)
        val_str = raw_val if isinstance(raw_val, str) else str(raw_val)
        if params.target_type == CastTargetType.INT64:
            reason = validate_int64_literal(
                val_str,
                allow_plus_sign=params.allow_plus_sign,
                allow_negative_zero=params.allow_negative_zero,
            )
        elif params.target_type == CastTargetType.DECIMAL:
            assert params.precision is not None and params.scale is not None
            reason = validate_decimal_literal(
                val_str, precision=params.precision, scale=params.scale
            )
        elif params.target_type == CastTargetType.BOOLEAN:
            reason = validate_boolean_literal(
                val_str,
                true_tokens=frozenset(params.true_tokens or ()),
                false_tokens=frozenset(params.false_tokens or ()),
            )
        else:
            assert params.date_format is not None
            reason = validate_date_literal(val_str, date_format=params.date_format)

        if reason is None:
            convertible_rows += cnt
        else:
            rejected_rows += cnt
            rkey = reason.value
            reason_counts[rkey] = reason_counts.get(rkey, 0) + cnt

    return null_rows, convertible_rows, rejected_rows, dict(sorted(reason_counts.items()))


def simulate_transformation_impact(
    frame: pl.DataFrame,
    *,
    input_schema: TransformationSchema,
    configuration: TransformationConfiguration,
    input_identity: TransformationInputIdentity,
    max_rows: int = DEFAULT_MAX_ROWS,
    max_columns: int = DEFAULT_MAX_COLUMNS,
    max_cells: int = DEFAULT_MAX_CELLS,
    max_decoded_utf8_bytes: int = DEFAULT_MAX_DECODED_UTF8_BYTES,
    max_inline_lineage_rows: int = DEFAULT_MAX_INLINE_LINEAGE_ROWS,
    max_lineage_bytes: int = DEFAULT_MAX_LINEAGE_BYTES,
) -> tuple[
    TransformationImpactSummary,
    TransformationSchema,
    str,
    tuple[str, ...],
    tuple[str, ...],
]:
    """Simulate one Part 3.3 transformation read-only using authoritative Polars logic."""
    if not isinstance(frame, pl.DataFrame):
        raise InvalidInputError("frame must be an eager Polars DataFrame.")
    if not isinstance(input_schema, TransformationSchema):
        raise InvalidInputError("input_schema must be a validated TransformationSchema.")
    if not isinstance(configuration, TransformationConfiguration):
        raise InvalidInputError("configuration must be a validated TransformationConfiguration.")
    if not isinstance(input_identity, TransformationInputIdentity):
        raise InvalidInputError("input_identity must be a validated TransformationInputIdentity.")

    binding = TransformationAuthorizationBinding.create(
        input_identity=input_identity,
        configuration=configuration,
        explicit_confirmation=True,
    )
    warnings: list[str] = []
    limitations: list[str] = [
        "Read-only simulation only: no derived artifacts were created, no execution record was "
        "written, and no manual authorization token was issued or consumed."
    ]
    predicted_schema = validate_and_predict_output_schema(configuration, input_schema)
    exec_identity = TransformationExecutionIdentity.for_input_and_config(
        input_identity=input_identity,
        configuration=configuration,
    ).fingerprint()

    try:
        tx_res = execute_transformation(
            frame,
            input_schema=input_schema,
            configuration=configuration,
            input_identity=input_identity,
            authorization_binding=binding,
            max_rows=max_rows,
            max_columns=max_columns,
            max_cells=max_cells,
            max_decoded_utf8_bytes=max_decoded_utf8_bytes,
            max_inline_lineage_rows=max_inline_lineage_rows,
            max_lineage_bytes=max_lineage_bytes,
        )
    except DataIntegrityError as exc:
        if configuration.operation != TransformationOperationId.CAST_COLUMN or not isinstance(
            exc.context, dict
        ):
            raise
        reason_raw = exc.context.get("reason")
        if reason_raw not in frozenset(r.value for r in TransformationFailureReason):
            raise

        params = configuration.parameters
        assert isinstance(params, CastColumnParameters)
        target_col = input_schema.column_by_name(params.column)
        assert target_col is not None
        null_rows, convertible_rows, rejected_rows, reason_counts = _classify_cast_column_failures(
            frame,
            col_pos=target_col.position,
            params=params,
        )
        expected_failures = exc.context.get("failure_count")
        if rejected_rows < 1 or (
            isinstance(expected_failures, int) and rejected_rows != expected_failures
        ):
            raise DataIntegrityError(
                "Preview failure classification disagreed with strict transformation validator."
            ) from exc

        warnings.append(
            f"All-or-nothing cast_column to {params.target_type.value} would fail on "
            f"{rejected_rows} of {frame.height} rows; execution is blocked without normalization."
        )
        limitations.append(
            "Strict cast execution rejects partial conversions and produces zero persisted output "
            "rows on failure."
        )
        summary = TransformationImpactSummary(
            status=TransformationImpactStatus.BLOCKED_CONVERSION_FAILURE,
            operation=configuration.operation,
            will_succeed_execution=False,
            preview_completed=True,
            input_row_count=frame.height,
            expected_output_row_count=None,
            removed_row_count=0,
            affected_row_count=rejected_rows + convertible_rows,
            changed_row_count=0,
            unchanged_row_count=frame.height,
            rejected_row_count=rejected_rows,
            convertible_row_count=convertible_rows,
            null_row_count=null_rows,
            changed_cell_count=0,
            changed_column_count=0,
            failure_reason_counts=reason_counts,
        )
        return (
            summary,
            predicted_schema,
            exec_identity,
            tuple(warnings),
            tuple(limitations),
        )

    disp = tx_res.disposition_summary
    n_in = disp.input_row_count
    n_out = disp.output_row_count
    n_rem = disp.removed_row_count
    null_rows_out: int | None = None
    convertible_out = 0

    if configuration.operation == TransformationOperationId.RENAME_COLUMNS:
        affected = 0
        changed_rows = 0
        unchanged = n_in
        changed_cells = 0
        if (disp.changed_column_count or 0) == 0:
            warnings.append("No column names differ from the canonical input schema.")
    elif configuration.operation == TransformationOperationId.REMOVE_EXACT_DUPLICATES:
        affected = n_rem
        changed_rows = 0
        unchanged = disp.retained_row_count
        changed_cells = 0
        if n_rem == 0:
            warnings.append(
                "Zero exact duplicate rows were detected; output matches input row count."
            )
        limitations.append(
            "Deduplication removes only identical full rows preserving the first occurrence; "
            "same-key records with conflicting field values remain preserved."
        )
    elif configuration.operation == TransformationOperationId.CAST_COLUMN:
        params = configuration.parameters
        assert isinstance(params, CastColumnParameters)
        target_col = input_schema.column_by_name(params.column)
        assert target_col is not None
        null_rows_out = int(frame.to_series(target_col.position).null_count())
        converted = int(disp.changed_cell_count or 0)
        affected = converted
        changed_rows = converted
        unchanged = n_in - converted
        convertible_out = converted
        changed_cells = converted
        if params.target_type == CastTargetType.BOOLEAN:
            limitations.append(
                "Boolean conversion matched exact configured true_tokens/false_tokens literals."
            )
        elif params.target_type == CastTargetType.DATE and params.date_format in {
            ExplicitDateFormat.DMY_SLASH,
            ExplicitDateFormat.MDY_SLASH,
        }:
            warnings.append(
                f"Slash-date parsing used explicit '{params.date_format.value}'; verify incoming "
                "date order remains consistent across future snapshots."
            )
    else:
        changed_rows = int(disp.affected_row_count or 0)
        affected = changed_rows
        unchanged = n_in - changed_rows
        changed_cells = int(disp.changed_cell_count or 0)
        if changed_rows == 0:
            warnings.append("No cells matched the transformation criteria; output is unchanged.")

    if n_in == 0:
        warnings.append("Input materialization contains 0 rows.")

    summary = TransformationImpactSummary(
        status=TransformationImpactStatus.EXECUTABLE_VERIFIED,
        operation=configuration.operation,
        will_succeed_execution=True,
        preview_completed=True,
        input_row_count=n_in,
        expected_output_row_count=n_out,
        removed_row_count=n_rem,
        affected_row_count=affected,
        changed_row_count=changed_rows,
        unchanged_row_count=unchanged,
        rejected_row_count=0,
        convertible_row_count=convertible_out,
        null_row_count=null_rows_out,
        changed_cell_count=changed_cells,
        changed_column_count=disp.changed_column_count,
        failure_reason_counts={},
    )
    return (
        summary,
        tx_res.output_schema,
        tx_res.execution_identity.fingerprint(),
        tuple(warnings),
        tuple(limitations),
    )


def read_verified_sidecar_lineage_page(
    lineage_parquet_path: Path,
    *,
    offset: int,
    limit: int,
    role_filter: str | None = None,
) -> tuple[int, int, list[dict[str, object]]]:
    """Read bounded sorted slice from an already Level-2 verified sidecar lineage Parquet."""
    lf = pl.scan_parquet(lineage_parquet_path)
    unfiltered_total = int(lf.select(pl.len()).collect().item())
    filtered = lf.filter(pl.col("role") == role_filter) if role_filter is not None else lf
    total_count = int(filtered.select(pl.len()).collect().item())
    page_df = filtered.sort("input_ordinal").slice(offset, limit).collect()
    items: list[dict[str, object]] = [
        {
            "input_ordinal": int(inp),
            "role": str(role),
            "survivor_input_ordinal": int(surv),
        }
        for inp, role, surv in page_df.iter_rows()
    ]
    return unfiltered_total, total_count, items
