"""Internal Polars execution engine for Part 3.3.2 safe column and value operations."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

import polars as pl

from lighthouse_engine.domain.profiling import FIXED_WHITESPACE_CHARACTERS
from lighthouse_engine.domain.transformations import (
    NormalizeMissingValuesParameters,
    RenameColumnsParameters,
    ReplaceValuesParameters,
    TransformationAuthorizationBinding,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationDispositionSummary,
    TransformationExecutionIdentity,
    TransformationInputIdentity,
    TransformationLineageContract,
    TransformationLogicalType,
    TransformationOperationId,
    TransformationSchema,
    TrimWhitespaceMode,
    TrimWhitespaceParameters,
    validate_and_predict_output_schema,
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

_PART_332_SUPPORTED_OPERATIONS = frozenset(
    {
        TransformationOperationId.RENAME_COLUMNS,
        TransformationOperationId.TRIM_WHITESPACE,
        TransformationOperationId.REPLACE_VALUES,
        TransformationOperationId.NORMALIZE_MISSING_VALUES,
    }
)


@dataclass(frozen=True, slots=True)
class TransformationExecutionResult:
    """Cohesive output of one standalone Part 3.3.2 internal transformation."""

    transformed_frame: pl.DataFrame
    output_schema: TransformationSchema
    disposition_summary: TransformationDispositionSummary
    lineage_contract: TransformationLineageContract
    execution_identity: TransformationExecutionIdentity
    # Domain binding checks in-memory identity consistency; signed auth & L2 I/O are Part 3.3.4.
    trust_boundary: str = "in_memory_identity_consistency_only"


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
) -> TransformationExecutionResult:
    """Execute one approved Part 3.3.2 operation deterministically on an in-memory DataFrame."""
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

    if configuration.operation not in _PART_332_SUPPORTED_OPERATIONS:
        raise UnsupportedOperationError(
            "Transformation operation is not implemented in Part 3.3.2 executor.",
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

    predicted_schema = validate_and_predict_output_schema(configuration, input_schema)
    execution_identity = TransformationExecutionIdentity.for_input_and_config(
        input_identity=input_identity,
        configuration=configuration,
    )

    params = configuration.parameters
    selected_positions: list[int] = []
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

    lineage = TransformationLineageContract(
        parent_artifact_id=input_identity.input_artifact_id,
        parent_row_count=frame.height,
        retained_row_count=frame.height,
        removed_row_count=0,
        lineage_strategy="identity_ordinal_preserving",
    )

    return TransformationExecutionResult(
        transformed_frame=out_frame,
        output_schema=predicted_schema,
        disposition_summary=disposition,
        lineage_contract=lineage,
        execution_identity=execution_identity,
    )
