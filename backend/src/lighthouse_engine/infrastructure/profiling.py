"""Read-only full-dataset structural profiling for canonical nullable-String Parquet inputs."""

from __future__ import annotations

import json
import os
from pathlib import Path

import polars as pl

from lighthouse_engine.config import StructuralProfilingPolicy
from lighthouse_engine.domain.connectors import CANONICAL_REPRESENTATION_VERSION, CanonicalSchema
from lighthouse_engine.domain.profiling import (
    PROFILING_ALGORITHM_VERSION,
    PROFILING_PROFILE_VERSION,
    ColumnStructuralProfile,
    DatasetStructuralSummary,
    ProfilingComputationStatus,
    ProfilingCoverage,
    ProfilingCoverageMode,
    StructuralProfileResult,
    StructuralProfilingConfiguration,
    calculate_ratio,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    InvalidInputError,
    ProfilingResourceLimitError,
)


def _safe_aggregate_counts(series: object) -> int:
    if isinstance(series, bool) or not isinstance(series, int) or series < 0:
        raise DataIntegrityError("Structural profiling returned an invalid aggregate count.")
    return series


def profile_canonical_structural(
    parquet_path: Path,
    *,
    expected_schema: CanonicalSchema,
    expected_row_count: int | None,
    configuration: StructuralProfilingConfiguration | None = None,
    policy: StructuralProfilingPolicy | None = None,
) -> StructuralProfileResult:
    """Compute complete structural aggregates from one canonical Parquet scan."""
    if not isinstance(parquet_path, Path):
        raise InvalidInputError("Profiling Parquet input must be a Path.")
    if parquet_path.is_symlink() or not parquet_path.is_file():
        raise DataIntegrityError("Canonical profiling input is missing or unsafe.")

    config = configuration or StructuralProfilingConfiguration.default()
    resource_policy = policy or StructuralProfilingPolicy()
    if len(config.potential_missing_markers) > resource_policy.max_marker_entries:
        raise ProfilingResourceLimitError(
            "Potential missing-marker entries exceed the configured limit.",
            context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
        )
    if any(
        len(marker.encode("utf-8")) > resource_policy.max_marker_utf8_bytes
        for marker in config.potential_missing_markers
    ):
        raise ProfilingResourceLimitError(
            "Potential missing-marker length exceeds the configured limit.",
            context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
        )
    os.environ["POLARS_MAX_THREADS"] = str(resource_policy.polars_max_threads)
    os.environ["RAYON_NUM_THREADS"] = str(resource_policy.polars_max_threads)

    if expected_schema.canonical_version != CANONICAL_REPRESENTATION_VERSION:
        raise DataIntegrityError("Unsupported canonical schema format version.")
    if expected_schema.nullability_policy != "all_nullable_string":
        raise DataIntegrityError("Canonical profiling requires the all-nullable-String policy.")

    column_names = tuple(column.name for column in expected_schema.columns)
    if not column_names:
        raise DataIntegrityError("Canonical profiling input has no columns.")
    if len(column_names) != len(set(column_names)):
        raise DataIntegrityError("Canonical profiling input has duplicate column names.")
    for ordinal, column in enumerate(expected_schema.columns):
        if column.position != ordinal:
            raise DataIntegrityError("Canonical schema column positions are not ordered.")
        if column.dtype != "String":
            raise DataIntegrityError("Canonical profiling only supports nullable String columns.")

    try:
        file_size = parquet_path.stat().st_size
    except OSError as exc:
        raise DataIntegrityError("Canonical profiling input size could not be verified.") from exc
    if file_size > resource_policy.max_parquet_bytes:
        raise ProfilingResourceLimitError(
            "Canonical profiling input exceeds the configured Parquet byte limit.",
            context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
        )

    if len(column_names) > resource_policy.max_columns:
        raise ProfilingResourceLimitError(
            "Canonical profiling input exceeds the configured column limit.",
            context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
        )

    try:
        physical_schema = pl.read_parquet_schema(parquet_path)
    except Exception as exc:
        raise DataIntegrityError("Canonical profiling input is not valid Parquet.") from exc

    physical_names = list(physical_schema.keys())
    if physical_names != list(column_names):
        raise DataIntegrityError("Physical Parquet columns disagree with the canonical schema.")
    for dtype in physical_schema.values():
        if dtype != pl.String():
            raise DataIntegrityError("Physical Parquet column is not nullable String.")

    if expected_row_count is not None:
        if isinstance(expected_row_count, bool) or expected_row_count < 0:
            raise InvalidInputError("Expected row count must be non-negative.")

    expressions: list[pl.Expr] = [pl.len().alias("__lh_profile_row_count")]
    aliases: list[tuple[str, str, str, str, str]] = []
    markers = [marker.lower() for marker in config.potential_missing_markers]

    for ordinal, column_name in enumerate(column_names):
        null_alias = f"__lh_profile_{ordinal}_null"
        empty_alias = f"__lh_profile_{ordinal}_empty"
        whitespace_alias = f"__lh_profile_{ordinal}_whitespace"
        non_blank_alias = f"__lh_profile_{ordinal}_non_blank"
        marker_alias = f"__lh_profile_{ordinal}_marker"
        aliases.append((column_name, null_alias, empty_alias, whitespace_alias, non_blank_alias))

        physical = pl.nth(ordinal)
        expressions.extend(
            [
                physical.is_null().cast(pl.UInt64).sum().alias(null_alias),
                (physical.is_not_null() & physical.eq(pl.lit("")))
                .cast(pl.UInt64)
                .sum()
                .alias(empty_alias),
                (
                    physical.is_not_null()
                    & physical.str.len_chars().gt(0)
                    & physical.str.strip_chars().str.len_chars().eq(0)
                )
                .fill_null(False)
                .cast(pl.UInt64)
                .sum()
                .alias(whitespace_alias),
                (
                    physical.is_not_null()
                    & physical.str.len_chars().gt(0)
                    & physical.str.strip_chars().str.len_chars().gt(0)
                )
                .fill_null(False)
                .cast(pl.UInt64)
                .sum()
                .alias(non_blank_alias),
                (
                    physical.is_not_null()
                    & physical.str.len_chars().gt(0)
                    & physical.str.strip_chars().str.len_chars().gt(0)
                    & physical.str.strip_chars().str.to_lowercase().is_in(markers)
                )
                .fill_null(False)
                .cast(pl.UInt64)
                .sum()
                .alias(marker_alias),
            ]
        )

    try:
        aggregate = pl.scan_parquet(parquet_path).select(expressions).collect()
    except Exception as exc:
        raise DataIntegrityError("Structural profiling computation failed.") from exc

    named = aggregate.row(0, named=True)
    actual_rows = _safe_aggregate_counts(named["__lh_profile_row_count"])
    if expected_row_count is not None and actual_rows != expected_row_count:
        raise DataIntegrityError("Physical Parquet row count disagrees with expected metadata.")
    if actual_rows > resource_policy.max_rows:
        raise ProfilingResourceLimitError(
            "Canonical profiling input exceeds the configured row limit.",
            context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
        )
    actual_cells = actual_rows * len(column_names)
    if actual_cells > resource_policy.max_cells:
        raise ProfilingResourceLimitError(
            "Canonical profiling input exceeds the configured cell limit.",
            context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
        )

    column_profiles: list[ColumnStructuralProfile] = []
    total_null = 0
    total_empty = 0
    total_whitespace = 0
    total_non_blank = 0
    total_markers = 0

    for ordinal, (
        column_name,
        null_alias,
        empty_alias,
        whitespace_alias,
        non_blank_alias,
    ) in enumerate(aliases):
        marker_alias = f"__lh_profile_{ordinal}_marker"
        null_count = _safe_aggregate_counts(named[null_alias])
        empty_count = _safe_aggregate_counts(named[empty_alias])
        whitespace_count = _safe_aggregate_counts(named[whitespace_alias])
        non_blank_count = _safe_aggregate_counts(named[non_blank_alias])
        marker_count = _safe_aggregate_counts(named[marker_alias])

        if null_count + empty_count + whitespace_count + non_blank_count != actual_rows:
            raise DataIntegrityError("Per-column structural category counts are inconsistent.")
        if marker_count > non_blank_count:
            raise DataIntegrityError("Potential missing markers exceed non-blank values.")

        column_profiles.append(
            ColumnStructuralProfile(
                ordinal=ordinal,
                column_name=column_name,
                physical_type="String",
                total_rows=actual_rows,
                null_count=null_count,
                empty_string_count=empty_count,
                whitespace_only_count=whitespace_count,
                non_blank_count=non_blank_count,
                potential_missing_marker_count=marker_count,
                non_null_ratio=calculate_ratio(actual_rows - null_count, actual_rows),
                structural_completeness_ratio=calculate_ratio(non_blank_count, actual_rows),
                potential_missing_marker_ratio=calculate_ratio(marker_count, actual_rows),
                computation_status=ProfilingComputationStatus.SUCCEEDED,
            )
        )
        total_null += null_count
        total_empty += empty_count
        total_whitespace += whitespace_count
        total_non_blank += non_blank_count
        total_markers += marker_count

    dataset = DatasetStructuralSummary(
        total_rows=actual_rows,
        total_columns=len(column_names),
        total_cells=actual_cells,
        canonical_schema_version=CANONICAL_REPRESENTATION_VERSION,
        column_order=column_names,
        total_null_count=total_null,
        total_empty_string_count=total_empty,
        total_whitespace_only_count=total_whitespace,
        total_non_blank_count=total_non_blank,
        total_potential_missing_marker_count=total_markers,
        non_null_ratio=calculate_ratio(actual_cells - total_null, actual_cells),
        structural_completeness_ratio=calculate_ratio(total_non_blank, actual_cells),
        potential_missing_marker_ratio=calculate_ratio(total_markers, actual_cells),
    )

    coverage = ProfilingCoverage(
        requested_coverage=ProfilingCoverageMode.FULL,
        expected_row_count=expected_row_count,
        actual_rows_examined=actual_rows,
        actual_columns_examined=len(column_names),
        full_dataset_coverage=True,
        limitations=(),
    )
    result = StructuralProfileResult(
        profile_schema_version=PROFILING_PROFILE_VERSION,
        algorithm_version=PROFILING_ALGORITHM_VERSION,
        configuration_fingerprint=config.fingerprint(),
        coverage=coverage,
        dataset=dataset,
        columns=tuple(column_profiles),
        diagnostics=(),
        limitations=(),
    )

    serialized = json.dumps(
        result.to_canonical_dict(),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")
    if len(serialized) > resource_policy.max_serialized_result_bytes:
        raise ProfilingResourceLimitError(
            "Structural profile serialization exceeds the configured result byte limit.",
            context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
        )
    if len(result.diagnostics) > resource_policy.max_diagnostics:
        raise DataIntegrityError("Structural profile diagnostics exceed the configured limit.")
    return result
