# ruff: noqa: E501
"""Read-only full-dataset structural profiling for canonical nullable-String Parquet inputs."""

from __future__ import annotations

import json
import os
import re
from collections import Counter
from datetime import date
from pathlib import Path
from typing import Literal

import polars as pl

from lighthouse_engine.config import StructuralProfilingPolicy
from lighthouse_engine.domain.connectors import CANONICAL_REPRESENTATION_VERSION, CanonicalSchema
from lighthouse_engine.domain.profiling import (
    BOOLEAN_VOCABULARY_VERSION,
    CARDINALITY_SCOPE_VERSION,
    CHARACTER_LENGTH_BUCKET_VERSION,
    DATE_FORMAT_VERSION,
    DEFAULT_WHITESPACE_POLICY,
    EXTENDED_PROFILING_PROFILE_VERSION,
    FIXED_WHITESPACE_CHARACTERS,
    FREQUENCY_BUCKET_VERSION,
    NUMERIC_GRAMMAR_VERSION,
    PROFILING_ALGORITHM_VERSION,
    PROFILING_PROFILE_VERSION,
    SEMANTIC_PROFILING_ALGORITHM_VERSION,
    BooleanCandidateProfile,
    CardinalityProfile,
    ColumnSemanticProfile,
    ColumnStructuralProfile,
    DatasetDuplicateSummary,
    DatasetStructuralSummary,
    DateCandidateProfile,
    ExtendedProfileResult,
    FrequencyBucket,
    NumericRepresentationProfile,
    ProfilingComputationStatus,
    ProfilingCoverage,
    ProfilingCoverageMode,
    SemanticProfilingConfiguration,
    StringLengthStatistics,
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
                    & physical.str.strip_chars(FIXED_WHITESPACE_CHARACTERS).str.len_chars().eq(0)
                )
                .fill_null(False)
                .cast(pl.UInt64)
                .sum()
                .alias(whitespace_alias),
                (
                    physical.is_not_null()
                    & physical.str.len_chars().gt(0)
                    & physical.str.strip_chars(FIXED_WHITESPACE_CHARACTERS).str.len_chars().gt(0)
                )
                .fill_null(False)
                .cast(pl.UInt64)
                .sum()
                .alias(non_blank_alias),
                (
                    physical.is_not_null()
                    & physical.str.len_chars().gt(0)
                    & physical.str.strip_chars(FIXED_WHITESPACE_CHARACTERS).str.len_chars().gt(0)
                    & physical.str.strip_chars(FIXED_WHITESPACE_CHARACTERS)
                    .str.to_lowercase()
                    .is_in(markers)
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


_FIXED_WHITESPACE_CODEPOINTS = frozenset(
    {
        *range(0x09, 0x0E),
        0x20,
        0x85,
        0xA0,
        0x1680,
        *range(0x2000, 0x200B),
        0x2028,
        0x2029,
        0x202F,
        0x205F,
        0x3000,
    }
)
_INTEGER_RE = re.compile(r"[+-]?[0-9]+\Z", re.ASCII)
_FIXED_RE = re.compile(r"[+-]?(?:[0-9]+\.[0-9]*|\.[0-9]+)\Z", re.ASCII)
_SCIENTIFIC_RE = re.compile(
    r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)[eE][+-]?[0-9]+\Z",
    re.ASCII,
)
_ISO_DATE_RE = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})\Z", re.ASCII)
_SLASH_DATE_RE = re.compile(r"([0-9]{2})/([0-9]{2})/([0-9]{4})\Z", re.ASCII)
_INT64_MIN = -(2**63)
_INT64_MAX = (2**63) - 1
_BINARY64_EXACT_UPPER = 2**53


def _fixed_observational_strip(value: str) -> str:
    start = 0
    end = len(value)
    while start < end and ord(value[start]) in _FIXED_WHITESPACE_CODEPOINTS:
        start += 1
    while end > start and ord(value[end - 1]) in _FIXED_WHITESPACE_CODEPOINTS:
        end -= 1
    return value[start:end]


def _ascii_lower(value: str) -> str:
    return "".join(chr(ord(ch) + 32) if "A" <= ch <= "Z" else ch for ch in value)


def _is_marker(value: str, markers: tuple[str, ...]) -> bool:
    stripped = _fixed_observational_strip(value)
    if not stripped:
        return False
    return _ascii_lower(stripped) in {_ascii_lower(marker) for marker in markers}


def _calendar_date(year: int, month: int, day: int) -> date | None:
    if not 1 <= year <= 9999:
        return None
    try:
        return date(year, month, day)
    except ValueError:
        return None


def _cardinality(values: list[str | None]) -> CardinalityProfile:
    n = len(values)
    counts = Counter(values)
    distinct = len(counts)
    singleton = sum(group_count == 1 for group_count in counts.values())
    repeated_groups = distinct - singleton
    values_in_repeated_groups = n - singleton
    excess = n - distinct
    scope: Literal["all_canonical_cells", "semantic_eligible"] = "all_canonical_cells"
    return CardinalityProfile(
        scope=scope,
        included_value_count=n,
        distinct_value_count=distinct,
        singleton_value_count=singleton,
        repeated_group_count=repeated_groups,
        values_in_repeated_groups=values_in_repeated_groups,
        excess_repeated_values=excess,
        distinctness_ratio=calculate_ratio(distinct, n),
        singleton_ratio=calculate_ratio(singleton, n),
    )


def _frequency_buckets(counter: Counter[str]) -> tuple[FrequencyBucket, ...]:
    buckets = (
        ("once", lambda count: count == 1),
        ("twice", lambda count: count == 2),
        ("three_to_five", lambda count: 3 <= count <= 5),
        ("six_to_ten", lambda count: 6 <= count <= 10),
        ("eleven_or_more", lambda count: count >= 11),
    )
    return tuple(
        FrequencyBucket(
            bucket=name,
            distinct_group_count=sum(predicate(group_count) for group_count in counter.values()),
            represented_value_count=sum(
                group_count for group_count in counter.values() if predicate(group_count)
            ),
        )
        for name, predicate in buckets
    )


def _length_buckets(lengths: list[int]) -> tuple[FrequencyBucket, ...]:
    buckets = (
        ("0", lambda length: length == 0),
        ("1", lambda length: length == 1),
        ("2-4", lambda length: 2 <= length <= 4),
        ("5-8", lambda length: 5 <= length <= 8),
        ("9-16", lambda length: 9 <= length <= 16),
        ("17-32", lambda length: 17 <= length <= 32),
        ("33-64", lambda length: 33 <= length <= 64),
        ("65+", lambda length: length >= 65),
    )
    return tuple(
        FrequencyBucket(
            bucket=name,
            distinct_group_count=sum(predicate(length) for length in lengths),
            represented_value_count=sum(predicate(length) for length in lengths),
        )
        for name, predicate in buckets
    )


def _classify_numeric(value: str) -> tuple[str | None, str]:
    trimmed = _fixed_observational_strip(value)
    if _SCIENTIFIC_RE.fullmatch(trimmed):
        return "scientific", trimmed
    if _FIXED_RE.fullmatch(trimmed):
        return "fixed", trimmed
    if _INTEGER_RE.fullmatch(trimmed):
        return "integer", trimmed
    return None, trimmed


def _exponent_exceeds_limit(exponent_text: str, limit: int) -> bool:
    negative = exponent_text.startswith("-")
    unsigned = exponent_text.lstrip("-+")
    unsigned = unsigned.lstrip("0") or "0"
    if negative:
        magnitude = unsigned
    else:
        magnitude = unsigned
    limit_text = str(limit)
    if len(magnitude) != len(limit_text):
        return len(magnitude) > len(limit_text)
    return magnitude > limit_text


def _semantic_cardinality(
    values: list[str],
) -> tuple[CardinalityProfile, tuple[FrequencyBucket, ...]]:
    counter = Counter(values)
    n = len(values)
    distinct = len(counter)
    singleton = sum(count == 1 for count in counter.values())
    result = CardinalityProfile(
        scope="semantic_eligible",
        included_value_count=n,
        distinct_value_count=distinct,
        singleton_value_count=singleton,
        repeated_group_count=distinct - singleton,
        values_in_repeated_groups=n - singleton,
        excess_repeated_values=n - distinct,
        distinctness_ratio=calculate_ratio(distinct, n),
        singleton_ratio=calculate_ratio(singleton, n),
    )
    return result, _frequency_buckets(counter)


def profile_canonical_extended(
    parquet_path: Path,
    *,
    expected_schema: CanonicalSchema,
    expected_row_count: int | None,
    configuration: SemanticProfilingConfiguration | None = None,
    policy: StructuralProfilingPolicy | None = None,
) -> ExtendedProfileResult:
    """Compute read-only semantic, cardinality, duplicate and length aggregates."""
    config = configuration or SemanticProfilingConfiguration()
    structural_config = StructuralProfilingConfiguration(
        config_version="structural_profiling_config_v1",
        coverage_mode=ProfilingCoverageMode.FULL,
        whitespace_policy=DEFAULT_WHITESPACE_POLICY,
        potential_missing_markers=config.potential_missing_markers,
    )
    structural = profile_canonical_structural(
        parquet_path,
        expected_schema=expected_schema,
        expected_row_count=expected_row_count,
        configuration=structural_config,
        policy=policy,
    )

    try:
        frame = pl.scan_parquet(parquet_path).collect()
    except Exception as exc:
        raise DataIntegrityError("Semantic profiling computation failed.") from exc

    markers = config.potential_missing_markers
    column_profiles: list[ColumnSemanticProfile] = []
    for ordinal, column_name in enumerate(tuple(column.name for column in expected_schema.columns)):
        stored_values = frame.select(pl.nth(ordinal)).to_series().to_list()
        all_values: list[str | None] = stored_values

        non_null_strings = [value for value in stored_values if value is not None]
        eligible = [
            value
            for value in non_null_strings
            if value != ""
            and _fixed_observational_strip(value) != ""
            and not _is_marker(value, markers)
        ]
        semantic_count = len(eligible)

        integer_count = 0
        fixed_count = 0
        scientific_count = 0
        leading_zero_count = 0
        unsigned_leading_zero_count = 0
        max_integer_width: int | None = None
        max_fractional: int | None = None
        max_coefficient: int | None = None
        int64_out = 0
        binary64_risk = 0
        exponent_limit_count = 0
        long_digit_count = 0

        true_count = 0
        false_count = 0
        iso_shape = 0
        valid_iso = 0
        invalid_iso = 0
        slash_shape = 0
        day_only = 0
        month_only = 0
        both_same = 0
        ambiguous = 0
        invalid_slash = 0

        for value in eligible:
            category, trimmed = _classify_numeric(value)
            if category == "integer":
                integer_count += 1
                digit_sequence = trimmed.lstrip("+-")
                width = len(digit_sequence)
                max_integer_width = (
                    width if max_integer_width is None else max(max_integer_width, width)
                )
                max_coefficient = width if max_coefficient is None else max(max_coefficient, width)
                if width > 1 and digit_sequence.startswith("0"):
                    leading_zero_count += 1
                    if not trimmed.startswith(("+", "-")):
                        unsigned_leading_zero_count += 1
                if width > 20:
                    long_digit_count += 1
                magnitude = int(digit_sequence)
                if trimmed.startswith("-"):
                    in_range = -magnitude >= _INT64_MIN
                else:
                    in_range = magnitude <= _INT64_MAX
                if not in_range:
                    int64_out += 1
                if magnitude > _BINARY64_EXACT_UPPER:
                    binary64_risk += 1
            elif category == "fixed":
                fixed_count += 1
                unsigned = trimmed.lstrip("+-")
                if "." in unsigned:
                    integer_part, fractional = unsigned.split(".", 1)
                else:
                    integer_part, fractional = unsigned, ""
                integer_width = len(integer_part) if integer_part else 0
                fractional_width = len(fractional)
                max_integer_width = (
                    integer_width
                    if max_integer_width is None
                    else max(max_integer_width, integer_width)
                )
                max_fractional = (
                    fractional_width
                    if max_fractional is None
                    else max(max_fractional, fractional_width)
                )
                coefficient_width = len(integer_part) + len(fractional)
                max_coefficient = (
                    coefficient_width
                    if max_coefficient is None
                    else max(max_coefficient, coefficient_width)
                )
            elif category == "scientific":
                scientific_count += 1
                mantissa = re.split(r"[eE]", trimmed, maxsplit=1)[0]
                unsigned = mantissa.lstrip("+-")
                if "." in unsigned:
                    integer_part, fractional = unsigned.split(".", 1)
                else:
                    integer_part, fractional = unsigned, ""
                coefficient_width = len(integer_part) + len(fractional)
                max_coefficient = (
                    coefficient_width
                    if max_coefficient is None
                    else max(max_coefficient, coefficient_width)
                )
                exponent_text = re.split(r"[eE]", trimmed, maxsplit=1)[1]
                if _exponent_exceeds_limit(
                    exponent_text,
                    config.max_scientific_exponent_analysis,
                ):
                    exponent_limit_count += 1

            ascii_lower = _ascii_lower(_fixed_observational_strip(value))
            if ascii_lower == "true":
                true_count += 1
            elif ascii_lower == "false":
                false_count += 1

            iso_match = _ISO_DATE_RE.fullmatch(_fixed_observational_strip(value))
            if iso_match:
                iso_shape += 1
                parsed = _calendar_date(
                    int(iso_match.group(1)),
                    int(iso_match.group(2)),
                    int(iso_match.group(3)),
                )
                if parsed is not None:
                    valid_iso += 1
                else:
                    invalid_iso += 1

            slash_match = _SLASH_DATE_RE.fullmatch(_fixed_observational_strip(value))
            if slash_match:
                slash_shape += 1
                first, second, year = (
                    int(slash_match.group(1)),
                    int(slash_match.group(2)),
                    int(slash_match.group(3)),
                )
                day_first = _calendar_date(year, second, first)
                month_first = _calendar_date(year, first, second)
                if day_first is not None and month_first is None:
                    day_only += 1
                elif day_first is None and month_first is not None:
                    month_only += 1
                elif day_first is not None and month_first is not None:
                    if day_first == month_first:
                        both_same += 1
                    else:
                        ambiguous += 1
                else:
                    invalid_slash += 1

        supported_numeric = integer_count + fixed_count + scientific_count
        long_digit_count = sum(
            len(_fixed_observational_strip(value).lstrip("+-")) > 20
            for value in eligible
            if _INTEGER_RE.fullmatch(_fixed_observational_strip(value))
        )
        numeric = NumericRepresentationProfile(
            semantic_eligible_count=semantic_count,
            integer_candidate_count=integer_count,
            fixed_point_candidate_count=fixed_count,
            scientific_candidate_count=scientific_count,
            supported_numeric_candidate_count=supported_numeric,
            leading_zero_integer_candidate_count=leading_zero_count,
            unsigned_leading_zero_candidate_count=unsigned_leading_zero_count,
            maximum_lexical_integer_digit_width=max_integer_width,
            long_digit_string_count=long_digit_count,
            maximum_fractional_digit_count=max_fractional,
            maximum_coefficient_digit_count=max_coefficient,
            signed_int64_out_of_range_count=int64_out,
            integer_above_binary64_exact_integer_range_count=binary64_risk,
            exponent_out_of_analysis_limit_count=exponent_limit_count,
            leading_zero_count=leading_zero_count,
            binary64_risk_count=binary64_risk,
        )
        boolean_count = true_count + false_count
        boolean = BooleanCandidateProfile(
            candidate_count=boolean_count,
            true_token_count=true_count,
            false_token_count=false_count,
            ratio=calculate_ratio(boolean_count, semantic_count),
        )
        dates = DateCandidateProfile(
            iso_date_shape_count=iso_shape,
            valid_iso_date_count=valid_iso,
            invalid_iso_date_like_count=invalid_iso,
            slash_date_shape_count=slash_shape,
            day_first_only_count=day_only,
            month_first_only_count=month_only,
            both_formats_same_date_count=both_same,
            ambiguous_date_count=ambiguous,
            invalid_slash_date_like_count=invalid_slash,
            total_supported_date_shape_count=iso_shape + slash_shape,
            total_calendar_valid_candidate_count=valid_iso
            + day_only
            + month_only
            + both_same
            + ambiguous,
            total_invalid_supported_date_like_count=invalid_iso + invalid_slash,
        )

        residual = 0
        for value in eligible:
            category, _ = _classify_numeric(value)
            ascii_lower = _ascii_lower(_fixed_observational_strip(value))
            iso_match = _ISO_DATE_RE.fullmatch(_fixed_observational_strip(value))
            slash_match = _SLASH_DATE_RE.fullmatch(_fixed_observational_strip(value))
            is_valid_iso = bool(
                iso_match
                and _calendar_date(
                    int(iso_match.group(1)),
                    int(iso_match.group(2)),
                    int(iso_match.group(3)),
                )
                is not None
            )
            is_valid_slash = False
            if slash_match:
                first, second, year = (
                    int(slash_match.group(1)),
                    int(slash_match.group(2)),
                    int(slash_match.group(3)),
                )
                is_valid_slash = (
                    _calendar_date(year, second, first) is not None
                    or _calendar_date(year, first, second) is not None
                )
            in_supported_category = (
                category is not None
                or ascii_lower in {"true", "false"}
                or is_valid_iso
                or is_valid_slash
            )
            if not in_supported_category:
                residual += 1

        all_cardinality = _cardinality(all_values)
        semantic_cardinality, frequency = _semantic_cardinality(eligible)

        char_lengths = [len(value) for value in non_null_strings]
        byte_lengths = [len(value.encode("utf-8")) for value in non_null_strings]
        length_count = len(non_null_strings)
        min_char: int | None
        max_char: int | None
        min_byte: int | None
        max_byte: int | None
        mean_char: float | None
        mean_byte: float | None
        if char_lengths:
            min_char = min(char_lengths)
            max_char = max(char_lengths)
            total_char = sum(char_lengths)
            mean_char = total_char / length_count
            min_byte = min(byte_lengths)
            max_byte = max(byte_lengths)
            total_byte = sum(byte_lengths)
            mean_byte = total_byte / length_count
        else:
            min_char = max_char = min_byte = max_byte = None
            total_char = 0
            mean_char = None
            total_byte = 0
            mean_byte = None
        length_buckets = _length_buckets(char_lengths)
        length_profile = StringLengthStatistics(
            included_non_null_count=length_count,
            minimum_character_length=min_char,
            maximum_character_length=max_char,
            total_character_length=total_char,
            mean_character_length=mean_char,
            minimum_utf8_byte_length=min_byte,
            maximum_utf8_byte_length=max_byte,
            total_utf8_byte_length=total_byte,
            mean_utf8_byte_length=mean_byte,
            character_length_buckets=length_buckets,
        )

        column_profiles.append(
            ColumnSemanticProfile(
                ordinal=ordinal,
                column_name=column_name,
                semantic_eligible_count=semantic_count,
                numeric=numeric,
                boolean=boolean,
                dates=dates,
                residual_unclassified_text_count=residual,
                cardinality_all_cells=all_cardinality,
                cardinality_semantic_eligible=semantic_cardinality,
                frequency_distribution=frequency,
                length_statistics=length_profile,
            )
        )

    try:
        duplicate_frame = pl.scan_parquet(parquet_path).select(pl.all()).collect()
        duplicate_group_counts = (
            duplicate_frame.group_by([pl.nth(i) for i in range(duplicate_frame.width)])
            .len()
            .get_column("len")
            .to_list()
        )
    except Exception as exc:
        raise DataIntegrityError("Exact duplicate-row grouping failed.") from exc

    total_rows = structural.dataset.total_rows
    distinct_rows = len(duplicate_group_counts)
    singleton_rows = sum(group_count == 1 for group_count in duplicate_group_counts)
    duplicate_summary = DatasetDuplicateSummary(
        total_rows=total_rows,
        distinct_rows=distinct_rows,
        singleton_rows=singleton_rows,
        duplicate_groups=distinct_rows - singleton_rows,
        rows_in_duplicate_groups=total_rows - singleton_rows,
        excess_duplicate_rows=total_rows - distinct_rows,
        distinct_row_ratio=calculate_ratio(distinct_rows, total_rows),
        singleton_row_ratio=calculate_ratio(singleton_rows, total_rows),
    )

    result = ExtendedProfileResult(
        profile_schema_version=EXTENDED_PROFILING_PROFILE_VERSION,
        algorithm_version=SEMANTIC_PROFILING_ALGORITHM_VERSION,
        structural_profile=structural,
        semantic_configuration_fingerprint=config.fingerprint(),
        shared_policy_versions=(
            DEFAULT_WHITESPACE_POLICY,
            NUMERIC_GRAMMAR_VERSION,
            BOOLEAN_VOCABULARY_VERSION,
            DATE_FORMAT_VERSION,
            CARDINALITY_SCOPE_VERSION,
            FREQUENCY_BUCKET_VERSION,
            CHARACTER_LENGTH_BUCKET_VERSION,
        ),
        columns=tuple(column_profiles),
        dataset_duplicates=duplicate_summary,
        populations=(
            "all_canonical_cells",
            "semantic_eligible",
            "non_null_strings",
            "all_canonical_rows",
        ),
        coverage=structural.coverage,
        diagnostics=(),
        limitations=(
            "Exact grouping memory is bounded by the configured canonical workload limits, "
            "but the runtime does not provide a universal hard memory guarantee.",
            "Scientific notation exponents beyond the configured analysis limit are counted "
            "without expanding the exponent or materializing a numeric value.",
        ),
    )

    serialized = json.dumps(
        result.to_canonical_dict(),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")
    effective_policy = policy or StructuralProfilingPolicy()
    if len(serialized) > effective_policy.max_serialized_result_bytes:
        raise ProfilingResourceLimitError(
            "Extended profile serialization exceeds the configured result byte limit.",
            context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
        )
    return result


# Compatibility aliases for internal callers.
profile_canonical_semantic = profile_canonical_extended
profile_canonical_semantic_statistical = profile_canonical_extended
