# ruff: noqa: E501
"""Typed contracts and deterministic configuration for structural data profiling."""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Literal

from lighthouse_engine.errors import DataIntegrityError, InvalidInputError

PROFILING_CONFIG_VERSION = "structural_profiling_config_v1"
PROFILING_PROFILE_VERSION = "structural_profile_v1"
PROFILING_ALGORITHM_VERSION = "polars_full_aggregate_v2"
PROFILING_COVERAGE_FULL = "full"
DEFAULT_POTENTIAL_MISSING_MARKERS = ("NA", "N/A", "NULL", "NONE", "NAN")
DEFAULT_WHITESPACE_POLICY = "unicode_white_space_v1"
FIXED_WHITESPACE_CHARACTERS = (
    "\u0009\u000a\u000b\u000c\u000d\u0020\u0085\u00a0"
    "\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006"
    "\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000"
)


class ProfilingCoverageMode(StrEnum):
    FULL = "full"


class ProfilingComputationStatus(StrEnum):
    SUCCEEDED = "succeeded"


def calculate_ratio(numerator: int, denominator: int) -> float | None:
    if denominator == 0:
        return None
    value = numerator / denominator
    if not math.isfinite(value) or not 0.0 <= value <= 1.0:
        raise DataIntegrityError("Profiling ratio is outside the finite [0, 1] interval.")
    return value


@dataclass(frozen=True, slots=True)
class StructuralProfilingConfiguration:
    """Immutable structural profiling policy and deterministic fingerprint input."""

    config_version: str
    coverage_mode: ProfilingCoverageMode
    whitespace_policy: str
    potential_missing_markers: tuple[str, ...]

    def __post_init__(self) -> None:
        if self.config_version != PROFILING_CONFIG_VERSION:
            raise InvalidInputError("Unsupported structural profiling configuration version.")
        if self.coverage_mode != ProfilingCoverageMode.FULL:
            raise InvalidInputError("Structural profiling supports full coverage only.")
        if self.whitespace_policy != DEFAULT_WHITESPACE_POLICY:
            raise InvalidInputError("Unsupported structural whitespace policy.")
        if not isinstance(self.potential_missing_markers, tuple):
            raise InvalidInputError("Potential missing markers must be an immutable tuple.")
        normalized: list[str] = []
        for marker in self.potential_missing_markers:
            if (
                not isinstance(marker, str)
                or not marker
                or marker != marker.strip()
                or any(ord(ch) > 127 for ch in marker)
                or len(marker.encode("utf-8")) > 64
            ):
                raise InvalidInputError(
                    "Potential missing markers must be non-empty ASCII values "
                    "without surrounding whitespace.",
                )
            normalized.append(marker.upper())
        if len(normalized) > 32:
            raise InvalidInputError("Potential missing marker entry limit exceeded.")
        if len(set(normalized)) != len(normalized):
            raise InvalidInputError("Potential missing markers must be unique.")
        object.__setattr__(self, "potential_missing_markers", tuple(sorted(normalized)))

    @classmethod
    def default(cls) -> StructuralProfilingConfiguration:
        return cls(
            config_version=PROFILING_CONFIG_VERSION,
            coverage_mode=ProfilingCoverageMode.FULL,
            whitespace_policy=DEFAULT_WHITESPACE_POLICY,
            potential_missing_markers=DEFAULT_POTENTIAL_MISSING_MARKERS,
        )

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "config_version": self.config_version,
            "coverage_mode": str(self.coverage_mode),
            "whitespace_policy": self.whitespace_policy,
            "potential_missing_markers": list(self.potential_missing_markers),
        }

    def fingerprint(self) -> str:
        payload = json.dumps(
            self.to_canonical_dict(),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        ).encode("utf-8")
        return hashlib.sha256(payload).hexdigest()


@dataclass(frozen=True, slots=True)
class ProfilingCoverage:
    requested_coverage: ProfilingCoverageMode
    expected_row_count: int | None
    actual_rows_examined: int
    actual_columns_examined: int
    full_dataset_coverage: bool
    limitations: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.requested_coverage != ProfilingCoverageMode.FULL:
            raise InvalidInputError("Only full profiling coverage is supported.")
        if isinstance(self.actual_rows_examined, bool) or self.actual_rows_examined < 0:
            raise InvalidInputError("Actual rows examined must be non-negative.")
        if isinstance(self.actual_columns_examined, bool) or self.actual_columns_examined < 0:
            raise InvalidInputError("Actual columns examined must be non-negative.")
        if not self.full_dataset_coverage:
            raise InvalidInputError("A successful profile must establish full dataset coverage.")
        if self.expected_row_count is not None:
            if (
                isinstance(self.expected_row_count, bool)
                or self.expected_row_count < 0
                or self.expected_row_count != self.actual_rows_examined
            ):
                raise DataIntegrityError(
                    "Profiling coverage row count disagrees with actual full coverage."
                )


@dataclass(frozen=True, slots=True)
class ColumnStructuralProfile:
    ordinal: int
    column_name: str
    physical_type: Literal["String"]
    total_rows: int
    null_count: int
    empty_string_count: int
    whitespace_only_count: int
    non_blank_count: int
    potential_missing_marker_count: int
    non_null_ratio: float | None
    structural_completeness_ratio: float | None
    potential_missing_marker_ratio: float | None
    computation_status: ProfilingComputationStatus

    def __post_init__(self) -> None:
        if isinstance(self.ordinal, bool) or self.ordinal < 0:
            raise DataIntegrityError("Column ordinal must be non-negative.")
        if not isinstance(self.column_name, str) or not self.column_name:
            raise DataIntegrityError("Column name must be a non-empty string.")
        if self.physical_type != "String":
            raise DataIntegrityError("Structural profiling only supports nullable String columns.")
        counts = (
            self.null_count,
            self.empty_string_count,
            self.whitespace_only_count,
            self.non_blank_count,
            self.potential_missing_marker_count,
        )
        if any(
            isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in counts
        ):
            raise DataIntegrityError("Structural profile counts must be non-negative integers.")
        if sum(counts[:4]) != self.total_rows:
            raise DataIntegrityError("Column structural category counts do not sum to total rows.")
        if self.potential_missing_marker_count > self.non_blank_count:
            raise DataIntegrityError("Potential missing markers exceed non-blank values.")
        for ratio in (
            self.non_null_ratio,
            self.structural_completeness_ratio,
            self.potential_missing_marker_ratio,
        ):
            if ratio is not None:
                if isinstance(ratio, bool) or not math.isfinite(ratio) or not 0.0 <= ratio <= 1.0:
                    raise DataIntegrityError("Column ratio is not a finite value in [0, 1].")
        if self.non_null_ratio != calculate_ratio(
            self.total_rows - self.null_count, self.total_rows
        ):
            raise DataIntegrityError("Column non-null ratio does not match authoritative counts.")
        if self.structural_completeness_ratio != calculate_ratio(
            self.non_blank_count, self.total_rows
        ):
            raise DataIntegrityError(
                "Column structural completeness ratio does not match authoritative counts."
            )
        if self.potential_missing_marker_ratio != calculate_ratio(
            self.potential_missing_marker_count, self.total_rows
        ):
            raise DataIntegrityError(
                "Column missing-marker ratio does not match authoritative counts."
            )


@dataclass(frozen=True, slots=True)
class DatasetStructuralSummary:
    total_rows: int
    total_columns: int
    total_cells: int
    canonical_schema_version: str
    column_order: tuple[str, ...]
    total_null_count: int
    total_empty_string_count: int
    total_whitespace_only_count: int
    total_non_blank_count: int
    total_potential_missing_marker_count: int
    non_null_ratio: float | None
    structural_completeness_ratio: float | None
    potential_missing_marker_ratio: float | None

    def __post_init__(self) -> None:
        integer_values = (
            self.total_rows,
            self.total_columns,
            self.total_cells,
            self.total_null_count,
            self.total_empty_string_count,
            self.total_whitespace_only_count,
            self.total_non_blank_count,
            self.total_potential_missing_marker_count,
        )
        if any(
            isinstance(value, bool) or not isinstance(value, int) or value < 0
            for value in integer_values
        ):
            raise DataIntegrityError("Dataset structural counts must be non-negative integers.")
        if self.total_cells != self.total_rows * self.total_columns:
            raise DataIntegrityError(
                "Dataset cell count disagrees with rows multiplied by columns."
            )
        if (
            sum(
                (
                    self.total_null_count,
                    self.total_empty_string_count,
                    self.total_whitespace_only_count,
                    self.total_non_blank_count,
                )
            )
            != self.total_cells
        ):
            raise DataIntegrityError("Dataset aggregate structural categories do not sum to cells.")
        if self.total_potential_missing_marker_count > self.total_non_blank_count:
            raise DataIntegrityError("Dataset missing markers exceed non-blank values.")
        if self.non_null_ratio != calculate_ratio(
            self.total_cells - self.total_null_count,
            self.total_cells,
        ):
            raise DataIntegrityError("Dataset non-null ratio does not match authoritative counts.")
        if self.structural_completeness_ratio != calculate_ratio(
            self.total_non_blank_count,
            self.total_cells,
        ):
            raise DataIntegrityError(
                "Dataset structural completeness ratio does not match authoritative counts."
            )
        if self.potential_missing_marker_ratio != calculate_ratio(
            self.total_potential_missing_marker_count,
            self.total_cells,
        ):
            raise DataIntegrityError(
                "Dataset missing-marker ratio does not match authoritative counts."
            )


@dataclass(frozen=True, slots=True)
class ProfilingDiagnostic:
    code: str
    message: str

    def __post_init__(self) -> None:
        if not self.code or not self.message:
            raise InvalidInputError("Profiling diagnostics require code and message.")


@dataclass(frozen=True, slots=True)
class StructuralProfileResult:
    profile_schema_version: str
    algorithm_version: str
    configuration_fingerprint: str
    coverage: ProfilingCoverage
    dataset: DatasetStructuralSummary
    columns: tuple[ColumnStructuralProfile, ...]
    diagnostics: tuple[ProfilingDiagnostic, ...]
    limitations: tuple[str, ...]

    def __post_init__(self) -> None:
        if self.profile_schema_version != PROFILING_PROFILE_VERSION:
            raise DataIntegrityError("Unsupported structural profile schema version.")
        if self.algorithm_version != PROFILING_ALGORITHM_VERSION:
            raise DataIntegrityError("Unsupported structural profiling algorithm version.")
        if len(self.configuration_fingerprint) != 64:
            raise DataIntegrityError("Configuration fingerprint must be 64 characters.")
        if len(set(profile.column_name for profile in self.columns)) != len(self.columns):
            raise DataIntegrityError("Column identities must be unique.")
        if tuple(profile.column_name for profile in self.columns) != self.dataset.column_order:
            raise DataIntegrityError("Column profile order disagrees with dataset column order.")
        if len(self.columns) != self.dataset.total_columns:
            raise DataIntegrityError("Column profile count disagrees with dataset column count.")
        if any(profile.total_rows != self.dataset.total_rows for profile in self.columns):
            raise DataIntegrityError("Every column must contain dataset row count.")
        if sum(profile.null_count for profile in self.columns) != self.dataset.total_null_count:
            raise DataIntegrityError("Column null counts disagree with dataset aggregate.")
        if (
            sum(profile.empty_string_count for profile in self.columns)
            != self.dataset.total_empty_string_count
        ):
            raise DataIntegrityError("Column empty counts disagree with dataset aggregate.")
        if (
            sum(profile.whitespace_only_count for profile in self.columns)
            != self.dataset.total_whitespace_only_count
        ):
            raise DataIntegrityError("Column whitespace counts disagree with dataset aggregate.")
        if (
            sum(profile.non_blank_count for profile in self.columns)
            != self.dataset.total_non_blank_count
        ):
            raise DataIntegrityError("Column non-blank counts disagree with dataset aggregate.")
        if (
            sum(profile.potential_missing_marker_count for profile in self.columns)
            != self.dataset.total_potential_missing_marker_count
        ):
            raise DataIntegrityError(
                "Column missing-marker counts disagree with dataset aggregate."
            )

    def to_canonical_dict(self) -> dict[str, Any]:
        total_marker_count = self.dataset.total_potential_missing_marker_count
        return {
            "profile_schema_version": self.profile_schema_version,
            "algorithm_version": self.algorithm_version,
            "configuration_fingerprint": self.configuration_fingerprint,
            "coverage": {
                "requested_coverage": str(self.coverage.requested_coverage),
                "expected_row_count": self.coverage.expected_row_count,
                "actual_rows_examined": self.coverage.actual_rows_examined,
                "actual_columns_examined": self.coverage.actual_columns_examined,
                "full_dataset_coverage": self.coverage.full_dataset_coverage,
                "limitations": list(self.coverage.limitations),
            },
            "dataset": {
                "total_rows": self.dataset.total_rows,
                "total_columns": self.dataset.total_columns,
                "total_cells": self.dataset.total_cells,
                "canonical_schema_version": self.dataset.canonical_schema_version,
                "column_order": list(self.dataset.column_order),
                "total_null_count": self.dataset.total_null_count,
                "total_empty_string_count": self.dataset.total_empty_string_count,
                "total_whitespace_only_count": self.dataset.total_whitespace_only_count,
                "total_non_blank_count": self.dataset.total_non_blank_count,
                "total_potential_missing_marker_count": total_marker_count,
                "non_null_ratio": self.dataset.non_null_ratio,
                "structural_completeness_ratio": self.dataset.structural_completeness_ratio,
                "potential_missing_marker_ratio": self.dataset.potential_missing_marker_ratio,
            },
            "columns": [
                {
                    "ordinal": profile.ordinal,
                    "column_name": profile.column_name,
                    "physical_type": profile.physical_type,
                    "total_rows": profile.total_rows,
                    "null_count": profile.null_count,
                    "empty_string_count": profile.empty_string_count,
                    "whitespace_only_count": profile.whitespace_only_count,
                    "non_blank_count": profile.non_blank_count,
                    "potential_missing_marker_count": profile.potential_missing_marker_count,
                    "non_null_ratio": profile.non_null_ratio,
                    "structural_completeness_ratio": profile.structural_completeness_ratio,
                    "potential_missing_marker_ratio": profile.potential_missing_marker_ratio,
                    "computation_status": str(profile.computation_status),
                }
                for profile in self.columns
            ],
            "diagnostics": [
                {"code": diagnostic.code, "message": diagnostic.message}
                for diagnostic in self.diagnostics
            ],
            "limitations": list(self.limitations),
        }


SEMANTIC_PROFILING_CONFIG_VERSION = "semantic_profiling_config_v1"
EXTENDED_PROFILING_PROFILE_VERSION = "extended_profile_v1"
SEMANTIC_PROFILING_ALGORITHM_VERSION = "polars_full_extended_aggregate_v2"
NUMERIC_GRAMMAR_VERSION = "ascii_numeric_grammar_v1"
BOOLEAN_VOCABULARY_VERSION = "ascii_true_false_v1"
DATE_FORMAT_VERSION = "iso_and_slash_date_v1"
CARDINALITY_SCOPE_VERSION = "canonical_exact_cardinality_v1"
FREQUENCY_BUCKET_VERSION = "frequency_buckets_v1"
CHARACTER_LENGTH_BUCKET_VERSION = "character_length_buckets_v1"


@dataclass(frozen=True, slots=True)
class SemanticProfilingConfiguration:
    config_version: str = SEMANTIC_PROFILING_CONFIG_VERSION
    whitespace_policy: str = DEFAULT_WHITESPACE_POLICY
    numeric_grammar_version: str = NUMERIC_GRAMMAR_VERSION
    boolean_vocabulary_version: str = BOOLEAN_VOCABULARY_VERSION
    date_format_version: str = DATE_FORMAT_VERSION
    cardinality_scope_version: str = CARDINALITY_SCOPE_VERSION
    frequency_bucket_version: str = FREQUENCY_BUCKET_VERSION
    character_length_bucket_version: str = CHARACTER_LENGTH_BUCKET_VERSION
    potential_missing_markers: tuple[str, ...] = DEFAULT_POTENTIAL_MISSING_MARKERS
    max_scientific_exponent_analysis: int = 10_000

    def __post_init__(self) -> None:
        if self.config_version != SEMANTIC_PROFILING_CONFIG_VERSION:
            raise InvalidInputError("Unsupported semantic profiling configuration version.")
        if self.whitespace_policy != DEFAULT_WHITESPACE_POLICY:
            raise InvalidInputError("Unsupported semantic whitespace policy.")
        supported = (
            (NUMERIC_GRAMMAR_VERSION, "numeric_grammar_version"),
            (BOOLEAN_VOCABULARY_VERSION, "boolean_vocabulary_version"),
            (DATE_FORMAT_VERSION, "date_format_version"),
            (CARDINALITY_SCOPE_VERSION, "cardinality_scope_version"),
            (FREQUENCY_BUCKET_VERSION, "frequency_bucket_version"),
            (CHARACTER_LENGTH_BUCKET_VERSION, "character_length_bucket_version"),
        )
        for expected, field_name in supported:
            if getattr(self, field_name) != expected:
                raise InvalidInputError(f"Unsupported semantic policy: {field_name}.")
        if (
            isinstance(self.max_scientific_exponent_analysis, bool)
            or not isinstance(self.max_scientific_exponent_analysis, int)
            or not 1 <= self.max_scientific_exponent_analysis <= 1_000_000
        ):
            raise InvalidInputError("Scientific exponent analysis limit is out of bounds.")
        if not isinstance(self.potential_missing_markers, tuple):
            raise InvalidInputError("Potential missing markers must be an immutable tuple.")
        normalized: list[str] = []
        for marker in self.potential_missing_markers:
            if (
                not isinstance(marker, str)
                or not marker
                or marker != marker.strip()
                or any(ord(ch) > 127 for ch in marker)
                or len(marker.encode("utf-8")) > 64
            ):
                raise InvalidInputError(
                    "Semantic missing markers must be non-empty ASCII values "
                    "without surrounding whitespace."
                )
            normalized.append(marker.upper())
        if len(normalized) > 32:
            raise InvalidInputError("Semantic missing marker entry limit exceeded.")
        if len(normalized) != len(set(normalized)):
            raise InvalidInputError("Potential missing markers must be unique.")
        object.__setattr__(self, "potential_missing_markers", tuple(sorted(normalized)))

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "config_version": self.config_version,
            "whitespace_policy": self.whitespace_policy,
            "numeric_grammar_version": self.numeric_grammar_version,
            "boolean_vocabulary_version": self.boolean_vocabulary_version,
            "date_format_version": self.date_format_version,
            "cardinality_scope_version": self.cardinality_scope_version,
            "frequency_bucket_version": self.frequency_bucket_version,
            "character_length_bucket_version": self.character_length_bucket_version,
            "potential_missing_markers": list(self.potential_missing_markers),
            "max_scientific_exponent_analysis": self.max_scientific_exponent_analysis,
        }

    def fingerprint(self) -> str:
        payload = json.dumps(
            self.to_canonical_dict(),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        ).encode("utf-8")
        return hashlib.sha256(payload).hexdigest()


@dataclass(frozen=True, slots=True)
class NumericRepresentationProfile:
    semantic_eligible_count: int
    integer_candidate_count: int
    fixed_point_candidate_count: int
    scientific_candidate_count: int
    supported_numeric_candidate_count: int
    leading_zero_integer_candidate_count: int
    unsigned_leading_zero_candidate_count: int
    maximum_lexical_integer_digit_width: int | None
    long_digit_string_count: int
    maximum_fractional_digit_count: int | None
    maximum_coefficient_digit_count: int | None
    signed_int64_out_of_range_count: int
    integer_above_binary64_exact_integer_range_count: int
    exponent_out_of_analysis_limit_count: int
    leading_zero_count: int
    binary64_risk_count: int

    def __post_init__(self) -> None:
        counts = (
            self.semantic_eligible_count,
            self.integer_candidate_count,
            self.fixed_point_candidate_count,
            self.scientific_candidate_count,
            self.supported_numeric_candidate_count,
            self.leading_zero_integer_candidate_count,
            self.unsigned_leading_zero_candidate_count,
            self.long_digit_string_count,
            self.signed_int64_out_of_range_count,
            self.integer_above_binary64_exact_integer_range_count,
            self.exponent_out_of_analysis_limit_count,
            self.leading_zero_count,
            self.binary64_risk_count,
        )
        if any(
            isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in counts
        ):
            raise DataIntegrityError("Numeric profile counts must be non-negative integers.")
        if self.supported_numeric_candidate_count != (
            self.integer_candidate_count
            + self.fixed_point_candidate_count
            + self.scientific_candidate_count
        ):
            raise DataIntegrityError("Numeric grammar categories do not reconcile.")
        if self.leading_zero_integer_candidate_count > self.integer_candidate_count:
            raise DataIntegrityError("Leading-zero integer count exceeds integer candidates.")
        if self.unsigned_leading_zero_candidate_count > self.leading_zero_integer_candidate_count:
            raise DataIntegrityError("Unsigned leading-zero count exceeds leading-zero candidates.")


@dataclass(frozen=True, slots=True)
class BooleanCandidateProfile:
    candidate_count: int
    true_token_count: int
    false_token_count: int
    ratio: float | None

    def __post_init__(self) -> None:
        if any(
            isinstance(value, bool) or not isinstance(value, int) or value < 0
            for value in (self.candidate_count, self.true_token_count, self.false_token_count)
        ):
            raise DataIntegrityError("Boolean candidate counts must be non-negative.")
        if self.candidate_count != self.true_token_count + self.false_token_count:
            raise DataIntegrityError("Boolean candidate categories do not reconcile.")


@dataclass(frozen=True, slots=True)
class DateCandidateProfile:
    iso_date_shape_count: int
    valid_iso_date_count: int
    invalid_iso_date_like_count: int
    slash_date_shape_count: int
    day_first_only_count: int
    month_first_only_count: int
    both_formats_same_date_count: int
    ambiguous_date_count: int
    invalid_slash_date_like_count: int
    total_supported_date_shape_count: int
    total_calendar_valid_candidate_count: int
    total_invalid_supported_date_like_count: int

    def __post_init__(self) -> None:
        counts = (
            self.iso_date_shape_count,
            self.valid_iso_date_count,
            self.invalid_iso_date_like_count,
            self.slash_date_shape_count,
            self.day_first_only_count,
            self.month_first_only_count,
            self.both_formats_same_date_count,
            self.ambiguous_date_count,
            self.invalid_slash_date_like_count,
            self.total_supported_date_shape_count,
            self.total_calendar_valid_candidate_count,
            self.total_invalid_supported_date_like_count,
        )
        if any(
            isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in counts
        ):
            raise DataIntegrityError("Date candidate counts must be non-negative.")
        if (
            self.iso_date_shape_count
            != self.valid_iso_date_count + self.invalid_iso_date_like_count
        ):
            raise DataIntegrityError("ISO date classifications do not reconcile.")
        if self.slash_date_shape_count != (
            self.day_first_only_count
            + self.month_first_only_count
            + self.both_formats_same_date_count
            + self.ambiguous_date_count
            + self.invalid_slash_date_like_count
        ):
            raise DataIntegrityError("Slash date classifications do not reconcile.")
        if self.total_supported_date_shape_count != (
            self.iso_date_shape_count + self.slash_date_shape_count
        ):
            raise DataIntegrityError("Supported date-shape count does not reconcile.")
        if self.total_calendar_valid_candidate_count != (
            self.valid_iso_date_count
            + self.day_first_only_count
            + self.month_first_only_count
            + self.both_formats_same_date_count
            + self.ambiguous_date_count
        ):
            raise DataIntegrityError("Calendar-valid date count does not reconcile.")
        if self.total_invalid_supported_date_like_count != (
            self.invalid_iso_date_like_count + self.invalid_slash_date_like_count
        ):
            raise DataIntegrityError("Invalid date-like count does not reconcile.")


@dataclass(frozen=True, slots=True)
class CardinalityProfile:
    scope: Literal["all_canonical_cells", "semantic_eligible"]
    included_value_count: int
    distinct_value_count: int
    singleton_value_count: int
    repeated_group_count: int
    values_in_repeated_groups: int
    excess_repeated_values: int
    distinctness_ratio: float | None
    singleton_ratio: float | None

    def __post_init__(self) -> None:
        if self.scope not in {"all_canonical_cells", "semantic_eligible"}:
            raise DataIntegrityError("Unsupported cardinality scope.")
        counts = (
            self.included_value_count,
            self.distinct_value_count,
            self.singleton_value_count,
            self.repeated_group_count,
            self.values_in_repeated_groups,
            self.excess_repeated_values,
        )
        if any(
            isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in counts
        ):
            raise DataIntegrityError("Cardinality counts must be non-negative.")
        if not (
            0
            <= self.singleton_value_count
            <= self.distinct_value_count
            <= self.included_value_count
        ):
            raise DataIntegrityError("Cardinality count ordering invariant failed.")
        if self.repeated_group_count != self.distinct_value_count - self.singleton_value_count:
            raise DataIntegrityError("Repeated group count does not reconcile.")
        if self.values_in_repeated_groups != (
            self.included_value_count - self.singleton_value_count
        ):
            raise DataIntegrityError("Values in repeated groups do not reconcile.")
        if self.excess_repeated_values != (self.included_value_count - self.distinct_value_count):
            raise DataIntegrityError("Excess repeated value count does not reconcile.")
        if self.distinctness_ratio != calculate_ratio(
            self.distinct_value_count, self.included_value_count
        ):
            raise DataIntegrityError("Distinctness ratio does not reconcile.")
        if self.singleton_ratio != calculate_ratio(
            self.singleton_value_count, self.included_value_count
        ):
            raise DataIntegrityError("Singleton ratio does not reconcile.")


@dataclass(frozen=True, slots=True)
class FrequencyBucket:
    bucket: str
    distinct_group_count: int
    represented_value_count: int

    def __post_init__(self) -> None:
        if any(
            isinstance(value, bool) or not isinstance(value, int) or value < 0
            for value in (self.distinct_group_count, self.represented_value_count)
        ):
            raise DataIntegrityError("Frequency bucket counts must be non-negative.")


@dataclass(frozen=True, slots=True)
class StringLengthStatistics:
    included_non_null_count: int
    minimum_character_length: int | None
    maximum_character_length: int | None
    total_character_length: int
    mean_character_length: float | None
    minimum_utf8_byte_length: int | None
    maximum_utf8_byte_length: int | None
    total_utf8_byte_length: int
    mean_utf8_byte_length: float | None
    character_length_buckets: tuple[FrequencyBucket, ...]

    def __post_init__(self) -> None:
        counts = (
            self.included_non_null_count,
            self.total_character_length,
            self.total_utf8_byte_length,
        )
        if any(
            isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in counts
        ):
            raise DataIntegrityError("String-length totals must be non-negative.")
        if self.included_non_null_count == 0:
            if (
                self.minimum_character_length is not None
                or self.maximum_character_length is not None
                or self.minimum_utf8_byte_length is not None
                or self.maximum_utf8_byte_length is not None
                or self.mean_character_length is not None
                or self.mean_utf8_byte_length is not None
            ):
                raise DataIntegrityError("Zero-length population has unavailable extrema.")
            if sum(bucket.represented_value_count for bucket in self.character_length_buckets) != 0:
                raise DataIntegrityError("Zero-length population length buckets are inconsistent.")
        else:
            if sum(bucket.represented_value_count for bucket in self.character_length_buckets) != (
                self.included_non_null_count
            ):
                raise DataIntegrityError("Character-length buckets do not reconcile.")


@dataclass(frozen=True, slots=True)
class ColumnSemanticProfile:
    ordinal: int
    column_name: str
    semantic_eligible_count: int
    numeric: NumericRepresentationProfile
    boolean: BooleanCandidateProfile
    dates: DateCandidateProfile
    residual_unclassified_text_count: int
    cardinality_all_cells: CardinalityProfile
    cardinality_semantic_eligible: CardinalityProfile
    frequency_distribution: tuple[FrequencyBucket, ...]
    length_statistics: StringLengthStatistics

    def __post_init__(self) -> None:
        if isinstance(self.ordinal, bool) or not isinstance(self.ordinal, int) or self.ordinal < 0:
            raise DataIntegrityError("Semantic column ordinal must be non-negative.")
        if not isinstance(self.column_name, str) or not self.column_name:
            raise DataIntegrityError("Semantic column name must be a non-empty string.")
        for count_name, val in (
            ("semantic_eligible_count", self.semantic_eligible_count),
            ("residual_unclassified_text_count", self.residual_unclassified_text_count),
        ):
            if isinstance(val, bool) or not isinstance(val, int) or val < 0:
                raise DataIntegrityError(f"Column {count_name} must be a non-negative integer.")
        if self.residual_unclassified_text_count > self.semantic_eligible_count:
            raise DataIntegrityError("Residual text count exceeds semantic eligible count.")
        if self.numeric.semantic_eligible_count != self.semantic_eligible_count:
            raise DataIntegrityError("Numeric semantic_eligible_count disagrees with column total.")
        if self.numeric.supported_numeric_candidate_count > self.semantic_eligible_count:
            raise DataIntegrityError("Supported numeric candidates exceed semantic eligible count.")
        if self.boolean.candidate_count > self.semantic_eligible_count:
            raise DataIntegrityError("Boolean candidates exceed semantic eligible count.")
        if self.boolean.ratio != calculate_ratio(
            self.boolean.candidate_count, self.semantic_eligible_count
        ):
            raise DataIntegrityError("Boolean ratio disagrees with semantic eligible count.")
        if self.dates.total_supported_date_shape_count > self.semantic_eligible_count:
            raise DataIntegrityError("Supported date shapes exceed semantic eligible count.")
        if self.cardinality_all_cells.scope != "all_canonical_cells":
            raise DataIntegrityError("All-cells cardinality scope mismatch.")
        if self.cardinality_semantic_eligible.scope != "semantic_eligible":
            raise DataIntegrityError("Semantic cardinality scope mismatch.")
        if self.cardinality_semantic_eligible.included_value_count != self.semantic_eligible_count:
            raise DataIntegrityError("Semantic cardinality count disagrees with eligible count.")
        if (
            sum(bucket.represented_value_count for bucket in self.frequency_distribution)
            != self.semantic_eligible_count
        ):
            raise DataIntegrityError("Frequency bucket counts do not sum to eligible count.")
        if (
            sum(bucket.distinct_group_count for bucket in self.frequency_distribution)
            != self.cardinality_semantic_eligible.distinct_value_count
        ):
            raise DataIntegrityError(
                "Frequency distinct group counts do not reconcile with distinct value count."
            )


@dataclass(frozen=True, slots=True)
class DatasetDuplicateSummary:
    total_rows: int
    distinct_rows: int
    singleton_rows: int
    duplicate_groups: int
    rows_in_duplicate_groups: int
    excess_duplicate_rows: int
    distinct_row_ratio: float | None
    singleton_row_ratio: float | None

    def __post_init__(self) -> None:
        counts = (
            self.total_rows,
            self.distinct_rows,
            self.singleton_rows,
            self.duplicate_groups,
            self.rows_in_duplicate_groups,
            self.excess_duplicate_rows,
        )
        if any(
            isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in counts
        ):
            raise DataIntegrityError("Duplicate-row counts must be non-negative.")
        if not 0 <= self.singleton_rows <= self.distinct_rows <= self.total_rows:
            raise DataIntegrityError("Duplicate-row count ordering invariant failed.")
        if self.duplicate_groups != self.distinct_rows - self.singleton_rows:
            raise DataIntegrityError("Duplicate groups do not reconcile.")
        if self.rows_in_duplicate_groups != self.total_rows - self.singleton_rows:
            raise DataIntegrityError("Rows in duplicate groups do not reconcile.")
        if self.excess_duplicate_rows != self.total_rows - self.distinct_rows:
            raise DataIntegrityError("Excess duplicate rows do not reconcile.")
        if self.distinct_row_ratio != calculate_ratio(self.distinct_rows, self.total_rows):
            raise DataIntegrityError("Distinct-row ratio does not reconcile.")
        if self.singleton_row_ratio != calculate_ratio(self.singleton_rows, self.total_rows):
            raise DataIntegrityError("Singleton-row ratio does not reconcile.")


@dataclass(frozen=True, slots=True)
class ExtendedProfileResult:
    profile_schema_version: str
    algorithm_version: str
    structural_profile: StructuralProfileResult
    semantic_configuration_fingerprint: str
    shared_policy_versions: tuple[str, ...]
    columns: tuple[ColumnSemanticProfile, ...]
    dataset_duplicates: DatasetDuplicateSummary
    populations: tuple[str, ...]
    coverage: ProfilingCoverage
    diagnostics: tuple[ProfilingDiagnostic, ...]
    limitations: tuple[str, ...]

    def __post_init__(self) -> None:
        if self.profile_schema_version != EXTENDED_PROFILING_PROFILE_VERSION:
            raise DataIntegrityError("Unsupported extended profile schema version.")
        if self.algorithm_version != SEMANTIC_PROFILING_ALGORITHM_VERSION:
            raise DataIntegrityError("Unsupported semantic profiling algorithm version.")
        if len(self.semantic_configuration_fingerprint) != 64:
            raise DataIntegrityError("Semantic configuration fingerprint must be 64 characters.")
        if len(set(profile.column_name for profile in self.columns)) != len(self.columns):
            raise DataIntegrityError("Semantic column identities must be unique.")
        if tuple(profile.column_name for profile in self.columns) != (
            tuple(structural.column_name for structural in self.structural_profile.columns)
        ):
            raise DataIntegrityError("Semantic column order disagrees with structural profile.")

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "profile_schema_version": self.profile_schema_version,
            "algorithm_version": self.algorithm_version,
            "structural_profile": self.structural_profile.to_canonical_dict(),
            "semantic_configuration_fingerprint": self.semantic_configuration_fingerprint,
            "shared_policy_versions": list(self.shared_policy_versions),
            "populations": list(self.populations),
            "coverage": {
                "requested_coverage": str(self.coverage.requested_coverage),
                "expected_row_count": self.coverage.expected_row_count,
                "actual_rows_examined": self.coverage.actual_rows_examined,
                "actual_columns_examined": self.coverage.actual_columns_examined,
                "full_dataset_coverage": self.coverage.full_dataset_coverage,
                "limitations": list(self.coverage.limitations),
            },
            "columns": [
                {
                    "ordinal": profile.ordinal,
                    "column_name": profile.column_name,
                    "semantic_eligible_count": profile.semantic_eligible_count,
                    "numeric": {
                        "semantic_eligible_count": profile.numeric.semantic_eligible_count,
                        "integer_candidate_count": profile.numeric.integer_candidate_count,
                        "fixed_point_candidate_count": profile.numeric.fixed_point_candidate_count,
                        "scientific_candidate_count": profile.numeric.scientific_candidate_count,
                        "supported_numeric_candidate_count": profile.numeric.supported_numeric_candidate_count,
                        "leading_zero_integer_candidate_count": profile.numeric.leading_zero_integer_candidate_count,
                        "unsigned_leading_zero_candidate_count": profile.numeric.unsigned_leading_zero_candidate_count,
                        "maximum_lexical_integer_digit_width": profile.numeric.maximum_lexical_integer_digit_width,
                        "long_digit_string_count": profile.numeric.long_digit_string_count,
                        "maximum_fractional_digit_count": profile.numeric.maximum_fractional_digit_count,
                        "maximum_coefficient_digit_count": profile.numeric.maximum_coefficient_digit_count,
                        "signed_int64_out_of_range_count": profile.numeric.signed_int64_out_of_range_count,
                        "integer_above_binary64_exact_integer_range_count": profile.numeric.integer_above_binary64_exact_integer_range_count,
                        "exponent_out_of_analysis_limit_count": profile.numeric.exponent_out_of_analysis_limit_count,
                        "leading_zero_count": profile.numeric.leading_zero_count,
                        "binary64_risk_count": profile.numeric.binary64_risk_count,
                    },
                    "boolean": {
                        "candidate_count": profile.boolean.candidate_count,
                        "true_token_count": profile.boolean.true_token_count,
                        "false_token_count": profile.boolean.false_token_count,
                        "ratio": profile.boolean.ratio,
                    },
                    "dates": {
                        "iso_date_shape_count": profile.dates.iso_date_shape_count,
                        "valid_iso_date_count": profile.dates.valid_iso_date_count,
                        "invalid_iso_date_like_count": profile.dates.invalid_iso_date_like_count,
                        "slash_date_shape_count": profile.dates.slash_date_shape_count,
                        "day_first_only_count": profile.dates.day_first_only_count,
                        "month_first_only_count": profile.dates.month_first_only_count,
                        "both_formats_same_date_count": profile.dates.both_formats_same_date_count,
                        "ambiguous_date_count": profile.dates.ambiguous_date_count,
                        "invalid_slash_date_like_count": profile.dates.invalid_slash_date_like_count,
                        "total_supported_date_shape_count": profile.dates.total_supported_date_shape_count,
                        "total_calendar_valid_candidate_count": profile.dates.total_calendar_valid_candidate_count,
                        "total_invalid_supported_date_like_count": profile.dates.total_invalid_supported_date_like_count,
                    },
                    "residual_unclassified_text_count": profile.residual_unclassified_text_count,
                    "cardinality_all_cells": {
                        "scope": profile.cardinality_all_cells.scope,
                        "included_value_count": profile.cardinality_all_cells.included_value_count,
                        "distinct_value_count": profile.cardinality_all_cells.distinct_value_count,
                        "singleton_value_count": profile.cardinality_all_cells.singleton_value_count,
                        "repeated_group_count": profile.cardinality_all_cells.repeated_group_count,
                        "values_in_repeated_groups": profile.cardinality_all_cells.values_in_repeated_groups,
                        "excess_repeated_values": profile.cardinality_all_cells.excess_repeated_values,
                        "distinctness_ratio": profile.cardinality_all_cells.distinctness_ratio,
                        "singleton_ratio": profile.cardinality_all_cells.singleton_ratio,
                    },
                    "cardinality_semantic_eligible": {
                        "scope": profile.cardinality_semantic_eligible.scope,
                        "included_value_count": profile.cardinality_semantic_eligible.included_value_count,
                        "distinct_value_count": profile.cardinality_semantic_eligible.distinct_value_count,
                        "singleton_value_count": profile.cardinality_semantic_eligible.singleton_value_count,
                        "repeated_group_count": profile.cardinality_semantic_eligible.repeated_group_count,
                        "values_in_repeated_groups": profile.cardinality_semantic_eligible.values_in_repeated_groups,
                        "excess_repeated_values": profile.cardinality_semantic_eligible.excess_repeated_values,
                        "distinctness_ratio": profile.cardinality_semantic_eligible.distinctness_ratio,
                        "singleton_ratio": profile.cardinality_semantic_eligible.singleton_ratio,
                    },
                    "frequency_distribution": [
                        {
                            "bucket": bucket.bucket,
                            "distinct_group_count": bucket.distinct_group_count,
                            "represented_value_count": bucket.represented_value_count,
                        }
                        for bucket in profile.frequency_distribution
                    ],
                    "length_statistics": {
                        "included_non_null_count": profile.length_statistics.included_non_null_count,
                        "minimum_character_length": profile.length_statistics.minimum_character_length,
                        "maximum_character_length": profile.length_statistics.maximum_character_length,
                        "total_character_length": profile.length_statistics.total_character_length,
                        "mean_character_length": profile.length_statistics.mean_character_length,
                        "minimum_utf8_byte_length": profile.length_statistics.minimum_utf8_byte_length,
                        "maximum_utf8_byte_length": profile.length_statistics.maximum_utf8_byte_length,
                        "total_utf8_byte_length": profile.length_statistics.total_utf8_byte_length,
                        "mean_utf8_byte_length": profile.length_statistics.mean_utf8_byte_length,
                        "character_length_buckets": [
                            {
                                "bucket": bucket.bucket,
                                "represented_value_count": bucket.represented_value_count,
                            }
                            for bucket in profile.length_statistics.character_length_buckets
                        ],
                    },
                }
                for profile in self.columns
            ],
            "dataset_duplicates": {
                "total_rows": self.dataset_duplicates.total_rows,
                "distinct_rows": self.dataset_duplicates.distinct_rows,
                "singleton_rows": self.dataset_duplicates.singleton_rows,
                "duplicate_groups": self.dataset_duplicates.duplicate_groups,
                "rows_in_duplicate_groups": self.dataset_duplicates.rows_in_duplicate_groups,
                "excess_duplicate_rows": self.dataset_duplicates.excess_duplicate_rows,
                "distinct_row_ratio": self.dataset_duplicates.distinct_row_ratio,
                "singleton_row_ratio": self.dataset_duplicates.singleton_row_ratio,
            },
            "diagnostics": [
                {"code": diagnostic.code, "message": diagnostic.message}
                for diagnostic in self.diagnostics
            ],
            "limitations": list(self.limitations),
        }


_FORBIDDEN_PROFILE_KEYS = frozenset(
    {
        "examples",
        "sample_values",
        "samples",
        "top_values",
        "min_value",
        "max_value",
        "distinct_values",
        "raw_values",
        "values",
    }
)


def _scan_profile_json_safety(value: Any) -> None:
    """Reject non-finite floats and forbidden raw-data keys anywhere in a profile payload."""
    if isinstance(value, float):
        if not math.isfinite(value):
            raise DataIntegrityError("Profile payload contains non-finite float values.")
        return
    if isinstance(value, dict):
        for key, inner in value.items():
            if not isinstance(key, str) or key in _FORBIDDEN_PROFILE_KEYS:
                raise DataIntegrityError(
                    f"Profile payload contains forbidden or invalid key: {key!r}."
                )
            _scan_profile_json_safety(inner)
        return
    if isinstance(value, list):
        for item in value:
            _scan_profile_json_safety(item)


_EXPECTED_POPULATIONS = (
    "all_canonical_cells",
    "semantic_eligible",
    "non_null_strings",
    "all_canonical_rows",
)
_EXPECTED_FREQ_BUCKETS = ("once", "twice", "three_to_five", "six_to_ten", "eleven_or_more")
_EXPECTED_LENGTH_BUCKETS = ("0", "1", "2-4", "5-8", "9-16", "17-32", "33-64", "65+")

_EXTENDED_TOP_KEYS = frozenset(
    {
        "profile_schema_version",
        "algorithm_version",
        "structural_profile",
        "semantic_configuration_fingerprint",
        "shared_policy_versions",
        "populations",
        "coverage",
        "columns",
        "dataset_duplicates",
        "diagnostics",
        "limitations",
    }
)
_COVERAGE_KEYS = frozenset(
    {
        "requested_coverage",
        "expected_row_count",
        "actual_rows_examined",
        "actual_columns_examined",
        "full_dataset_coverage",
        "limitations",
    }
)
_STRUCTURAL_TOP_KEYS = frozenset(
    {
        "profile_schema_version",
        "algorithm_version",
        "configuration_fingerprint",
        "coverage",
        "dataset",
        "columns",
        "diagnostics",
        "limitations",
    }
)
_STRUCTURAL_DS_KEYS = frozenset(
    {
        "total_rows",
        "total_columns",
        "total_cells",
        "canonical_schema_version",
        "column_order",
        "total_null_count",
        "total_empty_string_count",
        "total_whitespace_only_count",
        "total_non_blank_count",
        "total_potential_missing_marker_count",
        "non_null_ratio",
        "structural_completeness_ratio",
        "potential_missing_marker_ratio",
    }
)
_STRUCTURAL_COL_KEYS = frozenset(
    {
        "ordinal",
        "column_name",
        "physical_type",
        "total_rows",
        "null_count",
        "empty_string_count",
        "whitespace_only_count",
        "non_blank_count",
        "potential_missing_marker_count",
        "non_null_ratio",
        "structural_completeness_ratio",
        "potential_missing_marker_ratio",
        "computation_status",
    }
)
_SEMANTIC_COL_KEYS = frozenset(
    {
        "ordinal",
        "column_name",
        "semantic_eligible_count",
        "numeric",
        "boolean",
        "dates",
        "residual_unclassified_text_count",
        "cardinality_all_cells",
        "cardinality_semantic_eligible",
        "frequency_distribution",
        "length_statistics",
    }
)
_NUMERIC_KEYS = frozenset(
    {
        "semantic_eligible_count",
        "integer_candidate_count",
        "fixed_point_candidate_count",
        "scientific_candidate_count",
        "supported_numeric_candidate_count",
        "leading_zero_integer_candidate_count",
        "unsigned_leading_zero_candidate_count",
        "maximum_lexical_integer_digit_width",
        "long_digit_string_count",
        "maximum_fractional_digit_count",
        "maximum_coefficient_digit_count",
        "signed_int64_out_of_range_count",
        "integer_above_binary64_exact_integer_range_count",
        "exponent_out_of_analysis_limit_count",
        "leading_zero_count",
        "binary64_risk_count",
    }
)
_BOOLEAN_KEYS = frozenset({"candidate_count", "true_token_count", "false_token_count", "ratio"})
_DATE_KEYS = frozenset(
    {
        "iso_date_shape_count",
        "valid_iso_date_count",
        "invalid_iso_date_like_count",
        "slash_date_shape_count",
        "day_first_only_count",
        "month_first_only_count",
        "both_formats_same_date_count",
        "ambiguous_date_count",
        "invalid_slash_date_like_count",
        "total_supported_date_shape_count",
        "total_calendar_valid_candidate_count",
        "total_invalid_supported_date_like_count",
    }
)
_CARDINALITY_KEYS = frozenset(
    {
        "scope",
        "included_value_count",
        "distinct_value_count",
        "singleton_value_count",
        "repeated_group_count",
        "values_in_repeated_groups",
        "excess_repeated_values",
        "distinctness_ratio",
        "singleton_ratio",
    }
)
_FREQ_BUCKET_KEYS = frozenset({"bucket", "distinct_group_count", "represented_value_count"})
_LENGTH_BUCKET_KEYS = frozenset({"bucket", "represented_value_count"})
_LENGTH_STATS_KEYS = frozenset(
    {
        "included_non_null_count",
        "minimum_character_length",
        "maximum_character_length",
        "total_character_length",
        "mean_character_length",
        "minimum_utf8_byte_length",
        "maximum_utf8_byte_length",
        "total_utf8_byte_length",
        "mean_utf8_byte_length",
        "character_length_buckets",
    }
)
_DUPLICATE_SUMMARY_KEYS = frozenset(
    {
        "total_rows",
        "distinct_rows",
        "singleton_rows",
        "duplicate_groups",
        "rows_in_duplicate_groups",
        "excess_duplicate_rows",
        "distinct_row_ratio",
        "singleton_row_ratio",
    }
)
_DIAGNOSTIC_KEYS = frozenset({"code", "message"})


def _require_exact_keys(
    mapping: dict[str, Any], allowed: frozenset[str], name: str
) -> dict[str, Any]:
    actual = set(mapping.keys())
    if actual != allowed:
        raise DataIntegrityError(f"Unexpected or missing keys for {name}.")
    return mapping


def _req_bool(obj: Any, name: str) -> bool:
    if not isinstance(obj, bool):
        raise DataIntegrityError(f"Expected boolean for {name}.")
    return obj


def _req_dict(obj: Any, name: str, *, exact_keys: frozenset[str] | None = None) -> dict[str, Any]:
    if not isinstance(obj, dict):
        raise DataIntegrityError(f"Expected object for {name}.")
    if exact_keys is not None:
        return _require_exact_keys(obj, exact_keys, name)
    return obj


def _req_list(obj: Any, name: str) -> list[Any]:
    if not isinstance(obj, list):
        raise DataIntegrityError(f"Expected list for {name}.")
    return obj


def _req_str(obj: Any, name: str) -> str:
    if not isinstance(obj, str):
        raise DataIntegrityError(f"Expected string for {name}.")
    return obj


def _req_str_list(obj: Any, name: str) -> tuple[str, ...]:
    items = _req_list(obj, name)
    return tuple(_req_str(item, f"{name}[]") for item in items)


def _req_int(obj: Any, name: str) -> int:
    if isinstance(obj, bool) or not isinstance(obj, int):
        raise DataIntegrityError(f"Expected integer for {name}.")
    return obj


def _req_opt_int(obj: Any, name: str) -> int | None:
    if obj is None:
        return None
    if isinstance(obj, bool) or not isinstance(obj, int):
        raise DataIntegrityError(f"Expected integer or null for {name}.")
    return obj


def _req_opt_float(obj: Any, name: str) -> float | None:
    if obj is None:
        return None
    if isinstance(obj, bool) or not isinstance(obj, (int, float)):
        raise DataIntegrityError(f"Expected number or null for {name}.")
    val = float(obj)
    if not math.isfinite(val):
        raise DataIntegrityError(f"Expected finite number for {name}.")
    return val


def validate_extended_profile_payload_contract(
    payload: Any,
    *,
    expected_rows: int,
    expected_columns: tuple[str, ...],
    configuration_fingerprint: str,
) -> ExtendedProfileResult:
    """Reconstruct and verify all structural, semantic, privacy, and closed-schema invariants."""
    _req_dict(payload, "profile", exact_keys=_EXTENDED_TOP_KEYS)
    _scan_profile_json_safety(payload)

    if payload.get("profile_schema_version") != EXTENDED_PROFILING_PROFILE_VERSION:
        raise DataIntegrityError("Profile payload has an unexpected schema version.")
    if payload.get("algorithm_version") != SEMANTIC_PROFILING_ALGORITHM_VERSION:
        raise DataIntegrityError("Profile payload has an unexpected algorithm version.")
    if payload.get("semantic_configuration_fingerprint") != configuration_fingerprint:
        raise DataIntegrityError("Profile payload configuration fingerprint disagrees.")
    if _req_str_list(payload.get("populations"), "populations") != _EXPECTED_POPULATIONS:
        raise DataIntegrityError("Profile payload populations mismatch.")

    expected_policies = (
        DEFAULT_WHITESPACE_POLICY,
        NUMERIC_GRAMMAR_VERSION,
        BOOLEAN_VOCABULARY_VERSION,
        DATE_FORMAT_VERSION,
        CARDINALITY_SCOPE_VERSION,
        FREQUENCY_BUCKET_VERSION,
        CHARACTER_LENGTH_BUCKET_VERSION,
    )
    if (
        _req_str_list(payload.get("shared_policy_versions"), "shared_policy_versions")
        != expected_policies
    ):
        raise DataIntegrityError("Profile payload shared_policy_versions mismatch.")

    struct_raw = _req_dict(
        payload.get("structural_profile"), "structural_profile", exact_keys=_STRUCTURAL_TOP_KEYS
    )
    struct_cov_raw = _req_dict(
        struct_raw.get("coverage"), "structural_profile.coverage", exact_keys=_COVERAGE_KEYS
    )
    struct_cov = ProfilingCoverage(
        requested_coverage=ProfilingCoverageMode(
            _req_str(struct_cov_raw.get("requested_coverage"), "requested_coverage")
        ),
        expected_row_count=_req_opt_int(
            struct_cov_raw.get("expected_row_count"), "expected_row_count"
        ),
        actual_rows_examined=_req_int(
            struct_cov_raw.get("actual_rows_examined"), "actual_rows_examined"
        ),
        actual_columns_examined=_req_int(
            struct_cov_raw.get("actual_columns_examined"), "actual_columns_examined"
        ),
        full_dataset_coverage=_req_bool(
            struct_cov_raw.get("full_dataset_coverage"), "full_dataset_coverage"
        ),
        limitations=_req_str_list(struct_cov_raw.get("limitations"), "limitations"),
    )
    ds_raw = _req_dict(
        struct_raw.get("dataset"), "structural_profile.dataset", exact_keys=_STRUCTURAL_DS_KEYS
    )
    structural_ds = DatasetStructuralSummary(
        total_rows=_req_int(ds_raw.get("total_rows"), "total_rows"),
        total_columns=_req_int(ds_raw.get("total_columns"), "total_columns"),
        total_cells=_req_int(ds_raw.get("total_cells"), "total_cells"),
        canonical_schema_version=_req_str(
            ds_raw.get("canonical_schema_version"), "canonical_schema_version"
        ),
        column_order=_req_str_list(ds_raw.get("column_order"), "column_order"),
        total_null_count=_req_int(ds_raw.get("total_null_count"), "total_null_count"),
        total_empty_string_count=_req_int(
            ds_raw.get("total_empty_string_count"), "total_empty_string_count"
        ),
        total_whitespace_only_count=_req_int(
            ds_raw.get("total_whitespace_only_count"), "total_whitespace_only_count"
        ),
        total_non_blank_count=_req_int(
            ds_raw.get("total_non_blank_count"), "total_non_blank_count"
        ),
        total_potential_missing_marker_count=_req_int(
            ds_raw.get("total_potential_missing_marker_count"),
            "total_potential_missing_marker_count",
        ),
        non_null_ratio=_req_opt_float(ds_raw.get("non_null_ratio"), "non_null_ratio"),
        structural_completeness_ratio=_req_opt_float(
            ds_raw.get("structural_completeness_ratio"), "structural_completeness_ratio"
        ),
        potential_missing_marker_ratio=_req_opt_float(
            ds_raw.get("potential_missing_marker_ratio"), "potential_missing_marker_ratio"
        ),
    )
    struct_cols: list[ColumnStructuralProfile] = []
    for item in _req_list(struct_raw.get("columns"), "structural_profile.columns"):
        col = _req_dict(item, "structural_profile.columns[]", exact_keys=_STRUCTURAL_COL_KEYS)
        if _req_str(col.get("physical_type"), "physical_type") != "String":
            raise DataIntegrityError("Structural profiling only supports nullable String columns.")
        struct_cols.append(
            ColumnStructuralProfile(
                ordinal=_req_int(col.get("ordinal"), "ordinal"),
                column_name=_req_str(col.get("column_name"), "column_name"),
                physical_type="String",
                total_rows=_req_int(col.get("total_rows"), "total_rows"),
                null_count=_req_int(col.get("null_count"), "null_count"),
                empty_string_count=_req_int(col.get("empty_string_count"), "empty_string_count"),
                whitespace_only_count=_req_int(
                    col.get("whitespace_only_count"), "whitespace_only_count"
                ),
                non_blank_count=_req_int(col.get("non_blank_count"), "non_blank_count"),
                potential_missing_marker_count=_req_int(
                    col.get("potential_missing_marker_count"), "potential_missing_marker_count"
                ),
                non_null_ratio=_req_opt_float(col.get("non_null_ratio"), "non_null_ratio"),
                structural_completeness_ratio=_req_opt_float(
                    col.get("structural_completeness_ratio"), "structural_completeness_ratio"
                ),
                potential_missing_marker_ratio=_req_opt_float(
                    col.get("potential_missing_marker_ratio"), "potential_missing_marker_ratio"
                ),
                computation_status=ProfilingComputationStatus(
                    _req_str(col.get("computation_status"), "computation_status")
                ),
            )
        )
    struct_cols_tuple = tuple(struct_cols)
    structural_result = StructuralProfileResult(
        profile_schema_version=_req_str(
            struct_raw.get("profile_schema_version"), "structural_profile.profile_schema_version"
        ),
        algorithm_version=_req_str(
            struct_raw.get("algorithm_version"), "structural_profile.algorithm_version"
        ),
        configuration_fingerprint=_req_str(
            struct_raw.get("configuration_fingerprint"),
            "structural_profile.configuration_fingerprint",
        ),
        coverage=struct_cov,
        dataset=structural_ds,
        columns=struct_cols_tuple,
        diagnostics=tuple(
            ProfilingDiagnostic(
                code=_req_str(d.get("code"), "code"), message=_req_str(d.get("message"), "message")
            )
            for d in (
                _req_dict(item, "diagnostic", exact_keys=_DIAGNOSTIC_KEYS)
                for item in _req_list(struct_raw.get("diagnostics"), "diagnostics")
            )
        ),
        limitations=_req_str_list(struct_raw.get("limitations"), "structural_profile.limitations"),
    )

    cov_raw = _req_dict(payload.get("coverage"), "coverage", exact_keys=_COVERAGE_KEYS)
    coverage = ProfilingCoverage(
        requested_coverage=ProfilingCoverageMode(
            _req_str(cov_raw.get("requested_coverage"), "requested_coverage")
        ),
        expected_row_count=_req_opt_int(cov_raw.get("expected_row_count"), "expected_row_count"),
        actual_rows_examined=_req_int(cov_raw.get("actual_rows_examined"), "actual_rows_examined"),
        actual_columns_examined=_req_int(
            cov_raw.get("actual_columns_examined"), "actual_columns_examined"
        ),
        full_dataset_coverage=_req_bool(
            cov_raw.get("full_dataset_coverage"), "full_dataset_coverage"
        ),
        limitations=_req_str_list(cov_raw.get("limitations"), "coverage.limitations"),
    )
    if (
        structural_ds.total_rows != expected_rows
        or structural_ds.column_order != expected_columns
        or coverage.actual_rows_examined != expected_rows
        or coverage.actual_columns_examined != len(expected_columns)
        or struct_cov.actual_rows_examined != expected_rows
        or struct_cov.actual_columns_examined != len(expected_columns)
    ):
        raise DataIntegrityError(
            "Profile coverage or dimensions disagree with materialization metadata."
        )

    sem_cols: list[ColumnSemanticProfile] = []
    for index, raw_item in enumerate(_req_list(payload.get("columns"), "columns")):
        col = _req_dict(raw_item, "columns[]", exact_keys=_SEMANTIC_COL_KEYS)
        num_raw = _req_dict(col.get("numeric"), "numeric", exact_keys=_NUMERIC_KEYS)
        bool_raw = _req_dict(col.get("boolean"), "boolean", exact_keys=_BOOLEAN_KEYS)
        date_raw = _req_dict(col.get("dates"), "dates", exact_keys=_DATE_KEYS)
        card_all_raw = _req_dict(
            col.get("cardinality_all_cells"), "cardinality_all_cells", exact_keys=_CARDINALITY_KEYS
        )
        card_sem_raw = _req_dict(
            col.get("cardinality_semantic_eligible"),
            "cardinality_semantic_eligible",
            exact_keys=_CARDINALITY_KEYS,
        )
        len_raw = _req_dict(
            col.get("length_statistics"), "length_statistics", exact_keys=_LENGTH_STATS_KEYS
        )

        freq_dist = tuple(
            FrequencyBucket(
                bucket=_req_str(b.get("bucket"), "bucket"),
                distinct_group_count=_req_int(
                    b.get("distinct_group_count"), "distinct_group_count"
                ),
                represented_value_count=_req_int(
                    b.get("represented_value_count"), "represented_value_count"
                ),
            )
            for b in (
                _req_dict(item, "frequency_distribution[]", exact_keys=_FREQ_BUCKET_KEYS)
                for item in _req_list(col.get("frequency_distribution"), "frequency_distribution")
            )
        )
        if tuple(b.bucket for b in freq_dist) != _EXPECTED_FREQ_BUCKETS:
            raise DataIntegrityError("Frequency distribution buckets do not match policy order.")

        len_buckets = tuple(
            FrequencyBucket(
                bucket=_req_str(b.get("bucket"), "bucket"),
                distinct_group_count=_req_int(
                    b.get("represented_value_count"), "represented_value_count"
                ),
                represented_value_count=_req_int(
                    b.get("represented_value_count"), "represented_value_count"
                ),
            )
            for b in (
                _req_dict(item, "character_length_buckets[]", exact_keys=_LENGTH_BUCKET_KEYS)
                for item in _req_list(
                    len_raw.get("character_length_buckets"), "character_length_buckets"
                )
            )
        )
        if tuple(b.bucket for b in len_buckets) != _EXPECTED_LENGTH_BUCKETS:
            raise DataIntegrityError("Character-length buckets do not match policy order.")

        if _req_str(card_all_raw.get("scope"), "cardinality_all_cells.scope") != (
            "all_canonical_cells"
        ):
            raise DataIntegrityError("Unsupported cardinality scope.")
        if _req_str(card_sem_raw.get("scope"), "cardinality_semantic_eligible.scope") != (
            "semantic_eligible"
        ):
            raise DataIntegrityError("Unsupported cardinality scope.")

        sem_col = ColumnSemanticProfile(
            ordinal=_req_int(col.get("ordinal"), "ordinal"),
            column_name=_req_str(col.get("column_name"), "column_name"),
            semantic_eligible_count=_req_int(
                col.get("semantic_eligible_count"), "semantic_eligible_count"
            ),
            numeric=NumericRepresentationProfile(
                semantic_eligible_count=_req_int(
                    num_raw.get("semantic_eligible_count"), "numeric.semantic_eligible_count"
                ),
                integer_candidate_count=_req_int(
                    num_raw.get("integer_candidate_count"), "integer_candidate_count"
                ),
                fixed_point_candidate_count=_req_int(
                    num_raw.get("fixed_point_candidate_count"), "fixed_point_candidate_count"
                ),
                scientific_candidate_count=_req_int(
                    num_raw.get("scientific_candidate_count"), "scientific_candidate_count"
                ),
                supported_numeric_candidate_count=_req_int(
                    num_raw.get("supported_numeric_candidate_count"),
                    "supported_numeric_candidate_count",
                ),
                leading_zero_integer_candidate_count=_req_int(
                    num_raw.get("leading_zero_integer_candidate_count"),
                    "leading_zero_integer_candidate_count",
                ),
                unsigned_leading_zero_candidate_count=_req_int(
                    num_raw.get("unsigned_leading_zero_candidate_count"),
                    "unsigned_leading_zero_candidate_count",
                ),
                maximum_lexical_integer_digit_width=_req_opt_int(
                    num_raw.get("maximum_lexical_integer_digit_width"),
                    "maximum_lexical_integer_digit_width",
                ),
                long_digit_string_count=_req_int(
                    num_raw.get("long_digit_string_count"), "long_digit_string_count"
                ),
                maximum_fractional_digit_count=_req_opt_int(
                    num_raw.get("maximum_fractional_digit_count"), "maximum_fractional_digit_count"
                ),
                maximum_coefficient_digit_count=_req_opt_int(
                    num_raw.get("maximum_coefficient_digit_count"),
                    "maximum_coefficient_digit_count",
                ),
                signed_int64_out_of_range_count=_req_int(
                    num_raw.get("signed_int64_out_of_range_count"),
                    "signed_int64_out_of_range_count",
                ),
                integer_above_binary64_exact_integer_range_count=_req_int(
                    num_raw.get("integer_above_binary64_exact_integer_range_count"),
                    "integer_above_binary64_exact_integer_range_count",
                ),
                exponent_out_of_analysis_limit_count=_req_int(
                    num_raw.get("exponent_out_of_analysis_limit_count"),
                    "exponent_out_of_analysis_limit_count",
                ),
                leading_zero_count=_req_int(
                    num_raw.get("leading_zero_count"), "leading_zero_count"
                ),
                binary64_risk_count=_req_int(
                    num_raw.get("binary64_risk_count"), "binary64_risk_count"
                ),
            ),
            boolean=BooleanCandidateProfile(
                candidate_count=_req_int(bool_raw.get("candidate_count"), "candidate_count"),
                true_token_count=_req_int(bool_raw.get("true_token_count"), "true_token_count"),
                false_token_count=_req_int(bool_raw.get("false_token_count"), "false_token_count"),
                ratio=_req_opt_float(bool_raw.get("ratio"), "boolean.ratio"),
            ),
            dates=DateCandidateProfile(
                iso_date_shape_count=_req_int(
                    date_raw.get("iso_date_shape_count"), "iso_date_shape_count"
                ),
                valid_iso_date_count=_req_int(
                    date_raw.get("valid_iso_date_count"), "valid_iso_date_count"
                ),
                invalid_iso_date_like_count=_req_int(
                    date_raw.get("invalid_iso_date_like_count"), "invalid_iso_date_like_count"
                ),
                slash_date_shape_count=_req_int(
                    date_raw.get("slash_date_shape_count"), "slash_date_shape_count"
                ),
                day_first_only_count=_req_int(
                    date_raw.get("day_first_only_count"), "day_first_only_count"
                ),
                month_first_only_count=_req_int(
                    date_raw.get("month_first_only_count"), "month_first_only_count"
                ),
                both_formats_same_date_count=_req_int(
                    date_raw.get("both_formats_same_date_count"), "both_formats_same_date_count"
                ),
                ambiguous_date_count=_req_int(
                    date_raw.get("ambiguous_date_count"), "ambiguous_date_count"
                ),
                invalid_slash_date_like_count=_req_int(
                    date_raw.get("invalid_slash_date_like_count"), "invalid_slash_date_like_count"
                ),
                total_supported_date_shape_count=_req_int(
                    date_raw.get("total_supported_date_shape_count"),
                    "total_supported_date_shape_count",
                ),
                total_calendar_valid_candidate_count=_req_int(
                    date_raw.get("total_calendar_valid_candidate_count"),
                    "total_calendar_valid_candidate_count",
                ),
                total_invalid_supported_date_like_count=_req_int(
                    date_raw.get("total_invalid_supported_date_like_count"),
                    "total_invalid_supported_date_like_count",
                ),
            ),
            residual_unclassified_text_count=_req_int(
                col.get("residual_unclassified_text_count"), "residual_unclassified_text_count"
            ),
            cardinality_all_cells=CardinalityProfile(
                scope="all_canonical_cells",
                included_value_count=_req_int(
                    card_all_raw.get("included_value_count"), "included_value_count"
                ),
                distinct_value_count=_req_int(
                    card_all_raw.get("distinct_value_count"), "distinct_value_count"
                ),
                singleton_value_count=_req_int(
                    card_all_raw.get("singleton_value_count"), "singleton_value_count"
                ),
                repeated_group_count=_req_int(
                    card_all_raw.get("repeated_group_count"), "repeated_group_count"
                ),
                values_in_repeated_groups=_req_int(
                    card_all_raw.get("values_in_repeated_groups"), "values_in_repeated_groups"
                ),
                excess_repeated_values=_req_int(
                    card_all_raw.get("excess_repeated_values"), "excess_repeated_values"
                ),
                distinctness_ratio=_req_opt_float(
                    card_all_raw.get("distinctness_ratio"), "distinctness_ratio"
                ),
                singleton_ratio=_req_opt_float(
                    card_all_raw.get("singleton_ratio"), "singleton_ratio"
                ),
            ),
            cardinality_semantic_eligible=CardinalityProfile(
                scope="semantic_eligible",
                included_value_count=_req_int(
                    card_sem_raw.get("included_value_count"), "included_value_count"
                ),
                distinct_value_count=_req_int(
                    card_sem_raw.get("distinct_value_count"), "distinct_value_count"
                ),
                singleton_value_count=_req_int(
                    card_sem_raw.get("singleton_value_count"), "singleton_value_count"
                ),
                repeated_group_count=_req_int(
                    card_sem_raw.get("repeated_group_count"), "repeated_group_count"
                ),
                values_in_repeated_groups=_req_int(
                    card_sem_raw.get("values_in_repeated_groups"), "values_in_repeated_groups"
                ),
                excess_repeated_values=_req_int(
                    card_sem_raw.get("excess_repeated_values"), "excess_repeated_values"
                ),
                distinctness_ratio=_req_opt_float(
                    card_sem_raw.get("distinctness_ratio"), "distinctness_ratio"
                ),
                singleton_ratio=_req_opt_float(
                    card_sem_raw.get("singleton_ratio"), "singleton_ratio"
                ),
            ),
            frequency_distribution=freq_dist,
            length_statistics=StringLengthStatistics(
                included_non_null_count=_req_int(
                    len_raw.get("included_non_null_count"), "included_non_null_count"
                ),
                minimum_character_length=_req_opt_int(
                    len_raw.get("minimum_character_length"), "minimum_character_length"
                ),
                maximum_character_length=_req_opt_int(
                    len_raw.get("maximum_character_length"), "maximum_character_length"
                ),
                total_character_length=_req_int(
                    len_raw.get("total_character_length"), "total_character_length"
                ),
                mean_character_length=_req_opt_float(
                    len_raw.get("mean_character_length"), "mean_character_length"
                ),
                minimum_utf8_byte_length=_req_opt_int(
                    len_raw.get("minimum_utf8_byte_length"), "minimum_utf8_byte_length"
                ),
                maximum_utf8_byte_length=_req_opt_int(
                    len_raw.get("maximum_utf8_byte_length"), "maximum_utf8_byte_length"
                ),
                total_utf8_byte_length=_req_int(
                    len_raw.get("total_utf8_byte_length"), "total_utf8_byte_length"
                ),
                mean_utf8_byte_length=_req_opt_float(
                    len_raw.get("mean_utf8_byte_length"), "mean_utf8_byte_length"
                ),
                character_length_buckets=len_buckets,
            ),
        )
        if sem_col.ordinal != index or index >= len(struct_cols_tuple):
            raise DataIntegrityError("Semantic column ordinal mismatch.")
        s_col = struct_cols_tuple[index]
        if sem_col.ordinal != s_col.ordinal or sem_col.column_name != s_col.column_name:
            raise DataIntegrityError("Semantic column disagrees with structural column.")
        if sem_col.semantic_eligible_count != (
            s_col.non_blank_count - s_col.potential_missing_marker_count
        ):
            raise DataIntegrityError(
                "Semantic eligible count disagrees with structural non-marker count."
            )
        if sem_col.cardinality_all_cells.included_value_count != expected_rows:
            raise DataIntegrityError("All-cells cardinality count disagrees with row count.")
        if sem_col.length_statistics.included_non_null_count != (expected_rows - s_col.null_count):
            raise DataIntegrityError("Length population disagrees with non-null structural count.")
        sem_cols.append(sem_col)

    dup_raw = _req_dict(
        payload.get("dataset_duplicates"), "dataset_duplicates", exact_keys=_DUPLICATE_SUMMARY_KEYS
    )
    dup_summary = DatasetDuplicateSummary(
        total_rows=_req_int(dup_raw.get("total_rows"), "total_rows"),
        distinct_rows=_req_int(dup_raw.get("distinct_rows"), "distinct_rows"),
        singleton_rows=_req_int(dup_raw.get("singleton_rows"), "singleton_rows"),
        duplicate_groups=_req_int(dup_raw.get("duplicate_groups"), "duplicate_groups"),
        rows_in_duplicate_groups=_req_int(
            dup_raw.get("rows_in_duplicate_groups"), "rows_in_duplicate_groups"
        ),
        excess_duplicate_rows=_req_int(
            dup_raw.get("excess_duplicate_rows"), "excess_duplicate_rows"
        ),
        distinct_row_ratio=_req_opt_float(dup_raw.get("distinct_row_ratio"), "distinct_row_ratio"),
        singleton_row_ratio=_req_opt_float(
            dup_raw.get("singleton_row_ratio"), "singleton_row_ratio"
        ),
    )
    if dup_summary.total_rows != expected_rows:
        raise DataIntegrityError("Duplicate summary row count disagrees with materialization.")

    return ExtendedProfileResult(
        profile_schema_version=_req_str(
            payload.get("profile_schema_version"), "profile_schema_version"
        ),
        algorithm_version=_req_str(payload.get("algorithm_version"), "algorithm_version"),
        structural_profile=structural_result,
        semantic_configuration_fingerprint=_req_str(
            payload.get("semantic_configuration_fingerprint"), "semantic_configuration_fingerprint"
        ),
        shared_policy_versions=_req_str_list(
            payload.get("shared_policy_versions"), "shared_policy_versions"
        ),
        columns=tuple(sem_cols),
        dataset_duplicates=dup_summary,
        populations=_req_str_list(payload.get("populations"), "populations"),
        coverage=coverage,
        diagnostics=tuple(
            ProfilingDiagnostic(
                code=_req_str(d.get("code"), "code"), message=_req_str(d.get("message"), "message")
            )
            for d in (
                _req_dict(item, "diagnostic", exact_keys=_DIAGNOSTIC_KEYS)
                for item in _req_list(payload.get("diagnostics"), "diagnostics")
            )
        ),
        limitations=_req_str_list(payload.get("limitations"), "limitations"),
    )
