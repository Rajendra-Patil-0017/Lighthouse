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
PROFILING_ALGORITHM_VERSION = "polars_full_aggregate_v1"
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
SEMANTIC_PROFILING_ALGORITHM_VERSION = "polars_full_extended_aggregate_v1"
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
