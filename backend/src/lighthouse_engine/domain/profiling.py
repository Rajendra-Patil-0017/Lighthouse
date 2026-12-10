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
