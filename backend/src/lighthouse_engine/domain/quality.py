"""Deterministic domain contracts, metric registry, evidence adapter, and configs for Part 3.2.1."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from fractions import Fraction
from types import MappingProxyType
from typing import Any

from lighthouse_engine.domain.identifiers import (
    DatasetId,
    MaterializationId,
    ProfileId,
    validate_opaque_id,
)
from lighthouse_engine.domain.profiling import (
    EXTENDED_PROFILING_PROFILE_VERSION,
    PROFILING_ALGORITHM_VERSION,
    SEMANTIC_PROFILING_ALGORITHM_VERSION,
    CardinalityProfile,
    ColumnSemanticProfile,
    ColumnStructuralProfile,
    DatasetDuplicateSummary,
    DatasetStructuralSummary,
    ExtendedProfileResult,
    validate_extended_profile_payload_contract,
)
from lighthouse_engine.errors import DataIntegrityError, InvalidInputError, LighthouseError

QUALITY_METRIC_REGISTRY_VERSION = "quality_metric_registry_v1"
QUALITY_ASSESSMENT_CONFIG_VERSION = "quality_assessment_config_v1"
QUALITY_ASSESSMENT_ALGORITHM_VERSION = "aggregate_expectation_assessment_v1"
QUALITY_ASSESSMENT_RESULT_VERSION = "quality_assessment_result_v1"

SUPPORTED_PROFILING_ALGORITHM_VERSION = SEMANTIC_PROFILING_ALGORITHM_VERSION
SUPPORTED_PROFILING_RESULT_SCHEMA_VERSION = EXTENDED_PROFILING_PROFILE_VERSION

MAX_EXPECTATIONS_PER_ASSESSMENT = 128
MAX_RULE_ID_UTF8_BYTES = 64
MAX_RULE_LABEL_UTF8_BYTES = 256
MAX_COLUMN_NAME_UTF8_BYTES = 4_096
MAX_SERIALIZED_ASSESSMENT_CONFIG_BYTES = 262_144
MAX_RATIO_THRESHOLD_FRACTIONAL_DIGITS = 12
MAX_COUNT_THRESHOLD = 1_000_000_000

_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}\Z")
_ASCII_DECIMAL_RE = re.compile(r"^[+-]?\d+(?:\.\d+)?\Z", re.ASCII)
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f-\x9f]")

_CONFIG_ALLOWED_KEYS = frozenset({"config_version", "metric_registry_version", "expectations"})
_EXPECTATION_ALLOWED_KEYS = frozenset(
    {
        "rule_id",
        "metric_id",
        "scope",
        "column_name",
        "population",
        "operator",
        "threshold",
        "severity",
        "label",
    }
)


class QualityDimension(StrEnum):
    """Recognized data quality dimensions."""

    COMPLETENESS = "completeness"
    UNIQUENESS = "uniqueness"
    VALIDITY = "validity"
    CONSISTENCY = "consistency"
    ACCURACY = "accuracy"
    TIMELINESS = "timeliness"


QUALITY_DIMENSION_SUPPORT: Mapping[QualityDimension, bool] = MappingProxyType(
    {
        QualityDimension.COMPLETENESS: True,
        QualityDimension.UNIQUENESS: True,
        QualityDimension.VALIDITY: True,
        QualityDimension.CONSISTENCY: True,
        QualityDimension.ACCURACY: False,
        QualityDimension.TIMELINESS: False,
    }
)


class QualityMetricScope(StrEnum):
    """Supported assessment target scopes."""

    DATASET = "dataset"
    COLUMN = "column"


class QualityMetricUnit(StrEnum):
    """Exact measurement units."""

    COUNT = "count"
    RATIO = "ratio"


class QualityPopulation(StrEnum):
    """Explicit measurement populations reconciled with profiling semantics."""

    DATASET_CANONICAL_CELLS = "dataset_canonical_cells"
    DATASET_COMPLETE_ROWS = "dataset_complete_rows"
    COLUMN_CANONICAL_CELLS = "column_canonical_cells"
    COLUMN_NON_NULL_STRINGS = "column_non_null_strings"
    COLUMN_NON_BLANK_VALUES = "column_non_blank_values"
    COLUMN_SEMANTIC_ELIGIBLE_VALUES = "column_semantic_eligible_values"
    COLUMN_ISO_DATE_SHAPED_VALUES = "column_iso_date_shaped_values"
    COLUMN_SLASH_DATE_SHAPED_VALUES = "column_slash_date_shaped_values"
    COLUMN_NUMERIC_INTEGER_CANDIDATES = "column_numeric_integer_candidates"
    COLUMN_NUMERIC_SUPPORTED_CANDIDATES = "column_numeric_supported_candidates"


class MeasurementAvailability(StrEnum):
    """Explicit availability state distinguishing measured, undefined, and missing evidence."""

    AVAILABLE = "available"
    UNDEFINED_ZERO_DENOMINATOR = "undefined_zero_denominator"
    EVIDENCE_UNAVAILABLE = "evidence_unavailable"


class ExpectationOperator(StrEnum):
    """Controlled built-in comparison operators (not evaluated in Part 3.2.1)."""

    EQ = "eq"
    NE = "ne"
    GT = "gt"
    GTE = "gte"
    LT = "lt"
    LTE = "lte"


class QualitySeverity(StrEnum):
    """Expectation severity classification."""

    CRITICAL = "critical"
    STANDARD = "standard"
    WARNING = "warning"
    INFORMATIONAL = "informational"


class RuleOutcomeStatus(StrEnum):
    """Future rule evaluation outcome statuses for Part 3.2.2."""

    PASS = "pass"
    FAIL = "fail"
    NOT_EVALUATED = "not_evaluated"


def _require_non_bool_int(value: Any, *, field_name: str, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise DataIntegrityError(
            f"{field_name} must be an integer >= {minimum}.",
            context={"field": field_name},
        )
    return value


def _require_sha256_hex(value: Any, *, field_name: str, error_cls: type[LighthouseError]) -> str:
    if not isinstance(value, str) or not _SHA256_HEX_RE.fullmatch(value):
        raise error_cls(
            f"{field_name} must be a 64-character lowercase SHA-256 hex digest.",
            context={"field": field_name},
        )
    return value


def _require_exact_column_name(column_name: Any) -> str:
    if not isinstance(column_name, str) or not column_name:
        raise InvalidInputError("Column scope requires a literal non-empty column_name.")
    if "\x00" in column_name or len(column_name.encode("utf-8")) > MAX_COLUMN_NAME_UTF8_BYTES:
        raise InvalidInputError("column_name exceeds supported UTF-8 bounds or contains null.")
    return column_name


def _validate_rule_label(label: Any) -> str | None:
    if label is None:
        return None
    if not isinstance(label, str):
        raise InvalidInputError("Optional expectation label must be a string.")
    if (
        not label
        or not label.strip()
        or _CONTROL_CHAR_RE.search(label) is not None
        or len(label.encode("utf-8")) > MAX_RULE_LABEL_UTF8_BYTES
    ):
        raise InvalidInputError(
            "Expectation label must be non-empty safe text within 256 UTF-8 bytes."
        )
    return label


def _canonical_json_bytes(payload: Mapping[str, Any]) -> bytes:
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


@dataclass(frozen=True, slots=True)
class ExactRatio:
    """Exact non-negative rational measurement bound in [0, 1]."""

    numerator: int
    denominator: int

    def __post_init__(self) -> None:
        num = _require_non_bool_int(self.numerator, field_name="numerator", minimum=0)
        den = _require_non_bool_int(self.denominator, field_name="denominator", minimum=1)
        if num > den:
            raise DataIntegrityError("Bounded ratio numerator cannot exceed denominator.")

    @property
    def as_fraction(self) -> Fraction:
        """Exact rational representation for comparison without binary float rounding."""
        return Fraction(self.numerator, self.denominator)

    def to_canonical_dict(self) -> dict[str, int]:
        return {"numerator": self.numerator, "denominator": self.denominator}


@dataclass(frozen=True, slots=True)
class QualityThreshold:
    """Normalized exact numerical threshold for count or ratio expectations."""

    unit: QualityMetricUnit
    canonical_value: str
    count_value: int | None = None
    decimal_value: Decimal | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.unit, QualityMetricUnit):
            raise InvalidInputError("Threshold unit must be a valid QualityMetricUnit.")
        if self.unit == QualityMetricUnit.COUNT:
            if (
                isinstance(self.count_value, bool)
                or not isinstance(self.count_value, int)
                or not 0 <= self.count_value <= MAX_COUNT_THRESHOLD
            ):
                raise InvalidInputError("Count threshold must be a bounded non-negative integer.")
            if self.decimal_value is not None or self.canonical_value != str(self.count_value):
                raise InvalidInputError("Count threshold canonical representation is inconsistent.")
        else:
            if self.count_value is not None or self.decimal_value is None:
                raise InvalidInputError("Ratio threshold requires an exact Decimal value.")
            normalized = normalize_ratio_threshold_decimal(self.decimal_value)
            if self.canonical_value != normalized:
                raise InvalidInputError("Ratio threshold canonical representation is inconsistent.")

    @classmethod
    def from_raw(cls, raw_value: Any, *, unit: QualityMetricUnit) -> QualityThreshold:
        """Parse and canonicalize a raw threshold strictly according to metric unit."""
        if unit == QualityMetricUnit.COUNT:
            if (
                isinstance(raw_value, bool)
                or not isinstance(raw_value, int)
                or not 0 <= raw_value <= MAX_COUNT_THRESHOLD
            ):
                raise InvalidInputError(
                    "Count thresholds must be integers between 0 and 1,000,000,000."
                )
            return cls(unit=unit, canonical_value=str(raw_value), count_value=raw_value)

        dec = parse_exact_ratio_threshold(raw_value)
        canonical = normalize_ratio_threshold_decimal(dec)
        return cls(unit=unit, canonical_value=canonical, decimal_value=Decimal(canonical))


def parse_exact_ratio_threshold(raw_value: Any) -> Decimal:
    """Parse an exact ratio threshold in [0, 1] without float or exponential ambiguity."""
    if isinstance(raw_value, bool) or isinstance(raw_value, float):
        raise InvalidInputError(
            "Ratio thresholds must use exact decimal strings, Decimal, or integers 0/1."
        )
    if isinstance(raw_value, int):
        if raw_value not in (0, 1):
            raise InvalidInputError("Integer ratio thresholds must be 0 or 1.")
        return Decimal(raw_value)
    if isinstance(raw_value, str):
        if not _ASCII_DECIMAL_RE.fullmatch(raw_value):
            raise InvalidInputError(
                "Ratio threshold string must be finite non-scientific ASCII decimal syntax."
            )
        if "." in raw_value:
            frac = raw_value.split(".", 1)[1]
            if len(frac) > MAX_RATIO_THRESHOLD_FRACTIONAL_DIGITS:
                raise InvalidInputError(
                    "Ratio threshold exceeds maximum 12 fractional decimal digits."
                )
        try:
            dec = Decimal(raw_value)
        except InvalidOperation as exc:
            raise InvalidInputError("Invalid decimal ratio threshold.") from exc
    elif isinstance(raw_value, Decimal):
        if not raw_value.is_finite():
            raise InvalidInputError("Ratio threshold must be finite.")
        exponent = raw_value.as_tuple().exponent
        if not isinstance(exponent, int):
            raise InvalidInputError("Ratio threshold must be finite.")
        if exponent > 0:
            raise InvalidInputError(
                "Exponential ratio threshold representations are not supported."
            )
        if -exponent > MAX_RATIO_THRESHOLD_FRACTIONAL_DIGITS:
            raise InvalidInputError("Ratio threshold exceeds maximum 12 fractional decimal digits.")
        dec = raw_value
    else:
        raise InvalidInputError("Unsupported ratio threshold type.")

    if not dec.is_finite() or dec < Decimal("0") or dec > Decimal("1"):
        raise InvalidInputError("Ratio threshold must lie within [0, 1].")
    return dec


def normalize_ratio_threshold_decimal(dec: Decimal) -> str:
    """Format valid Decimal in [0, 1] canonically so 0.950 == 0.95 and -0 == 0."""
    if dec == 0:
        return "0"
    fixed = format(dec, "f")
    if "." in fixed:
        fixed = fixed.rstrip("0").rstrip(".")
    return fixed or "0"


@dataclass(frozen=True, slots=True)
class QualityEvidenceIdentity:
    """Trusted lineage and integrity boundary assertions supplied by application layer."""

    dataset_id: DatasetId
    materialization_id: MaterializationId
    profile_id: ProfileId
    profile_identity_fingerprint: str
    profile_result_sha256: str
    canonical_schema_fingerprint: str
    profiling_configuration_fingerprint: str
    profiling_algorithm_version: str
    profiling_result_schema_version: str
    profile_result_digest_verified: bool = False
    storage_ownership_verified: bool = False
    canonical_artifact_integrity_verified: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.dataset_id, DatasetId):
            raise InvalidInputError("dataset_id must be a validated DatasetId.")
        if not isinstance(self.materialization_id, MaterializationId):
            raise InvalidInputError("materialization_id must be a validated MaterializationId.")
        if not isinstance(self.profile_id, ProfileId):
            raise InvalidInputError("profile_id must be a validated ProfileId.")
        for fname, val in (
            ("profile_identity_fingerprint", self.profile_identity_fingerprint),
            ("profile_result_sha256", self.profile_result_sha256),
            ("canonical_schema_fingerprint", self.canonical_schema_fingerprint),
            ("profiling_configuration_fingerprint", self.profiling_configuration_fingerprint),
        ):
            _require_sha256_hex(val, field_name=fname, error_cls=DataIntegrityError)
        for flag_name, flag_val in (
            ("profile_result_digest_verified", self.profile_result_digest_verified),
            ("storage_ownership_verified", self.storage_ownership_verified),
            ("canonical_artifact_integrity_verified", self.canonical_artifact_integrity_verified),
        ):
            if not isinstance(flag_val, bool):
                raise InvalidInputError(f"{flag_name} must be a boolean.")

    @property
    def trust_boundary_level(self) -> str:
        if (
            self.profile_result_digest_verified
            and self.storage_ownership_verified
            and self.canonical_artifact_integrity_verified
        ):
            return "full_storage_and_artifact_verified"
        if self.profile_result_digest_verified and self.storage_ownership_verified:
            return "persisted_profile_and_ownership_verified"
        return "in_memory_aggregate_validated_only"


@dataclass(frozen=True, slots=True)
class QualityEvidenceBundle:
    """Validated in-memory aggregate profiling evidence paired with explicit identity."""

    identity: QualityEvidenceIdentity
    profile: ExtendedProfileResult
    column_names: tuple[str, ...]
    _structural_by_name: Mapping[str, ColumnStructuralProfile]
    _semantic_by_name: Mapping[str, ColumnSemanticProfile]


@dataclass(frozen=True, slots=True)
class QualityMeasurement:
    """Exact measurement extracted from validated profile aggregates."""

    metric_id: str
    scope: QualityMetricScope
    column_name: str | None
    population: QualityPopulation
    unit: QualityMetricUnit
    availability: MeasurementAvailability
    count_value: int | None
    ratio_value: ExactRatio | None
    numerator: int | None
    denominator: int | None
    explanation_code: str

    def __post_init__(self) -> None:
        if self.unit == QualityMetricUnit.COUNT:
            if self.availability == MeasurementAvailability.AVAILABLE:
                _require_non_bool_int(self.count_value, field_name="count_value", minimum=0)
            elif self.count_value is not None:
                raise DataIntegrityError("Unavailable count metric cannot provide count_value.")
            if self.ratio_value is not None:
                raise DataIntegrityError("Count metric cannot contain ratio_value.")
        else:
            if self.count_value is not None:
                raise DataIntegrityError("Ratio metric cannot contain count_value.")
            num = _require_non_bool_int(self.numerator, field_name="numerator", minimum=0)
            den = _require_non_bool_int(self.denominator, field_name="denominator", minimum=0)
            if self.availability == MeasurementAvailability.AVAILABLE:
                if den == 0 or self.ratio_value is None:
                    raise DataIntegrityError("Available ratio requires positive denominator.")
                if (self.ratio_value.numerator, self.ratio_value.denominator) != (num, den):
                    raise DataIntegrityError("Ratio value disagrees with numerator/denominator.")
            elif self.availability == MeasurementAvailability.UNDEFINED_ZERO_DENOMINATOR:
                if den != 0 or num != 0 or self.ratio_value is not None:
                    raise DataIntegrityError(
                        "Undefined zero-denominator ratio must preserve numerator=0, denominator=0."
                    )


@dataclass(frozen=True, slots=True)
class QualityObservation:
    """Descriptive, non-penalizing observation anchored to profile evidence."""

    metric_id: str
    dimension: QualityDimension
    scope: QualityMetricScope
    column_name: str | None
    population: QualityPopulation
    unit: QualityMetricUnit
    measurement: QualityMeasurement
    evidence_profile_id: ProfileId
    evidence_identity_fingerprint: str
    interpretation: str
    explanation_code: str


@dataclass(frozen=True, slots=True)
class QualityObservationSet:
    """Complete deterministic set of dataset and column quality observations."""

    registry_version: str
    identity: QualityEvidenceIdentity
    observations: tuple[QualityObservation, ...]


MetricExtractorFn = Callable[
    [QualityEvidenceBundle, QualityMetricScope, str | None, QualityPopulation],
    QualityMeasurement,
]


@dataclass(frozen=True, slots=True)
class QualityMetricDefinition:
    """Versioned definition of one built-in quality metric."""

    metric_id: str
    label: str
    dimension: QualityDimension
    scope: QualityMetricScope
    unit: QualityMetricUnit
    supported_populations: tuple[QualityPopulation, ...]
    source_evidence_fields: tuple[str, ...]
    expected_range_description: str
    interpretation: str
    limitations: str
    supported_operators: tuple[ExpectationOperator, ...] = tuple(ExpectationOperator)
    registry_version: str = QUALITY_METRIC_REGISTRY_VERSION


def _count_measurement(
    *,
    metric_id: str,
    scope: QualityMetricScope,
    column_name: str | None,
    population: QualityPopulation,
    value: int | None,
    denominator: int,
    explanation_code: str = "EXACT_AGGREGATE_COUNT",
) -> QualityMeasurement:
    if value is None:
        return QualityMeasurement(
            metric_id=metric_id,
            scope=scope,
            column_name=column_name,
            population=population,
            unit=QualityMetricUnit.COUNT,
            availability=MeasurementAvailability.EVIDENCE_UNAVAILABLE,
            count_value=None,
            ratio_value=None,
            numerator=None,
            denominator=denominator,
            explanation_code=explanation_code,
        )
    count = _require_non_bool_int(value, field_name=metric_id, minimum=0)
    return QualityMeasurement(
        metric_id=metric_id,
        scope=scope,
        column_name=column_name,
        population=population,
        unit=QualityMetricUnit.COUNT,
        availability=MeasurementAvailability.AVAILABLE,
        count_value=count,
        ratio_value=None,
        numerator=count,
        denominator=denominator,
        explanation_code=explanation_code,
    )


def _ratio_measurement(
    *,
    metric_id: str,
    scope: QualityMetricScope,
    column_name: str | None,
    population: QualityPopulation,
    numerator: int,
    denominator: int,
) -> QualityMeasurement:
    num = _require_non_bool_int(numerator, field_name=f"{metric_id}.numerator", minimum=0)
    den = _require_non_bool_int(denominator, field_name=f"{metric_id}.denominator", minimum=0)
    if den == 0:
        if num != 0:
            raise DataIntegrityError("Ratio numerator must be zero when denominator is zero.")
        return QualityMeasurement(
            metric_id=metric_id,
            scope=scope,
            column_name=column_name,
            population=population,
            unit=QualityMetricUnit.RATIO,
            availability=MeasurementAvailability.UNDEFINED_ZERO_DENOMINATOR,
            count_value=None,
            ratio_value=None,
            numerator=0,
            denominator=0,
            explanation_code="ZERO_DENOMINATOR",
        )
    if num > den:
        raise DataIntegrityError("Bounded ratio numerator cannot exceed denominator.")
    return QualityMeasurement(
        metric_id=metric_id,
        scope=scope,
        column_name=column_name,
        population=population,
        unit=QualityMetricUnit.RATIO,
        availability=MeasurementAvailability.AVAILABLE,
        count_value=None,
        ratio_value=ExactRatio(numerator=num, denominator=den),
        numerator=num,
        denominator=den,
        explanation_code="EXACT_POPULATION_RATIO",
    )


def _col_pair(
    bundle: QualityEvidenceBundle,
    column_name: str | None,
) -> tuple[ColumnStructuralProfile, ColumnSemanticProfile]:
    col = _require_exact_column_name(column_name)
    if col not in bundle._structural_by_name or col not in bundle._semantic_by_name:
        raise InvalidInputError("Requested column was not found in validated profile evidence.")
    return bundle._structural_by_name[col], bundle._semantic_by_name[col]


def _build_metric_registry() -> tuple[
    dict[str, QualityMetricDefinition], dict[str, MetricExtractorFn]
]:
    defs: dict[str, QualityMetricDefinition] = {}
    extractors: dict[str, MetricExtractorFn] = {}

    def register(defn: QualityMetricDefinition, fn: MetricExtractorFn) -> None:
        if defn.metric_id in defs:
            raise AssertionError(f"Duplicate metric_id: {defn.metric_id}")
        defs[defn.metric_id] = defn
        extractors[defn.metric_id] = fn

    def _mk_ds_count(mid: str, fn: Callable[[DatasetStructuralSummary], int]) -> MetricExtractorFn:
        def _extract(
            b: QualityEvidenceBundle,
            sc: QualityMetricScope,
            cn: str | None,
            pop: QualityPopulation,
        ) -> QualityMeasurement:
            ds = b.profile.structural_profile.dataset
            return _count_measurement(
                metric_id=mid,
                scope=sc,
                column_name=None,
                population=pop,
                value=fn(ds),
                denominator=ds.total_cells,
            )

        return _extract

    def _mk_ds_ratio(mid: str, fn: Callable[[DatasetStructuralSummary], int]) -> MetricExtractorFn:
        def _extract(
            b: QualityEvidenceBundle,
            sc: QualityMetricScope,
            cn: str | None,
            pop: QualityPopulation,
        ) -> QualityMeasurement:
            ds = b.profile.structural_profile.dataset
            return _ratio_measurement(
                metric_id=mid,
                scope=sc,
                column_name=None,
                population=pop,
                numerator=fn(ds),
                denominator=ds.total_cells,
            )

        return _extract

    def _mk_col_count(mid: str, fn: Callable[[ColumnStructuralProfile], int]) -> MetricExtractorFn:
        def _extract(
            b: QualityEvidenceBundle,
            sc: QualityMetricScope,
            cn: str | None,
            pop: QualityPopulation,
        ) -> QualityMeasurement:
            st = _col_pair(b, cn)[0]
            return _count_measurement(
                metric_id=mid,
                scope=sc,
                column_name=st.column_name,
                population=pop,
                value=fn(st),
                denominator=st.total_rows,
            )

        return _extract

    def _mk_col_ratio(mid: str, fn: Callable[[ColumnStructuralProfile], int]) -> MetricExtractorFn:
        def _extract(
            b: QualityEvidenceBundle,
            sc: QualityMetricScope,
            cn: str | None,
            pop: QualityPopulation,
        ) -> QualityMeasurement:
            st = _col_pair(b, cn)[0]
            return _ratio_measurement(
                metric_id=mid,
                scope=sc,
                column_name=st.column_name,
                population=pop,
                numerator=fn(st),
                denominator=st.total_rows,
            )

        return _extract

    def _mk_dup_count(mid: str, fn: Callable[[DatasetDuplicateSummary], int]) -> MetricExtractorFn:
        def _extract(
            b: QualityEvidenceBundle,
            sc: QualityMetricScope,
            cn: str | None,
            pop: QualityPopulation,
        ) -> QualityMeasurement:
            dd = b.profile.dataset_duplicates
            return _count_measurement(
                metric_id=mid,
                scope=sc,
                column_name=None,
                population=pop,
                value=fn(dd),
                denominator=dd.total_rows,
            )

        return _extract

    def _mk_dup_ratio(mid: str, fn: Callable[[DatasetDuplicateSummary], int]) -> MetricExtractorFn:
        def _extract(
            b: QualityEvidenceBundle,
            sc: QualityMetricScope,
            cn: str | None,
            pop: QualityPopulation,
        ) -> QualityMeasurement:
            dd = b.profile.dataset_duplicates
            return _ratio_measurement(
                metric_id=mid,
                scope=sc,
                column_name=None,
                population=pop,
                numerator=fn(dd),
                denominator=dd.total_rows,
            )

        return _extract

    # --- Dataset structural presence (14 metrics) ---
    ds_presence_specs: tuple[
        tuple[str, str, str, str, Callable[[DatasetStructuralSummary], int]], ...
    ] = (
        (
            "non_null",
            "Non-null",
            "total_cells - total_null_count",
            "Observed canonical cells that are not SQLite/Parquet null; includes blanks.",
            lambda ds: ds.total_cells - ds.total_null_count,
        ),
        (
            "non_blank",
            "Non-blank",
            "total_non_blank_count",
            "Observed canonical cells with non-whitespace characters.",
            lambda ds: ds.total_non_blank_count,
        ),
        (
            "marker_excluding_presence",
            "Marker-excluding presence",
            "total_non_blank_count - total_potential_missing_marker_count",
            "Non-blank cells excluding configured ASCII potential missing markers.",
            lambda ds: ds.total_non_blank_count - ds.total_potential_missing_marker_count,
        ),
        (
            "null",
            "Null",
            "total_null_count",
            "Canonical null cells.",
            lambda ds: ds.total_null_count,
        ),
        (
            "empty_string",
            "Empty string",
            "total_empty_string_count",
            "Non-null zero-length canonical strings.",
            lambda ds: ds.total_empty_string_count,
        ),
        (
            "whitespace_only",
            "Whitespace-only",
            "total_whitespace_only_count",
            "Non-empty strings containing only Unicode White_Space characters.",
            lambda ds: ds.total_whitespace_only_count,
        ),
        (
            "potential_missing_marker",
            "Potential missing marker",
            "total_potential_missing_marker_count",
            "Non-blank values matching configured ASCII marker tokens (observational only).",
            lambda ds: ds.total_potential_missing_marker_count,
        ),
    )

    for suffix, title, field_expr, interp, num_fn in ds_presence_specs:
        count_id = f"dataset.{suffix}_count"
        rate_id = f"dataset.{suffix}_rate"
        register(
            QualityMetricDefinition(
                metric_id=count_id,
                label=f"Dataset {title} cell count",
                dimension=QualityDimension.COMPLETENESS,
                scope=QualityMetricScope.DATASET,
                unit=QualityMetricUnit.COUNT,
                supported_populations=(QualityPopulation.DATASET_CANONICAL_CELLS,),
                source_evidence_fields=(
                    f"structural_profile.dataset.{field_expr}",
                    "structural_profile.dataset.total_cells",
                ),
                expected_range_description="Integer >= 0",
                interpretation=interp,
                limitations="Presence observation does not imply optional fields are defective.",
            ),
            _mk_ds_count(count_id, num_fn),
        )
        register(
            QualityMetricDefinition(
                metric_id=rate_id,
                label=f"Dataset {title} cell rate",
                dimension=QualityDimension.COMPLETENESS,
                scope=QualityMetricScope.DATASET,
                unit=QualityMetricUnit.RATIO,
                supported_populations=(QualityPopulation.DATASET_CANONICAL_CELLS,),
                source_evidence_fields=(
                    f"structural_profile.dataset.{field_expr}",
                    "structural_profile.dataset.total_cells",
                ),
                expected_range_description="[0, 1] rational; undefined when total_cells == 0",
                interpretation=interp,
                limitations="Undefined when dataset has 0 cells; presence does not prove fitness.",
            ),
            _mk_ds_ratio(rate_id, num_fn),
        )

    # --- Column structural presence (14 metrics) ---
    col_presence_specs: tuple[
        tuple[str, str, str, str, Callable[[ColumnStructuralProfile], int]], ...
    ] = (
        (
            "non_null",
            "Non-null",
            "total_rows - null_count",
            "Column cells that are not null.",
            lambda c: c.total_rows - c.null_count,
        ),
        (
            "non_blank",
            "Non-blank",
            "non_blank_count",
            "Column cells containing non-whitespace characters.",
            lambda c: c.non_blank_count,
        ),
        (
            "marker_excluding_presence",
            "Marker-excluding presence",
            "non_blank_count - potential_missing_marker_count",
            "Non-blank column values excluding configured ASCII markers.",
            lambda c: c.non_blank_count - c.potential_missing_marker_count,
        ),
        ("null", "Null", "null_count", "Canonical null cells in column.", lambda c: c.null_count),
        (
            "empty_string",
            "Empty string",
            "empty_string_count",
            "Non-null zero-length strings in column.",
            lambda c: c.empty_string_count,
        ),
        (
            "whitespace_only",
            "Whitespace-only",
            "whitespace_only_count",
            "Unicode White_Space-only strings in column.",
            lambda c: c.whitespace_only_count,
        ),
        (
            "potential_missing_marker",
            "Potential missing marker",
            "potential_missing_marker_count",
            "Column values matching configured ASCII missing markers (observational only).",
            lambda c: c.potential_missing_marker_count,
        ),
    )

    for suffix, title, field_expr, interp, cnum_fn in col_presence_specs:
        count_id = f"column.{suffix}_count"
        rate_id = f"column.{suffix}_rate"
        register(
            QualityMetricDefinition(
                metric_id=count_id,
                label=f"Column {title} cell count",
                dimension=QualityDimension.COMPLETENESS,
                scope=QualityMetricScope.COLUMN,
                unit=QualityMetricUnit.COUNT,
                supported_populations=(QualityPopulation.COLUMN_CANONICAL_CELLS,),
                source_evidence_fields=(
                    f"structural_profile.columns[].{field_expr}",
                    "structural_profile.columns[].total_rows",
                ),
                expected_range_description="Integer >= 0",
                interpretation=interp,
                limitations="Presence observation does not assume column values are mandatory.",
            ),
            _mk_col_count(count_id, cnum_fn),
        )
        register(
            QualityMetricDefinition(
                metric_id=rate_id,
                label=f"Column {title} cell rate",
                dimension=QualityDimension.COMPLETENESS,
                scope=QualityMetricScope.COLUMN,
                unit=QualityMetricUnit.RATIO,
                supported_populations=(QualityPopulation.COLUMN_CANONICAL_CELLS,),
                source_evidence_fields=(
                    f"structural_profile.columns[].{field_expr}",
                    "structural_profile.columns[].total_rows",
                ),
                expected_range_description="[0, 1] rational; undefined when total_rows == 0",
                interpretation=interp,
                limitations="Undefined on 0-row datasets.",
            ),
            _mk_col_ratio(rate_id, cnum_fn),
        )

    # --- Dataset complete-row duplicates (10 metrics) ---
    dup_count_specs: tuple[
        tuple[str, str, str, str, Callable[[DatasetDuplicateSummary], int]], ...
    ] = (
        (
            "dataset.row_count",
            "Dataset row count",
            "total_rows",
            "Total canonical rows.",
            lambda d: d.total_rows,
        ),
        (
            "dataset.distinct_row_count",
            "Dataset distinct row count",
            "distinct_rows",
            "Count of exact distinct canonical complete rows.",
            lambda d: d.distinct_rows,
        ),
        (
            "dataset.singleton_row_count",
            "Dataset singleton row count",
            "singleton_rows",
            "Count of complete rows appearing exactly once.",
            lambda d: d.singleton_rows,
        ),
        (
            "dataset.duplicate_group_count",
            "Dataset duplicate group count",
            "duplicate_groups",
            "Count of distinct row patterns occurring >= 2 times.",
            lambda d: d.duplicate_groups,
        ),
        (
            "dataset.duplicate_affected_row_count",
            "Dataset duplicate-affected row count",
            "rows_in_duplicate_groups",
            "Total rows belonging to duplicate row groups (multiplicity >= 2).",
            lambda d: d.rows_in_duplicate_groups,
        ),
        (
            "dataset.excess_duplicate_row_count",
            "Dataset excess duplicate row count",
            "excess_duplicate_rows",
            "Rows above one representative per distinct row (total_rows - distinct_rows).",
            lambda d: d.excess_duplicate_rows,
        ),
    )
    for mid, lbl, fld, interp, dfn in dup_count_specs:
        register(
            QualityMetricDefinition(
                metric_id=mid,
                label=lbl,
                dimension=QualityDimension.UNIQUENESS,
                scope=QualityMetricScope.DATASET,
                unit=QualityMetricUnit.COUNT,
                supported_populations=(QualityPopulation.DATASET_COMPLETE_ROWS,),
                source_evidence_fields=(
                    f"dataset_duplicates.{fld}",
                    "dataset_duplicates.total_rows",
                ),
                expected_range_description="Integer >= 0",
                interpretation=interp,
                limitations="Exact canonical row equality; does not imply duplicates are errors.",
            ),
            _mk_dup_count(mid, dfn),
        )

    dup_ratio_specs: tuple[
        tuple[str, str, str, str, Callable[[DatasetDuplicateSummary], int]], ...
    ] = (
        (
            "dataset.distinct_row_ratio",
            "Dataset distinct row ratio",
            "distinct_rows",
            "distinct_rows / total_rows across complete canonical rows.",
            lambda d: d.distinct_rows,
        ),
        (
            "dataset.singleton_row_ratio",
            "Dataset singleton row ratio",
            "singleton_rows",
            "singleton_rows / total_rows across complete canonical rows.",
            lambda d: d.singleton_rows,
        ),
        (
            "dataset.duplicate_affected_row_ratio",
            "Dataset duplicate-affected row ratio",
            "rows_in_duplicate_groups",
            "rows_in_duplicate_groups / total_rows across complete canonical rows.",
            lambda d: d.rows_in_duplicate_groups,
        ),
        (
            "dataset.excess_duplicate_row_ratio",
            "Dataset excess duplicate row ratio",
            "excess_duplicate_rows",
            "excess_duplicate_rows / total_rows across complete canonical rows.",
            lambda d: d.excess_duplicate_rows,
        ),
    )
    for mid, lbl, fld, interp, dfn in dup_ratio_specs:
        register(
            QualityMetricDefinition(
                metric_id=mid,
                label=lbl,
                dimension=QualityDimension.UNIQUENESS,
                scope=QualityMetricScope.DATASET,
                unit=QualityMetricUnit.RATIO,
                supported_populations=(QualityPopulation.DATASET_COMPLETE_ROWS,),
                source_evidence_fields=(
                    f"dataset_duplicates.{fld}",
                    "dataset_duplicates.total_rows",
                ),
                expected_range_description="[0, 1] rational; undefined when total_rows == 0",
                interpretation=interp,
                limitations="Undefined on 0-row datasets; repeated rows may be legitimate.",
            ),
            _mk_dup_ratio(mid, dfn),
        )

    # --- Exact column cardinality (9 metrics across 2 explicit populations) ---
    card_pops = (
        QualityPopulation.COLUMN_CANONICAL_CELLS,
        QualityPopulation.COLUMN_SEMANTIC_ELIGIBLE_VALUES,
    )

    def _card_block(sem: ColumnSemanticProfile, pop: QualityPopulation) -> CardinalityProfile:
        if pop == QualityPopulation.COLUMN_CANONICAL_CELLS:
            return sem.cardinality_all_cells
        if pop == QualityPopulation.COLUMN_SEMANTIC_ELIGIBLE_VALUES:
            return sem.cardinality_semantic_eligible
        raise InvalidInputError("Unsupported cardinality population.")

    def _mk_card_count(mid: str, fn: Callable[[CardinalityProfile], int]) -> MetricExtractorFn:
        def _extract(
            b: QualityEvidenceBundle,
            sc: QualityMetricScope,
            cn: str | None,
            pop: QualityPopulation,
        ) -> QualityMeasurement:
            sem = _col_pair(b, cn)[1]
            cb = _card_block(sem, pop)
            return _count_measurement(
                metric_id=mid,
                scope=sc,
                column_name=sem.column_name,
                population=pop,
                value=fn(cb),
                denominator=cb.included_value_count,
            )

        return _extract

    def _mk_card_ratio(mid: str, fn: Callable[[CardinalityProfile], int]) -> MetricExtractorFn:
        def _extract(
            b: QualityEvidenceBundle,
            sc: QualityMetricScope,
            cn: str | None,
            pop: QualityPopulation,
        ) -> QualityMeasurement:
            sem = _col_pair(b, cn)[1]
            cb = _card_block(sem, pop)
            return _ratio_measurement(
                metric_id=mid,
                scope=sc,
                column_name=sem.column_name,
                population=pop,
                numerator=fn(cb),
                denominator=cb.included_value_count,
            )

        return _extract

    card_specs: tuple[
        tuple[str, str, QualityMetricUnit, str, str, Callable[[CardinalityProfile], int]], ...
    ] = (
        (
            "column.distinct_value_count",
            "Column distinct value count",
            QualityMetricUnit.COUNT,
            "distinct_value_count",
            "Exact distinct values within selected column population.",
            lambda cb: cb.distinct_value_count,
        ),
        (
            "column.distinctness_ratio",
            "Column distinctness ratio",
            QualityMetricUnit.RATIO,
            "distinct_value_count",
            "distinct_value_count / included_value_count (NOT singleton ratio).",
            lambda cb: cb.distinct_value_count,
        ),
        (
            "column.singleton_count",
            "Column singleton value count",
            QualityMetricUnit.COUNT,
            "singleton_value_count",
            "Distinct values occurring exactly once (distinct from distinct_value_count).",
            lambda cb: cb.singleton_value_count,
        ),
        (
            "column.singleton_ratio",
            "Column singleton value ratio",
            QualityMetricUnit.RATIO,
            "singleton_value_count",
            "singleton_value_count / included_value_count.",
            lambda cb: cb.singleton_value_count,
        ),
        (
            "column.repeated_group_count",
            "Column repeated group count",
            QualityMetricUnit.COUNT,
            "repeated_group_count",
            "Distinct values occurring >= 2 times.",
            lambda cb: cb.repeated_group_count,
        ),
        (
            "column.repeated_member_count",
            "Column repeated member count",
            QualityMetricUnit.COUNT,
            "values_in_repeated_groups",
            "Total occurrences belonging to repeated groups (multiplicity >= 2).",
            lambda cb: cb.values_in_repeated_groups,
        ),
        (
            "column.repeated_member_ratio",
            "Column repeated member ratio",
            QualityMetricUnit.RATIO,
            "values_in_repeated_groups",
            "values_in_repeated_groups / included_value_count.",
            lambda cb: cb.values_in_repeated_groups,
        ),
        (
            "column.excess_repeated_member_count",
            "Column excess repeated member count",
            QualityMetricUnit.COUNT,
            "excess_repeated_values",
            "Occurrences above one per distinct value (included - distinct).",
            lambda cb: cb.excess_repeated_values,
        ),
        (
            "column.excess_repeated_member_ratio",
            "Column excess repeated member ratio",
            QualityMetricUnit.RATIO,
            "excess_repeated_values",
            "excess_repeated_values / included_value_count.",
            lambda cb: cb.excess_repeated_values,
        ),
    )

    for mid, lbl, unit, fld, interp, cfn in card_specs:
        if unit == QualityMetricUnit.COUNT:
            register(
                QualityMetricDefinition(
                    metric_id=mid,
                    label=lbl,
                    dimension=QualityDimension.UNIQUENESS,
                    scope=QualityMetricScope.COLUMN,
                    unit=QualityMetricUnit.COUNT,
                    supported_populations=card_pops,
                    source_evidence_fields=(
                        f"columns[].cardinality_{{all_cells,semantic_eligible}}.{fld}",
                    ),
                    expected_range_description="Integer >= 0",
                    interpretation=interp,
                    limitations=(
                        "Caller must specify population; repeated values can be valid categories."
                    ),
                ),
                _mk_card_count(mid, cfn),
            )
        else:
            register(
                QualityMetricDefinition(
                    metric_id=mid,
                    label=lbl,
                    dimension=QualityDimension.UNIQUENESS,
                    scope=QualityMetricScope.COLUMN,
                    unit=QualityMetricUnit.RATIO,
                    supported_populations=card_pops,
                    source_evidence_fields=(
                        f"columns[].cardinality_{{all_cells,semantic_eligible}}.{fld}",
                        "columns[].cardinality_{all_cells,semantic_eligible}.included_value_count",
                    ),
                    expected_range_description="[0, 1] rational; undefined when included == 0",
                    interpretation=interp,
                    limitations="Undefined when selected population has 0 members.",
                ),
                _mk_card_ratio(mid, cfn),
            )

    def _mk_sem_count(
        mid: str, pfn: Callable[[ColumnSemanticProfile], tuple[int, int]]
    ) -> MetricExtractorFn:
        def _extract(
            b: QualityEvidenceBundle,
            sc: QualityMetricScope,
            cn: str | None,
            pop: QualityPopulation,
        ) -> QualityMeasurement:
            sem = _col_pair(b, cn)[1]
            num, den = pfn(sem)
            return _count_measurement(
                metric_id=mid,
                scope=sc,
                column_name=sem.column_name,
                population=pop,
                value=num,
                denominator=den,
            )

        return _extract

    def _mk_sem_ratio(
        mid: str, pfn: Callable[[ColumnSemanticProfile], tuple[int, int]]
    ) -> MetricExtractorFn:
        def _extract(
            b: QualityEvidenceBundle,
            sc: QualityMetricScope,
            cn: str | None,
            pop: QualityPopulation,
        ) -> QualityMeasurement:
            sem = _col_pair(b, cn)[1]
            num, den = pfn(sem)
            return _ratio_measurement(
                metric_id=mid,
                scope=sc,
                column_name=sem.column_name,
                population=pop,
                numerator=num,
                denominator=den,
            )

        return _extract

    # --- Representation observations (21 metrics) ---
    sem_rep_specs: tuple[
        tuple[
            str,
            str,
            QualityDimension,
            QualityPopulation,
            str,
            str,
            Callable[[ColumnSemanticProfile], tuple[int, int]],
        ],
        ...,
    ] = (
        (
            "integer_candidate",
            "Column integer candidate",
            QualityDimension.VALIDITY,
            QualityPopulation.COLUMN_SEMANTIC_ELIGIBLE_VALUES,
            "numeric.integer_candidate_count",
            "Values matching strict ASCII integer lexical grammar.",
            lambda s: (s.numeric.integer_candidate_count, s.semantic_eligible_count),
        ),
        (
            "fixed_point_candidate",
            "Column fixed-point candidate",
            QualityDimension.VALIDITY,
            QualityPopulation.COLUMN_SEMANTIC_ELIGIBLE_VALUES,
            "numeric.fixed_point_candidate_count",
            "Values matching strict ASCII fixed-point decimal grammar.",
            lambda s: (s.numeric.fixed_point_candidate_count, s.semantic_eligible_count),
        ),
        (
            "scientific_candidate",
            "Column scientific notation candidate",
            QualityDimension.VALIDITY,
            QualityPopulation.COLUMN_SEMANTIC_ELIGIBLE_VALUES,
            "numeric.scientific_candidate_count",
            "Values matching strict ASCII scientific notation grammar.",
            lambda s: (s.numeric.scientific_candidate_count, s.semantic_eligible_count),
        ),
        (
            "supported_numeric_candidate",
            "Column supported numeric candidate",
            QualityDimension.VALIDITY,
            QualityPopulation.COLUMN_SEMANTIC_ELIGIBLE_VALUES,
            "numeric.supported_numeric_candidate_count",
            "Union of integer, fixed-point, and scientific lexical candidates.",
            lambda s: (s.numeric.supported_numeric_candidate_count, s.semantic_eligible_count),
        ),
        (
            "boolean_candidate",
            "Column Boolean candidate",
            QualityDimension.VALIDITY,
            QualityPopulation.COLUMN_SEMANTIC_ELIGIBLE_VALUES,
            "boolean.candidate_count",
            "Values matching exact ASCII case-insensitive true/false tokens.",
            lambda s: (s.boolean.candidate_count, s.semantic_eligible_count),
        ),
        (
            "valid_iso_date",
            "Column valid ISO date candidate",
            QualityDimension.VALIDITY,
            QualityPopulation.COLUMN_ISO_DATE_SHAPED_VALUES,
            "dates.valid_iso_date_count",
            "ISO YYYY-MM-DD shaped values representing valid calendar dates.",
            lambda s: (s.dates.valid_iso_date_count, s.dates.iso_date_shape_count),
        ),
        (
            "invalid_iso_date_like",
            "Column invalid ISO date-like candidate",
            QualityDimension.VALIDITY,
            QualityPopulation.COLUMN_ISO_DATE_SHAPED_VALUES,
            "dates.invalid_iso_date_like_count",
            "ISO YYYY-MM-DD shaped values failing calendar validity.",
            lambda s: (s.dates.invalid_iso_date_like_count, s.dates.iso_date_shape_count),
        ),
        (
            "ambiguous_slash_date",
            "Column ambiguous slash date observation",
            QualityDimension.CONSISTENCY,
            QualityPopulation.COLUMN_SLASH_DATE_SHAPED_VALUES,
            "dates.ambiguous_date_count",
            "Slash dates valid under both DD/MM and MM/DD with distinct dates.",
            lambda s: (s.dates.ambiguous_date_count, s.dates.slash_date_shape_count),
        ),
        (
            "leading_zero_integer",
            "Column leading-zero integer observation",
            QualityDimension.CONSISTENCY,
            QualityPopulation.COLUMN_NUMERIC_INTEGER_CANDIDATES,
            "numeric.leading_zero_integer_candidate_count",
            "Integer-grammar tokens retaining leading zeros (possible identifiers).",
            lambda s: (
                s.numeric.leading_zero_integer_candidate_count,
                s.numeric.integer_candidate_count,
            ),
        ),
        (
            "signed_int64_out_of_range",
            "Column signed int64 range-risk observation",
            QualityDimension.CONSISTENCY,
            QualityPopulation.COLUMN_NUMERIC_INTEGER_CANDIDATES,
            "numeric.signed_int64_out_of_range_count",
            "Integer-grammar tokens outside signed 64-bit integer range.",
            lambda s: (
                s.numeric.signed_int64_out_of_range_count,
                s.numeric.integer_candidate_count,
            ),
        ),
        (
            "binary64_exact_integer_risk",
            "Column binary64 exact-integer risk observation",
            QualityDimension.CONSISTENCY,
            QualityPopulation.COLUMN_NUMERIC_INTEGER_CANDIDATES,
            "numeric.integer_above_binary64_exact_integer_range_count",
            "Integer-grammar tokens exceeding 2^53 exact binary64 integer range.",
            lambda s: (
                s.numeric.integer_above_binary64_exact_integer_range_count,
                s.numeric.integer_candidate_count,
            ),
        ),
    )

    for suffix, lbl_prefix, dim, pop_enum, src_fld, interp, pair_fn in sem_rep_specs:
        cid = f"column.{suffix}_count"
        rid = f"column.{suffix}_rate"
        den_desc = pop_enum.value
        register(
            QualityMetricDefinition(
                metric_id=cid,
                label=f"{lbl_prefix} count",
                dimension=dim,
                scope=QualityMetricScope.COLUMN,
                unit=QualityMetricUnit.COUNT,
                supported_populations=(pop_enum,),
                source_evidence_fields=(f"columns[].{src_fld}",),
                expected_range_description="Integer >= 0",
                interpretation=interp,
                limitations=(
                    "Lexical representation observation only; "
                    "not proof of corruption or business meaning."
                ),
            ),
            _mk_sem_count(cid, pair_fn),
        )
        register(
            QualityMetricDefinition(
                metric_id=rid,
                label=f"{lbl_prefix} rate",
                dimension=dim,
                scope=QualityMetricScope.COLUMN,
                unit=QualityMetricUnit.RATIO,
                supported_populations=(pop_enum,),
                source_evidence_fields=(f"columns[].{src_fld}",),
                expected_range_description=f"[0, 1] rational; undefined when {den_desc} == 0",
                interpretation=interp,
                limitations=f"Denominator is {den_desc}; undefined when 0.",
            ),
            _mk_sem_ratio(rid, pair_fn),
        )

    # --- Bounded string length observations (2 metrics) ---
    register(
        QualityMetricDefinition(
            metric_id="column.max_character_length",
            label="Column maximum character length",
            dimension=QualityDimension.VALIDITY,
            scope=QualityMetricScope.COLUMN,
            unit=QualityMetricUnit.COUNT,
            supported_populations=(QualityPopulation.COLUMN_NON_NULL_STRINGS,),
            source_evidence_fields=("columns[].length_statistics.maximum_character_length",),
            expected_range_description="Integer >= 0; unavailable when non-null string count == 0",
            interpretation="Maximum Unicode code-point count among non-null canonical strings.",
            limitations="Unavailable for all-null or 0-row columns.",
        ),
        lambda b, sc, cn, pop: (
            lambda sem: _count_measurement(
                metric_id="column.max_character_length",
                scope=sc,
                column_name=sem.column_name,
                population=pop,
                value=sem.length_statistics.maximum_character_length,
                denominator=sem.length_statistics.included_non_null_count,
                explanation_code=(
                    "LENGTH_POPULATION_EMPTY"
                    if sem.length_statistics.maximum_character_length is None
                    else "EXACT_AGGREGATE_COUNT"
                ),
            )
        )(_col_pair(b, cn)[1]),
    )
    register(
        QualityMetricDefinition(
            metric_id="column.max_utf8_byte_length",
            label="Column maximum UTF-8 byte length",
            dimension=QualityDimension.VALIDITY,
            scope=QualityMetricScope.COLUMN,
            unit=QualityMetricUnit.COUNT,
            supported_populations=(QualityPopulation.COLUMN_NON_NULL_STRINGS,),
            source_evidence_fields=("columns[].length_statistics.maximum_utf8_byte_length",),
            expected_range_description="Integer >= 0; unavailable when non-null string count == 0",
            interpretation="Maximum UTF-8 byte length among non-null canonical strings.",
            limitations="Unavailable for all-null or 0-row columns.",
        ),
        lambda b, sc, cn, pop: (
            lambda sem: _count_measurement(
                metric_id="column.max_utf8_byte_length",
                scope=sc,
                column_name=sem.column_name,
                population=pop,
                value=sem.length_statistics.maximum_utf8_byte_length,
                denominator=sem.length_statistics.included_non_null_count,
                explanation_code=(
                    "LENGTH_POPULATION_EMPTY"
                    if sem.length_statistics.maximum_utf8_byte_length is None
                    else "EXACT_AGGREGATE_COUNT"
                ),
            )
        )(_col_pair(b, cn)[1]),
    )

    return defs, extractors


_METRIC_DEFS_MUT, _METRIC_EXTRACTORS_MUT = _build_metric_registry()
QUALITY_METRIC_REGISTRY: Mapping[str, QualityMetricDefinition] = MappingProxyType(_METRIC_DEFS_MUT)


def get_metric_definition(metric_id: str) -> QualityMetricDefinition:
    """Return an authoritative metric definition or reject unknown/arbitrary expressions."""
    if not isinstance(metric_id, str) or metric_id not in QUALITY_METRIC_REGISTRY:
        raise InvalidInputError(
            "Requested metric identifier is not registered.",
            context={"metric_id": str(metric_id)[:64]},
        )
    return QUALITY_METRIC_REGISTRY[metric_id]


def resolve_metric_population(
    definition: QualityMetricDefinition,
    population: QualityPopulation | str | None,
) -> QualityPopulation:
    """Resolve and validate exact population against metric definition."""
    if population is None:
        if len(definition.supported_populations) == 1:
            return definition.supported_populations[0]
        raise InvalidInputError(
            "Explicit population selection is required for multi-population metrics.",
            context={"metric_id": definition.metric_id},
        )
    try:
        resolved = QualityPopulation(str(population))
    except ValueError as exc:
        raise InvalidInputError(
            "Unsupported quality measurement population.",
            context={"metric_id": definition.metric_id},
        ) from exc
    if resolved not in definition.supported_populations:
        raise InvalidInputError(
            "Selected population is invalid for the specified metric.",
            context={"metric_id": definition.metric_id, "population": resolved.value},
        )
    return resolved


def adapt_validated_profile_evidence(
    profile_payload_or_result: ExtendedProfileResult | Mapping[str, Any],
    *,
    identity: QualityEvidenceIdentity,
    expected_rows: int,
    expected_columns: tuple[str, ...],
) -> QualityEvidenceBundle:
    """Validate and adapt profiling evidence into a trusted in-memory quality bundle."""
    if not isinstance(identity, QualityEvidenceIdentity):
        raise InvalidInputError("identity must be a validated QualityEvidenceIdentity.")
    if identity.profiling_algorithm_version != SUPPORTED_PROFILING_ALGORITHM_VERSION:
        raise DataIntegrityError(
            "Unsupported or legacy profiling algorithm version for quality assessment."
        )
    if identity.profiling_result_schema_version != SUPPORTED_PROFILING_RESULT_SCHEMA_VERSION:
        raise DataIntegrityError(
            "Unsupported profiling result schema version for quality assessment."
        )
    if isinstance(profile_payload_or_result, ExtendedProfileResult):
        raw_payload: Any = profile_payload_or_result.to_canonical_dict()
    elif isinstance(profile_payload_or_result, Mapping):
        raw_payload = dict(profile_payload_or_result)
    else:
        raise DataIntegrityError("Profiling evidence must be an ExtendedProfileResult or mapping.")

    try:
        validated = validate_extended_profile_payload_contract(
            raw_payload,
            expected_rows=expected_rows,
            expected_columns=expected_columns,
            configuration_fingerprint=identity.profiling_configuration_fingerprint,
        )
    except (DataIntegrityError, InvalidInputError, KeyError, TypeError, ValueError) as exc:
        raise DataIntegrityError(str(exc)) from exc
    if validated.structural_profile.algorithm_version != PROFILING_ALGORITHM_VERSION:
        raise DataIntegrityError("Structural sub-profile algorithm version mismatch.")
    if not (
        validated.coverage.full_dataset_coverage
        and validated.structural_profile.coverage.full_dataset_coverage
    ):
        raise DataIntegrityError("Quality assessment requires verified full-dataset coverage.")

    col_names = tuple(col.column_name for col in validated.columns)
    structural_by_name = {col.column_name: col for col in validated.structural_profile.columns}
    semantic_by_name = {col.column_name: col for col in validated.columns}
    return QualityEvidenceBundle(
        identity=identity,
        profile=validated,
        column_names=col_names,
        _structural_by_name=MappingProxyType(structural_by_name),
        _semantic_by_name=MappingProxyType(semantic_by_name),
    )


def extract_quality_measurement(
    bundle: QualityEvidenceBundle,
    *,
    metric_id: str,
    scope: QualityMetricScope,
    column_name: str | None = None,
    population: QualityPopulation | None = None,
) -> QualityMeasurement:
    """Extract one authoritative bounded measurement from validated profile evidence."""
    defn = get_metric_definition(metric_id)
    if scope != defn.scope:
        raise InvalidInputError(
            "Requested scope is invalid for the specified quality metric.",
            context={"metric_id": defn.metric_id, "scope": scope.value},
        )
    resolved_pop = resolve_metric_population(defn, population)
    if scope == QualityMetricScope.DATASET and column_name is not None:
        raise InvalidInputError("Dataset-scoped metric must not specify a column_name.")
    if scope == QualityMetricScope.COLUMN:
        _require_exact_column_name(column_name)
    extractor = _METRIC_EXTRACTORS_MUT[defn.metric_id]
    return extractor(bundle, scope, column_name, resolved_pop)


def observe_quality_evidence(bundle: QualityEvidenceBundle) -> QualityObservationSet:
    """Produce non-penalizing dataset and column observations across all registered metrics."""
    observations: list[QualityObservation] = []
    ordered_defs = sorted(QUALITY_METRIC_REGISTRY.values(), key=lambda d: d.metric_id)

    for defn in ordered_defs:
        if defn.scope != QualityMetricScope.DATASET:
            continue
        for pop in defn.supported_populations:
            meas = extract_quality_measurement(
                bundle, metric_id=defn.metric_id, scope=defn.scope, population=pop
            )
            observations.append(
                QualityObservation(
                    metric_id=defn.metric_id,
                    dimension=defn.dimension,
                    scope=defn.scope,
                    column_name=None,
                    population=pop,
                    unit=defn.unit,
                    measurement=meas,
                    evidence_profile_id=bundle.identity.profile_id,
                    evidence_identity_fingerprint=bundle.identity.profile_identity_fingerprint,
                    interpretation=defn.interpretation,
                    explanation_code=meas.explanation_code,
                )
            )

    for col_name in bundle.column_names:
        for defn in ordered_defs:
            if defn.scope != QualityMetricScope.COLUMN:
                continue
            for pop in defn.supported_populations:
                meas = extract_quality_measurement(
                    bundle,
                    metric_id=defn.metric_id,
                    scope=defn.scope,
                    column_name=col_name,
                    population=pop,
                )
                observations.append(
                    QualityObservation(
                        metric_id=defn.metric_id,
                        dimension=defn.dimension,
                        scope=defn.scope,
                        column_name=col_name,
                        population=pop,
                        unit=defn.unit,
                        measurement=meas,
                        evidence_profile_id=bundle.identity.profile_id,
                        evidence_identity_fingerprint=bundle.identity.profile_identity_fingerprint,
                        interpretation=defn.interpretation,
                        explanation_code=meas.explanation_code,
                    )
                )

    return QualityObservationSet(
        registry_version=QUALITY_METRIC_REGISTRY_VERSION,
        identity=bundle.identity,
        observations=tuple(observations),
    )


@dataclass(frozen=True, slots=True)
class QualityExpectation:
    """Immutable declarative expectation rule validated against the controlled metric registry."""

    rule_id: str
    metric_id: str
    scope: QualityMetricScope
    column_name: str | None
    population: QualityPopulation
    operator: ExpectationOperator
    threshold: QualityThreshold
    severity: QualitySeverity = QualitySeverity.STANDARD
    label: str | None = None

    def __post_init__(self) -> None:
        validate_opaque_id(self.rule_id, kind="quality_rule")
        defn = get_metric_definition(self.metric_id)
        if not isinstance(self.scope, QualityMetricScope) or self.scope != defn.scope:
            raise InvalidInputError(
                "Expectation scope is unsupported for the specified metric.",
                context={"metric_id": self.metric_id},
            )
        if self.scope == QualityMetricScope.DATASET:
            if self.column_name is not None:
                raise InvalidInputError("Dataset-scoped expectation must not set column_name.")
        else:
            _require_exact_column_name(self.column_name)

        if (
            not isinstance(self.population, QualityPopulation)
            or self.population not in defn.supported_populations
        ):
            raise InvalidInputError(
                "Expectation population is unsupported for the specified metric.",
                context={"metric_id": self.metric_id},
            )
        if (
            not isinstance(self.operator, ExpectationOperator)
            or self.operator not in defn.supported_operators
        ):
            raise InvalidInputError("Expectation operator is unsupported.")
        if not isinstance(self.threshold, QualityThreshold) or self.threshold.unit != defn.unit:
            raise InvalidInputError("Expectation threshold unit does not match metric unit.")
        if not isinstance(self.severity, QualitySeverity):
            raise InvalidInputError("Expectation severity is unsupported.")
        _validate_rule_label(self.label)

    @property
    def effective_predicate_key(
        self,
    ) -> tuple[str, QualityMetricScope, str | None, QualityPopulation, ExpectationOperator, str]:
        return (
            self.metric_id,
            self.scope,
            self.column_name,
            self.population,
            self.operator,
            self.threshold.canonical_value,
        )

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> QualityExpectation:
        """Strictly construct an expectation from an untrusted mapping without extra keys."""
        if not isinstance(raw, Mapping):
            raise InvalidInputError("Expectation entry must be a JSON object.")
        extra = set(raw.keys()) - _EXPECTATION_ALLOWED_KEYS
        if extra:
            raise InvalidInputError("Expectation contains unsupported fields.")

        raw_rule_id = raw.get("rule_id")
        if not isinstance(raw_rule_id, str):
            raise InvalidInputError("Expectation rule_id must be a string.")
        rule_id = validate_opaque_id(raw_rule_id, kind="quality_rule")
        raw_metric = raw.get("metric_id")
        if not isinstance(raw_metric, str):
            raise InvalidInputError("Expectation metric_id must be a string.")
        defn = get_metric_definition(raw_metric)

        raw_scope = raw.get("scope")
        if not isinstance(raw_scope, str):
            raise InvalidInputError("Expectation scope must be a string.")
        try:
            scope = QualityMetricScope(raw_scope)
        except ValueError as exc:
            raise InvalidInputError("Unsupported expectation scope.") from exc

        col_raw = raw.get("column_name")
        if scope == QualityMetricScope.DATASET:
            if col_raw is not None:
                raise InvalidInputError("Dataset-scoped expectation cannot set column_name.")
            col_name: str | None = None
        else:
            col_name = _require_exact_column_name(col_raw)

        population = resolve_metric_population(defn, raw.get("population"))

        raw_op = raw.get("operator")
        if not isinstance(raw_op, str):
            raise InvalidInputError("Expectation operator must be a string.")
        try:
            operator = ExpectationOperator(raw_op)
        except ValueError as exc:
            raise InvalidInputError("Unsupported expectation operator.") from exc

        if "threshold" not in raw:
            raise InvalidInputError("Expectation threshold is required.")
        threshold = QualityThreshold.from_raw(raw.get("threshold"), unit=defn.unit)

        raw_sev = raw.get("severity", QualitySeverity.STANDARD.value)
        if not isinstance(raw_sev, str):
            raise InvalidInputError("Expectation severity must be a string.")
        try:
            severity = QualitySeverity(raw_sev)
        except ValueError as exc:
            raise InvalidInputError("Unsupported expectation severity.") from exc

        label = _validate_rule_label(raw.get("label"))
        return cls(
            rule_id=rule_id,
            metric_id=defn.metric_id,
            scope=scope,
            column_name=col_name,
            population=population,
            operator=operator,
            threshold=threshold,
            severity=severity,
            label=label,
        )

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "rule_id": self.rule_id,
            "metric_id": self.metric_id,
            "scope": self.scope.value,
            "column_name": self.column_name,
            "population": self.population.value,
            "operator": self.operator.value,
            "threshold": self.threshold.canonical_value,
            "severity": self.severity.value,
            "label": self.label,
        }


@dataclass(frozen=True, slots=True)
class QualityAssessmentConfiguration:
    """Bounded, canonically ordered collection of quality expectations."""

    expectations: tuple[QualityExpectation, ...] = ()
    config_version: str = QUALITY_ASSESSMENT_CONFIG_VERSION
    metric_registry_version: str = QUALITY_METRIC_REGISTRY_VERSION

    def __post_init__(self) -> None:
        if self.config_version != QUALITY_ASSESSMENT_CONFIG_VERSION:
            raise InvalidInputError("Unsupported quality assessment configuration version.")
        if self.metric_registry_version != QUALITY_METRIC_REGISTRY_VERSION:
            raise InvalidInputError("Unsupported quality metric registry version.")
        if not isinstance(self.expectations, tuple):
            raise InvalidInputError("expectations must be an immutable tuple.")
        if len(self.expectations) > MAX_EXPECTATIONS_PER_ASSESSMENT:
            raise InvalidInputError(
                f"Expectation count exceeds limit of {MAX_EXPECTATIONS_PER_ASSESSMENT}."
            )

        seen_ids: set[str] = set()
        seen_predicates: set[
            tuple[str, QualityMetricScope, str | None, QualityPopulation, ExpectationOperator, str]
        ] = set()
        for rule in self.expectations:
            if not isinstance(rule, QualityExpectation):
                raise InvalidInputError("Invalid QualityExpectation entry.")
            if rule.rule_id in seen_ids:
                raise InvalidInputError("Duplicate expectation rule_id is not permitted.")
            seen_ids.add(rule.rule_id)
            pred = rule.effective_predicate_key
            if pred in seen_predicates:
                raise InvalidInputError(
                    "Duplicate or conflicting expectation for the same metric, scope, "
                    "population, operator, and normalized threshold is not permitted."
                )
            seen_predicates.add(pred)

        # Canonicalize rule order by stable rule_id so rule ordering does not alter identity.
        canonical_rules = tuple(sorted(self.expectations, key=lambda r: r.rule_id))
        object.__setattr__(self, "expectations", canonical_rules)

        encoded = _canonical_json_bytes(self.to_canonical_dict())
        if len(encoded) > MAX_SERIALIZED_ASSESSMENT_CONFIG_BYTES:
            raise InvalidInputError(
                "Serialized quality assessment configuration exceeds 256 KiB limit."
            )

    @property
    def is_observation_only(self) -> bool:
        return len(self.expectations) == 0

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> QualityAssessmentConfiguration:
        """Strictly parse untrusted assessment configuration dictionary."""
        if not isinstance(raw, Mapping):
            raise InvalidInputError("Assessment configuration must be a JSON object.")
        extra = set(raw.keys()) - _CONFIG_ALLOWED_KEYS
        if extra:
            raise InvalidInputError("Assessment configuration contains unsupported fields.")

        cfg_ver = raw.get("config_version", QUALITY_ASSESSMENT_CONFIG_VERSION)
        reg_ver = raw.get("metric_registry_version", QUALITY_METRIC_REGISTRY_VERSION)
        raw_rules = raw.get("expectations", [])
        if not isinstance(cfg_ver, str) or not isinstance(reg_ver, str):
            raise InvalidInputError("Configuration versions must be strings.")
        if not isinstance(raw_rules, list):
            raise InvalidInputError("expectations must be a list of expectation objects.")
        if len(raw_rules) > MAX_EXPECTATIONS_PER_ASSESSMENT:
            raise InvalidInputError(
                f"Expectation count exceeds limit of {MAX_EXPECTATIONS_PER_ASSESSMENT}."
            )
        parsed = tuple(QualityExpectation.from_mapping(item) for item in raw_rules)
        return cls(
            expectations=parsed,
            config_version=cfg_ver,
            metric_registry_version=reg_ver,
        )

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "config_version": self.config_version,
            "metric_registry_version": self.metric_registry_version,
            "expectations": [rule.to_canonical_dict() for rule in self.expectations],
        }

    def canonical_json_bytes(self) -> bytes:
        return _canonical_json_bytes(self.to_canonical_dict())

    def fingerprint(self) -> str:
        """Return deterministic SHA-256 hex digest of canonical configuration."""
        return hashlib.sha256(self.canonical_json_bytes()).hexdigest()


def validate_configuration_against_evidence(
    config: QualityAssessmentConfiguration,
    evidence: QualityEvidenceBundle,
) -> None:
    """Validate that every column-scoped rule references an exact column in the profile."""
    available_columns = set(evidence.column_names)
    for rule in config.expectations:
        if rule.scope == QualityMetricScope.COLUMN:
            if rule.column_name not in available_columns:
                raise InvalidInputError(
                    "Column-scoped expectation references an unknown canonical column.",
                    context={"rule_id": rule.rule_id},
                )


@dataclass(frozen=True, slots=True)
class QualityAssessmentIdentity:
    """Deterministic assessment identity contract binding profile evidence and configuration."""

    dataset_id: DatasetId
    materialization_id: MaterializationId
    profile_id: ProfileId
    profile_identity_fingerprint: str
    profile_result_sha256: str
    assessment_configuration_fingerprint: str
    profiling_algorithm_version: str = SUPPORTED_PROFILING_ALGORITHM_VERSION
    metric_registry_version: str = QUALITY_METRIC_REGISTRY_VERSION
    algorithm_version: str = QUALITY_ASSESSMENT_ALGORITHM_VERSION
    result_schema_version: str = QUALITY_ASSESSMENT_RESULT_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.dataset_id, DatasetId):
            raise InvalidInputError("dataset_id must be a validated DatasetId.")
        if not isinstance(self.materialization_id, MaterializationId):
            raise InvalidInputError("materialization_id must be a validated MaterializationId.")
        if not isinstance(self.profile_id, ProfileId):
            raise InvalidInputError("profile_id must be a validated ProfileId.")
        for fname, val in (
            ("profile_identity_fingerprint", self.profile_identity_fingerprint),
            ("profile_result_sha256", self.profile_result_sha256),
            ("assessment_configuration_fingerprint", self.assessment_configuration_fingerprint),
        ):
            _require_sha256_hex(val, field_name=fname, error_cls=DataIntegrityError)

    @classmethod
    def for_assessment(
        cls,
        *,
        evidence: QualityEvidenceBundle,
        configuration: QualityAssessmentConfiguration,
    ) -> QualityAssessmentIdentity:
        return cls(
            dataset_id=evidence.identity.dataset_id,
            materialization_id=evidence.identity.materialization_id,
            profile_id=evidence.identity.profile_id,
            profile_identity_fingerprint=evidence.identity.profile_identity_fingerprint,
            profile_result_sha256=evidence.identity.profile_result_sha256,
            assessment_configuration_fingerprint=configuration.fingerprint(),
            profiling_algorithm_version=evidence.identity.profiling_algorithm_version,
            metric_registry_version=configuration.metric_registry_version,
            algorithm_version=QUALITY_ASSESSMENT_ALGORITHM_VERSION,
            result_schema_version=QUALITY_ASSESSMENT_RESULT_VERSION,
        )

    def to_canonical_dict(self) -> dict[str, str]:
        return {
            "dataset_id": str(self.dataset_id),
            "materialization_id": str(self.materialization_id),
            "profile_id": str(self.profile_id),
            "profile_identity_fingerprint": self.profile_identity_fingerprint,
            "profile_result_sha256": self.profile_result_sha256,
            "assessment_configuration_fingerprint": self.assessment_configuration_fingerprint,
            "profiling_algorithm_version": self.profiling_algorithm_version,
            "metric_registry_version": self.metric_registry_version,
            "algorithm_version": self.algorithm_version,
            "result_schema_version": self.result_schema_version,
        }

    def fingerprint(self) -> str:
        """Return deterministic SHA-256 identity digest independent of runtime timestamps."""
        return hashlib.sha256(_canonical_json_bytes(self.to_canonical_dict())).hexdigest()


@dataclass(frozen=True, slots=True)
class QualityRuleOutcome:
    """Future per-rule evaluation contract for Part 3.2.2 (not evaluated in Part 3.2.1)."""

    rule_id: str
    metric_id: str
    scope: QualityMetricScope
    column_name: str | None
    population: QualityPopulation
    operator: ExpectationOperator
    expected_threshold: QualityThreshold
    observed_measurement: QualityMeasurement
    status: RuleOutcomeStatus
    severity: QualitySeverity
    reason_code: str
    evidence_profile_id: ProfileId

    def __post_init__(self) -> None:
        validate_opaque_id(self.rule_id, kind="quality_rule")
        if not isinstance(self.status, RuleOutcomeStatus):
            raise DataIntegrityError("Invalid rule outcome status.")
        if (
            self.status == RuleOutcomeStatus.NOT_EVALUATED
            and self.observed_measurement.availability == MeasurementAvailability.AVAILABLE
        ):
            raise DataIntegrityError(
                "NOT_EVALUATED rule outcome requires unavailable or zero-denominator measurement."
            )
        if (
            self.status in (RuleOutcomeStatus.PASS, RuleOutcomeStatus.FAIL)
            and self.observed_measurement.availability != MeasurementAvailability.AVAILABLE
        ):
            raise DataIntegrityError("PASS/FAIL outcome requires an available measurement.")


@dataclass(frozen=True, slots=True)
class SeverityFailureCounts:
    """Failed rule counts separated by severity."""

    critical: int
    standard: int
    warning: int
    informational: int

    def __post_init__(self) -> None:
        for fname, val in (
            ("critical", self.critical),
            ("standard", self.standard),
            ("warning", self.warning),
            ("informational", self.informational),
        ):
            _require_non_bool_int(val, field_name=fname, minimum=0)

    @property
    def total(self) -> int:
        return self.critical + self.standard + self.warning + self.informational


@dataclass(frozen=True, slots=True)
class QualityAssessmentResult:
    """Future aggregate assessment contract for Part 3.2.2 (uniform rule participation)."""

    identity: QualityAssessmentIdentity
    assessment_identity_fingerprint: str
    observations: QualityObservationSet
    rule_outcomes: tuple[QualityRuleOutcome, ...]
    total_configured_rules: int
    passed_rules: int
    failed_rules: int
    unevaluated_rules: int
    critical_failed_rules: int
    critical_unevaluated_rules: int
    failures_by_severity: SeverityFailureCounts
    rule_satisfaction_score: ExactRatio | None
    evaluation_coverage: ExactRatio | None
    overall_outcome: str

    def __post_init__(self) -> None:
        _require_sha256_hex(
            self.assessment_identity_fingerprint,
            field_name="assessment_identity_fingerprint",
            error_cls=DataIntegrityError,
        )
        total = _require_non_bool_int(
            self.total_configured_rules, field_name="total_configured_rules", minimum=0
        )
        passed = _require_non_bool_int(self.passed_rules, field_name="passed_rules", minimum=0)
        failed = _require_non_bool_int(self.failed_rules, field_name="failed_rules", minimum=0)
        uneval = _require_non_bool_int(
            self.unevaluated_rules, field_name="unevaluated_rules", minimum=0
        )
        crit_fail = _require_non_bool_int(
            self.critical_failed_rules, field_name="critical_failed_rules", minimum=0
        )
        crit_uneval = _require_non_bool_int(
            self.critical_unevaluated_rules, field_name="critical_unevaluated_rules", minimum=0
        )
        if passed + failed + uneval != total:
            raise DataIntegrityError(
                "Total configured rules must equal passed + failed + unevaluated."
            )
        if len(self.rule_outcomes) != total:
            raise DataIntegrityError("rule_outcomes count must equal total_configured_rules.")
        if self.failures_by_severity.total != failed:
            raise DataIntegrityError("failures_by_severity sum must equal failed_rules.")
        if self.failures_by_severity.critical != crit_fail:
            raise DataIntegrityError("critical_failed_rules disagrees with failures_by_severity.")
        if crit_uneval > uneval:
            raise DataIntegrityError("critical_unevaluated_rules cannot exceed unevaluated_rules.")
        evaluated = passed + failed
        expected_sat = (
            ExactRatio(numerator=passed, denominator=evaluated) if evaluated > 0 else None
        )
        expected_cov = ExactRatio(numerator=evaluated, denominator=total) if total > 0 else None
        if self.rule_satisfaction_score != expected_sat:
            raise DataIntegrityError("rule_satisfaction_score disagrees with passed/evaluated.")
        if self.evaluation_coverage != expected_cov:
            raise DataIntegrityError("evaluation_coverage disagrees with evaluated/configured.")
