"""Pure domain contracts, conservative rule engine, and invariants for Part 3.4.1."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Any

from lighthouse_engine.domain.connectors import CANONICAL_REPRESENTATION_VERSION
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    AssessmentId,
    DatasetId,
    MaterializationId,
    ProfileId,
    validate_opaque_id,
)
from lighthouse_engine.domain.models import SHA256_HEX_RE
from lighthouse_engine.domain.profiling import (
    ColumnSemanticProfile,
    ColumnStructuralProfile,
    ExtendedProfileResult,
)
from lighthouse_engine.domain.quality import (
    QUALITY_ASSESSMENT_RESULT_VERSION,
    QUALITY_METRIC_REGISTRY,
    QualityAssessmentResult,
    QualityEvidenceBundle,
    QualityEvidenceIdentity,
    QualityMetricScope,
    QualityPopulation,
    QualityRuleOutcome,
    RuleOutcomeStatus,
    adapt_validated_profile_evidence,
    get_metric_definition,
    resolve_metric_population,
)
from lighthouse_engine.domain.quality_evaluation import validate_quality_assessment_result
from lighthouse_engine.domain.transformations import (
    MAX_COLUMN_NAME_UTF8_BYTES,
    MAX_TRANSFORMATION_COLUMNS,
    SUPPORTED_DECIMAL_MAX_PRECISION,
    TRANSFORMATION_CONFIGURATION_VERSION,
    CastColumnParameters,
    CastTargetType,
    DuplicateComparisonMode,
    DuplicateRetentionPolicy,
    ExplicitDateFormat,
    NormalizeMissingValuesParameters,
    RemoveExactDuplicatesParameters,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationFailureReason,
    TransformationLogicalType,
    TransformationOperationId,
    TransformationSchema,
    TransformationSchemaColumn,
    validate_and_predict_output_schema,
)
from lighthouse_engine.errors import DataIntegrityError, InvalidInputError, LighthouseError

RECOMMENDATION_REGISTRY_VERSION = "recommendation_rule_registry_v1"
RECOMMENDATION_CONFIG_VERSION = "recommendation_config_v1"
RECOMMENDATION_ENGINE_VERSION = "deterministic_recommendation_engine_v1"
RECOMMENDATION_RESULT_SCHEMA_VERSION = "recommendation_result_v1"
IMPACT_PREVIEW_PROTOCOL_VERSION = "lh_impact_preview_v1"

DEFAULT_MAX_RECOMMENDATIONS = 512
MAX_RECOMMENDATIONS_LIMIT = 2_048

_CONFIG_ALLOWED_KEYS = frozenset({"config_version", "include_advisories", "max_recommendations"})

_FORBIDDEN_OUTPUT_KEYS: frozenset[str] = frozenset(
    {
        "examples",
        "sample_values",
        "raw_values",
        "raw_rows",
        "row_positions",
        "value_hashes",
        "row_hashes",
        "source_values",
        "min_value",
        "max_value",
    }
)


class RecommendationClassification(StrEnum):
    """High-level separation between executable operations and safety/prerequisite advisories."""

    EXECUTABLE_TRANSFORMATION = "executable_transformation"
    ADVISORY_SAFETY_WARNING = "advisory_safety_warning"
    ADVISORY_PREREQUISITE_REQUIRED = "advisory_prerequisite_required"
    ADVISORY_INSUFFICIENT_EVIDENCE = "advisory_insufficient_evidence"


class RecommendationReadiness(StrEnum):
    """Operational readiness aligned with Part 3.3.4 standalone execution boundaries."""

    EXECUTABLE_SINGLE_STEP = "executable_single_step"
    REQUIRES_HUMAN_DECISION = "requires_human_decision"
    REQUIRES_MULTI_STEP_PIPELINE = "requires_multi_step_pipeline"
    NOT_EXECUTABLE = "not_executable"


class RecommendationScope(StrEnum):
    """Target level of a recommendation."""

    DATASET = "dataset"
    COLUMN = "column"


class RecommendationRuleCode(StrEnum):
    """Closed controlled vocabulary of deterministic recommendation & advisory codes."""

    REMOVE_EXACT_DUPLICATES = "REC_REMOVE_EXACT_DUPLICATES"
    NORMALIZE_MISSING_EMPTY_OR_WHITESPACE = "REC_NORMALIZE_MISSING_EMPTY_OR_WHITESPACE"
    CAST_INT64 = "REC_CAST_INT64"
    CAST_DECIMAL = "REC_CAST_DECIMAL"
    CAST_BOOLEAN = "REC_CAST_BOOLEAN"
    CAST_DATE_ISO = "REC_CAST_DATE_ISO"
    CAST_DATE_DMY_SLASH = "REC_CAST_DATE_DMY_SLASH"
    CAST_DATE_MDY_SLASH = "REC_CAST_DATE_MDY_SLASH"
    ADV_EMPTY_DATASET_OR_NULL_COLUMN = "REC_ADV_EMPTY_OR_NULL_EVIDENCE"
    ADV_POTENTIAL_MISSING_MARKERS = "REC_ADV_POTENTIAL_MISSING_MARKERS"
    ADV_LEADING_ZERO_ID_RISK = "REC_ADV_LEADING_ZERO_ID_RISK"
    ADV_INT64_OVERFLOW = "REC_ADV_INT64_OVERFLOW"
    ADV_SCIENTIFIC_NOTATION = "REC_ADV_SCIENTIFIC_NOTATION"
    ADV_DECIMAL_PRECISION_EXCEEDED = "REC_ADV_DECIMAL_PRECISION_EXCEEDED"
    ADV_AMBIGUOUS_DATE_FORMAT = "REC_ADV_AMBIGUOUS_DATE_FORMAT"
    ADV_INVALID_DATE_LITERALS = "REC_ADV_INVALID_DATE_LITERALS"
    ADV_MULTI_STEP_PREREQUISITE = "REC_ADV_MULTI_STEP_PREREQUISITE"
    ADV_MIXED_OR_INSUFFICIENT_EVIDENCE = "REC_ADV_MIXED_OR_INSUFFICIENT_EVIDENCE"
    ADV_TRANSFORMATION_CONTRACT_LIMIT = "REC_ADV_TRANSFORMATION_CONTRACT_LIMIT"


_CLASSIFICATION_RANK: Mapping[RecommendationClassification, int] = MappingProxyType(
    {
        RecommendationClassification.EXECUTABLE_TRANSFORMATION: 0,
        RecommendationClassification.ADVISORY_PREREQUISITE_REQUIRED: 1,
        RecommendationClassification.ADVISORY_SAFETY_WARNING: 2,
        RecommendationClassification.ADVISORY_INSUFFICIENT_EVIDENCE: 3,
    }
)

_READINESS_RANK: Mapping[RecommendationReadiness, int] = MappingProxyType(
    {
        RecommendationReadiness.EXECUTABLE_SINGLE_STEP: 0,
        RecommendationReadiness.REQUIRES_MULTI_STEP_PIPELINE: 1,
        RecommendationReadiness.REQUIRES_HUMAN_DECISION: 2,
        RecommendationReadiness.NOT_EXECUTABLE: 3,
    }
)


def _canonical_json_bytes(payload: Mapping[str, Any]) -> bytes:
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")


def _require_non_bool_int(value: Any, *, field_name: str, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise InvalidInputError(
            f"{field_name} must be an integer >= {minimum}.",
            context={"field": field_name},
        )
    return value


def _require_bool(value: Any, *, field_name: str) -> bool:
    if not isinstance(value, bool):
        raise InvalidInputError(
            f"{field_name} must be a boolean.",
            context={"field": field_name},
        )
    return value


def _require_sha256_hex(value: Any, *, field_name: str) -> str:
    if not isinstance(value, str) or not SHA256_HEX_RE.fullmatch(value):
        raise DataIntegrityError(
            f"{field_name} must be a lowercase 64-character SHA-256 hex digest.",
            context={"field": field_name},
        )
    return value


def _scan_no_forbidden_keys(value: Any) -> None:
    if isinstance(value, Mapping):
        for raw_key, nested in value.items():
            key_str = str(raw_key)
            if key_str in _FORBIDDEN_OUTPUT_KEYS:
                raise DataIntegrityError(
                    "Recommendation payload cannot include disallowed raw-data fields.",
                    context={"field": key_str},
                )
            _scan_no_forbidden_keys(nested)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _scan_no_forbidden_keys(item)


@dataclass(frozen=True, slots=True)
class RecommendationConfiguration:
    """Closed configuration governing deterministic recommendation generation."""

    config_version: str = RECOMMENDATION_CONFIG_VERSION
    include_advisories: bool = True
    max_recommendations: int = DEFAULT_MAX_RECOMMENDATIONS

    def __post_init__(self) -> None:
        if self.config_version != RECOMMENDATION_CONFIG_VERSION:
            raise InvalidInputError("Unsupported recommendation configuration version.")
        _require_bool(self.include_advisories, field_name="include_advisories")
        limit = _require_non_bool_int(
            self.max_recommendations, field_name="max_recommendations", minimum=1
        )
        if limit > MAX_RECOMMENDATIONS_LIMIT:
            raise InvalidInputError(
                f"max_recommendations cannot exceed {MAX_RECOMMENDATIONS_LIMIT}.",
                context={"field": "max_recommendations"},
            )

    @classmethod
    def default(cls) -> RecommendationConfiguration:
        return cls()

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> RecommendationConfiguration:
        if not isinstance(raw, Mapping):
            raise InvalidInputError("Recommendation configuration must be a JSON object.")
        extra = set(raw.keys()) - _CONFIG_ALLOWED_KEYS
        if extra:
            raise InvalidInputError("Recommendation configuration contains unsupported fields.")
        cfg_ver = raw.get("config_version", RECOMMENDATION_CONFIG_VERSION)
        if not isinstance(cfg_ver, str):
            raise InvalidInputError("config_version must be a string.")
        return cls(
            config_version=cfg_ver,
            include_advisories=raw.get("include_advisories", True),
            max_recommendations=raw.get("max_recommendations", DEFAULT_MAX_RECOMMENDATIONS),
        )

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "config_version": self.config_version,
            "include_advisories": self.include_advisories,
            "max_recommendations": self.max_recommendations,
        }

    def fingerprint(self) -> str:
        return hashlib.sha256(_canonical_json_bytes(self.to_canonical_dict())).hexdigest()


@dataclass(frozen=True, slots=True)
class SupportingMetricEvidence:
    """Registered aggregate metric citation backing a recommendation without raw cell values."""

    metric_id: str
    scope: QualityMetricScope
    column_name: str | None
    population: QualityPopulation
    count_value: int | None = None
    numerator: int | None = None
    denominator: int | None = None

    def __post_init__(self) -> None:
        defn = get_metric_definition(self.metric_id)
        if self.scope != defn.scope:
            raise DataIntegrityError(f"Metric {self.metric_id} scope disagrees with definition.")
        resolve_metric_population(defn, self.population)
        if self.scope == QualityMetricScope.DATASET and self.column_name is not None:
            raise DataIntegrityError("Dataset metric evidence cannot set column_name.")
        if self.scope == QualityMetricScope.COLUMN and (
            not isinstance(self.column_name, str) or not self.column_name
        ):
            raise DataIntegrityError("Column metric evidence requires column_name.")
        for fname, val in (
            ("count_value", self.count_value),
            ("numerator", self.numerator),
            ("denominator", self.denominator),
        ):
            if val is not None and (isinstance(val, bool) or not isinstance(val, int) or val < 0):
                raise DataIntegrityError(f"{fname} must be a non-negative integer or None.")
        if self.count_value is None and (self.numerator is None or self.denominator is None):
            raise DataIntegrityError(
                "SupportingMetricEvidence requires count_value or numerator/denominator."
            )

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "metric_id": self.metric_id,
            "scope": str(self.scope),
            "column_name": self.column_name,
            "population": str(self.population),
            "count_value": self.count_value,
            "numerator": self.numerator,
            "denominator": self.denominator,
        }


def _metric_count(
    metric_id: str,
    *,
    scope: QualityMetricScope,
    column_name: str | None,
    population: QualityPopulation,
    value: int,
) -> SupportingMetricEvidence:
    return SupportingMetricEvidence(
        metric_id=metric_id,
        scope=scope,
        column_name=column_name,
        population=population,
        count_value=value,
    )


def _metric_ratio(
    metric_id: str,
    *,
    scope: QualityMetricScope,
    column_name: str | None,
    population: QualityPopulation,
    numerator: int,
    denominator: int,
) -> SupportingMetricEvidence:
    return SupportingMetricEvidence(
        metric_id=metric_id,
        scope=scope,
        column_name=column_name,
        population=population,
        numerator=numerator,
        denominator=denominator,
    )


@dataclass(frozen=True, slots=True)
class RecommendationEvidenceBundle:
    """Validated Part 3.1 v2 profiling evidence + optional compatible Part 3.2 assessment."""

    quality_evidence: QualityEvidenceBundle
    assessment_id: AssessmentId | None
    assessment_result: QualityAssessmentResult | None
    assessment_result_sha256: str | None
    transformation_input_schema: TransformationSchema | None
    schema_contract_compatible: bool
    schema_compatibility_issue: str | None = None

    @property
    def profile(self) -> ExtendedProfileResult:
        return self.quality_evidence.profile

    @property
    def identity(self) -> QualityEvidenceIdentity:
        return self.quality_evidence.identity


def validate_and_adapt_recommendation_evidence(
    profile_payload_or_result: ExtendedProfileResult | Mapping[str, Any],
    *,
    identity: QualityEvidenceIdentity,
    expected_rows: int,
    expected_columns: tuple[str, ...],
    assessment_id: AssessmentId | None = None,
    assessment_result: QualityAssessmentResult | None = None,
    assessment_result_sha256: str | None = None,
) -> RecommendationEvidenceBundle:
    """Strictly validate profiling v2 + optional matching assessment for recommendations."""
    quality_evidence = adapt_validated_profile_evidence(
        profile_payload_or_result,
        identity=identity,
        expected_rows=expected_rows,
        expected_columns=expected_columns,
    )

    if assessment_result is not None:
        if not isinstance(assessment_result, QualityAssessmentResult):
            raise DataIntegrityError(
                "assessment_result must be a validated QualityAssessmentResult."
            )
        a_id_obj = assessment_id
        if a_id_obj is not None and not isinstance(a_id_obj, AssessmentId):
            raise InvalidInputError("assessment_id must be a validated AssessmentId.")
        if assessment_result_sha256 is not None:
            _require_sha256_hex(assessment_result_sha256, field_name="assessment_result_sha256")
        validate_quality_assessment_result(assessment_result, evidence=quality_evidence)
        aid = assessment_result.identity
        if (
            aid.dataset_id != identity.dataset_id
            or aid.materialization_id != identity.materialization_id
            or aid.profile_id != identity.profile_id
            or aid.profile_identity_fingerprint != identity.profile_identity_fingerprint
            or aid.profile_result_sha256 != identity.profile_result_sha256
            or aid.profiling_algorithm_version != identity.profiling_algorithm_version
            or aid.result_schema_version != QUALITY_ASSESSMENT_RESULT_VERSION
        ):
            raise DataIntegrityError(
                "Provided quality assessment does not bind cleanly to the same verified profile."
            )
        obs_ev = assessment_result.observations.identity
        if (
            obs_ev.canonical_schema_fingerprint != identity.canonical_schema_fingerprint
            or obs_ev.profiling_configuration_fingerprint
            != identity.profiling_configuration_fingerprint
        ):
            raise DataIntegrityError(
                "Assessment observation schema or profiling configuration fingerprint mismatch."
            )
    elif assessment_id is not None or assessment_result_sha256 is not None:
        raise InvalidInputError(
            "assessment_id and assessment_result_sha256 require assessment_result."
        )

    # Attempt constructing the strict Part 3.3 TransformationSchema; gracefully record
    # non-executable incompatibility if dataset exceeds Part 3.3 transformation limits.
    struct_cols = quality_evidence.profile.structural_profile.columns
    tx_schema: TransformationSchema | None = None
    schema_ok = True
    schema_issue: str | None = None
    if len(struct_cols) > MAX_TRANSFORMATION_COLUMNS:
        schema_ok = False
        schema_issue = (
            f"Column count ({len(struct_cols)}) exceeds Part 3.3 limit of "
            f"{MAX_TRANSFORMATION_COLUMNS}."
        )
    elif any(len(c.column_name.encode("utf-8")) > MAX_COLUMN_NAME_UTF8_BYTES for c in struct_cols):
        schema_ok = False
        schema_issue = (
            f"One or more column names exceed Part 3.3 limit of {MAX_COLUMN_NAME_UTF8_BYTES} "
            "UTF-8 bytes."
        )
    else:
        try:
            tx_schema = TransformationSchema(
                columns=tuple(
                    TransformationSchemaColumn(
                        name=col.column_name,
                        position=col.ordinal,
                        column_type=TransformationColumnType(TransformationLogicalType.STRING),
                        nullable=True,
                        source_column_ref=col.column_name,
                    )
                    for col in struct_cols
                ),
                representation_version=CANONICAL_REPRESENTATION_VERSION,
            )
        except LighthouseError as exc:
            schema_ok = False
            schema_issue = exc.public_message

    return RecommendationEvidenceBundle(
        quality_evidence=quality_evidence,
        assessment_id=assessment_id,
        assessment_result=assessment_result,
        assessment_result_sha256=assessment_result_sha256,
        transformation_input_schema=tx_schema,
        schema_contract_compatible=schema_ok,
        schema_compatibility_issue=schema_issue,
    )


@dataclass(frozen=True, slots=True)
class RecommendationIdentity:
    """Deterministic identity binding verified profile, optional assessment, and config."""

    dataset_id: DatasetId
    materialization_id: MaterializationId
    canonical_schema_fingerprint: str
    profile_id: ProfileId
    profile_identity_fingerprint: str
    profile_result_sha256: str
    profiling_algorithm_version: str
    profiling_result_schema_version: str
    profiling_configuration_fingerprint: str
    assessment_id: AssessmentId | None
    assessment_identity_fingerprint: str | None
    assessment_result_sha256: str | None
    recommendation_configuration_fingerprint: str
    registry_version: str = RECOMMENDATION_REGISTRY_VERSION
    engine_version: str = RECOMMENDATION_ENGINE_VERSION
    result_schema_version: str = RECOMMENDATION_RESULT_SCHEMA_VERSION

    @classmethod
    def for_bundle(
        cls,
        *,
        evidence: RecommendationEvidenceBundle,
        configuration: RecommendationConfiguration,
    ) -> RecommendationIdentity:
        ev_id = evidence.identity
        assmt = evidence.assessment_result
        return cls(
            dataset_id=ev_id.dataset_id,
            materialization_id=ev_id.materialization_id,
            canonical_schema_fingerprint=ev_id.canonical_schema_fingerprint,
            profile_id=ev_id.profile_id,
            profile_identity_fingerprint=ev_id.profile_identity_fingerprint,
            profile_result_sha256=ev_id.profile_result_sha256,
            profiling_algorithm_version=ev_id.profiling_algorithm_version,
            profiling_result_schema_version=ev_id.profiling_result_schema_version,
            profiling_configuration_fingerprint=ev_id.profiling_configuration_fingerprint,
            assessment_id=evidence.assessment_id,
            assessment_identity_fingerprint=(
                assmt.assessment_identity_fingerprint if assmt is not None else None
            ),
            assessment_result_sha256=evidence.assessment_result_sha256,
            recommendation_configuration_fingerprint=configuration.fingerprint(),
        )

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "dataset_id": str(self.dataset_id),
            "materialization_id": str(self.materialization_id),
            "canonical_schema_fingerprint": self.canonical_schema_fingerprint,
            "profile_id": str(self.profile_id),
            "profile_identity_fingerprint": self.profile_identity_fingerprint,
            "profile_result_sha256": self.profile_result_sha256,
            "profiling_algorithm_version": self.profiling_algorithm_version,
            "profiling_result_schema_version": self.profiling_result_schema_version,
            "profiling_configuration_fingerprint": self.profiling_configuration_fingerprint,
            "assessment_id": str(self.assessment_id) if self.assessment_id is not None else None,
            "assessment_identity_fingerprint": self.assessment_identity_fingerprint,
            "assessment_result_sha256": self.assessment_result_sha256,
            "recommendation_configuration_fingerprint": (
                self.recommendation_configuration_fingerprint
            ),
            "registry_version": self.registry_version,
            "engine_version": self.engine_version,
            "result_schema_version": self.result_schema_version,
        }

    def fingerprint(self) -> str:
        return hashlib.sha256(_canonical_json_bytes(self.to_canonical_dict())).hexdigest()


@dataclass(frozen=True, slots=True)
class RecommendationItem:
    """Single deterministic, explainable recommendation or non-executable safety advisory."""

    recommendation_id: str
    rule_code: RecommendationRuleCode
    classification: RecommendationClassification
    readiness: RecommendationReadiness
    operation: TransformationOperationId | None
    scope: RecommendationScope
    column_name: str | None
    column_ordinal: int | None
    supporting_metrics: tuple[SupportingMetricEvidence, ...]
    related_failed_rule_ids: tuple[str, ...]
    explanation: str
    safety_limitations: str
    configuration: TransformationConfiguration | None = None

    def __post_init__(self) -> None:
        validate_opaque_id(self.recommendation_id, kind="recommendation")
        if not isinstance(self.rule_code, RecommendationRuleCode):
            raise InvalidInputError("Invalid recommendation rule_code.")
        if not isinstance(self.classification, RecommendationClassification):
            raise InvalidInputError("Invalid recommendation classification.")
        if not isinstance(self.readiness, RecommendationReadiness):
            raise InvalidInputError("Invalid recommendation readiness.")
        if self.scope == RecommendationScope.DATASET:
            if self.column_name is not None or self.column_ordinal is not None:
                raise InvalidInputError("Dataset recommendation must omit column_name/ordinal.")
        else:
            if not isinstance(self.column_name, str) or not self.column_name:
                raise InvalidInputError("Column recommendation requires column_name.")
            _require_non_bool_int(self.column_ordinal, field_name="column_ordinal", minimum=0)
        if not self.supporting_metrics:
            raise InvalidInputError("Recommendation requires at least one supporting metric.")
        if not isinstance(self.explanation, str) or not self.explanation.strip():
            raise InvalidInputError("Recommendation explanation must be non-empty.")
        if not isinstance(self.safety_limitations, str) or not self.safety_limitations.strip():
            raise InvalidInputError("Recommendation safety_limitations must be non-empty.")

        if self.readiness == RecommendationReadiness.EXECUTABLE_SINGLE_STEP:
            if self.classification != RecommendationClassification.EXECUTABLE_TRANSFORMATION:
                raise DataIntegrityError(
                    "Executable recommendation must carry "
                    "classification='executable_transformation'."
                )
            if self.configuration is None or self.operation is None:
                raise DataIntegrityError(
                    "Executable recommendation requires operation and TransformationConfiguration."
                )
            if self.configuration.operation != self.operation:
                raise DataIntegrityError(
                    "Executable recommendation operation disagrees with configuration.operation."
                )
        else:
            if self.classification == RecommendationClassification.EXECUTABLE_TRANSFORMATION:
                raise DataIntegrityError(
                    "Non-executable classification cannot mark readiness='executable_single_step'."
                )
            if self.configuration is not None:
                raise DataIntegrityError(
                    "Non-executable advisory must never attach a TransformationConfiguration."
                )

    def sort_key(self) -> tuple[int, int, int, int, str, str]:
        return (
            _READINESS_RANK[self.readiness],
            _CLASSIFICATION_RANK[self.classification],
            0 if self.scope == RecommendationScope.DATASET else 1,
            -1 if self.column_ordinal is None else self.column_ordinal,
            str(self.rule_code),
            self.recommendation_id,
        )

    def to_canonical_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "recommendation_id": self.recommendation_id,
            "rule_code": str(self.rule_code),
            "classification": str(self.classification),
            "readiness": str(self.readiness),
            "operation": str(self.operation) if self.operation is not None else None,
            "scope": str(self.scope),
            "column_name": self.column_name,
            "column_ordinal": self.column_ordinal,
            "supporting_metrics": [m.to_canonical_dict() for m in self.supporting_metrics],
            "related_failed_rule_ids": list(self.related_failed_rule_ids),
            "explanation": self.explanation,
            "safety_limitations": self.safety_limitations,
            "configuration": (
                {
                    "config_version": self.configuration.config_version,
                    "operation": str(self.configuration.operation),
                    "parameters": self.configuration.parameters.to_canonical_dict(),
                }
                if self.configuration is not None
                else None
            ),
        }
        _scan_no_forbidden_keys(payload)
        return payload


@dataclass(frozen=True, slots=True)
class RecommendationSummary:
    """Deterministic aggregate counters for one recommendation set."""

    total_recommendations: int
    executable_count: int
    advisory_count: int
    safety_warning_count: int
    prerequisite_required_count: int
    insufficient_evidence_count: int
    linked_failed_rule_count: int
    truncated_by_limit: bool = False

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "total_recommendations": self.total_recommendations,
            "executable_count": self.executable_count,
            "advisory_count": self.advisory_count,
            "safety_warning_count": self.safety_warning_count,
            "prerequisite_required_count": self.prerequisite_required_count,
            "insufficient_evidence_count": self.insufficient_evidence_count,
            "linked_failed_rule_count": self.linked_failed_rule_count,
            "truncated_by_limit": self.truncated_by_limit,
        }


@dataclass(frozen=True, slots=True)
class RecommendationSetResult:
    """Complete immutable, explainable recommendation set derived from validated evidence."""

    result_schema_version: str
    registry_version: str
    engine_version: str
    config_version: str
    identity: RecommendationIdentity
    set_identity_fingerprint: str
    evidence_trust_boundary: str
    summary: RecommendationSummary
    recommendations: tuple[RecommendationItem, ...]

    def to_canonical_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "result_schema_version": self.result_schema_version,
            "registry_version": self.registry_version,
            "engine_version": self.engine_version,
            "config_version": self.config_version,
            "identity": self.identity.to_canonical_dict(),
            "set_identity_fingerprint": self.set_identity_fingerprint,
            "evidence_trust_boundary": self.evidence_trust_boundary,
            "summary": self.summary.to_canonical_dict(),
            "recommendations": [item.to_canonical_dict() for item in self.recommendations],
        }
        _scan_no_forbidden_keys(payload)
        return payload

    def canonical_bytes(self) -> bytes:
        return _canonical_json_bytes(self.to_canonical_dict())

    def result_sha256(self) -> str:
        return hashlib.sha256(self.canonical_bytes()).hexdigest()


def _stable_item_id(
    *,
    rule_code: RecommendationRuleCode,
    scope: RecommendationScope,
    column_name: str | None,
    column_ordinal: int | None,
    configuration: TransformationConfiguration | None,
) -> str:
    body = {
        "rule_code": str(rule_code),
        "scope": str(scope),
        "column_name": column_name,
        "column_ordinal": column_ordinal,
        "config_fp": configuration.config_fingerprint() if configuration is not None else None,
    }
    digest = hashlib.sha256(_canonical_json_bytes(body)).hexdigest()
    return f"rec_{digest[:16]}"


def _find_related_failed_rules(
    assessment_result: QualityAssessmentResult | None,
    *,
    scope: RecommendationScope,
    column_name: str | None,
    metric_ids: tuple[str, ...],
) -> tuple[str, ...]:
    if assessment_result is None:
        return ()
    metric_set = frozenset(metric_ids)
    matched: list[str] = []
    for outcome in assessment_result.rule_outcomes:
        assert isinstance(outcome, QualityRuleOutcome)
        if outcome.status != RuleOutcomeStatus.FAIL:
            continue
        if str(outcome.scope) != str(scope):
            continue
        if outcome.column_name != column_name:
            continue
        if outcome.metric_id in metric_set:
            matched.append(outcome.rule_id)
    return tuple(sorted(set(matched)))


def _validated_config_or_none(
    evidence: RecommendationEvidenceBundle,
    *,
    operation: TransformationOperationId,
    build_parameters: Callable[[], Any],
) -> tuple[TransformationConfiguration | None, str | None]:
    if not evidence.schema_contract_compatible or evidence.transformation_input_schema is None:
        return None, evidence.schema_compatibility_issue or (
            "Dataset exceeds Part 3.3 transformation schema bounds."
        )
    try:
        parameters = build_parameters()
        candidate = TransformationConfiguration(operation=operation, parameters=parameters)
        # Round-trip strictly through untrusted input mapping validation + schema predictor.
        input_mapping: dict[str, Any] = {
            "config_version": TRANSFORMATION_CONFIGURATION_VERSION,
            "operation": str(candidate.operation),
            "parameters": candidate.parameters.to_canonical_dict(),
        }
        verified = TransformationConfiguration.from_mapping(input_mapping)
        validate_and_predict_output_schema(verified, evidence.transformation_input_schema)
        return verified, None
    except LighthouseError as exc:
        return None, exc.public_message


def _make_item(
    *,
    evidence: RecommendationEvidenceBundle,
    rule_code: RecommendationRuleCode,
    classification: RecommendationClassification,
    readiness: RecommendationReadiness,
    operation: TransformationOperationId | None,
    scope: RecommendationScope,
    column_name: str | None,
    column_ordinal: int | None,
    metrics: tuple[SupportingMetricEvidence, ...],
    explanation: str,
    safety_limitations: str,
    configuration: TransformationConfiguration | None = None,
) -> RecommendationItem:
    metric_ids = tuple(m.metric_id for m in metrics)
    related_failed = _find_related_failed_rules(
        evidence.assessment_result,
        scope=scope,
        column_name=column_name,
        metric_ids=metric_ids,
    )
    return RecommendationItem(
        recommendation_id=_stable_item_id(
            rule_code=rule_code,
            scope=scope,
            column_name=column_name,
            column_ordinal=column_ordinal,
            configuration=configuration,
        ),
        rule_code=rule_code,
        classification=classification,
        readiness=readiness,
        operation=operation,
        scope=scope,
        column_name=column_name,
        column_ordinal=column_ordinal,
        supporting_metrics=metrics,
        related_failed_rule_ids=related_failed,
        explanation=explanation,
        safety_limitations=safety_limitations,
        configuration=configuration,
    )


def _evaluate_dataset_rules(
    evidence: RecommendationEvidenceBundle,
    *,
    include_advisories: bool,
) -> list[RecommendationItem]:
    items: list[RecommendationItem] = []
    dups = evidence.profile.dataset_duplicates
    if dups.total_rows == 0:
        if include_advisories:
            items.append(
                _make_item(
                    evidence=evidence,
                    rule_code=RecommendationRuleCode.ADV_EMPTY_DATASET_OR_NULL_COLUMN,
                    classification=RecommendationClassification.ADVISORY_INSUFFICIENT_EVIDENCE,
                    readiness=RecommendationReadiness.NOT_EXECUTABLE,
                    operation=None,
                    scope=RecommendationScope.DATASET,
                    column_name=None,
                    column_ordinal=None,
                    metrics=(
                        _metric_count(
                            "dataset.row_count",
                            scope=QualityMetricScope.DATASET,
                            column_name=None,
                            population=QualityPopulation.DATASET_COMPLETE_ROWS,
                            value=0,
                        ),
                    ),
                    explanation=(
                        "Dataset contains 0 rows; aggregate evidence is insufficient to "
                        "recommend automated transformations."
                    ),
                    safety_limitations="Empty canonical dataset preserves schema metadata only.",
                )
            )
        return items

    if dups.excess_duplicate_rows > 0:
        dedup_metrics = (
            _metric_count(
                "dataset.excess_duplicate_row_count",
                scope=QualityMetricScope.DATASET,
                column_name=None,
                population=QualityPopulation.DATASET_COMPLETE_ROWS,
                value=dups.excess_duplicate_rows,
            ),
            _metric_count(
                "dataset.duplicate_group_count",
                scope=QualityMetricScope.DATASET,
                column_name=None,
                population=QualityPopulation.DATASET_COMPLETE_ROWS,
                value=dups.duplicate_groups,
            ),
            _metric_ratio(
                "dataset.excess_duplicate_row_ratio",
                scope=QualityMetricScope.DATASET,
                column_name=None,
                population=QualityPopulation.DATASET_COMPLETE_ROWS,
                numerator=dups.excess_duplicate_rows,
                denominator=dups.total_rows,
            ),
        )
        cfg, issue = _validated_config_or_none(
            evidence,
            operation=TransformationOperationId.REMOVE_EXACT_DUPLICATES,
            build_parameters=lambda: RemoveExactDuplicatesParameters(
                comparison=DuplicateComparisonMode.FULL_ROW_EXACT,
                retention=DuplicateRetentionPolicy.FIRST_INPUT_OCCURRENCE,
            ),
        )
        if cfg is not None:
            items.append(
                _make_item(
                    evidence=evidence,
                    rule_code=RecommendationRuleCode.REMOVE_EXACT_DUPLICATES,
                    classification=RecommendationClassification.EXECUTABLE_TRANSFORMATION,
                    readiness=RecommendationReadiness.EXECUTABLE_SINGLE_STEP,
                    operation=TransformationOperationId.REMOVE_EXACT_DUPLICATES,
                    scope=RecommendationScope.DATASET,
                    column_name=None,
                    column_ordinal=None,
                    metrics=dedup_metrics,
                    explanation=(
                        f"Dataset contains {dups.excess_duplicate_rows} exact full-row duplicate "
                        f"rows across {dups.duplicate_groups} duplicate groups out of "
                        f"{dups.total_rows} total rows. Full-row exact deduplication retaining "
                        f"each first input occurrence leaves {dups.distinct_rows} distinct rows."
                    ),
                    safety_limitations=(
                        "Removes only identical canonical rows preserving the first occurrence; "
                        "same-key records with differing column values are not deduplicated and "
                        "remain deferred to key-conflict quarantine rules. Requires manual "
                        "authorization."
                    ),
                    configuration=cfg,
                )
            )
        elif include_advisories:
            items.append(
                _make_item(
                    evidence=evidence,
                    rule_code=RecommendationRuleCode.ADV_TRANSFORMATION_CONTRACT_LIMIT,
                    classification=RecommendationClassification.ADVISORY_SAFETY_WARNING,
                    readiness=RecommendationReadiness.NOT_EXECUTABLE,
                    operation=TransformationOperationId.REMOVE_EXACT_DUPLICATES,
                    scope=RecommendationScope.DATASET,
                    column_name=None,
                    column_ordinal=None,
                    metrics=dedup_metrics,
                    explanation=(
                        f"Dataset contains {dups.excess_duplicate_rows} exact duplicate rows, "
                        f"but execution is blocked by Part 3.3 schema bounds: {issue}"
                    ),
                    safety_limitations="Cannot emit an executable configuration exceeding bounds.",
                )
            )
    return items


def _evaluate_column_rules(
    evidence: RecommendationEvidenceBundle,
    *,
    struct: ColumnStructuralProfile,
    sem: ColumnSemanticProfile,
    include_advisories: bool,
) -> list[RecommendationItem]:
    items: list[RecommendationItem] = []
    col_name = struct.column_name
    ordinal = struct.ordinal
    total_rows = struct.total_rows
    if total_rows == 0:
        return items

    # 1. All-null column advisory
    if struct.null_count == total_rows:
        if include_advisories:
            items.append(
                _make_item(
                    evidence=evidence,
                    rule_code=RecommendationRuleCode.ADV_EMPTY_DATASET_OR_NULL_COLUMN,
                    classification=RecommendationClassification.ADVISORY_INSUFFICIENT_EVIDENCE,
                    readiness=RecommendationReadiness.NOT_EXECUTABLE,
                    operation=None,
                    scope=RecommendationScope.COLUMN,
                    column_name=col_name,
                    column_ordinal=ordinal,
                    metrics=(
                        _metric_count(
                            "column.null_count",
                            scope=QualityMetricScope.COLUMN,
                            column_name=col_name,
                            population=QualityPopulation.COLUMN_CANONICAL_CELLS,
                            value=struct.null_count,
                        ),
                    ),
                    explanation=(
                        f"Column '{col_name}' contains exclusively NULL values ({total_rows}/"
                        f"{total_rows}); aggregate evidence is insufficient to infer a target type."
                    ),
                    safety_limitations="Never invent missing values or drop columns automatically.",
                )
            )
        return items

    # 2. Empty-string and whitespace-only normalization (explicit flags; zero guessed markers)
    if struct.empty_string_count > 0 or struct.whitespace_only_count > 0:
        norm_metrics: list[SupportingMetricEvidence] = []
        if struct.empty_string_count > 0:
            norm_metrics.append(
                _metric_count(
                    "column.empty_string_count",
                    scope=QualityMetricScope.COLUMN,
                    column_name=col_name,
                    population=QualityPopulation.COLUMN_CANONICAL_CELLS,
                    value=struct.empty_string_count,
                )
            )
        if struct.whitespace_only_count > 0:
            norm_metrics.append(
                _metric_count(
                    "column.whitespace_only_count",
                    scope=QualityMetricScope.COLUMN,
                    column_name=col_name,
                    population=QualityPopulation.COLUMN_CANONICAL_CELLS,
                    value=struct.whitespace_only_count,
                )
            )
        cfg, issue = _validated_config_or_none(
            evidence,
            operation=TransformationOperationId.NORMALIZE_MISSING_VALUES,
            build_parameters=lambda: NormalizeMissingValuesParameters(
                column=col_name,
                exact_markers=(),
                normalize_empty_string=(struct.empty_string_count > 0),
                normalize_whitespace_only=(struct.whitespace_only_count > 0),
            ),
        )
        if cfg is not None:
            marker_caveat = (
                f" Note: {struct.potential_missing_marker_count} potential ASCII marker values "
                "require separate explicit exact_markers confirmation."
                if struct.potential_missing_marker_count > 0
                else ""
            )
            items.append(
                _make_item(
                    evidence=evidence,
                    rule_code=RecommendationRuleCode.NORMALIZE_MISSING_EMPTY_OR_WHITESPACE,
                    classification=RecommendationClassification.EXECUTABLE_TRANSFORMATION,
                    readiness=RecommendationReadiness.EXECUTABLE_SINGLE_STEP,
                    operation=TransformationOperationId.NORMALIZE_MISSING_VALUES,
                    scope=RecommendationScope.COLUMN,
                    column_name=col_name,
                    column_ordinal=ordinal,
                    metrics=tuple(norm_metrics),
                    explanation=(
                        f"Column '{col_name}' has {struct.empty_string_count} empty-string cells "
                        f"and {struct.whitespace_only_count} whitespace-only cells across "
                        f"{total_rows} rows; normalizing them to NULL removes blank-string "
                        "ambiguity without altering non-blank values."
                    ),
                    safety_limitations=(
                        "Normalizes only zero-length and Unicode White_Space-only cells to NULL; "
                        "surrounding whitespace on non-blank values is preserved."
                        + marker_caveat
                        + " Requires manual authorization."
                    ),
                    configuration=cfg,
                )
            )
        elif include_advisories:
            items.append(
                _make_item(
                    evidence=evidence,
                    rule_code=RecommendationRuleCode.ADV_TRANSFORMATION_CONTRACT_LIMIT,
                    classification=RecommendationClassification.ADVISORY_SAFETY_WARNING,
                    readiness=RecommendationReadiness.NOT_EXECUTABLE,
                    operation=TransformationOperationId.NORMALIZE_MISSING_VALUES,
                    scope=RecommendationScope.COLUMN,
                    column_name=col_name,
                    column_ordinal=ordinal,
                    metrics=tuple(norm_metrics),
                    explanation=(
                        f"Column '{col_name}' has blank values, but execution is blocked by "
                        f"Part 3.3 bounds: {issue}"
                    ),
                    safety_limitations="Cannot emit executable config exceeding contract bounds.",
                )
            )

    # 3. Potential missing-marker advisory (aggregate profiling emits counts only)
    if include_advisories and struct.potential_missing_marker_count > 0:
        items.append(
            _make_item(
                evidence=evidence,
                rule_code=RecommendationRuleCode.ADV_POTENTIAL_MISSING_MARKERS,
                classification=RecommendationClassification.ADVISORY_SAFETY_WARNING,
                readiness=RecommendationReadiness.REQUIRES_HUMAN_DECISION,
                operation=TransformationOperationId.NORMALIZE_MISSING_VALUES,
                scope=RecommendationScope.COLUMN,
                column_name=col_name,
                column_ordinal=ordinal,
                metrics=(
                    _metric_count(
                        "column.potential_missing_marker_count",
                        scope=QualityMetricScope.COLUMN,
                        column_name=col_name,
                        population=QualityPopulation.COLUMN_CANONICAL_CELLS,
                        value=struct.potential_missing_marker_count,
                    ),
                ),
                explanation=(
                    f"Column '{col_name}' contains {struct.potential_missing_marker_count} "
                    "cells matching observational ASCII missing-marker patterns across "
                    f"{total_rows} rows."
                ),
                safety_limitations=(
                    "ExtendedProfileResult v2 reports aggregate marker counts without exposing "
                    "observed literal marker strings or verifying whether markers represent true "
                    "missing values (for example literal '-'). Explicit user-supplied "
                    "exact_markers are required before normalizing markers."
                ),
            )
        )

    # 4. Semantic type & safety checks over semantic_eligible_count
    sem_count = sem.semantic_eligible_count
    if sem_count == 0:
        return items

    num = sem.numeric
    bool_p = sem.boolean
    date_p = sem.dates
    has_structural_blockers = (
        struct.empty_string_count > 0
        or struct.whitespace_only_count > 0
        or struct.potential_missing_marker_count > 0
    )

    emitted_cast_blocker = False

    if num.leading_zero_integer_candidate_count > 0:
        emitted_cast_blocker = True
        if include_advisories:
            items.append(
                _make_item(
                    evidence=evidence,
                    rule_code=RecommendationRuleCode.ADV_LEADING_ZERO_ID_RISK,
                    classification=RecommendationClassification.ADVISORY_SAFETY_WARNING,
                    readiness=RecommendationReadiness.NOT_EXECUTABLE,
                    operation=TransformationOperationId.CAST_COLUMN,
                    scope=RecommendationScope.COLUMN,
                    column_name=col_name,
                    column_ordinal=ordinal,
                    metrics=(
                        _metric_count(
                            "column.leading_zero_integer_count",
                            scope=QualityMetricScope.COLUMN,
                            column_name=col_name,
                            population=QualityPopulation.COLUMN_NUMERIC_INTEGER_CANDIDATES,
                            value=num.leading_zero_integer_candidate_count,
                        ),
                        _metric_count(
                            "column.integer_candidate_count",
                            scope=QualityMetricScope.COLUMN,
                            column_name=col_name,
                            population=QualityPopulation.COLUMN_SEMANTIC_ELIGIBLE_VALUES,
                            value=num.integer_candidate_count,
                        ),
                    ),
                    explanation=(
                        f"Column '{col_name}' has {num.leading_zero_integer_candidate_count} "
                        f"integer-shaped values retaining leading zeros out of "
                        f"{num.integer_candidate_count} integer candidates; numeric casting is "
                        "excluded to preserve leading-zero identifiers."
                    ),
                    safety_limitations=(
                        "Numeric Int64/Decimal casts strip leading zeros on integer codes; "
                        "keep identifier columns as String."
                    ),
                )
            )

    if num.signed_int64_out_of_range_count > 0:
        emitted_cast_blocker = True
        if include_advisories:
            items.append(
                _make_item(
                    evidence=evidence,
                    rule_code=RecommendationRuleCode.ADV_INT64_OVERFLOW,
                    classification=RecommendationClassification.ADVISORY_SAFETY_WARNING,
                    readiness=RecommendationReadiness.NOT_EXECUTABLE,
                    operation=TransformationOperationId.CAST_COLUMN,
                    scope=RecommendationScope.COLUMN,
                    column_name=col_name,
                    column_ordinal=ordinal,
                    metrics=(
                        _metric_count(
                            "column.signed_int64_out_of_range_count",
                            scope=QualityMetricScope.COLUMN,
                            column_name=col_name,
                            population=QualityPopulation.COLUMN_NUMERIC_INTEGER_CANDIDATES,
                            value=num.signed_int64_out_of_range_count,
                        ),
                    ),
                    explanation=(
                        f"Column '{col_name}' contains {num.signed_int64_out_of_range_count} "
                        "integer candidates outside signed 64-bit bounds; Int64 conversion is "
                        "unsafe and would fail or overflow."
                    ),
                    safety_limitations="Signed Int64 supports values in [-(2^63), 2^63 - 1] only.",
                )
            )

    if num.scientific_candidate_count > 0:
        emitted_cast_blocker = True
        if include_advisories:
            items.append(
                _make_item(
                    evidence=evidence,
                    rule_code=RecommendationRuleCode.ADV_SCIENTIFIC_NOTATION,
                    classification=RecommendationClassification.ADVISORY_SAFETY_WARNING,
                    readiness=RecommendationReadiness.NOT_EXECUTABLE,
                    operation=TransformationOperationId.CAST_COLUMN,
                    scope=RecommendationScope.COLUMN,
                    column_name=col_name,
                    column_ordinal=ordinal,
                    metrics=(
                        _metric_count(
                            "column.scientific_candidate_count",
                            scope=QualityMetricScope.COLUMN,
                            column_name=col_name,
                            population=QualityPopulation.COLUMN_SEMANTIC_ELIGIBLE_VALUES,
                            value=num.scientific_candidate_count,
                        ),
                    ),
                    explanation=(
                        f"Column '{col_name}' contains {num.scientific_candidate_count} values "
                        "in scientific notation, which strict Part 3.3 Decimal/Int64 casts reject."
                    ),
                    safety_limitations=(
                        "Scientific notation strings are excluded from automatic Decimal/Int64 "
                        "casts to avoid float rounding or unexpected scale expansion."
                    ),
                )
            )

    if date_p.invalid_iso_date_like_count > 0 or date_p.invalid_slash_date_like_count > 0:
        emitted_cast_blocker = True
        if include_advisories:
            invalid_metrics: list[SupportingMetricEvidence] = []
            if date_p.invalid_iso_date_like_count > 0:
                invalid_metrics.append(
                    _metric_count(
                        "column.invalid_iso_date_like_count",
                        scope=QualityMetricScope.COLUMN,
                        column_name=col_name,
                        population=QualityPopulation.COLUMN_ISO_DATE_SHAPED_VALUES,
                        value=date_p.invalid_iso_date_like_count,
                    )
                )
            if not invalid_metrics:
                invalid_metrics.append(
                    _metric_count(
                        "column.non_blank_count",
                        scope=QualityMetricScope.COLUMN,
                        column_name=col_name,
                        population=QualityPopulation.COLUMN_CANONICAL_CELLS,
                        value=struct.non_blank_count,
                    )
                )
            items.append(
                _make_item(
                    evidence=evidence,
                    rule_code=RecommendationRuleCode.ADV_INVALID_DATE_LITERALS,
                    classification=RecommendationClassification.ADVISORY_SAFETY_WARNING,
                    readiness=RecommendationReadiness.NOT_EXECUTABLE,
                    operation=TransformationOperationId.CAST_COLUMN,
                    scope=RecommendationScope.COLUMN,
                    column_name=col_name,
                    column_ordinal=ordinal,
                    metrics=tuple(invalid_metrics),
                    explanation=(
                        f"Column '{col_name}' contains invalid calendar date-like literals "
                        f"({date_p.invalid_iso_date_like_count} ISO-like, "
                        f"{date_p.invalid_slash_date_like_count} slash-like); Date casting is "
                        "excluded because all-or-nothing validation would fail."
                    ),
                    safety_limitations=(
                        "Invalid calendar dates are never coerced or nulled silently."
                    ),
                )
            )

    slash_ambiguous = date_p.slash_date_shape_count > 0 and (
        date_p.ambiguous_date_count > 0
        or (date_p.day_first_only_count > 0 and date_p.month_first_only_count > 0)
        or (
            date_p.day_first_only_count == 0
            and date_p.month_first_only_count == 0
            and date_p.both_formats_same_date_count > 0
        )
    )
    if slash_ambiguous:
        emitted_cast_blocker = True
        if include_advisories:
            ambig_metrics: tuple[SupportingMetricEvidence, ...] = (
                (
                    _metric_count(
                        "column.ambiguous_slash_date_count",
                        scope=QualityMetricScope.COLUMN,
                        column_name=col_name,
                        population=QualityPopulation.COLUMN_SLASH_DATE_SHAPED_VALUES,
                        value=date_p.ambiguous_date_count,
                    ),
                )
                if date_p.ambiguous_date_count > 0
                else (
                    _metric_count(
                        "column.non_blank_count",
                        scope=QualityMetricScope.COLUMN,
                        column_name=col_name,
                        population=QualityPopulation.COLUMN_CANONICAL_CELLS,
                        value=struct.non_blank_count,
                    ),
                )
            )
            items.append(
                _make_item(
                    evidence=evidence,
                    rule_code=RecommendationRuleCode.ADV_AMBIGUOUS_DATE_FORMAT,
                    classification=RecommendationClassification.ADVISORY_SAFETY_WARNING,
                    readiness=RecommendationReadiness.REQUIRES_HUMAN_DECISION,
                    operation=TransformationOperationId.CAST_COLUMN,
                    scope=RecommendationScope.COLUMN,
                    column_name=col_name,
                    column_ordinal=ordinal,
                    metrics=ambig_metrics,
                    explanation=(
                        f"Column '{col_name}' contains slash dates where day/month order cannot "
                        f"be proven safely from aggregate evidence "
                        f"(ambiguous={date_p.ambiguous_date_count}, "
                        f"day_first_only={date_p.day_first_only_count}, "
                        f"month_first_only={date_p.month_first_only_count}, "
                        f"symmetric={date_p.both_formats_same_date_count})."
                    ),
                    safety_limitations=(
                        "Ambiguous slash dates never auto-select DD/MM/YYYY vs MM/DD/YYYY; "
                        "explicit human choice of date_format is required."
                    ),
                )
            )

    # Now determine if ONE clean candidate type covers 100% of sem_count with zero blockers
    candidate_rule: RecommendationRuleCode | None = None
    candidate_target_type: CastTargetType | None = None
    candidate_param_kwargs: dict[str, Any] = {}
    candidate_metrics: tuple[SupportingMetricEvidence, ...] = ()
    candidate_explanation = ""
    candidate_limitations = ""

    pure_int64 = (
        num.integer_candidate_count == sem_count
        and num.leading_zero_integer_candidate_count == 0
        and num.signed_int64_out_of_range_count == 0
        and num.fixed_point_candidate_count == 0
        and num.scientific_candidate_count == 0
        and bool_p.candidate_count == 0
        and date_p.total_supported_date_shape_count == 0
        and sem.residual_unclassified_text_count == 0
    )
    pure_decimal = (
        (num.integer_candidate_count + num.fixed_point_candidate_count) == sem_count
        and num.fixed_point_candidate_count > 0
        and num.scientific_candidate_count == 0
        and num.leading_zero_integer_candidate_count == 0
        and bool_p.candidate_count == 0
        and date_p.total_supported_date_shape_count == 0
        and sem.residual_unclassified_text_count == 0
    )
    pure_boolean = (
        bool_p.candidate_count == sem_count
        and num.supported_numeric_candidate_count == 0
        and date_p.total_supported_date_shape_count == 0
        and sem.residual_unclassified_text_count == 0
    )
    pure_date_iso = (
        date_p.valid_iso_date_count == sem_count
        and date_p.invalid_iso_date_like_count == 0
        and date_p.slash_date_shape_count == 0
        and num.supported_numeric_candidate_count == 0
        and bool_p.candidate_count == 0
        and sem.residual_unclassified_text_count == 0
    )
    pure_date_dmy = (
        date_p.slash_date_shape_count == sem_count
        and date_p.invalid_slash_date_like_count == 0
        and date_p.ambiguous_date_count == 0
        and date_p.day_first_only_count > 0
        and date_p.month_first_only_count == 0
        and num.supported_numeric_candidate_count == 0
        and bool_p.candidate_count == 0
        and sem.residual_unclassified_text_count == 0
    )
    pure_date_mdy = (
        date_p.slash_date_shape_count == sem_count
        and date_p.invalid_slash_date_like_count == 0
        and date_p.ambiguous_date_count == 0
        and date_p.month_first_only_count > 0
        and date_p.day_first_only_count == 0
        and num.supported_numeric_candidate_count == 0
        and bool_p.candidate_count == 0
        and sem.residual_unclassified_text_count == 0
    )

    if pure_int64:
        candidate_rule = RecommendationRuleCode.CAST_INT64
        candidate_target_type = CastTargetType.INT64
        candidate_metrics = (
            _metric_ratio(
                "column.integer_candidate_rate",
                scope=QualityMetricScope.COLUMN,
                column_name=col_name,
                population=QualityPopulation.COLUMN_SEMANTIC_ELIGIBLE_VALUES,
                numerator=num.integer_candidate_count,
                denominator=sem_count,
            ),
            _metric_count(
                "column.leading_zero_integer_count",
                scope=QualityMetricScope.COLUMN,
                column_name=col_name,
                population=QualityPopulation.COLUMN_NUMERIC_INTEGER_CANDIDATES,
                value=0,
            ),
            _metric_count(
                "column.signed_int64_out_of_range_count",
                scope=QualityMetricScope.COLUMN,
                column_name=col_name,
                population=QualityPopulation.COLUMN_NUMERIC_INTEGER_CANDIDATES,
                value=0,
            ),
        )
        candidate_explanation = (
            f"All {sem_count} semantic-eligible values in '{col_name}' match signed Int64 "
            "grammar with 0 leading-zero integers and 0 overflow values."
        )
        candidate_limitations = (
            "Profiling strips surrounding whitespace observationally; strict Int64 execution "
            "fails all-or-nothing if un-trimmed cells are present. Even valid integers may "
            "represent categorical codes rather than quantities."
        )
    elif pure_decimal:
        int_w = num.maximum_lexical_integer_digit_width or 1
        frac_w = num.maximum_fractional_digit_count or 0
        coeff_w = num.maximum_coefficient_digit_count or 1
        needed_precision = max(1, int_w + frac_w, coeff_w)
        dec_metrics = (
            _metric_count(
                "column.fixed_point_candidate_count",
                scope=QualityMetricScope.COLUMN,
                column_name=col_name,
                population=QualityPopulation.COLUMN_SEMANTIC_ELIGIBLE_VALUES,
                value=num.fixed_point_candidate_count,
            ),
            _metric_ratio(
                "column.supported_numeric_candidate_rate",
                scope=QualityMetricScope.COLUMN,
                column_name=col_name,
                population=QualityPopulation.COLUMN_SEMANTIC_ELIGIBLE_VALUES,
                numerator=num.integer_candidate_count + num.fixed_point_candidate_count,
                denominator=sem_count,
            ),
        )
        if needed_precision > SUPPORTED_DECIMAL_MAX_PRECISION:
            emitted_cast_blocker = True
            if include_advisories:
                items.append(
                    _make_item(
                        evidence=evidence,
                        rule_code=RecommendationRuleCode.ADV_DECIMAL_PRECISION_EXCEEDED,
                        classification=RecommendationClassification.ADVISORY_SAFETY_WARNING,
                        readiness=RecommendationReadiness.NOT_EXECUTABLE,
                        operation=TransformationOperationId.CAST_COLUMN,
                        scope=RecommendationScope.COLUMN,
                        column_name=col_name,
                        column_ordinal=ordinal,
                        metrics=dec_metrics,
                        explanation=(
                            f"Column '{col_name}' requires Decimal({needed_precision}, {frac_w}), "
                            f"which exceeds the maximum supported precision of "
                            f"{SUPPORTED_DECIMAL_MAX_PRECISION}."
                        ),
                        safety_limitations=(
                            "Exact Decimal precision above 38 digits is unsupported; never "
                            "downgrade to binary float64."
                        ),
                    )
                )
        else:
            candidate_rule = RecommendationRuleCode.CAST_DECIMAL
            candidate_target_type = CastTargetType.DECIMAL
            candidate_param_kwargs = {"precision": needed_precision, "scale": frac_w}
            candidate_metrics = dec_metrics
            candidate_explanation = (
                f"All {sem_count} semantic-eligible values in '{col_name}' match fixed-point "
                f"Decimal({needed_precision}, {frac_w}) with {num.fixed_point_candidate_count} "
                f"decimal literals, scale={frac_w}, max integer width={int_w}, and 0 scientific "
                "notation literals."
            )
            candidate_limitations = (
                "Profiling strips surrounding whitespace observationally and tracks leading-zero "
                "protection on integer-only literals; strict execution rejects un-trimmed cells, "
                "short '.5'/'12.' syntax, and any fixed-point leading zeros all-or-nothing."
            )
    elif pure_boolean:
        candidate_rule = RecommendationRuleCode.CAST_BOOLEAN
        candidate_target_type = CastTargetType.BOOLEAN
        candidate_param_kwargs = {"true_tokens": ("true",), "false_tokens": ("false",)}
        candidate_metrics = (
            _metric_ratio(
                "column.boolean_candidate_rate",
                scope=QualityMetricScope.COLUMN,
                column_name=col_name,
                population=QualityPopulation.COLUMN_SEMANTIC_ELIGIBLE_VALUES,
                numerator=bool_p.candidate_count,
                denominator=sem_count,
            ),
        )
        candidate_explanation = (
            f"All {sem_count} semantic-eligible values in '{col_name}' match ASCII Boolean "
            f"vocabulary (true={bool_p.true_token_count}, false={bool_p.false_token_count})."
        )
        candidate_limitations = (
            "Profiling matches ASCII 'true'/'false' case-insensitively and strips surrounding "
            "whitespace observationally; default strict cast matches lowercase 'true'/'false' only "
            "unless custom true_tokens/false_tokens are supplied."
        )
    elif pure_date_iso or pure_date_dmy or pure_date_mdy:
        if pure_date_iso:
            candidate_rule = RecommendationRuleCode.CAST_DATE_ISO
            date_fmt = ExplicitDateFormat.ISO_YYYY_MM_DD
            date_metric = _metric_ratio(
                "column.valid_iso_date_rate",
                scope=QualityMetricScope.COLUMN,
                column_name=col_name,
                population=QualityPopulation.COLUMN_ISO_DATE_SHAPED_VALUES,
                numerator=date_p.valid_iso_date_count,
                denominator=date_p.iso_date_shape_count,
            )
        elif pure_date_dmy:
            candidate_rule = RecommendationRuleCode.CAST_DATE_DMY_SLASH
            date_fmt = ExplicitDateFormat.DMY_SLASH
            date_metric = _metric_ratio(
                "column.marker_excluding_presence_rate",
                scope=QualityMetricScope.COLUMN,
                column_name=col_name,
                population=QualityPopulation.COLUMN_CANONICAL_CELLS,
                numerator=sem_count,
                denominator=total_rows,
            )
        else:
            candidate_rule = RecommendationRuleCode.CAST_DATE_MDY_SLASH
            date_fmt = ExplicitDateFormat.MDY_SLASH
            date_metric = _metric_ratio(
                "column.marker_excluding_presence_rate",
                scope=QualityMetricScope.COLUMN,
                column_name=col_name,
                population=QualityPopulation.COLUMN_CANONICAL_CELLS,
                numerator=sem_count,
                denominator=total_rows,
            )
        candidate_target_type = CastTargetType.DATE
        candidate_param_kwargs = {"date_format": date_fmt}
        candidate_metrics = (date_metric,)
        candidate_explanation = (
            f"All {sem_count} semantic-eligible values in '{col_name}' are calendar-valid "
            f"dates compatible with explicit format '{date_fmt.value}'."
        )
        candidate_limitations = (
            "Profiling strips surrounding whitespace observationally; strict Date cast rejects "
            "un-trimmed cells and any future ambiguous or mismatched date format all-or-nothing."
        )

    if candidate_rule is not None and candidate_target_type is not None:
        if has_structural_blockers:
            if include_advisories:
                blocker_metrics: list[SupportingMetricEvidence] = list(candidate_metrics)
                if struct.empty_string_count > 0:
                    blocker_metrics.append(
                        _metric_count(
                            "column.empty_string_count",
                            scope=QualityMetricScope.COLUMN,
                            column_name=col_name,
                            population=QualityPopulation.COLUMN_CANONICAL_CELLS,
                            value=struct.empty_string_count,
                        )
                    )
                if struct.whitespace_only_count > 0:
                    blocker_metrics.append(
                        _metric_count(
                            "column.whitespace_only_count",
                            scope=QualityMetricScope.COLUMN,
                            column_name=col_name,
                            population=QualityPopulation.COLUMN_CANONICAL_CELLS,
                            value=struct.whitespace_only_count,
                        )
                    )
                if struct.potential_missing_marker_count > 0:
                    blocker_metrics.append(
                        _metric_count(
                            "column.potential_missing_marker_count",
                            scope=QualityMetricScope.COLUMN,
                            column_name=col_name,
                            population=QualityPopulation.COLUMN_CANONICAL_CELLS,
                            value=struct.potential_missing_marker_count,
                        )
                    )
                items.append(
                    _make_item(
                        evidence=evidence,
                        rule_code=RecommendationRuleCode.ADV_MULTI_STEP_PREREQUISITE,
                        classification=RecommendationClassification.ADVISORY_PREREQUISITE_REQUIRED,
                        readiness=RecommendationReadiness.REQUIRES_MULTI_STEP_PIPELINE,
                        operation=TransformationOperationId.CAST_COLUMN,
                        scope=RecommendationScope.COLUMN,
                        column_name=col_name,
                        column_ordinal=ordinal,
                        metrics=tuple(blocker_metrics),
                        explanation=(
                            f"Column '{col_name}' is semantically compatible with "
                            f"{candidate_target_type.value}, but also contains non-null "
                            f"blank/marker strings (empty={struct.empty_string_count}, "
                            f"whitespace_only={struct.whitespace_only_count}, "
                            f"potential_markers={struct.potential_missing_marker_count}). "
                            "Missing-value normalization must run before casting; multi-step "
                            "chaining awaits Phase 4 pipelines."
                        ),
                        safety_limitations=(
                            "Standalone Part 3.3.4 HTTP transformations execute on canonical_v1 "
                            "inputs only; running cast_column directly before missing-value "
                            "cleanup fails all-or-nothing."
                        ),
                    )
                )
        else:
            cfg, issue = _validated_config_or_none(
                evidence,
                operation=TransformationOperationId.CAST_COLUMN,
                build_parameters=lambda: CastColumnParameters(
                    column=col_name,
                    target_type=candidate_target_type,
                    **candidate_param_kwargs,
                ),
            )
            if cfg is not None:
                items.append(
                    _make_item(
                        evidence=evidence,
                        rule_code=candidate_rule,
                        classification=RecommendationClassification.EXECUTABLE_TRANSFORMATION,
                        readiness=RecommendationReadiness.EXECUTABLE_SINGLE_STEP,
                        operation=TransformationOperationId.CAST_COLUMN,
                        scope=RecommendationScope.COLUMN,
                        column_name=col_name,
                        column_ordinal=ordinal,
                        metrics=candidate_metrics,
                        explanation=candidate_explanation,
                        safety_limitations=(
                            candidate_limitations + " Requires manual authorization."
                        ),
                        configuration=cfg,
                    )
                )
            elif include_advisories:
                items.append(
                    _make_item(
                        evidence=evidence,
                        rule_code=RecommendationRuleCode.ADV_TRANSFORMATION_CONTRACT_LIMIT,
                        classification=RecommendationClassification.ADVISORY_SAFETY_WARNING,
                        readiness=RecommendationReadiness.NOT_EXECUTABLE,
                        operation=TransformationOperationId.CAST_COLUMN,
                        scope=RecommendationScope.COLUMN,
                        column_name=col_name,
                        column_ordinal=ordinal,
                        metrics=candidate_metrics,
                        explanation=(
                            f"Column '{col_name}' qualifies semantically for casting, but is "
                            f"blocked by Part 3.3 contract limits: {issue}"
                        ),
                        safety_limitations=(
                            "Cannot emit executable config exceeding contract bounds."
                        ),
                    )
                )
    elif include_advisories and not emitted_cast_blocker:
        # Check for mixed / heterogeneous candidate signals vs clean pure string column
        has_partial_typed_signals = (
            num.supported_numeric_candidate_count > 0
            or bool_p.candidate_count > 0
            or date_p.total_supported_date_shape_count > 0
        )
        if has_partial_typed_signals and sem.residual_unclassified_text_count >= 0:
            items.append(
                _make_item(
                    evidence=evidence,
                    rule_code=RecommendationRuleCode.ADV_MIXED_OR_INSUFFICIENT_EVIDENCE,
                    classification=RecommendationClassification.ADVISORY_INSUFFICIENT_EVIDENCE,
                    readiness=RecommendationReadiness.NOT_EXECUTABLE,
                    operation=None,
                    scope=RecommendationScope.COLUMN,
                    column_name=col_name,
                    column_ordinal=ordinal,
                    metrics=(
                        _metric_count(
                            "column.marker_excluding_presence_count",
                            scope=QualityMetricScope.COLUMN,
                            column_name=col_name,
                            population=QualityPopulation.COLUMN_CANONICAL_CELLS,
                            value=sem_count,
                        ),
                    ),
                    explanation=(
                        f"Column '{col_name}' contains mixed or heterogeneous literal patterns "
                        f"across {sem_count} semantic-eligible values "
                        f"(numeric={num.supported_numeric_candidate_count}, "
                        f"boolean={bool_p.candidate_count}, "
                        f"dates={date_p.total_supported_date_shape_count}, "
                        f"residual_text={sem.residual_unclassified_text_count}); "
                        "no single type cast is safe."
                    ),
                    safety_limitations=(
                        "Mixed-representation columns remain String rather than silently coercing "
                        "or nulling non-conforming values."
                    ),
                )
            )

    return items


def generate_recommendations(
    evidence: RecommendationEvidenceBundle,
    *,
    configuration: RecommendationConfiguration | None = None,
) -> RecommendationSetResult:
    """Deterministically derive explainable single-step recommendations and safety advisories."""
    if not isinstance(evidence, RecommendationEvidenceBundle):
        raise InvalidInputError("evidence must be a validated RecommendationEvidenceBundle.")
    cfg = configuration or RecommendationConfiguration.default()
    if not isinstance(cfg, RecommendationConfiguration):
        raise InvalidInputError("configuration must be a RecommendationConfiguration.")

    identity = RecommendationIdentity.for_bundle(evidence=evidence, configuration=cfg)

    raw_items: list[RecommendationItem] = []
    raw_items.extend(_evaluate_dataset_rules(evidence, include_advisories=cfg.include_advisories))

    semantic_by_name = {col.column_name: col for col in evidence.profile.columns}
    for struct in evidence.profile.structural_profile.columns:
        sem = semantic_by_name[struct.column_name]
        raw_items.extend(
            _evaluate_column_rules(
                evidence,
                struct=struct,
                sem=sem,
                include_advisories=cfg.include_advisories,
            )
        )

    ordered = sorted(raw_items, key=lambda item: item.sort_key())
    truncated = len(ordered) > cfg.max_recommendations
    bounded = tuple(ordered[: cfg.max_recommendations])

    executable_count = sum(
        1
        for i in bounded
        if i.classification == RecommendationClassification.EXECUTABLE_TRANSFORMATION
    )
    advisory_count = len(bounded) - executable_count
    safety_count = sum(
        1
        for i in bounded
        if i.classification == RecommendationClassification.ADVISORY_SAFETY_WARNING
    )
    prereq_count = sum(
        1
        for i in bounded
        if i.classification == RecommendationClassification.ADVISORY_PREREQUISITE_REQUIRED
    )
    insuff_count = sum(
        1
        for i in bounded
        if i.classification == RecommendationClassification.ADVISORY_INSUFFICIENT_EVIDENCE
    )
    linked_failed = sum(1 for i in bounded if i.related_failed_rule_ids)

    trust_boundary = (
        evidence.assessment_result.observations.identity.trust_boundary_level
        if evidence.assessment_result is not None
        else evidence.identity.trust_boundary_level
    )

    result = RecommendationSetResult(
        result_schema_version=RECOMMENDATION_RESULT_SCHEMA_VERSION,
        registry_version=RECOMMENDATION_REGISTRY_VERSION,
        engine_version=RECOMMENDATION_ENGINE_VERSION,
        config_version=cfg.config_version,
        identity=identity,
        set_identity_fingerprint=identity.fingerprint(),
        evidence_trust_boundary=trust_boundary,
        summary=RecommendationSummary(
            total_recommendations=len(bounded),
            executable_count=executable_count,
            advisory_count=advisory_count,
            safety_warning_count=safety_count,
            prerequisite_required_count=prereq_count,
            insufficient_evidence_count=insuff_count,
            linked_failed_rule_count=linked_failed,
            truncated_by_limit=truncated,
        ),
        recommendations=bounded,
    )
    # Enforce zero disallowed raw-data keys before returning.
    _scan_no_forbidden_keys(result.to_canonical_dict())
    return result


class TransformationImpactStatus(StrEnum):
    """Exact outcome classification for read-only transformation impact simulation."""

    EXECUTABLE_VERIFIED = "executable_verified"
    BLOCKED_CONVERSION_FAILURE = "blocked_conversion_failure"


@dataclass(frozen=True, slots=True)
class TransformationImpactSummary:
    """Precise, non-overlapping row/cell accounting for a simulated transformation."""

    status: TransformationImpactStatus
    operation: TransformationOperationId
    will_succeed_execution: bool
    preview_completed: bool
    input_row_count: int
    expected_output_row_count: int | None
    removed_row_count: int
    affected_row_count: int
    changed_row_count: int
    unchanged_row_count: int
    rejected_row_count: int
    convertible_row_count: int
    null_row_count: int | None
    changed_cell_count: int | None
    changed_column_count: int | None
    failure_reason_counts: Mapping[str, int]

    def __post_init__(self) -> None:
        if not isinstance(self.status, TransformationImpactStatus):
            raise InvalidInputError("Invalid transformation impact status.")
        if not isinstance(self.operation, TransformationOperationId):
            raise InvalidInputError("Invalid transformation operation.")
        _require_bool(self.will_succeed_execution, field_name="will_succeed_execution")
        _require_bool(self.preview_completed, field_name="preview_completed")
        if not self.preview_completed:
            raise DataIntegrityError("TransformationImpactSummary requires preview_completed=True.")

        for fname, val in (
            ("input_row_count", self.input_row_count),
            ("removed_row_count", self.removed_row_count),
            ("affected_row_count", self.affected_row_count),
            ("changed_row_count", self.changed_row_count),
            ("unchanged_row_count", self.unchanged_row_count),
            ("rejected_row_count", self.rejected_row_count),
            ("convertible_row_count", self.convertible_row_count),
        ):
            _require_non_bool_int(val, field_name=fname, minimum=0)
        for opt_name, opt_val in (
            ("expected_output_row_count", self.expected_output_row_count),
            ("null_row_count", self.null_row_count),
            ("changed_cell_count", self.changed_cell_count),
            ("changed_column_count", self.changed_column_count),
        ):
            if opt_val is not None:
                _require_non_bool_int(opt_val, field_name=opt_name, minimum=0)

        sorted_failures: dict[str, int] = {}
        valid_reasons = frozenset(r.value for r in TransformationFailureReason)
        for k, v in sorted(self.failure_reason_counts.items()):
            if not isinstance(k, str) or k not in valid_reasons:
                raise DataIntegrityError("Unsupported transformation failure reason in preview.")
            cnt = _require_non_bool_int(v, field_name=f"failure_reason_counts[{k}]", minimum=1)
            sorted_failures[k] = cnt
        object.__setattr__(self, "failure_reason_counts", MappingProxyType(sorted_failures))

        if self.status == TransformationImpactStatus.EXECUTABLE_VERIFIED:
            if not self.will_succeed_execution:
                raise DataIntegrityError("executable_verified preview must set will_succeed=True.")
            if self.expected_output_row_count is None:
                raise DataIntegrityError(
                    "executable_verified preview requires expected_output_row_count."
                )
            if self.rejected_row_count != 0 or sorted_failures:
                raise DataIntegrityError(
                    "executable_verified preview cannot report rejected rows or failure reasons."
                )
            if self.affected_row_count + self.unchanged_row_count != self.input_row_count:
                raise DataIntegrityError(
                    "Preview row accounting invariant violated (affected + unchanged != input)."
                )
            if self.expected_output_row_count + self.removed_row_count != self.input_row_count:
                raise DataIntegrityError(
                    "Preview output accounting invariant violated (output + removed != input)."
                )
        else:
            if self.operation != TransformationOperationId.CAST_COLUMN:
                raise DataIntegrityError(
                    "blocked_conversion_failure is only valid for cast_column."
                )
            if self.will_succeed_execution or self.expected_output_row_count is not None:
                raise DataIntegrityError(
                    "Blocked all-or-nothing preview must report will_succeed=False and "
                    "expected_output_row_count=None."
                )
            if (
                self.removed_row_count != 0
                or self.changed_row_count != 0
                or self.unchanged_row_count != self.input_row_count
            ):
                raise DataIntegrityError(
                    "Blocked all-or-nothing preview must preserve unchanged=input and changed=0."
                )
            if self.rejected_row_count < 1 or sum(sorted_failures.values()) != (
                self.rejected_row_count
            ):
                raise DataIntegrityError(
                    "Blocked cast preview failure_reason_counts must sum to rejected_row_count."
                )
            if self.null_row_count is None or (
                self.rejected_row_count + self.convertible_row_count + self.null_row_count
                != self.input_row_count
            ):
                raise DataIntegrityError(
                    "Blocked cast preview must partition input rows into "
                    "rejected + convertible + null."
                )
            if self.affected_row_count != self.rejected_row_count + self.convertible_row_count:
                raise DataIntegrityError(
                    "Blocked cast preview affected_row_count must equal rejected + convertible."
                )

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "status": str(self.status),
            "operation": str(self.operation),
            "will_succeed_execution": self.will_succeed_execution,
            "preview_completed": self.preview_completed,
            "input_row_count": self.input_row_count,
            "expected_output_row_count": self.expected_output_row_count,
            "removed_row_count": self.removed_row_count,
            "affected_row_count": self.affected_row_count,
            "changed_row_count": self.changed_row_count,
            "unchanged_row_count": self.unchanged_row_count,
            "rejected_row_count": self.rejected_row_count,
            "convertible_row_count": self.convertible_row_count,
            "null_row_count": self.null_row_count,
            "changed_cell_count": self.changed_cell_count,
            "changed_column_count": self.changed_column_count,
            "failure_reason_counts": dict(self.failure_reason_counts),
        }


@dataclass(frozen=True, slots=True)
class TransformationImpactPreviewResult:
    """Complete verified read-only simulation summary bound to canonical input and config."""

    preview_version: str
    dataset_id: DatasetId
    materialization_id: MaterializationId
    input_artifact_id: ArtifactId
    input_artifact_sha256: str
    configuration_fingerprint: str
    execution_identity_fingerprint: str
    summary: TransformationImpactSummary
    input_schema: TransformationSchema
    predicted_output_schema: TransformationSchema
    warnings: tuple[str, ...]
    limitations: tuple[str, ...]

    def __post_init__(self) -> None:
        if self.preview_version != IMPACT_PREVIEW_PROTOCOL_VERSION:
            raise DataIntegrityError("Unsupported transformation impact preview version.")
        _require_sha256_hex(self.input_artifact_sha256, field_name="input_artifact_sha256")
        _require_sha256_hex(self.configuration_fingerprint, field_name="configuration_fingerprint")
        _require_sha256_hex(
            self.execution_identity_fingerprint,
            field_name="execution_identity_fingerprint",
        )

    def to_canonical_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "preview_version": self.preview_version,
            "dataset_id": str(self.dataset_id),
            "materialization_id": str(self.materialization_id),
            "input_artifact_id": str(self.input_artifact_id),
            "input_artifact_sha256": self.input_artifact_sha256,
            "configuration_fingerprint": self.configuration_fingerprint,
            "execution_identity_fingerprint": self.execution_identity_fingerprint,
            "summary": self.summary.to_canonical_dict(),
            "input_schema": self.input_schema.to_canonical_dict(),
            "predicted_output_schema": self.predicted_output_schema.to_canonical_dict(),
            "warnings": list(self.warnings),
            "limitations": list(self.limitations),
        }
        _scan_no_forbidden_keys(payload)
        return payload


__all__ = [
    "DEFAULT_MAX_RECOMMENDATIONS",
    "IMPACT_PREVIEW_PROTOCOL_VERSION",
    "MAX_RECOMMENDATIONS_LIMIT",
    "QUALITY_METRIC_REGISTRY",
    "RECOMMENDATION_CONFIG_VERSION",
    "RECOMMENDATION_ENGINE_VERSION",
    "RECOMMENDATION_REGISTRY_VERSION",
    "RECOMMENDATION_RESULT_SCHEMA_VERSION",
    "RecommendationClassification",
    "RecommendationConfiguration",
    "RecommendationEvidenceBundle",
    "RecommendationIdentity",
    "RecommendationItem",
    "RecommendationReadiness",
    "RecommendationRuleCode",
    "RecommendationScope",
    "RecommendationSetResult",
    "RecommendationSummary",
    "SupportingMetricEvidence",
    "TransformationImpactPreviewResult",
    "TransformationImpactStatus",
    "TransformationImpactSummary",
    "generate_recommendations",
    "validate_and_adapt_recommendation_evidence",
]
