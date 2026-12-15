"""Deterministic quality expectation evaluation, scoring, serialization, and validation."""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping
from dataclasses import dataclass
from fractions import Fraction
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
)
from lighthouse_engine.domain.quality import (
    QUALITY_ASSESSMENT_ALGORITHM_VERSION,
    QUALITY_ASSESSMENT_CONFIG_VERSION,
    QUALITY_ASSESSMENT_RESULT_VERSION,
    QUALITY_METRIC_REGISTRY,
    QUALITY_METRIC_REGISTRY_VERSION,
    ExactRatio,
    ExpectationOperator,
    MeasurementAvailability,
    QualityAssessmentConfiguration,
    QualityAssessmentIdentity,
    QualityAssessmentResult,
    QualityEvidenceBundle,
    QualityEvidenceIdentity,
    QualityExpectation,
    QualityMeasurement,
    QualityMetricScope,
    QualityMetricUnit,
    QualityObservation,
    QualityObservationSet,
    QualityPopulation,
    QualityRuleOutcome,
    QualitySeverity,
    QualityThreshold,
    RuleOutcomeStatus,
    SeverityFailureCounts,
    extract_quality_measurement,
    get_metric_definition,
    observe_quality_evidence,
    validate_configuration_against_evidence,
)
from lighthouse_engine.errors import DataIntegrityError, InvalidInputError

REASON_EXPECTATION_SATISFIED = "EXPECTATION_SATISFIED"
REASON_EXPECTATION_NOT_SATISFIED = "EXPECTATION_NOT_SATISFIED"
REASON_ZERO_DENOMINATOR = "ZERO_DENOMINATOR"
REASON_EVIDENCE_UNAVAILABLE = "EVIDENCE_UNAVAILABLE"

_CONDITIONAL_POPULATIONS: frozenset[QualityPopulation] = frozenset(
    {
        QualityPopulation.COLUMN_ISO_DATE_SHAPED_VALUES,
        QualityPopulation.COLUMN_SLASH_DATE_SHAPED_VALUES,
        QualityPopulation.COLUMN_NUMERIC_INTEGER_CANDIDATES,
        QualityPopulation.COLUMN_NUMERIC_SUPPORTED_CANDIDATES,
        QualityPopulation.COLUMN_NON_NULL_STRINGS,
        QualityPopulation.COLUMN_NON_BLANK_VALUES,
        QualityPopulation.COLUMN_SEMANTIC_ELIGIBLE_VALUES,
    }
)

_FORBIDDEN_RESULT_KEYS: frozenset[str] = frozenset(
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

_RESULT_TOP_KEYS = frozenset(
    {
        "result_schema_version",
        "algorithm_version",
        "metric_registry_version",
        "config_version",
        "identity",
        "assessment_identity_fingerprint",
        "canonical_schema_fingerprint",
        "profiling_configuration_fingerprint",
        "evidence_trust_boundary",
        "summary",
        "outcome_conditions",
        "rule_outcomes",
        "observations",
    }
)
_IDENTITY_KEYS = frozenset(
    {
        "dataset_id",
        "materialization_id",
        "profile_id",
        "profile_identity_fingerprint",
        "profile_result_sha256",
        "assessment_configuration_fingerprint",
        "profiling_algorithm_version",
        "metric_registry_version",
        "algorithm_version",
        "result_schema_version",
    }
)
_SUMMARY_KEYS = frozenset(
    {
        "total_configured_rules",
        "passed_rules",
        "failed_rules",
        "unevaluated_rules",
        "critical_failed_rules",
        "critical_unevaluated_rules",
        "failures_by_severity",
        "rule_satisfaction_score",
        "evaluation_coverage",
        "overall_outcome",
    }
)
_SEVERITY_KEYS = frozenset({"critical", "standard", "warning", "informational"})
_CONDITION_KEYS = frozenset(
    {
        "is_observation_only",
        "all_configured_rules_passed",
        "has_failed_expectations",
        "has_unevaluated_expectations",
        "has_critical_failure",
        "has_unresolved_critical_evidence",
    }
)
_RATIO_KEYS = frozenset({"numerator", "denominator"})
_RULE_OUTCOME_KEYS = frozenset(
    {
        "rule_id",
        "metric_id",
        "scope",
        "column_name",
        "population",
        "operator",
        "expected_threshold",
        "observed_measurement",
        "status",
        "severity",
        "reason_code",
        "evidence_profile_id",
    }
)
_OBS_KEYS = frozenset(
    {
        "metric_id",
        "scope",
        "column_name",
        "population",
        "unit",
        "availability",
        "count_value",
        "numerator",
        "denominator",
        "explanation_code",
    }
)
_RULE_MEASUREMENT_KEYS = frozenset(
    {"unit", "availability", "count_value", "numerator", "denominator", "explanation_code"}
)


@dataclass(frozen=True, slots=True)
class QualityOutcomeConditions:
    """Independent binary conditions distinguishing observation-only, failures, and gaps."""

    is_observation_only: bool
    all_configured_rules_passed: bool
    has_failed_expectations: bool
    has_unevaluated_expectations: bool
    has_critical_failure: bool
    has_unresolved_critical_evidence: bool


def derive_outcome_conditions(result: QualityAssessmentResult) -> QualityOutcomeConditions:
    """Derive independent conditions directly from authoritative accounting counts."""
    total = result.total_configured_rules
    return QualityOutcomeConditions(
        is_observation_only=total == 0,
        all_configured_rules_passed=(
            total > 0
            and result.passed_rules == total
            and result.failed_rules == 0
            and result.unevaluated_rules == 0
        ),
        has_failed_expectations=result.failed_rules > 0,
        has_unevaluated_expectations=result.unevaluated_rules > 0,
        has_critical_failure=result.critical_failed_rules > 0,
        has_unresolved_critical_evidence=result.critical_unevaluated_rules > 0,
    )


def determine_overall_outcome(
    *,
    total_configured_rules: int,
    passed_rules: int,
    failed_rules: int,
    unevaluated_rules: int,
    critical_failed_rules: int,
    critical_unevaluated_rules: int,
) -> str:
    """Compute deterministic overall outcome string matching independent condition flags."""
    if total_configured_rules == 0:
        return "observation_only"
    if critical_failed_rules > 0 and unevaluated_rules > 0:
        return "critical_failed_and_incomplete"
    if critical_failed_rules > 0:
        return "critical_failed"
    if failed_rules > 0 and unevaluated_rules > 0:
        return "failed_and_incomplete"
    if failed_rules > 0:
        return "failed"
    if critical_unevaluated_rules > 0:
        return "incomplete_critical_evidence"
    if unevaluated_rules > 0:
        return "incomplete"
    return "all_passed"


def _compare_values(
    lhs: int | Fraction,
    operator: ExpectationOperator,
    rhs: int | Fraction,
) -> bool:
    if operator == ExpectationOperator.EQ:
        return lhs == rhs
    if operator == ExpectationOperator.NE:
        return lhs != rhs
    if operator == ExpectationOperator.GT:
        return lhs > rhs
    if operator == ExpectationOperator.GTE:
        return lhs >= rhs
    if operator == ExpectationOperator.LT:
        return lhs < rhs
    if operator == ExpectationOperator.LTE:
        return lhs <= rhs
    raise InvalidInputError("Unsupported expectation comparison operator.")


def evaluate_single_expectation(
    evidence: QualityEvidenceBundle,
    expectation: QualityExpectation,
) -> QualityRuleOutcome:
    """Resolve one metric against validated evidence and perform exact threshold comparison."""
    defn = get_metric_definition(expectation.metric_id)
    if expectation.threshold.unit != defn.unit:
        raise InvalidInputError("Expectation threshold unit disagrees with metric definition.")

    measurement = extract_quality_measurement(
        evidence,
        metric_id=expectation.metric_id,
        scope=expectation.scope,
        column_name=expectation.column_name,
        population=expectation.population,
    )

    if measurement.availability != MeasurementAvailability.AVAILABLE:
        reason = (
            REASON_ZERO_DENOMINATOR
            if measurement.availability == MeasurementAvailability.UNDEFINED_ZERO_DENOMINATOR
            else REASON_EVIDENCE_UNAVAILABLE
        )
        return QualityRuleOutcome(
            rule_id=expectation.rule_id,
            metric_id=expectation.metric_id,
            scope=expectation.scope,
            column_name=expectation.column_name,
            population=expectation.population,
            operator=expectation.operator,
            expected_threshold=expectation.threshold,
            observed_measurement=measurement,
            status=RuleOutcomeStatus.NOT_EVALUATED,
            severity=expectation.severity,
            reason_code=reason,
            evidence_profile_id=evidence.identity.profile_id,
        )

    if measurement.unit == QualityMetricUnit.COUNT:
        if measurement.count_value is None or expectation.threshold.count_value is None:
            raise DataIntegrityError("Available count evaluation requires integer count values.")
        passed = _compare_values(
            measurement.count_value,
            expectation.operator,
            expectation.threshold.count_value,
        )
    else:
        if measurement.ratio_value is None or expectation.threshold.decimal_value is None:
            raise DataIntegrityError("Available ratio evaluation requires exact rational values.")
        passed = _compare_values(
            measurement.ratio_value.as_fraction,
            expectation.operator,
            Fraction(expectation.threshold.decimal_value),
        )

    return QualityRuleOutcome(
        rule_id=expectation.rule_id,
        metric_id=expectation.metric_id,
        scope=expectation.scope,
        column_name=expectation.column_name,
        population=expectation.population,
        operator=expectation.operator,
        expected_threshold=expectation.threshold,
        observed_measurement=measurement,
        status=RuleOutcomeStatus.PASS if passed else RuleOutcomeStatus.FAIL,
        severity=expectation.severity,
        reason_code=(REASON_EXPECTATION_SATISFIED if passed else REASON_EXPECTATION_NOT_SATISFIED),
        evidence_profile_id=evidence.identity.profile_id,
    )


def format_rule_explanation(outcome: QualityRuleOutcome) -> str:
    """Format a deterministic, non-AI explanation disclosing population and threshold."""
    target = (
        f"column={outcome.column_name!r}"
        if outcome.scope == QualityMetricScope.COLUMN
        else "dataset"
    )
    meas = outcome.observed_measurement
    if meas.availability != MeasurementAvailability.AVAILABLE:
        observed_str = (
            f"undefined ({meas.numerator}/{meas.denominator})"
            if meas.unit == QualityMetricUnit.RATIO
            else "unavailable"
        )
    elif meas.unit == QualityMetricUnit.COUNT:
        observed_str = str(meas.count_value)
    else:
        observed_str = f"{meas.numerator}/{meas.denominator}"

    pop_note = (
        f"{outcome.population.value} (subset population; not full-column conformance)"
        if outcome.population in _CONDITIONAL_POPULATIONS
        else outcome.population.value
    )
    return (
        f"Metric {outcome.metric_id} ({target}); population={pop_note}; "
        f"observed={observed_str}; required {outcome.operator.value} "
        f"{outcome.expected_threshold.canonical_value}; outcome={outcome.status.value}; "
        f"reason={outcome.reason_code}."
    )


def _validate_evidence_bundle(evidence: Any) -> QualityEvidenceBundle:
    if not isinstance(evidence, QualityEvidenceBundle):
        raise DataIntegrityError("evidence must be a validated QualityEvidenceBundle.")
    if evidence.profile.algorithm_version != SEMANTIC_PROFILING_ALGORITHM_VERSION:
        raise DataIntegrityError("Unsupported profiling algorithm version for evaluation.")
    if evidence.profile.profile_schema_version != EXTENDED_PROFILING_PROFILE_VERSION:
        raise DataIntegrityError("Unsupported profiling schema version for evaluation.")
    if evidence.profile.structural_profile.algorithm_version != PROFILING_ALGORITHM_VERSION:
        raise DataIntegrityError("Unsupported structural algorithm version for evaluation.")
    if not (
        evidence.profile.coverage.full_dataset_coverage
        and evidence.profile.structural_profile.coverage.full_dataset_coverage
    ):
        raise DataIntegrityError("Quality evaluation requires full dataset coverage.")
    if (
        evidence.identity.profiling_algorithm_version != evidence.profile.algorithm_version
        or evidence.identity.profiling_result_schema_version
        != evidence.profile.profile_schema_version
        or evidence.identity.profiling_configuration_fingerprint
        != evidence.profile.semantic_configuration_fingerprint
    ):
        raise DataIntegrityError("Evidence identity disagrees with validated profile metadata.")
    if tuple(col.column_name for col in evidence.profile.columns) != evidence.column_names:
        raise DataIntegrityError("Evidence column names disagree with profile columns.")
    return evidence


def evaluate_quality_assessment(
    evidence: QualityEvidenceBundle,
    configuration: QualityAssessmentConfiguration,
) -> QualityAssessmentResult:
    """Deterministically evaluate expectations against validated aggregate profile evidence."""
    valid_evidence = _validate_evidence_bundle(evidence)
    if not isinstance(configuration, QualityAssessmentConfiguration):
        raise InvalidInputError("configuration must be a validated QualityAssessmentConfiguration.")
    if configuration.config_version != QUALITY_ASSESSMENT_CONFIG_VERSION:
        raise InvalidInputError("Unsupported quality assessment configuration version.")
    if configuration.metric_registry_version != QUALITY_METRIC_REGISTRY_VERSION:
        raise InvalidInputError("Unsupported quality metric registry version.")

    validate_configuration_against_evidence(configuration, valid_evidence)
    observations = observe_quality_evidence(valid_evidence)
    identity = QualityAssessmentIdentity.for_assessment(
        evidence=valid_evidence, configuration=configuration
    )

    outcomes: list[QualityRuleOutcome] = []
    passed = 0
    failed = 0
    unevaluated = 0
    crit_failed = 0
    std_failed = 0
    warn_failed = 0
    info_failed = 0
    crit_unevaluated = 0

    for rule in configuration.expectations:
        outcome = evaluate_single_expectation(valid_evidence, rule)
        outcomes.append(outcome)
        if outcome.status == RuleOutcomeStatus.PASS:
            passed += 1
        elif outcome.status == RuleOutcomeStatus.FAIL:
            failed += 1
            if outcome.severity == QualitySeverity.CRITICAL:
                crit_failed += 1
            elif outcome.severity == QualitySeverity.STANDARD:
                std_failed += 1
            elif outcome.severity == QualitySeverity.WARNING:
                warn_failed += 1
            else:
                info_failed += 1
        else:
            unevaluated += 1
            if outcome.severity == QualitySeverity.CRITICAL:
                crit_unevaluated += 1

    total = len(configuration.expectations)
    evaluated = passed + failed
    score = ExactRatio(numerator=passed, denominator=evaluated) if evaluated > 0 else None
    coverage = ExactRatio(numerator=evaluated, denominator=total) if total > 0 else None
    overall = determine_overall_outcome(
        total_configured_rules=total,
        passed_rules=passed,
        failed_rules=failed,
        unevaluated_rules=unevaluated,
        critical_failed_rules=crit_failed,
        critical_unevaluated_rules=crit_unevaluated,
    )
    return QualityAssessmentResult(
        identity=identity,
        assessment_identity_fingerprint=identity.fingerprint(),
        observations=observations,
        rule_outcomes=tuple(outcomes),
        total_configured_rules=total,
        passed_rules=passed,
        failed_rules=failed,
        unevaluated_rules=unevaluated,
        critical_failed_rules=crit_failed,
        critical_unevaluated_rules=crit_unevaluated,
        failures_by_severity=SeverityFailureCounts(
            critical=crit_failed,
            standard=std_failed,
            warning=warn_failed,
            informational=info_failed,
        ),
        rule_satisfaction_score=score,
        evaluation_coverage=coverage,
        overall_outcome=overall,
    )


def _scan_forbidden_assessment_keys(value: Any) -> None:
    if isinstance(value, float) and not math.isfinite(value):
        raise DataIntegrityError("Non-finite float is prohibited in assessment payload.")
    if isinstance(value, Mapping):
        for k, v in value.items():
            if str(k) in _FORBIDDEN_RESULT_KEYS:
                raise DataIntegrityError("Assessment payload contains forbidden raw-data key.")
            _scan_forbidden_assessment_keys(v)
    elif isinstance(value, list):
        for item in value:
            _scan_forbidden_assessment_keys(item)


def _req_exact_dict(value: Any, name: str, allowed: frozenset[str]) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise DataIntegrityError(f"{name} must be a JSON object.")
    keys = {str(k) for k in value.keys()}
    if keys != allowed:
        raise DataIntegrityError(f"{name} does not match closed schema allowlist.")
    return value


def _req_non_bool_int(value: Any, name: str, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise DataIntegrityError(f"{name} must be an integer >= {minimum}.")
    return value


def _req_opt_int(value: Any, name: str) -> int | None:
    if value is None:
        return None
    return _req_non_bool_int(value, name, minimum=0)


def _req_bool(value: Any, name: str) -> bool:
    if not isinstance(value, bool):
        raise DataIntegrityError(f"{name} must be a boolean.")
    return value


def _req_str(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise DataIntegrityError(f"{name} must be a non-empty string.")
    return value


def _serialize_measurement_for_rule(meas: QualityMeasurement) -> dict[str, Any]:
    return {
        "unit": meas.unit.value,
        "availability": meas.availability.value,
        "count_value": meas.count_value,
        "numerator": meas.numerator,
        "denominator": meas.denominator,
        "explanation_code": meas.explanation_code,
    }


def _serialize_observation_compact(obs: QualityObservation) -> dict[str, Any]:
    meas = obs.measurement
    return {
        "metric_id": obs.metric_id,
        "scope": obs.scope.value,
        "column_name": obs.column_name,
        "population": obs.population.value,
        "unit": obs.unit.value,
        "availability": meas.availability.value,
        "count_value": meas.count_value,
        "numerator": meas.numerator,
        "denominator": meas.denominator,
        "explanation_code": obs.explanation_code,
    }


def assessment_result_to_canonical_dict(
    result: QualityAssessmentResult,
    *,
    evidence_trust_boundary: str = "in_memory_aggregate_validated_only",
) -> dict[str, Any]:
    """Serialize QualityAssessmentResult cleanly without runtime timestamps or redundancy."""
    conditions = derive_outcome_conditions(result)
    return {
        "result_schema_version": result.identity.result_schema_version,
        "algorithm_version": result.identity.algorithm_version,
        "metric_registry_version": result.identity.metric_registry_version,
        "config_version": QUALITY_ASSESSMENT_CONFIG_VERSION,
        "identity": result.identity.to_canonical_dict(),
        "assessment_identity_fingerprint": result.assessment_identity_fingerprint,
        "canonical_schema_fingerprint": result.observations.identity.canonical_schema_fingerprint,
        "profiling_configuration_fingerprint": (
            result.observations.identity.profiling_configuration_fingerprint
        ),
        "evidence_trust_boundary": evidence_trust_boundary,
        "summary": {
            "total_configured_rules": result.total_configured_rules,
            "passed_rules": result.passed_rules,
            "failed_rules": result.failed_rules,
            "unevaluated_rules": result.unevaluated_rules,
            "critical_failed_rules": result.critical_failed_rules,
            "critical_unevaluated_rules": result.critical_unevaluated_rules,
            "failures_by_severity": {
                "critical": result.failures_by_severity.critical,
                "standard": result.failures_by_severity.standard,
                "warning": result.failures_by_severity.warning,
                "informational": result.failures_by_severity.informational,
            },
            "rule_satisfaction_score": (
                result.rule_satisfaction_score.to_canonical_dict()
                if result.rule_satisfaction_score is not None
                else None
            ),
            "evaluation_coverage": (
                result.evaluation_coverage.to_canonical_dict()
                if result.evaluation_coverage is not None
                else None
            ),
            "overall_outcome": result.overall_outcome,
        },
        "outcome_conditions": {
            "is_observation_only": conditions.is_observation_only,
            "all_configured_rules_passed": conditions.all_configured_rules_passed,
            "has_failed_expectations": conditions.has_failed_expectations,
            "has_unevaluated_expectations": conditions.has_unevaluated_expectations,
            "has_critical_failure": conditions.has_critical_failure,
            "has_unresolved_critical_evidence": conditions.has_unresolved_critical_evidence,
        },
        "rule_outcomes": [
            {
                "rule_id": r.rule_id,
                "metric_id": r.metric_id,
                "scope": r.scope.value,
                "column_name": r.column_name,
                "population": r.population.value,
                "operator": r.operator.value,
                "expected_threshold": r.expected_threshold.canonical_value,
                "observed_measurement": _serialize_measurement_for_rule(r.observed_measurement),
                "status": r.status.value,
                "severity": r.severity.value,
                "reason_code": r.reason_code,
                "evidence_profile_id": str(r.evidence_profile_id),
            }
            for r in result.rule_outcomes
        ],
        "observations": [
            _serialize_observation_compact(obs) for obs in result.observations.observations
        ],
    }


def canonical_assessment_result_bytes(
    result: QualityAssessmentResult,
    *,
    evidence_trust_boundary: str = "in_memory_aggregate_validated_only",
) -> bytes:
    """Return canonical UTF-8 JSON bytes for a validated QualityAssessmentResult."""
    validate_quality_assessment_result(result)
    payload = assessment_result_to_canonical_dict(
        result, evidence_trust_boundary=evidence_trust_boundary
    )
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def compute_assessment_result_digest(
    result: QualityAssessmentResult,
    *,
    evidence_trust_boundary: str = "in_memory_aggregate_validated_only",
) -> str:
    """Return SHA-256 hex digest over canonical serialized assessment result bytes."""
    return hashlib.sha256(
        canonical_assessment_result_bytes(result, evidence_trust_boundary=evidence_trust_boundary)
    ).hexdigest()


def _parse_ratio_field(raw: Any, name: str) -> ExactRatio | None:
    if raw is None:
        return None
    d = _req_exact_dict(raw, name, _RATIO_KEYS)
    return ExactRatio(
        numerator=_req_non_bool_int(d.get("numerator"), f"{name}.numerator"),
        denominator=_req_non_bool_int(d.get("denominator"), f"{name}.denominator", minimum=1),
    )


def _deserialize_measurement(
    raw: Mapping[str, Any],
    *,
    metric_id: str,
    scope: QualityMetricScope,
    column_name: str | None,
    population: QualityPopulation,
) -> QualityMeasurement:
    unit_str = _req_str(raw.get("unit"), "unit")
    avail_str = _req_str(raw.get("availability"), "availability")
    try:
        unit = QualityMetricUnit(unit_str)
        avail = MeasurementAvailability(avail_str)
    except ValueError as exc:
        raise DataIntegrityError("Invalid unit or availability in measurement payload.") from exc

    count_val = _req_opt_int(raw.get("count_value"), "count_value")
    num = _req_opt_int(raw.get("numerator"), "numerator")
    den = _req_opt_int(raw.get("denominator"), "denominator")
    exp_code = _req_str(raw.get("explanation_code"), "explanation_code")

    ratio_obj: ExactRatio | None = None
    if unit == QualityMetricUnit.RATIO and avail == MeasurementAvailability.AVAILABLE:
        if num is None or den is None or den < 1:
            raise DataIntegrityError("Available ratio measurement requires positive denominator.")
        ratio_obj = ExactRatio(numerator=num, denominator=den)

    return QualityMeasurement(
        metric_id=metric_id,
        scope=scope,
        column_name=column_name,
        population=population,
        unit=unit,
        availability=avail,
        count_value=count_val,
        ratio_value=ratio_obj,
        numerator=num,
        denominator=den,
        explanation_code=exp_code,
    )


def deserialize_and_validate_assessment_result(
    raw_bytes_or_mapping: bytes | str | Mapping[str, Any],
) -> QualityAssessmentResult:
    """Strictly parse, reconstruct, and structurally/mathematically validate result JSON."""
    if isinstance(raw_bytes_or_mapping, (bytes, bytearray)):
        raw_text = bytes(raw_bytes_or_mapping).decode("utf-8")
        parsed: Any = json.loads(
            raw_text,
            parse_constant=lambda c: (_ for _ in ()).throw(
                DataIntegrityError(f"Non-finite JSON constant {c} rejected.")
            ),
        )
    elif isinstance(raw_bytes_or_mapping, str):
        parsed = json.loads(
            raw_bytes_or_mapping,
            parse_constant=lambda c: (_ for _ in ()).throw(
                DataIntegrityError(f"Non-finite JSON constant {c} rejected.")
            ),
        )
    elif isinstance(raw_bytes_or_mapping, Mapping):
        parsed = dict(raw_bytes_or_mapping)
    else:
        raise DataIntegrityError("Assessment result payload must be JSON bytes, str, or mapping.")

    _scan_forbidden_assessment_keys(parsed)
    top = _req_exact_dict(parsed, "assessment_result", _RESULT_TOP_KEYS)

    if top.get("result_schema_version") != QUALITY_ASSESSMENT_RESULT_VERSION:
        raise DataIntegrityError("Unsupported quality assessment result schema version.")
    if top.get("algorithm_version") != QUALITY_ASSESSMENT_ALGORITHM_VERSION:
        raise DataIntegrityError("Unsupported quality assessment algorithm version.")
    if top.get("metric_registry_version") != QUALITY_METRIC_REGISTRY_VERSION:
        raise DataIntegrityError("Unsupported quality metric registry version.")
    if top.get("config_version") != QUALITY_ASSESSMENT_CONFIG_VERSION:
        raise DataIntegrityError("Unsupported quality configuration version.")

    id_raw = _req_exact_dict(top.get("identity"), "identity", _IDENTITY_KEYS)
    try:
        identity = QualityAssessmentIdentity(
            dataset_id=DatasetId(_req_str(id_raw.get("dataset_id"), "dataset_id")),
            materialization_id=MaterializationId(
                _req_str(id_raw.get("materialization_id"), "materialization_id")
            ),
            profile_id=ProfileId(_req_str(id_raw.get("profile_id"), "profile_id")),
            profile_identity_fingerprint=_req_str(
                id_raw.get("profile_identity_fingerprint"), "profile_identity_fingerprint"
            ),
            profile_result_sha256=_req_str(
                id_raw.get("profile_result_sha256"), "profile_result_sha256"
            ),
            assessment_configuration_fingerprint=_req_str(
                id_raw.get("assessment_configuration_fingerprint"),
                "assessment_configuration_fingerprint",
            ),
            profiling_algorithm_version=_req_str(
                id_raw.get("profiling_algorithm_version"), "profiling_algorithm_version"
            ),
            metric_registry_version=_req_str(
                id_raw.get("metric_registry_version"), "metric_registry_version"
            ),
            algorithm_version=_req_str(id_raw.get("algorithm_version"), "algorithm_version"),
            result_schema_version=_req_str(
                id_raw.get("result_schema_version"), "result_schema_version"
            ),
        )
    except InvalidInputError as exc:
        raise DataIntegrityError(str(exc)) from exc

    if identity.profiling_algorithm_version != SEMANTIC_PROFILING_ALGORITHM_VERSION:
        raise DataIntegrityError("Assessment result references incompatible profiling algorithm.")
    if (
        identity.metric_registry_version != QUALITY_METRIC_REGISTRY_VERSION
        or identity.algorithm_version != QUALITY_ASSESSMENT_ALGORITHM_VERSION
        or identity.result_schema_version != QUALITY_ASSESSMENT_RESULT_VERSION
    ):
        raise DataIntegrityError("Assessment identity versions disagree with top-level versions.")

    if top.get("assessment_identity_fingerprint") != identity.fingerprint():
        raise DataIntegrityError("Assessment identity fingerprint mismatch.")

    trust_boundary = _req_str(top.get("evidence_trust_boundary"), "evidence_trust_boundary")
    if trust_boundary not in {
        "in_memory_aggregate_validated_only",
        "persisted_profile_and_ownership_verified",
        "full_storage_and_artifact_verified",
    }:
        raise DataIntegrityError("Invalid evidence_trust_boundary value.")

    sum_raw = _req_exact_dict(top.get("summary"), "summary", _SUMMARY_KEYS)
    sev_raw = _req_exact_dict(
        sum_raw.get("failures_by_severity"), "failures_by_severity", _SEVERITY_KEYS
    )
    cond_raw = _req_exact_dict(top.get("outcome_conditions"), "outcome_conditions", _CONDITION_KEYS)

    obs_raw_list = top.get("observations")
    if not isinstance(obs_raw_list, list):
        raise DataIntegrityError("observations must be a list.")

    digest_ok = trust_boundary in {
        "persisted_profile_and_ownership_verified",
        "full_storage_and_artifact_verified",
    }
    artifact_ok = trust_boundary == "full_storage_and_artifact_verified"
    ev_id = QualityEvidenceIdentity(
        dataset_id=identity.dataset_id,
        materialization_id=identity.materialization_id,
        profile_id=identity.profile_id,
        profile_identity_fingerprint=identity.profile_identity_fingerprint,
        profile_result_sha256=identity.profile_result_sha256,
        canonical_schema_fingerprint=_req_str(
            top.get("canonical_schema_fingerprint"), "canonical_schema_fingerprint"
        ),
        profiling_configuration_fingerprint=_req_str(
            top.get("profiling_configuration_fingerprint"), "profiling_configuration_fingerprint"
        ),
        profiling_algorithm_version=identity.profiling_algorithm_version,
        profiling_result_schema_version=EXTENDED_PROFILING_PROFILE_VERSION,
        profile_result_digest_verified=digest_ok,
        storage_ownership_verified=digest_ok,
        canonical_artifact_integrity_verified=artifact_ok,
    )

    reconstructed_obs: list[QualityObservation] = []
    for idx, item in enumerate(obs_raw_list):
        od = _req_exact_dict(item, f"observations[{idx}]", _OBS_KEYS)
        mid = _req_str(od.get("metric_id"), f"observations[{idx}].metric_id")
        try:
            defn = get_metric_definition(mid)
            sc = QualityMetricScope(_req_str(od.get("scope"), "scope"))
            pop = QualityPopulation(_req_str(od.get("population"), "population"))
        except (InvalidInputError, ValueError) as exc:
            raise DataIntegrityError(str(exc)) from exc
        raw_col = od.get("column_name")
        if sc == QualityMetricScope.DATASET:
            if raw_col is not None:
                raise DataIntegrityError("Dataset observation cannot include column_name.")
            col_name: str | None = None
        else:
            col_name = _req_str(raw_col, "column_name")
        if sc != defn.scope or pop not in defn.supported_populations:
            raise DataIntegrityError("Observation scope or population disagrees with registry.")
        meas = _deserialize_measurement(
            od, metric_id=mid, scope=sc, column_name=col_name, population=pop
        )
        if meas.unit != defn.unit:
            raise DataIntegrityError("Observation unit disagrees with metric definition.")
        reconstructed_obs.append(
            QualityObservation(
                metric_id=mid,
                dimension=defn.dimension,
                scope=sc,
                column_name=col_name,
                population=pop,
                unit=defn.unit,
                measurement=meas,
                evidence_profile_id=identity.profile_id,
                evidence_identity_fingerprint=identity.profile_identity_fingerprint,
                interpretation=defn.interpretation,
                explanation_code=meas.explanation_code,
            )
        )

    rules_raw_list = top.get("rule_outcomes")
    if not isinstance(rules_raw_list, list):
        raise DataIntegrityError("rule_outcomes must be a list.")

    reconstructed_rules: list[QualityRuleOutcome] = []
    for idx, ritem in enumerate(rules_raw_list):
        rd = _req_exact_dict(ritem, f"rule_outcomes[{idx}]", _RULE_OUTCOME_KEYS)
        rid = _req_str(rd.get("rule_id"), "rule_id")
        try:
            validate_opaque_id(rid, kind="quality_rule")
            mid = _req_str(rd.get("metric_id"), "metric_id")
            defn = get_metric_definition(mid)
            sc = QualityMetricScope(_req_str(rd.get("scope"), "scope"))
            pop = QualityPopulation(_req_str(rd.get("population"), "population"))
            op = ExpectationOperator(_req_str(rd.get("operator"), "operator"))
            status = RuleOutcomeStatus(_req_str(rd.get("status"), "status"))
            sev = QualitySeverity(_req_str(rd.get("severity"), "severity"))
            raw_thresh = rd.get("expected_threshold")
            if defn.unit == QualityMetricUnit.COUNT:
                if (
                    not isinstance(raw_thresh, str)
                    or not raw_thresh.isascii()
                    or not raw_thresh.isdigit()
                ):
                    raise InvalidInputError("Serialized count threshold must be ASCII digits.")
                thresh = QualityThreshold.from_raw(int(raw_thresh), unit=QualityMetricUnit.COUNT)
            else:
                thresh = QualityThreshold.from_raw(raw_thresh, unit=QualityMetricUnit.RATIO)
                if raw_thresh != thresh.canonical_value:
                    raise InvalidInputError("Ratio threshold is not in canonical form.")
        except (InvalidInputError, ValueError) as exc:
            raise DataIntegrityError(str(exc)) from exc

        raw_col = rd.get("column_name")
        if sc == QualityMetricScope.DATASET:
            if raw_col is not None:
                raise DataIntegrityError("Dataset rule outcome cannot set column_name.")
            col_name = None
        else:
            col_name = _req_str(raw_col, "column_name")
        if sc != defn.scope or pop not in defn.supported_populations:
            raise DataIntegrityError("Rule outcome scope or population disagrees with registry.")

        rm_raw = _req_exact_dict(
            rd.get("observed_measurement"),
            f"rule_outcomes[{idx}].observed_measurement",
            _RULE_MEASUREMENT_KEYS,
        )
        meas = _deserialize_measurement(
            rm_raw, metric_id=mid, scope=sc, column_name=col_name, population=pop
        )
        if meas.unit != defn.unit:
            raise DataIntegrityError("Rule measurement unit disagrees with metric registry.")
        ev_pid_str = _req_str(rd.get("evidence_profile_id"), "evidence_profile_id")
        if ev_pid_str != str(identity.profile_id):
            raise DataIntegrityError("Rule outcome evidence_profile_id disagrees with identity.")

        reconstructed_rules.append(
            QualityRuleOutcome(
                rule_id=rid,
                metric_id=mid,
                scope=sc,
                column_name=col_name,
                population=pop,
                operator=op,
                expected_threshold=thresh,
                observed_measurement=meas,
                status=status,
                severity=sev,
                reason_code=_req_str(rd.get("reason_code"), "reason_code"),
                evidence_profile_id=identity.profile_id,
            )
        )

    result = QualityAssessmentResult(
        identity=identity,
        assessment_identity_fingerprint=_req_str(
            top.get("assessment_identity_fingerprint"), "assessment_identity_fingerprint"
        ),
        observations=QualityObservationSet(
            registry_version=QUALITY_METRIC_REGISTRY_VERSION,
            identity=ev_id,
            observations=tuple(reconstructed_obs),
        ),
        rule_outcomes=tuple(reconstructed_rules),
        total_configured_rules=_req_non_bool_int(
            sum_raw.get("total_configured_rules"), "total_configured_rules"
        ),
        passed_rules=_req_non_bool_int(sum_raw.get("passed_rules"), "passed_rules"),
        failed_rules=_req_non_bool_int(sum_raw.get("failed_rules"), "failed_rules"),
        unevaluated_rules=_req_non_bool_int(sum_raw.get("unevaluated_rules"), "unevaluated_rules"),
        critical_failed_rules=_req_non_bool_int(
            sum_raw.get("critical_failed_rules"), "critical_failed_rules"
        ),
        critical_unevaluated_rules=_req_non_bool_int(
            sum_raw.get("critical_unevaluated_rules"), "critical_unevaluated_rules"
        ),
        failures_by_severity=SeverityFailureCounts(
            critical=_req_non_bool_int(sev_raw.get("critical"), "failures_by_severity.critical"),
            standard=_req_non_bool_int(sev_raw.get("standard"), "failures_by_severity.standard"),
            warning=_req_non_bool_int(sev_raw.get("warning"), "failures_by_severity.warning"),
            informational=_req_non_bool_int(
                sev_raw.get("informational"), "failures_by_severity.informational"
            ),
        ),
        rule_satisfaction_score=_parse_ratio_field(
            sum_raw.get("rule_satisfaction_score"), "rule_satisfaction_score"
        ),
        evaluation_coverage=_parse_ratio_field(
            sum_raw.get("evaluation_coverage"), "evaluation_coverage"
        ),
        overall_outcome=_req_str(sum_raw.get("overall_outcome"), "overall_outcome"),
    )

    validate_quality_assessment_result(result)
    expected_cond = derive_outcome_conditions(result)
    parsed_cond = QualityOutcomeConditions(
        is_observation_only=_req_bool(cond_raw.get("is_observation_only"), "is_observation_only"),
        all_configured_rules_passed=_req_bool(
            cond_raw.get("all_configured_rules_passed"), "all_configured_rules_passed"
        ),
        has_failed_expectations=_req_bool(
            cond_raw.get("has_failed_expectations"), "has_failed_expectations"
        ),
        has_unevaluated_expectations=_req_bool(
            cond_raw.get("has_unevaluated_expectations"), "has_unevaluated_expectations"
        ),
        has_critical_failure=_req_bool(
            cond_raw.get("has_critical_failure"), "has_critical_failure"
        ),
        has_unresolved_critical_evidence=_req_bool(
            cond_raw.get("has_unresolved_critical_evidence"), "has_unresolved_critical_evidence"
        ),
    )
    if parsed_cond != expected_cond:
        raise DataIntegrityError("outcome_conditions disagree with authoritative counts.")
    return result


def validate_quality_assessment_result(
    result: QualityAssessmentResult,
    *,
    evidence: QualityEvidenceBundle | None = None,
    configuration: QualityAssessmentConfiguration | None = None,
) -> None:
    """Validate internal accounting, deterministic ordering, and optional authoritative match."""
    if not isinstance(result, QualityAssessmentResult):
        raise DataIntegrityError("result must be a QualityAssessmentResult.")
    if result.assessment_identity_fingerprint != result.identity.fingerprint():
        raise DataIntegrityError("Assessment identity fingerprint disagrees with identity object.")

    # Verify deterministic rule ordering, uniqueness, and exact outcome accounting
    rule_ids = [r.rule_id for r in result.rule_outcomes]
    if rule_ids != sorted(rule_ids) or len(set(rule_ids)) != len(rule_ids):
        raise DataIntegrityError("Rule outcomes must have unique IDs sorted by rule_id.")

    passed = 0
    failed = 0
    unevaluated = 0
    sev_fail = {s: 0 for s in QualitySeverity}
    crit_uneval = 0
    for r in result.rule_outcomes:
        if r.evidence_profile_id != result.identity.profile_id:
            raise DataIntegrityError("Rule outcome profile ID disagrees with assessment identity.")
        if r.status == RuleOutcomeStatus.PASS:
            passed += 1
        elif r.status == RuleOutcomeStatus.FAIL:
            failed += 1
            sev_fail[r.severity] += 1
        else:
            unevaluated += 1
            if r.severity == QualitySeverity.CRITICAL:
                crit_uneval += 1

    if (passed, failed, unevaluated) != (
        result.passed_rules,
        result.failed_rules,
        result.unevaluated_rules,
    ):
        raise DataIntegrityError("Rule outcome counts disagree with summary counts.")
    if result.failures_by_severity != SeverityFailureCounts(
        critical=sev_fail[QualitySeverity.CRITICAL],
        standard=sev_fail[QualitySeverity.STANDARD],
        warning=sev_fail[QualitySeverity.WARNING],
        informational=sev_fail[QualitySeverity.INFORMATIONAL],
    ):
        raise DataIntegrityError("Severity failure counts disagree with rule outcomes.")
    if crit_uneval != result.critical_unevaluated_rules:
        raise DataIntegrityError("critical_unevaluated_rules disagrees with rule outcomes.")

    expected_overall = determine_overall_outcome(
        total_configured_rules=result.total_configured_rules,
        passed_rules=result.passed_rules,
        failed_rules=result.failed_rules,
        unevaluated_rules=result.unevaluated_rules,
        critical_failed_rules=result.critical_failed_rules,
        critical_unevaluated_rules=result.critical_unevaluated_rules,
    )
    if result.overall_outcome != expected_overall:
        raise DataIntegrityError("overall_outcome disagrees with authoritative outcome precedence.")

    # Verify deterministic observation ordering (dataset metrics first, then literal column order)
    _validate_observation_ordering(result.observations.observations)

    if configuration is not None:
        if (
            result.identity.assessment_configuration_fingerprint != configuration.fingerprint()
            or result.identity.metric_registry_version != configuration.metric_registry_version
        ):
            raise DataIntegrityError(
                "Assessment result disagrees with supplied authoritative configuration."
            )
        if len(result.rule_outcomes) != len(configuration.expectations):
            raise DataIntegrityError("Rule outcome count disagrees with configured expectations.")
        for rule_out, exp in zip(result.rule_outcomes, configuration.expectations, strict=True):
            if (
                rule_out.rule_id != exp.rule_id
                or rule_out.metric_id != exp.metric_id
                or rule_out.scope != exp.scope
                or rule_out.column_name != exp.column_name
                or rule_out.population != exp.population
                or rule_out.operator != exp.operator
                or rule_out.expected_threshold != exp.threshold
                or rule_out.severity != exp.severity
            ):
                raise DataIntegrityError(
                    "Rule outcome metadata disagrees with configured expectation."
                )

    if evidence is not None:
        valid_ev = _validate_evidence_bundle(evidence)
        if (
            result.identity.dataset_id != valid_ev.identity.dataset_id
            or result.identity.materialization_id != valid_ev.identity.materialization_id
            or result.identity.profile_id != valid_ev.identity.profile_id
            or result.identity.profile_identity_fingerprint
            != valid_ev.identity.profile_identity_fingerprint
            or result.identity.profile_result_sha256 != valid_ev.identity.profile_result_sha256
        ):
            raise DataIntegrityError("Assessment result identity disagrees with evidence bundle.")

        expected_obs = observe_quality_evidence(valid_ev)
        if [_serialize_observation_compact(o) for o in result.observations.observations] != [
            _serialize_observation_compact(o) for o in expected_obs.observations
        ]:
            raise DataIntegrityError(
                "Assessment observations disagree with authoritative evidence."
            )

        if configuration is not None:
            recomputed = evaluate_quality_assessment(valid_ev, configuration)
            if result.rule_outcomes != recomputed.rule_outcomes:
                raise DataIntegrityError(
                    "Rule outcomes disagree with authoritative threshold comparison."
                )


def _validate_observation_ordering(observations: tuple[QualityObservation, ...]) -> None:
    ds_expected = [
        (d.metric_id, pop)
        for d in sorted(QUALITY_METRIC_REGISTRY.values(), key=lambda x: x.metric_id)
        if d.scope == QualityMetricScope.DATASET
        for pop in d.supported_populations
    ]
    col_expected = [
        (d.metric_id, pop)
        for d in sorted(QUALITY_METRIC_REGISTRY.values(), key=lambda x: x.metric_id)
        if d.scope == QualityMetricScope.COLUMN
        for pop in d.supported_populations
    ]
    if len(observations) < len(ds_expected):
        raise DataIntegrityError("Observations are missing required dataset metrics.")
    for obs, (mid, pop) in zip(observations[: len(ds_expected)], ds_expected, strict=True):
        if obs.scope != QualityMetricScope.DATASET or obs.metric_id != mid or obs.population != pop:
            raise DataIntegrityError("Dataset observations do not follow deterministic ordering.")

    rem = observations[len(ds_expected) :]
    if len(rem) % len(col_expected) != 0:
        raise DataIntegrityError("Column observation count is not a complete multiple per column.")
    seen_cols: set[str] = set()
    block_size = len(col_expected)
    for start in range(0, len(rem), block_size):
        block = rem[start : start + block_size]
        col_name = block[0].column_name
        if col_name is None or col_name in seen_cols:
            raise DataIntegrityError("Duplicate or invalid column group in observations.")
        seen_cols.add(col_name)
        for obs, (mid, pop) in zip(block, col_expected, strict=True):
            if (
                obs.scope != QualityMetricScope.COLUMN
                or obs.column_name != col_name
                or obs.metric_id != mid
                or obs.population != pop
            ):
                raise DataIntegrityError(
                    "Column observations do not follow deterministic ordering."
                )


def estimate_max_width_result_footprint(
    result: QualityAssessmentResult,
    *,
    evidence_trust_boundary: str = "in_memory_aggregate_validated_only",
) -> dict[str, Any]:
    """Measure canonical serialized byte footprint cleanly for Part 3.2.3 sizing planning."""
    raw = canonical_assessment_result_bytes(result, evidence_trust_boundary=evidence_trust_boundary)
    return {
        "observations": len(result.observations.observations),
        "configured_rules": result.total_configured_rules,
        "serialized_bytes": len(raw),
        "result_sha256": hashlib.sha256(raw).hexdigest(),
    }
