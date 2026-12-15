"""Part 3.2.1 quality assessment foundation correctness, privacy, and adversarial tests."""

from __future__ import annotations

import ast
import datetime as dt
import hashlib
import json
import time
from collections.abc import Mapping, Sequence
from decimal import Decimal
from fractions import Fraction
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from lighthouse_engine.domain.connectors import (
    CANONICAL_REPRESENTATION_VERSION,
    CONNECTOR_VERSION,
    CanonicalSchema,
    SchemaColumn,
)
from lighthouse_engine.domain.identifiers import DatasetId, MaterializationId, ProfileId
from lighthouse_engine.domain.profiling import (
    EXTENDED_PROFILING_PROFILE_VERSION,
    SEMANTIC_PROFILING_ALGORITHM_VERSION,
    ExtendedProfileResult,
    SemanticProfilingConfiguration,
)
from lighthouse_engine.domain.quality import (
    MAX_EXPECTATIONS_PER_ASSESSMENT,
    QUALITY_ASSESSMENT_ALGORITHM_VERSION,
    QUALITY_ASSESSMENT_CONFIG_VERSION,
    QUALITY_ASSESSMENT_RESULT_VERSION,
    QUALITY_DIMENSION_SUPPORT,
    QUALITY_METRIC_REGISTRY,
    QUALITY_METRIC_REGISTRY_VERSION,
    ExactRatio,
    ExpectationOperator,
    MeasurementAvailability,
    QualityAssessmentConfiguration,
    QualityAssessmentIdentity,
    QualityAssessmentResult,
    QualityDimension,
    QualityEvidenceBundle,
    QualityEvidenceIdentity,
    QualityExpectation,
    QualityMeasurement,
    QualityMetricScope,
    QualityMetricUnit,
    QualityPopulation,
    QualityRuleOutcome,
    QualitySeverity,
    QualityThreshold,
    RuleOutcomeStatus,
    SeverityFailureCounts,
    adapt_validated_profile_evidence,
    extract_quality_measurement,
    get_metric_definition,
    observe_quality_evidence,
    validate_configuration_against_evidence,
)
from lighthouse_engine.errors import DataIntegrityError, InvalidInputError
from lighthouse_engine.infrastructure.profiling import profile_canonical_extended


def _build_profile_and_bundle(
    tmp_path: Path,
    name: str,
    columns_data: Mapping[str, Sequence[str | None]],
    *,
    markers: tuple[str, ...] = ("N/A", "NULL"),
    dataset_id: str = "ds_quality_01",
    materialization_id: str = "mat_quality_01",
    profile_id: str = "prof_quality_01",
    digest_verified: bool = False,
    ownership_verified: bool = False,
    artifact_verified: bool = False,
) -> tuple[
    ExtendedProfileResult,
    SemanticProfilingConfiguration,
    QualityEvidenceIdentity,
    QualityEvidenceBundle,
]:
    col_names = tuple(columns_data.keys())
    pq_path = tmp_path / f"{name}.parquet"
    frame = pl.DataFrame(
        columns_data,
        schema={c: pl.String() for c in col_names},
        strict=True,
    )
    frame.write_parquet(pq_path, compression="zstd")
    schema = CanonicalSchema(
        columns=tuple(
            SchemaColumn(name=c, position=i, source_column_ref=f"col_{i + 1}")
            for i, c in enumerate(col_names)
        ),
        source_format="csv",
        connector_version=CONNECTOR_VERSION,
        canonical_version=CANONICAL_REPRESENTATION_VERSION,
        has_header=True,
        header_row_index=1,
        nullability_policy="all_nullable_string",
    )
    sem_cfg = SemanticProfilingConfiguration(potential_missing_markers=markers)
    result = profile_canonical_extended(
        pq_path,
        expected_schema=schema,
        expected_row_count=frame.height,
        configuration=sem_cfg,
    )
    canonical_bytes = json.dumps(
        result.to_canonical_dict(), sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    result_sha = hashlib.sha256(canonical_bytes).hexdigest()
    identity = QualityEvidenceIdentity(
        dataset_id=DatasetId(dataset_id),
        materialization_id=MaterializationId(materialization_id),
        profile_id=ProfileId(profile_id),
        profile_identity_fingerprint=hashlib.sha256(
            f"{dataset_id}:{materialization_id}:{profile_id}:{result_sha}".encode()
        ).hexdigest(),
        profile_result_sha256=result_sha,
        canonical_schema_fingerprint=schema.schema_fingerprint(),
        profiling_configuration_fingerprint=sem_cfg.fingerprint(),
        profiling_algorithm_version=SEMANTIC_PROFILING_ALGORITHM_VERSION,
        profiling_result_schema_version=EXTENDED_PROFILING_PROFILE_VERSION,
        profile_result_digest_verified=digest_verified,
        storage_ownership_verified=ownership_verified,
        canonical_artifact_integrity_verified=artifact_verified,
    )
    bundle = adapt_validated_profile_evidence(
        result.to_canonical_dict(),
        identity=identity,
        expected_rows=frame.height,
        expected_columns=col_names,
    )
    return result, sem_cfg, identity, bundle


# ---------------------------------------------------------------------------
# Task 16 — Independent Correctness Fixtures A–F
# ---------------------------------------------------------------------------


def test_fixture_a_structural_populations_independent_counts_and_exact_ratios(
    tmp_path: Path,
) -> None:
    """Fixture A: 6x3 canonical fixture verified against independently calculated ratios."""
    cols = {
        "id": ["001", "002", "003", "004", "005", "006"],
        "amount": ["100.00", None, "N/A", "", "0", " NULL "],
        "city": ["Surat", "", "   ", None, "Vadodara", "Rajkot"],
    }
    _, _, _, bundle = _build_profile_and_bundle(
        tmp_path, "fixture_a", cols, markers=("N/A", "NULL")
    )

    expected_ds_counts = {
        "dataset.non_null_count": 16,
        "dataset.non_blank_count": 13,
        "dataset.marker_excluding_presence_count": 11,
        "dataset.null_count": 2,
        "dataset.empty_string_count": 2,
        "dataset.whitespace_only_count": 1,
        "dataset.potential_missing_marker_count": 2,
    }
    for mid, expected_count in expected_ds_counts.items():
        m = extract_quality_measurement(bundle, metric_id=mid, scope=QualityMetricScope.DATASET)
        assert m.availability == MeasurementAvailability.AVAILABLE
        assert m.count_value == expected_count

    expected_ds_ratios = {
        "dataset.non_null_rate": (16, 18),
        "dataset.non_blank_rate": (13, 18),
        "dataset.marker_excluding_presence_rate": (11, 18),
        "dataset.null_rate": (2, 18),
        "dataset.empty_string_rate": (2, 18),
        "dataset.whitespace_only_rate": (1, 18),
        "dataset.potential_missing_marker_rate": (2, 18),
    }
    for mid, (num, den) in expected_ds_ratios.items():
        m = extract_quality_measurement(bundle, metric_id=mid, scope=QualityMetricScope.DATASET)
        assert m.availability == MeasurementAvailability.AVAILABLE
        assert m.numerator == num
        assert m.denominator == den
        assert m.ratio_value is not None
        assert m.ratio_value.as_fraction == Fraction(num, den)

    # Column-scope spot checks for "amount" (1 null, 1 empty, 0 ws, 4 non-blank, 2 markers, 2 clean)
    assert extract_quality_measurement(
        bundle,
        metric_id="column.marker_excluding_presence_rate",
        scope=QualityMetricScope.COLUMN,
        column_name="amount",
    ).ratio_value == ExactRatio(numerator=2, denominator=6)
    assert extract_quality_measurement(
        bundle,
        metric_id="column.whitespace_only_rate",
        scope=QualityMetricScope.COLUMN,
        column_name="city",
    ).ratio_value == ExactRatio(numerator=1, denominator=6)

    # Exact rational comparison must never suffer 9999/10000 display-rounding illusion to 100%
    near_one = ExactRatio(numerator=9_999, denominator=10_000)
    assert near_one.as_fraction < Fraction(1, 1)


def test_fixture_b_distinctness_and_singleton_membership_remain_distinct(
    tmp_path: Path,
) -> None:
    """Fixture B: [A, A, B, C, D] distinctness (4/5) != singleton ratio (3/5)."""
    _, _, _, bundle = _build_profile_and_bundle(
        tmp_path, "fixture_b", {"val": ["A", "A", "B", "C", "D"]}
    )
    pop = QualityPopulation.COLUMN_CANONICAL_CELLS
    cases = {
        "column.distinct_value_count": 4,
        "column.singleton_count": 3,
        "column.repeated_group_count": 1,
        "column.repeated_member_count": 2,
        "column.excess_repeated_member_count": 1,
    }
    for mid, exp in cases.items():
        assert (
            extract_quality_measurement(
                bundle,
                metric_id=mid,
                scope=QualityMetricScope.COLUMN,
                column_name="val",
                population=pop,
            ).count_value
            == exp
        )

    ratios = {
        "column.distinctness_ratio": (4, 5),
        "column.singleton_ratio": (3, 5),
        "column.repeated_member_ratio": (2, 5),
        "column.excess_repeated_member_ratio": (1, 5),
    }
    for mid, (num, den) in ratios.items():
        m = extract_quality_measurement(
            bundle,
            metric_id=mid,
            scope=QualityMetricScope.COLUMN,
            column_name="val",
            population=pop,
        )
        assert m.ratio_value is not None
        assert m.ratio_value.as_fraction == Fraction(num, den)


def test_fixture_c_population_separation_never_switches_silently(tmp_path: Path) -> None:
    """Fixture C: [A, A, a, ' A', null, null, '', ' ', 'N/A', B, B, C] across two populations."""
    values = ["A", "A", "a", " A", None, None, "", " ", "N/A", "B", "B", "C"]
    _, _, _, bundle = _build_profile_and_bundle(
        tmp_path, "fixture_c", {"code": values}, markers=("N/A", "NULL")
    )

    all_expected = {
        "column.distinct_value_count": (9, 12),
        "column.singleton_count": (6, 12),
        "column.repeated_group_count": (3, 12),
        "column.repeated_member_count": (6, 12),
        "column.excess_repeated_member_count": (3, 12),
    }
    for mid, (cnt, den) in all_expected.items():
        m = extract_quality_measurement(
            bundle,
            metric_id=mid,
            scope=QualityMetricScope.COLUMN,
            column_name="code",
            population=QualityPopulation.COLUMN_CANONICAL_CELLS,
        )
        assert m.count_value == cnt
        assert m.denominator == den

    sem_expected = {
        "column.distinct_value_count": (5, 7),
        "column.singleton_count": (3, 7),
        "column.repeated_group_count": (2, 7),
        "column.repeated_member_count": (4, 7),
        "column.excess_repeated_member_count": (2, 7),
    }
    for mid, (cnt, den) in sem_expected.items():
        m = extract_quality_measurement(
            bundle,
            metric_id=mid,
            scope=QualityMetricScope.COLUMN,
            column_name="code",
            population=QualityPopulation.COLUMN_SEMANTIC_ELIGIBLE_VALUES,
        )
        assert m.count_value == cnt
        assert m.denominator == den

    # Multi-population metric MUST reject omitted population rather than picking silently.
    with pytest.raises(InvalidInputError):
        extract_quality_measurement(
            bundle,
            metric_id="column.distinctness_ratio",
            scope=QualityMetricScope.COLUMN,
            column_name="code",
            population=None,
        )


def test_fixture_d_undefined_ratios_and_unavailable_lengths(tmp_path: Path) -> None:
    """Fixture D: empty dataset, all-null column, and blanks/markers-only column."""
    _, _, _, empty_bundle = _build_profile_and_bundle(tmp_path, "empty", {"c": []})
    for mid, sc, cn, pop in (
        ("dataset.non_null_rate", QualityMetricScope.DATASET, None, None),
        ("dataset.distinct_row_ratio", QualityMetricScope.DATASET, None, None),
        ("column.non_null_rate", QualityMetricScope.COLUMN, "c", None),
        (
            "column.distinctness_ratio",
            QualityMetricScope.COLUMN,
            "c",
            QualityPopulation.COLUMN_CANONICAL_CELLS,
        ),
    ):
        m = extract_quality_measurement(
            empty_bundle, metric_id=mid, scope=sc, column_name=cn, population=pop
        )
        assert m.availability == MeasurementAvailability.UNDEFINED_ZERO_DENOMINATOR
        assert m.ratio_value is None
        assert m.numerator == 0
        assert m.denominator == 0

    _, _, _, null_bundle = _build_profile_and_bundle(
        tmp_path,
        "all_null",
        {
            "n": [None, None],
            "b": [
                "",
                "   ",
            ],
        },
    )
    # Count metrics stay available (0); zero-denominator length metrics reflect exact state
    max_len = extract_quality_measurement(
        null_bundle,
        metric_id="column.max_character_length",
        scope=QualityMetricScope.COLUMN,
        column_name="n",
    )
    assert max_len.availability == MeasurementAvailability.EVIDENCE_UNAVAILABLE
    assert max_len.count_value is None
    assert max_len.explanation_code == "LENGTH_POPULATION_EMPTY"

    _, _, _, marker_bundle = _build_profile_and_bundle(
        tmp_path, "markers_only", {"m": ["", "   ", None, "N/A"]}
    )
    sem_card = extract_quality_measurement(
        marker_bundle,
        metric_id="column.distinctness_ratio",
        scope=QualityMetricScope.COLUMN,
        column_name="m",
        population=QualityPopulation.COLUMN_SEMANTIC_ELIGIBLE_VALUES,
    )
    assert sem_card.availability == MeasurementAvailability.UNDEFINED_ZERO_DENOMINATOR
    assert sem_card.ratio_value is None
    assert sem_card.numerator == 0
    assert sem_card.denominator == 0
    # Count of semantic eligible cells remains an exact 0
    assert (
        extract_quality_measurement(
            marker_bundle,
            metric_id="column.marker_excluding_presence_count",
            scope=QualityMetricScope.COLUMN,
            column_name="m",
        ).count_value
        == 0
    )


def test_fixture_e_threshold_normalization_and_strict_rejection() -> None:
    """Fixture E: equivalent thresholds normalize identically; invalid/ambiguous inputs fail."""
    t1 = QualityThreshold.from_raw("0.95", unit=QualityMetricUnit.RATIO)
    t2 = QualityThreshold.from_raw("0.950", unit=QualityMetricUnit.RATIO)
    t3 = QualityThreshold.from_raw("0.9500", unit=QualityMetricUnit.RATIO)
    t4 = QualityThreshold.from_raw(Decimal("0.950"), unit=QualityMetricUnit.RATIO)
    assert t1 == t2 == t3 == t4
    assert t1.canonical_value == "0.95"

    z1 = QualityThreshold.from_raw(0, unit=QualityMetricUnit.RATIO)
    z2 = QualityThreshold.from_raw("0", unit=QualityMetricUnit.RATIO)
    z3 = QualityThreshold.from_raw("-0", unit=QualityMetricUnit.RATIO)
    z4 = QualityThreshold.from_raw("-0.000", unit=QualityMetricUnit.RATIO)
    z5 = QualityThreshold.from_raw(Decimal("-0.0"), unit=QualityMetricUnit.RATIO)
    assert z1 == z2 == z3 == z4 == z5
    assert z1.canonical_value == "0"

    o1 = QualityThreshold.from_raw(1, unit=QualityMetricUnit.RATIO)
    o2 = QualityThreshold.from_raw("1.0000", unit=QualityMetricUnit.RATIO)
    assert o1 == o2
    assert o1.canonical_value == "1"

    max_prec = QualityThreshold.from_raw("0.123456789012", unit=QualityMetricUnit.RATIO)
    assert max_prec.canonical_value == "0.123456789012"

    for bad_ratio in (
        "0.1234567890123",
        "0.0000000000000",
        "-0.01",
        "1.000000000001",
        1.5,
        0.95,
        float("nan"),
        float("inf"),
        float("-inf"),
        Decimal("NaN"),
        Decimal("Infinity"),
        Decimal("-Infinity"),
        True,
        False,
        "1e-2",
        "1E-2",
        Decimal("0E+2"),
        Decimal("1E+2"),
        ".5",
        "1.",
        " 0.5 ",
        2,
        -1,
    ):
        with pytest.raises(InvalidInputError):
            QualityThreshold.from_raw(bad_ratio, unit=QualityMetricUnit.RATIO)

    for bad_count in (True, False, -1, 1.0, "5", float("nan"), 1_000_000_001):
        with pytest.raises(InvalidInputError):
            QualityThreshold.from_raw(bad_count, unit=QualityMetricUnit.COUNT)


def test_fixture_f_semantic_uncertainty_observations_and_empty_ruleset(
    tmp_path: Path,
) -> None:
    """Fixture F: descriptive observations carry zero penalties; empty ruleset stays valid."""
    cols = {
        "ngo_id": ["001", "002", "003", "004"],
        "city": ["Surat", "Surat", "Rajkot", "N/A"],
        "tx_date": ["01/02/2026", "02/03/2026", "2026-04-05", "not-a-date"],
    }
    _, _, identity, bundle = _build_profile_and_bundle(tmp_path, "fixture_f", cols)

    # Accuracy & Timeliness remain explicitly unsupported from profile alone
    assert QUALITY_DIMENSION_SUPPORT[QualityDimension.ACCURACY] is False
    assert QUALITY_DIMENSION_SUPPORT[QualityDimension.TIMELINESS] is False

    obs_set = observe_quality_evidence(bundle)
    assert obs_set.registry_version == QUALITY_METRIC_REGISTRY_VERSION
    assert obs_set.identity == identity

    by_key = {(o.metric_id, o.column_name, o.population): o for o in obs_set.observations}
    assert (
        by_key[
            (
                "column.leading_zero_integer_count",
                "ngo_id",
                QualityPopulation.COLUMN_NUMERIC_INTEGER_CANDIDATES,
            )
        ].measurement.count_value
        == 4
    )
    assert (
        by_key[
            (
                "column.ambiguous_slash_date_count",
                "tx_date",
                QualityPopulation.COLUMN_SLASH_DATE_SHAPED_VALUES,
            )
        ].measurement.count_value
        == 2
    )
    assert (
        by_key[
            (
                "column.potential_missing_marker_count",
                "city",
                QualityPopulation.COLUMN_CANONICAL_CELLS,
            )
        ].measurement.count_value
        == 1
    )

    empty_cfg = QualityAssessmentConfiguration()
    assert empty_cfg.is_observation_only is True
    validate_configuration_against_evidence(empty_cfg, bundle)


# ---------------------------------------------------------------------------
# Tasks 13, 14, 15, 11 — Fingerprints, Identity & Future Outcome Contracts
# ---------------------------------------------------------------------------


def test_configuration_fingerprint_determinism_and_sensitivity(tmp_path: Path) -> None:
    r_a = {
        "label": "Non-blank floor",
        "rule_id": "rule_a",
        "metric_id": "dataset.non_blank_rate",
        "scope": "dataset",
        "operator": "gte",
        "threshold": "0.9500",
        "severity": "standard",
    }
    r_b = {
        "rule_id": "rule_b",
        "metric_id": "column.null_count",
        "scope": "column",
        "column_name": " City ",
        "operator": "eq",
        "threshold": 0,
        "severity": "critical",
    }
    c1 = QualityAssessmentConfiguration.from_mapping({"expectations": [r_a, r_b]})
    c2 = QualityAssessmentConfiguration.from_mapping(
        {
            "metric_registry_version": QUALITY_METRIC_REGISTRY_VERSION,
            "config_version": QUALITY_ASSESSMENT_CONFIG_VERSION,
            "expectations": [
                r_b,
                {
                    "severity": "standard",
                    "threshold": Decimal("0.95"),
                    "operator": "gte",
                    "scope": "dataset",
                    "metric_id": "dataset.non_blank_rate",
                    "rule_id": "rule_a",
                    "label": "Non-blank floor",
                },
            ],
        }
    )
    assert c1.fingerprint() == c2.fingerprint()
    assert c1.canonical_json_bytes() == c2.canonical_json_bytes()

    # Result-affecting mutations all change configuration fingerprint
    base_rule = dict(r_a)
    base_fp = QualityAssessmentConfiguration.from_mapping(
        {"expectations": [base_rule]}
    ).fingerprint()
    mutations = [
        {**base_rule, "threshold": "0.96"},
        {**base_rule, "metric_id": "dataset.non_null_rate"},
        {**r_b, "scope": "column", "metric_id": "column.null_count"},
        {**base_rule, "severity": "critical"},
        {**base_rule, "rule_id": "rule_a_renamed"},
        {**base_rule, "label": "Changed label"},
        {**base_rule, "operator": "gt"},
    ]
    for mod in mutations:
        mod_fp = QualityAssessmentConfiguration.from_mapping({"expectations": [mod]}).fingerprint()
        assert mod_fp != base_fp

    # Assessment identity binds dataset, materialization, profile, digest, config, and versions
    _, _, id_1, bundle_1 = _build_profile_and_bundle(
        tmp_path,
        "id1",
        {" City ": ["Surat"]},
        dataset_id="ds_1",
        materialization_id="mat_1",
        profile_id="prof_1",
    )
    _, _, _, bundle_2 = _build_profile_and_bundle(
        tmp_path,
        "id2",
        {" City ": ["Surat"]},
        dataset_id="ds_2",
        materialization_id="mat_2",
        profile_id="prof_2",
    )
    aid_1 = QualityAssessmentIdentity.for_assessment(evidence=bundle_1, configuration=c2)
    aid_1_repeat = QualityAssessmentIdentity.for_assessment(evidence=bundle_1, configuration=c1)
    aid_2 = QualityAssessmentIdentity.for_assessment(evidence=bundle_2, configuration=c2)
    assert aid_1.fingerprint() == aid_1_repeat.fingerprint()
    assert aid_1.fingerprint() != aid_2.fingerprint()
    assert aid_1.algorithm_version == QUALITY_ASSESSMENT_ALGORITHM_VERSION
    assert aid_1.result_schema_version == QUALITY_ASSESSMENT_RESULT_VERSION

    # Distinct profile digest on same dataset merges nothing
    alt_identity = QualityEvidenceIdentity(
        dataset_id=id_1.dataset_id,
        materialization_id=id_1.materialization_id,
        profile_id=ProfileId("prof_1b"),
        profile_identity_fingerprint="b" * 64,
        profile_result_sha256="c" * 64,
        canonical_schema_fingerprint=id_1.canonical_schema_fingerprint,
        profiling_configuration_fingerprint=id_1.profiling_configuration_fingerprint,
        profiling_algorithm_version=id_1.profiling_algorithm_version,
        profiling_result_schema_version=id_1.profiling_result_schema_version,
    )
    bundle_1b = adapt_validated_profile_evidence(
        bundle_1.profile.to_canonical_dict(),
        identity=alt_identity,
        expected_rows=1,
        expected_columns=(" City ",),
    )
    assert (
        QualityAssessmentIdentity.for_assessment(evidence=bundle_1b, configuration=c2).fingerprint()
        != aid_1.fingerprint()
    )


def test_future_outcome_and_result_contract_invariants(tmp_path: Path) -> None:
    """Critical failure remains separate from rule satisfaction score (never coerced to 0)."""
    _, _, _, bundle = _build_profile_and_bundle(tmp_path, "res_contract", {"a": ["1", "2"]})
    obs_set = observe_quality_evidence(bundle)
    cfg = QualityAssessmentConfiguration(
        expectations=(
            QualityExpectation(
                rule_id="r_crit_fail",
                metric_id="dataset.non_null_count",
                scope=QualityMetricScope.DATASET,
                column_name=None,
                population=QualityPopulation.DATASET_CANONICAL_CELLS,
                operator=ExpectationOperator.EQ,
                threshold=QualityThreshold.from_raw(99, unit=QualityMetricUnit.COUNT),
                severity=QualitySeverity.CRITICAL,
            ),
            QualityExpectation(
                rule_id="r_std_pass",
                metric_id="dataset.non_blank_count",
                scope=QualityMetricScope.DATASET,
                column_name=None,
                population=QualityPopulation.DATASET_CANONICAL_CELLS,
                operator=ExpectationOperator.EQ,
                threshold=QualityThreshold.from_raw(2, unit=QualityMetricUnit.COUNT),
                severity=QualitySeverity.STANDARD,
            ),
            QualityExpectation(
                rule_id="r_uneval",
                metric_id="column.valid_iso_date_rate",
                scope=QualityMetricScope.COLUMN,
                column_name="a",
                population=QualityPopulation.COLUMN_ISO_DATE_SHAPED_VALUES,
                operator=ExpectationOperator.EQ,
                threshold=QualityThreshold.from_raw("1", unit=QualityMetricUnit.RATIO),
                severity=QualitySeverity.CRITICAL,
            ),
        )
    )
    aid = QualityAssessmentIdentity.for_assessment(evidence=bundle, configuration=cfg)
    m_nn = extract_quality_measurement(
        bundle, metric_id="dataset.non_null_count", scope=QualityMetricScope.DATASET
    )
    m_nb = extract_quality_measurement(
        bundle, metric_id="dataset.non_blank_count", scope=QualityMetricScope.DATASET
    )
    m_iso = extract_quality_measurement(
        bundle,
        metric_id="column.valid_iso_date_rate",
        scope=QualityMetricScope.COLUMN,
        column_name="a",
    )
    outcomes = (
        QualityRuleOutcome(
            rule_id="r_crit_fail",
            metric_id="dataset.non_null_count",
            scope=QualityMetricScope.DATASET,
            column_name=None,
            population=QualityPopulation.DATASET_CANONICAL_CELLS,
            operator=ExpectationOperator.EQ,
            expected_threshold=QualityThreshold.from_raw(99, unit=QualityMetricUnit.COUNT),
            observed_measurement=m_nn,
            status=RuleOutcomeStatus.FAIL,
            severity=QualitySeverity.CRITICAL,
            reason_code="THRESHOLD_NOT_MET",
            evidence_profile_id=bundle.identity.profile_id,
        ),
        QualityRuleOutcome(
            rule_id="r_std_pass",
            metric_id="dataset.non_blank_count",
            scope=QualityMetricScope.DATASET,
            column_name=None,
            population=QualityPopulation.DATASET_CANONICAL_CELLS,
            operator=ExpectationOperator.EQ,
            expected_threshold=QualityThreshold.from_raw(2, unit=QualityMetricUnit.COUNT),
            observed_measurement=m_nb,
            status=RuleOutcomeStatus.PASS,
            severity=QualitySeverity.STANDARD,
            reason_code="SATISFIED",
            evidence_profile_id=bundle.identity.profile_id,
        ),
        QualityRuleOutcome(
            rule_id="r_uneval",
            metric_id="column.valid_iso_date_rate",
            scope=QualityMetricScope.COLUMN,
            column_name="a",
            population=QualityPopulation.COLUMN_ISO_DATE_SHAPED_VALUES,
            operator=ExpectationOperator.EQ,
            expected_threshold=QualityThreshold.from_raw("1", unit=QualityMetricUnit.RATIO),
            observed_measurement=m_iso,
            status=RuleOutcomeStatus.NOT_EVALUATED,
            severity=QualitySeverity.CRITICAL,
            reason_code="ZERO_DENOMINATOR",
            evidence_profile_id=bundle.identity.profile_id,
        ),
    )
    res = QualityAssessmentResult(
        identity=aid,
        assessment_identity_fingerprint=aid.fingerprint(),
        observations=obs_set,
        rule_outcomes=outcomes,
        total_configured_rules=3,
        passed_rules=1,
        failed_rules=1,
        unevaluated_rules=1,
        critical_failed_rules=1,
        critical_unevaluated_rules=1,
        failures_by_severity=SeverityFailureCounts(
            critical=1, standard=0, warning=0, informational=0
        ),
        rule_satisfaction_score=ExactRatio(numerator=1, denominator=2),
        evaluation_coverage=ExactRatio(numerator=2, denominator=3),
        overall_outcome="critical_failed_and_incomplete",
    )
    assert res.rule_satisfaction_score == ExactRatio(numerator=1, denominator=2)
    assert res.critical_failed_rules == 1
    assert res.critical_unevaluated_rules == 1

    with pytest.raises(DataIntegrityError):
        QualityAssessmentResult(
            identity=aid,
            assessment_identity_fingerprint=aid.fingerprint(),
            observations=obs_set,
            rule_outcomes=outcomes,
            total_configured_rules=3,
            passed_rules=1,
            failed_rules=1,
            unevaluated_rules=1,
            critical_failed_rules=1,
            critical_unevaluated_rules=1,
            failures_by_severity=SeverityFailureCounts(
                critical=1, standard=0, warning=0, informational=0
            ),
            rule_satisfaction_score=ExactRatio(numerator=0, denominator=2),  # wrong score
            evaluation_coverage=ExactRatio(numerator=2, denominator=3),
            overall_outcome="critical_failed_and_incomplete",
        )


# ---------------------------------------------------------------------------
# Task 17 — Adversarial Validation (Evidence, Registry, Configuration)
# ---------------------------------------------------------------------------


def test_adversarial_evidence_validation_rejects_v1_corrupt_and_incomplete(
    tmp_path: Path,
) -> None:
    result, _, identity, _ = _build_profile_and_bundle(tmp_path, "adv_ev", {" Amount ": ["10"]})
    assert identity.trust_boundary_level == "in_memory_aggregate_validated_only"
    valid_dict = result.to_canonical_dict()

    # Legacy v1 algorithm explicitly rejected
    v1_id = QualityEvidenceIdentity(
        dataset_id=identity.dataset_id,
        materialization_id=identity.materialization_id,
        profile_id=identity.profile_id,
        profile_identity_fingerprint=identity.profile_identity_fingerprint,
        profile_result_sha256=identity.profile_result_sha256,
        canonical_schema_fingerprint=identity.canonical_schema_fingerprint,
        profiling_configuration_fingerprint=identity.profiling_configuration_fingerprint,
        profiling_algorithm_version="polars_full_extended_aggregate_v1",
        profiling_result_schema_version=identity.profiling_result_schema_version,
    )
    with pytest.raises(DataIntegrityError):
        adapt_validated_profile_evidence(
            valid_dict, identity=v1_id, expected_rows=1, expected_columns=(" Amount ",)
        )

    # Bad digest format rejected
    with pytest.raises(DataIntegrityError):
        QualityEvidenceIdentity(
            dataset_id=identity.dataset_id,
            materialization_id=identity.materialization_id,
            profile_id=identity.profile_id,
            profile_identity_fingerprint="not-a-sha",
            profile_result_sha256=identity.profile_result_sha256,
            canonical_schema_fingerprint=identity.canonical_schema_fingerprint,
            profiling_configuration_fingerprint=identity.profiling_configuration_fingerprint,
            profiling_algorithm_version=identity.profiling_algorithm_version,
            profiling_result_schema_version=identity.profiling_result_schema_version,
        )

    # Partial coverage, contradictory counts, extra raw keys, NaN ratios, and wrong schema version
    mutated_cases: list[Any] = []
    p_cov = dict(valid_dict)
    p_cov["coverage"] = {**valid_dict["coverage"], "full_dataset_coverage": False}
    mutated_cases.append(p_cov)

    p_ver = {**valid_dict, "profile_schema_version": "extended_profile_v99"}
    mutated_cases.append(p_ver)

    p_raw = {**valid_dict, "examples": ["raw_secret"]}
    mutated_cases.append(p_raw)

    p_nan = json.loads(json.dumps(valid_dict))
    p_nan["columns"][0]["boolean"]["ratio"] = float("nan")
    mutated_cases.append(p_nan)

    p_contra = json.loads(json.dumps(valid_dict))
    p_contra["structural_profile"]["columns"][0]["null_count"] = 999
    mutated_cases.append(p_contra)

    p_missing = dict(valid_dict)
    del p_missing["dataset_duplicates"]
    mutated_cases.append(p_missing)

    for bad_payload in mutated_cases:
        with pytest.raises(DataIntegrityError):
            adapt_validated_profile_evidence(
                bad_payload,
                identity=identity,
                expected_rows=1,
                expected_columns=(" Amount ",),
            )


def test_adversarial_registry_and_configuration_validation(tmp_path: Path) -> None:
    _, _, _, bundle = _build_profile_and_bundle(
        tmp_path, "adv_cfg", {" Amount ": ["10"], "amount": ["20"], "Café_€": ["30"]}
    )

    # Exact literal column names preserved
    with pytest.raises(InvalidInputError):
        validate_configuration_against_evidence(
            QualityAssessmentConfiguration.from_mapping(
                {
                    "expectations": [
                        {
                            "rule_id": "r_trim",
                            "metric_id": "column.non_null_count",
                            "scope": "column",
                            "column_name": "Amount",
                            "operator": "gte",
                            "threshold": 1,
                        }
                    ]
                }
            ),
            bundle,
        )
    # Exact spaced & Unicode columns succeed
    ok_cfg = QualityAssessmentConfiguration.from_mapping(
        {
            "expectations": [
                {
                    "rule_id": "r_space",
                    "metric_id": "column.non_null_count",
                    "scope": "column",
                    "column_name": " Amount ",
                    "operator": "gte",
                    "threshold": 1,
                },
                {
                    "rule_id": "r_uni",
                    "metric_id": "column.non_null_count",
                    "scope": "column",
                    "column_name": "Café_€",
                    "operator": "gte",
                    "threshold": 1,
                },
            ]
        }
    )
    validate_configuration_against_evidence(ok_cfg, bundle)

    # Metric registry guards
    with pytest.raises(InvalidInputError):
        get_metric_definition("column.value > 0")
    with pytest.raises(InvalidInputError):
        extract_quality_measurement(
            bundle,
            metric_id="column.non_null_count",
            scope=QualityMetricScope.DATASET,
        )
    with pytest.raises(InvalidInputError):
        extract_quality_measurement(
            bundle,
            metric_id="dataset.row_count",
            scope=QualityMetricScope.COLUMN,
            column_name="amount",
        )
    with pytest.raises(InvalidInputError):
        extract_quality_measurement(
            bundle,
            metric_id="column.distinct_value_count",
            scope=QualityMetricScope.COLUMN,
            column_name="amount",
            population=QualityPopulation.COLUMN_ISO_DATE_SHAPED_VALUES,
        )
    with pytest.raises(DataIntegrityError):
        ExactRatio(numerator=5, denominator=4)
    with pytest.raises(DataIntegrityError):
        QualityMeasurement(
            metric_id="x",
            scope=QualityMetricScope.DATASET,
            column_name=None,
            population=QualityPopulation.DATASET_CANONICAL_CELLS,
            unit=QualityMetricUnit.RATIO,
            availability=MeasurementAvailability.UNDEFINED_ZERO_DENOMINATOR,
            count_value=None,
            ratio_value=None,
            numerator=1,
            denominator=0,
            explanation_code="ZERO_DENOMINATOR",
        )

    # Configuration rejections
    bad_configs: list[dict[str, Any]] = [
        {"unexpected": True, "expectations": []},
        {
            "expectations": [
                {
                    "rule_id": "r1",
                    "metric_id": "dataset.non_null_count",
                    "scope": "dataset",
                    "operator": "gte",
                    "threshold": 1,
                    "expression": "SELECT 1",
                }
            ]
        },
        {
            "expectations": [
                {
                    "rule_id": "r1",
                    "metric_id": "dataset.non_null_count",
                    "scope": "dataset",
                    "operator": ">=; DROP TABLE",
                    "threshold": 1,
                }
            ]
        },
        {
            "expectations": [
                {
                    "rule_id": "r1",
                    "metric_id": "column.non_null_count",
                    "scope": "column",
                    "column_name": "",
                    "operator": "eq",
                    "threshold": 0,
                }
            ]
        },
        {
            "expectations": [
                {
                    "rule_id": "dup_id",
                    "metric_id": "dataset.non_null_count",
                    "scope": "dataset",
                    "operator": "gte",
                    "threshold": 1,
                },
                {
                    "rule_id": "dup_id",
                    "metric_id": "dataset.non_blank_count",
                    "scope": "dataset",
                    "operator": "gte",
                    "threshold": 1,
                },
            ]
        },
        {
            "expectations": [
                {
                    "rule_id": "pred_1",
                    "metric_id": "dataset.non_blank_rate",
                    "scope": "dataset",
                    "operator": "gte",
                    "threshold": "0.95",
                    "severity": "standard",
                },
                {
                    "rule_id": "pred_2",
                    "metric_id": "dataset.non_blank_rate",
                    "scope": "dataset",
                    "operator": "gte",
                    "threshold": "0.950",
                    "severity": "critical",
                },
            ]
        },
    ]
    for bad in bad_configs:
        with pytest.raises(InvalidInputError):
            QualityAssessmentConfiguration.from_mapping(bad)

    # Oversized ruleset (> 128) rejected
    too_many = [
        {
            "rule_id": f"r_{i}",
            "metric_id": "dataset.non_null_count",
            "scope": "dataset",
            "operator": "gte",
            "threshold": i,
        }
        for i in range(MAX_EXPECTATIONS_PER_ASSESSMENT + 1)
    ]
    with pytest.raises(InvalidInputError):
        QualityAssessmentConfiguration.from_mapping({"expectations": too_many})


# ---------------------------------------------------------------------------
# Task 18 — Privacy, Domain Boundaries & 256-Column Bounded Resource Smoke
# ---------------------------------------------------------------------------


def test_quality_domain_privacy_boundaries_and_256_column_smoke(tmp_path: Path) -> None:
    # Verify pure domain imports no Polars/SQLAlchemy/FastAPI/SQLite
    quality_path = (
        Path(__file__).resolve().parents[1] / "src" / "lighthouse_engine" / "domain" / "quality.py"
    )
    tree = ast.parse(quality_path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            mods = [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods = [node.module]
        else:
            mods = []
        for mod in mods:
            assert mod.split(".", 1)[0] not in {
                "polars",
                "sqlalchemy",
                "alembic",
                "fastapi",
                "pydantic",
                "sqlite3",
                "subprocess",
            }

    # Privacy sentinel check: sensitive column data does not appear in observations
    cols = {"secret_donor": ["DONOR_SECRET_XYZ_987", "DONOR_SECRET_XYZ_987"]}
    _, _, identity, bundle = _build_profile_and_bundle(tmp_path, "priv", cols)
    obs = observe_quality_evidence(bundle)
    assert "DONOR_SECRET_XYZ_987" not in repr(obs)

    # Max-width 256-column adaptation & config smoke observation
    wide_cols = {f"col_{i:03d}": [f"v_{i}"] for i in range(256)}
    result, _, wide_id, _ = _build_profile_and_bundle(tmp_path, "wide_256", wide_cols)
    wide_dict = result.to_canonical_dict()

    t0 = time.perf_counter()
    wide_bundle = adapt_validated_profile_evidence(
        wide_dict,
        identity=wide_id,
        expected_rows=1,
        expected_columns=tuple(wide_cols.keys()),
    )
    wide_obs = observe_quality_evidence(wide_bundle)
    adapt_and_obs_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    wide_cfg = QualityAssessmentConfiguration.from_mapping(
        {
            "expectations": [
                {
                    "rule_id": f"r_{i:03d}",
                    "metric_id": "column.non_null_rate",
                    "scope": "column",
                    "column_name": f"col_{i:03d}",
                    "operator": "gte",
                    "threshold": "1",
                }
                for i in range(128)
            ]
        }
    )
    validate_configuration_against_evidence(wide_cfg, wide_bundle)
    cfg_ms = (time.perf_counter() - t1) * 1000.0
    cfg_bytes = len(wide_cfg.canonical_json_bytes())

    ds_count = sum(
        1 for d in QUALITY_METRIC_REGISTRY.values() if d.scope == QualityMetricScope.DATASET
    )
    col_obs_per_col = sum(
        len(d.supported_populations)
        for d in QUALITY_METRIC_REGISTRY.values()
        if d.scope == QualityMetricScope.COLUMN
    )
    assert len(wide_obs.observations) == ds_count + 256 * col_obs_per_col
    assert cfg_bytes <= 262_144
    print(
        json.dumps(
            {
                "max_width_columns": 256,
                "observations": len(wide_obs.observations),
                "adapt_and_observe_ms": round(adapt_and_obs_ms, 2),
                "config_128_rules_ms": round(cfg_ms, 2),
                "config_bytes": cfg_bytes,
                "timestamp": dt.datetime.now(dt.UTC).isoformat(),
            }
        )
    )
