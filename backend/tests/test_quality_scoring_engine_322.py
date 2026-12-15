"""Part 3.2.2 deterministic quality scoring, exact comparison, integrity, and sizing tests."""

from __future__ import annotations

import ast
import copy
import hashlib
import json
import time
from collections.abc import Mapping, Sequence
from decimal import Decimal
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
    SemanticProfilingConfiguration,
)
from lighthouse_engine.domain.quality import (
    QUALITY_ASSESSMENT_RESULT_VERSION,
    ExactRatio,
    QualityAssessmentConfiguration,
    QualityEvidenceBundle,
    QualityEvidenceIdentity,
    RuleOutcomeStatus,
    adapt_validated_profile_evidence,
)
from lighthouse_engine.domain.quality_evaluation import (
    REASON_EVIDENCE_UNAVAILABLE,
    REASON_EXPECTATION_NOT_SATISFIED,
    REASON_EXPECTATION_SATISFIED,
    REASON_ZERO_DENOMINATOR,
    assessment_result_to_canonical_dict,
    canonical_assessment_result_bytes,
    compute_assessment_result_digest,
    derive_outcome_conditions,
    deserialize_and_validate_assessment_result,
    evaluate_quality_assessment,
    format_rule_explanation,
    validate_quality_assessment_result,
)
from lighthouse_engine.errors import DataIntegrityError, InvalidInputError
from lighthouse_engine.infrastructure.profiling import profile_canonical_extended


def _build_bundle(
    tmp_path: Path,
    name: str,
    columns_data: Mapping[str, Sequence[str | None]],
    *,
    markers: tuple[str, ...] = ("N/A", "NULL"),
    dataset_id: str = "ds_eval_01",
    materialization_id: str = "mat_eval_01",
    profile_id: str = "prof_eval_01",
) -> QualityEvidenceBundle:
    col_names = tuple(columns_data.keys())
    pq_path = tmp_path / f"{name}.parquet"
    frame = pl.DataFrame(columns_data, schema={c: pl.String() for c in col_names}, strict=True)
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
    profile = profile_canonical_extended(
        pq_path,
        expected_schema=schema,
        expected_row_count=frame.height,
        configuration=sem_cfg,
    )
    canonical_bytes = json.dumps(
        profile.to_canonical_dict(), sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode()
    res_sha = hashlib.sha256(canonical_bytes).hexdigest()
    identity = QualityEvidenceIdentity(
        dataset_id=DatasetId(dataset_id),
        materialization_id=MaterializationId(materialization_id),
        profile_id=ProfileId(profile_id),
        profile_identity_fingerprint=hashlib.sha256(
            f"{dataset_id}:{materialization_id}:{profile_id}:{res_sha}".encode()
        ).hexdigest(),
        profile_result_sha256=res_sha,
        canonical_schema_fingerprint=schema.schema_fingerprint(),
        profiling_configuration_fingerprint=sem_cfg.fingerprint(),
        profiling_algorithm_version=SEMANTIC_PROFILING_ALGORITHM_VERSION,
        profiling_result_schema_version=EXTENDED_PROFILING_PROFILE_VERSION,
    )
    return adapt_validated_profile_evidence(
        profile.to_canonical_dict(),
        identity=identity,
        expected_rows=frame.height,
        expected_columns=col_names,
    )


def _cfg(rules: list[dict[str, Any]]) -> QualityAssessmentConfiguration:
    return QualityAssessmentConfiguration.from_mapping({"expectations": rules})


# ---------------------------------------------------------------------------
# Task 17 — Independent Mathematical Fixtures A–J
# ---------------------------------------------------------------------------


def test_fixture_a_all_configured_rules_pass(tmp_path: Path) -> None:
    bundle = _build_bundle(
        tmp_path,
        "fix_a",
        {
            "id": ["1", "2", "3", "4"],
            "note": ["ok", "N/A", "fine", "great"],
        },
    )
    cfg = _cfg(
        [
            {
                "rule_id": "r_row_eq",
                "metric_id": "dataset.row_count",
                "scope": "dataset",
                "operator": "eq",
                "threshold": 4,
            },
            {
                "rule_id": "r_nb_min",
                "metric_id": "dataset.non_blank_rate",
                "scope": "dataset",
                "operator": "gte",
                "threshold": "1",
            },
            {
                "rule_id": "r_marker_max",
                "metric_id": "dataset.potential_missing_marker_rate",
                "scope": "dataset",
                "operator": "lte",
                "threshold": "0.125",
            },
        ]
    )
    res = evaluate_quality_assessment(bundle, cfg)
    assert res.total_configured_rules == 3
    assert res.passed_rules == 3
    assert res.failed_rules == 0
    assert res.unevaluated_rules == 0
    assert res.rule_satisfaction_score == ExactRatio(numerator=3, denominator=3)
    assert res.evaluation_coverage == ExactRatio(numerator=3, denominator=3)
    assert res.critical_failed_rules == 0
    assert res.overall_outcome == "all_passed"
    cond = derive_outcome_conditions(res)
    assert cond.all_configured_rules_passed is True
    assert cond.has_failed_expectations is False
    assert all(r.reason_code == REASON_EXPECTATION_SATISFIED for r in res.rule_outcomes)


def test_fixture_b_critical_failure_preserves_9_of_10_satisfaction(tmp_path: Path) -> None:
    bundle = _build_bundle(
        tmp_path,
        "fix_b",
        {"c1": ["a", "b"], "c2": ["1", "2"], "c3": ["x", None]},
    )
    rules: list[dict[str, Any]] = [
        {
            "rule_id": "r01_crit_fail",
            "metric_id": "column.null_count",
            "scope": "column",
            "column_name": "c3",
            "operator": "eq",
            "threshold": 0,
            "severity": "critical",
        },
        {
            "rule_id": "r02",
            "metric_id": "dataset.row_count",
            "scope": "dataset",
            "operator": "eq",
            "threshold": 2,
        },
        {
            "rule_id": "r03",
            "metric_id": "dataset.distinct_row_count",
            "scope": "dataset",
            "operator": "eq",
            "threshold": 2,
        },
        {
            "rule_id": "r04",
            "metric_id": "dataset.excess_duplicate_row_count",
            "scope": "dataset",
            "operator": "eq",
            "threshold": 0,
        },
        {
            "rule_id": "r05",
            "metric_id": "column.non_null_count",
            "scope": "column",
            "column_name": "c1",
            "operator": "eq",
            "threshold": 2,
        },
        {
            "rule_id": "r06",
            "metric_id": "column.non_blank_count",
            "scope": "column",
            "column_name": "c1",
            "operator": "eq",
            "threshold": 2,
        },
        {
            "rule_id": "r07",
            "metric_id": "column.non_null_count",
            "scope": "column",
            "column_name": "c2",
            "operator": "eq",
            "threshold": 2,
        },
        {
            "rule_id": "r08",
            "metric_id": "column.integer_candidate_count",
            "scope": "column",
            "column_name": "c2",
            "operator": "eq",
            "threshold": 2,
        },
        {
            "rule_id": "r09",
            "metric_id": "column.distinct_value_count",
            "scope": "column",
            "column_name": "c1",
            "population": "column_canonical_cells",
            "operator": "eq",
            "threshold": 2,
        },
        {
            "rule_id": "r10",
            "metric_id": "column.singleton_count",
            "scope": "column",
            "column_name": "c2",
            "population": "column_canonical_cells",
            "operator": "eq",
            "threshold": 2,
        },
    ]
    res = evaluate_quality_assessment(bundle, _cfg(rules))
    assert res.total_configured_rules == 10
    assert res.passed_rules == 9
    assert res.failed_rules == 1
    assert res.unevaluated_rules == 0
    assert res.rule_satisfaction_score == ExactRatio(numerator=9, denominator=10)
    assert res.evaluation_coverage == ExactRatio(numerator=10, denominator=10)
    assert res.critical_failed_rules == 1
    assert res.overall_outcome == "critical_failed"
    assert derive_outcome_conditions(res).has_critical_failure is True


def test_fixture_c_partial_evaluation_two_pass_one_fail_two_unevaluated(
    tmp_path: Path,
) -> None:
    bundle = _build_bundle(tmp_path, "fix_c", {"txt": ["alpha", "beta"], "n": [None, None]})
    cfg = _cfg(
        [
            {
                "rule_id": "r1_pass",
                "metric_id": "dataset.row_count",
                "scope": "dataset",
                "operator": "eq",
                "threshold": 2,
            },
            {
                "rule_id": "r2_pass",
                "metric_id": "column.null_count",
                "scope": "column",
                "column_name": "txt",
                "operator": "eq",
                "threshold": 0,
            },
            {
                "rule_id": "r3_fail",
                "metric_id": "column.null_count",
                "scope": "column",
                "column_name": "n",
                "operator": "eq",
                "threshold": 0,
                "severity": "warning",
            },
            {
                "rule_id": "r4_uneval_iso",
                "metric_id": "column.valid_iso_date_rate",
                "scope": "column",
                "column_name": "txt",
                "operator": "eq",
                "threshold": "1",
            },
            {
                "rule_id": "r5_uneval_len",
                "metric_id": "column.max_character_length",
                "scope": "column",
                "column_name": "n",
                "operator": "lte",
                "threshold": 10,
            },
        ]
    )
    res = evaluate_quality_assessment(bundle, cfg)
    assert (res.passed_rules, res.failed_rules, res.unevaluated_rules) == (2, 1, 2)
    assert res.rule_satisfaction_score == ExactRatio(numerator=2, denominator=3)
    assert res.evaluation_coverage == ExactRatio(numerator=3, denominator=5)
    assert res.failures_by_severity.warning == 1
    assert res.overall_outcome == "failed_and_incomplete"
    by_id = {r.rule_id: r for r in res.rule_outcomes}
    assert by_id["r4_uneval_iso"].status == RuleOutcomeStatus.NOT_EVALUATED
    assert by_id["r4_uneval_iso"].reason_code == REASON_ZERO_DENOMINATOR
    assert by_id["r5_uneval_len"].status == RuleOutcomeStatus.NOT_EVALUATED
    assert by_id["r5_uneval_len"].reason_code == REASON_EVIDENCE_UNAVAILABLE


def test_fixture_d_all_rules_unevaluated_returns_null_score_zero_coverage(
    tmp_path: Path,
) -> None:
    bundle = _build_bundle(tmp_path, "fix_d", {"empty": []})
    cfg = _cfg(
        [
            {
                "rule_id": "u1",
                "metric_id": "dataset.non_null_rate",
                "scope": "dataset",
                "operator": "gte",
                "threshold": "0.5",
            },
            {
                "rule_id": "u2",
                "metric_id": "column.valid_iso_date_rate",
                "scope": "column",
                "column_name": "empty",
                "operator": "eq",
                "threshold": "1",
            },
            {
                "rule_id": "u3",
                "metric_id": "column.max_character_length",
                "scope": "column",
                "column_name": "empty",
                "operator": "gte",
                "threshold": 1,
            },
        ]
    )
    res = evaluate_quality_assessment(bundle, cfg)
    assert res.rule_satisfaction_score is None
    assert res.evaluation_coverage == ExactRatio(numerator=0, denominator=3)
    assert res.unevaluated_rules == 3
    assert res.overall_outcome == "incomplete"
    assert derive_outcome_conditions(res).all_configured_rules_passed is False


def test_fixture_e_observation_only_empty_ruleset(tmp_path: Path) -> None:
    bundle = _build_bundle(tmp_path, "fix_e", {"col": ["10", None, "N/A"]})
    cfg = QualityAssessmentConfiguration.from_mapping({"expectations": []})
    res = evaluate_quality_assessment(bundle, cfg)
    assert len(res.observations.observations) > 0
    assert res.rule_outcomes == ()
    assert (
        res.total_configured_rules,
        res.passed_rules,
        res.failed_rules,
        res.unevaluated_rules,
    ) == (
        0,
        0,
        0,
        0,
    )
    assert res.rule_satisfaction_score is None
    assert res.evaluation_coverage is None
    assert res.failures_by_severity.total == 0
    assert res.overall_outcome == "observation_only"
    cond = derive_outcome_conditions(res)
    assert cond.is_observation_only is True
    assert cond.all_configured_rules_passed is False


def test_fixture_f_and_g_critical_unresolved_and_coexisting_critical_failure(
    tmp_path: Path,
) -> None:
    bundle = _build_bundle(tmp_path, "fix_fg", {"c": ["text", "only"]})
    # Fixture F: critical unevaluated + 2 ordinary pass
    res_f = evaluate_quality_assessment(
        bundle,
        _cfg(
            [
                {
                    "rule_id": "crit_u",
                    "metric_id": "column.valid_iso_date_rate",
                    "scope": "column",
                    "column_name": "c",
                    "operator": "eq",
                    "threshold": "1",
                    "severity": "critical",
                },
                {
                    "rule_id": "ok1",
                    "metric_id": "dataset.row_count",
                    "scope": "dataset",
                    "operator": "eq",
                    "threshold": 2,
                },
                {
                    "rule_id": "ok2",
                    "metric_id": "column.non_null_count",
                    "scope": "column",
                    "column_name": "c",
                    "operator": "eq",
                    "threshold": 2,
                },
            ]
        ),
    )
    assert res_f.rule_satisfaction_score == ExactRatio(numerator=2, denominator=2)
    assert res_f.evaluation_coverage == ExactRatio(numerator=2, denominator=3)
    assert res_f.critical_unevaluated_rules == 1
    assert res_f.overall_outcome == "incomplete_critical_evidence"
    assert derive_outcome_conditions(res_f).all_configured_rules_passed is False

    # Fixture G: critical failure AND critical unevaluated coexist
    res_g = evaluate_quality_assessment(
        bundle,
        _cfg(
            [
                {
                    "rule_id": "crit_u",
                    "metric_id": "column.valid_iso_date_rate",
                    "scope": "column",
                    "column_name": "c",
                    "operator": "eq",
                    "threshold": "1",
                    "severity": "critical",
                },
                {
                    "rule_id": "crit_f",
                    "metric_id": "dataset.row_count",
                    "scope": "dataset",
                    "operator": "gt",
                    "threshold": 100,
                    "severity": "critical",
                },
            ]
        ),
    )
    assert res_g.critical_failed_rules == 1
    assert res_g.critical_unevaluated_rules == 1
    assert res_g.overall_outcome == "critical_failed_and_incomplete"
    cond_g = derive_outcome_conditions(res_g)
    assert cond_g.has_critical_failure is True
    assert cond_g.has_unresolved_critical_evidence is True


def test_fixture_h_informational_configured_rule_participation(tmp_path: Path) -> None:
    bundle = _build_bundle(tmp_path, "fix_h", {"k": ["1", "2", "N/A"]})
    cfg = _cfg(
        [
            {
                "rule_id": "info_fail",
                "metric_id": "dataset.potential_missing_marker_count",
                "scope": "dataset",
                "operator": "eq",
                "threshold": 0,
                "severity": "informational",
            },
            {
                "rule_id": "std_pass",
                "metric_id": "dataset.row_count",
                "scope": "dataset",
                "operator": "eq",
                "threshold": 3,
                "severity": "standard",
            },
        ]
    )
    res = evaluate_quality_assessment(bundle, cfg)
    assert res.rule_satisfaction_score == ExactRatio(numerator=1, denominator=2)
    assert res.failures_by_severity.informational == 1
    assert res.critical_failed_rules == 0
    assert res.overall_outcome == "failed"


def test_fixture_i_exact_comparison_boundaries_all_six_operators(tmp_path: Path) -> None:
    # 10 rows -> 1 non-null/9 null? Build exact ratios 1/2, 1/3, 0/10, 10/10, and 9999/10000
    bundle_10 = _build_bundle(
        tmp_path,
        "fix_i_10",
        {
            "half": ["a"] * 5 + [None] * 5,
            "zeros": [None] * 10,
            "full": [str(i) for i in range(10)],
        },
    )
    bundle_3 = _build_bundle(tmp_path, "fix_i_3", {"t": ["ok", None, None]})
    # Verify repeating decimal 1/3 vs 0.333333333333 (below) and 0.333333333334 (above)
    res_3 = evaluate_quality_assessment(
        bundle_3,
        _cfg(
            [
                {
                    "rule_id": "gt_low",
                    "metric_id": "column.non_null_rate",
                    "scope": "column",
                    "column_name": "t",
                    "operator": "gt",
                    "threshold": "0.333333333333",
                },
                {
                    "rule_id": "ne_low",
                    "metric_id": "column.non_null_rate",
                    "scope": "column",
                    "column_name": "t",
                    "operator": "ne",
                    "threshold": "0.333333333333",
                },
                {
                    "rule_id": "lt_high",
                    "metric_id": "column.non_null_rate",
                    "scope": "column",
                    "column_name": "t",
                    "operator": "lt",
                    "threshold": "0.333333333334",
                },
                {
                    "rule_id": "gte_high_fail",
                    "metric_id": "column.non_null_rate",
                    "scope": "column",
                    "column_name": "t",
                    "operator": "gte",
                    "threshold": "0.333333333334",
                },
            ]
        ),
    )
    st_3 = {r.rule_id: r.status for r in res_3.rule_outcomes}
    assert st_3 == {
        "gt_low": RuleOutcomeStatus.PASS,
        "ne_low": RuleOutcomeStatus.PASS,
        "lt_high": RuleOutcomeStatus.PASS,
        "gte_high_fail": RuleOutcomeStatus.FAIL,
    }

    # Exact 1/2, 0/10, 10/10, count=0 vs 1_000_000_000 across all 6 operators
    res_10 = evaluate_quality_assessment(
        bundle_10,
        _cfg(
            [
                {
                    "rule_id": "half_eq",
                    "metric_id": "column.non_null_rate",
                    "scope": "column",
                    "column_name": "half",
                    "operator": "eq",
                    "threshold": "0.5",
                },
                {
                    "rule_id": "half_lte",
                    "metric_id": "column.non_null_rate",
                    "scope": "column",
                    "column_name": "half",
                    "operator": "lte",
                    "threshold": "0.5",
                },
                {
                    "rule_id": "half_gt_fail",
                    "metric_id": "column.non_null_rate",
                    "scope": "column",
                    "column_name": "half",
                    "operator": "gt",
                    "threshold": "0.5",
                },
                {
                    "rule_id": "z_eq",
                    "metric_id": "column.non_null_rate",
                    "scope": "column",
                    "column_name": "zeros",
                    "operator": "eq",
                    "threshold": "0",
                },
                {
                    "rule_id": "full_gte",
                    "metric_id": "column.non_null_rate",
                    "scope": "column",
                    "column_name": "full",
                    "operator": "gte",
                    "threshold": "1",
                },
                {
                    "rule_id": "cnt_eq_0",
                    "metric_id": "dataset.duplicate_group_count",
                    "scope": "dataset",
                    "operator": "eq",
                    "threshold": 0,
                },
                {
                    "rule_id": "cnt_lt_max",
                    "metric_id": "dataset.row_count",
                    "scope": "dataset",
                    "operator": "lt",
                    "threshold": 1_000_000_000,
                },
            ]
        ),
    )
    st_10 = {r.rule_id: r.status for r in res_10.rule_outcomes}
    assert st_10["half_eq"] == RuleOutcomeStatus.PASS
    assert st_10["half_lte"] == RuleOutcomeStatus.PASS
    assert st_10["half_gt_fail"] == RuleOutcomeStatus.FAIL
    assert st_10["z_eq"] == RuleOutcomeStatus.PASS
    assert st_10["full_gte"] == RuleOutcomeStatus.PASS
    assert st_10["cnt_eq_0"] == RuleOutcomeStatus.PASS
    assert st_10["cnt_lt_max"] == RuleOutcomeStatus.PASS

    # 9999/10000 display-rounding trap vs 1
    bundle_10k = _build_bundle(tmp_path, "fix_i_10k", {"v": ["x"] * 9_999 + [None]})
    res_10k = evaluate_quality_assessment(
        bundle_10k,
        _cfg(
            [
                {
                    "rule_id": "trap",
                    "metric_id": "column.non_null_rate",
                    "scope": "column",
                    "column_name": "v",
                    "operator": "gte",
                    "threshold": "1",
                }
            ]
        ),
    )
    assert res_10k.rule_outcomes[0].status == RuleOutcomeStatus.FAIL
    assert res_10k.rule_outcomes[0].reason_code == REASON_EXPECTATION_NOT_SATISFIED


def test_fixture_j_semantic_population_differences_and_explanations(
    tmp_path: Path,
) -> None:
    bundle = _build_bundle(
        tmp_path,
        "fix_j",
        {"mixed": ["2026-01-15"] + ["hello"] * 98 + ["N/A"]},
    )
    cfg = _cfg(
        [
            {
                "rule_id": "iso_subset",
                "metric_id": "column.valid_iso_date_rate",
                "scope": "column",
                "column_name": "mixed",
                "operator": "eq",
                "threshold": "1",
            },
            {
                "rule_id": "all_cells_card",
                "metric_id": "column.distinct_value_count",
                "scope": "column",
                "column_name": "mixed",
                "population": "column_canonical_cells",
                "operator": "eq",
                "threshold": 3,
            },
            {
                "rule_id": "sem_card",
                "metric_id": "column.distinct_value_count",
                "scope": "column",
                "column_name": "mixed",
                "population": "column_semantic_eligible_values",
                "operator": "eq",
                "threshold": 2,
            },
        ]
    )
    res = evaluate_quality_assessment(bundle, cfg)
    assert res.passed_rules == 3
    by_id = {r.rule_id: r for r in res.rule_outcomes}
    explanation = format_rule_explanation(by_id["iso_subset"])
    assert "column_iso_date_shaped_values" in explanation
    assert "subset population; not full-column conformance" in explanation
    assert "1/1" in explanation


# ---------------------------------------------------------------------------
# Task 18 & 19 — Determinism, Round-Trip, Adversarial Tampering & Privacy
# ---------------------------------------------------------------------------


def test_determinism_canonical_round_trip_and_digest_sensitivity(tmp_path: Path) -> None:
    bundle = _build_bundle(
        tmp_path, "det", {" z_col ": ["1", "2"], "a_col": ["2026-01-01", "2026-01-02"]}
    )
    c1 = _cfg(
        [
            {
                "rule_id": "r_b",
                "metric_id": "dataset.non_blank_rate",
                "scope": "dataset",
                "operator": "gte",
                "threshold": "0.9500",
            },
            {
                "rule_id": "r_a",
                "metric_id": "column.valid_iso_date_rate",
                "scope": "column",
                "column_name": "a_col",
                "operator": "eq",
                "threshold": Decimal("1.00"),
            },
        ]
    )
    c2 = _cfg(
        [
            {
                "threshold": "1",
                "operator": "eq",
                "column_name": "a_col",
                "scope": "column",
                "metric_id": "column.valid_iso_date_rate",
                "rule_id": "r_a",
            },
            {
                "severity": "standard",
                "threshold": Decimal("0.95"),
                "operator": "gte",
                "scope": "dataset",
                "metric_id": "dataset.non_blank_rate",
                "rule_id": "r_b",
            },
        ]
    )

    r1 = evaluate_quality_assessment(bundle, c1)
    r2 = evaluate_quality_assessment(bundle, c2)
    b1 = canonical_assessment_result_bytes(r1)
    b2 = canonical_assessment_result_bytes(r2)
    assert b1 == b2
    d1 = compute_assessment_result_digest(r1)
    assert d1 == compute_assessment_result_digest(r2)
    assert d1 != r1.assessment_identity_fingerprint

    # Preserve canonical column order (" z_col " before "a_col")
    obs_cols = []
    for obs in r1.observations.observations:
        if obs.column_name is not None and obs.column_name not in obs_cols:
            obs_cols.append(obs.column_name)
    assert obs_cols == [" z_col ", "a_col"]

    # Round-trip decode & full semantic validation
    decoded = deserialize_and_validate_assessment_result(b1)
    assert decoded == r1
    validate_quality_assessment_result(decoded, evidence=bundle, configuration=c1)

    # Cross-dataset evaluation must reject unknown column cleanly
    other_bundle = _build_bundle(
        tmp_path, "det_other", {"different_col": ["1"]}, dataset_id="ds_other"
    )
    with pytest.raises(InvalidInputError):
        evaluate_quality_assessment(other_bundle, c1)


def test_tampered_and_corrupted_results_rejected(tmp_path: Path) -> None:
    bundle = _build_bundle(tmp_path, "tamper", {"col": ["1", None]})
    cfg = _cfg(
        [
            {
                "rule_id": "r_crit",
                "metric_id": "column.null_count",
                "scope": "column",
                "column_name": "col",
                "operator": "eq",
                "threshold": 0,
                "severity": "critical",
            }
        ]
    )
    res = evaluate_quality_assessment(bundle, cfg)
    base_dict = assessment_result_to_canonical_dict(res)

    def _mutate(fn: Any) -> dict[str, Any]:
        clone = copy.deepcopy(base_dict)
        fn(clone)
        return clone

    # Structural, accounting, privacy, type, and outcome tamper cases
    bad_payloads: list[dict[str, Any]] = [
        _mutate(lambda d: d["summary"].__setitem__("passed_rules", 1)),
        _mutate(lambda d: d["summary"].__setitem__("failed_rules", 0)),
        _mutate(
            lambda d: d["summary"].__setitem__(
                "evaluation_coverage", {"numerator": 0, "denominator": 1}
            )
        ),
        _mutate(
            lambda d: d["summary"].__setitem__(
                "rule_satisfaction_score", {"numerator": 1, "denominator": 1}
            )
        ),
        _mutate(lambda d: d["summary"]["failures_by_severity"].__setitem__("critical", 0)),
        _mutate(lambda d: d["summary"].__setitem__("critical_failed_rules", 0)),
        _mutate(lambda d: d["summary"].__setitem__("critical_unevaluated_rules", 1)),
        _mutate(lambda d: d["outcome_conditions"].__setitem__("has_critical_failure", False)),
        _mutate(lambda d: d.__setitem__("rule_outcomes", [])),
        _mutate(lambda d: d["rule_outcomes"].append(copy.deepcopy(d["rule_outcomes"][0]))),
        _mutate(lambda d: d.__setitem__("extra_key", True)),
        _mutate(lambda d: d["summary"].__setitem__("examples", ["secret"])),
        _mutate(lambda d: d.__setitem__("assessment_identity_fingerprint", "a" * 64)),
        _mutate(lambda d: d["identity"].__setitem__("profile_result_sha256", "bad")),
        _mutate(lambda d: d["summary"].__setitem__("passed_rules", True)),
        _mutate(lambda d: d["summary"].__setitem__("passed_rules", -1)),
        _mutate(lambda d: d["observations"][0].__setitem__("count_value", float("nan"))),
        _mutate(
            lambda d: d.__setitem__(
                "result_schema_version", QUALITY_ASSESSMENT_RESULT_VERSION + "_x"
            )
        ),
    ]
    for payload in bad_payloads:
        with pytest.raises(DataIntegrityError):
            deserialize_and_validate_assessment_result(payload)

    # Non-finite JSON string constant rejected directly
    with pytest.raises(DataIntegrityError):
        deserialize_and_validate_assessment_result(
            canonical_assessment_result_bytes(res)
            .decode("utf-8")
            .replace('"overall_outcome":"critical_failed"', '"overall_outcome":NaN')
        )

    # Semantically contradictory outcome (pretending FAIL rule passed) caught cleanly!
    fake_pass_payload = _mutate(
        lambda d: (
            d["rule_outcomes"][0].__setitem__("status", "pass"),
            d["rule_outcomes"][0].__setitem__("reason_code", "EXPECTATION_SATISFIED"),
            d["summary"].__setitem__("passed_rules", 1),
            d["summary"].__setitem__("failed_rules", 0),
            d["summary"].__setitem__("critical_failed_rules", 0),
            d["summary"]["failures_by_severity"].__setitem__("critical", 0),
            d["summary"].__setitem__("rule_satisfaction_score", {"numerator": 1, "denominator": 1}),
            d["summary"].__setitem__("overall_outcome", "all_passed"),
            d["outcome_conditions"].__setitem__("all_configured_rules_passed", True),
            d["outcome_conditions"].__setitem__("has_failed_expectations", False),
            d["outcome_conditions"].__setitem__("has_critical_failure", False),
        )
    )
    # Structural deserialization alone sees internally balanced summary...
    tampered_obj = deserialize_and_validate_assessment_result(fake_pass_payload)
    # ...but authoritative semantic verification MUST catch the threshold fraud!
    with pytest.raises(DataIntegrityError):
        validate_quality_assessment_result(tampered_obj, evidence=bundle, configuration=cfg)


def test_privacy_module_boundaries_and_result_size_observations(tmp_path: Path) -> None:
    # AST boundary check: quality_evaluation.py remains pure domain
    eval_path = (
        Path(__file__).resolve().parents[1]
        / "src"
        / "lighthouse_engine"
        / "domain"
        / "quality_evaluation.py"
    )
    tree = ast.parse(eval_path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        mods = (
            [a.name for a in node.names]
            if isinstance(node, ast.Import)
            else ([node.module] if isinstance(node, ast.ImportFrom) and node.module else [])
        )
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

    # Privacy sentinel verification across observations, explanations, and JSON
    priv_bundle = _build_bundle(
        tmp_path,
        "privacy",
        {"secret_col": ["SECRET_CITIZEN_SSN_999", "SECRET_CITIZEN_SSN_999"]},
    )
    priv_res = evaluate_quality_assessment(
        priv_bundle,
        _cfg(
            [
                {
                    "rule_id": "p1",
                    "metric_id": "column.non_null_count",
                    "scope": "column",
                    "column_name": "secret_col",
                    "operator": "gte",
                    "threshold": 1,
                }
            ]
        ),
    )
    priv_json = canonical_assessment_result_bytes(priv_res).decode("utf-8")
    assert "SECRET_CITIZEN_SSN_999" not in priv_json
    assert "SECRET_CITIZEN_SSN_999" not in format_rule_explanation(priv_res.rule_outcomes[0])

    # Bounded resource & serialized size observations (Task 20)
    workloads: list[tuple[str, dict[str, Sequence[str | None]], int]] = [
        ("small_5x3", {f"c_{i}": ["1", "2", "3", "4", "5"] for i in range(3)}, 3),
        (
            "medium_100x24",
            {f"c_{i:02d}": [f"v_{r % 7}" for r in range(100)] for i in range(24)},
            24,
        ),
        ("max_256_obs_only", {f"col_{i:03d}": [f"val_{i}"] for i in range(256)}, 0),
        ("max_256_128rules", {f"col_{i:03d}": [f"val_{i}"] for i in range(256)}, 128),
        ("unicode_escape_64x64", {f'Café_"\\_{i:02d}': ["10", None] for i in range(64)}, 64),
    ]
    measurements = []
    for w_name, data, rule_cnt in workloads:
        w_bundle = _build_bundle(tmp_path, w_name, data)
        raw_profile = w_bundle.profile.to_canonical_dict()
        cols_tuple = tuple(data.keys())
        rules_list = [
            {
                "rule_id": f"r_{i:03d}",
                "metric_id": "column.non_null_rate",
                "scope": "column",
                "column_name": cols_tuple[i],
                "operator": "gte",
                "threshold": "0.5",
            }
            for i in range(rule_cnt)
        ]
        w_cfg = _cfg(rules_list)

        t0 = time.perf_counter()
        adapted = adapt_validated_profile_evidence(
            raw_profile,
            identity=w_bundle.identity,
            expected_rows=w_bundle.profile.coverage.actual_rows_examined,
            expected_columns=cols_tuple,
        )
        t_adapt = (time.perf_counter() - t0) * 1000.0

        t1 = time.perf_counter()
        res = evaluate_quality_assessment(adapted, w_cfg)
        t_eval = (time.perf_counter() - t1) * 1000.0

        t2 = time.perf_counter()
        validate_quality_assessment_result(res, evidence=adapted, configuration=w_cfg)
        t_val = (time.perf_counter() - t2) * 1000.0

        t3 = time.perf_counter()
        raw_bytes = canonical_assessment_result_bytes(res)
        t_ser = (time.perf_counter() - t3) * 1000.0

        t4 = time.perf_counter()
        digest = compute_assessment_result_digest(res)
        t_dig = (time.perf_counter() - t4) * 1000.0

        assert len(digest) == 64
        assert deserialize_and_validate_assessment_result(raw_bytes) == res
        measurements.append(
            {
                "workload": w_name,
                "observations": len(res.observations.observations),
                "rules": rule_cnt,
                "adapt_ms": round(t_adapt, 2),
                "eval_ms": round(t_eval, 2),
                "validate_ms": round(t_val, 2),
                "serialize_ms": round(t_ser, 2),
                "digest_ms": round(t_dig, 2),
                "serialized_bytes": len(raw_bytes),
            }
        )
    print(json.dumps({"part_322_measurements": measurements}))
