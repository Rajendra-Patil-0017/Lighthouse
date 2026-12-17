"""Part 3.4.1 pure recommendation domain foundation, safety, and determinism tests."""

from __future__ import annotations

import ast
import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path

import polars as pl
import pytest

from lighthouse_engine.domain import recommendations as rec_mod
from lighthouse_engine.domain.connectors import (
    CANONICAL_REPRESENTATION_VERSION,
    CONNECTOR_VERSION,
    CanonicalSchema,
    SchemaColumn,
)
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    AssessmentId,
    DatasetId,
    MaterializationId,
    ProfileId,
    RecommendationSetId,
    SnapshotId,
)
from lighthouse_engine.domain.profiling import (
    EXTENDED_PROFILING_PROFILE_VERSION,
    SEMANTIC_PROFILING_ALGORITHM_VERSION,
    ExtendedProfileResult,
    SemanticProfilingConfiguration,
)
from lighthouse_engine.domain.quality import (
    QUALITY_METRIC_REGISTRY,
    ExpectationOperator,
    QualityAssessmentConfiguration,
    QualityEvidenceBundle,
    QualityEvidenceIdentity,
    QualityExpectation,
    QualityMetricScope,
    QualityPopulation,
    QualitySeverity,
    QualityThreshold,
    adapt_validated_profile_evidence,
)
from lighthouse_engine.domain.quality_evaluation import evaluate_quality_assessment
from lighthouse_engine.domain.recommendations import (
    RECOMMENDATION_CONFIG_VERSION,
    RECOMMENDATION_ENGINE_VERSION,
    RECOMMENDATION_REGISTRY_VERSION,
    RECOMMENDATION_RESULT_SCHEMA_VERSION,
    RecommendationConfiguration,
    RecommendationEvidenceBundle,
    RecommendationItem,
    RecommendationReadiness,
    RecommendationRuleCode,
    RecommendationScope,
    generate_recommendations,
    validate_and_adapt_recommendation_evidence,
)
from lighthouse_engine.domain.transformations import (
    TRANSFORMATION_CONFIGURATION_VERSION,
    TransformationAuthorizationBinding,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationInputIdentity,
    TransformationLogicalType,
    TransformationOperationId,
    TransformationSchema,
    TransformationSchemaColumn,
    validate_and_predict_output_schema,
)
from lighthouse_engine.errors import DataIntegrityError, InvalidIdentifierError, InvalidInputError
from lighthouse_engine.infrastructure.profiling import profile_canonical_extended
from lighthouse_engine.infrastructure.transformations import execute_transformation


def _build_profile_and_rec_evidence(
    tmp_path: Path,
    name: str,
    columns_data: Mapping[str, Sequence[str | None]],
    *,
    markers: tuple[str, ...] = ("N/A", "NULL"),
    dataset_id: str = "ds_rec_01",
    materialization_id: str = "mat_rec_01",
    profile_id: str = "prof_rec_01",
    assessment_expectations: tuple[QualityExpectation, ...] = (),
    assessment_id: str = "qual_rec_01",
) -> tuple[
    pl.DataFrame,
    ExtendedProfileResult,
    QualityEvidenceIdentity,
    QualityEvidenceBundle,
    RecommendationEvidenceBundle,
]:
    col_names = tuple(columns_data.keys())
    frame = pl.DataFrame(columns_data, schema={c: pl.String() for c in col_names}, strict=True)
    pq_path = tmp_path / f"{name}.parquet"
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
    ).encode("utf-8")
    profile_sha = hashlib.sha256(canonical_bytes).hexdigest()

    identity = QualityEvidenceIdentity(
        dataset_id=DatasetId(dataset_id),
        materialization_id=MaterializationId(materialization_id),
        profile_id=ProfileId(profile_id),
        profile_identity_fingerprint=hashlib.sha256(
            f"{dataset_id}:{materialization_id}:{profile_id}:{profile_sha}".encode()
        ).hexdigest(),
        profile_result_sha256=profile_sha,
        canonical_schema_fingerprint=schema.schema_fingerprint(),
        profiling_configuration_fingerprint=sem_cfg.fingerprint(),
        profiling_algorithm_version=SEMANTIC_PROFILING_ALGORITHM_VERSION,
        profiling_result_schema_version=EXTENDED_PROFILING_PROFILE_VERSION,
        profile_result_digest_verified=True,
        storage_ownership_verified=True,
        canonical_artifact_integrity_verified=False,
    )
    q_bundle = adapt_validated_profile_evidence(
        profile.to_canonical_dict(),
        identity=identity,
        expected_rows=frame.height,
        expected_columns=col_names,
    )

    assmt_obj = None
    assmt_id_obj = None
    assmt_sha = None
    if assessment_expectations:
        assmt_cfg = QualityAssessmentConfiguration(expectations=assessment_expectations)
        assmt_obj = evaluate_quality_assessment(q_bundle, assmt_cfg)
        assmt_id_obj = AssessmentId(assessment_id)
        assmt_sha = hashlib.sha256(b"assmt_sha_stub").hexdigest()

    rec_bundle = validate_and_adapt_recommendation_evidence(
        profile.to_canonical_dict(),
        identity=identity,
        expected_rows=frame.height,
        expected_columns=col_names,
        assessment_id=assmt_id_obj,
        assessment_result=assmt_obj,
        assessment_result_sha256=assmt_sha,
    )
    return frame, profile, identity, q_bundle, rec_bundle


def _verify_all_executables_against_transformation_engine(
    frame: pl.DataFrame,
    items: Sequence[RecommendationItem],
) -> None:
    tx_schema = TransformationSchema(
        columns=tuple(
            TransformationSchemaColumn(
                name=c,
                position=idx,
                column_type=TransformationColumnType(TransformationLogicalType.STRING),
                nullable=True,
                source_column_ref=c,
            )
            for idx, c in enumerate(frame.columns)
        ),
        representation_version=CANONICAL_REPRESENTATION_VERSION,
    )
    in_id = TransformationInputIdentity(
        dataset_id=DatasetId("ds_exec_chk"),
        input_artifact_id=ArtifactId("art_exec_chk"),
        input_artifact_sha256="a" * 64,
        input_representation_version=CANONICAL_REPRESENTATION_VERSION,
        input_schema_fingerprint=tx_schema.schema_fingerprint(),
        source_snapshot_id=SnapshotId("snap_exec_chk"),
        source_materialization_id=MaterializationId("mat_exec_chk"),
    )
    for item in items:
        if item.readiness == RecommendationReadiness.EXECUTABLE_SINGLE_STEP:
            assert item.configuration is not None
            reparsed = TransformationConfiguration.from_mapping(
                {
                    "config_version": TRANSFORMATION_CONFIGURATION_VERSION,
                    "operation": str(item.configuration.operation),
                    "parameters": item.configuration.parameters.to_canonical_dict(),
                }
            )
            validate_and_predict_output_schema(reparsed, tx_schema)
            binding = TransformationAuthorizationBinding.create(
                input_identity=in_id,
                configuration=reparsed,
                explicit_confirmation=True,
            )
            # Execute against real Polars engine to prove recommended single-step executes cleanly
            result = execute_transformation(
                frame,
                input_schema=tx_schema,
                configuration=reparsed,
                input_identity=in_id,
                authorization_binding=binding,
            )
            assert result.disposition_summary.input_row_count == frame.height
        else:
            assert item.configuration is None


def test_domain_package_independence_and_identifiers() -> None:
    src_path = Path(rec_mod.__file__).resolve()
    tree = ast.parse(src_path.read_text(encoding="utf-8"))
    forbidden_prefixes = (
        "polars",
        "sqlite3",
        "fastapi",
        "pydantic",
        "sqlalchemy",
        "alembic",
        "starlette",
        "uvicorn",
        "lighthouse_engine.application",
        "lighthouse_engine.infrastructure",
        "lighthouse_engine.api",
        "lighthouse_engine.config",
    )
    imported: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.append(node.module)

    for mod in imported:
        for prefix in forbidden_prefixes:
            assert mod != prefix and not mod.startswith(f"{prefix}."), (
                f"domain/recommendations.py must not import {mod}"
            )

    rid = RecommendationSetId("rec_0123456789abcdef")
    assert str(rid) == "rec_0123456789abcdef"
    with pytest.raises(InvalidIdentifierError):
        RecommendationSetId("../bad")


def test_evidence_contract_and_configuration_validation(tmp_path: Path) -> None:
    _, profile, identity, q_bundle, _ = _build_profile_and_rec_evidence(
        tmp_path,
        "ev_check",
        {"id": ["1", "2"], "amt": ["10.50", "20.25"]},
    )

    # Legacy v1 profiling version rejected
    legacy_id = replace(identity, profiling_algorithm_version="polars_full_extended_aggregate_v1")
    with pytest.raises(DataIntegrityError):
        validate_and_adapt_recommendation_evidence(
            profile,
            identity=legacy_id,
            expected_rows=2,
            expected_columns=("id", "amt"),
        )

    # Partial coverage rejected
    partial_payload = profile.to_canonical_dict()
    partial_payload["coverage"]["full_dataset_coverage"] = False
    with pytest.raises(DataIntegrityError):
        validate_and_adapt_recommendation_evidence(
            partial_payload,
            identity=identity,
            expected_rows=2,
            expected_columns=("id", "amt"),
        )

    # Incompatible assessment (different materialization/profile) rejected
    _, _, other_id, other_q_bundle, _ = _build_profile_and_rec_evidence(
        tmp_path,
        "other_ds",
        {"id": ["1", "2"], "amt": ["10.50", "20.25"]},
        materialization_id="mat_rec_99",
        profile_id="prof_rec_99",
    )
    assert other_id.profile_id != identity.profile_id
    wrong_assmt = evaluate_quality_assessment(other_q_bundle, QualityAssessmentConfiguration())
    with pytest.raises(DataIntegrityError):
        validate_and_adapt_recommendation_evidence(
            profile,
            identity=identity,
            expected_rows=2,
            expected_columns=("id", "amt"),
            assessment_id=AssessmentId("qual_mismatch"),
            assessment_result=wrong_assmt,
        )

    # assessment_id without assessment_result rejected
    with pytest.raises(InvalidInputError):
        validate_and_adapt_recommendation_evidence(
            profile,
            identity=identity,
            expected_rows=2,
            expected_columns=("id", "amt"),
            assessment_id=AssessmentId("qual_orphan"),
        )

    # Config closed validation
    with pytest.raises(InvalidInputError):
        RecommendationConfiguration.from_mapping({"extra_field": 1})
    with pytest.raises(InvalidInputError):
        RecommendationConfiguration.from_mapping({"max_recommendations": True})
    with pytest.raises(InvalidInputError):
        RecommendationConfiguration(max_recommendations=99_999)
    with pytest.raises(InvalidInputError):
        RecommendationConfiguration.from_mapping({"config_version": "bad_ver"})

    # Mutated in-memory quality assessment rejected via validate_quality_assessment_result
    valid_assmt = evaluate_quality_assessment(q_bundle, QualityAssessmentConfiguration())
    object.__setattr__(valid_assmt, "failed_rules", 99)
    with pytest.raises(DataIntegrityError):
        validate_and_adapt_recommendation_evidence(
            profile,
            identity=identity,
            expected_rows=2,
            expected_columns=("id", "amt"),
            assessment_id=AssessmentId("qual_tampered"),
            assessment_result=valid_assmt,
        )


def test_executable_rules_and_part33_execution_compatibility(tmp_path: Path) -> None:
    data: dict[str, Sequence[str | None]] = {
        "row_num": ["1", "2", "1", "1"],
        "amount": ["100", "25.50", "100", "100"],
        "active": ["true", "false", "true", "true"],
        "iso_dt": ["2026-01-15", "2026-02-28", "2026-01-15", "2026-01-15"],
        "dmy_dt": ["20/01/2026", "05/05/2026", "20/01/2026", "20/01/2026"],
        "mdy_dt": ["01/25/2026", "06/06/2026", "01/25/2026", "01/25/2026"],
        "empty_col": ["", "abc", "def", ""],
        "ws_col": ["   ", "\t\n", "xyz", "   "],
        "both_blank": ["", "   ", "ok", ""],
        "clean_text": ["Alice", "Bob", "Alice", "Alice"],
    }
    frame, _, _, _, rec_bundle = _build_profile_and_rec_evidence(
        tmp_path,
        "all_exec",
        data,
    )
    res = generate_recommendations(rec_bundle)

    assert res.result_schema_version == RECOMMENDATION_RESULT_SCHEMA_VERSION
    assert res.registry_version == RECOMMENDATION_REGISTRY_VERSION
    assert res.engine_version == RECOMMENDATION_ENGINE_VERSION
    assert res.config_version == RECOMMENDATION_CONFIG_VERSION
    assert res.evidence_trust_boundary == "persisted_profile_and_ownership_verified"

    exec_items = [
        item
        for item in res.recommendations
        if item.readiness == RecommendationReadiness.EXECUTABLE_SINGLE_STEP
    ]
    by_target = {(item.scope, item.column_name, item.operation): item for item in exec_items}

    # Dataset duplicate removal
    dedup = by_target[
        (RecommendationScope.DATASET, None, TransformationOperationId.REMOVE_EXACT_DUPLICATES)
    ]
    assert dedup.rule_code == RecommendationRuleCode.REMOVE_EXACT_DUPLICATES
    assert dedup.configuration is not None
    assert dedup.configuration.to_canonical_dict()["parameters"] == {
        "comparison": "full_row_exact",
        "retention": "first_input_occurrence",
    }

    # Column Int64 cast
    c_int = by_target[
        (RecommendationScope.COLUMN, "row_num", TransformationOperationId.CAST_COLUMN)
    ]
    assert c_int.rule_code == RecommendationRuleCode.CAST_INT64
    assert c_int.configuration is not None
    assert c_int.configuration.to_canonical_dict()["parameters"]["target_type"] == "Int64"

    # Decimal precision/scale: int width 3 ("100") + frac width 2 ("50") = Decimal(5, 2)
    c_dec = by_target[(RecommendationScope.COLUMN, "amount", TransformationOperationId.CAST_COLUMN)]
    assert c_dec.rule_code == RecommendationRuleCode.CAST_DECIMAL
    assert c_dec.configuration is not None
    assert c_dec.configuration.to_canonical_dict()["parameters"] == {
        "column": "amount",
        "precision": 5,
        "scale": 2,
        "target_type": "Decimal",
    }

    # Column Boolean cast
    c_bool = by_target[
        (RecommendationScope.COLUMN, "active", TransformationOperationId.CAST_COLUMN)
    ]
    assert c_bool.rule_code == RecommendationRuleCode.CAST_BOOLEAN

    # Date casts: ISO, unambiguous DMY (even with symmetric 05/05/2026), unambiguous MDY
    assert (
        by_target[
            (RecommendationScope.COLUMN, "iso_dt", TransformationOperationId.CAST_COLUMN)
        ].rule_code
        == RecommendationRuleCode.CAST_DATE_ISO
    )
    assert (
        by_target[
            (RecommendationScope.COLUMN, "dmy_dt", TransformationOperationId.CAST_COLUMN)
        ].rule_code
        == RecommendationRuleCode.CAST_DATE_DMY_SLASH
    )
    assert (
        by_target[
            (RecommendationScope.COLUMN, "mdy_dt", TransformationOperationId.CAST_COLUMN)
        ].rule_code
        == RecommendationRuleCode.CAST_DATE_MDY_SLASH
    )

    # Empty & whitespace-only normalizations
    n_emp = by_target[
        (
            RecommendationScope.COLUMN,
            "empty_col",
            TransformationOperationId.NORMALIZE_MISSING_VALUES,
        )
    ]
    assert n_emp.configuration is not None
    assert n_emp.configuration.to_canonical_dict()["parameters"] == {
        "column": "empty_col",
        "exact_markers": [],
        "normalize_empty_string": True,
        "normalize_whitespace_only": False,
    }
    n_ws = by_target[
        (RecommendationScope.COLUMN, "ws_col", TransformationOperationId.NORMALIZE_MISSING_VALUES)
    ]
    assert n_ws.configuration is not None
    assert n_ws.configuration.to_canonical_dict()["parameters"] == {
        "column": "ws_col",
        "exact_markers": [],
        "normalize_empty_string": False,
        "normalize_whitespace_only": True,
    }
    n_both = by_target[
        (
            RecommendationScope.COLUMN,
            "both_blank",
            TransformationOperationId.NORMALIZE_MISSING_VALUES,
        )
    ]
    assert n_both.configuration is not None
    assert n_both.configuration.to_canonical_dict()["parameters"] == {
        "column": "both_blank",
        "exact_markers": [],
        "normalize_empty_string": True,
        "normalize_whitespace_only": True,
    }

    # Pure clean string column emits zero recommendations/advisories
    assert not any(item.column_name == "clean_text" for item in res.recommendations)

    # Every single executable config executes cleanly against Polars Part 3.3 transformation engine
    _verify_all_executables_against_transformation_engine(frame, res.recommendations)


def test_decimal_mixed_int_fractional_precision_calculation(tmp_path: Path) -> None:
    # 5 int digits ("12345") + 4 frac digits ("0.1234") -> Decimal(9, 4), NOT Decimal(5, 4)!
    frame, _, _, _, rec_bundle = _build_profile_and_rec_evidence(
        tmp_path,
        "dec_prec",
        {"amt": ["12345", "0.1234", "99.5"]},
    )
    res = generate_recommendations(rec_bundle)
    dec_items = [
        i
        for i in res.recommendations
        if i.column_name == "amt" and i.rule_code == RecommendationRuleCode.CAST_DECIMAL
    ]
    assert len(dec_items) == 1
    assert dec_items[0].configuration is not None
    assert dec_items[0].configuration.to_canonical_dict()["parameters"] == {
        "column": "amt",
        "precision": 9,
        "scale": 4,
        "target_type": "Decimal",
    }
    _verify_all_executables_against_transformation_engine(frame, res.recommendations)

    # Precision exceeding 38 emits advisory, never executable cast
    huge_int = "9" * 35
    _, _, _, _, over_bundle = _build_profile_and_rec_evidence(
        tmp_path,
        "dec_over_38",
        {"huge_amt": [huge_int, "1.12345"]},
    )
    over_res = generate_recommendations(over_bundle)
    assert not any(
        i.readiness == RecommendationReadiness.EXECUTABLE_SINGLE_STEP
        and i.column_name == "huge_amt"
        for i in over_res.recommendations
    )
    assert any(
        i.rule_code == RecommendationRuleCode.ADV_DECIMAL_PRECISION_EXCEEDED
        and i.column_name == "huge_amt"
        for i in over_res.recommendations
    )


def test_safety_exclusions_and_non_executable_advisories(tmp_path: Path) -> None:
    secret_sentinel = "SECRET_DONOR_LITERAL_777"
    data: dict[str, Sequence[str | None]] = {
        "zip_id": ["00123", "00456", "00789"],
        "big_int": ["9223372036854775808", "10", "20"],
        "sci_val": ["1.23e+4", "5.0", "2.0"],
        "ambig_dt": ["01/02/2026", "03/04/2026", "05/06/2026"],
        "sym_dt": ["01/01/2026", "02/02/2026", "03/03/2026"],
        "mixed_order_dt": ["25/01/2026", "01/25/2026", "05/05/2026"],
        "bad_iso_dt": ["2026-02-30", "2026-01-10", "2026-01-11"],
        "marker_col": ["10", "N/A", "20"],
        "multi_step_int": ["10", "", "20"],
        "mixed_text": ["100", secret_sentinel, "200"],
        "all_null": [None, None, None],
    }
    frame, _, _, _, rec_bundle = _build_profile_and_rec_evidence(
        tmp_path,
        "unsafe_cases",
        data,
    )
    res = generate_recommendations(rec_bundle)

    # Leading-zero ID, big_int, sci_val, dates, marker_col, multi_step_int, mixed_text, all_null
    # MUST NOT produce executable cast_column or replace_values or rename_columns!
    for item in res.recommendations:
        assert item.operation != TransformationOperationId.REPLACE_VALUES
        assert item.operation != TransformationOperationId.RENAME_COLUMNS
        if item.readiness == RecommendationReadiness.EXECUTABLE_SINGLE_STEP:
            # Only blank normalization on multi_step_int is safe standalone single-step!
            assert item.column_name == "multi_step_int"
            assert item.operation == TransformationOperationId.NORMALIZE_MISSING_VALUES

    by_col_code = {(i.column_name, i.rule_code): i for i in res.recommendations}
    assert ("zip_id", RecommendationRuleCode.ADV_LEADING_ZERO_ID_RISK) in by_col_code
    assert ("big_int", RecommendationRuleCode.ADV_INT64_OVERFLOW) in by_col_code
    assert ("sci_val", RecommendationRuleCode.ADV_SCIENTIFIC_NOTATION) in by_col_code
    assert ("ambig_dt", RecommendationRuleCode.ADV_AMBIGUOUS_DATE_FORMAT) in by_col_code
    assert ("sym_dt", RecommendationRuleCode.ADV_AMBIGUOUS_DATE_FORMAT) in by_col_code
    assert ("mixed_order_dt", RecommendationRuleCode.ADV_AMBIGUOUS_DATE_FORMAT) in by_col_code
    assert ("bad_iso_dt", RecommendationRuleCode.ADV_INVALID_DATE_LITERALS) in by_col_code
    assert ("marker_col", RecommendationRuleCode.ADV_POTENTIAL_MISSING_MARKERS) in by_col_code
    assert ("multi_step_int", RecommendationRuleCode.ADV_MULTI_STEP_PREREQUISITE) in by_col_code
    assert (
        by_col_code[
            ("multi_step_int", RecommendationRuleCode.ADV_MULTI_STEP_PREREQUISITE)
        ].readiness
        == RecommendationReadiness.REQUIRES_MULTI_STEP_PIPELINE
    )
    assert ("mixed_text", RecommendationRuleCode.ADV_MIXED_OR_INSUFFICIENT_EVIDENCE) in by_col_code
    assert ("all_null", RecommendationRuleCode.ADV_EMPTY_DATASET_OR_NULL_COLUMN) in by_col_code

    # Ensure zero raw cell values appear anywhere in serialized canonical JSON
    raw_json = res.canonical_bytes().decode("utf-8")
    assert secret_sentinel not in raw_json
    assert "00123" not in raw_json
    assert "2026-02-30" not in raw_json
    assert "N/A" not in raw_json

    _verify_all_executables_against_transformation_engine(frame, res.recommendations)


def test_empty_dataset_and_transformation_column_limit_handling(tmp_path: Path) -> None:
    _, _, _, _, empty_bundle = _build_profile_and_rec_evidence(
        tmp_path,
        "empty_ds",
        {"id": [], "amt": []},
    )
    empty_res = generate_recommendations(empty_bundle)
    assert empty_res.summary.executable_count == 0
    assert any(
        i.rule_code == RecommendationRuleCode.ADV_EMPTY_DATASET_OR_NULL_COLUMN
        and i.scope == RecommendationScope.DATASET
        for i in empty_res.recommendations
    )

    # Column name > 1,024 UTF-8 bytes exceeds Part 3.3 transformation limit -> graceful advisory
    long_col = "c" * 1_100
    _, _, _, _, long_bundle = _build_profile_and_rec_evidence(
        tmp_path,
        "long_col_ds",
        {long_col: ["1", "2"]},
    )
    assert not long_bundle.schema_contract_compatible
    long_res = generate_recommendations(long_bundle)
    assert long_res.summary.executable_count == 0
    assert any(
        i.rule_code == RecommendationRuleCode.ADV_TRANSFORMATION_CONTRACT_LIMIT
        for i in long_res.recommendations
    )


def test_determinism_fingerprints_and_quality_assessment_linking(tmp_path: Path) -> None:
    expectations_clean = (
        QualityExpectation(
            rule_id="no_excess_dups",
            metric_id="dataset.excess_duplicate_row_count",
            scope=QualityMetricScope.DATASET,
            column_name=None,
            population=QualityPopulation.DATASET_COMPLETE_ROWS,
            operator=ExpectationOperator.EQ,
            threshold=QualityThreshold.from_raw(
                0, unit=QUALITY_METRIC_REGISTRY["dataset.excess_duplicate_row_count"].unit
            ),
            severity=QualitySeverity.STANDARD,
        ),
        QualityExpectation(
            rule_id="id_non_empty",
            metric_id="column.empty_string_count",
            scope=QualityMetricScope.COLUMN,
            column_name="code",
            population=QualityPopulation.COLUMN_CANONICAL_CELLS,
            operator=ExpectationOperator.EQ,
            threshold=QualityThreshold.from_raw(
                0, unit=QUALITY_METRIC_REGISTRY["column.empty_string_count"].unit
            ),
            severity=QualitySeverity.CRITICAL,
        ),
    )
    _, _, _, _, bundle_with_assmt = _build_profile_and_rec_evidence(
        tmp_path,
        "det_with_assmt",
        {"code": ["", "a", "a"], "val": ["10", "20", "20"]},
        assessment_expectations=expectations_clean,
    )
    _, _, _, _, bundle_no_assmt = _build_profile_and_rec_evidence(
        tmp_path,
        "det_no_assmt",
        {"code": ["", "a", "a"], "val": ["10", "20", "20"]},
    )

    res1 = generate_recommendations(bundle_with_assmt)
    res2 = generate_recommendations(bundle_with_assmt)
    assert res1.set_identity_fingerprint == res2.set_identity_fingerprint
    assert res1.result_sha256() == res2.result_sha256()
    assert res1.canonical_bytes() == res2.canonical_bytes()

    # Deterministic ordering invariants
    sort_keys = [item.sort_key() for item in res1.recommendations]
    assert sort_keys == sorted(sort_keys)

    # Linked failed rule IDs populate while identity separates assessment vs profile-only
    res_no = generate_recommendations(bundle_no_assmt)
    assert res1.set_identity_fingerprint != res_no.set_identity_fingerprint
    assert res1.summary.linked_failed_rule_count == 2
    assert res_no.summary.linked_failed_rule_count == 0
    norm_item = next(
        i
        for i in res1.recommendations
        if i.rule_code == RecommendationRuleCode.NORMALIZE_MISSING_EMPTY_OR_WHITESPACE
    )
    assert norm_item.related_failed_rule_ids == ("id_non_empty",)

    # include_advisories=False suppresses advisories cleanly
    exec_only = generate_recommendations(
        bundle_no_assmt,
        configuration=RecommendationConfiguration(include_advisories=False),
    )
    assert exec_only.summary.advisory_count == 0
    assert exec_only.summary.executable_count > 0
    assert all(
        i.readiness == RecommendationReadiness.EXECUTABLE_SINGLE_STEP
        for i in exec_only.recommendations
    )
