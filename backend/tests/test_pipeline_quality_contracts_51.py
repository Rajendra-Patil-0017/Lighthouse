"""Focused domain and row-evaluation tests for Part 5.1 pipeline quality contracts."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import polars as pl
import pytest

from lighthouse_engine.domain.connectors import CANONICAL_REPRESENTATION_VERSION
from lighthouse_engine.domain.identifiers import PipelineId, PipelineVersionId
from lighthouse_engine.domain.pipelines import (
    PipelineStepDefinition,
    PipelineVersionDefinition,
)
from lighthouse_engine.domain.quality_contracts import (
    QualityContractConfiguration,
    QualityContractResult,
)
from lighthouse_engine.domain.transformations import (
    TRANSFORMATION_CONFIGURATION_VERSION,
    TRANSFORMED_REPRESENTATION_VERSION,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationLogicalType,
    TransformationSchema,
    TransformationSchemaColumn,
)
from lighthouse_engine.errors import DataIntegrityError, InvalidInputError
from lighthouse_engine.infrastructure.quality_contracts import evaluate_quality_contract


def _column(
    name: str,
    position: int,
    logical_type: TransformationLogicalType,
    *,
    precision: int | None = None,
    scale: int | None = None,
) -> TransformationSchemaColumn:
    return TransformationSchemaColumn(
        name=name,
        position=position,
        column_type=TransformationColumnType(
            logical_type=logical_type,
            precision=precision,
            scale=scale,
        ),
    )


def _typed_schema() -> TransformationSchema:
    return TransformationSchema(
        columns=(
            _column("amount", 0, TransformationLogicalType.DECIMAL, precision=10, scale=2),
            _column("status", 1, TransformationLogicalType.STRING),
            _column("active", 2, TransformationLogicalType.BOOLEAN),
        ),
        representation_version=TRANSFORMED_REPRESENTATION_VERSION,
    )


def _rule(
    rule_id: str,
    column_name: str,
    severity: str,
    predicate: str,
    **parameters: object,
) -> dict[str, object]:
    return {
        "rule_id": rule_id,
        "column_name": column_name,
        "severity": severity,
        "predicate": predicate,
        **parameters,
    }


def test_contract_evaluation_uses_exact_values_and_distinct_source_record_counts() -> None:
    schema = _typed_schema()
    configuration = QualityContractConfiguration.from_mapping(
        {
            "rules": [
                _rule(
                    "rule_critical_amount",
                    "amount",
                    "CRITICAL",
                    "numeric_comparison",
                    operator="gte",
                    threshold="100.00",
                ),
                _rule(
                    "rule_standard_status",
                    "status",
                    "STANDARD",
                    "allowed_values",
                    values=["ok"],
                ),
                _rule("rule_warning_active", "active", "WARNING", "not_null"),
            ]
        }
    )
    frame = pl.DataFrame(
        {
            "amount": pl.Series(
                "amount",
                [Decimal("100.00"), Decimal("99.99"), None],
                dtype=pl.Decimal(precision=10, scale=2),
            ),
            "status": ["ok", "bad", "bad"],
            "active": [True, False, None],
        }
    )

    result = evaluate_quality_contract(
        frame,
        schema=schema,
        configuration=configuration,
        total_source_records=5,
        source_record_counts=(1, 2, 2),
    )

    assert result.total_source_records == 5
    assert result.affected_source_records == 4
    assert result.critical_source_records == 4
    assert result.standard_source_records == 4
    assert result.warning_source_records == 2
    assert result.publishable is False
    assert {
        outcome.rule_id: outcome.violating_source_records for outcome in result.rule_outcomes
    } == {
        "rule_critical_amount": 4,
        "rule_standard_status": 4,
        "rule_warning_active": 2,
    }
    assert QualityContractResult.from_mapping(result.to_canonical_dict()) == result


def test_standard_tolerance_includes_exact_boundary_and_rejects_beyond() -> None:
    schema = TransformationSchema(
        columns=(_column("status", 0, TransformationLogicalType.STRING),),
        representation_version=TRANSFORMED_REPRESENTATION_VERSION,
    )
    frame = pl.DataFrame({"status": ["ok", "bad", "ok", "ok", "ok"]})
    boundary = QualityContractConfiguration.from_mapping(
        {
            "standard_tolerance_percent": "20",
            "rules": [_rule("rule_status", "status", "STANDARD", "allowed_values", values=["ok"])],
        }
    )
    boundary_result = evaluate_quality_contract(
        frame,
        schema=schema,
        configuration=boundary,
        total_source_records=frame.height,
    )
    assert boundary_result.publishable is True

    beyond = QualityContractConfiguration.from_mapping(
        {
            "standard_tolerance_percent": "19",
            "rules": [_rule("rule_status", "status", "STANDARD", "allowed_values", values=["ok"])],
        }
    )
    beyond_result = evaluate_quality_contract(
        frame,
        schema=schema,
        configuration=beyond,
        total_source_records=frame.height,
    )
    assert beyond_result.publishable is False


def test_duplicate_conflicts_are_critical_and_missing_keys_are_quarantined() -> None:
    schema = TransformationSchema(
        columns=(
            _column("id", 0, TransformationLogicalType.STRING),
            _column("value", 1, TransformationLogicalType.STRING),
        ),
        representation_version=TRANSFORMED_REPRESENTATION_VERSION,
    )
    frame = pl.DataFrame(
        {
            "id": ["dup", "dup", None],
            "value": ["one", "two", "missing"],
        }
    )
    configuration = QualityContractConfiguration.from_mapping(
        {
            "rules": [],
            "duplicate_handling": {
                "key_columns": ["id"],
                "exact_duplicate_disposition": "preserve",
            },
        }
    )
    result = evaluate_quality_contract(
        frame,
        schema=schema,
        configuration=configuration,
        total_source_records=frame.height,
    )
    assert result.critical_source_records == 3
    assert result.publishable is False


def test_warning_only_contract_is_non_blocking_and_empty_string_is_not_null() -> None:
    schema = TransformationSchema(
        columns=(_column("label", 0, TransformationLogicalType.STRING),),
        representation_version=TRANSFORMED_REPRESENTATION_VERSION,
    )
    configuration = QualityContractConfiguration.from_mapping(
        {
            "rules": [
                _rule("rule_label_present", "label", "STANDARD", "not_null"),
                _rule(
                    "rule_label_warning",
                    "label",
                    "WARNING",
                    "allowed_values",
                    values=["accepted"],
                ),
            ]
        }
    )
    frame = pl.DataFrame({"label": ["", None, "accepted"]}, schema={"label": pl.String})

    result = evaluate_quality_contract(
        frame,
        schema=schema,
        configuration=configuration,
        total_source_records=3,
    )

    assert result.affected_source_records == 2
    assert result.standard_source_records == 1
    assert result.warning_source_records == 2
    assert result.publishable is False
    assert result.rule_outcomes[0].violating_source_records == 1

    warning_only = QualityContractConfiguration.from_mapping(
        {"rules": [_rule("rule_warning_only", "label", "WARNING", "not_null")]}
    )
    warning_result = evaluate_quality_contract(
        frame,
        schema=schema,
        configuration=warning_only,
        total_source_records=3,
    )
    assert warning_result.warning_source_records == 1
    assert warning_result.publishable is True


def test_zero_standard_tolerance_passes_when_no_standard_records_fail() -> None:
    schema = TransformationSchema(
        columns=(_column("status", 0, TransformationLogicalType.STRING),),
        representation_version=TRANSFORMED_REPRESENTATION_VERSION,
    )
    configuration = QualityContractConfiguration.from_mapping(
        {
            "rules": [
                _rule(
                    "rule_status",
                    "status",
                    "STANDARD",
                    "allowed_values",
                    values=["accepted"],
                )
            ]
        }
    )

    result = evaluate_quality_contract(
        pl.DataFrame({"status": ["accepted"]}, schema={"status": pl.String}),
        schema=schema,
        configuration=configuration,
        total_source_records=1,
    )

    assert result.standard_source_records == 0
    assert result.publishable is True


@pytest.mark.parametrize("severity", ["CRITICAL", "STANDARD"])
def test_entirely_violating_dataset_is_not_publishable(severity: str) -> None:
    schema = TransformationSchema(
        columns=(_column("status", 0, TransformationLogicalType.STRING),),
        representation_version=TRANSFORMED_REPRESENTATION_VERSION,
    )
    configuration = QualityContractConfiguration.from_mapping(
        {
            "rules": [
                _rule(
                    "rule_status",
                    "status",
                    severity,
                    "allowed_values",
                    values=["accepted"],
                )
            ]
        }
    )

    result = evaluate_quality_contract(
        pl.DataFrame({"status": ["rejected", "missing"]}, schema={"status": pl.String}),
        schema=schema,
        configuration=configuration,
        total_source_records=2,
    )

    assert result.affected_source_records == 2
    assert result.publishable is False


def test_decimal_numeric_comparison_threshold_scale_and_exact_extremes() -> None:
    schema = TransformationSchema(
        columns=(_column("amount", 0, TransformationLogicalType.DECIMAL, precision=10, scale=2),),
        representation_version=TRANSFORMED_REPRESENTATION_VERSION,
    )

    thresholds = ("100.00", "-100.00", "99999999999999.99", "-99999999999999.99")
    for threshold in thresholds:
        contract = QualityContractConfiguration.from_mapping(
            {
                "rules": [
                    _rule(
                        "rule_amount",
                        "amount",
                        "CRITICAL",
                        "numeric_comparison",
                        operator="gte",
                        threshold=threshold,
                    )
                ]
            }
        ).for_schema(schema)
        assert isinstance(contract.rules[0].threshold, str)
        assert Decimal(contract.rules[0].threshold) == Decimal(threshold)

    with pytest.raises(InvalidInputError, match="scale"):
        QualityContractConfiguration.from_mapping(
            {
                "rules": [
                    _rule(
                        "rule_amount",
                        "amount",
                        "CRITICAL",
                        "numeric_comparison",
                        operator="gte",
                        threshold="100.001",
                    )
                ]
            }
        ).for_schema(schema)

    with pytest.raises(InvalidInputError, match="decimal syntax"):
        QualityContractConfiguration.from_mapping(
            {
                "rules": [
                    _rule(
                        "rule_amount",
                        "amount",
                        "CRITICAL",
                        "numeric_comparison",
                        operator="gte",
                        threshold="1e3",
                    )
                ]
            }
        ).for_schema(schema)


def test_contract_schema_is_typed_closed_and_canonical() -> None:
    schema = _typed_schema()
    contract = QualityContractConfiguration.from_mapping(
        {
            "rules": [
                _rule(
                    "rule_decimal_values",
                    "amount",
                    "STANDARD",
                    "allowed_values",
                    values=["1.20", "2.00"],
                ),
                _rule(
                    "rule_decimal_threshold",
                    "amount",
                    "CRITICAL",
                    "numeric_comparison",
                    operator="gt",
                    threshold="100.00",
                ),
            ]
        }
    ).for_schema(schema)
    values_rule = next(rule for rule in contract.rules if rule.rule_id == "rule_decimal_values")
    threshold_rule = next(
        rule for rule in contract.rules if rule.rule_id == "rule_decimal_threshold"
    )
    assert values_rule.values == ("1.2", "2")
    assert threshold_rule.threshold == "100"
    assert QualityContractConfiguration.from_mapping(contract.to_canonical_dict()) == contract

    with pytest.raises(InvalidInputError):
        QualityContractConfiguration.from_mapping(
            {
                "rules": [
                    _rule(
                        "rule_bad_float",
                        "amount",
                        "STANDARD",
                        "numeric_comparison",
                        operator="gt",
                        threshold=1.5,
                    )
                ]
            }
        )
    with pytest.raises(InvalidInputError, match="unknown exact output column"):
        QualityContractConfiguration.from_mapping(
            {"rules": [_rule("rule_unknown", "Amount", "CRITICAL", "not_null")]}
        ).for_schema(schema)
    with pytest.raises(InvalidInputError, match="Int64 or Decimal"):
        QualityContractConfiguration.from_mapping(
            {
                "rules": [
                    _rule(
                        "rule_string_numeric",
                        "status",
                        "CRITICAL",
                        "numeric_comparison",
                        operator="gt",
                        threshold="0",
                    )
                ]
            }
        ).for_schema(schema)


def test_pipeline_version_fingerprint_binds_contract_without_changing_legacy_versions() -> None:
    input_schema = TransformationSchema(
        columns=(_column("status", 0, TransformationLogicalType.STRING),),
        representation_version=CANONICAL_REPRESENTATION_VERSION,
    )
    step = PipelineStepDefinition(
        step_index=0,
        step_id="step_trim",
        configuration=TransformationConfiguration.from_mapping(
            {
                "config_version": TRANSFORMATION_CONFIGURATION_VERSION,
                "operation": "trim_whitespace",
                "parameters": {"columns": ["status"], "mode": "both"},
            }
        ),
    )
    common = {
        "pipeline_id": PipelineId("pip_quality_contract"),
        "version_id": PipelineVersionId("pver_quality_contract"),
        "version_number": 1,
        "expected_input_schema": input_schema,
        "steps": (step,),
        "created_at_utc": dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
    }
    legacy_version = PipelineVersionDefinition(**common)
    contract = QualityContractConfiguration.from_mapping(
        {
            "rules": [
                _rule(
                    "rule_status",
                    "status",
                    "CRITICAL",
                    "allowed_values",
                    values=["accepted"],
                )
            ]
        }
    )
    governed_version = PipelineVersionDefinition(**common, quality_contract=contract)

    assert "quality_contract" not in legacy_version.to_canonical_dict()
    canonical = governed_version.to_canonical_dict()
    assert canonical["quality_contract"] == governed_version.quality_contract.to_canonical_dict()
    assert PipelineVersionDefinition.from_mapping(canonical) == governed_version
    assert governed_version.definition_fingerprint() != legacy_version.definition_fingerprint()


def test_result_rejects_inconsistent_publication_flag() -> None:
    with pytest.raises(DataIntegrityError, match="publishable flag"):
        QualityContractResult(
            total_source_records=1,
            affected_source_records=1,
            critical_source_records=1,
            standard_source_records=0,
            warning_source_records=0,
            publishable=True,
            rule_outcomes=(),
        )
