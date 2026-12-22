"""Focused unit and boundary tests for Part 4.1 Pipeline Domain Model."""

from __future__ import annotations

import datetime as dt
import math
from typing import Any, cast

import pytest

from lighthouse_engine.domain.connectors import CANONICAL_REPRESENTATION_VERSION
from lighthouse_engine.domain.identifiers import PipelineId, PipelineVersionId
from lighthouse_engine.domain.models import ApprovalStatus, ExecutionStatus, PipelineVersionRef
from lighthouse_engine.domain.pipelines import (
    MAX_CANONICAL_PIPELINE_VERSION_BYTES,
    MAX_PIPELINE_DESCRIPTION_UTF8_BYTES,
    MAX_PIPELINE_NAME_UTF8_BYTES,
    MAX_PIPELINE_STEPS,
    MAX_STEP_LABEL_UTF8_BYTES,
    PIPELINE_DEFINITION_SCHEMA_VERSION,
    PIPELINE_VERSION_SCHEMA_VERSION,
    PipelineDefinition,
    PipelineDefinitionState,
    PipelineSchemaMismatchReason,
    PipelineStepDefinition,
    PipelineVersionDefinition,
    can_transition_pipeline_definition_state,
    compare_expected_canonical_schema,
    require_valid_pipeline_definition_transition,
    transformation_schema_from_mapping,
)
from lighthouse_engine.domain.transformations import (
    TRANSFORMATION_CONFIGURATION_VERSION,
    TRANSFORMED_REPRESENTATION_VERSION,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationLogicalType,
    TransformationOperationId,
    TransformationSchema,
    TransformationSchemaColumn,
)
from lighthouse_engine.errors import (
    InvalidIdentifierError,
    InvalidInputError,
    StateConflictError,
    UnsupportedOperationError,
)


def _make_canonical_schema(*names: str) -> TransformationSchema:
    string_type = TransformationColumnType(logical_type=TransformationLogicalType.STRING)
    cols = tuple(
        TransformationSchemaColumn(
            name=name,
            position=idx,
            column_type=string_type,
            nullable=True,
        )
        for idx, name in enumerate(names)
    )
    return TransformationSchema(
        columns=cols, representation_version=CANONICAL_REPRESENTATION_VERSION
    )


def _cfg(operation: str, parameters: dict[str, object]) -> TransformationConfiguration:
    return TransformationConfiguration.from_mapping(
        {
            "config_version": TRANSFORMATION_CONFIGURATION_VERSION,
            "operation": operation,
            "parameters": parameters,
        }
    )


def _utc(hour: int = 10) -> dt.datetime:
    return dt.datetime(2026, 6, 1, hour, 0, 0, tzinfo=dt.UTC)


def test_pipeline_definition_dataset_agnostic_roundtrip_and_bounds() -> None:
    created_ist = dt.datetime(
        2026, 6, 1, 15, 30, 0, tzinfo=dt.timezone(dt.timedelta(hours=5, minutes=30))
    )
    pipeline = PipelineDefinition(
        pipeline_id=PipelineId("pip_monthly_ledger"),
        name="Monthly Ledger Cleanup",
        description="Dataset-agnostic reusable pipeline for monthly ledger CSV drops.",
        created_at_utc=created_ist,
    )
    assert pipeline.created_at_utc == _utc(10)
    assert pipeline.schema_version == PIPELINE_DEFINITION_SCHEMA_VERSION

    roundtrip = PipelineDefinition.from_mapping(pipeline.to_canonical_dict())
    assert roundtrip == pipeline

    with pytest.raises(InvalidInputError):
        PipelineDefinition(
            pipeline_id=cast(Any, "raw_untyped_str"),
            name="Valid Name",
            created_at_utc=_utc(),
        )

    with pytest.raises(InvalidIdentifierError):
        PipelineId("bad id with spaces")

    with pytest.raises(InvalidInputError):
        PipelineDefinition(
            pipeline_id=PipelineId("pip_1"),
            name="x" * (MAX_PIPELINE_NAME_UTF8_BYTES + 1),
            created_at_utc=_utc(),
        )

    with pytest.raises(InvalidInputError):
        PipelineDefinition(
            pipeline_id=PipelineId("pip_1"),
            name="Valid Name",
            description="d" * (MAX_PIPELINE_DESCRIPTION_UTF8_BYTES + 1),
            created_at_utc=_utc(),
        )

    bad_payload = pipeline.to_canonical_dict()
    bad_payload["dataset_id"] = "ds_should_not_exist"
    with pytest.raises(InvalidInputError):
        PipelineDefinition.from_mapping(bad_payload)


def test_linear_pipeline_chains_all_six_operations_and_preserves_lineage() -> None:
    expected_input = _make_canonical_schema("Raw ID", " Amount ", "Status", "Order Date")
    steps = (
        PipelineStepDefinition(
            step_index=0,
            step_id="step_rename",
            label="Standardize header names",
            configuration=_cfg(
                "rename_columns",
                {
                    "renames": [
                        {"source": "Raw ID", "target": "record_id"},
                        {"source": " Amount ", "target": "amount"},
                        {"source": "Status", "target": "status"},
                        {"source": "Order Date", "target": "order_date"},
                    ]
                },
            ),
        ),
        PipelineStepDefinition(
            step_index=1,
            step_id="step_trim",
            configuration=_cfg(
                "trim_whitespace",
                {"columns": ["record_id", "amount", "status"], "mode": "both"},
            ),
        ),
        PipelineStepDefinition(
            step_index=2,
            step_id="step_replace",
            configuration=_cfg(
                "replace_values",
                {
                    "column": "status",
                    "replacements": [{"from": "OK", "to": "approved"}],
                },
            ),
        ),
        PipelineStepDefinition(
            step_index=3,
            step_id="step_missing",
            configuration=_cfg(
                "normalize_missing_values",
                {
                    "column": "status",
                    "exact_markers": ["N/A", "-"],
                    "normalize_empty_string": True,
                    "normalize_whitespace_only": True,
                },
            ),
        ),
        PipelineStepDefinition(
            step_index=4,
            step_id="step_cast_decimal",
            configuration=_cfg(
                "cast_column",
                {
                    "column": "amount",
                    "target_type": "Decimal",
                    "precision": 12,
                    "scale": 2,
                },
            ),
        ),
        PipelineStepDefinition(
            step_index=5,
            step_id="step_dedup",
            configuration=_cfg(
                "remove_exact_duplicates",
                {"comparison": "full_row_exact", "retention": "first_input_occurrence"},
            ),
        ),
    )

    version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_monthly_ledger"),
        version_id=PipelineVersionId("pver_0001"),
        version_number=1,
        expected_input_schema=expected_input,
        steps=steps,
        created_at_utc=_utc(),
        notes="Initial canonical cleanup sequence",
    )

    assert version.schema_version == PIPELINE_VERSION_SCHEMA_VERSION
    transitions = version.step_transitions()
    assert len(transitions) == 6
    assert transitions[0].input_schema == expected_input
    assert transitions[0].operation == TransformationOperationId.RENAME_COLUMNS

    predicted = version.predicted_output_schema()
    assert predicted.representation_version == TRANSFORMED_REPRESENTATION_VERSION
    assert [c.name for c in predicted.columns] == ["record_id", "amount", "status", "order_date"]
    assert [c.source_column_ref for c in predicted.columns] == [
        "Raw ID",
        " Amount ",
        "Status",
        "Order Date",
    ]
    amount_col = predicted.column_by_name("amount")
    assert amount_col is not None
    assert amount_col.column_type == TransformationColumnType(
        logical_type=TransformationLogicalType.DECIMAL,
        precision=12,
        scale=2,
    )

    canonical = version.to_canonical_dict()
    rehydrated = PipelineVersionDefinition.from_mapping(canonical)
    assert rehydrated == version
    assert rehydrated.definition_fingerprint() == version.definition_fingerprint()

    ref = version.to_version_ref()
    assert ref == PipelineVersionRef(
        pipeline_id=PipelineId("pip_monthly_ledger"),
        version_id=PipelineVersionId("pver_0001"),
        version_number=1,
        approved_at_utc=None,
    )


def test_sequential_schema_validation_rejects_broken_step_chains() -> None:
    expected_input = _make_canonical_schema("raw_id", "amount")

    # Step 1 references "raw_id" after Step 0 renamed it to "record_id".
    with pytest.raises(InvalidInputError):
        PipelineVersionDefinition(
            pipeline_id=PipelineId("pip_1"),
            version_id=PipelineVersionId("pver_1"),
            version_number=1,
            expected_input_schema=expected_input,
            steps=(
                PipelineStepDefinition(
                    step_index=0,
                    step_id="step_rename",
                    configuration=_cfg(
                        "rename_columns",
                        {"renames": [{"source": "raw_id", "target": "record_id"}]},
                    ),
                ),
                PipelineStepDefinition(
                    step_index=1,
                    step_id="step_trim_stale_name",
                    configuration=_cfg(
                        "trim_whitespace",
                        {"columns": ["raw_id"], "mode": "both"},
                    ),
                ),
            ),
            created_at_utc=_utc(),
        )

    # Step 1 attempts to trim an already-cast Int64 column.
    with pytest.raises(UnsupportedOperationError):
        PipelineVersionDefinition(
            pipeline_id=PipelineId("pip_1"),
            version_id=PipelineVersionId("pver_2"),
            version_number=2,
            expected_input_schema=expected_input,
            steps=(
                PipelineStepDefinition(
                    step_index=0,
                    step_id="step_cast",
                    configuration=_cfg(
                        "cast_column",
                        {"column": "amount", "target_type": "Int64"},
                    ),
                ),
                PipelineStepDefinition(
                    step_index=1,
                    step_id="step_trim_non_string",
                    configuration=_cfg(
                        "trim_whitespace",
                        {"columns": ["amount"], "mode": "both"},
                    ),
                ),
            ),
            created_at_utc=_utc(),
        )

    # Non-canonical expected_input_schema is forbidden.
    transformed_schema = TransformationSchema(
        columns=expected_input.columns,
        representation_version=TRANSFORMED_REPRESENTATION_VERSION,
    )
    with pytest.raises(InvalidInputError):
        PipelineVersionDefinition(
            pipeline_id=PipelineId("pip_1"),
            version_id=PipelineVersionId("pver_3"),
            version_number=3,
            expected_input_schema=transformed_schema,
            steps=(
                PipelineStepDefinition(
                    step_index=0,
                    step_id="step_trim",
                    configuration=_cfg("trim_whitespace", {"columns": ["raw_id"], "mode": "both"}),
                ),
            ),
            created_at_utc=_utc(),
        )


def test_linear_ordering_bounds_and_dag_key_rejection() -> None:
    expected_input = _make_canonical_schema("col_a")
    trim_cfg = _cfg("trim_whitespace", {"columns": ["col_a"], "mode": "both"})

    # Empty steps rejected.
    with pytest.raises(InvalidInputError):
        PipelineVersionDefinition(
            pipeline_id=PipelineId("pip_1"),
            version_id=PipelineVersionId("pver_1"),
            version_number=1,
            expected_input_schema=expected_input,
            steps=(),
            created_at_utc=_utc(),
        )

    # Exceeding MAX_PIPELINE_STEPS rejected.
    too_many = tuple(
        PipelineStepDefinition(step_index=i, step_id=f"step_{i}", configuration=trim_cfg)
        for i in range(MAX_PIPELINE_STEPS + 1)
    )
    with pytest.raises(InvalidInputError):
        PipelineVersionDefinition(
            pipeline_id=PipelineId("pip_1"),
            version_id=PipelineVersionId("pver_1"),
            version_number=1,
            expected_input_schema=expected_input,
            steps=too_many,
            created_at_utc=_utc(),
        )

    # Gapped or out-of-order step_index rejected.
    with pytest.raises(InvalidInputError):
        PipelineVersionDefinition(
            pipeline_id=PipelineId("pip_1"),
            version_id=PipelineVersionId("pver_1"),
            version_number=1,
            expected_input_schema=expected_input,
            steps=(
                PipelineStepDefinition(step_index=0, step_id="step_0", configuration=trim_cfg),
                PipelineStepDefinition(step_index=2, step_id="step_2", configuration=trim_cfg),
            ),
            created_at_utc=_utc(),
        )

    # Duplicate step_id rejected.
    with pytest.raises(InvalidInputError):
        PipelineVersionDefinition(
            pipeline_id=PipelineId("pip_1"),
            version_id=PipelineVersionId("pver_1"),
            version_number=1,
            expected_input_schema=expected_input,
            steps=(
                PipelineStepDefinition(step_index=0, step_id="dup_step", configuration=trim_cfg),
                PipelineStepDefinition(step_index=1, step_id="dup_step", configuration=trim_cfg),
            ),
            created_at_utc=_utc(),
        )

    # DAG / branching keys rejected by closed step mapping.
    with pytest.raises(InvalidInputError):
        PipelineStepDefinition.from_mapping(
            {
                "step_index": 0,
                "step_id": "step_0",
                "depends_on": ["step_other"],
                "configuration": {
                    "config_version": TRANSFORMATION_CONFIGURATION_VERSION,
                    "operation": "trim_whitespace",
                    "parameters": {"columns": ["col_a"], "mode": "both"},
                },
            }
        )

    # Oversized step label rejected.
    with pytest.raises(InvalidInputError):
        PipelineStepDefinition(
            step_index=0,
            step_id="step_0",
            label="L" * (MAX_STEP_LABEL_UTF8_BYTES + 1),
            configuration=trim_cfg,
        )

    # Oversized canonical version payload rejected cleanly.
    long_step = PipelineStepDefinition(
        step_index=0,
        step_id="step_0",
        configuration=_cfg(
            "replace_values",
            {
                "column": "col_a",
                "replacements": [{"from": f"k{i}_" + ("x" * 1000), "to": "y"} for i in range(100)],
            },
        ),
    )
    multi_large = tuple(
        PipelineStepDefinition(
            step_index=i,
            step_id=f"step_{i}",
            configuration=long_step.configuration,
        )
        for i in range(3)
    )
    total_len = sum(len(s.step_id) for s in multi_large)
    assert total_len > 0
    assert MAX_CANONICAL_PIPELINE_VERSION_BYTES == 262_144
    with pytest.raises(InvalidInputError):
        PipelineVersionDefinition(
            pipeline_id=PipelineId("pip_1"),
            version_id=PipelineVersionId("pver_1"),
            version_number=1,
            expected_input_schema=expected_input,
            steps=multi_large,
            created_at_utc=_utc(),
        )


def test_definition_states_invariance_and_tamper_detection() -> None:
    # Distinct from ApprovalStatus and ExecutionStatus.
    assert set(PipelineDefinitionState) == {
        PipelineDefinitionState.DRAFT,
        PipelineDefinitionState.READY_FOR_APPROVAL,
        PipelineDefinitionState.RETIRED,
    }
    assert PipelineDefinitionState.DRAFT.value not in {s.value for s in ApprovalStatus}
    assert PipelineDefinitionState.READY_FOR_APPROVAL.value not in {
        s.value for s in ExecutionStatus
    }

    assert can_transition_pipeline_definition_state(
        PipelineDefinitionState.DRAFT, PipelineDefinitionState.READY_FOR_APPROVAL
    )
    assert can_transition_pipeline_definition_state(
        PipelineDefinitionState.READY_FOR_APPROVAL, PipelineDefinitionState.DRAFT
    )
    assert not can_transition_pipeline_definition_state(
        PipelineDefinitionState.RETIRED, PipelineDefinitionState.DRAFT
    )
    with pytest.raises(StateConflictError):
        require_valid_pipeline_definition_transition(
            PipelineDefinitionState.RETIRED, PipelineDefinitionState.READY_FOR_APPROVAL
        )

    expected_input = _make_canonical_schema("col_a")
    v_draft = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_1"),
        version_id=PipelineVersionId("pver_1"),
        version_number=1,
        expected_input_schema=expected_input,
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_0",
                configuration=_cfg("trim_whitespace", {"columns": ["col_a"], "mode": "both"}),
            ),
        ),
        created_at_utc=_utc(),
    )
    v_ready = v_draft.with_state(PipelineDefinitionState.READY_FOR_APPROVAL)
    assert v_ready.state == PipelineDefinitionState.READY_FOR_APPROVAL
    assert v_ready.definition_fingerprint() == v_draft.definition_fingerprint()

    v_retired = v_ready.with_state(PipelineDefinitionState.RETIRED)
    with pytest.raises(StateConflictError):
        v_retired.with_state(PipelineDefinitionState.DRAFT)

    # Tampered definition_fingerprint rejected on deserialization.
    tampered_fp = v_draft.to_canonical_dict()
    tampered_fp["definition_fingerprint"] = "0" * 64
    with pytest.raises(InvalidInputError):
        PipelineVersionDefinition.from_mapping(tampered_fp)

    # Tampered predicted_output_schema rejected on deserialization.
    tampered_out = v_draft.to_canonical_dict()
    tampered_out["predicted_output_schema"] = _make_canonical_schema(
        "other_col"
    ).to_canonical_dict()
    with pytest.raises(InvalidInputError):
        PipelineVersionDefinition.from_mapping(tampered_out)

    # Bool version_number or non-positive version_number rejected.
    with pytest.raises(InvalidInputError):
        PipelineVersionDefinition(
            pipeline_id=PipelineId("pip_1"),
            version_id=PipelineVersionId("pver_1"),
            version_number=True,
            expected_input_schema=expected_input,
            steps=v_draft.steps,
            created_at_utc=_utc(),
        )
    with pytest.raises(InvalidInputError):
        PipelineVersionDefinition(
            pipeline_id=PipelineId("pip_1"),
            version_id=PipelineVersionId("pver_1"),
            version_number=0,
            expected_input_schema=expected_input,
            steps=v_draft.steps,
            created_at_utc=_utc(),
        )

    # Non-finite JSON values rejected.
    bad_json_payload = v_draft.to_canonical_dict()
    bad_json_payload["version_number"] = math.nan
    with pytest.raises(InvalidInputError):
        PipelineVersionDefinition.from_mapping(bad_json_payload)


def test_canonical_input_schema_compatibility_is_exact_without_auto_mapping() -> None:
    expected = _make_canonical_schema("id", "amount", "status")
    version = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_1"),
        version_id=PipelineVersionId("pver_1"),
        version_number=1,
        expected_input_schema=expected,
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_0",
                configuration=_cfg("trim_whitespace", {"columns": ["id"], "mode": "both"}),
            ),
        ),
        created_at_utc=_utc(),
    )

    exact_ok = version.validate_incoming_canonical_schema(
        _make_canonical_schema("id", "amount", "status")
    )
    assert exact_ok.is_compatible is True
    assert exact_ok.issues == ()
    assert exact_ok.expected_schema_fingerprint == exact_ok.actual_schema_fingerprint

    # Case change or whitespace difference must fail without silent auto-renaming.
    case_diff = version.validate_incoming_canonical_schema(
        _make_canonical_schema("ID", "amount", "status")
    )
    assert case_diff.is_compatible is False
    reasons = {issue.reason for issue in case_diff.issues}
    assert PipelineSchemaMismatchReason.MISSING_EXPECTED_COLUMN in reasons
    assert PipelineSchemaMismatchReason.UNEXPECTED_EXTRA_COLUMN in reasons

    # Reordered columns must fail deterministically.
    reordered = version.validate_incoming_canonical_schema(
        _make_canonical_schema("amount", "id", "status")
    )
    assert reordered.is_compatible is False
    assert {i.reason for i in reordered.issues} == {
        PipelineSchemaMismatchReason.COLUMN_ORDER_MISMATCH
    }

    # Extra or missing column detected cleanly.
    extra_col = version.validate_incoming_canonical_schema(
        _make_canonical_schema("id", "amount", "status", "notes")
    )
    assert extra_col.is_compatible is False
    assert {i.reason for i in extra_col.issues} == {
        PipelineSchemaMismatchReason.COLUMN_COUNT_MISMATCH,
        PipelineSchemaMismatchReason.UNEXPECTED_EXTRA_COLUMN,
    }

    # Non-canonical representation rejected cleanly in comparison result.
    non_canonical = TransformationSchema(
        columns=expected.columns,
        representation_version=TRANSFORMED_REPRESENTATION_VERSION,
    )
    rep_mismatch = compare_expected_canonical_schema(expected, non_canonical)
    assert rep_mismatch.is_compatible is False
    assert PipelineSchemaMismatchReason.REPRESENTATION_MISMATCH in {
        i.reason for i in rep_mismatch.issues
    }


def test_transformation_schema_from_mapping_roundtrip_and_strict_validation() -> None:
    schema = TransformationSchema(
        representation_version=TRANSFORMED_REPRESENTATION_VERSION,
        columns=(
            TransformationSchemaColumn(
                name="amount",
                position=0,
                column_type=TransformationColumnType(
                    logical_type=TransformationLogicalType.DECIMAL,
                    precision=10,
                    scale=2,
                ),
                nullable=True,
                source_column_ref="Amount",
            ),
        ),
    )
    parsed = transformation_schema_from_mapping(schema.to_canonical_dict())
    assert parsed == schema

    with pytest.raises(InvalidInputError):
        transformation_schema_from_mapping({"representation_version": "canonical_v1"})

    with pytest.raises(InvalidInputError):
        transformation_schema_from_mapping(
            {
                "representation_version": "canonical_v1",
                "columns": [
                    {
                        "name": "a",
                        "position": 0,
                        "column_type": {"logical_type": "UnknownType"},
                        "nullable": True,
                    }
                ],
            }
        )
