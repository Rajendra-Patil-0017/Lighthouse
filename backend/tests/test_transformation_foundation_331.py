"""Independent correctness, feasibility, privacy, and adversarial tests for Part 3.3.1."""

from __future__ import annotations

import datetime as dt
import decimal
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from lighthouse_engine.domain.connectors import (
    CANONICAL_REPRESENTATION_VERSION,
    CanonicalSchema,
    SchemaColumn,
)
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    ExecutionId,
    MaterializationId,
    SnapshotId,
)
from lighthouse_engine.domain.profiling import FIXED_WHITESPACE_CHARACTERS
from lighthouse_engine.domain.transformations import (
    MAX_BOOLEAN_TOKENS_PER_SIDE,
    MAX_CANONICAL_TRANSFORMATION_CONFIG_BYTES,
    MAX_MISSING_MARKERS,
    MAX_RENAME_MAPPINGS,
    MAX_TRANSFORMATION_COLUMNS,
    MAX_VALUE_REPLACEMENT_MAPPINGS,
    SAFE_TRANSFORMATION_ENGINE_VERSION,
    SUPPORTED_INT64_MAX,
    SUPPORTED_INT64_MIN,
    SUPPORTED_WHITESPACE_POLICY,
    TRANSFORMATION_CONFIGURATION_VERSION,
    TRANSFORMATION_OPERATION_REGISTRY,
    TRANSFORMATION_OPERATION_REGISTRY_VERSION,
    TRANSFORMATION_RESULT_EVIDENCE_VERSION,
    TRANSFORMED_REPRESENTATION_VERSION,
    CastColumnParameters,
    CastTargetType,
    DuplicateSurvivorMapping,
    ExplicitDateFormat,
    NormalizeMissingValuesParameters,
    RenameColumnMapping,
    RenameColumnsParameters,
    ReplaceValuesParameters,
    TransformationAuthorizationBinding,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationDispositionSummary,
    TransformationExecutionIdentity,
    TransformationFailureEvidence,
    TransformationFailureReason,
    TransformationInputIdentity,
    TransformationLineageContract,
    TransformationLogicalType,
    TransformationOperationId,
    TransformationSchema,
    TransformationSchemaColumn,
    get_operation_definition,
    is_unicode_whitespace_only,
    validate_and_predict_output_schema,
    validate_boolean_literal,
    validate_date_literal,
    validate_decimal_literal,
    validate_int64_literal,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    InvalidInputError,
    StateConflictError,
    UnsupportedOperationError,
)
from lighthouse_engine.infrastructure.connectors.preview_reader import (
    read_verified_parquet_preview_page,
)
from lighthouse_engine.infrastructure.profiling import profile_canonical_structural

_SHA_A = "a" * 64
_SHA_B = "b" * 64
_SHA_C = "c" * 64


def _str_col(name: str, pos: int) -> TransformationSchemaColumn:
    return TransformationSchemaColumn(
        name=name,
        position=pos,
        column_type=TransformationColumnType(TransformationLogicalType.STRING),
        nullable=True,
        source_column_ref=name,
    )


def _canonical_schema(*names: str) -> TransformationSchema:
    return TransformationSchema(
        columns=tuple(_str_col(n, idx) for idx, n in enumerate(names)),
        representation_version=CANONICAL_REPRESENTATION_VERSION,
    )


def _input_identity(schema: TransformationSchema, **overrides: Any) -> TransformationInputIdentity:
    defaults: dict[str, Any] = {
        "dataset_id": DatasetId("ds_331_test"),
        "input_artifact_id": ArtifactId("art_331_in"),
        "input_artifact_sha256": _SHA_A,
        "input_representation_version": CANONICAL_REPRESENTATION_VERSION,
        "input_schema_fingerprint": schema.schema_fingerprint(),
        "source_snapshot_id": SnapshotId("snap_331_in"),
        "source_materialization_id": MaterializationId("mat_331_in"),
        "parent_transformation_execution_id": None,
    }
    defaults.update(overrides)
    return TransformationInputIdentity(**defaults)


def test_versioned_six_operation_registry_is_deterministic_and_closed() -> None:
    expected_ops = [
        TransformationOperationId.RENAME_COLUMNS,
        TransformationOperationId.TRIM_WHITESPACE,
        TransformationOperationId.REPLACE_VALUES,
        TransformationOperationId.NORMALIZE_MISSING_VALUES,
        TransformationOperationId.CAST_COLUMN,
        TransformationOperationId.REMOVE_EXACT_DUPLICATES,
    ]
    assert list(TRANSFORMATION_OPERATION_REGISTRY.keys()) == expected_ops
    assert len(TRANSFORMATION_OPERATION_REGISTRY) == 6
    for op_id in expected_ops:
        defn = get_operation_definition(op_id.value)
        assert defn.operation_id == op_id
        assert defn.requires_explicit_authorization is True
    with pytest.raises(UnsupportedOperationError):
        get_operation_definition("drop_columns")
    with pytest.raises(UnsupportedOperationError):
        get_operation_definition(123)


def test_fixture_a_simultaneous_rename_and_collision_validation() -> None:
    schema = TransformationSchema(
        columns=(
            TransformationSchemaColumn(
                name="A",
                position=0,
                column_type=TransformationColumnType(TransformationLogicalType.STRING),
                source_column_ref="col_A",
            ),
            TransformationSchemaColumn(
                name="B",
                position=1,
                column_type=TransformationColumnType(
                    TransformationLogicalType.DECIMAL, precision=10, scale=2
                ),
                source_column_ref="col_B",
            ),
            TransformationSchemaColumn(
                name="C",
                position=2,
                column_type=TransformationColumnType(TransformationLogicalType.INT64),
                source_column_ref="col_C",
            ),
        ),
        representation_version=TRANSFORMED_REPRESENTATION_VERSION,
    )
    swap_cfg = TransformationConfiguration.from_mapping(
        {
            "operation": "rename_columns",
            "parameters": {
                "renames": [
                    {"source": "A", "target": "B"},
                    {"source": "B", "target": "A"},
                ]
            },
        }
    )
    out_schema = validate_and_predict_output_schema(swap_cfg, schema)
    assert [
        (c.name, c.position, c.column_type.logical_type, c.source_column_ref)
        for c in out_schema.columns
    ] == [
        ("B", 0, TransformationLogicalType.STRING, "col_A"),
        ("A", 1, TransformationLogicalType.DECIMAL, "col_B"),
        ("C", 2, TransformationLogicalType.INT64, "col_C"),
    ]
    assert out_schema.representation_version == TRANSFORMED_REPRESENTATION_VERSION

    collide_cfg = TransformationConfiguration.from_mapping(
        {
            "operation": "rename_columns",
            "parameters": {"renames": [{"source": "A", "target": "C"}]},
        }
    )
    with pytest.raises(InvalidInputError):
        validate_and_predict_output_schema(collide_cfg, schema)


def test_fixture_b_unicode_whitespace_policy_and_trim_probe() -> None:
    inputs = [
        " Surat ",
        "New Delhi",
        "",
        None,
        " \t\u00a0 ",
        "\u00a0Boundary\u202f",
        "\u200bZeroWidth\ufeff",
    ]
    df = pl.DataFrame({"city": pl.Series(inputs, dtype=pl.String)})
    trimmed = df.select(pl.col("city").str.strip_chars(FIXED_WHITESPACE_CHARACTERS))[
        "city"
    ].to_list()
    assert trimmed == [
        "Surat",
        "New Delhi",
        "",
        None,
        "",
        "Boundary",
        "\u200bZeroWidth\ufeff",
    ]
    assert is_unicode_whitespace_only(" \t\u00a0\u2003\u202f") is True
    assert is_unicode_whitespace_only("\u200b") is False
    assert is_unicode_whitespace_only("") is False

    cfg = TransformationConfiguration.from_mapping(
        {
            "operation": "trim_whitespace",
            "parameters": {
                "columns": ["city"],
                "mode": "both",
                "whitespace_policy": SUPPORTED_WHITESPACE_POLICY,
            },
        }
    )
    out = validate_and_predict_output_schema(cfg, _canonical_schema("city"))
    assert out.columns[0].column_type.logical_type == TransformationLogicalType.STRING


def test_fixture_c_simultaneous_replacement_probe() -> None:
    df = pl.DataFrame({"city": pl.Series(["A", "B", "C", "A", None, ""], dtype=pl.String)})
    mapping = {"A": "B", "B": "C"}
    replaced = df.select(
        pl.col("city").replace_strict(mapping, default=pl.col("city"), return_dtype=pl.String)
    )["city"].to_list()
    assert replaced == ["B", "C", "C", "B", None, ""]


def test_fixture_d_missing_value_distinction_probe() -> None:
    vals = [None, "", " ", "NA", "N/A", "NULL", "null", " N/A "]
    df = pl.DataFrame({"amount": pl.Series(vals, dtype=pl.String)})
    cfg = TransformationConfiguration.from_mapping(
        {
            "operation": "normalize_missing_values",
            "parameters": {
                "column": "amount",
                "exact_markers": ["N/A"],
                "normalize_empty_string": False,
                "normalize_whitespace_only": False,
            },
        }
    )
    assert isinstance(cfg.parameters, NormalizeMissingValuesParameters)
    normalized = df.select(
        pl.when(pl.col("amount").is_in(list(cfg.parameters.exact_markers)))
        .then(None)
        .otherwise(pl.col("amount"))
        .alias("amount")
    )["amount"].to_list()
    assert normalized == [None, "", " ", "NA", None, "NULL", "null", " N/A "]


def test_fixture_e_int64_safety_and_leading_zero_protection() -> None:
    assert validate_int64_literal(None) is None
    assert validate_int64_literal(str(SUPPORTED_INT64_MIN)) is None
    assert validate_int64_literal(str(SUPPORTED_INT64_MAX)) is None
    assert validate_int64_literal("0") is None
    assert validate_int64_literal("+42") is None

    assert (
        validate_int64_literal("-9223372036854775809")
        == TransformationFailureReason.INTEGER_OVERFLOW
    )
    assert (
        validate_int64_literal("9223372036854775808")
        == TransformationFailureReason.INTEGER_OVERFLOW
    )
    assert validate_int64_literal("9" * 40) == TransformationFailureReason.INTEGER_OVERFLOW
    assert (
        validate_int64_literal("000123")
        == TransformationFailureReason.LEADING_ZERO_INTEGER_PROTECTED
    )
    assert (
        validate_int64_literal("+001") == TransformationFailureReason.LEADING_ZERO_INTEGER_PROTECTED
    )
    assert (
        validate_int64_literal("-001") == TransformationFailureReason.LEADING_ZERO_INTEGER_PROTECTED
    )
    assert (
        validate_int64_literal("-0") == TransformationFailureReason.INVALID_INTEGER_REPRESENTATION
    )
    assert (
        validate_int64_literal("१२") == TransformationFailureReason.INVALID_INTEGER_REPRESENTATION
    )
    assert (
        validate_int64_literal(" 42") == TransformationFailureReason.INVALID_INTEGER_REPRESENTATION
    )
    assert (
        validate_int64_literal("1e2") == TransformationFailureReason.INVALID_INTEGER_REPRESENTATION
    )

    # Confirm Polars native strict Int64 alone accepts leading zeros unless guarded.
    assert pl.Series("id", ["000123"], dtype=pl.String).cast(pl.Int64, strict=True).to_list() == [
        123
    ]


def test_fixture_f_decimal_safety_and_polars_truncation_guard() -> None:
    assert validate_decimal_literal(None, precision=8, scale=2) is None
    assert validate_decimal_literal("100.00", precision=8, scale=2) is None
    assert validate_decimal_literal("999999.99", precision=8, scale=2) is None
    assert validate_decimal_literal("100", precision=8, scale=2) is None
    assert validate_decimal_literal("-0.00", precision=8, scale=2) is None

    assert (
        validate_decimal_literal("100.005", precision=8, scale=2)
        == TransformationFailureReason.DECIMAL_SCALE_EXCEEDED
    )
    assert (
        validate_decimal_literal("100.000", precision=8, scale=2)
        == TransformationFailureReason.DECIMAL_SCALE_EXCEEDED
    )
    assert (
        validate_decimal_literal("1000000.00", precision=8, scale=2)
        == TransformationFailureReason.DECIMAL_PRECISION_EXCEEDED
    )
    assert (
        validate_decimal_literal("NaN", precision=8, scale=2)
        == TransformationFailureReason.INVALID_DECIMAL_REPRESENTATION
    )
    assert (
        validate_decimal_literal("Infinity", precision=8, scale=2)
        == TransformationFailureReason.INVALID_DECIMAL_REPRESENTATION
    )
    assert (
        validate_decimal_literal("1e2", precision=8, scale=2)
        == TransformationFailureReason.INVALID_DECIMAL_REPRESENTATION
    )
    assert (
        validate_decimal_literal(".5", precision=8, scale=2)
        == TransformationFailureReason.INVALID_DECIMAL_REPRESENTATION
    )

    # Probe confirmation: Polars 2.2.0 strict Decimal cast silently truncates 100.005 -> 100.00.
    silent = (
        pl.Series("amt", ["100.005"], dtype=pl.String)
        .cast(pl.Decimal(8, 2), strict=True)
        .to_list()[0]
    )
    assert silent == decimal.Decimal("100.00")


def test_fixture_g_boolean_explicit_token_policy() -> None:
    cfg = TransformationConfiguration.from_mapping(
        {
            "operation": "cast_column",
            "parameters": {
                "column": "flag",
                "target_type": "Boolean",
                "true_tokens": ["true", "YES"],
                "false_tokens": ["false", "NO"],
            },
        }
    )
    assert isinstance(cfg.parameters, CastColumnParameters)
    t_set = frozenset(cfg.parameters.true_tokens or ())
    f_set = frozenset(cfg.parameters.false_tokens or ())
    assert validate_boolean_literal("true", true_tokens=t_set, false_tokens=f_set) is None
    assert validate_boolean_literal("YES", true_tokens=t_set, false_tokens=f_set) is None
    assert validate_boolean_literal("NO", true_tokens=t_set, false_tokens=f_set) is None
    assert validate_boolean_literal(None, true_tokens=t_set, false_tokens=f_set) is None
    assert (
        validate_boolean_literal("TRUE", true_tokens=t_set, false_tokens=f_set)
        == TransformationFailureReason.INVALID_BOOLEAN_TOKEN
    )
    assert (
        validate_boolean_literal("1", true_tokens=t_set, false_tokens=f_set)
        == TransformationFailureReason.INVALID_BOOLEAN_TOKEN
    )

    with pytest.raises(InvalidInputError):
        CastColumnParameters(
            column="flag",
            target_type=CastTargetType.BOOLEAN,
            true_tokens=("YES",),
            false_tokens=("NO", "YES"),
        )


def test_fixture_h_explicit_date_policy_and_polars_leading_space_guard() -> None:
    assert (
        validate_date_literal("2024-02-29", date_format=ExplicitDateFormat.ISO_YYYY_MM_DD) is None
    )
    assert (
        validate_date_literal("2000-02-29", date_format=ExplicitDateFormat.ISO_YYYY_MM_DD) is None
    )
    assert (
        validate_date_literal("2023-02-29", date_format=ExplicitDateFormat.ISO_YYYY_MM_DD)
        == TransformationFailureReason.INVALID_DATE_REPRESENTATION
    )
    assert (
        validate_date_literal("1900-02-29", date_format=ExplicitDateFormat.ISO_YYYY_MM_DD)
        == TransformationFailureReason.INVALID_DATE_REPRESENTATION
    )
    assert (
        validate_date_literal("2026-12-16 extra", date_format=ExplicitDateFormat.ISO_YYYY_MM_DD)
        == TransformationFailureReason.INVALID_DATE_REPRESENTATION
    )
    assert (
        validate_date_literal(" 2026-12-16", date_format=ExplicitDateFormat.ISO_YYYY_MM_DD)
        == TransformationFailureReason.INVALID_DATE_REPRESENTATION
    )
    assert (
        validate_date_literal("45000", date_format=ExplicitDateFormat.ISO_YYYY_MM_DD)
        == TransformationFailureReason.INVALID_DATE_REPRESENTATION
    )

    # Probe confirmation: Polars strict to_date accepts leading whitespace without pre-guard.
    assert pl.Series("d", [" 2026-12-16"], dtype=pl.String).str.to_date(
        "%Y-%m-%d", strict=True, exact=True
    ).to_list()[0] == dt.date(2026, 12, 16)

    dmy_cfg = TransformationConfiguration.from_mapping(
        {
            "operation": "cast_column",
            "parameters": {"column": "dt", "target_type": "Date", "date_format": "DD/MM/YYYY"},
        }
    )
    mdy_cfg = TransformationConfiguration.from_mapping(
        {
            "operation": "cast_column",
            "parameters": {"column": "dt", "target_type": "Date", "date_format": "MM/DD/YYYY"},
        }
    )
    assert dmy_cfg.config_fingerprint() != mdy_cfg.config_fingerprint()


def test_fixture_i_exact_duplicates_and_typed_parquet_compatibility(tmp_path: Path) -> None:
    assert pl.__version__ == "2.2.0"
    rows = [
        ("001", "10.00"),
        ("001", "10.00"),
        ("1", "10.00"),
        ("001", "10"),
        (None, ""),
        (None, ""),
        ("", None),
    ]
    df = pl.DataFrame(
        {
            "id": pl.Series([r[0] for r in rows], dtype=pl.String),
            "amt": pl.Series([r[1] for r in rows], dtype=pl.String),
        }
    ).with_row_index("__ord")
    dedup = df.unique(subset=["id", "amt"], keep="first", maintain_order=True)
    assert dedup["__ord"].to_list() == [0, 2, 3, 4, 6]

    lineage = TransformationLineageContract(
        parent_artifact_id=ArtifactId("art_src_331"),
        parent_row_count=7,
        retained_row_count=5,
        removed_row_count=2,
        lineage_strategy="explicit_survivor_map",
        sample_or_bounded_mappings=(
            DuplicateSurvivorMapping(removed_input_ordinal=1, survivor_input_ordinal=0),
            DuplicateSurvivorMapping(removed_input_ordinal=5, survivor_input_ordinal=4),
        ),
    )
    assert lineage.retained_row_count + lineage.removed_row_count == 7

    # Typed Parquet round-trip and incompatibility with canonical_v1 readers.
    typed_path = tmp_path / "transformed_sample.parquet"
    typed_df = pl.DataFrame(
        {
            "id": pl.Series(["001", None], dtype=pl.String),
            "qty": pl.Series([42, None], dtype=pl.Int64),
            "amt": pl.Series(["100.00", None], dtype=pl.String).cast(pl.Decimal(8, 2), strict=True),
            "active": pl.Series([True, None], dtype=pl.Boolean),
            "day": pl.Series([dt.date(2026, 12, 16), None], dtype=pl.Date),
        }
    )
    typed_df.write_parquet(typed_path, compression="zstd")
    assert pl.read_parquet(typed_path).equals(typed_df, null_equal=True)

    with pytest.raises(DataIntegrityError):
        read_verified_parquet_preview_page(
            typed_path,
            expected_columns=["id", "qty", "amt", "active", "day"],
            expected_row_count=2,
            selected_col_indices=[0, 1, 2, 3, 4],
            offset=0,
            limit=10,
            max_cell_utf8_bytes=2048,
        )
    canon_schema = CanonicalSchema(
        columns=(SchemaColumn(name="id", position=0, source_column_ref="A"),),
        source_format="csv",
        connector_version="2.2.0",
        canonical_version=CANONICAL_REPRESENTATION_VERSION,
        has_header=True,
        header_row_index=1,
    )
    with pytest.raises(DataIntegrityError):
        profile_canonical_structural(
            typed_path,
            expected_schema=CanonicalSchema(
                columns=canon_schema.columns,
                source_format="csv",
                connector_version="2.2.0",
                canonical_version=TRANSFORMED_REPRESENTATION_VERSION,
                has_header=True,
                header_row_index=1,
            ),
            expected_row_count=2,
        )


def test_fixture_j_accounting_invariants() -> None:
    valid_dedup = TransformationDispositionSummary(
        operation=TransformationOperationId.REMOVE_EXACT_DUPLICATES,
        input_row_count=7,
        output_row_count=5,
        retained_row_count=5,
        removed_row_count=2,
        quarantined_row_count=0,
        affected_row_count=2,
    )
    assert valid_dedup.output_row_count == 5

    valid_empty = TransformationDispositionSummary(
        operation=TransformationOperationId.TRIM_WHITESPACE,
        input_row_count=0,
        output_row_count=0,
        retained_row_count=0,
        removed_row_count=0,
        quarantined_row_count=0,
        affected_row_count=0,
        changed_cell_count=0,
        changed_column_count=1,
    )
    assert valid_empty.input_row_count == 0

    fail_ev = TransformationFailureEvidence(
        operation=TransformationOperationId.CAST_COLUMN,
        failure_reason=TransformationFailureReason.DECIMAL_SCALE_EXCEEDED,
        conversion_failure_count=3,
        affected_column_name="amount",
    )
    assert fail_ev.conversion_failure_count == 3

    for kwargs in (
        {
            "operation": TransformationOperationId.REMOVE_EXACT_DUPLICATES,
            "input_row_count": 10,
            "output_row_count": 9,
            "retained_row_count": 9,
            "removed_row_count": 0,
        },
        {
            "operation": TransformationOperationId.REMOVE_EXACT_DUPLICATES,
            "input_row_count": 10,
            "output_row_count": 11,
            "retained_row_count": 11,
            "removed_row_count": -1,
        },
        {
            "operation": TransformationOperationId.TRIM_WHITESPACE,
            "input_row_count": True,
            "output_row_count": 1,
            "retained_row_count": 1,
            "removed_row_count": 0,
        },
        {
            "operation": TransformationOperationId.RENAME_COLUMNS,
            "input_row_count": 10,
            "output_row_count": 9,
            "retained_row_count": 9,
            "removed_row_count": 1,
        },
        {
            "operation": TransformationOperationId.TRIM_WHITESPACE,
            "input_row_count": 10,
            "output_row_count": 9,
            "retained_row_count": 9,
            "removed_row_count": 0,
            "quarantined_row_count": 1,
        },
        {
            "operation": TransformationOperationId.RENAME_COLUMNS,
            "input_row_count": 10,
            "output_row_count": 10,
            "retained_row_count": 10,
            "removed_row_count": 0,
            "changed_cell_count": 5,
        },
    ):
        with pytest.raises((DataIntegrityError, InvalidInputError)):
            TransformationDispositionSummary(**kwargs)  # type: ignore[arg-type]

    with pytest.raises(DataIntegrityError):
        TransformationFailureEvidence(
            operation=TransformationOperationId.CAST_COLUMN,
            failure_reason=TransformationFailureReason.INTEGER_OVERFLOW,
            conversion_failure_count=0,
        )


def test_fixture_k_identity_canonicalization_and_authorization_binding() -> None:
    schema = _canonical_schema("A", "B")
    in_id = _input_identity(schema)
    cfg_1 = TransformationConfiguration.from_mapping(
        {
            "operation": "rename_columns",
            "parameters": {
                "renames": [
                    {"source": "B", "target": "A"},
                    {"source": "A", "target": "B"},
                ]
            },
        }
    )
    cfg_2 = TransformationConfiguration.from_mapping(
        {
            "operation": "rename_columns",
            "parameters": {
                "renames": [
                    {"source": "A", "target": "B"},
                    {"source": "B", "target": "A"},
                ]
            },
        }
    )
    assert cfg_1.canonical_bytes() == cfg_2.canonical_bytes()
    assert cfg_1.config_fingerprint() == cfg_2.config_fingerprint()

    bool_1 = TransformationConfiguration.from_mapping(
        {
            "operation": "cast_column",
            "parameters": {
                "column": "A",
                "target_type": "Boolean",
                "true_tokens": ["YES", "true"],
                "false_tokens": ["NO", "false"],
            },
        }
    )
    bool_2 = TransformationConfiguration.from_mapping(
        {
            "operation": "cast_column",
            "parameters": {
                "column": "A",
                "target_type": "Boolean",
                "true_tokens": ["true", "YES"],
                "false_tokens": ["false", "NO"],
            },
        }
    )
    assert bool_1.config_fingerprint() == bool_2.config_fingerprint()

    exec_1 = TransformationExecutionIdentity.for_input_and_config(
        input_identity=in_id, configuration=cfg_1
    )
    exec_diff_ds = TransformationExecutionIdentity.for_input_and_config(
        input_identity=_input_identity(schema, dataset_id=DatasetId("ds_other")),
        configuration=cfg_1,
    )
    exec_diff_sha = TransformationExecutionIdentity.for_input_and_config(
        input_identity=_input_identity(schema, input_artifact_sha256=_SHA_B),
        configuration=cfg_1,
    )
    assert exec_1.fingerprint() != exec_diff_ds.fingerprint()
    assert exec_1.fingerprint() != exec_diff_sha.fingerprint()

    binding = TransformationAuthorizationBinding.create(
        input_identity=in_id,
        configuration=cfg_1,
        explicit_confirmation=True,
    )
    binding.assert_matches(input_identity=in_id, configuration=cfg_2)
    with pytest.raises(StateConflictError):
        binding.assert_matches(
            input_identity=_input_identity(schema, input_artifact_sha256=_SHA_B),
            configuration=cfg_1,
        )
    with pytest.raises(StateConflictError):
        binding.assert_matches(input_identity=in_id, configuration=bool_1)
    with pytest.raises(StateConflictError):
        TransformationAuthorizationBinding.create(
            input_identity=in_id, configuration=cfg_1, explicit_confirmation=False
        )


@pytest.mark.parametrize(
    "payload",
    [
        {"operation": "unknown_op", "parameters": {}},
        {"operation": "trim_whitespace", "parameters": {"columns": ["A"]}, "extra": 1},
        {"operations": [{"operation": "trim_whitespace"}], "parameters": {}},
        {"operation": "trim_whitespace", "parameters": {"columns": []}},
        {"operation": "trim_whitespace", "parameters": {"columns": ["A", "A"]}},
        {
            "operation": "rename_columns",
            "parameters": {"renames": [{"source": "A", "target": "A"}]},
        },
        {
            "operation": "rename_columns",
            "parameters": {"renames": [{"source": "A", "target": "__lh_x"}]},
        },
        {
            "operation": "replace_values",
            "parameters": {
                "column": "A",
                "replacements": [{"from": "x", "to": "y"}, {"from": "x", "to": "z"}],
            },
        },
        {
            "operation": "replace_values",
            "parameters": {"column": "A", "replacements": [{"from": "x", "to": "x"}]},
        },
        {"operation": "normalize_missing_values", "parameters": {"column": "A"}},
        {
            "operation": "normalize_missing_values",
            "parameters": {"column": "A", "exact_markers": ["NA", "NA"]},
        },
        {
            "operation": "normalize_missing_values",
            "parameters": {"column": "A", "exact_markers": [""]},
        },
        {
            "operation": "normalize_missing_values",
            "parameters": {
                "column": "A",
                "exact_markers": [" "],
                "normalize_whitespace_only": True,
            },
        },
        {"operation": "cast_column", "parameters": {"column": "A", "target_type": "Float64"}},
        {
            "operation": "cast_column",
            "parameters": {"column": "A", "target_type": "Decimal", "precision": 0, "scale": 0},
        },
        {
            "operation": "cast_column",
            "parameters": {"column": "A", "target_type": "Decimal", "precision": 39, "scale": 2},
        },
        {
            "operation": "cast_column",
            "parameters": {"column": "A", "target_type": "Decimal", "precision": 8, "scale": 9},
        },
        {
            "operation": "cast_column",
            "parameters": {"column": "A", "target_type": "Decimal", "precision": True, "scale": 2},
        },
        {
            "operation": "cast_column",
            "parameters": {"column": "A", "target_type": "Date", "date_format": "%Y-%m-%d"},
        },
        {
            "operation": "cast_column",
            "parameters": {"column": "A", "target_type": "Int64", "allow_plus_sign": "yes"},
        },
        {
            "operation": "cast_column",
            "parameters": {
                "column": "A",
                "target_type": "Boolean",
                "true_tokens": ["x"],
                "false_tokens": ["x"],
            },
        },
        {
            "operation": "cast_column",
            "parameters": {"column": "A", "target_type": "Int64", "expr": "eval('1+1')"},
        },
        {"operation": "remove_exact_duplicates", "parameters": {"comparison": "key_only"}},
        {
            "operation": "remove_exact_duplicates",
            "parameters": {"retention": "last_input_occurrence"},
        },
    ],
)
def test_adversarial_invalid_configurations_rejected(payload: dict[str, Any]) -> None:
    with pytest.raises((InvalidInputError, UnsupportedOperationError)):
        TransformationConfiguration.from_mapping(payload)


def test_adversarial_schema_identity_and_size_bounds() -> None:
    schema = _canonical_schema("Café", "amount")
    # Case mismatch & Unicode NFC/NFD mismatch must fail cleanly.
    case_cfg = TransformationConfiguration.from_mapping(
        {"operation": "trim_whitespace", "parameters": {"columns": ["café"]}}
    )
    with pytest.raises(InvalidInputError):
        validate_and_predict_output_schema(case_cfg, schema)

    nfd_cfg = TransformationConfiguration.from_mapping(
        {"operation": "trim_whitespace", "parameters": {"columns": ["Cafe\u0301"]}}
    )
    with pytest.raises(InvalidInputError):
        validate_and_predict_output_schema(nfd_cfg, schema)

    # Unsupported non-String input logical type for trim/cast/replace.
    typed_schema = TransformationSchema(
        columns=(
            TransformationSchemaColumn(
                name="qty",
                position=0,
                column_type=TransformationColumnType(TransformationLogicalType.INT64),
            ),
        ),
        representation_version=TRANSFORMED_REPRESENTATION_VERSION,
    )
    int_trim = TransformationConfiguration.from_mapping(
        {"operation": "trim_whitespace", "parameters": {"columns": ["qty"]}}
    )
    with pytest.raises(UnsupportedOperationError):
        validate_and_predict_output_schema(int_trim, typed_schema)

    # Excessive counts & UTF-8 config byte budget.
    with pytest.raises(InvalidInputError):
        ReplaceValuesParameters(
            column="amount",
            replacements=tuple(
                # type: ignore[misc]
                TransformationConfiguration.from_mapping(
                    {
                        "operation": "replace_values",
                        "parameters": {
                            "column": "amount",
                            "replacements": [
                                {"from": f"a{i}", "to": f"b{i}"}
                                for i in range(MAX_VALUE_REPLACEMENT_MAPPINGS + 1)
                            ],
                        },
                    }
                ).parameters.replacements  # pragma: no cover
            ),
        )
    with pytest.raises(InvalidInputError):
        NormalizeMissingValuesParameters(
            column="amount",
            exact_markers=tuple(f"m{i}" for i in range(MAX_MISSING_MARKERS + 1)),
        )
    with pytest.raises(InvalidInputError):
        CastColumnParameters(
            column="amount",
            target_type=CastTargetType.BOOLEAN,
            true_tokens=tuple(f"t{i}" for i in range(MAX_BOOLEAN_TOKENS_PER_SIDE + 1)),
            false_tokens=("no",),
        )
    with pytest.raises(InvalidInputError):
        RenameColumnsParameters(
            renames=tuple(
                RenameColumnMapping(source=f"s{i}", target=f"t{i}")
                for i in range(MAX_RENAME_MAPPINGS + 1)
            )
        )
    with pytest.raises(InvalidInputError):
        TransformationConfiguration.from_mapping(
            {
                "operation": "replace_values",
                "parameters": {
                    "column": "amount",
                    "replacements": [
                        {"from": "k0", "to": "x" * 200_000},
                        {"from": "k1", "to": "y" * 200_000},
                    ],
                },
            }
        )
    assert MAX_CANONICAL_TRANSFORMATION_CONFIG_BYTES == 262_144
    assert MAX_TRANSFORMATION_COLUMNS == 256

    # Representation / checksum / identity incompatibilities.
    with pytest.raises(DataIntegrityError):
        TransformationSchema(
            columns=(
                TransformationSchemaColumn(
                    name="qty",
                    position=0,
                    column_type=TransformationColumnType(TransformationLogicalType.INT64),
                ),
            ),
            representation_version=CANONICAL_REPRESENTATION_VERSION,
        )
    with pytest.raises(InvalidInputError):
        TransformationSchema(columns=(_str_col("a", 0),), representation_version="legacy_v0")
    with pytest.raises(InvalidInputError):
        _input_identity(schema, input_artifact_sha256="NOT_A_SHA")
    with pytest.raises(InvalidInputError):
        TransformationExecutionIdentity(
            dataset_id=DatasetId("ds_1"),
            input_artifact_id=ArtifactId("art_1"),
            input_artifact_sha256=_SHA_A,
            input_representation_version=CANONICAL_REPRESENTATION_VERSION,
            input_schema_fingerprint=_SHA_C,
            configuration_fingerprint=_SHA_B,
            operation_registry_version=TRANSFORMATION_OPERATION_REGISTRY_VERSION,
            engine_version=SAFE_TRANSFORMATION_ENGINE_VERSION,
            output_representation_version=CANONICAL_REPRESENTATION_VERSION,
            evidence_schema_version=TRANSFORMATION_RESULT_EVIDENCE_VERSION,
        )
    with pytest.raises(InvalidInputError):
        TransformationInputIdentity(
            dataset_id=DatasetId("ds_1"),
            input_artifact_id=ArtifactId("art_1"),
            input_artifact_sha256=_SHA_A,
            input_representation_version=TRANSFORMED_REPRESENTATION_VERSION,
            input_schema_fingerprint=_SHA_C,
            parent_transformation_execution_id=None,
        )
    assert ExecutionId("exec_331").value == "exec_331"
    assert TRANSFORMATION_CONFIGURATION_VERSION == "transformation_configuration_v1"


def test_privacy_boundaries_do_not_leak_sentinels() -> None:
    sentinel_secret = "SECRET_DONOR_PAN_9988"
    sentinel_path = r"C:\Users\Private\donors.csv"
    cfg = TransformationConfiguration.from_mapping(
        {
            "operation": "replace_values",
            "parameters": {
                "column": "note",
                "replacements": [{"from": sentinel_secret, "to": "REDACTED"}],
            },
        }
    )
    schema = _canonical_schema("note")
    with pytest.raises(InvalidInputError) as exc_info:
        validate_and_predict_output_schema(
            TransformationConfiguration.from_mapping(
                {
                    "operation": "replace_values",
                    "parameters": {
                        "column": sentinel_path,
                        "replacements": [{"from": sentinel_secret, "to": "REDACTED"}],
                    },
                }
            ),
            schema,
        )
    err_json = str(exc_info.value.to_public_dict())
    assert sentinel_secret not in err_json
    assert sentinel_path not in err_json
    # Fingerprint binds configured literals cleanly without modifying input identity.
    assert len(cfg.config_fingerprint()) == 64


def test_decimal_leading_zero_identifier_protection_and_normal_zero_acceptance() -> None:
    for protected in ("000123", "+001", "-001", "000123.00", "001.25", "00.50"):
        assert (
            validate_decimal_literal(protected, precision=18, scale=2)
            == TransformationFailureReason.LEADING_ZERO_INTEGER_PROTECTED
        )
    for normal_zero in ("0", "0.25", "0.00", "-0.00", "+0.50"):
        assert validate_decimal_literal(normal_zero, precision=18, scale=2) is None


def test_unicode_whitespace_policy_v1_exact_membership_and_exclusions() -> None:
    included_25 = (
        "\u0009",
        "\u000a",
        "\u000b",
        "\u000c",
        "\u000d",
        "\u0020",
        "\u0085",
        "\u00a0",
        "\u1680",
        *(chr(cp) for cp in range(0x2000, 0x200B)),
        "\u2028",
        "\u2029",
        "\u202f",
        "\u205f",
        "\u3000",
    )
    excluded = ("\u001c", "\u001d", "\u001e", "\u001f", "\u180e", "\u200b", "\ufeff")

    assert len(FIXED_WHITESPACE_CHARACTERS) == 25
    assert set(FIXED_WHITESPACE_CHARACTERS) == set(included_25)

    for ch in included_25:
        assert is_unicode_whitespace_only(ch) is True
        stripped = (
            pl.Series("w", [f"{ch}x{ch}"], dtype=pl.String)
            .str.strip_chars(FIXED_WHITESPACE_CHARACTERS)
            .to_list()[0]
        )
        assert stripped == "x"

    for ch in excluded:
        assert is_unicode_whitespace_only(ch) is False
        stripped = (
            pl.Series("w", [f"{ch}x{ch}"], dtype=pl.String)
            .str.strip_chars(FIXED_WHITESPACE_CHARACTERS)
            .to_list()[0]
        )
        assert stripped == f"{ch}x{ch}"

    # Python str.isspace() classifies U+001C..U+001F as whitespace unlike unicode_white_space_v1.
    for ctrl in ("\u001c", "\u001d", "\u001e", "\u001f"):
        assert ctrl.isspace() is True
        assert is_unicode_whitespace_only(ctrl) is False


def test_lineage_contract_explicit_retained_and_survivor_invariants() -> None:
    valid = TransformationLineageContract(
        parent_artifact_id=ArtifactId("art_lin_valid"),
        parent_row_count=7,
        retained_row_count=5,
        removed_row_count=2,
        lineage_strategy="explicit_survivor_map",
        sample_or_bounded_mappings=(
            DuplicateSurvivorMapping(removed_input_ordinal=1, survivor_input_ordinal=0),
            DuplicateSurvivorMapping(removed_input_ordinal=5, survivor_input_ordinal=4),
        ),
        retained_input_ordinals=(0, 2, 3, 4, 6),
    )
    assert valid.retained_input_ordinals == (0, 2, 3, 4, 6)

    # Missing mapping count for explicit_survivor_map must fail closed.
    with pytest.raises(DataIntegrityError):
        TransformationLineageContract(
            parent_artifact_id=ArtifactId("art_lin_bad1"),
            parent_row_count=7,
            retained_row_count=5,
            removed_row_count=2,
            lineage_strategy="explicit_survivor_map",
            sample_or_bounded_mappings=(
                DuplicateSurvivorMapping(removed_input_ordinal=1, survivor_input_ordinal=0),
            ),
            retained_input_ordinals=(0, 2, 3, 4, 6),
        )

    # Out-of-order retained ordinals must fail closed.
    with pytest.raises(DataIntegrityError):
        TransformationLineageContract(
            parent_artifact_id=ArtifactId("art_lin_bad2"),
            parent_row_count=7,
            retained_row_count=5,
            removed_row_count=2,
            lineage_strategy="explicit_survivor_map",
            sample_or_bounded_mappings=(
                DuplicateSurvivorMapping(removed_input_ordinal=1, survivor_input_ordinal=0),
                DuplicateSurvivorMapping(removed_input_ordinal=5, survivor_input_ordinal=4),
            ),
            retained_input_ordinals=(0, 3, 2, 4, 6),
        )

    # Survivor ordinal absent from retained_input_ordinals must fail closed.
    with pytest.raises(DataIntegrityError):
        TransformationLineageContract(
            parent_artifact_id=ArtifactId("art_lin_bad3"),
            parent_row_count=5,
            retained_row_count=3,
            removed_row_count=2,
            lineage_strategy="explicit_survivor_map",
            sample_or_bounded_mappings=(
                DuplicateSurvivorMapping(removed_input_ordinal=2, survivor_input_ordinal=1),
                DuplicateSurvivorMapping(removed_input_ordinal=4, survivor_input_ordinal=0),
            ),
            retained_input_ordinals=(0, 3, 4),
        )


def test_reproducible_polars_220_boundary_probes(tmp_path: Path) -> None:
    # Decimal precision limit (38 max, 39 rejected), negative zero Parquet sign, and 1e2/trunc.
    max_dec = pl.Series("d", ["9" * 38], dtype=pl.String).cast(pl.Decimal(38, 0), strict=True)
    assert max_dec.dtype == pl.Decimal(38, 0)
    with pytest.raises(pl.exceptions.InvalidOperationError):
        pl.Series("d", ["1"], dtype=pl.String).cast(pl.Decimal(39, 0), strict=True)

    assert pl.Series("d", ["-100.005"], dtype=pl.String).cast(
        pl.Decimal(18, 2), strict=True
    ).to_list()[0] == decimal.Decimal("-100.00")
    assert pl.Series("d", ["100.000"], dtype=pl.String).cast(
        pl.Decimal(18, 2), strict=True
    ).to_list()[0] == decimal.Decimal("100.00")
    assert pl.Series("d", ["1e2"], dtype=pl.String).cast(pl.Decimal(18, 2), strict=True).to_list()[
        0
    ] == decimal.Decimal("100.00")

    neg_zero_path = tmp_path / "neg_zero.parquet"
    pl.DataFrame(
        {"d": pl.Series(["-0.00"], dtype=pl.String).cast(pl.Decimal(18, 2), strict=True)}
    ).write_parquet(neg_zero_path, compression="zstd")
    read_neg_zero = pl.read_parquet(neg_zero_path)["d"].to_list()[0]
    assert read_neg_zero == decimal.Decimal("0.00")
    assert isinstance(read_neg_zero, decimal.Decimal) and not read_neg_zero.is_signed()

    # Unguarded Int64 accepts +001/-001/-0; Date accepts leading space & rejects trailing space.
    assert pl.Series("i", ["+001", "-001", "-0"], dtype=pl.String).cast(
        pl.Int64, strict=True
    ).to_list() == [1, -1, 0]
    with pytest.raises(pl.exceptions.InvalidOperationError):
        pl.Series("dt", ["03/04/2026 "], dtype=pl.String).str.to_date(
            "%d/%m/%Y", strict=True, exact=True
        )

    # Replacement treats regex metacharacters literally without chaining.
    rep_df = pl.DataFrame({"c": pl.Series([".*+?", "A", "B"], dtype=pl.String)})
    assert rep_df.select(
        pl.col("c").replace_strict(
            {".*+?": "LIT", "A": "B", "B": "C"}, default=pl.col("c"), return_dtype=pl.String
        )
    )["c"].to_list() == ["LIT", "B", "C"]

    # Expression alias guard: when().then(None) without alias emits column named "literal".
    expr_df = pl.DataFrame({"amount": pl.Series(["N/A", "10"], dtype=pl.String)})
    unaliased = expr_df.select(
        pl.when(pl.col("amount") == "N/A").then(None).otherwise(pl.col("amount"))
    )
    assert unaliased.columns == ["literal"]
    aliased = expr_df.select(
        pl.when(pl.col("amount") == "N/A").then(None).otherwise(pl.col("amount")).alias("amount")
    )
    assert aliased.columns == ["amount"]

    # Multi-batch scanned Parquet exact duplicate distinction including NFC vs NFD Unicode.
    b1 = tmp_path / "b1.parquet"
    b2 = tmp_path / "b2.parquet"
    pl.DataFrame({"id": ["001", "Cafe\u0301"], "amt": ["10.00", "1"]}).write_parquet(b1)
    pl.DataFrame({"id": ["001", "Caf\u00e9"], "amt": ["10.00", "1"]}).write_parquet(b2)
    scanned = pl.scan_parquet([str(b1), str(b2)]).with_row_index("__ord").collect()
    assert scanned.unique(subset=["id", "amt"], keep="first", maintain_order=True)[
        "__ord"
    ].to_list() == [0, 1, 3]
