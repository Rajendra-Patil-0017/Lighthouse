"""Independent correctness, lineage, differential, and adversarial tests for Part 3.3.3."""

from __future__ import annotations

import datetime as dt
import decimal
import random
from typing import Any

import polars as pl
import pytest

from lighthouse_engine.domain.connectors import CANONICAL_REPRESENTATION_VERSION
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    ExecutionId,
    MaterializationId,
    SnapshotId,
)
from lighthouse_engine.domain.transformations import (
    TRANSFORMED_REPRESENTATION_VERSION,
    DuplicateSurvivorMapping,
    ExplicitDateFormat,
    TransformationAuthorizationBinding,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationFailureReason,
    TransformationInputIdentity,
    TransformationLineageContract,
    TransformationLogicalType,
    TransformationSchema,
    TransformationSchemaColumn,
    validate_boolean_literal,
    validate_date_literal,
    validate_decimal_literal,
    validate_int64_literal,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    InvalidInputError,
    PayloadTooLargeError,
    StateConflictError,
    UnsupportedOperationError,
)
from lighthouse_engine.infrastructure.transformations import (
    DuplicateLineageEvidence,
    TransformationExecutionResult,
    execute_transformation,
    verify_duplicate_lineage_evidence,
)

_SHA_1 = "1" * 64
_SHA_2 = "2" * 64
_DEC_CTX_60 = decimal.Context(prec=60)


def _col(
    name: str,
    pos: int,
    ltype: TransformationLogicalType = TransformationLogicalType.STRING,
    *,
    precision: int | None = None,
    scale: int | None = None,
) -> TransformationSchemaColumn:
    return TransformationSchemaColumn(
        name=name,
        position=pos,
        column_type=TransformationColumnType(ltype, precision=precision, scale=scale),
        nullable=True,
        source_column_ref=name,
    )


def _schema_and_auth(
    cols: tuple[TransformationSchemaColumn, ...],
    raw_cfg: dict[str, Any],
    *,
    rep_version: str = CANONICAL_REPRESENTATION_VERSION,
) -> tuple[
    TransformationSchema,
    TransformationConfiguration,
    TransformationInputIdentity,
    TransformationAuthorizationBinding,
]:
    schema = TransformationSchema(columns=cols, representation_version=rep_version)
    cfg = TransformationConfiguration.from_mapping(raw_cfg)
    kwargs: dict[str, Any] = {
        "dataset_id": DatasetId("ds_333"),
        "input_artifact_id": ArtifactId("art_333"),
        "input_artifact_sha256": _SHA_1,
        "input_representation_version": rep_version,
        "input_schema_fingerprint": schema.schema_fingerprint(),
    }
    if rep_version == CANONICAL_REPRESENTATION_VERSION:
        kwargs["source_snapshot_id"] = SnapshotId("snap_333")
        kwargs["source_materialization_id"] = MaterializationId("mat_333")
    else:
        kwargs["parent_transformation_execution_id"] = ExecutionId("exec_prev_333")
    in_id = TransformationInputIdentity(**kwargs)
    auth = TransformationAuthorizationBinding.create(
        input_identity=in_id,
        configuration=cfg,
        explicit_confirmation=True,
    )
    return schema, cfg, in_id, auth


def _run_op(
    frame: pl.DataFrame,
    cols: tuple[TransformationSchemaColumn, ...],
    raw_cfg: dict[str, Any],
    *,
    rep_version: str = CANONICAL_REPRESENTATION_VERSION,
    **bounds: int,
) -> TransformationExecutionResult:
    schema, cfg, in_id, auth = _schema_and_auth(cols, raw_cfg, rep_version=rep_version)
    return execute_transformation(
        frame,
        input_schema=schema,
        configuration=cfg,
        input_identity=in_id,
        authorization_binding=auth,
        **bounds,
    )


def test_cast_int64_boundaries_policies_and_rejections() -> None:
    raw_vals = [
        "-9223372036854775808",
        "9223372036854775807",
        "+9223372036854775807",
        "0",
        "+42",
        "-42",
        None,
    ]
    df = pl.DataFrame(
        {
            "n": pl.Series(raw_vals, dtype=pl.String),
            "keep": pl.Series([f"00{i}" for i in range(len(raw_vals))], dtype=pl.String),
        }
    )
    cols = (_col("n", 0), _col("keep", 1))
    res = _run_op(
        df,
        cols,
        {
            "operation": "cast_column",
            "parameters": {
                "column": "n",
                "target_type": "Int64",
                "allow_plus_sign": True,
                "allow_negative_zero": False,
            },
        },
    )
    assert res.output_schema.representation_version == TRANSFORMED_REPRESENTATION_VERSION
    assert res.transformed_frame.schema == {"n": pl.Int64(), "keep": pl.String()}
    assert res.transformed_frame["n"].to_list() == [
        -(2**63),
        (2**63) - 1,
        (2**63) - 1,
        0,
        42,
        -42,
        None,
    ]
    assert res.transformed_frame["keep"].to_list() == [f"00{i}" for i in range(len(raw_vals))]
    assert res.disposition_summary.changed_cell_count == 6
    assert res.disposition_summary.affected_row_count == 6
    assert res.disposition_summary.changed_column_count == 1
    assert res.lineage_contract.lineage_strategy == "identity_ordinal_preserving"

    # Negative-zero policy toggle
    df_neg0 = pl.DataFrame({"n": pl.Series(["-0", "5"], dtype=pl.String)})
    with pytest.raises(DataIntegrityError) as exc_neg0:
        _run_op(
            df_neg0,
            (_col("n", 0),),
            {
                "operation": "cast_column",
                "parameters": {
                    "column": "n",
                    "target_type": "Int64",
                    "allow_negative_zero": False,
                },
            },
        )
    assert (
        exc_neg0.value.context["reason"]
        == TransformationFailureReason.INVALID_INTEGER_REPRESENTATION.value
    )

    res_neg0_ok = _run_op(
        df_neg0,
        (_col("n", 0),),
        {
            "operation": "cast_column",
            "parameters": {"column": "n", "target_type": "Int64", "allow_negative_zero": True},
        },
    )
    assert res_neg0_ok.transformed_frame["n"].to_list() == [0, 5]

    # Plus-sign policy disallowed
    with pytest.raises(DataIntegrityError) as exc_plus:
        _run_op(
            pl.DataFrame({"n": pl.Series(["+1"], dtype=pl.String)}),
            (_col("n", 0),),
            {
                "operation": "cast_column",
                "parameters": {"column": "n", "target_type": "Int64", "allow_plus_sign": False},
            },
        )
    assert (
        exc_plus.value.context["reason"]
        == TransformationFailureReason.INVALID_INTEGER_REPRESENTATION.value
    )

    bad_cases = [
        ("-9223372036854775809", TransformationFailureReason.INTEGER_OVERFLOW),
        ("9223372036854775808", TransformationFailureReason.INTEGER_OVERFLOW),
        ("9" * 40, TransformationFailureReason.INTEGER_OVERFLOW),
        ("000123", TransformationFailureReason.LEADING_ZERO_INTEGER_PROTECTED),
        ("+001", TransformationFailureReason.LEADING_ZERO_INTEGER_PROTECTED),
        ("-001", TransformationFailureReason.LEADING_ZERO_INTEGER_PROTECTED),
        ("00", TransformationFailureReason.LEADING_ZERO_INTEGER_PROTECTED),
        (" 42", TransformationFailureReason.INVALID_INTEGER_REPRESENTATION),
        ("42\n", TransformationFailureReason.INVALID_INTEGER_REPRESENTATION),
        ("42.0", TransformationFailureReason.INVALID_INTEGER_REPRESENTATION),
        ("1e2", TransformationFailureReason.INVALID_INTEGER_REPRESENTATION),
        ("१२", TransformationFailureReason.INVALID_INTEGER_REPRESENTATION),
        ("", TransformationFailureReason.INVALID_INTEGER_REPRESENTATION),
    ]
    for bad_val, expected_reason in bad_cases:
        with pytest.raises(DataIntegrityError) as exc_bad:
            _run_op(
                pl.DataFrame({"n": pl.Series(["7", bad_val], dtype=pl.String)}),
                (_col("n", 0),),
                {"operation": "cast_column", "parameters": {"column": "n", "target_type": "Int64"}},
            )
        assert exc_bad.value.context["reason"] == expected_reason.value, bad_val
        assert exc_bad.value.context["failure_count"] == 1


def test_cast_decimal_exact_precision_scale_and_context_safety() -> None:
    # Standard (8, 2) exact values + negative zero normalization
    df_std = pl.DataFrame(
        {"amt": pl.Series(["100.00", "0.25", "-0.00", "+123.4", "100", None], dtype=pl.String)}
    )
    res_std = _run_op(
        df_std,
        (_col("amt", 0),),
        {
            "operation": "cast_column",
            "parameters": {"column": "amt", "target_type": "Decimal", "precision": 8, "scale": 2},
        },
    )
    assert res_std.transformed_frame.schema == {"amt": pl.Decimal(8, 2)}
    expected_std = [
        decimal.Decimal("100.00"),
        decimal.Decimal("0.25"),
        decimal.Decimal("0.00"),
        decimal.Decimal("123.40"),
        decimal.Decimal("100.00"),
        None,
    ]
    assert res_std.transformed_frame["amt"].to_list() == expected_std
    # Verify normalized sign of "-0.00" is non-negative zero
    assert not res_std.transformed_frame["amt"].to_list()[2].is_signed()
    assert res_std.disposition_summary.changed_cell_count == 5

    # 38-digit precision integer Decimal(38, 0) verified under prec=60 context
    max_38 = "9" * 38
    min_38 = "-" + ("9" * 38)
    df_38 = pl.DataFrame({"big": pl.Series([max_38, min_38, "0"], dtype=pl.String)})
    res_38 = _run_op(
        df_38,
        (_col("big", 0),),
        {
            "operation": "cast_column",
            "parameters": {"column": "big", "target_type": "Decimal", "precision": 38, "scale": 0},
        },
    )
    actual_38 = res_38.transformed_frame["big"].to_list()
    assert actual_38 == [
        decimal.Decimal(max_38, context=_DEC_CTX_60),
        decimal.Decimal(min_38, context=_DEC_CTX_60),
        decimal.Decimal("0", context=_DEC_CTX_60),
    ]

    # Precision == scale (38, 38) preserving all 38 fractional digits without rounding
    frac_38_pos = "0." + ("9" * 38)
    frac_38_neg = "-0." + ("1234567890" * 3 + "12345678")
    df_38_frac = pl.DataFrame({"tiny": pl.Series([frac_38_pos, frac_38_neg], dtype=pl.String)})
    res_38_frac = _run_op(
        df_38_frac,
        (_col("tiny", 0),),
        {
            "operation": "cast_column",
            "parameters": {
                "column": "tiny",
                "target_type": "Decimal",
                "precision": 38,
                "scale": 38,
            },
        },
    )
    assert res_38_frac.transformed_frame.schema == {"tiny": pl.Decimal(38, 38)}
    assert res_38_frac.transformed_frame["tiny"].to_list() == [
        decimal.Decimal(frac_38_pos, context=_DEC_CTX_60),
        decimal.Decimal(frac_38_neg, context=_DEC_CTX_60),
    ]

    # Rejections (silent scale truncation protection, precision overflow, padded IDs, bad syntax)
    bad_decimals = [
        ("100.005", 8, 2, TransformationFailureReason.DECIMAL_SCALE_EXCEEDED),
        ("100.000", 8, 2, TransformationFailureReason.DECIMAL_SCALE_EXCEEDED),
        ("1000000.00", 8, 2, TransformationFailureReason.DECIMAL_PRECISION_EXCEEDED),
        ("1.0000", 4, 4, TransformationFailureReason.DECIMAL_PRECISION_EXCEEDED),
        ("000123.00", 8, 2, TransformationFailureReason.LEADING_ZERO_INTEGER_PROTECTED),
        ("00.50", 8, 2, TransformationFailureReason.LEADING_ZERO_INTEGER_PROTECTED),
        (".5", 8, 2, TransformationFailureReason.INVALID_DECIMAL_REPRESENTATION),
        ("5.", 8, 2, TransformationFailureReason.INVALID_DECIMAL_REPRESENTATION),
        ("1e2", 8, 2, TransformationFailureReason.INVALID_DECIMAL_REPRESENTATION),
        (" 1.00", 8, 2, TransformationFailureReason.INVALID_DECIMAL_REPRESENTATION),
        ("NaN", 8, 2, TransformationFailureReason.INVALID_DECIMAL_REPRESENTATION),
        ("", 8, 2, TransformationFailureReason.INVALID_DECIMAL_REPRESENTATION),
    ]
    for bad_val, prec, sc, expected_reason in bad_decimals:
        with pytest.raises(DataIntegrityError) as exc_dec:
            _run_op(
                pl.DataFrame({"amt": pl.Series([bad_val], dtype=pl.String)}),
                (_col("amt", 0),),
                {
                    "operation": "cast_column",
                    "parameters": {
                        "column": "amt",
                        "target_type": "Decimal",
                        "precision": prec,
                        "scale": sc,
                    },
                },
            )
        assert exc_dec.value.context["reason"] == expected_reason.value, bad_val


def test_cast_boolean_tokens_case_sensitivity_and_rejections() -> None:
    df = pl.DataFrame({"flag": pl.Series(["YES", "1", "NO", "0", None], dtype=pl.String)})
    res = _run_op(
        df,
        (_col("flag", 0),),
        {
            "operation": "cast_column",
            "parameters": {
                "column": "flag",
                "target_type": "Boolean",
                "true_tokens": ["YES", "1"],
                "false_tokens": ["NO", "0"],
            },
        },
    )
    assert res.transformed_frame.schema == {"flag": pl.Boolean()}
    assert res.transformed_frame["flag"].to_list() == [True, True, False, False, None]
    assert res.disposition_summary.changed_cell_count == 4

    for bad_bool in ("yes", "Yes", " YES", "true", "", "2"):
        with pytest.raises(DataIntegrityError) as exc_b:
            _run_op(
                pl.DataFrame({"flag": pl.Series(["YES", bad_bool], dtype=pl.String)}),
                (_col("flag", 0),),
                {
                    "operation": "cast_column",
                    "parameters": {
                        "column": "flag",
                        "target_type": "Boolean",
                        "true_tokens": ["YES"],
                        "false_tokens": ["NO"],
                    },
                },
            )
        assert (
            exc_b.value.context["reason"] == TransformationFailureReason.INVALID_BOOLEAN_TOKEN.value
        )

    # Overlapping tokens rejected at configuration layer
    with pytest.raises(InvalidInputError):
        _run_op(
            df,
            (_col("flag", 0),),
            {
                "operation": "cast_column",
                "parameters": {
                    "column": "flag",
                    "target_type": "Boolean",
                    "true_tokens": ["X"],
                    "false_tokens": ["X"],
                },
            },
        )


def test_cast_date_formats_leap_years_boundaries_and_whitespace() -> None:
    # ISO YYYY-MM-DD including leap years & bounds
    df_iso = pl.DataFrame(
        {
            "d": pl.Series(
                ["0001-01-01", "2024-02-29", "2000-02-29", "9999-12-31", None], dtype=pl.String
            )
        }
    )
    res_iso = _run_op(
        df_iso,
        (_col("d", 0),),
        {
            "operation": "cast_column",
            "parameters": {
                "column": "d",
                "target_type": "Date",
                "date_format": ExplicitDateFormat.ISO_YYYY_MM_DD.value,
            },
        },
    )
    assert res_iso.transformed_frame.schema == {"d": pl.Date()}
    assert res_iso.transformed_frame["d"].to_list() == [
        dt.date(1, 1, 1),
        dt.date(2024, 2, 29),
        dt.date(2000, 2, 29),
        dt.date(9999, 12, 31),
        None,
    ]
    assert res_iso.disposition_summary.changed_cell_count == 4

    # Explicit DMY vs MDY without guessing
    ambig = pl.DataFrame({"d": pl.Series(["03/04/2026"], dtype=pl.String)})
    res_dmy = _run_op(
        ambig,
        (_col("d", 0),),
        {
            "operation": "cast_column",
            "parameters": {"column": "d", "target_type": "Date", "date_format": "DD/MM/YYYY"},
        },
    )
    res_mdy = _run_op(
        ambig,
        (_col("d", 0),),
        {
            "operation": "cast_column",
            "parameters": {"column": "d", "target_type": "Date", "date_format": "MM/DD/YYYY"},
        },
    )
    assert res_dmy.transformed_frame["d"].to_list() == [dt.date(2026, 4, 3)]
    assert res_mdy.transformed_frame["d"].to_list() == [dt.date(2026, 3, 4)]

    # Year 0000, invalid leap dates, leading/trailing whitespace, Unicode digits, Excel serial
    bad_dates = [
        ("0000-01-01", "YYYY-MM-DD"),
        ("01/01/0000", "DD/MM/YYYY"),
        ("2023-02-29", "YYYY-MM-DD"),
        ("1900-02-29", "YYYY-MM-DD"),
        ("2026-13-01", "YYYY-MM-DD"),
        (" 2026-12-16", "YYYY-MM-DD"),
        ("2026-12-16 ", "YYYY-MM-DD"),
        ("2026-12-16\n", "YYYY-MM-DD"),
        ("2026-01-01", "DD/MM/YYYY"),
        ("45000", "YYYY-MM-DD"),
        ("२०२६-०१-०१", "YYYY-MM-DD"),
    ]
    for bad_dt, fmt in bad_dates:
        with pytest.raises(DataIntegrityError) as exc_dt:
            _run_op(
                pl.DataFrame({"d": pl.Series([bad_dt], dtype=pl.String)}),
                (_col("d", 0),),
                {
                    "operation": "cast_column",
                    "parameters": {"column": "d", "target_type": "Date", "date_format": fmt},
                },
            )
        assert (
            exc_dt.value.context["reason"]
            == TransformationFailureReason.INVALID_DATE_REPRESENTATION.value
        ), bad_dt


def test_cast_null_only_empty_one_bad_row_preserving_unrelated_and_star_header() -> None:
    # Null-only column converts type cleanly with 0 cell/row changes
    df_nulls = pl.DataFrame(
        {
            "n": pl.Series([None, None, None], dtype=pl.String),
            "dec": pl.Series(["10.50", None, "2.00"], dtype=pl.String).cast(pl.Decimal(8, 2)),
        }
    )
    res_nulls = _run_op(
        df_nulls,
        (_col("n", 0), _col("dec", 1, TransformationLogicalType.DECIMAL, precision=8, scale=2)),
        {"operation": "cast_column", "parameters": {"column": "n", "target_type": "Int64"}},
        rep_version=TRANSFORMED_REPRESENTATION_VERSION,
    )
    assert res_nulls.transformed_frame.schema == {"n": pl.Int64(), "dec": pl.Decimal(8, 2)}
    assert res_nulls.transformed_frame["n"].to_list() == [None, None, None]
    assert res_nulls.disposition_summary.changed_cell_count == 0
    assert res_nulls.disposition_summary.affected_row_count == 0
    assert res_nulls.disposition_summary.changed_column_count == 1

    # Valid zero-row cast
    df_empty = pl.DataFrame({"n": pl.Series([], dtype=pl.String)})
    res_empty = _run_op(
        df_empty,
        (_col("n", 0),),
        {"operation": "cast_column", "parameters": {"column": "n", "target_type": "Boolean"}},
    )
    assert res_empty.transformed_frame.height == 0
    assert res_empty.transformed_frame.schema == {"n": pl.Boolean()}
    assert res_empty.disposition_summary.changed_cell_count == 0
    assert res_empty.disposition_summary.changed_column_count == 1

    # One invalid value among 5,000 valid values rejects all-or-nothing
    big_vals = [str(i) for i in range(5_000)]
    big_vals[4_321] = "not_an_int"
    df_big = pl.DataFrame({"n": pl.Series(big_vals, dtype=pl.String)})
    snap = df_big.clone()
    with pytest.raises(DataIntegrityError) as exc_big:
        _run_op(
            df_big,
            (_col("n", 0),),
            {"operation": "cast_column", "parameters": {"column": "n", "target_type": "Int64"}},
        )
    assert exc_big.value.context["failure_count"] == 1
    assert df_big.equals(snap, null_equal=True)

    # Literal "*" column cast leaves sibling untouched
    star_df = pl.DataFrame(
        {
            "*": pl.Series(["1", "2"], dtype=pl.String),
            "other": pl.Series(["a", "b"], dtype=pl.String),
        }
    )
    res_star = _run_op(
        star_df,
        (_col("*", 0), _col("other", 1)),
        {"operation": "cast_column", "parameters": {"column": "*", "target_type": "Int64"}},
    )
    assert res_star.transformed_frame["*"].to_list() == [1, 2]
    assert res_star.transformed_frame["other"].to_list() == ["a", "b"]


def test_dedup_exact_equality_distinctions_order_and_mixed_types() -> None:
    # Distinct variants across String nuances & null vs empty swaps
    df_str = pl.DataFrame(
        {
            "a": pl.Series(
                [
                    None,
                    "",
                    None,  # duplicate of 0
                    "001",
                    "1",
                    "10.00",
                    "10",
                    "Cafe\u0301",
                    "Caf\u00e9",
                    " alpha",
                    "alpha",
                    "Alpha",
                    "001",  # duplicate of 3
                ],
                dtype=pl.String,
            ),
            "b": pl.Series(
                [
                    "",
                    None,
                    "",  # matches 0: (None, "")
                    "x",
                    "x",
                    "x",
                    "x",
                    "u",
                    "u",
                    "w",
                    "w",
                    "w",
                    "x",  # matches 3: ("001", "x")
                ],
                dtype=pl.String,
            ),
        }
    )
    res_str = _run_op(
        df_str,
        (_col("a", 0), _col("b", 1)),
        {"operation": "remove_exact_duplicates", "parameters": {}},
    )
    assert list(res_str.transformed_frame.columns) == ["a", "b"]
    assert res_str.disposition_summary.input_row_count == 13
    assert res_str.disposition_summary.retained_row_count == 11
    assert res_str.disposition_summary.removed_row_count == 2
    assert res_str.disposition_summary.output_row_count == 11
    assert res_str.disposition_summary.quarantined_row_count == 0
    assert res_str.disposition_summary.affected_row_count == 2
    assert res_str.lineage_contract.lineage_strategy == "explicit_survivor_map"
    assert res_str.lineage_contract.retained_input_ordinals == (
        0,
        1,
        3,
        4,
        5,
        6,
        7,
        8,
        9,
        10,
        11,
    )
    assert res_str.lineage_contract.sample_or_bounded_mappings == (
        DuplicateSurvivorMapping(removed_input_ordinal=2, survivor_input_ordinal=0),
        DuplicateSurvivorMapping(removed_input_ordinal=12, survivor_input_ordinal=3),
    )

    # Mixed-type exact deduplication preserving Int64, Decimal, Boolean, Date, and no hidden cols
    df_mix = pl.DataFrame(
        {
            "id": pl.Series(["001", "001", "002", "001", "002"], dtype=pl.String),
            "amt": pl.Series(["10.00", "10.00", None, "10.00", None], dtype=pl.String).cast(
                pl.Decimal(10, 2)
            ),
            "cnt": pl.Series([5, 5, 6, 5, 6], dtype=pl.Int64),
            "flag": pl.Series([True, True, False, False, False], dtype=pl.Boolean),
            "dt": pl.Series(
                [
                    dt.date(2026, 1, 1),
                    dt.date(2026, 1, 1),
                    None,
                    dt.date(2026, 1, 1),
                    None,
                ],
                dtype=pl.Date,
            ),
        }
    )
    cols_mix = (
        _col("id", 0),
        _col("amt", 1, TransformationLogicalType.DECIMAL, precision=10, scale=2),
        _col("cnt", 2, TransformationLogicalType.INT64),
        _col("flag", 3, TransformationLogicalType.BOOLEAN),
        _col("dt", 4, TransformationLogicalType.DATE),
    )
    res_mix = _run_op(
        df_mix,
        cols_mix,
        {"operation": "remove_exact_duplicates", "parameters": {}},
        rep_version=TRANSFORMED_REPRESENTATION_VERSION,
    )
    assert res_mix.transformed_frame.columns == ["id", "amt", "cnt", "flag", "dt"]
    assert res_mix.transformed_frame.schema == df_mix.schema
    assert res_mix.disposition_summary.retained_row_count == 3
    assert res_mix.disposition_summary.removed_row_count == 2
    assert res_mix.lineage_contract.retained_input_ordinals == (0, 2, 3)
    assert res_mix.lineage_contract.sample_or_bounded_mappings == (
        DuplicateSurvivorMapping(removed_input_ordinal=1, survivor_input_ordinal=0),
        DuplicateSurvivorMapping(removed_input_ordinal=4, survivor_input_ordinal=2),
    )


def test_dedup_edge_shapes_large_sidecar_strategy_and_literal_internal_headers() -> None:
    cols = (_col("*", 0), _col("__ord", 1), _col("__c0", 2))
    # 1. All-unique with wildcard/internal headers
    df_uniq = pl.DataFrame(
        {
            "*": pl.Series(["x", "y"], dtype=pl.String),
            "__ord": pl.Series(["1", "2"], dtype=pl.String),
            "__c0": pl.Series(["k", "k"], dtype=pl.String),
        }
    )
    res_uniq = _run_op(
        df_uniq,
        cols,
        {"operation": "remove_exact_duplicates", "parameters": {}},
    )
    assert res_uniq.transformed_frame.equals(df_uniq, null_equal=True)
    assert res_uniq.disposition_summary.removed_row_count == 0
    assert res_uniq.lineage_contract.sample_or_bounded_mappings == ()

    # 2. All-identical
    df_same = pl.DataFrame({"x": pl.Series(["same"] * 5, dtype=pl.String)})
    res_same = _run_op(
        df_same,
        (_col("x", 0),),
        {"operation": "remove_exact_duplicates", "parameters": {}},
    )
    assert res_same.transformed_frame.height == 1
    assert res_same.disposition_summary.removed_row_count == 4
    assert res_same.lineage_contract.retained_input_ordinals == (0,)

    # 3. Empty (0 rows)
    df_empty = pl.DataFrame({"x": pl.Series([], dtype=pl.String)})
    res_empty = _run_op(
        df_empty,
        (_col("x", 0),),
        {"operation": "remove_exact_duplicates", "parameters": {}},
    )
    assert res_empty.transformed_frame.height == 0
    assert res_empty.disposition_summary.input_row_count == 0
    assert res_empty.disposition_summary.removed_row_count == 0

    # 4. Bounded sidecar evidence when > max_inline_lineage_rows (5,000 rows).
    rows_5k = [f"k_{i % 500}" for i in range(5_000)]
    df_5k = pl.DataFrame({"k": pl.Series(rows_5k, dtype=pl.String)})
    res_5k = _run_op(
        df_5k,
        (_col("k", 0),),
        {"operation": "remove_exact_duplicates", "parameters": {}},
    )
    assert res_5k.lineage_contract.lineage_strategy == "bounded_sidecar_artifact"
    assert res_5k.lineage_contract.sample_or_bounded_mappings == ()
    assert res_5k.lineage_contract.retained_input_ordinals is None
    assert res_5k.disposition_summary.retained_row_count == 500
    assert res_5k.disposition_summary.removed_row_count == 4_500
    assert res_5k.duplicate_lineage_evidence is not None
    assert res_5k.duplicate_lineage_evidence.is_inline is False
    assert res_5k.duplicate_lineage_evidence.removed_to_survivor.height == 4_500


def test_lineage_verifier_rejects_corrupt_or_incomplete_survivor_mappings() -> None:
    df = pl.DataFrame({"k": pl.Series(["A", "B", "A", "C", "B"], dtype=pl.String)})
    res = _run_op(
        df,
        (_col("k", 0),),
        {"operation": "remove_exact_duplicates", "parameters": {}},
    )
    ev = res.duplicate_lineage_evidence
    assert ev is not None
    contract = res.lineage_contract

    # Valid passes cleanly
    verify_duplicate_lineage_evidence(df, res.transformed_frame, contract, ev)

    # 1. Missing mapping / count mismatch
    bad_ev_missing = DuplicateLineageEvidence(
        retained_ordinals=ev.retained_ordinals,
        removed_to_survivor=ev.removed_to_survivor.head(1),
        estimated_bytes=16,
        is_inline=True,
    )
    with pytest.raises(DataIntegrityError):
        verify_duplicate_lineage_evidence(df, res.transformed_frame, contract, bad_ev_missing)

    # 2. Repeated removed ordinal (2 duplicated)
    bad_ev_dup = DuplicateLineageEvidence(
        retained_ordinals=ev.retained_ordinals,
        removed_to_survivor=pl.DataFrame(
            {"removed_input_ordinal": [2, 2], "survivor_input_ordinal": [0, 0]},
            schema={"removed_input_ordinal": pl.Int64, "survivor_input_ordinal": pl.Int64},
        ),
        estimated_bytes=32,
        is_inline=True,
    )
    with pytest.raises(DataIntegrityError):
        verify_duplicate_lineage_evidence(df, res.transformed_frame, contract, bad_ev_dup)

    # 3. Incorrect content survivor mapping (row 2="A" pointed to row 1="B")
    bad_contract_wrong = TransformationLineageContract(
        parent_artifact_id=contract.parent_artifact_id,
        parent_row_count=5,
        retained_row_count=3,
        removed_row_count=2,
        lineage_strategy="explicit_survivor_map",
        sample_or_bounded_mappings=(
            DuplicateSurvivorMapping(removed_input_ordinal=2, survivor_input_ordinal=1),
            DuplicateSurvivorMapping(removed_input_ordinal=4, survivor_input_ordinal=1),
        ),
        retained_input_ordinals=(0, 1, 3),
    )
    bad_ev_wrong = DuplicateLineageEvidence(
        retained_ordinals=ev.retained_ordinals,
        removed_to_survivor=pl.DataFrame(
            {"removed_input_ordinal": [2, 4], "survivor_input_ordinal": [1, 1]},
            schema={"removed_input_ordinal": pl.Int64, "survivor_input_ordinal": pl.Int64},
        ),
        estimated_bytes=32,
        is_inline=True,
    )
    with pytest.raises(DataIntegrityError):
        verify_duplicate_lineage_evidence(
            df, res.transformed_frame, bad_contract_wrong, bad_ev_wrong
        )

    # 4. Non-ascending retained ordinals
    bad_ev_order = DuplicateLineageEvidence(
        retained_ordinals=pl.Series("retained_input_ordinal", [1, 0, 3], dtype=pl.Int64),
        removed_to_survivor=ev.removed_to_survivor,
        estimated_bytes=32,
        is_inline=True,
    )
    with pytest.raises(DataIntegrityError):
        verify_duplicate_lineage_evidence(df, res.transformed_frame, contract, bad_ev_order)

    # 5. Multiple identical retained representatives rejected (both inline and bounded sidecar)
    df_triple = pl.DataFrame({"k": pl.Series(["A", "A", "A"], dtype=pl.String)})
    bad_ret = pl.Series("retained_input_ordinal", [0, 2], dtype=pl.Int64)
    bad_rem_df = pl.DataFrame(
        {"removed_input_ordinal": [1], "survivor_input_ordinal": [0]},
        schema={"removed_input_ordinal": pl.Int64, "survivor_input_ordinal": pl.Int64},
    )
    bad_out = df_triple.select(pl.nth(0).gather([0, 2]))
    bad_contract_inline = TransformationLineageContract(
        parent_artifact_id=contract.parent_artifact_id,
        parent_row_count=3,
        retained_row_count=2,
        removed_row_count=1,
        lineage_strategy="explicit_survivor_map",
        sample_or_bounded_mappings=(
            DuplicateSurvivorMapping(removed_input_ordinal=1, survivor_input_ordinal=0),
        ),
        retained_input_ordinals=(0, 2),
    )
    bad_ev_inline = DuplicateLineageEvidence(
        retained_ordinals=bad_ret,
        removed_to_survivor=bad_rem_df,
        estimated_bytes=24,
        is_inline=True,
    )
    with pytest.raises(DataIntegrityError):
        verify_duplicate_lineage_evidence(df_triple, bad_out, bad_contract_inline, bad_ev_inline)

    bad_contract_sidecar = TransformationLineageContract(
        parent_artifact_id=contract.parent_artifact_id,
        parent_row_count=3,
        retained_row_count=2,
        removed_row_count=1,
        lineage_strategy="bounded_sidecar_artifact",
    )
    bad_ev_sidecar = DuplicateLineageEvidence(
        retained_ordinals=bad_ret,
        removed_to_survivor=bad_rem_df,
        estimated_bytes=24,
        is_inline=False,
    )
    with pytest.raises(DataIntegrityError):
        verify_duplicate_lineage_evidence(df_triple, bad_out, bad_contract_sidecar, bad_ev_sidecar)

    # 6. Incorrect survivor mapping rejected under bounded_sidecar_artifact strategy
    bad_sidecar_map_contract = TransformationLineageContract(
        parent_artifact_id=contract.parent_artifact_id,
        parent_row_count=5,
        retained_row_count=3,
        removed_row_count=2,
        lineage_strategy="bounded_sidecar_artifact",
    )
    bad_sidecar_map_ev = DuplicateLineageEvidence(
        retained_ordinals=ev.retained_ordinals,
        removed_to_survivor=pl.DataFrame(
            {"removed_input_ordinal": [2, 4], "survivor_input_ordinal": [1, 1]},
            schema={"removed_input_ordinal": pl.Int64, "survivor_input_ordinal": pl.Int64},
        ),
        estimated_bytes=32,
        is_inline=False,
    )
    with pytest.raises(DataIntegrityError):
        verify_duplicate_lineage_evidence(
            df, res.transformed_frame, bad_sidecar_map_contract, bad_sidecar_map_ev
        )


def test_differential_stdlib_conversions_and_deduplication() -> None:
    rng = random.Random(333)

    # 1. Differential validator + conversion parity across tricky Int64/Decimal/Date strings
    int_pool = [
        None,
        "0",
        "-0",
        "+0",
        "42",
        "-9223372036854775808",
        "9223372036854775807",
        "-9223372036854775809",
        "9223372036854775808",
        "0001",
        " 42",
        "42\n",
        "1.0",
        "१",
    ]
    for raw in int_pool:
        dom_reason = validate_int64_literal(raw, allow_plus_sign=True, allow_negative_zero=False)
        df_one = pl.DataFrame({"v": pl.Series([raw], dtype=pl.String)})
        if dom_reason is None:
            res = _run_op(
                df_one,
                (_col("v", 0),),
                {"operation": "cast_column", "parameters": {"column": "v", "target_type": "Int64"}},
            )
            assert res.transformed_frame["v"].to_list() == ([None] if raw is None else [int(raw)])
        else:
            with pytest.raises(DataIntegrityError) as exc:
                _run_op(
                    df_one,
                    (_col("v", 0),),
                    {
                        "operation": "cast_column",
                        "parameters": {"column": "v", "target_type": "Int64"},
                    },
                )
            assert exc.value.context["reason"] == dom_reason.value

    dec_pool = [
        None,
        "0",
        "0.25",
        "-0.00",
        "100.00",
        "100.005",
        "100.000",
        "001.25",
        "999999.99",
        "1000000.00",
        ".5",
        "5.",
        "1e2",
    ]
    for raw in dec_pool:
        dom_reason = validate_decimal_literal(raw, precision=8, scale=2)
        df_one = pl.DataFrame({"v": pl.Series([raw], dtype=pl.String)})
        if dom_reason is None:
            res = _run_op(
                df_one,
                (_col("v", 0),),
                {
                    "operation": "cast_column",
                    "parameters": {
                        "column": "v",
                        "target_type": "Decimal",
                        "precision": 8,
                        "scale": 2,
                    },
                },
            )
            expected = (
                None
                if raw is None
                else (
                    decimal.Decimal("0.00")
                    if decimal.Decimal(raw, context=_DEC_CTX_60) == 0
                    else decimal.Decimal(raw, context=_DEC_CTX_60).quantize(
                        decimal.Decimal("0.01"), context=_DEC_CTX_60
                    )
                )
            )
            assert res.transformed_frame["v"].to_list() == [expected]
        else:
            with pytest.raises(DataIntegrityError) as exc:
                _run_op(
                    df_one,
                    (_col("v", 0),),
                    {
                        "operation": "cast_column",
                        "parameters": {
                            "column": "v",
                            "target_type": "Decimal",
                            "precision": 8,
                            "scale": 2,
                        },
                    },
                )
            assert exc.value.context["reason"] == dom_reason.value

    for raw in (None, "true", "True", "false", "1", " "):
        dom_reason = validate_boolean_literal(
            raw, true_tokens=frozenset({"true"}), false_tokens=frozenset({"false"})
        )
        df_one = pl.DataFrame({"v": pl.Series([raw], dtype=pl.String)})
        if dom_reason is None:
            res = _run_op(
                df_one,
                (_col("v", 0),),
                {
                    "operation": "cast_column",
                    "parameters": {"column": "v", "target_type": "Boolean"},
                },
            )
            assert res.transformed_frame["v"].to_list() == (
                [None] if raw is None else [raw == "true"]
            )
        else:
            with pytest.raises(DataIntegrityError):
                _run_op(
                    df_one,
                    (_col("v", 0),),
                    {
                        "operation": "cast_column",
                        "parameters": {"column": "v", "target_type": "Boolean"},
                    },
                )

    for raw in (
        None,
        "2024-02-29",
        "2023-02-29",
        "1900-02-29",
        "0000-01-01",
        " 2026-01-01",
        "2026-01-01 ",
    ):
        dom_reason = validate_date_literal(raw, date_format=ExplicitDateFormat.ISO_YYYY_MM_DD)
        df_one = pl.DataFrame({"v": pl.Series([raw], dtype=pl.String)})
        if dom_reason is None:
            res = _run_op(
                df_one,
                (_col("v", 0),),
                {
                    "operation": "cast_column",
                    "parameters": {
                        "column": "v",
                        "target_type": "Date",
                        "date_format": "YYYY-MM-DD",
                    },
                },
            )
            assert res.transformed_frame["v"].to_list() == (
                [None] if raw is None else [dt.date.fromisoformat(raw)]
            )
        else:
            with pytest.raises(DataIntegrityError):
                _run_op(
                    df_one,
                    (_col("v", 0),),
                    {
                        "operation": "cast_column",
                        "parameters": {
                            "column": "v",
                            "target_type": "Date",
                            "date_format": "YYYY-MM-DD",
                        },
                    },
                )

    # 2. Differential random mixed-type deduplication (180 rows)
    str_choices = [None, "", "001", "1", "A", "a", " A"]
    int_choices = [None, 0, 1, 2]
    bool_choices = [None, True, False]
    rows: list[tuple[str | None, int | None, bool | None]] = [
        (rng.choice(str_choices), rng.choice(int_choices), rng.choice(bool_choices))
        for _ in range(180)
    ]
    df_diff = pl.DataFrame(
        {
            "s": pl.Series([r[0] for r in rows], dtype=pl.String),
            "i": pl.Series([r[1] for r in rows], dtype=pl.Int64),
            "b": pl.Series([r[2] for r in rows], dtype=pl.Boolean),
        }
    )
    cols_diff = (
        _col("s", 0),
        _col("i", 1, TransformationLogicalType.INT64),
        _col("b", 2, TransformationLogicalType.BOOLEAN),
    )
    res_diff = _run_op(
        df_diff,
        cols_diff,
        {"operation": "remove_exact_duplicates", "parameters": {}},
        rep_version=TRANSFORMED_REPRESENTATION_VERSION,
    )
    first_seen: dict[tuple[str | None, int | None, bool | None], int] = {}
    exp_retained: list[int] = []
    exp_pairs: list[DuplicateSurvivorMapping] = []
    for idx, row in enumerate(rows):
        if row in first_seen:
            exp_pairs.append(
                DuplicateSurvivorMapping(
                    removed_input_ordinal=idx, survivor_input_ordinal=first_seen[row]
                )
            )
        else:
            first_seen[row] = idx
            exp_retained.append(idx)
    assert res_diff.lineage_contract.retained_input_ordinals == tuple(exp_retained)
    assert res_diff.lineage_contract.sample_or_bounded_mappings == tuple(exp_pairs)
    assert res_diff.transformed_frame.rows() == [rows[idx] for idx in exp_retained]


def test_resource_bounds_auth_privacy_determinism_and_unsupported_input_type() -> None:
    df = pl.DataFrame(
        {
            "n": pl.Series(["1", "2", "1"], dtype=pl.String),
            "s": pl.Series(["a", "b", "a"], dtype=pl.String),
        }
    )
    cols = (_col("n", 0), _col("s", 1))

    # Byte-budget & lineage-byte bounds reject safely via PayloadTooLargeError
    with pytest.raises(PayloadTooLargeError):
        _run_op(
            df,
            cols,
            {"operation": "cast_column", "parameters": {"column": "n", "target_type": "Int64"}},
            max_decoded_utf8_bytes=2,
        )
    with pytest.raises(PayloadTooLargeError):
        _run_op(
            df,
            cols,
            {"operation": "remove_exact_duplicates", "parameters": {}},
            max_lineage_bytes=1,
        )

    # Non-String column cast rejected cleanly via UnsupportedOperationError
    df_int = pl.DataFrame({"n": pl.Series([1, 2], dtype=pl.Int64)})
    with pytest.raises(UnsupportedOperationError):
        _run_op(
            df_int,
            (_col("n", 0, TransformationLogicalType.INT64),),
            {"operation": "cast_column", "parameters": {"column": "n", "target_type": "Int64"}},
            rep_version=TRANSFORMED_REPRESENTATION_VERSION,
        )

    # Stale identity / authorization binding rejected
    schema, cfg, in_id, auth = _schema_and_auth(
        cols, {"operation": "remove_exact_duplicates", "parameters": {}}
    )
    stale_id = TransformationInputIdentity(
        dataset_id=in_id.dataset_id,
        input_artifact_id=in_id.input_artifact_id,
        input_artifact_sha256=_SHA_2,
        input_representation_version=in_id.input_representation_version,
        input_schema_fingerprint=in_id.input_schema_fingerprint,
        source_snapshot_id=in_id.source_snapshot_id,
        source_materialization_id=in_id.source_materialization_id,
    )
    with pytest.raises(StateConflictError):
        execute_transformation(
            df,
            input_schema=schema,
            configuration=cfg,
            input_identity=stale_id,
            authorization_binding=auth,
        )

    # Deterministic repeated execution & sequential cast -> dedup composition
    r1 = _run_op(
        df,
        cols,
        {"operation": "cast_column", "parameters": {"column": "n", "target_type": "Int64"}},
    )
    r2 = _run_op(
        df,
        cols,
        {"operation": "cast_column", "parameters": {"column": "n", "target_type": "Int64"}},
    )
    assert r1.transformed_frame.equals(r2.transformed_frame, null_equal=True)
    assert r1.disposition_summary == r2.disposition_summary
    assert r1.execution_identity == r2.execution_identity

    d1 = _run_op(
        r1.transformed_frame,
        r1.output_schema.columns,
        {"operation": "remove_exact_duplicates", "parameters": {}},
        rep_version=TRANSFORMED_REPRESENTATION_VERSION,
    )
    d2 = _run_op(
        r1.transformed_frame,
        r1.output_schema.columns,
        {"operation": "remove_exact_duplicates", "parameters": {}},
        rep_version=TRANSFORMED_REPRESENTATION_VERSION,
    )
    assert d1.transformed_frame.equals(d2.transformed_frame, null_equal=True)
    assert d1.duplicate_lineage_evidence == d2.duplicate_lineage_evidence
    assert d1.disposition_summary.removed_row_count == 1

    # Sanitized error privacy: raw sentinel values and column names omitted from public error dict
    secret_col = "SECRET_SSN_COL_333"
    secret_val = "SECRET_RAW_VAL_999"
    with pytest.raises(DataIntegrityError) as exc_priv:
        _run_op(
            pl.DataFrame({secret_col: pl.Series([secret_val], dtype=pl.String)}),
            (_col(secret_col, 0),),
            {
                "operation": "cast_column",
                "parameters": {"column": secret_col, "target_type": "Int64"},
            },
        )
    pub_str = str(exc_priv.value.to_public_dict())
    assert secret_col not in pub_str
    assert secret_val not in pub_str


def test_uncovered_conversion_parity_arabic_digits_calendar_and_decimal_boundaries() -> None:
    # 1. Decimal -0, -0.0, (1, 1) boundaries, Arabic digits, and malformed dots
    for raw in ("-0", "-0.0", "0.9", "1.0", "00.00", "0.", "+.5", "123\u0660", "1.23"):
        dom_reason = validate_decimal_literal(raw, precision=1, scale=1)
        df_one = pl.DataFrame({"d": pl.Series([raw], dtype=pl.String)})
        if dom_reason is None:
            res = _run_op(
                df_one,
                (_col("d", 0),),
                {
                    "operation": "cast_column",
                    "parameters": {
                        "column": "d",
                        "target_type": "Decimal",
                        "precision": 1,
                        "scale": 1,
                    },
                },
            )
            expected = (
                decimal.Decimal("0.0")
                if decimal.Decimal(raw, context=_DEC_CTX_60) == 0
                else decimal.Decimal(raw, context=_DEC_CTX_60).quantize(
                    decimal.Decimal("0.1"), context=_DEC_CTX_60
                )
            )
            assert res.transformed_frame["d"].to_list() == [expected]
        else:
            with pytest.raises(DataIntegrityError) as exc_d:
                _run_op(
                    df_one,
                    (_col("d", 0),),
                    {
                        "operation": "cast_column",
                        "parameters": {
                            "column": "d",
                            "target_type": "Decimal",
                            "precision": 1,
                            "scale": 1,
                        },
                    },
                )
            assert exc_d.value.context["reason"] == dom_reason.value, raw

    # 2. Int64 Arabic-Indic digits rejected equivalently by validator and executor
    arabic_int = "123\u0660"
    assert (
        validate_int64_literal(arabic_int)
        == TransformationFailureReason.INVALID_INTEGER_REPRESENTATION
    )
    with pytest.raises(DataIntegrityError) as exc_ai:
        _run_op(
            pl.DataFrame({"n": pl.Series([arabic_int], dtype=pl.String)}),
            (_col("n", 0),),
            {"operation": "cast_column", "parameters": {"column": "n", "target_type": "Int64"}},
        )
    assert (
        exc_ai.value.context["reason"]
        == TransformationFailureReason.INVALID_INTEGER_REPRESENTATION.value
    )

    # 3. Date invalid calendar days across ISO, DMY, and MDY + Arabic-Indic digits
    date_checks = [
        ("2026-00-01", ExplicitDateFormat.ISO_YYYY_MM_DD),
        ("2026-01-00", ExplicitDateFormat.ISO_YYYY_MM_DD),
        ("2026-01-\u06601", ExplicitDateFormat.ISO_YYYY_MM_DD),
        ("00/01/2026", ExplicitDateFormat.DMY_SLASH),
        ("01/00/2026", ExplicitDateFormat.DMY_SLASH),
        ("31/04/2026", ExplicitDateFormat.DMY_SLASH),
        ("29/02/1900", ExplicitDateFormat.DMY_SLASH),
        ("02/29/1900", ExplicitDateFormat.MDY_SLASH),
        ("04/31/2026", ExplicitDateFormat.MDY_SLASH),
    ]
    for raw_d, fmt in date_checks:
        assert (
            validate_date_literal(raw_d, date_format=fmt)
            == TransformationFailureReason.INVALID_DATE_REPRESENTATION
        )
        with pytest.raises(DataIntegrityError) as exc_dt:
            _run_op(
                pl.DataFrame({"dt": pl.Series([raw_d], dtype=pl.String)}),
                (_col("dt", 0),),
                {
                    "operation": "cast_column",
                    "parameters": {"column": "dt", "target_type": "Date", "date_format": fmt.value},
                },
            )
        assert (
            exc_dt.value.context["reason"]
            == TransformationFailureReason.INVALID_DATE_REPRESENTATION.value
        ), raw_d
