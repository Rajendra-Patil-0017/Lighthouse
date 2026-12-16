"""Independent, differential, adversarial, and privacy tests for Part 3.3.2 operations."""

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
from lighthouse_engine.domain.profiling import FIXED_WHITESPACE_CHARACTERS
from lighthouse_engine.domain.transformations import (
    TRANSFORMED_REPRESENTATION_VERSION,
    TransformationAuthorizationBinding,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationInputIdentity,
    TransformationLogicalType,
    TransformationSchema,
    TransformationSchemaColumn,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    InvalidInputError,
    PayloadTooLargeError,
    StateConflictError,
    UnsupportedOperationError,
)
from lighthouse_engine.infrastructure.transformations import (
    TransformationExecutionResult,
    execute_transformation,
)

_SHA_1 = "1" * 64
_SHA_2 = "2" * 64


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
        "dataset_id": DatasetId("ds_332"),
        "input_artifact_id": ArtifactId("art_332"),
        "input_artifact_sha256": _SHA_1,
        "input_representation_version": rep_version,
        "input_schema_fingerprint": schema.schema_fingerprint(),
    }
    if rep_version == CANONICAL_REPRESENTATION_VERSION:
        kwargs["source_snapshot_id"] = SnapshotId("snap_332")
        kwargs["source_materialization_id"] = MaterializationId("mat_332")
    else:
        kwargs["parent_transformation_execution_id"] = ExecutionId("exec_prev_332")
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


def test_fixture_a_rename_swap_preserves_positions_and_accounting() -> None:
    df = pl.DataFrame(
        {
            "A": pl.Series(["001"], dtype=pl.String),
            "B": pl.Series(["100.00"], dtype=pl.String),
            "C": pl.Series(["Surat"], dtype=pl.String),
        }
    )
    cols = (_col("A", 0), _col("B", 1), _col("C", 2))
    res = _run_op(
        df,
        cols,
        {
            "operation": "rename_columns",
            "parameters": {
                "renames": [{"source": "A", "target": "B"}, {"source": "B", "target": "A"}]
            },
        },
    )
    assert res.transformed_frame.columns == ["B", "A", "C"]
    assert res.transformed_frame.to_dict(as_series=False) == {
        "B": ["001"],
        "A": ["100.00"],
        "C": ["Surat"],
    }
    assert res.disposition_summary.input_row_count == 1
    assert res.disposition_summary.output_row_count == 1
    assert res.disposition_summary.removed_row_count == 0
    assert res.disposition_summary.changed_column_count == 2
    assert res.disposition_summary.changed_cell_count is None
    assert res.disposition_summary.affected_row_count is None
    assert res.lineage_contract.lineage_strategy == "identity_ordinal_preserving"
    assert [c.source_column_ref for c in res.output_schema.columns] == ["A", "B", "C"]


def test_fixture_b_rename_cycle_three_columns() -> None:
    df = pl.DataFrame(
        {
            "A": pl.Series(["vA"], dtype=pl.String),
            "B": pl.Series(["vB"], dtype=pl.String),
            "C": pl.Series(["vC"], dtype=pl.String),
            "D": pl.Series(["vD"], dtype=pl.String),
        }
    )
    cols = (_col("A", 0), _col("B", 1), _col("C", 2), _col("D", 3))
    res = _run_op(
        df,
        cols,
        {
            "operation": "rename_columns",
            "parameters": {
                "renames": [
                    {"source": "A", "target": "B"},
                    {"source": "B", "target": "C"},
                    {"source": "C", "target": "A"},
                ]
            },
        },
    )
    assert res.transformed_frame.columns == ["B", "C", "A", "D"]
    assert res.transformed_frame.row(0) == ("vA", "vB", "vC", "vD")
    assert res.disposition_summary.changed_column_count == 3


def test_fixture_c_rename_preserves_mixed_typed_columns_and_precision() -> None:
    df = pl.DataFrame(
        {
            "id": pl.Series(["007", None], dtype=pl.String),
            "qty": pl.Series([42, None], dtype=pl.Int64),
            "amt": pl.Series(["123.45", None], dtype=pl.String).cast(pl.Decimal(10, 2)),
            "ok": pl.Series([True, None], dtype=pl.Boolean),
            "day": pl.Series([dt.date(2026, 12, 16), None], dtype=pl.Date),
        }
    )
    cols = (
        _col("id", 0),
        _col("qty", 1, TransformationLogicalType.INT64),
        _col("amt", 2, TransformationLogicalType.DECIMAL, precision=10, scale=2),
        _col("ok", 3, TransformationLogicalType.BOOLEAN),
        _col("day", 4, TransformationLogicalType.DATE),
    )
    res = _run_op(
        df,
        cols,
        {
            "operation": "rename_columns",
            "parameters": {"renames": [{"source": "amt", "target": "amount_inr"}]},
        },
        rep_version=TRANSFORMED_REPRESENTATION_VERSION,
    )
    assert res.transformed_frame.columns == ["id", "qty", "amount_inr", "ok", "day"]
    assert res.transformed_frame.schema["amount_inr"] == pl.Decimal(10, 2)
    assert res.transformed_frame["amount_inr"].to_list() == [decimal.Decimal("123.45"), None]
    assert res.transformed_frame["qty"].to_list() == [42, None]
    assert res.transformed_frame["ok"].to_list() == [True, None]
    assert res.transformed_frame["day"].to_list() == [dt.date(2026, 12, 16), None]
    assert res.disposition_summary.changed_column_count == 1


def test_fixture_d_unicode_whitespace_trim_all_modes_and_exclusions() -> None:
    vals = [
        " \t\r\nSurat\u00a0",
        "\u2003New Delhi\u202f",
        "New  York",
        "\u001cCtrl\u001f",
        "\u200bZWSP\ufeff",
        "\u180eMong",
        "",
        None,
        " \u3000 ",
    ]
    df = pl.DataFrame({"city": pl.Series(vals, dtype=pl.String)})
    cols = (_col("city", 0),)

    res_lead = _run_op(
        df,
        cols,
        {"operation": "trim_whitespace", "parameters": {"columns": ["city"], "mode": "leading"}},
    )
    assert res_lead.transformed_frame["city"].to_list() == [
        "Surat\u00a0",
        "New Delhi\u202f",
        "New  York",
        "\u001cCtrl\u001f",
        "\u200bZWSP\ufeff",
        "\u180eMong",
        "",
        None,
        "",
    ]
    assert res_lead.disposition_summary.changed_cell_count == 3

    res_trail = _run_op(
        df,
        cols,
        {"operation": "trim_whitespace", "parameters": {"columns": ["city"], "mode": "trailing"}},
    )
    assert res_trail.transformed_frame["city"].to_list() == [
        " \t\r\nSurat",
        "\u2003New Delhi",
        "New  York",
        "\u001cCtrl\u001f",
        "\u200bZWSP\ufeff",
        "\u180eMong",
        "",
        None,
        "",
    ]

    res_both = _run_op(
        df,
        cols,
        {"operation": "trim_whitespace", "parameters": {"columns": ["city"], "mode": "both"}},
    )
    assert res_both.transformed_frame["city"].to_list() == [
        "Surat",
        "New Delhi",
        "New  York",
        "\u001cCtrl\u001f",
        "\u200bZWSP\ufeff",
        "\u180eMong",
        "",
        None,
        "",
    ]
    assert res_both.disposition_summary.changed_cell_count == 3
    assert res_both.disposition_summary.affected_row_count == 3


def test_fixture_e_multi_column_trim_distinct_rows_and_unselected_preservation() -> None:
    df = pl.DataFrame(
        {
            "city": pl.Series([" Surat ", " Pune", "Mumbai", None], dtype=pl.String),
            "state": pl.Series([" GJ ", "MH", "MH", ""], dtype=pl.String),
            "donor_id": pl.Series([" 001 ", "002", " 003", ""], dtype=pl.String),
        }
    )
    cols = (_col("city", 0), _col("state", 1), _col("donor_id", 2))
    res = _run_op(
        df,
        cols,
        {
            "operation": "trim_whitespace",
            "parameters": {"columns": ["city", "state"], "mode": "both"},
        },
    )
    assert res.transformed_frame["city"].to_list() == ["Surat", "Pune", "Mumbai", None]
    assert res.transformed_frame["state"].to_list() == ["GJ", "MH", "MH", ""]
    # Unselected identifier formatting remains untouched.
    assert res.transformed_frame["donor_id"].to_list() == [" 001 ", "002", " 003", ""]
    # Row 0 changed in 2 columns; row 1 changed in 1 column -> 3 cells across 2 distinct rows.
    assert res.disposition_summary.changed_cell_count == 3
    assert res.disposition_summary.affected_row_count == 2
    assert res.disposition_summary.changed_column_count == 2


def test_fixture_f_simultaneous_replacement_no_chaining() -> None:
    df = pl.DataFrame({"code": pl.Series(["A", "B", "C", "A"], dtype=pl.String)})
    cols = (_col("code", 0),)
    res = _run_op(
        df,
        cols,
        {
            "operation": "replace_values",
            "parameters": {
                "column": "code",
                "replacements": [{"from": "A", "to": "B"}, {"from": "B", "to": "C"}],
            },
        },
    )
    assert res.transformed_frame["code"].to_list() == ["B", "C", "C", "B"]
    assert res.disposition_summary.changed_cell_count == 3
    assert res.disposition_summary.affected_row_count == 3


def test_fixture_g_literal_replacement_metacharacters_unicode_and_mixed_identity() -> None:
    vals = [
        ".*+?",
        r"a\b",
        '"quoted"\n\t',
        "Cafe\u0301",
        "Caf\u00e9",
        "",
        None,
        "SAME",
        "null",
    ]
    df = pl.DataFrame({"txt": pl.Series(vals, dtype=pl.String)})
    cols = (_col("txt", 0),)
    res = _run_op(
        df,
        cols,
        {
            "operation": "replace_values",
            "parameters": {
                "column": "txt",
                "replacements": [
                    {"from": ".*+?", "to": "REGEX_LIT"},
                    {"from": r"a\b", "to": "SLASH_LIT"},
                    {"from": '"quoted"\n\t', "to": "Q_LIT"},
                    {"from": "Cafe\u0301", "to": "NFD_MATCHED"},
                    {"from": "", "to": "EMPTY_STR"},
                    {"from": "SAME", "to": "SAME"},
                ],
            },
        },
    )
    assert res.transformed_frame["txt"].to_list() == [
        "REGEX_LIT",
        "SLASH_LIT",
        "Q_LIT",
        "NFD_MATCHED",
        "Caf\u00e9",
        "EMPTY_STR",
        None,
        "SAME",
        "null",
    ]
    # "SAME"->"SAME" matched without changing value; only 5 cells actually changed.
    assert res.disposition_summary.changed_cell_count == 5
    assert res.disposition_summary.affected_row_count == 5


def test_fixture_h_and_i_missing_value_normalization_modes() -> None:
    vals = [None, "", " ", "\u00a0", "\u001c", "NA", "N/A", "NULL", "null", " N/A "]
    df = pl.DataFrame({"amount": pl.Series(vals, dtype=pl.String)})
    cols = (_col("amount", 0),)

    # Fixture H: Exact marker "N/A" only.
    res_h = _run_op(
        df,
        cols,
        {
            "operation": "normalize_missing_values",
            "parameters": {
                "column": "amount",
                "exact_markers": ["N/A"],
                "normalize_empty_string": False,
                "normalize_whitespace_only": False,
            },
        },
    )
    assert res_h.transformed_frame.columns == ["amount"]
    assert res_h.transformed_frame["amount"].to_list() == [
        None,
        "",
        " ",
        "\u00a0",
        "\u001c",
        "NA",
        None,
        "NULL",
        "null",
        " N/A ",
    ]
    assert res_h.disposition_summary.changed_cell_count == 1
    assert res_h.disposition_summary.affected_row_count == 1

    # Fixture I (1): Empty-string normalization only.
    res_empty = _run_op(
        df,
        cols,
        {
            "operation": "normalize_missing_values",
            "parameters": {
                "column": "amount",
                "exact_markers": [],
                "normalize_empty_string": True,
                "normalize_whitespace_only": False,
            },
        },
    )
    assert res_empty.transformed_frame["amount"].to_list() == [
        None,
        None,
        " ",
        "\u00a0",
        "\u001c",
        "NA",
        "N/A",
        "NULL",
        "null",
        " N/A ",
    ]
    assert res_empty.disposition_summary.changed_cell_count == 1

    # Fixture I (2): Whitespace-only normalization excludes "" and U+001C!
    res_ws = _run_op(
        df,
        cols,
        {
            "operation": "normalize_missing_values",
            "parameters": {
                "column": "amount",
                "exact_markers": [],
                "normalize_empty_string": False,
                "normalize_whitespace_only": True,
            },
        },
    )
    assert res_ws.transformed_frame["amount"].to_list() == [
        None,
        "",
        None,
        None,
        "\u001c",
        "NA",
        "N/A",
        "NULL",
        "null",
        " N/A ",
    ]
    assert res_ws.disposition_summary.changed_cell_count == 2

    # Fixture I (3): Both empty and whitespace-only enabled.
    res_both = _run_op(
        df,
        cols,
        {
            "operation": "normalize_missing_values",
            "parameters": {
                "column": "amount",
                "exact_markers": ["NULL"],
                "normalize_empty_string": True,
                "normalize_whitespace_only": True,
            },
        },
    )
    assert res_both.transformed_frame["amount"].to_list() == [
        None,
        None,
        None,
        None,
        "\u001c",
        "NA",
        "N/A",
        None,
        "null",
        " N/A ",
    ]
    assert res_both.disposition_summary.changed_cell_count == 4


def test_fixture_j_no_change_and_fixture_k_empty_and_fixture_l_failure_preservation() -> None:
    # Fixture J: Zero-match operations succeed cleanly with 0 counts.
    df = pl.DataFrame({"city": pl.Series(["Surat", None, ""], dtype=pl.String)})
    cols = (_col("city", 0),)
    for cfg in (
        {"operation": "trim_whitespace", "parameters": {"columns": ["city"]}},
        {
            "operation": "replace_values",
            "parameters": {"column": "city", "replacements": [{"from": "Absent", "to": "Other"}]},
        },
        {
            "operation": "normalize_missing_values",
            "parameters": {"column": "city", "exact_markers": ["N/A"]},
        },
    ):
        res = _run_op(df, cols, cfg)
        assert res.transformed_frame["city"].to_list() == ["Surat", None, ""]
        assert res.disposition_summary.changed_cell_count == 0
        assert res.disposition_summary.affected_row_count == 0
        assert res.disposition_summary.changed_column_count == 0

    # Fixture K: Empty valid DataFrame (0 rows).
    empty_df = pl.DataFrame(
        {"A": pl.Series([], dtype=pl.String), "B": pl.Series([], dtype=pl.String)}
    )
    empty_cols = (_col("A", 0), _col("B", 1))
    empty_ren = _run_op(
        empty_df,
        empty_cols,
        {
            "operation": "rename_columns",
            "parameters": {"renames": [{"source": "A", "target": "X"}]},
        },
    )
    assert empty_ren.transformed_frame.height == 0
    assert empty_ren.transformed_frame.columns == ["X", "B"]
    assert empty_ren.disposition_summary.changed_column_count == 1
    assert empty_ren.disposition_summary.changed_cell_count is None

    empty_norm = _run_op(
        empty_df,
        empty_cols,
        {
            "operation": "normalize_missing_values",
            "parameters": {"column": "A", "normalize_empty_string": True},
        },
    )
    assert empty_norm.transformed_frame.height == 0
    assert empty_norm.transformed_frame.schema == {"A": pl.String(), "B": pl.String()}
    assert empty_norm.disposition_summary.changed_cell_count == 0

    # Fixture L: Failure preserves caller DataFrame unchanged.
    snapshot_before = df.clone()
    with pytest.raises(UnsupportedOperationError):
        _run_op(
            df,
            cols,
            {"operation": "cast_column", "parameters": {"column": "city", "target_type": "Int64"}},
        )
    assert df.equals(snapshot_before, null_equal=True)
    assert df.columns == ["city"]


def _ref_trim(val: str | None, mode: str) -> str | None:
    if val is None:
        return None
    if mode == "leading":
        return val.lstrip(FIXED_WHITESPACE_CHARACTERS)
    if mode == "trailing":
        return val.rstrip(FIXED_WHITESPACE_CHARACTERS)
    return val.strip(FIXED_WHITESPACE_CHARACTERS)


def _ref_normalize(
    val: str | None, *, markers: set[str], norm_empty: bool, norm_ws: bool
) -> str | None:
    if val is None:
        return None
    if val in markers:
        return None
    if norm_empty and val == "":
        return None
    if norm_ws and len(val) > 0 and all(ch in FIXED_WHITESPACE_CHARACTERS for ch in val):
        return None
    return val


def test_differential_stdlib_reference_randomized_corpus() -> None:
    rng = random.Random(332)
    pool: list[str | None] = [
        None,
        "",
        " ",
        "\u00a0",
        " \u2003 ",
        "\u001c",
        "\u200b",
        "\ufeff",
        " N/A ",
        "N/A",
        "NA",
        "A",
        "B",
        "C",
        "  alpha  ",
        "\u00a0001\u202f",
        "Cafe\u0301",
    ]
    rows_c1 = [rng.choice(pool) for _ in range(150)]
    rows_c2 = [rng.choice(pool) for _ in range(150)]
    rows_keep = [rng.choice(pool) for _ in range(150)]
    df = pl.DataFrame(
        {
            "c1": pl.Series(rows_c1, dtype=pl.String),
            "c2": pl.Series(rows_c2, dtype=pl.String),
            "keep": pl.Series(rows_keep, dtype=pl.String),
        }
    )
    cols = (_col("c1", 0), _col("c2", 1), _col("keep", 2))

    # 1. Trim all modes differential check
    for mode in ("leading", "trailing", "both"):
        res = _run_op(
            df,
            cols,
            {"operation": "trim_whitespace", "parameters": {"columns": ["c1", "c2"], "mode": mode}},
        )
        exp_c1 = [_ref_trim(v, mode) for v in rows_c1]
        exp_c2 = [_ref_trim(v, mode) for v in rows_c2]
        assert res.transformed_frame["c1"].to_list() == exp_c1
        assert res.transformed_frame["c2"].to_list() == exp_c2
        assert res.transformed_frame["keep"].to_list() == rows_keep
        exp_cells = sum(a != b for a, b in zip(rows_c1, exp_c1, strict=True)) + sum(
            a != b for a, b in zip(rows_c2, exp_c2, strict=True)
        )
        exp_rows = sum(
            (a1 != b1) or (a2 != b2)
            for a1, b1, a2, b2 in zip(rows_c1, exp_c1, rows_c2, exp_c2, strict=True)
        )
        assert res.disposition_summary.changed_cell_count == exp_cells
        assert res.disposition_summary.affected_row_count == exp_rows

    # 2. Simultaneous replace differential check
    mapping = {"A": "B", "B": "C", "N/A": "NA", "": "BLANK"}
    res_rep = _run_op(
        df,
        cols,
        {
            "operation": "replace_values",
            "parameters": {
                "column": "c1",
                "replacements": [{"from": k, "to": v} for k, v in mapping.items()],
            },
        },
    )
    exp_rep = [None if v is None else mapping.get(v, v) for v in rows_c1]
    assert res_rep.transformed_frame["c1"].to_list() == exp_rep
    assert res_rep.disposition_summary.changed_cell_count == sum(
        a != b for a, b in zip(rows_c1, exp_rep, strict=True)
    )

    # 3. Missing normalization differential check
    res_miss = _run_op(
        df,
        cols,
        {
            "operation": "normalize_missing_values",
            "parameters": {
                "column": "c1",
                "exact_markers": ["N/A", "NA"],
                "normalize_empty_string": False,
                "normalize_whitespace_only": True,
            },
        },
    )
    exp_miss = [
        _ref_normalize(v, markers={"N/A", "NA"}, norm_empty=False, norm_ws=True) for v in rows_c1
    ]
    assert res_miss.transformed_frame["c1"].to_list() == exp_miss
    assert res_miss.disposition_summary.changed_cell_count == sum(
        a != b for a, b in zip(rows_c1, exp_miss, strict=True)
    )


def test_adversarial_rejection_schema_mismatches_and_preflight_bounds() -> None:
    df = pl.DataFrame(
        {"A": pl.Series(["x"], dtype=pl.String), "B": pl.Series(["y"], dtype=pl.String)}
    )
    cols = (_col("A", 0), _col("B", 1))

    # Part 3.3.3 operations rejected cleanly.
    with pytest.raises(UnsupportedOperationError):
        _run_op(
            df,
            cols,
            {"operation": "cast_column", "parameters": {"column": "A", "target_type": "Int64"}},
        )
    with pytest.raises(UnsupportedOperationError):
        _run_op(
            df,
            cols,
            {"operation": "remove_exact_duplicates", "parameters": {}},
        )

    # Column-order mismatch between DataFrame and TransformationSchema.
    df_swapped = pl.DataFrame(
        {"B": pl.Series(["y"], dtype=pl.String), "A": pl.Series(["x"], dtype=pl.String)}
    )
    with pytest.raises(DataIntegrityError):
        _run_op(
            df_swapped,
            cols,
            {"operation": "trim_whitespace", "parameters": {"columns": ["A"]}},
        )

    # Physical dtype mismatch / wrong Decimal scale / typed column under canonical_v1.
    df_int = pl.DataFrame(
        {"A": pl.Series([1], dtype=pl.Int64), "B": pl.Series(["y"], dtype=pl.String)}
    )
    with pytest.raises(DataIntegrityError):
        _run_op(
            df_int,
            cols,
            {"operation": "trim_whitespace", "parameters": {"columns": ["A"]}},
        )
    df_dec_wrong = pl.DataFrame(
        {
            "amt": pl.Series(["1.234"], dtype=pl.String).cast(pl.Decimal(10, 3)),
        }
    )
    with pytest.raises(DataIntegrityError):
        _run_op(
            df_dec_wrong,
            (_col("amt", 0, TransformationLogicalType.DECIMAL, precision=10, scale=2),),
            {
                "operation": "rename_columns",
                "parameters": {"renames": [{"source": "amt", "target": "v"}]},
            },
            rep_version=TRANSFORMED_REPRESENTATION_VERSION,
        )

    # String operations on typed Int64 / Decimal / Boolean / Date rejected cleanly.
    mixed_df = pl.DataFrame(
        {
            "i": pl.Series([1], dtype=pl.Int64),
            "d": pl.Series(["1.00"], dtype=pl.String).cast(pl.Decimal(8, 2)),
            "b": pl.Series([True], dtype=pl.Boolean),
            "dt": pl.Series([dt.date(2026, 12, 16)], dtype=pl.Date),
        }
    )
    mixed_cols = (
        _col("i", 0, TransformationLogicalType.INT64),
        _col("d", 1, TransformationLogicalType.DECIMAL, precision=8, scale=2),
        _col("b", 2, TransformationLogicalType.BOOLEAN),
        _col("dt", 3, TransformationLogicalType.DATE),
    )
    for col_name in ("i", "d", "b", "dt"):
        with pytest.raises(UnsupportedOperationError):
            _run_op(
                mixed_df,
                mixed_cols,
                {"operation": "trim_whitespace", "parameters": {"columns": [col_name]}},
                rep_version=TRANSFORMED_REPRESENTATION_VERSION,
            )

    # Stale authorization binding / stale input identity rejected.
    schema, cfg, in_id, auth = _schema_and_auth(
        cols, {"operation": "trim_whitespace", "parameters": {"columns": ["A"]}}
    )
    stale_in_id = TransformationInputIdentity(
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
            input_identity=stale_in_id,
            authorization_binding=auth,
        )

    # Replacement expansion preflight rejects oversized expansion cleanly before allocating.
    expand_df = pl.DataFrame({"A": pl.Series(["x"] * 100, dtype=pl.String)})
    with pytest.raises(PayloadTooLargeError):
        _run_op(
            expand_df,
            (_col("A", 0),),
            {
                "operation": "replace_values",
                "parameters": {"column": "A", "replacements": [{"from": "x", "to": "Z" * 200}]},
            },
            max_decoded_utf8_bytes=10_000,
        )

    # Non-DataFrame rejected.
    with pytest.raises(InvalidInputError):
        execute_transformation(
            df.lazy(),  # type: ignore[arg-type]
            input_schema=schema,
            configuration=cfg,
            input_identity=in_id,
            authorization_binding=auth,
        )

    # Literal "*" column name stays literal rather than triggering Polars wildcard expansion.
    star_df = pl.DataFrame(
        {"*": pl.Series([" a "], dtype=pl.String), "B": pl.Series([" b "], dtype=pl.String)}
    )
    star_res = _run_op(
        star_df,
        (_col("*", 0), _col("B", 1)),
        {"operation": "trim_whitespace", "parameters": {"columns": ["*"]}},
    )
    assert star_res.transformed_frame.to_dict(as_series=False) == {"*": ["a"], "B": [" b "]}


def test_mixed_type_preservation_determinism_and_privacy() -> None:
    df = pl.DataFrame(
        {
            "acct": pl.Series([" 00123 ", "00456"], dtype=pl.String),
            "amt": pl.Series(["10.50", "-5.00"], dtype=pl.String).cast(pl.Decimal(12, 2)),
            "cnt": pl.Series([10, 20], dtype=pl.Int64),
            "flag": pl.Series([True, False], dtype=pl.Boolean),
            "dt": pl.Series([dt.date(2026, 1, 1), dt.date(2026, 2, 2)], dtype=pl.Date),
        }
    )
    cols = (
        _col("acct", 0),
        _col("amt", 1, TransformationLogicalType.DECIMAL, precision=12, scale=2),
        _col("cnt", 2, TransformationLogicalType.INT64),
        _col("flag", 3, TransformationLogicalType.BOOLEAN),
        _col("dt", 4, TransformationLogicalType.DATE),
    )
    cfg_dict = {"operation": "trim_whitespace", "parameters": {"columns": ["acct"], "mode": "both"}}
    res_1 = _run_op(df, cols, cfg_dict, rep_version=TRANSFORMED_REPRESENTATION_VERSION)
    res_2 = _run_op(df, cols, cfg_dict, rep_version=TRANSFORMED_REPRESENTATION_VERSION)
    assert res_1.transformed_frame.equals(res_2.transformed_frame, null_equal=True)
    assert res_1.output_schema == res_2.output_schema
    assert res_1.disposition_summary == res_2.disposition_summary
    assert res_1.execution_identity == res_2.execution_identity
    assert res_1.lineage_contract == res_2.lineage_contract
    assert res_1.transformed_frame["acct"].to_list() == ["00123", "00456"]
    assert res_1.transformed_frame["amt"].to_list() == [
        decimal.Decimal("10.50"),
        decimal.Decimal("-5.00"),
    ]

    # Sequential separately configured step (trim -> rename) without pipelining.
    res_step2 = _run_op(
        res_1.transformed_frame,
        res_1.output_schema.columns,
        {
            "operation": "rename_columns",
            "parameters": {"renames": [{"source": "acct", "target": "account_code"}]},
        },
        rep_version=TRANSFORMED_REPRESENTATION_VERSION,
    )
    assert res_step2.transformed_frame.columns == ["account_code", "amt", "cnt", "flag", "dt"]
    assert res_step2.transformed_frame["account_code"].to_list() == ["00123", "00456"]

    # Privacy: sensitive sentinel column names / values are not leaked in public error messages.
    secret_col = "SECRET_TAX_ID_9911"
    with pytest.raises(InvalidInputError) as exc_info:
        _run_op(
            df,
            cols,
            {"operation": "trim_whitespace", "parameters": {"columns": [secret_col]}},
            rep_version=TRANSFORMED_REPRESENTATION_VERSION,
        )
    assert secret_col not in str(exc_info.value.to_public_dict())
