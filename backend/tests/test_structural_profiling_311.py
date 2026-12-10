"""Focused tests for Part 3.1.1 structural profiling and completeness metrics."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import polars as pl
import pytest

from lighthouse_engine.config import StructuralProfilingPolicy
from lighthouse_engine.domain.connectors import CanonicalSchema, SchemaColumn
from lighthouse_engine.domain.profiling import (
    PROFILING_CONFIG_VERSION,
    PROFILING_PROFILE_VERSION,
    StructuralProfilingConfiguration,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    InvalidInputError,
    ProfilingResourceLimitError,
)
from lighthouse_engine.infrastructure.profiling import profile_canonical_structural


def _schema(names: tuple[str, ...]) -> CanonicalSchema:
    return CanonicalSchema(
        columns=tuple(
            SchemaColumn(
                name=name,
                position=ordinal,
                source_column_ref=f"column_{ordinal + 1}",
            )
            for ordinal, name in enumerate(names)
        ),
        source_format="csv",
        connector_version="2.2.0",
        canonical_version="canonical_v1",
        has_header=True,
        header_row_index=1,
        nullability_policy="all_nullable_string",
    )


def _write_parquet(
    tmp_path: Path,
    *,
    name: str,
    data: dict[str, list[str | None]],
    row_group_size: int | None = None,
) -> Path:
    path = tmp_path / name
    frame = pl.DataFrame(
        data,
        schema={column: pl.String() for column in data},
        strict=True,
    )
    kwargs = {"compression": "zstd"}
    if row_group_size is not None:
        kwargs["row_group_size"] = row_group_size
    frame.write_parquet(path, **kwargs)
    return path


def test_required_synthetic_reference_fixture_exact_counts(tmp_path: Path) -> None:
    path = _write_parquet(
        tmp_path,
        name="reference.parquet",
        data={
            "transaction_id": ["001", "002", "003", "004", "005", "006"],
            "amount": ["100.00", None, "N/A", "", "0", " NULL "],
            "city": ["Surat", "", "   ", None, "Vadodara", "Rajkot"],
        },
        row_group_size=2,
    )
    before = hashlib.sha256(path.read_bytes()).hexdigest()

    result = profile_canonical_structural(
        path,
        expected_schema=_schema(("transaction_id", "amount", "city")),
        expected_row_count=6,
    )

    assert result.profile_schema_version == PROFILING_PROFILE_VERSION
    assert result.dataset.total_rows == 6
    assert result.dataset.total_columns == 3
    assert result.dataset.total_cells == 18
    assert result.dataset.total_null_count == 2
    assert result.dataset.total_empty_string_count == 2
    assert result.dataset.total_whitespace_only_count == 1
    assert result.dataset.total_non_blank_count == 13
    assert result.dataset.total_potential_missing_marker_count == 2
    assert result.dataset.non_null_ratio == 16 / 18
    assert result.dataset.structural_completeness_ratio == 13 / 18
    assert result.dataset.potential_missing_marker_ratio == 2 / 18

    tx, amount, city = result.columns
    assert (tx.null_count, tx.empty_string_count, tx.whitespace_only_count, tx.non_blank_count) == (
        0,
        0,
        0,
        6,
    )
    assert tx.potential_missing_marker_count == 0
    assert (
        amount.null_count,
        amount.empty_string_count,
        amount.whitespace_only_count,
        amount.non_blank_count,
        amount.potential_missing_marker_count,
    ) == (1, 1, 0, 4, 2)
    assert (
        city.null_count,
        city.empty_string_count,
        city.whitespace_only_count,
        city.non_blank_count,
        city.potential_missing_marker_count,
    ) == (1, 1, 1, 3, 0)

    serialized = json.dumps(
        result.to_canonical_dict(),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    )
    for sensitive in ("001", "100.00", "Surat", "Alice", "alice@example.com"):
        assert sensitive not in serialized
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before


def test_complete_classification_whitespace_markers_and_unicode(tmp_path: Path) -> None:
    path = _write_parquet(
        tmp_path,
        name="classification.parquet",
        data={
            "values": [
                None,
                "",
                " ",
                "\t",
                "\n",
                "\u00a0",
                "\u2003",
                "\u200b",
                "\ufeff",
                "0",
                "FALSE",
                "00123",
                "NA",
                " n/a ",
                "BANANA",
                "NULLABLE",
            ]
        },
    )
    result = profile_canonical_structural(
        path,
        expected_schema=_schema(("values",)),
        expected_row_count=16,
    )
    profile = result.columns[0]
    assert profile.null_count == 1
    assert profile.empty_string_count == 1
    assert profile.whitespace_only_count == 5
    assert profile.non_blank_count == 9
    assert profile.potential_missing_marker_count == 2
    assert (
        profile.null_count
        + profile.empty_string_count
        + profile.whitespace_only_count
        + profile.non_blank_count
        == 16
    )

    marker_config = StructuralProfilingConfiguration(
        config_version=PROFILING_CONFIG_VERSION,
        coverage_mode="full",
        whitespace_policy="unicode_white_space_v1",
        potential_missing_markers=("NULL", "N/A"),
    )
    marker_result = profile_canonical_structural(
        path,
        expected_schema=_schema(("values",)),
        expected_row_count=16,
        configuration=marker_config,
    )
    assert marker_result.columns[0].potential_missing_marker_count == 1


def test_zero_row_schema_valid_dataset(tmp_path: Path) -> None:
    path = tmp_path / "zero.parquet"
    pl.DataFrame(
        {"a": []},
        schema={"a": pl.String()},
        strict=True,
    ).write_parquet(path)

    result = profile_canonical_structural(
        path,
        expected_schema=_schema(("a",)),
        expected_row_count=0,
    )
    assert result.dataset.total_rows == 0
    assert result.dataset.total_columns == 1
    assert result.dataset.total_cells == 0
    assert result.dataset.non_null_ratio is None
    assert result.dataset.structural_completeness_ratio is None
    assert result.dataset.potential_missing_marker_ratio is None
    assert result.columns[0].non_null_ratio is None


def test_independent_reference_oracle_and_full_row_groups(tmp_path: Path) -> None:
    rows = 1_001
    data = {
        "odd_name [literal]": [
            None if i == 0 else ("NA" if i == rows - 1 else str(i)) for i in range(rows)
        ],
        "unicode": [
            "\u2003" if i == rows // 2 else ("Surat" if i != rows - 1 else "") for i in range(rows)
        ],
    }
    path = _write_parquet(
        tmp_path,
        name="row_groups.parquet",
        data=data,
        row_group_size=127,
    )
    result = profile_canonical_structural(
        path,
        expected_schema=_schema(("odd_name [literal]", "unicode")),
        expected_row_count=rows,
    )
    assert result.coverage.actual_rows_examined == rows
    assert result.coverage.full_dataset_coverage is True

    for ordinal, column_name in enumerate(("odd_name [literal]", "unicode")):
        profile = result.columns[ordinal]
        oracle_null = sum(value is None for value in data[column_name])
        oracle_empty = sum(value == "" for value in data[column_name] if value is not None)
        oracle_whitespace = sum(
            value is not None and value != "" and all(ch.isspace() for ch in value)
            for value in data[column_name]
        )
        oracle_non_blank = sum(
            value is not None and value != "" and not all(ch.isspace() for ch in value)
            for value in data[column_name]
        )
        oracle_markers = sum(
            value is not None
            and value != ""
            and not all(ch.isspace() for ch in value)
            and value.strip().upper() in {"NA", "N/A", "NULL", "NONE", "NAN"}
            for value in data[column_name]
        )
        assert profile.null_count == oracle_null
        assert profile.empty_string_count == oracle_empty
        assert profile.whitespace_only_count == oracle_whitespace
        assert profile.non_blank_count == oracle_non_blank
        assert profile.potential_missing_marker_count == oracle_markers


def test_schema_row_count_resource_and_corrupt_input_rejections(tmp_path: Path) -> None:
    path = _write_parquet(
        tmp_path,
        name="metrics.parquet",
        data={"a": ["1", None, ""]},
    )

    with pytest.raises(DataIntegrityError):
        profile_canonical_structural(
            path,
            expected_schema=_schema(("different",)),
            expected_row_count=3,
        )
    with pytest.raises(DataIntegrityError):
        profile_canonical_structural(
            path,
            expected_schema=_schema(("a",)),
            expected_row_count=2,
        )
    with pytest.raises(ProfilingResourceLimitError):
        profile_canonical_structural(
            path,
            expected_schema=_schema(("a",)),
            expected_row_count=3,
            policy=StructuralProfilingPolicy(max_rows=2),
        )

    corrupt = tmp_path / "corrupt.parquet"
    corrupt.write_bytes(b"not parquet")
    with pytest.raises(DataIntegrityError):
        profile_canonical_structural(
            corrupt,
            expected_schema=_schema(("a",)),
            expected_row_count=None,
        )


def test_resource_limit_matrix(tmp_path: Path) -> None:
    path = _write_parquet(
        tmp_path,
        name="resource_matrix.parquet",
        data={
            "a": ["1", "2", "3"],
            "b": ["4", "5", "6"],
            "c": ["7", "8", "9"],
        },
    )
    with pytest.raises(ProfilingResourceLimitError):
        profile_canonical_structural(
            path,
            expected_schema=_schema(("a", "b", "c")),
            expected_row_count=3,
            policy=StructuralProfilingPolicy(max_rows=2),
        )
    with pytest.raises(ProfilingResourceLimitError):
        profile_canonical_structural(
            path,
            expected_schema=_schema(("a", "b", "c")),
            expected_row_count=3,
            policy=StructuralProfilingPolicy(max_columns=2),
        )
    with pytest.raises(ProfilingResourceLimitError):
        profile_canonical_structural(
            path,
            expected_schema=_schema(("a", "b", "c")),
            expected_row_count=3,
            policy=StructuralProfilingPolicy(max_cells=8),
        )
    with pytest.raises(ProfilingResourceLimitError):
        profile_canonical_structural(
            path,
            expected_schema=_schema(("a", "b", "c")),
            expected_row_count=3,
            policy=StructuralProfilingPolicy(max_marker_entries=1),
        )
    with pytest.raises(ProfilingResourceLimitError):
        profile_canonical_structural(
            path,
            expected_schema=_schema(("a", "b", "c")),
            expected_row_count=3,
            policy=StructuralProfilingPolicy(max_parquet_bytes=1024),
        )


def test_configuration_fingerprints_semantics_and_determinism(tmp_path: Path) -> None:
    path = _write_parquet(
        tmp_path,
        name="deterministic.parquet",
        data={"a": ["NA", " n/a ", "N/A", "banana", None]},
    )
    config_a = StructuralProfilingConfiguration(
        config_version=PROFILING_CONFIG_VERSION,
        coverage_mode="full",
        whitespace_policy="unicode_white_space_v1",
        potential_missing_markers=("N/A", "NA"),
    )
    config_b = StructuralProfilingConfiguration(
        config_version=PROFILING_CONFIG_VERSION,
        coverage_mode="full",
        whitespace_policy="unicode_white_space_v1",
        potential_missing_markers=("NA", "N/A"),
    )
    config_c = StructuralProfilingConfiguration(
        config_version=PROFILING_CONFIG_VERSION,
        coverage_mode="full",
        whitespace_policy="unicode_white_space_v1",
        potential_missing_markers=("NULL", "NA"),
    )
    assert config_a.fingerprint() == config_b.fingerprint()
    assert config_a.fingerprint() != config_c.fingerprint()

    first = profile_canonical_structural(
        path,
        expected_schema=_schema(("a",)),
        expected_row_count=5,
        configuration=config_a,
    )
    second = profile_canonical_structural(
        path,
        expected_schema=_schema(("a",)),
        expected_row_count=5,
        configuration=config_a,
    )
    assert first.to_canonical_dict() == second.to_canonical_dict()
    assert first.configuration_fingerprint == config_a.fingerprint()


def test_unsupported_physical_type_and_marker_resource_limits(tmp_path: Path) -> None:
    path = tmp_path / "integer.parquet"
    pl.DataFrame({"a": [1, 2]}, schema={"a": pl.Int64()}, strict=True).write_parquet(path)
    with pytest.raises(DataIntegrityError):
        profile_canonical_structural(
            path,
            expected_schema=_schema(("a",)),
            expected_row_count=2,
        )

    string_path = _write_parquet(
        tmp_path,
        name="markers.parquet",
        data={"a": ["NA", "NULL"]},
    )
    with pytest.raises(InvalidInputError):
        StructuralProfilingConfiguration(
            config_version=PROFILING_CONFIG_VERSION,
            coverage_mode="full",
            whitespace_policy="unicode_white_space_v1",
            potential_missing_markers=("A" * 65,),
        )
    with pytest.raises(ProfilingResourceLimitError):
        profile_canonical_structural(
            string_path,
            expected_schema=_schema(("a",)),
            expected_row_count=2,
            policy=StructuralProfilingPolicy(max_marker_utf8_bytes=3),
        )
