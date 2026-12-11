"""Independent correctness fixtures for Part 3.1.2 semantic profiling."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import polars as pl

from lighthouse_engine.domain.connectors import CanonicalSchema, SchemaColumn
from lighthouse_engine.domain.profiling import EXTENDED_PROFILING_PROFILE_VERSION
from lighthouse_engine.infrastructure.profiling import profile_canonical_extended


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


def _write(
    tmp_path: Path,
    name: str,
    data: dict[str, list[str | None]],
) -> Path:
    path = tmp_path / name
    pl.DataFrame(
        data,
        schema={column: pl.String() for column in data},
        strict=True,
    ).write_parquet(path, compression="zstd", row_group_size=3)
    return path


def test_cardinality_fixture_and_sensitive_value_privacy(tmp_path: Path) -> None:
    values = ["A", "A", "a", " A", None, None, "", " ", "N/A", "B", "B", "C"]
    path = _write(tmp_path, "cardinality.parquet", {"values": values})
    before = hashlib.sha256(path.read_bytes()).hexdigest()

    result = profile_canonical_extended(
        path,
        expected_schema=_schema(("values",)),
        expected_row_count=12,
    )
    profile = result.columns[0]

    all_cardinality = profile.cardinality_all_cells
    assert (
        all_cardinality.included_value_count,
        all_cardinality.distinct_value_count,
        all_cardinality.singleton_value_count,
        all_cardinality.repeated_group_count,
        all_cardinality.values_in_repeated_groups,
        all_cardinality.excess_repeated_values,
    ) == (12, 9, 6, 3, 6, 3)

    semantic_cardinality = profile.cardinality_semantic_eligible
    assert (
        semantic_cardinality.included_value_count,
        semantic_cardinality.distinct_value_count,
        semantic_cardinality.singleton_value_count,
        semantic_cardinality.repeated_group_count,
        semantic_cardinality.values_in_repeated_groups,
        semantic_cardinality.excess_repeated_values,
    ) == (7, 5, 3, 2, 4, 2)
    assert [
        (bucket.bucket, bucket.distinct_group_count, bucket.represented_value_count)
        for bucket in profile.frequency_distribution
    ] == [
        ("once", 3, 3),
        ("twice", 2, 4),
        ("three_to_five", 0, 0),
        ("six_to_ten", 0, 0),
        ("eleven_or_more", 0, 0),
    ]

    serialized = json.dumps(
        result.to_canonical_dict(),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    )
    for sensitive in ("Alice Example", "alice@example.com", "+1-555-0100", "100.0000000001"):
        assert sensitive not in serialized
    assert result.profile_schema_version == EXTENDED_PROFILING_PROFILE_VERSION
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before


def test_semantic_numeric_and_boolean_fixture(tmp_path: Path) -> None:
    values = [
        None,
        "",
        " ",
        "N/A",
        "1",
        "-001",
        "+0",
        "1.00",
        ".5",
        "1.",
        "1e3",
        "-1E-3",
        "1,000",
        "9223372036854775807",
        "9223372036854775808",
        "-9223372036854775808",
        "-9223372036854775809",
        "9007199254740992",
        "9007199254740993",
        "TRUE",
        "false",
        "YES",
        "１２３",
        "1e100000",
        "123456789012345678901234567890.1234500",
    ]
    path = _write(tmp_path, "numeric.parquet", {"value": values})
    result = profile_canonical_extended(
        path,
        expected_schema=_schema(("value",)),
        expected_row_count=len(values),
    )
    numeric = result.columns[0].numeric
    assert numeric.integer_candidate_count == 9
    assert numeric.fixed_point_candidate_count == 4
    assert numeric.scientific_candidate_count == 3
    assert numeric.supported_numeric_candidate_count == 16
    assert numeric.leading_zero_integer_candidate_count == 1
    assert numeric.unsigned_leading_zero_candidate_count == 0
    assert numeric.signed_int64_out_of_range_count == 2
    assert numeric.integer_above_binary64_exact_integer_range_count == 5
    assert numeric.exponent_out_of_analysis_limit_count == 1
    assert numeric.maximum_fractional_digit_count == 7

    boolean = result.columns[0].boolean
    assert (boolean.candidate_count, boolean.true_token_count, boolean.false_token_count) == (
        2,
        1,
        1,
    )


def test_date_fixture_exact_categories(tmp_path: Path) -> None:
    values = [
        "2024-02-29",
        "2025-02-29",
        "2026-02-30",
        "1900-02-29",
        "2000-02-29",
        "0000-01-01",
        "9999-12-31",
        "13/04/2026",
        "04/13/2026",
        "03/04/2026",
        "04/04/2026",
        "31/31/2026",
        "03/04/26",
        None,
        "N/A",
    ]
    path = _write(tmp_path, "dates.parquet", {"value": values})
    result = profile_canonical_extended(
        path,
        expected_schema=_schema(("value",)),
        expected_row_count=len(values),
    )
    dates = result.columns[0].dates
    assert (
        dates.iso_date_shape_count,
        dates.valid_iso_date_count,
        dates.invalid_iso_date_like_count,
    ) == (7, 3, 4)
    assert (
        dates.slash_date_shape_count,
        dates.day_first_only_count,
        dates.month_first_only_count,
        dates.both_formats_same_date_count,
        dates.ambiguous_date_count,
        dates.invalid_slash_date_like_count,
    ) == (5, 1, 1, 1, 1, 1)
    assert dates.total_supported_date_shape_count == 12
    assert dates.total_calendar_valid_candidate_count == 7
    assert dates.total_invalid_supported_date_like_count == 5


def test_duplicate_row_fixture_exact_null_and_text_equality(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        "duplicates.parquet",
        {
            "id": ["001", "001", "001", "001", "1", None, None, None, ""],
            "amount": ["10.00", "10.00", "10.00", "10", "10.00", "", "", None, ""],
        },
    )
    result = profile_canonical_extended(
        path,
        expected_schema=_schema(("id", "amount")),
        expected_row_count=9,
    )
    duplicate = result.dataset_duplicates
    assert (
        duplicate.total_rows,
        duplicate.distinct_rows,
        duplicate.singleton_rows,
        duplicate.duplicate_groups,
        duplicate.rows_in_duplicate_groups,
        duplicate.excess_duplicate_rows,
    ) == (9, 6, 4, 2, 5, 3)


def test_unicode_length_fixture(tmp_path: Path) -> None:
    values = ["", "ASCII", " ", "é", "😀", "e\u0301", None]
    path = _write(tmp_path, "lengths.parquet", {"value": values})
    result = profile_canonical_extended(
        path,
        expected_schema=_schema(("value",)),
        expected_row_count=len(values),
    )
    lengths = result.columns[0].length_statistics
    assert lengths.included_non_null_count == 6
    assert lengths.minimum_character_length == 0
    assert lengths.maximum_character_length == 5
    assert lengths.total_character_length == 10
    assert lengths.minimum_utf8_byte_length == 0
    assert lengths.maximum_utf8_byte_length == 5
    assert lengths.total_utf8_byte_length == 15
    assert sum(bucket.represented_value_count for bucket in lengths.character_length_buckets) == 6


def test_fixed_whitespace_marker_and_resource_failure(tmp_path: Path) -> None:
    values = [
        "\u2003",
        "\u200b",
        "\ufeff",
        "\u001c",
        " NA ",
        "n/a",
        "",
        None,
    ]
    path = _write(tmp_path, "whitespace.parquet", {"value": values})
    result = profile_canonical_extended(
        path,
        expected_schema=_schema(("value",)),
        expected_row_count=len(values),
    )
    structural = result.structural_profile.columns[0]
    assert structural.whitespace_only_count == 1
    assert structural.potential_missing_marker_count == 2

    before = hashlib.sha256(path.read_bytes()).hexdigest()
    first = result.to_canonical_dict()
    second = profile_canonical_extended(
        path,
        expected_schema=_schema(("value",)),
        expected_row_count=len(values),
    ).to_canonical_dict()
    assert first == second
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before


def test_zero_row_extended_profile(tmp_path: Path) -> None:
    path = tmp_path / "zero.parquet"
    pl.DataFrame({"value": []}, schema={"value": pl.String()}, strict=True).write_parquet(path)
    result = profile_canonical_extended(
        path,
        expected_schema=_schema(("value",)),
        expected_row_count=0,
    )
    profile = result.columns[0]
    assert profile.semantic_eligible_count == 0
    assert profile.cardinality_all_cells.included_value_count == 0
    assert profile.cardinality_all_cells.distinctness_ratio is None
    assert profile.length_statistics.included_non_null_count == 0
    assert result.dataset_duplicates.distinct_row_ratio is None
