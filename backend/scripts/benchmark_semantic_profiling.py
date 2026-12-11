"""Small synthetic benchmark for Part 3.1.2 internal extended profiling."""

from __future__ import annotations

import json
import tempfile
import time
from pathlib import Path

import polars as pl

from lighthouse_engine.domain.connectors import CanonicalSchema, SchemaColumn
from lighthouse_engine.infrastructure.profiling import profile_canonical_extended


def main() -> None:
    cases = (
        ("narrow_mixed", 10_000, 3),
        ("wide_mixed", 10_000, 24),
        ("high_cardinality", 10_000, 3),
    )
    observations: list[dict[str, object]] = []
    with tempfile.TemporaryDirectory(prefix="lh_extended_profile_bench_", dir=None) as temp:
        temp_path = Path(temp)
        for name, rows, columns in cases:
            names = tuple(f"column_{index}" for index in range(columns))
            data: dict[str, list[str | None]] = {}
            for column_index, column_name in enumerate(names):
                if name == "high_cardinality":
                    data[column_name] = [
                        f"row-{row_index}-{column_index}" for row_index in range(rows)
                    ]
                else:
                    data[column_name] = [
                        None
                        if row_index % 50 == 0
                        else (
                            "N/A"
                            if row_index % 100 == 0
                            else (
                                "TRUE"
                                if row_index % 7 == 0
                                else (
                                    "2024-02-29"
                                    if row_index % 11 == 0
                                    else f"{row_index:05d}.{row_index % 100:02d}"
                                )
                            )
                        )
                        for row_index in range(rows)
                    ]
            frame = pl.DataFrame(
                data,
                schema={column_name: pl.String() for column_name in names},
                strict=True,
            )
            parquet_path = temp_path / f"{name}.parquet"
            frame.write_parquet(parquet_path, compression="zstd", row_group_size=2_000)
            schema = CanonicalSchema(
                columns=tuple(
                    SchemaColumn(
                        name=column_name,
                        position=ordinal,
                        source_column_ref=f"column_{ordinal + 1}",
                    )
                    for ordinal, column_name in enumerate(names)
                ),
                source_format="csv",
                connector_version="2.2.0",
                canonical_version="canonical_v1",
                has_header=True,
                header_row_index=1,
                nullability_policy="all_nullable_string",
            )
            started = time.perf_counter()
            result = profile_canonical_extended(
                parquet_path,
                expected_schema=schema,
                expected_row_count=rows,
            )
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            payload = json.dumps(
                result.to_canonical_dict(),
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=True,
                allow_nan=False,
            ).encode("utf-8")
            observations.append(
                {
                    "case": name,
                    "rows": result.coverage.actual_rows_examined,
                    "columns": result.coverage.actual_columns_examined,
                    "total_cells": result.coverage.actual_rows_examined
                    * result.coverage.actual_columns_examined,
                    "parquet_bytes": parquet_path.stat().st_size,
                    "elapsed_ms": round(elapsed_ms, 3),
                    "payload_bytes": len(payload),
                    "execution_strategy": "sequential_columns_plus_native_full_row_grouping",
                }
            )
    print(json.dumps(observations, sort_keys=True, separators=(",", ":")))


if __name__ == "__main__":
    main()
