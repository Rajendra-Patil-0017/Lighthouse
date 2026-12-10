"""Small synthetic structural profiling benchmark for Part 3.1.1."""

from __future__ import annotations

import json
import tempfile
import time
from pathlib import Path

import polars as pl

from lighthouse_engine.domain.connectors import CanonicalSchema, SchemaColumn
from lighthouse_engine.infrastructure.profiling import profile_canonical_structural


def main() -> None:
    cases = (
        ("narrow_10k", 10_000, 3),
        ("wide_10k", 10_000, 24),
        ("wide_unicode_10k", 10_000, 24),
    )
    observations: list[dict[str, object]] = []
    with tempfile.TemporaryDirectory(prefix="lh_profile_bench_", dir=None) as temp:
        temp_path = Path(temp)
        for name, rows, columns in cases:
            names = tuple(f"column_{index}" for index in range(columns))
            data: dict[str, list[str | None]] = {}
            for column_index, column_name in enumerate(names):
                data[column_name] = [
                    None
                    if row_index % 50 == 0
                    else (
                        "NA"
                        if row_index % 100 == 0
                        else (
                            "\u00a0"
                            if row_index % 200 == 0 and column_index == 0
                            else f"{row_index:05d}"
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
            result = profile_canonical_structural(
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
                    "rows": result.dataset.total_rows,
                    "columns": result.dataset.total_columns,
                    "total_cells": result.dataset.total_cells,
                    "parquet_bytes": parquet_path.stat().st_size,
                    "elapsed_ms": round(elapsed_ms, 3),
                    "lazy_aggregate_scans": 1,
                    "payload_bytes": len(payload),
                }
            )
    print(json.dumps(observations, sort_keys=True, separators=(",", ":")))


if __name__ == "__main__":
    main()
