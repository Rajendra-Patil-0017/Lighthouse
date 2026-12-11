"""Representative supervised production profiling benchmark."""

from __future__ import annotations

import json
import tempfile
import time
from pathlib import Path

import polars as pl

from lighthouse_engine.config import ProductionProfilingPolicy
from lighthouse_engine.domain.profiling import SemanticProfilingConfiguration
from lighthouse_engine.infrastructure.connectors import run_isolated_profiling_worker


def _policy_dict() -> dict[str, object]:
    policy = ProductionProfilingPolicy()
    return {
        "max_concurrent_profiles": policy.max_concurrent_profiles,
        "worker_deadline_seconds": policy.worker_deadline_seconds,
        "worker_kill_grace_seconds": policy.worker_kill_grace_seconds,
        "polars_max_threads": policy.polars_max_threads,
        "max_decoded_string_bytes": policy.max_decoded_string_bytes,
        "max_profile_json_bytes": policy.max_profile_json_bytes,
        "max_worker_request_bytes": policy.max_worker_request_bytes,
        "max_worker_response_bytes": policy.max_worker_response_bytes,
        "windows_process_memory_limit_bytes": policy.windows_process_memory_limit_bytes,
        "max_canonical_parquet_bytes": 134_217_728,
        "max_rows": 250_000,
        "max_columns": 256,
        "max_cells": 5_000_000,
    }


def main() -> None:
    observations: list[dict[str, object]] = []
    with tempfile.TemporaryDirectory(prefix="lh_production_profile_bench_", dir=None) as temp:
        root = Path(temp)
        for name, rows, columns in (
            ("narrow_mixed", 10_000, 3),
            ("wide_mixed", 10_000, 24),
            ("high_cardinality", 10_000, 3),
        ):
            staging = root / f"prof_{name}"
            staging.mkdir()
            parquet_path = staging / "verified.parquet"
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
                            else f"{row_index:05d}.{row_index % 100:02d}"
                        )
                        for row_index in range(rows)
                    ]
            pl.DataFrame(
                data,
                schema={column_name: pl.String() for column_name in names},
                strict=True,
            ).write_parquet(parquet_path, compression="zstd", row_group_size=2_000)
            schema = {
                "columns": [
                    {
                        "name": column_name,
                        "position": ordinal,
                        "source_column_ref": f"column_{ordinal + 1}",
                        "dtype": "String",
                        "nullable": True,
                    }
                    for ordinal, column_name in enumerate(names)
                ],
                "source_format": "csv",
                "connector_version": "2.2.0",
                "canonical_version": "canonical_v1",
                "has_header": True,
                "header_row_index": 1,
                "nullability_policy": "all_nullable_string",
                "date_system": None,
                "resolved_delimiter": None,
                "selected_sheet_name": None,
            }
            started = time.perf_counter()
            output = run_isolated_profiling_worker(
                parquet_path=parquet_path,
                staging_dir=staging,
                expected_schema=schema,
                expected_row_count=rows,
                semantic_configuration=SemanticProfilingConfiguration().to_canonical_dict(),
                profiling_policy=_policy_dict(),
            )
            elapsed_ms = round((time.perf_counter() - started) * 1000.0, 3)
            payload = json.dumps(
                output.profile,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
            observations.append(
                {
                    "case": name,
                    "rows": rows,
                    "columns": columns,
                    "cells": rows * columns,
                    "parquet_bytes": parquet_path.stat().st_size,
                    "elapsed_ms": elapsed_ms,
                    "worker_duration_ms": output.duration_ms,
                    "payload_bytes": len(payload),
                    "sampled_peak_rss_bytes": output.sampled_peak_rss_bytes,
                }
            )
    print(json.dumps(observations, sort_keys=True, separators=(",", ":")))


if __name__ == "__main__":
    main()
