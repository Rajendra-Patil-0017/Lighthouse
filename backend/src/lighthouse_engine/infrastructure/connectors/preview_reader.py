"""Bounded canonical Parquet preview scanner with strict schema/row-count consistency checks."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl

from lighthouse_engine.domain.previews import truncate_utf8_preview
from lighthouse_engine.errors import DataIntegrityError, PayloadTooLargeError


@dataclass(frozen=True, slots=True)
class ParquetPreviewPageResult:
    """Bounded projected rows and UTF-8 truncation metadata from verified canonical Parquet."""

    actual_total_rows: int
    rows: list[list[str | None]]
    truncated_cells: list[dict[str, Any]]
    worker_budget_trimmed: bool = False


def _json_utf8_len(obj: object) -> int:
    return len(
        json.dumps(obj, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    )


def read_verified_parquet_preview_page(
    parquet_path: Path,
    *,
    expected_columns: list[str],
    expected_row_count: int,
    selected_col_indices: list[int],
    offset: int,
    limit: int,
    max_cell_utf8_bytes: int,
    max_response_bytes: int = 1_048_576,
    max_worker_output_bytes: int = 2_097_152,
) -> ParquetPreviewPageResult:
    """Validate physical Parquet schema/row-count parity and slice requested column projection."""
    if not parquet_path.is_file() or parquet_path.is_symlink():
        raise DataIntegrityError("Staged canonical Parquet file is missing or unsafe.")

    try:
        physical_schema = pl.read_parquet_schema(parquet_path)
    except Exception as exc:  # noqa: BLE001
        raise DataIntegrityError("Canonical Parquet file schema could not be read.") from exc

    if list(physical_schema.keys()) != expected_columns:
        raise DataIntegrityError(
            "Physical Parquet columns disagree with registered canonical schema."
        )
    for col_name, dtype in physical_schema.items():
        if dtype != pl.String():
            raise DataIntegrityError(
                "Physical Parquet column does not match nullable String canonical type.",
                context={"column": col_name},
            )

    try:
        # Select pl.len() so Polars projects 0 data columns when verifying Parquet row count.
        actual_total_rows = int(pl.scan_parquet(parquet_path).select(pl.len()).collect().item())
    except Exception as exc:  # noqa: BLE001
        raise DataIntegrityError("Canonical Parquet row count could not be verified.") from exc

    if actual_total_rows != expected_row_count:
        raise DataIntegrityError(
            "Physical Parquet row count disagrees with registered materialization metadata."
        )

    if offset >= actual_total_rows or limit <= 0:
        return ParquetPreviewPageResult(
            actual_total_rows=actual_total_rows,
            rows=[],
            truncated_cells=[],
            worker_budget_trimmed=False,
        )

    # Select by positional ordinal so wildcard/formula-like headers stay literal.
    exprs = [pl.nth(pos).alias(f"__lh_p_{idx}") for idx, pos in enumerate(selected_col_indices)]
    try:
        df = pl.scan_parquet(parquet_path).select(exprs).slice(offset, limit).collect()
    except Exception as exc:  # noqa: BLE001
        raise DataIntegrityError("Failed slicing canonical Parquet preview window.") from exc

    rows: list[list[str | None]] = []
    truncated_cells: list[dict[str, Any]] = []
    worker_budget_trimmed = False
    cumulative_bytes = 0
    worker_reserve = 512

    for row_idx, raw_tuple in enumerate(df.iter_rows()):
        canonical_row_idx = offset + row_idx
        row_values: list[str | None] = []
        row_truncs: list[dict[str, Any]] = []
        for col_idx, cell_val in enumerate(raw_tuple):
            if cell_val is None:
                row_values.append(None)
                continue
            if not isinstance(cell_val, str):
                raise DataIntegrityError("Canonical Parquet cell violated String representation.")
            preview_val, orig_bytes, ret_bytes, was_trunc = truncate_utf8_preview(
                cell_val,
                max_bytes=max_cell_utf8_bytes,
            )
            row_values.append(preview_val)
            if was_trunc:
                row_truncs.append(
                    {
                        "canonical_row_index": canonical_row_idx,
                        "projected_column_index": col_idx,
                        "original_utf8_bytes": orig_bytes,
                        "returned_utf8_bytes": ret_bytes,
                        "truncated": True,
                    }
                )

        row_cost = _json_utf8_len(row_values) + (
            sum(_json_utf8_len(t) + 1 for t in row_truncs) if row_truncs else 0
        )
        if row_idx == 0 and (
            row_cost + worker_reserve > max_worker_output_bytes or row_cost > max_response_bytes
        ):
            del df
            raise PayloadTooLargeError(
                "Single preview row exceeds response byte budget; select fewer columns.",
                context={"max_response_bytes": max_response_bytes, "row_index": canonical_row_idx},
            )
        if row_idx >= 1 and (
            cumulative_bytes + row_cost + 1 > max_response_bytes
            or cumulative_bytes + row_cost + 1 + worker_reserve > max_worker_output_bytes
        ):
            worker_budget_trimmed = True
            break

        cumulative_bytes += row_cost + (1 if row_idx > 0 else 0)
        rows.append(row_values)
        truncated_cells.extend(row_truncs)

    del df
    return ParquetPreviewPageResult(
        actual_total_rows=actual_total_rows,
        rows=rows,
        truncated_cells=truncated_cells,
        worker_budget_trimmed=worker_budget_trimmed,
    )
