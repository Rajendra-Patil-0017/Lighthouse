"""Bounded batched Polars String Parquet writer and independent roundtrip verification."""

from __future__ import annotations

import shutil
from collections.abc import Sequence
from pathlib import Path

import polars as pl

from lighthouse_engine.errors import ConnectorValidationError, DataIntegrityError


class BatchedParquetSink:
    """Accumulates bounded String batches and emits one Zstd-compressed canonical Parquet file."""

    def __init__(
        self,
        *,
        columns: list[str],
        staging_dir: Path,
        batch_rows: int,
    ) -> None:
        self._columns = list(columns)
        self._staging_dir = staging_dir
        self._batch_rows = batch_rows
        self._schema: dict[str, pl.DataType] = {col: pl.String() for col in self._columns}
        self._col_buffers: list[list[str | None]] = [[] for _ in self._columns]
        self._buffered_count = 0
        self._batch_paths: list[Path] = []
        self._total_rows = 0

    def append_row(self, row: Sequence[str | None]) -> None:
        for idx, value in enumerate(row):
            self._col_buffers[idx].append(value)
        self._buffered_count += 1
        self._total_rows += 1
        if self._buffered_count >= self._batch_rows:
            self._flush_batch()

    def _flush_batch(self) -> None:
        if self._buffered_count == 0:
            return
        data = {col: self._col_buffers[idx] for idx, col in enumerate(self._columns)}
        df = pl.DataFrame(data, schema=self._schema, strict=True)
        batch_path = self._staging_dir / f"batch_{len(self._batch_paths):05d}.parquet"
        df.write_parquet(batch_path, compression="zstd")
        self._batch_paths.append(batch_path)
        for buf in self._col_buffers:
            buf.clear()
        self._buffered_count = 0

    def finalize(self, target_parquet_path: Path, *, max_parquet_bytes: int) -> int:
        if self._total_rows == 0:
            raise ConnectorValidationError(
                "Cannot materialize an empty table.",
                context={"diagnostic_code": "EMPTY_SELECTED_TABLE"},
            )
        self._flush_batch()
        try:
            if len(self._batch_paths) == 1:
                shutil.move(str(self._batch_paths[0]), str(target_parquet_path))
                self._batch_paths.clear()
            else:
                lf = pl.scan_parquet([str(p) for p in self._batch_paths])
                lf.sink_parquet(target_parquet_path, compression="zstd")
        finally:
            for batch_path in self._batch_paths:
                if batch_path.exists():
                    batch_path.unlink(missing_ok=True)
            self._batch_paths.clear()

        size = target_parquet_path.stat().st_size
        if size > max_parquet_bytes:
            target_parquet_path.unlink(missing_ok=True)
            raise ConnectorValidationError(
                "Canonical Parquet artifact exceeds configured maximum byte size.",
                context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
            )
        return size


def verify_parquet_roundtrip(
    parquet_path: Path,
    *,
    expected_columns: list[str],
    expected_row_count: int,
) -> tuple[int, int]:
    """Reopen derived Parquet independently to verify schema, column order, types, and row count."""
    if not parquet_path.is_file():
        raise DataIntegrityError("Derived Parquet output is missing for verification.")
    try:
        df = pl.read_parquet(parquet_path)
    except Exception as exc:  # noqa: BLE001
        raise DataIntegrityError("Derived Parquet output could not be read.") from exc

    actual_cols = list(df.columns)
    if actual_cols != expected_columns:
        raise DataIntegrityError(
            "Derived Parquet column names or order do not match canonical schema."
        )
    for col_name, dtype in df.schema.items():
        if dtype != pl.String():
            raise DataIntegrityError(
                "Derived Parquet column is not nullable String.",
                context={"column": col_name},
            )
    if df.height != expected_row_count:
        raise DataIntegrityError("Derived Parquet row count does not match extraction metadata.")
    return df.height, df.width
