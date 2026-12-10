"""Isolated connector subprocess entrypoint invoked by the supervised parent runner."""

from __future__ import annotations

import json
import os
import sys
import traceback
from pathlib import Path
from typing import Any

WORKER_LOCK_FILENAME = ".worker.lock"


def _acquire_worker_lock(staging_dir: Path) -> Any | None:
    """Hold an OS advisory lock on staging_dir/.worker.lock for the full worker lifetime."""
    lock_path = staging_dir / WORKER_LOCK_FILENAME
    flags = os.O_CREAT | os.O_RDWR
    if hasattr(os, "O_BINARY"):
        flags |= os.O_BINARY
    fd = os.open(lock_path, flags, 0o600)
    handle = os.fdopen(fd, "r+b", buffering=0)
    try:
        handle.seek(0, os.SEEK_END)
        if handle.tell() == 0:
            handle.write(b"\x00")
            handle.flush()
        if sys.platform == "win32":
            import msvcrt

            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        raise
    return handle


def _release_worker_lock(handle: Any | None) -> None:
    if handle is None:
        return
    try:
        if sys.platform == "win32":
            import msvcrt

            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    except OSError:
        pass
    finally:
        try:
            handle.close()
        except OSError:
            pass


def _sample_self_peak_rss_bytes() -> int | None:
    """Measure process peak RSS using stdlib OS APIs (Win32 psapi / POSIX resource)."""
    if sys.platform == "win32":
        import ctypes
        from ctypes import wintypes

        class _PROCESS_MEMORY_COUNTERS(ctypes.Structure):
            _fields_ = [
                ("cb", wintypes.DWORD),
                ("PageFaultCount", wintypes.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        try:
            kernel32 = ctypes.windll.kernel32
            psapi = ctypes.windll.psapi
            kernel32.GetCurrentProcess.restype = wintypes.HANDLE
            psapi.GetProcessMemoryInfo.argtypes = [
                wintypes.HANDLE,
                ctypes.POINTER(_PROCESS_MEMORY_COUNTERS),
                wintypes.DWORD,
            ]
            psapi.GetProcessMemoryInfo.restype = wintypes.BOOL
            counters = _PROCESS_MEMORY_COUNTERS()
            counters.cb = ctypes.sizeof(counters)
            proc = kernel32.GetCurrentProcess()
            if psapi.GetProcessMemoryInfo(proc, ctypes.byref(counters), counters.cb):
                return int(counters.PeakWorkingSetSize)
        except Exception:  # noqa: BLE001
            return None
        return None
    try:
        import resource

        usage = resource.getrusage(resource.RUSAGE_SELF)
        # Linux ru_maxrss is in KiB; macOS is in bytes.
        multiplier = 1 if sys.platform == "darwin" else 1024
        return int(usage.ru_maxrss * multiplier)
    except Exception:  # noqa: BLE001
        return None


def _write_result_atomically(result_path: Path, payload: dict[str, Any]) -> None:
    data = json.dumps(payload, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode(
        "utf-8"
    )
    tmp_path = result_path.with_suffix(".json.tmp")
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
    if hasattr(os, "O_BINARY"):
        flags |= os.O_BINARY
    fd = os.open(tmp_path, flags, 0o600)
    try:
        view = memoryview(data)
        written = 0
        while written < len(view):
            written += os.write(fd, view[written:])
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp_path, result_path)


def main(argv: list[str] | None = None) -> int:
    args = argv if argv is not None else sys.argv[1:]
    if len(args) != 2:
        sys.stderr.write("Expected exactly 2 arguments: <request_json_path> <result_json_path>\n")
        return 2

    req_path = Path(args[0])
    res_path = Path(args[1])
    req = json.loads(req_path.read_text(encoding="utf-8"))
    staging_dir = Path(req["staging_dir"])
    worker_lock_handle = _acquire_worker_lock(staging_dir)

    # Configure Polars thread pool BEFORE importing Polars anywhere in worker process.
    policy_block = req.get("preview_policy") or req.get("connector_policy") or {}
    polars_threads = int(policy_block.get("polars_max_threads", 2))
    os.environ["POLARS_MAX_THREADS"] = str(max(1, polars_threads))
    os.environ["RAYON_NUM_THREADS"] = str(max(1, polars_threads))

    from lighthouse_engine.config import (
        ConnectorResourcePolicy,
        IngestionPolicy,
        PreviewResourcePolicy,
    )
    from lighthouse_engine.domain.connectors import ConnectorConfig
    from lighthouse_engine.errors import LighthouseError
    from lighthouse_engine.infrastructure.connectors.csv_connector import extract_csv_to_parquet
    from lighthouse_engine.infrastructure.connectors.preview_reader import (
        read_verified_parquet_preview_page,
    )
    from lighthouse_engine.infrastructure.connectors.xlsx_connector import extract_xlsx_to_parquet

    try:
        if req.get("operation") == "preview":
            prev_policy = PreviewResourcePolicy(**req["preview_policy"])
            prev_res = read_verified_parquet_preview_page(
                Path(req["parquet_path"]),
                expected_columns=[str(c) for c in req["expected_columns"]],
                expected_row_count=int(req["expected_row_count"]),
                selected_col_indices=[int(i) for i in req["selected_col_indices"]],
                offset=int(req["offset"]),
                limit=int(req["limit"]),
                max_cell_utf8_bytes=prev_policy.max_cell_utf8_bytes,
                max_response_bytes=prev_policy.max_response_bytes,
                max_worker_output_bytes=prev_policy.max_worker_output_bytes,
            )
            _write_result_atomically(
                res_path,
                {
                    "ok": True,
                    "actual_total_rows": prev_res.actual_total_rows,
                    "rows": prev_res.rows,
                    "truncated_cells": prev_res.truncated_cells,
                    "worker_budget_trimmed": prev_res.worker_budget_trimmed,
                    "sampled_peak_rss_bytes": _sample_self_peak_rss_bytes(),
                },
            )
            return 0

        ing_policy = IngestionPolicy(**req["ingestion_policy"])
        conn_policy = ConnectorResourcePolicy(**req["connector_policy"])
        cfg = ConnectorConfig(**req["connector_config"])
        input_path = Path(req["input_path"])
        target_parquet_path = Path(req["target_parquet_path"])

        if cfg.source_format == "csv":
            csv_res = extract_csv_to_parquet(
                input_path,
                config=cfg,
                policy=conn_policy,
                staging_dir=staging_dir,
                target_parquet_path=target_parquet_path,
            )
            schema_dict = csv_res.schema.to_canonical_dict()
            schema_fp = csv_res.schema.schema_fingerprint()
            row_count = csv_res.row_count
            col_count = csv_res.column_count
            provenance = csv_res.provenance
            diagnostics = csv_res.diagnostics
            parquet_bytes = csv_res.parquet_bytes
        else:
            xlsx_res = extract_xlsx_to_parquet(
                input_path,
                config=cfg,
                ingestion_policy=ing_policy,
                connector_policy=conn_policy,
                staging_dir=staging_dir,
                target_parquet_path=target_parquet_path,
            )
            schema_dict = xlsx_res.schema.to_canonical_dict()
            schema_fp = xlsx_res.schema.schema_fingerprint()
            row_count = xlsx_res.row_count
            col_count = xlsx_res.column_count
            provenance = xlsx_res.provenance
            diagnostics = xlsx_res.diagnostics
            parquet_bytes = xlsx_res.parquet_bytes

        peak_rss = _sample_self_peak_rss_bytes()
        _write_result_atomically(
            res_path,
            {
                "ok": True,
                "schema": schema_dict,
                "schema_fingerprint": schema_fp,
                "row_count": row_count,
                "column_count": col_count,
                "provenance": provenance,
                "diagnostics": diagnostics,
                "parquet_bytes": parquet_bytes,
                "sampled_peak_rss_bytes": peak_rss,
            },
        )
        return 0
    except LighthouseError as exc:
        _write_result_atomically(
            res_path,
            {
                "ok": False,
                "error_code": str(exc.code),
                "public_message": exc.public_message,
                "context": exc.context,
                "sampled_peak_rss_bytes": _sample_self_peak_rss_bytes(),
            },
        )
        return 1
    except Exception as exc:  # noqa: BLE001
        _ = traceback  # reserved for internal debugging; never leak traceback paths/cell data
        _write_result_atomically(
            res_path,
            {
                "ok": False,
                "error_code": "WORKER_FAILED",
                "public_message": f"Connector worker failed unexpectedly ({type(exc).__name__}).",
                "context": {},
                "sampled_peak_rss_bytes": _sample_self_peak_rss_bytes(),
            },
        )
        return 1
    finally:
        _release_worker_lock(worker_lock_handle)


if __name__ == "__main__":
    raise SystemExit(main())
