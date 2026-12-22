"""Parent-side supervised connector worker execution with strict exit confirmation."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from lighthouse_engine.config import (
    ConnectorResourcePolicy,
    IngestionPolicy,
    PreviewResourcePolicy,
)
from lighthouse_engine.domain.connectors import ConnectorConfig
from lighthouse_engine.domain.quality_contracts import QualityContractResult
from lighthouse_engine.errors import (
    ConnectorSelectionRequiredError,
    ConnectorValidationError,
    DataIntegrityError,
    InvalidInputError,
    InvalidTransformationAuthorizationError,
    LighthouseError,
    PayloadTooLargeError,
    PipelineCancelledError,
    PipelineIntegrityFailedError,
    ProfilingCancelledError,
    ProfilingInvalidResultError,
    ProfilingResourceLimitError,
    ProfilingTimeoutError,
    ProfilingWorkerFailedError,
    StateConflictError,
    TransformationCancelledError,
    TransformationIntegrityFailedError,
    UnsupportedOperationError,
    WorkerFailedError,
    WorkerTimeoutError,
)


@dataclass(frozen=True, slots=True)
class WorkerExecutionOutput:
    """Validated structured summary returned by a completed connector subprocess."""

    schema: dict[str, Any]
    schema_fingerprint: str
    row_count: int
    column_count: int
    provenance: dict[str, Any]
    diagnostics: dict[str, Any]
    parquet_bytes: int
    sampled_peak_rss_bytes: int | None
    duration_ms: float


def _terminate_and_confirm_exit(
    proc: subprocess.Popen[bytes],
    *,
    grace_seconds: float,
) -> None:
    """Terminate worker subprocess, escalate to kill/taskkill if needed, and confirm OS exit."""
    if proc.poll() is not None:
        return
    try:
        proc.terminate()
    except OSError:
        pass
    deadline = time.monotonic() + grace_seconds
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return
        time.sleep(0.05)

    if sys.platform == "win32" and proc.pid:
        try:
            subprocess.run(  # noqa: S603
                ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                capture_output=True,
                check=False,
                timeout=5.0,
            )
        except OSError:
            pass
    try:
        proc.kill()
    except OSError:
        pass
    proc.wait(timeout=5.0)


def _strict_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON object key.")
        result[key] = value
    return result


def _reject_non_finite_json(token: str) -> Any:
    raise ValueError(f"Non-finite JSON constant: {token}")


def _serialize_policies(
    ingestion_policy: IngestionPolicy,
    connector_policy: ConnectorResourcePolicy,
) -> tuple[dict[str, Any], dict[str, Any]]:
    ing_dict = {
        "allowed_extensions": list(ingestion_policy.allowed_extensions),
        "max_source_bytes": ingestion_policy.max_source_bytes,
        "stream_chunk_bytes": ingestion_policy.stream_chunk_bytes,
        "max_concurrent_ingestions": ingestion_policy.max_concurrent_ingestions,
        "max_upload_seconds": ingestion_policy.max_upload_seconds,
        "idle_chunk_seconds": ingestion_policy.idle_chunk_seconds,
        "max_metadata_header_bytes": ingestion_policy.max_metadata_header_bytes,
        "max_filename_utf8_bytes": ingestion_policy.max_filename_utf8_bytes,
        "min_free_disk_headroom_bytes": ingestion_policy.min_free_disk_headroom_bytes,
        "max_xlsx_entries": ingestion_policy.max_xlsx_entries,
        "max_xlsx_uncompressed_bytes": ingestion_policy.max_xlsx_uncompressed_bytes,
        "max_xlsx_member_uncompressed_bytes": ingestion_policy.max_xlsx_member_uncompressed_bytes,
        "max_xlsx_central_directory_bytes": ingestion_policy.max_xlsx_central_directory_bytes,
        "max_xlsx_compression_ratio": ingestion_policy.max_xlsx_compression_ratio,
        "min_ratio_check_bytes": ingestion_policy.min_ratio_check_bytes,
        "max_xlsx_validation_seconds": ingestion_policy.max_xlsx_validation_seconds,
        "max_xlsx_xml_bytes": ingestion_policy.max_xlsx_xml_bytes,
    }
    conn_dict = {
        "max_concurrent_materializations": connector_policy.max_concurrent_materializations,
        "worker_deadline_seconds": connector_policy.worker_deadline_seconds,
        "worker_kill_grace_seconds": connector_policy.worker_kill_grace_seconds,
        "max_rows": connector_policy.max_rows,
        "max_columns": connector_policy.max_columns,
        "max_cells": connector_policy.max_cells,
        "max_text_utf8_bytes": connector_policy.max_text_utf8_bytes,
        "max_logical_record_bytes": connector_policy.max_logical_record_bytes,
        "max_parquet_bytes": connector_policy.max_parquet_bytes,
        "max_worksheets_inspected": connector_policy.max_worksheets_inspected,
        "max_shared_strings": connector_policy.max_shared_strings,
        "max_shared_string_table_bytes": connector_policy.max_shared_string_table_bytes,
        "max_sheet_row_index": connector_policy.max_sheet_row_index,
        "max_sheet_col_index": connector_policy.max_sheet_col_index,
        "batch_rows": connector_policy.batch_rows,
        "polars_max_threads": connector_policy.polars_max_threads,
        "max_diagnostics": connector_policy.max_diagnostics,
        "max_header_bytes": connector_policy.max_header_bytes,
        "max_worker_output_bytes": connector_policy.max_worker_output_bytes,
    }
    return ing_dict, conn_dict


def _supervise_worker_json_ipc(
    *,
    request_payload: dict[str, Any],
    staging_dir: Path,
    deadline_seconds: float,
    kill_grace_seconds: float,
    polars_max_threads: int,
    max_worker_output_bytes: int,
    cancel_event: threading.Event | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Any | None = None,
    active_pids: list[int] | None = None,
    on_started: Callable[[int], None] | None = None,
) -> tuple[dict[str, Any], float]:
    """Spawn supervised isolated child subprocess, enforce deadline, and decode JSON result."""
    started = time.monotonic()
    req_path = staging_dir / "worker_request.json"
    res_path = staging_dir / "worker_result.json"
    stderr_path = staging_dir / "worker_stderr.log"
    req_path.write_text(json.dumps(request_payload, separators=(",", ":")), encoding="utf-8")

    # Inherit safe runtime env without passing spreadsheet values in CLI argv or env vars.
    child_env = os.environ.copy()
    child_env["POLARS_MAX_THREADS"] = str(polars_max_threads)
    child_env["RAYON_NUM_THREADS"] = str(polars_max_threads)

    with stderr_path.open("wb") as stderr_file:
        proc = subprocess.Popen(  # noqa: S603
            [sys.executable, "-m", worker_module, str(req_path), str(res_path)],
            cwd=str(staging_dir),
            env=child_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=stderr_file,
            shell=False,
        )
        job_handle: int | None = None
        try:
            process_memory_limit_bytes: int | None = None
            if (
                request_payload.get("operation") == "profiling"
                and request_payload["profiling_policy"].get("windows_process_memory_limit_bytes")
                is not None
            ):
                process_memory_limit_bytes = int(
                    request_payload["profiling_policy"]["windows_process_memory_limit_bytes"]
                )
            elif (
                request_payload.get("operation") in {"transformation", "impact_preview"}
                and request_payload["transformation_policy"].get(
                    "windows_process_memory_limit_bytes"
                )
                is not None
            ):
                process_memory_limit_bytes = int(
                    request_payload["transformation_policy"]["windows_process_memory_limit_bytes"]
                )
            elif (
                request_payload.get("operation") == "pipeline_execution"
                and request_payload["pipeline_policy"].get("windows_process_memory_limit_bytes")
                is not None
            ):
                process_memory_limit_bytes = int(
                    request_payload["pipeline_policy"]["windows_process_memory_limit_bytes"]
                )
            job_handle = (
                _attach_win32_kill_on_close_job(
                    proc.pid,
                    process_memory_limit_bytes=process_memory_limit_bytes,
                )
                if proc.pid
                else None
            )
            if on_started is not None and proc.pid is not None:
                on_started(proc.pid)
            operation = request_payload.get("operation")
            release_path: Path | None = None
            if operation == "profiling":
                release_path = staging_dir / ".profiling_job_release"
            elif operation == "transformation":
                release_path = staging_dir / ".transformation_job_release"
            elif operation == "impact_preview":
                release_path = staging_dir / ".impact_preview_job_release"
            elif operation == "pipeline_execution":
                release_path = staging_dir / ".pipeline_job_release"
            if release_path is not None:
                release_path.write_bytes(b"release")
            if active_pids is not None and proc.pid is not None:
                active_pids.append(proc.pid)

            deadline = started + deadline_seconds
            while True:
                if callable(fault_hook):
                    fault_hook("during_worker_running")
                if cancel_event is not None and cancel_event.is_set():
                    _terminate_and_confirm_exit(proc, grace_seconds=kill_grace_seconds)
                    if request_payload.get("operation") == "profiling":
                        raise ProfilingCancelledError(
                            "Profiling worker was cancelled before completion."
                        )
                    if request_payload.get("operation") in {"transformation", "impact_preview"}:
                        raise TransformationCancelledError(
                            "Transformation operation was cancelled before completion."
                        )
                    if request_payload.get("operation") == "pipeline_execution":
                        raise PipelineCancelledError(
                            "Pipeline execution was cancelled before completion."
                        )
                    raise WorkerFailedError("Isolated worker was cancelled by request abort.")

                code = proc.poll()
                if code is not None:
                    break
                if time.monotonic() > deadline:
                    _terminate_and_confirm_exit(proc, grace_seconds=kill_grace_seconds)
                    raise WorkerTimeoutError(
                        "Isolated worker exceeded configured execution deadline."
                    )
                time.sleep(0.03)
        except Exception:
            _terminate_and_confirm_exit(proc, grace_seconds=kill_grace_seconds)
            raise
        finally:
            _close_win32_job(job_handle)

    duration_ms = round((time.monotonic() - started) * 1000.0, 3)

    if not res_path.is_file():
        raise WorkerFailedError(
            "Isolated worker exited without producing a result payload.",
            internal_detail=f"exit_code={code}",
        )
    if res_path.stat().st_size > max_worker_output_bytes:
        raise WorkerFailedError("Isolated worker output payload exceeded maximum allowed size.")

    try:
        parsed = json.loads(
            res_path.read_text(encoding="utf-8"),
            object_pairs_hook=_strict_json_object,
            parse_constant=_reject_non_finite_json,
        )
    except (OSError, json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
        raise WorkerFailedError("Isolated worker returned malformed or unreadable output.") from exc

    if not isinstance(parsed, dict) or not isinstance(parsed.get("ok"), bool):
        raise WorkerFailedError("Isolated worker output protocol violated.")

    if not parsed["ok"]:
        err_code = str(parsed.get("error_code", "WORKER_FAILED"))
        pub_msg = str(parsed.get("public_message", "Isolated worker execution failed."))
        raw_ctx = parsed.get("context")
        ctx = (
            {str(k): v for k, v in raw_ctx.items() if isinstance(v, (str, int, bool))}
            if isinstance(raw_ctx, dict)
            else {}
        )
        if err_code == "CONNECTOR_SELECTION_REQUIRED":
            raise ConnectorSelectionRequiredError(pub_msg, context=ctx)
        if err_code == "CONNECTOR_VALIDATION_FAILED":
            raise ConnectorValidationError(pub_msg, context=ctx)
        if err_code == "INVALID_INPUT":
            raise InvalidInputError(pub_msg, context=ctx)
        if err_code == "DATA_INTEGRITY":
            raise DataIntegrityError(pub_msg, context=ctx)
        if err_code == "PAYLOAD_TOO_LARGE":
            raise PayloadTooLargeError(pub_msg, context=ctx)
        if err_code == "STATE_CONFLICT":
            raise StateConflictError(pub_msg, context=ctx)
        if err_code == "UNSUPPORTED_OPERATION":
            raise UnsupportedOperationError(pub_msg, context=ctx)
        if err_code == "INVALID_TRANSFORMATION_AUTHORIZATION":
            raise InvalidTransformationAuthorizationError(pub_msg, context=ctx)
        if err_code == "TRANSFORMATION_INTEGRITY_FAILED":
            raise TransformationIntegrityFailedError(pub_msg, context=ctx)
        if err_code == "TRANSFORMATION_CANCELLED":
            raise TransformationCancelledError(pub_msg, context=ctx)
        if err_code == "PIPELINE_CANCELLED":
            raise PipelineCancelledError(pub_msg, context=ctx)
        if err_code == "PIPELINE_INTEGRITY_FAILED":
            raise PipelineIntegrityFailedError(pub_msg, context=ctx)
        if err_code == "PROFILING_RESOURCE_LIMIT_EXCEEDED":
            raise ProfilingResourceLimitError(
                pub_msg,
                context={**ctx, "diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
            )
        if err_code == "PROFILING_CANCELLED":
            raise ProfilingCancelledError(pub_msg, context=ctx)
        if err_code == "PROFILING_INVALID_RESULT":
            raise ProfilingInvalidResultError(pub_msg, context=ctx)
        if err_code == "PROFILING_TIMEOUT":
            raise ProfilingTimeoutError(pub_msg, context=ctx)
        if err_code == "PROFILING_WORKER_FAILED":
            raise ProfilingWorkerFailedError(pub_msg, context=ctx)
        raise WorkerFailedError(pub_msg, context=ctx)

    if code != 0:
        raise WorkerFailedError("Isolated worker returned success payload with non-zero exit code.")

    return parsed, duration_ms


def run_isolated_connector_worker(
    *,
    input_path: Path,
    staging_dir: Path,
    target_parquet_path: Path,
    connector_config: ConnectorConfig,
    ingestion_policy: IngestionPolicy,
    connector_policy: ConnectorResourcePolicy,
    cancel_event: threading.Event | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Any | None = None,
    active_pids: list[int] | None = None,
) -> WorkerExecutionOutput:
    """Spawn supervised isolated Python subprocess, enforce wall deadline, and validate output."""
    ing_dict, conn_dict = _serialize_policies(ingestion_policy, connector_policy)
    request_payload = {
        "operation": "materialization",
        "input_path": str(input_path),
        "staging_dir": str(staging_dir),
        "target_parquet_path": str(target_parquet_path),
        "connector_config": connector_config.to_canonical_dict(),
        "ingestion_policy": ing_dict,
        "connector_policy": conn_dict,
    }
    parsed, duration_ms = _supervise_worker_json_ipc(
        request_payload=request_payload,
        staging_dir=staging_dir,
        deadline_seconds=connector_policy.worker_deadline_seconds,
        kill_grace_seconds=connector_policy.worker_kill_grace_seconds,
        polars_max_threads=connector_policy.polars_max_threads,
        max_worker_output_bytes=connector_policy.max_worker_output_bytes,
        cancel_event=cancel_event,
        worker_module=worker_module,
        fault_hook=fault_hook,
        active_pids=active_pids,
    )

    try:
        schema = parsed["schema"]
        schema_fp = str(parsed["schema_fingerprint"])
        row_count = int(parsed["row_count"])
        column_count = int(parsed["column_count"])
        provenance = parsed["provenance"]
        diagnostics = parsed["diagnostics"]
        parquet_bytes = int(parsed["parquet_bytes"])
        rss_raw = parsed.get("sampled_peak_rss_bytes")
        rss_val = (
            int(rss_raw) if isinstance(rss_raw, int) and not isinstance(rss_raw, bool) else None
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise WorkerFailedError("Connector worker output is missing required fields.") from exc

    if (
        not isinstance(schema, dict)
        or not isinstance(provenance, dict)
        or not isinstance(diagnostics, dict)
    ):
        raise WorkerFailedError("Connector worker output field types are invalid.")

    return WorkerExecutionOutput(
        schema=schema,
        schema_fingerprint=schema_fp,
        row_count=row_count,
        column_count=column_count,
        provenance=provenance,
        diagnostics=diagnostics,
        parquet_bytes=parquet_bytes,
        sampled_peak_rss_bytes=rss_val,
        duration_ms=duration_ms,
    )


@dataclass(frozen=True, slots=True)
class ProfilingWorkerOutput:
    """Validated aggregate profile returned by an isolated profiling subprocess."""

    profile: dict[str, Any]
    sampled_peak_rss_bytes: int | None
    duration_ms: float


def run_isolated_profiling_worker(
    *,
    parquet_path: Path,
    staging_dir: Path,
    expected_schema: dict[str, Any],
    expected_row_count: int,
    semantic_configuration: dict[str, Any],
    profiling_policy: dict[str, Any],
    cancel_event: threading.Event | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Any | None = None,
    active_pids: list[int] | None = None,
) -> ProfilingWorkerOutput:
    """Spawn an isolated bounded aggregate profiling subprocess."""
    request_payload = {
        "operation": "profiling",
        "protocol_version": "lh_profile_worker_v1",
        "parquet_path": str(parquet_path),
        "staging_dir": str(staging_dir),
        "expected_schema": expected_schema,
        "expected_row_count": expected_row_count,
        "semantic_configuration": semantic_configuration,
        "profiling_policy": profiling_policy,
    }
    encoded_request = json.dumps(
        request_payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    max_request = int(profiling_policy["max_worker_request_bytes"])
    if len(encoded_request) > max_request:
        raise PayloadTooLargeError(
            "Profiling worker request exceeded configured byte limit.",
            context={"max_worker_request_bytes": max_request},
        )

    try:
        parsed, duration_ms = _supervise_worker_json_ipc(
            request_payload=request_payload,
            staging_dir=staging_dir,
            deadline_seconds=float(profiling_policy["worker_deadline_seconds"]),
            kill_grace_seconds=float(profiling_policy["worker_kill_grace_seconds"]),
            polars_max_threads=int(profiling_policy["polars_max_threads"]),
            max_worker_output_bytes=int(profiling_policy["max_worker_response_bytes"]),
            cancel_event=cancel_event,
            worker_module=worker_module,
            fault_hook=fault_hook,
            active_pids=active_pids,
        )
    except WorkerTimeoutError as exc:
        raise ProfilingTimeoutError(
            "Profiling worker exceeded configured execution deadline."
        ) from exc
    except WorkerFailedError as exc:
        raise ProfilingWorkerFailedError(
            "Profiling worker failed or returned invalid output."
        ) from exc
    if parsed.get("protocol_version") != "lh_profile_worker_v1":
        raise DataIntegrityError("Profiling worker result protocol version is unsupported.")
    profile = parsed.get("profile")
    if not isinstance(profile, dict):
        raise DataIntegrityError("Profiling worker returned an invalid profile result.")
    rss_raw = parsed.get("sampled_peak_rss_bytes")
    rss_value = int(rss_raw) if isinstance(rss_raw, int) and not isinstance(rss_raw, bool) else None
    return ProfilingWorkerOutput(
        profile=profile,
        sampled_peak_rss_bytes=rss_value,
        duration_ms=duration_ms,
    )


@dataclass(frozen=True, slots=True)
class PreviewWorkerOutput:
    """Validated bounded Parquet page output returned by isolated preview worker."""

    actual_total_rows: int
    rows: list[list[str | None]]
    truncated_cells: list[dict[str, Any]]
    worker_budget_trimmed: bool
    sampled_peak_rss_bytes: int | None
    duration_ms: float


def run_isolated_preview_worker(
    *,
    parquet_path: Path,
    staging_dir: Path,
    expected_columns: list[str],
    expected_row_count: int,
    selected_col_indices: list[int],
    offset: int,
    limit: int,
    preview_policy: PreviewResourcePolicy,
    cancel_event: threading.Event | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Any | None = None,
    active_pids: list[int] | None = None,
) -> PreviewWorkerOutput:
    """Spawn supervised isolated preview worker to verify Parquet schema/count and slice rows."""
    policy_dict = {
        "default_rows_per_page": preview_policy.default_rows_per_page,
        "max_rows_per_page": preview_policy.max_rows_per_page,
        "default_columns": preview_policy.default_columns,
        "max_selected_columns": preview_policy.max_selected_columns,
        "max_cells_per_preview": preview_policy.max_cells_per_preview,
        "max_cell_utf8_bytes": preview_policy.max_cell_utf8_bytes,
        "max_response_bytes": preview_policy.max_response_bytes,
        "max_concurrent_previews": preview_policy.max_concurrent_previews,
        "preview_deadline_seconds": preview_policy.preview_deadline_seconds,
        "preview_kill_grace_seconds": preview_policy.preview_kill_grace_seconds,
        "polars_max_threads": preview_policy.polars_max_threads,
        "max_offset": preview_policy.max_offset,
        "max_column_param_bytes": preview_policy.max_column_param_bytes,
        "max_query_params_total": preview_policy.max_query_params_total,
        "max_schema_columns": preview_policy.max_schema_columns,
        "max_provenance_row_ranges": preview_policy.max_provenance_row_ranges,
        "max_worker_output_bytes": preview_policy.max_worker_output_bytes,
    }
    request_payload = {
        "operation": "preview",
        "parquet_path": str(parquet_path),
        "staging_dir": str(staging_dir),
        "expected_columns": expected_columns,
        "expected_row_count": expected_row_count,
        "selected_col_indices": selected_col_indices,
        "offset": offset,
        "limit": limit,
        "preview_policy": policy_dict,
    }
    parsed, duration_ms = _supervise_worker_json_ipc(
        request_payload=request_payload,
        staging_dir=staging_dir,
        deadline_seconds=preview_policy.preview_deadline_seconds,
        kill_grace_seconds=preview_policy.preview_kill_grace_seconds,
        polars_max_threads=preview_policy.polars_max_threads,
        max_worker_output_bytes=preview_policy.max_worker_output_bytes,
        cancel_event=cancel_event,
        worker_module=worker_module,
        fault_hook=fault_hook,
        active_pids=active_pids,
    )
    try:
        actual_total_rows = int(parsed["actual_total_rows"])
        rows = parsed["rows"]
        truncated_cells = parsed["truncated_cells"]
        worker_trimmed = bool(parsed.get("worker_budget_trimmed", False))
        rss_raw = parsed.get("sampled_peak_rss_bytes")
        rss_val = (
            int(rss_raw) if isinstance(rss_raw, int) and not isinstance(rss_raw, bool) else None
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise WorkerFailedError("Preview worker output is missing required fields.") from exc

    if not isinstance(rows, list) or not isinstance(truncated_cells, list):
        raise WorkerFailedError("Preview worker output field types are invalid.")

    return PreviewWorkerOutput(
        actual_total_rows=actual_total_rows,
        rows=rows,
        truncated_cells=truncated_cells,
        worker_budget_trimmed=worker_trimmed,
        sampled_peak_rss_bytes=rss_val,
        duration_ms=duration_ms,
    )


@dataclass(frozen=True, slots=True)
class TransformationWorkerOutput:
    """Validated bounded summary returned by an isolated transformation subprocess."""

    output_representation_version: str
    output_schema: dict[str, Any]
    output_schema_fingerprint: str
    output_byte_size: int
    output_sha256_hex: str
    lineage_strategy: str
    lineage_byte_size: int
    lineage_sha256_hex: str | None
    lineage_payload: dict[str, Any] | None
    disposition: dict[str, int | None]
    sampled_peak_rss_bytes: int | None
    duration_ms: float


def run_isolated_transformation_worker(
    *,
    parquet_path: Path,
    staging_dir: Path,
    output_parquet_path: Path,
    lineage_parquet_path: Path,
    input_schema: dict[str, Any],
    configuration: dict[str, Any],
    input_identity: dict[str, Any],
    explicit_confirmation: bool,
    transformation_policy: dict[str, Any],
    cancel_event: threading.Event | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Any | None = None,
    active_pids: list[int] | None = None,
) -> TransformationWorkerOutput:
    """Spawn an isolated supervised subprocess executing one verified transformation."""
    request_payload = {
        "operation": "transformation",
        "protocol_version": "lh_transform_worker_v1",
        "parquet_path": str(parquet_path),
        "staging_dir": str(staging_dir),
        "output_parquet_path": str(output_parquet_path),
        "lineage_parquet_path": str(lineage_parquet_path),
        "input_schema": input_schema,
        "configuration": configuration,
        "input_identity": input_identity,
        "explicit_confirmation": explicit_confirmation,
        "transformation_policy": transformation_policy,
    }
    parsed, duration_ms = _supervise_worker_json_ipc(
        request_payload=request_payload,
        staging_dir=staging_dir,
        deadline_seconds=float(transformation_policy["worker_deadline_seconds"]),
        kill_grace_seconds=float(transformation_policy["worker_kill_grace_seconds"]),
        polars_max_threads=int(transformation_policy["polars_max_threads"]),
        max_worker_output_bytes=int(transformation_policy["max_worker_output_bytes"]),
        cancel_event=cancel_event,
        worker_module=worker_module,
        fault_hook=fault_hook,
        active_pids=active_pids,
    )
    if parsed.get("protocol_version") != "lh_transform_worker_v1":
        raise WorkerFailedError("Transformation worker returned unsupported protocol version.")

    try:
        out_rep = str(parsed["output_representation_version"])
        out_schema = parsed["output_schema"]
        out_schema_fp = str(parsed["output_schema_fingerprint"])
        out_size = int(parsed["output_byte_size"])
        out_sha = str(parsed["output_sha256_hex"])
        lin_strat = str(parsed["lineage_strategy"])
        lin_size = int(parsed["lineage_byte_size"])
        lin_sha = (
            str(parsed["lineage_sha256_hex"])
            if parsed.get("lineage_sha256_hex") is not None
            else None
        )
        lin_payload = parsed.get("lineage_payload")
        disp = parsed["disposition"]
        rss_raw = parsed.get("sampled_peak_rss_bytes")
        rss_val = (
            int(rss_raw) if isinstance(rss_raw, int) and not isinstance(rss_raw, bool) else None
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise WorkerFailedError("Transformation worker output is missing required fields.") from exc

    if not isinstance(out_schema, dict) or not isinstance(disp, dict):
        raise WorkerFailedError("Transformation worker output schema or disposition is invalid.")
    if lin_payload is not None and not isinstance(lin_payload, dict):
        raise WorkerFailedError("Transformation worker lineage_payload must be a dict or null.")

    return TransformationWorkerOutput(
        output_representation_version=out_rep,
        output_schema=out_schema,
        output_schema_fingerprint=out_schema_fp,
        output_byte_size=out_size,
        output_sha256_hex=out_sha,
        lineage_strategy=lin_strat,
        lineage_byte_size=lin_size,
        lineage_sha256_hex=lin_sha,
        lineage_payload=lin_payload,
        disposition={
            str(k): int(v) if isinstance(v, int) and not isinstance(v, bool) else None
            for k, v in disp.items()
        },
        sampled_peak_rss_bytes=rss_val,
        duration_ms=duration_ms,
    )


@dataclass(frozen=True, slots=True)
class ImpactPreviewWorkerOutput:
    """Validated bounded impact preview summary returned by isolated worker."""

    summary: dict[str, Any]
    predicted_output_schema: dict[str, Any]
    execution_identity_fingerprint: str
    warnings: tuple[str, ...]
    limitations: tuple[str, ...]
    sampled_peak_rss_bytes: int | None
    duration_ms: float


def run_isolated_impact_preview_worker(
    *,
    parquet_path: Path,
    staging_dir: Path,
    input_schema: dict[str, Any],
    configuration: dict[str, Any],
    input_identity: dict[str, Any],
    transformation_policy: dict[str, Any],
    cancel_event: threading.Event | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Any | None = None,
    active_pids: list[int] | None = None,
) -> ImpactPreviewWorkerOutput:
    """Spawn an isolated supervised subprocess computing a read-only impact preview."""
    request_payload = {
        "operation": "impact_preview",
        "protocol_version": "lh_impact_preview_worker_v1",
        "parquet_path": str(parquet_path),
        "staging_dir": str(staging_dir),
        "input_schema": input_schema,
        "configuration": configuration,
        "input_identity": input_identity,
        "transformation_policy": transformation_policy,
    }
    parsed, duration_ms = _supervise_worker_json_ipc(
        request_payload=request_payload,
        staging_dir=staging_dir,
        deadline_seconds=float(transformation_policy["worker_deadline_seconds"]),
        kill_grace_seconds=float(transformation_policy["worker_kill_grace_seconds"]),
        polars_max_threads=int(transformation_policy["polars_max_threads"]),
        max_worker_output_bytes=int(transformation_policy["max_worker_output_bytes"]),
        cancel_event=cancel_event,
        worker_module=worker_module,
        fault_hook=fault_hook,
        active_pids=active_pids,
    )
    if parsed.get("protocol_version") != "lh_impact_preview_worker_v1":
        raise WorkerFailedError("Impact preview worker returned unsupported protocol version.")

    summary = parsed.get("summary")
    pred_schema = parsed.get("predicted_output_schema")
    exec_fp = parsed.get("execution_identity_fingerprint")
    raw_warn = parsed.get("warnings")
    raw_lim = parsed.get("limitations")
    rss_raw = parsed.get("sampled_peak_rss_bytes")
    if (
        not isinstance(summary, dict)
        or not isinstance(pred_schema, dict)
        or not isinstance(exec_fp, str)
        or not isinstance(raw_warn, list)
        or not isinstance(raw_lim, list)
    ):
        raise WorkerFailedError("Impact preview worker returned malformed payload fields.")
    rss_val = int(rss_raw) if isinstance(rss_raw, int) and not isinstance(rss_raw, bool) else None
    return ImpactPreviewWorkerOutput(
        summary=summary,
        predicted_output_schema=pred_schema,
        execution_identity_fingerprint=exec_fp,
        warnings=tuple(str(w) for w in raw_warn),
        limitations=tuple(str(lim) for lim in raw_lim),
        sampled_peak_rss_bytes=rss_val,
        duration_ms=duration_ms,
    )


@dataclass(frozen=True, slots=True)
class PipelineWorkerOutput:
    """Validated bounded summary returned by an isolated pipeline execution worker."""

    output_representation_version: str
    output_schema: dict[str, Any]
    output_schema_fingerprint: str
    output_byte_size: int
    output_sha256_hex: str
    provenance: dict[str, Any]
    sidecar_lineages: tuple[dict[str, Any], ...]
    sampled_peak_rss_bytes: int | None
    duration_ms: float
    quality_contract_result: QualityContractResult | None = None
    evidence_files: tuple[dict[str, Any], ...] = ()


def run_isolated_pipeline_worker(
    *,
    parquet_path: Path,
    staging_dir: Path,
    output_parquet_path: Path,
    pipeline_version: dict[str, Any],
    input_schema: dict[str, Any],
    input_identity: dict[str, Any],
    pipeline_policy: dict[str, Any],
    cancel_event: threading.Event | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Any | None = None,
    active_pids: list[int] | None = None,
    on_started: Callable[[int], None] | None = None,
    approved_column_mapping: dict[str, str] | None = None,
) -> PipelineWorkerOutput:
    """Spawn an isolated supervised subprocess executing a full linear pipeline."""
    request_payload: dict[str, Any] = {
        "operation": "pipeline_execution",
        "protocol_version": "lh_pipeline_worker_v1",
        "parquet_path": str(parquet_path),
        "staging_dir": str(staging_dir),
        "output_parquet_path": str(output_parquet_path),
        "pipeline_version": pipeline_version,
        "input_schema": input_schema,
        "input_identity": input_identity,
        "pipeline_policy": pipeline_policy,
    }
    if approved_column_mapping is not None:
        request_payload["approved_column_mapping"] = dict(approved_column_mapping)
    parsed, duration_ms = _supervise_worker_json_ipc(
        request_payload=request_payload,
        staging_dir=staging_dir,
        deadline_seconds=float(pipeline_policy["worker_deadline_seconds"]),
        kill_grace_seconds=float(pipeline_policy["worker_kill_grace_seconds"]),
        polars_max_threads=int(pipeline_policy["polars_max_threads"]),
        max_worker_output_bytes=int(pipeline_policy["max_worker_output_bytes"]),
        cancel_event=cancel_event,
        worker_module=worker_module,
        fault_hook=fault_hook,
        active_pids=active_pids,
        on_started=on_started,
    )
    if parsed.get("protocol_version") != "lh_pipeline_worker_v1":
        raise WorkerFailedError("Pipeline worker returned unsupported protocol version.")

    try:
        out_rep = str(parsed["output_representation_version"])
        out_schema = parsed["output_schema"]
        out_schema_fp = str(parsed["output_schema_fingerprint"])
        out_size = int(parsed["output_byte_size"])
        out_sha = str(parsed["output_sha256_hex"])
        provenance = parsed["provenance"]
        sidecars_raw = parsed["sidecar_lineages"]
        rss_raw = parsed.get("sampled_peak_rss_bytes")
        rss_val = (
            int(rss_raw) if isinstance(rss_raw, int) and not isinstance(rss_raw, bool) else None
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise WorkerFailedError("Pipeline worker output is missing required fields.") from exc

    if (
        not isinstance(out_schema, dict)
        or not isinstance(provenance, dict)
        or not isinstance(sidecars_raw, list)
        or not all(isinstance(item, dict) for item in sidecars_raw)
    ):
        raise WorkerFailedError("Pipeline worker output field types are invalid.")

    quality_raw = parsed.get("quality_contract_result")
    if quality_raw is None:
        quality_result = None
    else:
        try:
            quality_result = QualityContractResult.from_mapping(quality_raw)
        except LighthouseError as exc:
            raise WorkerFailedError(
                "Pipeline worker returned an invalid quality contract result."
            ) from exc

    evidence_raw = parsed.get("evidence_files", [])
    if not isinstance(evidence_raw, list) or not all(
        isinstance(item, dict) for item in evidence_raw
    ):
        raise WorkerFailedError("Pipeline worker evidence_files field is invalid.")

    return PipelineWorkerOutput(
        output_representation_version=out_rep,
        output_schema=out_schema,
        output_schema_fingerprint=out_schema_fp,
        output_byte_size=out_size,
        output_sha256_hex=out_sha,
        provenance=provenance,
        sidecar_lineages=tuple(sidecars_raw),
        sampled_peak_rss_bytes=rss_val,
        duration_ms=duration_ms,
        quality_contract_result=quality_result,
        evidence_files=tuple(evidence_raw),
    )


def _attach_win32_kill_on_close_job(
    pid: int,
    *,
    process_memory_limit_bytes: int | None = None,
) -> int | None:
    """Bind child PID on Windows to an anonymous KILL_ON_CLOSE Job Object if permitted."""
    if sys.platform != "win32" or pid <= 0:
        return None
    import ctypes
    from ctypes import wintypes

    class _IO_COUNTERS(ctypes.Structure):
        _fields_ = [
            ("ReadOperationCount", ctypes.c_uint64),
            ("WriteOperationCount", ctypes.c_uint64),
            ("OtherOperationCount", ctypes.c_uint64),
            ("ReadTransferCount", ctypes.c_uint64),
            ("WriteTransferCount", ctypes.c_uint64),
            ("OtherTransferCount", ctypes.c_uint64),
        ]

    class _JOB_BASIC_LIMIT_INFO(ctypes.Structure):
        _fields_ = [
            ("PerProcessUserTimeLimit", ctypes.c_int64),
            ("PerJobUserTimeLimit", ctypes.c_int64),
            ("LimitFlags", wintypes.DWORD),
            ("MinimumWorkingSetSize", ctypes.c_size_t),
            ("MaximumWorkingSetSize", ctypes.c_size_t),
            ("ActiveProcessLimit", wintypes.DWORD),
            ("Affinity", ctypes.c_size_t),
            ("PriorityClass", wintypes.DWORD),
            ("SchedulingClass", wintypes.DWORD),
        ]

    class _JOB_EXTENDED_LIMIT_INFO(ctypes.Structure):
        _fields_ = [
            ("BasicLimitInformation", _JOB_BASIC_LIMIT_INFO),
            ("IoInfo", _IO_COUNTERS),
            ("ProcessMemoryLimit", ctypes.c_size_t),
            ("JobMemoryLimit", ctypes.c_size_t),
            ("PeakProcessMemoryUsed", ctypes.c_size_t),
            ("PeakJobMemoryUsed", ctypes.c_size_t),
        ]

    kernel32 = ctypes.windll.kernel32
    kernel32.CreateJobObjectW.argtypes = [wintypes.LPVOID, wintypes.LPCWSTR]
    kernel32.CreateJobObjectW.restype = wintypes.HANDLE
    kernel32.SetInformationJobObject.argtypes = [
        wintypes.HANDLE,
        ctypes.c_int,
        wintypes.LPVOID,
        wintypes.DWORD,
    ]
    kernel32.SetInformationJobObject.restype = wintypes.BOOL
    kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel32.OpenProcess.restype = wintypes.HANDLE
    kernel32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    kernel32.AssignProcessToJobObject.restype = wintypes.BOOL
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel32.CloseHandle.restype = wintypes.BOOL

    job_handle = kernel32.CreateJobObjectW(None, None)
    if not job_handle:
        return None
    proc_handle = None
    try:
        info = _JOB_EXTENDED_LIMIT_INFO()
        info.BasicLimitInformation.LimitFlags = 0x2000  # JOB_OBJECT_LIMIT_KILL_ON_CLOSE
        if process_memory_limit_bytes is not None:
            info.BasicLimitInformation.LimitFlags |= 0x100  # JOB_OBJECT_LIMIT_PROCESS_MEMORY
            info.ProcessMemoryLimit = process_memory_limit_bytes
        if not kernel32.SetInformationJobObject(
            job_handle, 9, ctypes.byref(info), ctypes.sizeof(info)
        ):
            kernel32.CloseHandle(job_handle)
            return None
        # PROCESS_SET_QUOTA (0x0100) | PROCESS_TERMINATE (0x0001)
        proc_handle = kernel32.OpenProcess(0x0101, False, pid)
        if not proc_handle or not kernel32.AssignProcessToJobObject(job_handle, proc_handle):
            kernel32.CloseHandle(job_handle)
            return None
        return int(job_handle)
    except Exception:  # noqa: BLE001
        kernel32.CloseHandle(job_handle)
        return None
    finally:
        if proc_handle:
            kernel32.CloseHandle(proc_handle)


def _close_win32_job(job_handle: int | None) -> None:
    if sys.platform != "win32" or not job_handle:
        return
    import ctypes
    from ctypes import wintypes

    kernel32 = ctypes.windll.kernel32
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel32.CloseHandle.restype = wintypes.BOOL
    kernel32.CloseHandle(wintypes.HANDLE(job_handle))


_ = field  # keep dataclass import parity clean
