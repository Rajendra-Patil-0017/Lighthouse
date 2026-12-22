"""Isolated connector subprocess entrypoint invoked by the supervised parent runner."""

from __future__ import annotations

import json
import os
import sys
import traceback
from pathlib import Path
from typing import Any, Literal, cast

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
    policy_block = (
        req.get("pipeline_policy")
        or req.get("transformation_policy")
        or req.get("profiling_policy")
        or req.get("preview_policy")
        or req.get("connector_policy")
        or {}
    )
    polars_threads = int(policy_block.get("polars_max_threads", 2))
    os.environ["POLARS_MAX_THREADS"] = str(max(1, polars_threads))
    os.environ["RAYON_NUM_THREADS"] = str(max(1, polars_threads))

    from lighthouse_engine.config import (
        ConnectorResourcePolicy,
        IngestionPolicy,
        PreviewResourcePolicy,
    )
    from lighthouse_engine.domain.connectors import ConnectorConfig
    from lighthouse_engine.errors import LighthouseError, ProfilingResourceLimitError
    from lighthouse_engine.infrastructure.connectors.csv_connector import extract_csv_to_parquet
    from lighthouse_engine.infrastructure.connectors.preview_reader import (
        read_verified_parquet_preview_page,
    )
    from lighthouse_engine.infrastructure.connectors.xlsx_connector import extract_xlsx_to_parquet

    try:
        if req.get("operation") == "pipeline_execution":
            import polars as pl

            from lighthouse_engine.domain.identifiers import (
                ArtifactId,
                DatasetId,
                MaterializationId,
                SnapshotId,
            )
            from lighthouse_engine.domain.pipelines import (
                PipelineVersionDefinition,
                transformation_schema_from_mapping,
            )
            from lighthouse_engine.domain.transformations import (
                CANONICAL_REPRESENTATION_VERSION,
                TransformationInputIdentity,
            )
            from lighthouse_engine.errors import PayloadTooLargeError
            from lighthouse_engine.infrastructure.pipelines import (
                execute_linear_pipeline,
                write_pipeline_outputs_in_staging,
            )

            p_policy = req["pipeline_policy"]
            release_path = staging_dir / ".pipeline_job_release"
            deadline = __import__("time").monotonic() + 30.0
            while not release_path.is_file():
                if __import__("time").monotonic() > deadline:
                    raise LighthouseError(
                        "Pipeline worker startup handshake timed out.",
                        internal_detail="startup_handshake",
                    )
                __import__("time").sleep(0.01)

            if req.get("protocol_version") != "lh_pipeline_worker_v1":
                raise LighthouseError(
                    "Unsupported pipeline worker protocol.",
                    internal_detail="protocol_version",
                )

            parquet_path = Path(req["parquet_path"])
            out_parquet_path = Path(req["output_parquet_path"])

            preflight_schema = pl.read_parquet_schema(parquet_path)
            if len(preflight_schema) > int(p_policy["max_columns"]):
                raise PayloadTooLargeError(
                    "Canonical input exceeds configured column limit for pipeline execution.",
                    context={"max_columns": int(p_policy["max_columns"])},
                )
            lf = pl.scan_parquet(parquet_path)
            actual_rows = int(lf.select(pl.len()).collect().item())
            if actual_rows > int(p_policy["max_rows"]):
                raise PayloadTooLargeError(
                    "Canonical input exceeds configured row limit for pipeline execution.",
                    context={"max_rows": int(p_policy["max_rows"])},
                )
            if actual_rows * len(preflight_schema) > int(p_policy["max_cells"]):
                raise PayloadTooLargeError(
                    "Canonical input exceeds configured cell limit for pipeline execution.",
                    context={"max_cells": int(p_policy["max_cells"])},
                )
            byte_exprs = [
                pl.nth(idx).str.len_bytes().cast(pl.UInt64).sum()
                for idx in range(len(preflight_schema))
            ]
            decoded_bytes = (
                sum(int(v) for v in lf.select(*byte_exprs).collect().row(0)) if byte_exprs else 0
            )
            if decoded_bytes > int(p_policy["max_decoded_utf8_bytes"]):
                raise PayloadTooLargeError(
                    "Canonical input exceeds decoded UTF-8 byte limit for pipeline execution.",
                    context={"max_decoded_utf8_bytes": int(p_policy["max_decoded_utf8_bytes"])},
                )

            in_schema = transformation_schema_from_mapping(req["input_schema"])
            if in_schema.representation_version != CANONICAL_REPRESENTATION_VERSION:
                raise LighthouseError(
                    "Unsupported pipeline input schema version.",
                    internal_detail="input_representation_version",
                )
            pipeline_version = PipelineVersionDefinition.from_mapping(req["pipeline_version"])
            id_raw = req["input_identity"]
            in_identity = TransformationInputIdentity(
                dataset_id=DatasetId(str(id_raw["dataset_id"])),
                input_artifact_id=ArtifactId(str(id_raw["input_artifact_id"])),
                input_artifact_sha256=str(id_raw["input_artifact_sha256"]),
                input_representation_version=str(id_raw["input_representation_version"]),
                input_schema_fingerprint=str(id_raw["input_schema_fingerprint"]),
                source_snapshot_id=SnapshotId(str(id_raw["source_snapshot_id"])),
                source_materialization_id=MaterializationId(
                    str(id_raw["source_materialization_id"])
                ),
            )

            in_frame = pl.read_parquet(parquet_path)
            raw_mapping = req.get("approved_column_mapping")
            if raw_mapping is not None:
                if not isinstance(raw_mapping, dict) or not all(
                    isinstance(k, str) and isinstance(v, str) for k, v in raw_mapping.items()
                ):
                    raise ValueError("Invalid approved_column_mapping in worker request.")
                if set(raw_mapping.keys()) != set(in_frame.columns):
                    raise ValueError(
                        "approved_column_mapping does not match incoming Parquet columns."
                    )
                if len(set(raw_mapping.values())) != len(raw_mapping):
                    raise ValueError("approved_column_mapping target columns are not unique.")
                expected_order = [col.name for col in in_schema.columns]
                if set(raw_mapping.values()) != set(expected_order):
                    raise ValueError(
                        "approved_column_mapping targets disagree with mapped input schema."
                    )
                in_frame = in_frame.rename(raw_mapping).select(expected_order)
            pip_result = execute_linear_pipeline(
                in_frame,
                pipeline_version=pipeline_version,
                input_schema=in_schema,
                input_identity=in_identity,
                max_steps=int(p_policy["max_steps"]),
                max_rows=int(p_policy["max_rows"]),
                max_columns=int(p_policy["max_columns"]),
                max_cells=int(p_policy["max_cells"]),
                max_decoded_utf8_bytes=int(p_policy["max_decoded_utf8_bytes"]),
                max_inline_lineage_rows=int(p_policy["max_inline_lineage_rows"]),
                max_lineage_bytes=int(p_policy["max_lineage_bytes"]),
            )
            from lighthouse_engine.infrastructure.pipelines import (
                StagedStepLineageFile,
                write_pipeline_v2_evidence_in_staging,
            )

            v2_eval = pip_result.quality_contract_v2_evaluation
            staged_evidence = (
                write_pipeline_v2_evidence_in_staging(
                    v2_eval,
                    staging_dir=staging_dir,
                    max_evidence_parquet_bytes=int(p_policy["max_lineage_parquet_bytes"]),
                )
                if v2_eval is not None
                else ()
            )
            staged_sidecars: tuple[StagedStepLineageFile, ...] = ()
            if v2_eval is not None and not v2_eval.result.publishable:
                out_size = 0
                out_sha = ""
            else:
                out_size, out_sha, staged_sidecars = write_pipeline_outputs_in_staging(
                    pip_result,
                    staging_dir=staging_dir,
                    output_parquet_path=out_parquet_path,
                    max_output_parquet_bytes=int(p_policy["max_output_parquet_bytes"]),
                    max_lineage_parquet_bytes=int(p_policy["max_lineage_parquet_bytes"]),
                )
            _write_result_atomically(
                res_path,
                {
                    "ok": True,
                    "protocol_version": "lh_pipeline_worker_v1",
                    "output_representation_version": (
                        pip_result.output_schema.representation_version
                    ),
                    "output_schema": pip_result.output_schema.to_canonical_dict(),
                    "output_schema_fingerprint": pip_result.output_schema.schema_fingerprint(),
                    "output_byte_size": out_size,
                    "output_sha256_hex": out_sha,
                    "provenance": pip_result.provenance.to_canonical_dict(),
                    "quality_contract_result": (
                        pip_result.quality_contract_result.to_canonical_dict()
                        if pip_result.quality_contract_result is not None
                        else None
                    ),
                    "sidecar_lineages": [
                        {
                            "step_index": sc.step_index,
                            "step_id": sc.step_id,
                            "staged_relpath": sc.staged_relpath,
                            "byte_size": sc.byte_size,
                            "sha256_hex": sc.sha256_hex,
                        }
                        for sc in staged_sidecars
                    ],
                    "evidence_files": [
                        {
                            "evidence_role": ev.evidence_role,
                            "staged_relpath": ev.staged_relpath,
                            "byte_size": ev.byte_size,
                            "sha256_hex": ev.sha256_hex,
                        }
                        for ev in staged_evidence
                    ],
                    "sampled_peak_rss_bytes": _sample_self_peak_rss_bytes(),
                },
            )
            return 0

        if req.get("operation") == "impact_preview":
            import polars as pl

            from lighthouse_engine.domain.identifiers import (
                ArtifactId,
                DatasetId,
                MaterializationId,
                SnapshotId,
            )
            from lighthouse_engine.domain.transformations import (
                CANONICAL_REPRESENTATION_VERSION,
                TransformationColumnType,
                TransformationConfiguration,
                TransformationInputIdentity,
                TransformationLogicalType,
                TransformationSchema,
                TransformationSchemaColumn,
            )
            from lighthouse_engine.errors import PayloadTooLargeError
            from lighthouse_engine.infrastructure.transformations import (
                simulate_transformation_impact,
            )

            tx_policy = req["transformation_policy"]
            release_path = staging_dir / ".impact_preview_job_release"
            deadline = __import__("time").monotonic() + 30.0
            while not release_path.is_file():
                if __import__("time").monotonic() > deadline:
                    raise LighthouseError(
                        "Impact preview worker startup handshake timed out.",
                        internal_detail="startup_handshake",
                    )
                __import__("time").sleep(0.01)

            if req.get("protocol_version") != "lh_impact_preview_worker_v1":
                raise LighthouseError(
                    "Unsupported impact preview worker protocol.",
                    internal_detail="protocol_version",
                )

            parquet_path = Path(req["parquet_path"])
            preflight_schema = pl.read_parquet_schema(parquet_path)
            if len(preflight_schema) > int(tx_policy["max_columns"]):
                raise PayloadTooLargeError(
                    "Canonical input exceeds configured column limit for impact preview.",
                    context={"max_columns": int(tx_policy["max_columns"])},
                )
            lf = pl.scan_parquet(parquet_path)
            actual_rows = int(lf.select(pl.len()).collect().item())
            if actual_rows > int(tx_policy["max_rows"]):
                raise PayloadTooLargeError(
                    "Canonical input exceeds configured row limit for impact preview.",
                    context={"max_rows": int(tx_policy["max_rows"])},
                )
            if actual_rows * len(preflight_schema) > int(tx_policy["max_cells"]):
                raise PayloadTooLargeError(
                    "Canonical input exceeds configured cell limit for impact preview.",
                    context={"max_cells": int(tx_policy["max_cells"])},
                )
            byte_exprs = [
                pl.nth(idx).str.len_bytes().cast(pl.UInt64).sum()
                for idx in range(len(preflight_schema))
            ]
            decoded_bytes = (
                sum(int(v) for v in lf.select(*byte_exprs).collect().row(0)) if byte_exprs else 0
            )
            if decoded_bytes > int(tx_policy["max_decoded_utf8_bytes"]):
                raise PayloadTooLargeError(
                    "Canonical input exceeds decoded UTF-8 byte limit for impact preview.",
                    context={"max_decoded_utf8_bytes": int(tx_policy["max_decoded_utf8_bytes"])},
                )

            schema_raw = req["input_schema"]
            schema_cols = tuple(
                TransformationSchemaColumn(
                    name=str(c["name"]),
                    position=int(c["position"]),
                    column_type=TransformationColumnType(
                        TransformationLogicalType(
                            str(
                                (c["column_type"] if isinstance(c.get("column_type"), dict) else c)[
                                    "logical_type"
                                ]
                            )
                        ),
                        precision=(
                            c["column_type"] if isinstance(c.get("column_type"), dict) else c
                        ).get("precision"),
                        scale=(
                            c["column_type"] if isinstance(c.get("column_type"), dict) else c
                        ).get("scale"),
                    ),
                    nullable=bool(c.get("nullable", True)),
                    source_column_ref=c.get("source_column_ref"),
                )
                for c in schema_raw["columns"]
            )
            in_schema = TransformationSchema(
                columns=schema_cols,
                representation_version=str(schema_raw["representation_version"]),
            )
            if in_schema.representation_version != CANONICAL_REPRESENTATION_VERSION:
                raise LighthouseError(
                    "Unsupported transformation input schema version.",
                    internal_detail="input_representation_version",
                )

            tx_config = TransformationConfiguration.from_mapping(req["configuration"])
            id_raw = req["input_identity"]
            in_identity = TransformationInputIdentity(
                dataset_id=DatasetId(str(id_raw["dataset_id"])),
                input_artifact_id=ArtifactId(str(id_raw["input_artifact_id"])),
                input_artifact_sha256=str(id_raw["input_artifact_sha256"]),
                input_representation_version=str(id_raw["input_representation_version"]),
                input_schema_fingerprint=str(id_raw["input_schema_fingerprint"]),
                source_snapshot_id=SnapshotId(str(id_raw["source_snapshot_id"])),
                source_materialization_id=MaterializationId(
                    str(id_raw["source_materialization_id"])
                ),
            )

            in_frame = pl.read_parquet(parquet_path)
            summary, pred_schema, exec_id_fp, warnings, limitations = (
                simulate_transformation_impact(
                    in_frame,
                    input_schema=in_schema,
                    configuration=tx_config,
                    input_identity=in_identity,
                    max_rows=int(tx_policy["max_rows"]),
                    max_columns=int(tx_policy["max_columns"]),
                    max_cells=int(tx_policy["max_cells"]),
                    max_decoded_utf8_bytes=int(tx_policy["max_decoded_utf8_bytes"]),
                    max_inline_lineage_rows=int(tx_policy["max_inline_lineage_rows"]),
                    max_lineage_bytes=int(tx_policy["max_lineage_bytes"]),
                )
            )
            _write_result_atomically(
                res_path,
                {
                    "ok": True,
                    "protocol_version": "lh_impact_preview_worker_v1",
                    "summary": summary.to_canonical_dict(),
                    "predicted_output_schema": pred_schema.to_canonical_dict(),
                    "execution_identity_fingerprint": exec_id_fp,
                    "warnings": list(warnings),
                    "limitations": list(limitations),
                    "sampled_peak_rss_bytes": _sample_self_peak_rss_bytes(),
                },
            )
            return 0

        if req.get("operation") == "transformation":
            import polars as pl

            from lighthouse_engine.domain.identifiers import (
                ArtifactId,
                DatasetId,
                MaterializationId,
                SnapshotId,
            )
            from lighthouse_engine.domain.transformations import (
                CANONICAL_REPRESENTATION_VERSION,
                TransformationAuthorizationBinding,
                TransformationColumnType,
                TransformationConfiguration,
                TransformationInputIdentity,
                TransformationLogicalType,
                TransformationSchema,
                TransformationSchemaColumn,
            )
            from lighthouse_engine.infrastructure.transformations import (
                execute_transformation,
                write_and_verify_sidecar_lineage_parquet,
                write_and_verify_typed_parquet,
            )

            tx_policy = req["transformation_policy"]
            release_path = staging_dir / ".transformation_job_release"
            deadline = __import__("time").monotonic() + 30.0
            while not release_path.is_file():
                if __import__("time").monotonic() > deadline:
                    raise LighthouseError(
                        "Transformation worker startup handshake timed out.",
                        internal_detail="startup_handshake",
                    )
                __import__("time").sleep(0.01)

            if req.get("protocol_version") != "lh_transform_worker_v1":
                raise LighthouseError(
                    "Unsupported transformation worker protocol.",
                    internal_detail="protocol_version",
                )

            parquet_path = Path(req["parquet_path"])
            out_parquet_path = Path(req["output_parquet_path"])
            lineage_parquet_path = Path(req["lineage_parquet_path"])

            schema_raw = req["input_schema"]
            schema_cols = tuple(
                TransformationSchemaColumn(
                    name=str(c["name"]),
                    position=int(c["position"]),
                    column_type=TransformationColumnType(
                        TransformationLogicalType(
                            str(
                                (c["column_type"] if isinstance(c.get("column_type"), dict) else c)[
                                    "logical_type"
                                ]
                            )
                        ),
                        precision=(
                            c["column_type"] if isinstance(c.get("column_type"), dict) else c
                        ).get("precision"),
                        scale=(
                            c["column_type"] if isinstance(c.get("column_type"), dict) else c
                        ).get("scale"),
                    ),
                    nullable=bool(c.get("nullable", True)),
                    source_column_ref=c.get("source_column_ref"),
                )
                for c in schema_raw["columns"]
            )
            in_schema = TransformationSchema(
                columns=schema_cols,
                representation_version=str(schema_raw["representation_version"]),
            )
            if in_schema.representation_version != CANONICAL_REPRESENTATION_VERSION:
                raise LighthouseError(
                    "Unsupported transformation input schema version.",
                    internal_detail="input_representation_version",
                )

            tx_config = TransformationConfiguration.from_mapping(req["configuration"])
            id_raw = req["input_identity"]
            in_identity = TransformationInputIdentity(
                dataset_id=DatasetId(str(id_raw["dataset_id"])),
                input_artifact_id=ArtifactId(str(id_raw["input_artifact_id"])),
                input_artifact_sha256=str(id_raw["input_artifact_sha256"]),
                input_representation_version=str(id_raw["input_representation_version"]),
                input_schema_fingerprint=str(id_raw["input_schema_fingerprint"]),
                source_snapshot_id=SnapshotId(str(id_raw["source_snapshot_id"])),
                source_materialization_id=MaterializationId(
                    str(id_raw["source_materialization_id"])
                ),
            )
            auth_binding = TransformationAuthorizationBinding.create(
                input_identity=in_identity,
                configuration=tx_config,
                explicit_confirmation=bool(req["explicit_confirmation"]),
            )

            in_frame = pl.read_parquet(parquet_path)
            tx_result = execute_transformation(
                in_frame,
                input_schema=in_schema,
                configuration=tx_config,
                input_identity=in_identity,
                authorization_binding=auth_binding,
                max_rows=int(tx_policy["max_rows"]),
                max_columns=int(tx_policy["max_columns"]),
                max_cells=int(tx_policy["max_cells"]),
                max_decoded_utf8_bytes=int(tx_policy["max_decoded_utf8_bytes"]),
                max_inline_lineage_rows=int(tx_policy["max_inline_lineage_rows"]),
                max_lineage_bytes=int(tx_policy["max_lineage_bytes"]),
            )

            out_size, out_sha = write_and_verify_typed_parquet(
                expected_frame=tx_result.transformed_frame,
                expected_schema=tx_result.output_schema,
                output_parquet_path=out_parquet_path,
                max_output_parquet_bytes=int(tx_policy["max_output_parquet_bytes"]),
            )

            lineage_strategy = tx_result.lineage_contract.lineage_strategy
            lineage_json_obj: dict[str, Any] | None = None
            lin_size = 0
            lin_sha: str | None = None
            if lineage_strategy == "bounded_sidecar_artifact":
                if tx_result.duplicate_lineage_evidence is None:
                    raise LighthouseError("Missing complete sidecar duplicate lineage evidence.")
                lin_size, lin_sha = write_and_verify_sidecar_lineage_parquet(
                    input_frame=in_frame,
                    output_frame=tx_result.transformed_frame,
                    lineage_contract=tx_result.lineage_contract,
                    evidence=tx_result.duplicate_lineage_evidence,
                    lineage_parquet_path=lineage_parquet_path,
                    max_lineage_parquet_bytes=int(tx_policy["max_lineage_parquet_bytes"]),
                )
            elif lineage_strategy == "explicit_survivor_map":
                lineage_json_obj = {
                    "lineage_strategy": lineage_strategy,
                    "parent_row_count": tx_result.lineage_contract.parent_row_count,
                    "retained_row_count": tx_result.lineage_contract.retained_row_count,
                    "removed_row_count": tx_result.lineage_contract.removed_row_count,
                    "retained_input_ordinals": list(
                        tx_result.lineage_contract.retained_input_ordinals or ()
                    ),
                    "mappings": [
                        {
                            "removed_input_ordinal": m.removed_input_ordinal,
                            "survivor_input_ordinal": m.survivor_input_ordinal,
                        }
                        for m in tx_result.lineage_contract.sample_or_bounded_mappings
                    ],
                }
            else:
                lineage_json_obj = {
                    "lineage_strategy": lineage_strategy,
                    "parent_row_count": tx_result.lineage_contract.parent_row_count,
                    "retained_row_count": tx_result.lineage_contract.retained_row_count,
                    "removed_row_count": tx_result.lineage_contract.removed_row_count,
                }

            disp = tx_result.disposition_summary
            _write_result_atomically(
                res_path,
                {
                    "ok": True,
                    "protocol_version": "lh_transform_worker_v1",
                    "output_representation_version": tx_result.output_schema.representation_version,
                    "output_schema": tx_result.output_schema.to_canonical_dict(),
                    "output_schema_fingerprint": tx_result.output_schema.schema_fingerprint(),
                    "output_byte_size": out_size,
                    "output_sha256_hex": out_sha,
                    "lineage_strategy": lineage_strategy,
                    "lineage_byte_size": lin_size,
                    "lineage_sha256_hex": lin_sha,
                    "lineage_payload": lineage_json_obj,
                    "disposition": {
                        "input_row_count": disp.input_row_count,
                        "output_row_count": disp.output_row_count,
                        "retained_row_count": disp.retained_row_count,
                        "removed_row_count": disp.removed_row_count,
                        "quarantined_row_count": disp.quarantined_row_count,
                        "affected_row_count": disp.affected_row_count,
                        "changed_cell_count": disp.changed_cell_count,
                        "changed_column_count": disp.changed_column_count,
                    },
                    "sampled_peak_rss_bytes": _sample_self_peak_rss_bytes(),
                },
            )
            return 0

        if req.get("operation") == "profiling":
            import polars as pl

            from lighthouse_engine.domain.connectors import (
                CANONICAL_REPRESENTATION_VERSION,
                CanonicalSchema,
                SchemaColumn,
            )
            from lighthouse_engine.domain.profiling import (
                SemanticProfilingConfiguration,
            )
            from lighthouse_engine.infrastructure.profiling import profile_canonical_extended

            policy_raw = req["profiling_policy"]
            parquet_path = Path(req["parquet_path"])
            staging_dir = Path(req["staging_dir"])
            release_path = staging_dir / ".profiling_job_release"
            deadline = __import__("time").monotonic() + 30.0
            while not release_path.is_file():
                if __import__("time").monotonic() > deadline:
                    raise LighthouseError(
                        "Profiling worker startup handshake timed out.",
                        internal_detail="startup_handshake",
                    )
                __import__("time").sleep(0.01)
            max_decoded = int(policy_raw["max_decoded_string_bytes"])
            if parquet_path.stat().st_size > int(policy_raw["max_canonical_parquet_bytes"]):
                raise ProfilingResourceLimitError(
                    "Canonical profiling input exceeded the configured size limit.",
                    internal_detail="resource_limit",
                )
            preflight = pl.read_parquet_schema(parquet_path)
            if len(preflight) > int(policy_raw["max_columns"]):
                raise ProfilingResourceLimitError(
                    "Canonical profiling input exceeded the configured column limit.",
                    internal_detail="resource_limit",
                )
            frame = pl.scan_parquet(parquet_path)
            actual_rows = int(frame.select(pl.len()).collect().item())
            if actual_rows > int(policy_raw["max_rows"]):
                raise ProfilingResourceLimitError(
                    "Canonical profiling input exceeded the configured row limit.",
                    internal_detail="resource_limit",
                )
            if actual_rows * len(preflight) > int(policy_raw["max_cells"]):
                raise ProfilingResourceLimitError(
                    "Canonical profiling input exceeded the configured cell limit.",
                    internal_detail="resource_limit",
                )
            byte_exprs = [
                pl.nth(index).str.len_bytes().cast(pl.UInt64).sum()
                for index in range(len(preflight))
            ]
            if byte_exprs:
                decoded_counts = frame.select(*byte_exprs).collect()
                decoded_bytes = sum(
                    int(decoded_counts.row(0)[index]) for index in range(len(decoded_counts.row(0)))
                )
            else:
                decoded_bytes = 0
            if decoded_bytes > max_decoded:
                raise ProfilingResourceLimitError(
                    "Canonical profiling decoded string workload exceeded the configured limit.",
                    internal_detail="resource_limit",
                )

            if req.get("protocol_version") != "lh_profile_worker_v1":
                raise LighthouseError(
                    "Unsupported profiling worker protocol.",
                    internal_detail="protocol_version",
                )

            schema_raw = req["expected_schema"]
            columns = tuple(
                SchemaColumn(
                    name=str(item["name"]),
                    position=int(item["position"]),
                    source_column_ref=str(item["source_column_ref"]),
                )
                for item in schema_raw["columns"]
            )
            schema = CanonicalSchema(
                columns=columns,
                source_format=cast(Literal["csv", "xlsx"], schema_raw["source_format"]),
                connector_version=str(schema_raw["connector_version"]),
                canonical_version=str(schema_raw["canonical_version"]),
                has_header=bool(schema_raw["has_header"]),
                header_row_index=int(schema_raw["header_row_index"]),
                nullability_policy=cast(
                    Literal["all_nullable_string"], schema_raw["nullability_policy"]
                ),
            )
            if schema.canonical_version != CANONICAL_REPRESENTATION_VERSION:
                raise LighthouseError(
                    "Unsupported canonical schema version.",
                    internal_detail="canonical_schema_version",
                )
            semantic_raw = dict(req["semantic_configuration"])
            if isinstance(semantic_raw.get("potential_missing_markers"), list):
                semantic_raw["potential_missing_markers"] = tuple(
                    semantic_raw["potential_missing_markers"]
                )
            config = SemanticProfilingConfiguration(**semantic_raw)
            result = profile_canonical_extended(
                parquet_path,
                expected_schema=schema,
                expected_row_count=int(req["expected_row_count"]),
                configuration=config,
            )
            payload = result.to_canonical_dict()
            _write_result_atomically(
                res_path,
                {
                    "ok": True,
                    "protocol_version": "lh_profile_worker_v1",
                    "profile": payload,
                    "sampled_peak_rss_bytes": _sample_self_peak_rss_bytes(),
                },
            )
            return 0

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
