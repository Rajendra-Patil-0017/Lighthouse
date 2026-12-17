"""Representative supervised transformation worker & end-to-end benchmarks."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import secrets
import tempfile
import time
from pathlib import Path
from typing import Any, cast

import polars as pl

from lighthouse_engine.application.transformations import (
    _worker_ipc_config_dict,
    _worker_policy_dict,
    authorize_transformation_sync,
    execute_transformation_sync,
)
from lighthouse_engine.config import AppConfig, TransformationPolicy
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
    TransformationLogicalType,
    TransformationSchema,
    TransformationSchemaColumn,
)
from lighthouse_engine.infrastructure.connectors import run_isolated_transformation_worker
from lighthouse_engine.infrastructure.database import (
    ConnectorMaterializationORM,
    DbSessionFactory,
    create_artifact,
    create_dataset,
    create_source_snapshot,
    dispose_engine,
    initialize_database,
    session_scope,
)


def _canonical_schema(cols: list[str]) -> TransformationSchema:
    return TransformationSchema(
        columns=tuple(
            TransformationSchemaColumn(
                name=name,
                position=idx,
                column_type=TransformationColumnType(TransformationLogicalType.STRING),
                nullable=True,
                source_column_ref=f"col_{idx + 1}",
            )
            for idx, name in enumerate(cols)
        ),
        representation_version=CANONICAL_REPRESENTATION_VERSION,
    )


def main() -> None:
    observations: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory(prefix="lh_tx_bench_") as temp:
        root = Path(temp)
        app_cfg = AppConfig.from_env(workspace_override=root / "app_cfg", environment="test")

        workloads = [
            (
                "small_100_trim",
                100,
                4,
                {
                    "operation": "trim_whitespace",
                    "parameters": {"columns": ["col_0"], "mode": "both"},
                },
            ),
            (
                "medium_10k_cast_dec",
                10_000,
                4,
                {
                    "operation": "cast_column",
                    "parameters": {
                        "column": "col_1",
                        "target_type": "Decimal",
                        "precision": 12,
                        "scale": 2,
                    },
                },
            ),
            (
                "wide_64col_2k_rename",
                2_000,
                64,
                {
                    "operation": "rename_columns",
                    "parameters": {"renames": [{"source": "col_0", "target": "key_0"}]},
                },
            ),
            (
                "high_dup_25k_dedup",
                25_000,
                4,
                {
                    "operation": "remove_exact_duplicates",
                    "parameters": {
                        "comparison": "full_row_exact",
                        "retention": "first_input_occurrence",
                    },
                },
            ),
            (
                "scale_100k_cast_int",
                100_000,
                3,
                {
                    "operation": "cast_column",
                    "parameters": {"column": "col_0", "target_type": "Int64"},
                },
            ),
            (
                "scale_100k_dedup_sidecar",
                100_000,
                3,
                {
                    "operation": "remove_exact_duplicates",
                    "parameters": {
                        "comparison": "full_row_exact",
                        "retention": "first_input_occurrence",
                    },
                },
            ),
        ]

        for label, rows, cols, raw_op in workloads:
            wdir = root / label
            wdir.mkdir()
            in_parquet = wdir / "verified.parquet"
            out_parquet = wdir / "output.parquet"
            lin_parquet = wdir / "lineage.parquet"

            col_names = [f"col_{i}" for i in range(cols)]
            data: dict[str, list[str]] = {}
            for ci, cname in enumerate(col_names):
                if ci == 0:
                    mod = 250 if "high_dup" in label else 20_000
                    data[cname] = [
                        f"{r % mod}" if "cast_int" in label or "dedup" in label else f" {r % mod} "
                        for r in range(rows)
                    ]
                elif ci == 1:
                    data[cname] = [f"{r % 1000}.{r % 100:02d}" for r in range(rows)]
                else:
                    data[cname] = [f"v{r % 50}" for r in range(rows)]
            pl.DataFrame(data, schema={c: pl.String for c in col_names}).write_parquet(
                in_parquet, compression="zstd"
            )
            schema_obj = _canonical_schema(col_names)
            cfg_obj = TransformationConfiguration.from_mapping(raw_op)

            in_bytes = in_parquet.stat().st_size
            in_sha = hashlib.sha256(in_parquet.read_bytes()).hexdigest()
            res = run_isolated_transformation_worker(
                parquet_path=in_parquet,
                staging_dir=wdir,
                output_parquet_path=out_parquet,
                lineage_parquet_path=lin_parquet,
                input_schema=schema_obj.to_canonical_dict(),
                configuration=_worker_ipc_config_dict(cfg_obj),
                input_identity={
                    "dataset_id": f"ds_{label[:8]}",
                    "input_artifact_id": f"art_{label[:8]}",
                    "input_artifact_sha256": in_sha,
                    "input_representation_version": CANONICAL_REPRESENTATION_VERSION,
                    "input_schema_fingerprint": schema_obj.schema_fingerprint(),
                    "source_snapshot_id": f"snap_{label[:8]}",
                    "source_materialization_id": f"mat_{label[:8]}",
                },
                explicit_confirmation=True,
                transformation_policy=_worker_policy_dict(app_cfg),
            )
            observations.append(
                {
                    "workload": label,
                    "input_rows": res.disposition["input_row_count"],
                    "output_rows": res.disposition["output_row_count"],
                    "columns": cols,
                    "input_parquet_bytes": in_bytes,
                    "output_parquet_bytes": res.output_byte_size,
                    "lineage_strategy": res.lineage_strategy,
                    "lineage_parquet_bytes": res.lineage_byte_size,
                    "worker_duration_ms": res.duration_ms,
                    "sampled_peak_rss_mib": (
                        round(res.sampled_peak_rss_bytes / (1024 * 1024), 2)
                        if res.sampled_peak_rss_bytes
                        else None
                    ),
                }
            )

        # Measure end-to-end execution (staging + worker + publication + SQLite) for 100k rows
        ws_cfg = AppConfig.from_env(
            workspace_override=root / "e2e_100k_ws",
            environment="test",
            transformation_policy=TransformationPolicy(),
        )
        ws_cfg.initialize_workspace()
        eng, raw_sf = initialize_database(ws_cfg)
        assert raw_sf is not None
        sf = cast(DbSessionFactory, raw_sf)
        try:
            now = dt.datetime.now(dt.UTC)
            ds_id = DatasetId("ds_bench_100k")
            snap_id = SnapshotId("snap_bench_100k")
            art_src = ArtifactId("art_bench_src")
            art_can = ArtifactId("art_bench_can")
            mat_id = MaterializationId("mat_bench_100k")
            can_rel = (
                ws_cfg.layout.outputs_dir / ds_id.value / "canonical" / f"{art_can.value}.parquet"
            )
            can_rel.parent.mkdir(parents=True, exist_ok=True)
            df_100k = pl.DataFrame(
                {
                    "id": [str(i % 20_000) for i in range(100_000)],
                    "val": [f"{i % 100}.25" for i in range(100_000)],
                },
                schema={"id": pl.String, "val": pl.String},
            )
            df_100k.write_parquet(can_rel, compression="zstd")
            can_bytes = can_rel.read_bytes()
            can_sha = hashlib.sha256(can_bytes).hexdigest()
            src_rel = ws_cfg.layout.snapshots_dir / ds_id.value / f"{art_src.value}.csv"
            src_rel.parent.mkdir(parents=True, exist_ok=True)
            src_rel.write_bytes(b"id,val\n1,1.0\n")
            src_sha = hashlib.sha256(src_rel.read_bytes()).hexdigest()

            schema_dict = {
                "source_format": "csv",
                "canonical_version": "canonical_v1",
                "connector_version": "1.0.0",
                "nullability_policy": "all_nullable_string",
                "has_header": True,
                "header_row_index": 1,
                "date_system": None,
                "resolved_delimiter": ",",
                "selected_sheet_name": None,
                "columns": [
                    {
                        "name": "id",
                        "position": 0,
                        "source_column_ref": "col_1",
                        "dtype": "String",
                        "nullable": True,
                    },
                    {
                        "name": "val",
                        "position": 1,
                        "source_column_ref": "col_2",
                        "dtype": "String",
                        "nullable": True,
                    },
                ],
            }
            with session_scope(sf) as session:
                create_dataset(session, dataset_id=ds_id, name="Bench 100k", now_utc=now)
                create_artifact(
                    session,
                    artifact_id=art_src,
                    dataset_id=ds_id,
                    category="source_snapshot",
                    relative_path=f"snapshots/{ds_id.value}/{art_src.value}.csv",
                    sha256_hex=src_sha,
                    byte_size=src_rel.stat().st_size,
                    now_utc=now,
                )
                create_source_snapshot(
                    session,
                    snapshot_id=snap_id,
                    dataset_id=ds_id,
                    source_artifact_id=art_src,
                    original_filename="b.csv",
                    source_format="csv",
                    sha256_hex=src_sha,
                    byte_size=src_rel.stat().st_size,
                    now_utc=now,
                )
                create_artifact(
                    session,
                    artifact_id=art_can,
                    dataset_id=ds_id,
                    category="canonical_dataset",
                    relative_path=f"outputs/{ds_id.value}/canonical/{art_can.value}.parquet",
                    sha256_hex=can_sha,
                    byte_size=len(can_bytes),
                    now_utc=now,
                )
                session.add(
                    ConnectorMaterializationORM(
                        id=mat_id.value,
                        dataset_id=ds_id.value,
                        source_snapshot_id=snap_id.value,
                        source_artifact_id=art_src.value,
                        derived_artifact_id=art_can.value,
                        connector_version="1.0.0",
                        canonical_version="canonical_v1",
                        source_format="csv",
                        config_fingerprint="1" * 64,
                        config_json="{}",
                        status="succeeded",
                        source_sha256_hex=src_sha,
                        derived_sha256_hex=can_sha,
                        derived_byte_size=len(can_bytes),
                        row_count=100_000,
                        column_count=2,
                        schema_fingerprint="2" * 64,
                        schema_json=json.dumps(schema_dict),
                        provenance_json="{}",
                        diagnostics_json="{}",
                        error_code=None,
                        created_at_utc=now,
                        completed_at_utc=now,
                    )
                )

            sec = secrets.token_bytes(32)
            dedup_raw = {
                "operation": "remove_exact_duplicates",
                "parameters": {
                    "comparison": "full_row_exact",
                    "retention": "first_input_occurrence",
                },
            }
            _, g = authorize_transformation_sync(
                ws_cfg,
                sf,
                materialization_id=mat_id,
                raw_config=dedup_raw,
                explicit_confirmation=True,
                signing_secret=sec,
            )
            t0 = time.perf_counter()
            receipt = execute_transformation_sync(
                ws_cfg,
                sf,
                materialization_id=mat_id,
                raw_config=dedup_raw,
                confirmation_token=g.confirmation_token,
                explicit_confirmation=True,
                signing_secret=sec,
            )
            e2e_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            observations.append(
                {
                    "workload": "e2e_service_100k_dedup_sidecar",
                    "input_rows": receipt.record.input_row_count,
                    "output_rows": receipt.record.output_row_count,
                    "columns": 2,
                    "output_parquet_bytes": receipt.record.output_byte_size,
                    "lineage_strategy": receipt.record.lineage_strategy,
                    "lineage_parquet_bytes": receipt.record.lineage_byte_size,
                    "worker_duration_ms": receipt.duration_ms,
                    "e2e_duration_ms": e2e_ms,
                    "sampled_peak_rss_mib": (
                        round(receipt.sampled_peak_rss_bytes / (1024 * 1024), 2)
                        if receipt.sampled_peak_rss_bytes
                        else None
                    ),
                }
            )
        finally:
            dispose_engine(eng)

    print(json.dumps(observations, indent=2))


if __name__ == "__main__":
    main()
