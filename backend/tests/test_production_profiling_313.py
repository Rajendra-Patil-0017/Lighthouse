"""Focused production profiling supervision, persistence and API contract tests."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path

import polars as pl

from lighthouse_engine.config import AppConfig, ProductionProfilingPolicy
from lighthouse_engine.domain.connectors import CanonicalSchema, SchemaColumn
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    MaterializationId,
    ProfileId,
    SnapshotId,
)
from lighthouse_engine.domain.profiling import (
    EXTENDED_PROFILING_PROFILE_VERSION,
    SemanticProfilingConfiguration,
)
from lighthouse_engine.infrastructure.connectors import run_isolated_profiling_worker
from lighthouse_engine.infrastructure.database import (
    ProfilingRecord,
    canonical_profile_payload_bytes,
    compute_profile_identity_fingerprint,
    dispose_engine,
    initialize_database,
    insert_profile_record_tx,
    lookup_profile_by_identity_tx,
    session_scope,
    validate_persisted_profile_integrity,
)


def _schema_dict(names: tuple[str, ...]) -> dict[str, object]:
    schema = CanonicalSchema(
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
    return schema.to_canonical_dict()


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


def test_supervised_profiling_worker_returns_bounded_aggregate_profile(tmp_path: Path) -> None:
    staging = tmp_path / "staging" / "prof_test"
    staging.mkdir(parents=True)
    parquet_path = staging / "verified.parquet"
    pl.DataFrame(
        {
            "id": ["001", "002", "001", None],
            "amount": ["10.00", "10.00", "10.00", ""],
        },
        schema={"id": pl.String(), "amount": pl.String()},
        strict=True,
    ).write_parquet(parquet_path, compression="zstd", row_group_size=2)

    output = run_isolated_profiling_worker(
        parquet_path=parquet_path,
        staging_dir=staging,
        expected_schema=_schema_dict(("id", "amount")),
        expected_row_count=4,
        semantic_configuration=SemanticProfilingConfiguration().to_canonical_dict(),
        profiling_policy=_policy_dict(),
    )

    assert output.profile["profile_schema_version"] == EXTENDED_PROFILING_PROFILE_VERSION
    assert output.profile["coverage"]["actual_rows_examined"] == 4
    assert output.profile["coverage"]["full_dataset_coverage"] is True
    assert output.profile["dataset_duplicates"]["distinct_rows"] == 3
    assert output.profile["dataset_duplicates"]["singleton_rows"] == 2
    serialized = json.dumps(output.profile, sort_keys=True, separators=(",", ":"), allow_nan=False)
    for secret in ("Alice", "alice@example.com", "+1-555-0100"):
        assert secret not in serialized


def test_profile_decoded_workload_limit_fails_before_publication(tmp_path: Path) -> None:
    staging = tmp_path / "staging" / "prof_limit"
    staging.mkdir(parents=True)
    parquet_path = staging / "verified.parquet"
    pl.DataFrame(
        {"value": ["x" * 4096 for _ in range(100)]},
        schema={"value": pl.String()},
        strict=True,
    ).write_parquet(parquet_path, compression="zstd")
    policy = _policy_dict()
    policy["max_decoded_string_bytes"] = 1024

    try:
        run_isolated_profiling_worker(
            parquet_path=parquet_path,
            staging_dir=staging,
            expected_schema=_schema_dict(("value",)),
            expected_row_count=100,
            semantic_configuration=SemanticProfilingConfiguration().to_canonical_dict(),
            profiling_policy=policy,
        )
    except Exception as exc:
        assert "decoded string workload" in str(exc)
    else:
        raise AssertionError("Expected decoded workload limit failure.")


def test_profile_repository_identity_digest_and_reuse(tmp_path: Path) -> None:
    config = AppConfig.from_env(
        workspace_override=tmp_path / "ws",
        environment="test",
    )
    config.initialize_workspace()
    engine, session_factory = initialize_database(config)
    now = dt.datetime.now(dt.UTC)
    identity = compute_profile_identity_fingerprint(
        dataset_id="ds_test",
        source_snapshot_id="snap_test",
        materialization_id="mat_test",
        canonical_artifact_id="art_test",
        canonical_artifact_sha256="a" * 64,
        canonical_schema_fingerprint="b" * 64,
        configuration_fingerprint="c" * 64,
        algorithm_version="polars_full_extended_aggregate_v1",
        result_schema_version=EXTENDED_PROFILING_PROFILE_VERSION,
    )
    payload = {
        "profile_schema_version": EXTENDED_PROFILING_PROFILE_VERSION,
        "dataset_duplicates": {"total_rows": 0},
    }
    payload_bytes = canonical_profile_payload_bytes(payload)
    record = ProfilingRecord(
        id=ProfileId("prof_test"),
        dataset_id=DatasetId("ds_test"),
        source_snapshot_id=SnapshotId("snap_test"),
        materialization_id=MaterializationId("mat_test"),
        canonical_artifact_id=ArtifactId("art_test"),
        canonical_artifact_sha256="a" * 64,
        canonical_schema_fingerprint="b" * 64,
        configuration_fingerprint="c" * 64,
        algorithm_version="polars_full_extended_aggregate_v1",
        result_schema_version=EXTENDED_PROFILING_PROFILE_VERSION,
        profile_identity_fingerprint=identity,
        profile_json=payload_bytes.decode("utf-8"),
        profile_result_sha256=hashlib.sha256(payload_bytes).hexdigest(),
        profile_byte_size=len(payload_bytes),
        created_at_utc=now,
    )
    try:
        with session_scope(session_factory) as session:
            from lighthouse_engine.infrastructure.database.models import (
                ArtifactORM,
                ConnectorMaterializationORM,
                DatasetORM,
                SourceSnapshotORM,
            )

            session.add(
                DatasetORM(id="ds_test", name="Synthetic", created_at_utc=now, updated_at_utc=now)
            )
            session.flush()
            session.add(
                ArtifactORM(
                    id="art_test",
                    dataset_id="ds_test",
                    category="canonical_dataset",
                    relative_path="outputs/ds_test/canonical/art_test.parquet",
                    sha256_hex="a" * 64,
                    byte_size=1,
                    created_at_utc=now,
                )
            )
            session.flush()
            session.add(
                SourceSnapshotORM(
                    id="snap_test",
                    dataset_id="ds_test",
                    source_artifact_id="art_test",
                    original_filename="synthetic.csv",
                    source_format="csv",
                    sha256_hex="a" * 64,
                    byte_size=1,
                    created_at_utc=now,
                )
            )
            session.flush()
            session.add(
                ConnectorMaterializationORM(
                    id="mat_test",
                    dataset_id="ds_test",
                    source_snapshot_id="snap_test",
                    source_artifact_id="art_test",
                    source_sha256_hex="a" * 64,
                    derived_artifact_id="art_test",
                    derived_sha256_hex="a" * 64,
                    derived_byte_size=1,
                    connector_version="2.2.0",
                    canonical_version="canonical_v1",
                    source_format="csv",
                    config_fingerprint="d" * 64,
                    config_json="{}",
                    schema_fingerprint="b" * 64,
                    schema_json=json.dumps(_schema_dict(("value",))),
                    provenance_json="{}",
                    diagnostics_json="[]",
                    row_count=0,
                    column_count=1,
                    status="succeeded",
                    created_at_utc=now,
                    completed_at_utc=now,
                )
            )
            session.flush()

        persisted, created = insert_profile_record_tx(session_factory, record=record)
        replay, replay_created = insert_profile_record_tx(session_factory, record=record)
        looked_up = lookup_profile_by_identity_tx(
            session_factory,
            identity_fingerprint=identity,
        )
        assert created is True
        assert replay_created is False
        assert replay.id == persisted.id
        assert looked_up is not None
        assert validate_persisted_profile_integrity(looked_up) == payload
    finally:
        dispose_engine(engine)


def test_production_profiling_routes_exist() -> None:
    config = AppConfig.from_env(
        workspace_override=Path("D:/Lighthouse/.test-route"), environment="test"
    )
    app = __import__(
        "lighthouse_engine.api.app",
        fromlist=["create_app"],
    ).create_app(
        config,
        initialize_workspace_on_startup=False,
        initialize_database_on_startup=False,
    )
    paths = set(app.openapi()["paths"])
    assert "/api/v1/materializations/{materialization_id}/profiles" in paths
    assert "/api/v1/profiles/{profile_id}" in paths
