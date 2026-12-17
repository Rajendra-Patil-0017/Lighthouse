"""Part 3.4.2 read-only transformation impact preview correctness, safety, and isolation tests."""

from __future__ import annotations

import hashlib
import json
import os
import threading
import time
from pathlib import Path
from typing import Any, cast

import polars as pl
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import func, select

from lighthouse_engine.api import create_app
from lighthouse_engine.application.connectors import execute_materialization_sync
from lighthouse_engine.application.ingestion import (
    IngestionRequestSpec,
    execute_ingestion_from_sync_chunks,
)
from lighthouse_engine.application.profiling import execute_manual_profile_sync
from lighthouse_engine.application.recommendations import preview_transformation_impact_sync
from lighthouse_engine.application.transformations import (
    authorize_transformation_sync,
    execute_transformation_sync,
)
from lighthouse_engine.config import AppConfig, TransformationPolicy
from lighthouse_engine.domain.connectors import ConnectorConfig
from lighthouse_engine.domain.identifiers import MaterializationId, SnapshotId
from lighthouse_engine.domain.ingestion import ValidatedSourceFilename
from lighthouse_engine.domain.profiling import (
    EXTENDED_PROFILING_PROFILE_VERSION,
    SEMANTIC_PROFILING_ALGORITHM_VERSION,
)
from lighthouse_engine.domain.quality import QualityEvidenceIdentity
from lighthouse_engine.domain.recommendations import (
    IMPACT_PREVIEW_PROTOCOL_VERSION,
    RecommendationReadiness,
    TransformationImpactStatus,
    generate_recommendations,
    validate_and_adapt_recommendation_evidence,
)
from lighthouse_engine.domain.transformations import TransformationFailureReason
from lighthouse_engine.errors import (
    InvalidInputError,
    PayloadTooLargeError,
    TransformationBusyError,
    TransformationCancelledError,
    UnsupportedOperationError,
    WorkerFailedError,
    WorkerTimeoutError,
)
from lighthouse_engine.infrastructure.database import (
    ArtifactORM,
    ConnectorMaterializationORM,
    DbSessionFactory,
    TransformationAuthorizationConsumptionORM,
    TransformationExecutionORM,
    create_sqlite_engine,
    dispose_engine,
    get_database_path,
    session_scope,
)
from lighthouse_engine.infrastructure.storage.artifacts import resolve_contained_path
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    WorkspaceIngestionLock,
    reconcile_workspace_ingestion,
)


def _cfg(
    tmp_path: Path,
    name: str = "ws_342",
    *,
    tx_policy: TransformationPolicy | None = None,
) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "testserver"),
        trusted_origins=("http://127.0.0.1:5173",),
        transformation_policy=tx_policy,
    )


def _ingest_and_materialize_csv(
    cfg: AppConfig,
    sf: DbSessionFactory,
    *,
    filename: str,
    csv_bytes: bytes,
    dataset_name: str,
    idem_key: str,
) -> tuple[str, str, str, str, int]:
    norm_idem = idem_key if len(idem_key) >= 8 else f"{idem_key}-idem-001"
    ing = execute_ingestion_from_sync_chunks(
        cfg,
        sf,
        spec=IngestionRequestSpec(
            validated_file=ValidatedSourceFilename(original_filename=filename, source_format="csv"),
            dataset_name=dataset_name,
            idempotency_key=norm_idem,
            declared_content_length=len(csv_bytes),
        ),
        chunks=[csv_bytes],
    )
    mat_rec = execute_materialization_sync(
        cfg,
        sf,
        snapshot_id=SnapshotId(ing.snapshot_id),
        connector_config=ConnectorConfig(
            source_format="csv",
            csv_delimiter_mode="explicit",
            csv_delimiter=",",
            has_header=True,
        ),
    )
    return (
        ing.dataset_id,
        mat_rec.materialization_id,
        mat_rec.derived_artifact_id,
        mat_rec.artifact_sha256_hex,
        mat_rec.byte_size,
    )


def _snapshot_workspace_state(cfg: AppConfig, canonical_art_id: str) -> dict[str, Any]:
    eng = create_sqlite_engine(get_database_path(cfg))
    try:
        with session_scope(__import__("sqlalchemy.orm").orm.sessionmaker(bind=eng)) as s:
            art_cnt = int(s.scalar(select(func.count(ArtifactORM.id))) or 0)
            proc_cnt = int(
                s.scalar(
                    select(func.count(ArtifactORM.id)).where(
                        ArtifactORM.category == "processed_output"
                    )
                )
                or 0
            )
            tx_cnt = int(s.scalar(select(func.count(TransformationExecutionORM.id))) or 0)
            auth_cnt = int(
                s.scalar(
                    select(func.count(TransformationAuthorizationConsumptionORM.auth_nonce_sha256))
                )
                or 0
            )
            canon_art = s.get(ArtifactORM, canonical_art_id)
            assert canon_art is not None
            canon_path = resolve_contained_path(cfg.layout.root, canon_art.relative_path)
            canon_sha = hashlib.sha256(canon_path.read_bytes()).hexdigest()
    finally:
        dispose_engine(eng)

    output_files = sorted(
        p.relative_to(cfg.layout.root).as_posix()
        for p in cfg.layout.outputs_dir.rglob("*")
        if p.is_file()
    )
    staging_entries = (
        sorted(p.name for p in cfg.layout.staging_dir.iterdir() if p.name != ".ingest.lock")
        if cfg.layout.staging_dir.is_dir()
        else []
    )
    return {
        "art_cnt": art_cnt,
        "proc_cnt": proc_cnt,
        "tx_cnt": tx_cnt,
        "auth_cnt": auth_cnt,
        "canon_sha": canon_sha,
        "output_files": output_files,
        "staging_entries": staging_entries,
    }


def test_preview_parity_with_all_six_operations_and_read_only_guarantees(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_parity")
    csv_bytes = (
        b"id,amt,active,dt,note\n"
        b"1,100.50,true,2026-01-15,  Alice  \n"
        b"2,200,false,2026-02-20,\n"
        b"1,100.50,true,2026-01-15,  Alice  \n"
    )
    app = create_app(cfg)
    with TestClient(app):
        sf = cast(DbSessionFactory, app.state.session_factory)
        secret = cast(bytes, app.state.transformation_signing_secret)
        ds_id, mat_id, canon_id, canon_sha, _ = _ingest_and_materialize_csv(
            cfg,
            sf,
            filename="parity.csv",
            csv_bytes=csv_bytes,
            dataset_name="Parity DS",
            idem_key="par-01",
        )
        baseline = _snapshot_workspace_state(cfg, canon_id)
        assert baseline["canon_sha"] == canon_sha

        configs: list[dict[str, Any]] = [
            {
                "operation": "rename_columns",
                "parameters": {"renames": [{"source": "note", "target": "donor_note"}]},
            },
            {
                "operation": "trim_whitespace",
                "parameters": {"columns": ["note"], "mode": "both"},
            },
            {
                "operation": "replace_values",
                "parameters": {
                    "column": "active",
                    "replacements": [{"from": "true", "to": "YES"}],
                },
            },
            {
                "operation": "normalize_missing_values",
                "parameters": {
                    "column": "note",
                    "exact_markers": [],
                    "normalize_empty_string": True,
                },
            },
            {
                "operation": "cast_column",
                "parameters": {
                    "column": "amt",
                    "target_type": "Decimal",
                    "precision": 6,
                    "scale": 2,
                },
            },
            {
                "operation": "remove_exact_duplicates",
                "parameters": {
                    "comparison": "full_row_exact",
                    "retention": "first_input_occurrence",
                },
            },
        ]

        previews = []
        for raw_cfg in configs:
            rec = preview_transformation_impact_sync(
                cfg,
                sf,
                materialization_id=MaterializationId(mat_id),
                raw_config=raw_cfg,
            )
            res = rec.result
            assert res.preview_version == IMPACT_PREVIEW_PROTOCOL_VERSION
            assert res.summary.status == TransformationImpactStatus.EXECUTABLE_VERIFIED
            assert res.summary.will_succeed_execution is True
            assert res.summary.preview_completed is True
            assert res.summary.rejected_row_count == 0
            assert dict(res.summary.failure_reason_counts) == {}
            previews.append((raw_cfg, res))

            # Verify strict read-only invariant after EVERY preview!
            after_prev = _snapshot_workspace_state(cfg, canon_id)
            assert after_prev == baseline

        # Detailed accounting checks per operation type
        _, ren_res = previews[0]
        assert ren_res.summary.input_row_count == 3
        assert ren_res.summary.expected_output_row_count == 3
        assert ren_res.summary.affected_row_count == 0
        assert ren_res.summary.changed_row_count == 0
        assert ren_res.summary.unchanged_row_count == 3
        assert ren_res.summary.changed_column_count == 1
        assert ren_res.predicted_output_schema.columns[4].name == "donor_note"

        _, trim_res = previews[1]
        assert trim_res.summary.affected_row_count == 2
        assert trim_res.summary.changed_row_count == 2
        assert trim_res.summary.unchanged_row_count == 1

        _, norm_res = previews[3]
        # Empty string in row 1 converts to None (none for null rows)
        assert norm_res.summary.changed_row_count == 1
        assert norm_res.summary.unchanged_row_count == 2

        _, dec_res = previews[4]
        assert dec_res.summary.changed_row_count == 3
        assert dec_res.summary.unchanged_row_count == 0
        assert dec_res.summary.convertible_row_count == 3
        assert dec_res.predicted_output_schema.columns[1].column_type.precision == 6
        assert dec_res.predicted_output_schema.columns[1].column_type.scale == 2

        _, dedup_res = previews[5]
        assert dedup_res.summary.input_row_count == 3
        assert dedup_res.summary.expected_output_row_count == 2
        assert dedup_res.summary.removed_row_count == 1
        assert dedup_res.summary.affected_row_count == 1
        assert dedup_res.summary.unchanged_row_count == 2

        # Execute ALL 6 via real Part 3.3.4 pipeline & prove exact preview parity!
        for raw_cfg, prev_res in previews:
            _, grant = authorize_transformation_sync(
                cfg,
                sf,
                materialization_id=MaterializationId(mat_id),
                raw_config=raw_cfg,
                explicit_confirmation=True,
                signing_secret=secret,
            )
            tx = execute_transformation_sync(
                cfg,
                sf,
                materialization_id=MaterializationId(mat_id),
                raw_config=raw_cfg,
                confirmation_token=grant.confirmation_token,
                explicit_confirmation=True,
                signing_secret=secret,
            )
            assert tx.record.status == "succeeded"
            assert tx.record.input_row_count == prev_res.summary.input_row_count
            assert tx.record.output_row_count == prev_res.summary.expected_output_row_count
            assert tx.record.removed_row_count == prev_res.summary.removed_row_count
            assert tx.record.output_schema_fingerprint == (
                prev_res.predicted_output_schema.schema_fingerprint()
            )
            if raw_cfg["operation"] in {
                "trim_whitespace",
                "replace_values",
                "normalize_missing_values",
            }:
                assert tx.record.affected_row_count == prev_res.summary.affected_row_count
        assert ds_id


def test_unsafe_conversions_boolean_casing_whitespace_and_privacy(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_safety")
    secret_tok = "SECRET_BAD_LITERAL_999"
    csv_bytes = (
        b"zip,big,dec_bad,mix_int,bool_mix,dt_col\n"
        b"00123,9223372036854775808,12.345,00456,true,2026-02-30\n"
        + f"00456,10,12345.00,{secret_tok},TRUE,25/01/2026\n".encode()
        + b"789,20,10.50, 42 , false ,2026-01-15\n"
        b"999,30,1.20,,false,2026-01-16\n"
    )
    app = create_app(cfg)
    with TestClient(app):
        sf = cast(DbSessionFactory, app.state.session_factory)
        _, mat_id, canon_id, _, _ = _ingest_and_materialize_csv(
            cfg,
            sf,
            filename="safety.csv",
            csv_bytes=csv_bytes,
            dataset_name="Safety DS",
            idem_key="saf-01",
        )
        baseline = _snapshot_workspace_state(cfg, canon_id)

        # 1. Leading zeros in zip -> blocked leading_zero_integer_protected (2 rows out of 4)
        p_zip = preview_transformation_impact_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(mat_id),
            raw_config={
                "operation": "cast_column",
                "parameters": {"column": "zip", "target_type": "Int64"},
            },
        ).result
        assert p_zip.summary.status == TransformationImpactStatus.BLOCKED_CONVERSION_FAILURE
        assert p_zip.summary.will_succeed_execution is False
        assert p_zip.summary.expected_output_row_count is None
        assert p_zip.summary.rejected_row_count == 2
        assert p_zip.summary.convertible_row_count == 2
        assert p_zip.summary.null_row_count == 0
        assert dict(p_zip.summary.failure_reason_counts) == {
            TransformationFailureReason.LEADING_ZERO_INTEGER_PROTECTED.value: 2
        }

        # 2. Integer overflow -> blocked integer_overflow
        p_big = preview_transformation_impact_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(mat_id),
            raw_config={
                "operation": "cast_column",
                "parameters": {"column": "big", "target_type": "Int64"},
            },
        ).result
        assert p_big.summary.status == TransformationImpactStatus.BLOCKED_CONVERSION_FAILURE
        assert dict(p_big.summary.failure_reason_counts) == {
            TransformationFailureReason.INTEGER_OVERFLOW.value: 1
        }

        # 3. Decimal(6, 2): decimal_scale_exceeded & decimal_precision_exceeded
        p_dec = preview_transformation_impact_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(mat_id),
            raw_config={
                "operation": "cast_column",
                "parameters": {
                    "column": "dec_bad",
                    "target_type": "Decimal",
                    "precision": 6,
                    "scale": 2,
                },
            },
        ).result
        assert p_dec.summary.rejected_row_count == 2
        assert p_dec.summary.convertible_row_count == 2
        assert dict(p_dec.summary.failure_reason_counts) == {
            TransformationFailureReason.DECIMAL_PRECISION_EXCEEDED.value: 1,
            TransformationFailureReason.DECIMAL_SCALE_EXCEEDED.value: 1,
        }

        # 4. Mixed multi-reason Int64 failures + empty string + padded int + null
        p_mix = preview_transformation_impact_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(mat_id),
            raw_config={
                "operation": "cast_column",
                "parameters": {"column": "mix_int", "target_type": "Int64"},
            },
        ).result
        assert p_mix.summary.rejected_row_count == 4
        assert p_mix.summary.convertible_row_count == 0
        assert dict(p_mix.summary.failure_reason_counts) == {
            TransformationFailureReason.INVALID_INTEGER_REPRESENTATION.value: 3,
            TransformationFailureReason.LEADING_ZERO_INTEGER_PROTECTED.value: 1,
        }

        # 5. Boolean mixed casing & outer whitespace -> rejected by default tokens
        p_bool = preview_transformation_impact_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(mat_id),
            raw_config={
                "operation": "cast_column",
                "parameters": {"column": "bool_mix", "target_type": "Boolean"},
            },
        ).result
        assert p_bool.summary.rejected_row_count == 2
        assert p_bool.summary.convertible_row_count == 2
        assert dict(p_bool.summary.failure_reason_counts) == {
            TransformationFailureReason.INVALID_BOOLEAN_TOKEN.value: 2
        }

        # 6. Invalid date literals & MDY format rejection on 25/01/2026
        p_dt = preview_transformation_impact_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(mat_id),
            raw_config={
                "operation": "cast_column",
                "parameters": {
                    "column": "dt_col",
                    "target_type": "Date",
                    "date_format": "MM/DD/YYYY",
                },
            },
        ).result
        assert p_dt.summary.rejected_row_count == 4
        assert dict(p_dt.summary.failure_reason_counts) == {
            TransformationFailureReason.INVALID_DATE_REPRESENTATION.value: 4
        }

        # Verify ZERO raw cell values anywhere in serialized canonical JSON
        for p_res in (p_zip, p_big, p_dec, p_mix, p_bool, p_dt):
            dumped = json.dumps(p_res.to_canonical_dict())
            assert secret_tok not in dumped
            assert "00123" not in dumped
            assert "9223372036854775808" not in dumped
            assert "2026-02-30" not in dumped
            assert "25/01/2026" not in dumped

        # Still strictly read-only after 6 blocked previews
        assert _snapshot_workspace_state(cfg, canon_id) == baseline


def test_recommendation_to_preview_integration_and_whitespace_trap(
    tmp_path: Path,
) -> None:
    # Column "padded_num" has " 42 ", which Part 3.1 strips observationally.
    # Part 3.4.1 emits a recommendation with safety caveat; Part 3.4.2 MUST catch " 42 "!
    cfg = _cfg(tmp_path, "ws_rec_prev")
    csv_bytes = b"clean_id,padded_num\n1,10\n2, 42 \n"
    app = create_app(cfg)
    with TestClient(app):
        sf = cast(DbSessionFactory, app.state.session_factory)
        ds_id, mat_id, canon_id, _, _ = _ingest_and_materialize_csv(
            cfg,
            sf,
            filename="trap.csv",
            csv_bytes=csv_bytes,
            dataset_name="Trap DS",
            idem_key="trap-01",
        )
        prof_receipt = execute_manual_profile_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(mat_id),
        )
        prof_rec = prof_receipt.record
        raw_profile = prof_receipt.payload
        col_names = tuple(c["column_name"] for c in raw_profile["structural_profile"]["columns"])
        ev_id = QualityEvidenceIdentity(
            dataset_id=prof_rec.dataset_id,
            materialization_id=prof_rec.materialization_id,
            profile_id=prof_rec.id,
            profile_identity_fingerprint=prof_rec.profile_identity_fingerprint,
            profile_result_sha256=prof_rec.profile_result_sha256,
            canonical_schema_fingerprint=prof_rec.canonical_schema_fingerprint,
            profiling_configuration_fingerprint=prof_rec.configuration_fingerprint,
            profiling_algorithm_version=SEMANTIC_PROFILING_ALGORITHM_VERSION,
            profiling_result_schema_version=EXTENDED_PROFILING_PROFILE_VERSION,
            profile_result_digest_verified=True,
            storage_ownership_verified=True,
            canonical_artifact_integrity_verified=True,
        )
        bundle = validate_and_adapt_recommendation_evidence(
            raw_profile,
            identity=ev_id,
            expected_rows=2,
            expected_columns=col_names,
        )
        rec_set = generate_recommendations(bundle)
        exec_recs = {
            i.column_name: i
            for i in rec_set.recommendations
            if i.readiness == RecommendationReadiness.EXECUTABLE_SINGLE_STEP
        }
        assert "clean_id" in exec_recs and "padded_num" in exec_recs
        assert exec_recs["clean_id"].configuration is not None
        assert exec_recs["padded_num"].configuration is not None

        prev_clean = preview_transformation_impact_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(mat_id),
            raw_config=exec_recs["clean_id"].configuration,
        ).result
        assert prev_clean.summary.status == TransformationImpactStatus.EXECUTABLE_VERIFIED
        assert prev_clean.summary.will_succeed_execution is True

        prev_padded = preview_transformation_impact_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(mat_id),
            raw_config=exec_recs["padded_num"].configuration,
        ).result
        assert prev_padded.summary.status == TransformationImpactStatus.BLOCKED_CONVERSION_FAILURE
        assert prev_padded.summary.will_succeed_execution is False
        assert prev_padded.summary.rejected_row_count == 1
        assert dict(prev_padded.summary.failure_reason_counts) == {
            TransformationFailureReason.INVALID_INTEGER_REPRESENTATION.value: 1
        }
        assert ds_id and canon_id


def _rewrite_canonical_parquet_for_test(
    cfg: AppConfig,
    sf: DbSessionFactory,
    *,
    mat_id: str,
    canon_art_id: str,
    frame: pl.DataFrame,
) -> None:
    with session_scope(sf) as session:
        art = session.get(ArtifactORM, canon_art_id)
        mat = session.get(ConnectorMaterializationORM, mat_id)
        assert art is not None and mat is not None
        path = resolve_contained_path(cfg.layout.root, art.relative_path)
        frame.write_parquet(path, compression="zstd")
        raw = path.read_bytes()
        sha = hashlib.sha256(raw).hexdigest()
        size = len(raw)
        art.sha256_hex = sha
        art.byte_size = size
        mat.derived_sha256_hex = sha
        mat.derived_byte_size = size
        mat.row_count = frame.height


def test_zero_row_empty_and_all_null_previews(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_zero_null")
    app = create_app(cfg)
    with TestClient(app):
        sf = cast(DbSessionFactory, app.state.session_factory)
        _, mat_zero, canon_zero, _, _ = _ingest_and_materialize_csv(
            cfg,
            sf,
            filename="zero.csv",
            csv_bytes=b"a,b\n1,x\n",
            dataset_name="Zero DS",
            idem_key="zero-0001",
        )
        _rewrite_canonical_parquet_for_test(
            cfg,
            sf,
            mat_id=mat_zero,
            canon_art_id=canon_zero,
            frame=pl.DataFrame(
                {
                    "a": pl.Series([], dtype=pl.String),
                    "b": pl.Series([], dtype=pl.String),
                }
            ),
        )
        res_zero = preview_transformation_impact_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(mat_zero),
            raw_config={
                "operation": "cast_column",
                "parameters": {"column": "a", "target_type": "Int64"},
            },
        ).result
        assert res_zero.summary.status == TransformationImpactStatus.EXECUTABLE_VERIFIED
        assert res_zero.summary.input_row_count == 0
        assert res_zero.summary.expected_output_row_count == 0
        assert res_zero.summary.changed_row_count == 0
        assert res_zero.summary.unchanged_row_count == 0
        assert _snapshot_workspace_state(cfg, canon_zero)["tx_cnt"] == 0

        # True all-null canonical Parquet -> all 3 rows are null, 0 converted, 0 rejected
        _, mat_all_null, canon_all_null, _, _ = _ingest_and_materialize_csv(
            cfg,
            sf,
            filename="true_null.csv",
            csv_bytes=b"a,b\n1,x\n",
            dataset_name="True Null DS",
            idem_key="truenull-01",
        )
        _rewrite_canonical_parquet_for_test(
            cfg,
            sf,
            mat_id=mat_all_null,
            canon_art_id=canon_all_null,
            frame=pl.DataFrame(
                {
                    "a": pl.Series([None, None, None], dtype=pl.String),
                    "b": ["x", "y", "z"],
                }
            ),
        )
        res_all_null = preview_transformation_impact_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(mat_all_null),
            raw_config={
                "operation": "cast_column",
                "parameters": {"column": "a", "target_type": "Int64"},
            },
        ).result
        assert res_all_null.summary.status == TransformationImpactStatus.EXECUTABLE_VERIFIED
        assert res_all_null.summary.input_row_count == 3
        assert res_all_null.summary.null_row_count == 3
        assert res_all_null.summary.convertible_row_count == 0
        assert res_all_null.summary.rejected_row_count == 0

        # CSV empty string column -> normalize_missing_values changes all 3 rows
        _, mat_empty, _, _, _ = _ingest_and_materialize_csv(
            cfg,
            sf,
            filename="empty_str.csv",
            csv_bytes=b"a,b\n,x\n,y\n,z\n",
            dataset_name="Empty DS",
            idem_key="empty-0001",
        )
        res_norm = preview_transformation_impact_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(mat_empty),
            raw_config={
                "operation": "normalize_missing_values",
                "parameters": {"column": "a", "exact_markers": [], "normalize_empty_string": True},
            },
        ).result
        assert res_norm.summary.changed_row_count == 3
        assert res_norm.summary.unchanged_row_count == 0


def test_worker_limits_cancellation_timeout_concurrency_and_cleanup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _cfg(tmp_path, "ws_ops")
    app = create_app(cfg)
    with TestClient(app):
        sf = cast(DbSessionFactory, app.state.session_factory)
        _, mat_id, canon_id, _, _ = _ingest_and_materialize_csv(
            cfg,
            sf,
            filename="ops.csv",
            csv_bytes=b"id,val\n1,a\n2,b\n1,a\n",
            dataset_name="Ops DS",
            idem_key="ops-01",
        )
        good_cfg = {
            "operation": "remove_exact_duplicates",
            "parameters": {"comparison": "full_row_exact", "retention": "first_input_occurrence"},
        }

        # Invalid configuration rejected explicitly
        with pytest.raises(UnsupportedOperationError):
            preview_transformation_impact_sync(
                cfg,
                sf,
                materialization_id=MaterializationId(mat_id),
                raw_config={"operation": "not_an_op", "parameters": {}},
            )
        with pytest.raises(InvalidInputError):
            preview_transformation_impact_sync(
                cfg,
                sf,
                materialization_id=MaterializationId(mat_id),
                raw_config={"operation": "cast_column", "parameters": {"column": "id"}},
            )

        # Workspace busy lock conflict -> 409 TransformationBusyError
        with WorkspaceIngestionLock(cfg.layout, operation_id="holder", conflict_on_same_key=False):
            with pytest.raises(TransformationBusyError):
                preview_transformation_impact_sync(
                    cfg,
                    sf,
                    materialization_id=MaterializationId(mat_id),
                    raw_config=good_cfg,
                )

        # Cancellation -> TransformationCancelledError + staging cleaned!
        cancel_ev = threading.Event()
        with pytest.raises(TransformationCancelledError):
            preview_transformation_impact_sync(
                cfg,
                sf,
                materialization_id=MaterializationId(mat_id),
                raw_config=good_cfg,
                cancel_event=cancel_ev,
                fault_hook=lambda st: cancel_ev.set() if st == "during_worker_running" else None,
            )
        assert _snapshot_workspace_state(cfg, canon_id)["staging_entries"] == []

        # Worker deadline timeout -> WorkerTimeoutError + staging cleaned!
        slow_dir = tmp_path / "slow_prev_mod"
        slow_dir.mkdir(exist_ok=True)
        (slow_dir / "slow_prev_worker.py").write_text(
            "import time\ntime.sleep(30)\n", encoding="utf-8"
        )
        src_root = str(Path(__file__).resolve().parents[1] / "src")
        monkeypatch.setenv("PYTHONPATH", f"{slow_dir}{os.pathsep}{src_root}")
        slow_cfg = _cfg(
            tmp_path,
            "ws_ops",
            tx_policy=TransformationPolicy(
                worker_deadline_seconds=0.35, worker_kill_grace_seconds=0.3
            ),
        )
        with pytest.raises(WorkerTimeoutError):
            preview_transformation_impact_sync(
                slow_cfg,
                sf,
                materialization_id=MaterializationId(mat_id),
                raw_config=good_cfg,
                worker_module="slow_prev_worker",
            )
        monkeypatch.undo()
        assert _snapshot_workspace_state(cfg, canon_id)["staging_entries"] == []

        # Abnormal worker exit -> WorkerFailedError + staging cleaned!
        crash_dir = tmp_path / "crash_prev_mod"
        crash_dir.mkdir(exist_ok=True)
        (crash_dir / "crash_prev_worker.py").write_text(
            "import os\nos._exit(9)\n", encoding="utf-8"
        )
        monkeypatch.setenv("PYTHONPATH", f"{crash_dir}{os.pathsep}{src_root}")
        with pytest.raises(WorkerFailedError):
            preview_transformation_impact_sync(
                cfg,
                sf,
                materialization_id=MaterializationId(mat_id),
                raw_config=good_cfg,
                worker_module="crash_prev_worker",
            )
        monkeypatch.undo()
        assert _snapshot_workspace_state(cfg, canon_id)["staging_entries"] == []

        # Oversized row limit -> PayloadTooLargeError
        tiny_cfg = _cfg(tmp_path, "ws_ops", tx_policy=TransformationPolicy(max_rows=2))
        with pytest.raises(PayloadTooLargeError):
            preview_transformation_impact_sync(
                tiny_cfg,
                sf,
                materialization_id=MaterializationId(mat_id),
                raw_config=good_cfg,
            )

        # Orphaned prv_ directory cleaned cleanly by reconcile_workspace_ingestion
        orphan_prv = cfg.layout.staging_dir / "prv_orphaned_crash_sim"
        orphan_prv.mkdir(parents=True, exist_ok=True)
        (orphan_prv / "verified.parquet").write_bytes(b"stale")
        report = reconcile_workspace_ingestion(cfg, sf)
        assert report.storage_healthy
        assert not orphan_prv.exists()
        assert _snapshot_workspace_state(cfg, canon_id)["staging_entries"] == []


def test_100k_scale_impact_preview_bounded_resources(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_scale_342")
    lines = ["id,amt\n"] + [f"{i % 25000},{i}.25\n" for i in range(100_000)]
    csv_bytes = "".join(lines).encode("utf-8")

    app = create_app(cfg)
    with TestClient(app):
        sf = cast(DbSessionFactory, app.state.session_factory)
        _, mat_id, canon_id, _, _ = _ingest_and_materialize_csv(
            cfg,
            sf,
            filename="scale100k.csv",
            csv_bytes=csv_bytes,
            dataset_name="Scale 342",
            idem_key="sc-342",
        )
        baseline = _snapshot_workspace_state(cfg, canon_id)

        t0 = time.perf_counter()
        receipt = preview_transformation_impact_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(mat_id),
            raw_config={
                "operation": "remove_exact_duplicates",
                "parameters": {
                    "comparison": "full_row_exact",
                    "retention": "first_input_occurrence",
                },
            },
        )
        elapsed = time.perf_counter() - t0
        assert elapsed < 25.0
        assert receipt.result.summary.input_row_count == 100_000
        assert receipt.result.summary.expected_output_row_count == 100_000
        assert receipt.result.summary.removed_row_count == 0
        assert _snapshot_workspace_state(cfg, canon_id) == baseline
