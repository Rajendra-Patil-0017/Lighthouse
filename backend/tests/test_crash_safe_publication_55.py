"""Focused integration and reliability tests for Part 5.5 — Crash-Safe Publication."""

from __future__ import annotations

import datetime as dt
import hashlib
from pathlib import Path

import polars as pl
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select

from lighthouse_engine.api import create_app
from lighthouse_engine.application.pipelines import (
    execute_pipeline_sync,
    execute_pipeline_with_recovery_sync,
)
from lighthouse_engine.config import AppConfig, PipelineExecutionPolicy
from lighthouse_engine.domain.connectors import CANONICAL_REPRESENTATION_VERSION
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    ExecutionId,
    MaterializationId,
    PipelineId,
    PipelineVersionId,
)
from lighthouse_engine.domain.pipelines import (
    PipelineDefinition,
    PipelineStepDefinition,
    PipelineVersionApprovalStatus,
    PipelineVersionDefinition,
)
from lighthouse_engine.domain.transformations import (
    TRANSFORMATION_CONFIGURATION_VERSION,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationLogicalType,
    TransformationSchema,
    TransformationSchemaColumn,
)
from lighthouse_engine.errors import ServiceUnavailableError, StateConflictError
from lighthouse_engine.infrastructure.database import (
    ArtifactORM,
    PipelineOutputArtifactInput,
    apply_pipeline_approval_decision_tx,
    assess_pipeline_output_artifacts_tx,
    create_pipeline_tx,
    create_pipeline_version_tx,
    get_recovery_approval_tx,
)
from lighthouse_engine.infrastructure.storage.artifacts import (
    ArtifactCategory,
    build_owned_artifact_relative_path,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    publish_staged_file_exclusively,
    reconcile_workspace_ingestion,
)
from lighthouse_engine.infrastructure.storage.integrity import (
    IntegrityStatus,
    verify_file_integrity,
)


def _str_schema(*names: str) -> TransformationSchema:
    s_type = TransformationColumnType(TransformationLogicalType.STRING)
    return TransformationSchema(
        columns=tuple(
            TransformationSchemaColumn(name=n, position=idx, column_type=s_type, nullable=True)
            for idx, n in enumerate(names)
        ),
        representation_version=CANONICAL_REPRESENTATION_VERSION,
    )


def _app_cfg(tmp_path: Path, name: str) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        trusted_origins=("http://127.0.0.1:5173",),
        pipeline_policy=PipelineExecutionPolicy(),
    )


def _mut_headers(client: TestClient) -> dict[str, str]:
    tok = client.get(
        "/api/v1/security/mutation-token",
        headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
    )
    assert tok.status_code == 200
    return {
        "Origin": "http://127.0.0.1:5173",
        "X-Lighthouse-Request": "1",
        "X-Lighthouse-Mutation-Token": str(tok.json()["token"]),
    }


def _ingest_and_materialize(
    client: TestClient,
    *,
    headers: dict[str, str],
    csv_bytes: bytes,
    dataset_name: str,
    idem_key: str,
) -> dict[str, str]:
    ing = client.post(
        "/api/v1/datasets/ingest",
        headers={
            **headers,
            "Content-Type": "application/octet-stream",
            "X-Lighthouse-Filename": "ledger.csv",
            "X-Lighthouse-Dataset-Name": dataset_name,
            "Idempotency-Key": idem_key,
        },
        content=csv_bytes,
    )
    assert ing.status_code in {200, 201}, ing.text
    snap_id = str(ing.json()["snapshot_id"])
    mat = client.post(
        f"/api/v1/source-snapshots/{snap_id}/materialize",
        headers={**headers, "Content-Type": "application/json"},
        json={"source_format": "csv", "has_header": True, "header_row_index": 1},
    )
    assert mat.status_code == 201, mat.text
    return {
        "dataset_id": str(ing.json()["dataset_id"]),
        "materialization_id": str(mat.json()["materialization_id"]),
    }


def _seed_approved_pipeline(sf, *, pipeline_id: str, version_id: str) -> PipelineVersionDefinition:
    now = dt.datetime(2026, 6, 15, 12, 0, 0, tzinfo=dt.UTC)
    version = PipelineVersionDefinition(
        pipeline_id=PipelineId(pipeline_id),
        version_id=PipelineVersionId(version_id),
        version_number=1,
        expected_input_schema=_str_schema("id", "amount"),
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_trim",
                configuration=TransformationConfiguration.from_mapping(
                    {
                        "config_version": TRANSFORMATION_CONFIGURATION_VERSION,
                        "operation": "trim_whitespace",
                        "parameters": {"columns": ["amount"], "mode": "both"},
                    }
                ),
            ),
        ),
        created_at_utc=now,
    )
    create_pipeline_tx(
        sf,
        definition=PipelineDefinition(
            pipeline_id=version.pipeline_id,
            name=f"Pipeline {pipeline_id}",
            created_at_utc=now,
        ),
    )
    _, persisted = create_pipeline_version_tx(
        sf,
        pipeline_id=version.pipeline_id,
        version_id=version.version_id,
        raw_version_payload=version.to_canonical_dict(),
        created_at_utc=now,
    )
    apply_pipeline_approval_decision_tx(
        sf,
        version_id=version.version_id,
        decision_id=f"pad_{version_id}",
        target_status=PipelineVersionApprovalStatus.APPROVED,
        explicit_confirmation=True,
        expected_definition_fingerprint=persisted.definition_fingerprint(),
        reason_code="test_approval",
        decision_note="Approved for Part 5.5 publication tests.",
        decided_by="test_suite",
        decided_at_utc=now,
    )
    return persisted


# ---------------------------------------------------------------------------
# DF-T011: Crash / failure during publication preserves previous output
# ---------------------------------------------------------------------------


def test_df_t011_crash_before_commit_preserves_previous_successful_output(
    tmp_path: Path,
) -> None:
    cfg = _app_cfg(tmp_path, "ws_p55_dft011")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        ds = _ingest_and_materialize(
            client,
            headers=_mut_headers(client),
            csv_bytes=b"id,amount\n1,  100  \n2,  200  \n",
            dataset_name="DF-T011 DS",
            idem_key="p55-t011",
        )
        sf = app.state.session_factory
        version = _seed_approved_pipeline(
            sf, pipeline_id="pip_p55_t011", version_id="pver_p55_t011"
        )

        # Run 1 succeeds and establishes the previous successful output.
        exec1 = ExecutionId("pipex_p55_ok_1")
        receipt1 = execute_pipeline_sync(
            cfg,
            sf,
            pipeline_version=version,
            materialization_id=MaterializationId(ds["materialization_id"]),
            execution_id=exec1,
        )
        out1_path = cfg.layout.root / receipt1.output_relative_path
        assert out1_path.is_file()
        out1_bytes = out1_path.read_bytes()

        # Run 2 crashes after physical publication and before SQLite commit.
        exec2 = ExecutionId("pipex_p55_fail_2")

        def _crash_before_commit(stage: str) -> None:
            if stage == "during_pipeline_artifact_registration_before_commit":
                raise RuntimeError("simulated crash before SQLite commit")

        with pytest.raises(ServiceUnavailableError):
            execute_pipeline_sync(
                cfg,
                sf,
                pipeline_version=version,
                materialization_id=MaterializationId(ds["materialization_id"]),
                execution_id=exec2,
                fault_hook=_crash_before_commit,
            )

        # Previous successful output remains completely intact and readable.
        assert out1_path.is_file()
        assert out1_path.read_bytes() == out1_bytes
        assert (
            verify_file_integrity(
                cfg.layout.root,
                receipt1.output_relative_path,
                expected_sha256=receipt1.output_sha256_hex,
                expected_byte_size=receipt1.output_byte_size,
            ).status
            == IntegrityStatus.VALID
        )
        df1 = pl.read_parquet(out1_path)
        assert df1["amount"].to_list() == ["100", "200"]

        # Failed Run 2 left zero processed_output rows and zero stray execution directories.
        with sf() as session:
            arts = session.scalars(
                select(ArtifactORM).where(
                    ArtifactORM.dataset_id == ds["dataset_id"],
                    ArtifactORM.category == ArtifactCategory.PROCESSED_OUTPUT.value,
                )
            ).all()
            assert [a.id for a in arts] == [str(receipt1.output_artifact_id)]
        assert not (cfg.layout.outputs_dir / ds["dataset_id"] / exec2.value).exists()

        # Idempotent startup reconciliation preserves Run 1 cleanly.
        report = reconcile_workspace_ingestion(cfg, sf)
        assert not report.integrity_failures
        assert out1_path.read_bytes() == out1_bytes


# ---------------------------------------------------------------------------
# DF-T012: Output filename collision never overwrites existing output
# ---------------------------------------------------------------------------


def test_df_t012_output_filename_collision_never_overwrites(tmp_path: Path) -> None:
    cfg = _app_cfg(tmp_path, "ws_p55_dft012")
    cfg.initialize_workspace()

    ds_id = DatasetId("ds_p55_collision")
    exec_id = ExecutionId("pipex_p55_collision")
    art_id = ArtifactId("art_p55_collision")
    final_rel = build_owned_artifact_relative_path(
        ArtifactCategory.PROCESSED_OUTPUT,
        dataset_id=ds_id,
        artifact_id=art_id,
        extension="parquet",
        execution_id=exec_id,
    )
    final_abs = cfg.layout.root / final_rel
    final_abs.parent.mkdir(parents=True, exist_ok=True)
    sentinel = b"existing-immutable-output"
    final_abs.write_bytes(sentinel)

    staged_abs = cfg.layout.staging_dir / "candidate.parquet"
    new_bytes = b"new-conflicting-output"
    staged_abs.write_bytes(new_bytes)
    new_sha = hashlib.sha256(new_bytes).hexdigest()

    with pytest.raises(StateConflictError, match="refusing to overwrite"):
        publish_staged_file_exclusively(
            layout=cfg.layout,
            staged_file_abs=staged_abs,
            final_rel=final_rel,
            byte_size=len(new_bytes),
            sha256_hex=new_sha,
            policy=cfg.ingestion_policy,
        )

    assert final_abs.read_bytes() == sentinel


# ---------------------------------------------------------------------------
# Recovery execution rollback parity & ambiguous commit assessment
# ---------------------------------------------------------------------------


def test_recovery_execution_rollback_on_interrupted_commit_preserves_consumption(
    tmp_path: Path,
) -> None:
    cfg = _app_cfg(tmp_path, "ws_p55_rec_rollback")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        headers = _mut_headers(client)
        ds = _ingest_and_materialize(
            client,
            headers=headers,
            csv_bytes=b"id,total_amount\n1,  77  \n",
            dataset_name="Recovery Rollback DS",
            idem_key="p55-rec-rb",
        )
        sf = app.state.session_factory
        _seed_approved_pipeline(sf, pipeline_id="pip_p55_rb", version_id="pver_p55_rb")
        mapping = {"id": "id", "total_amount": "amount"}

        approved = client.post(
            "/api/v1/pipelines/pip_p55_rb/versions/pver_p55_rb/recovery-decision",
            headers=headers,
            json={
                "materialization_id": ds["materialization_id"],
                "proposed_mapping": mapping,
                "decision": "approve",
                "explicit_confirmation": True,
                "decided_by": "operator_p55",
                "recovery_id": "prec_p55_rb",
            },
        )
        assert approved.status_code == 200, approved.text
        token = approved.json()["recovery_token"]

        def _fail_before_commit(stage: str) -> None:
            if stage == "during_pipeline_artifact_registration_before_commit":
                raise RuntimeError("simulated recovery commit failure")

        exec_id = ExecutionId("pipex_p55_rec_rb")
        with pytest.raises(ServiceUnavailableError):
            execute_pipeline_with_recovery_sync(
                cfg,
                sf,
                pipeline_id=PipelineId("pip_p55_rb"),
                version_id=PipelineVersionId("pver_p55_rb"),
                materialization_id=MaterializationId(ds["materialization_id"]),
                recovery_id="prec_p55_rb",
                recovery_token=token,
                proposed_mapping=mapping,
                explicit_confirmation=True,
                signing_secret=app.state.pipeline_signing_secret,
                execution_id=exec_id,
                fault_hook=_fail_before_commit,
            )

        # Uncommitted output rolled back cleanly; approval remains consumed (no replay!).
        assert not (cfg.layout.outputs_dir / ds["dataset_id"] / exec_id.value).exists()
        with sf() as session:
            assert (
                session.scalar(
                    select(ArtifactORM.id).where(
                        ArtifactORM.dataset_id == ds["dataset_id"],
                        ArtifactORM.category == ArtifactCategory.PROCESSED_OUTPUT.value,
                    )
                )
                is None
            )
        rec = get_recovery_approval_tx(sf, recovery_id="prec_p55_rb")
        assert rec is not None and rec.status == "consumed"

        # Ambiguous commit assessment check for conflicting metadata.
        art_id = ArtifactId("art_p55_ambig")
        rel = build_owned_artifact_relative_path(
            ArtifactCategory.PROCESSED_OUTPUT,
            dataset_id=DatasetId(ds["dataset_id"]),
            artifact_id=art_id,
            extension="parquet",
            execution_id=exec_id,
        ).as_posix()
        with sf() as session, session.begin():
            session.add(
                ArtifactORM(
                    id=art_id.value,
                    dataset_id=ds["dataset_id"],
                    category=ArtifactCategory.PROCESSED_OUTPUT.value,
                    relative_path=rel,
                    sha256_hex="1" * 64,
                    byte_size=10,
                    created_at_utc=dt.datetime.now(dt.UTC),
                )
            )
        assert (
            assess_pipeline_output_artifacts_tx(
                sf,
                dataset_id=DatasetId(ds["dataset_id"]),
                execution_id=exec_id,
                artifacts=[
                    PipelineOutputArtifactInput(
                        artifact_id=art_id,
                        relative_path=rel,
                        sha256_hex="2" * 64,  # mismatch -> ambiguous
                        byte_size=10,
                    )
                ],
            ).outcome
            == "ambiguous"
        )
