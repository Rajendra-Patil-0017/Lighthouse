"""Focused domain, security, migration, and API tests for Part 5.4 — Human-Approved Recovery."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import pytest
from alembic import command
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select, text
from sqlalchemy.exc import IntegrityError

from lighthouse_engine.api import create_app
from lighthouse_engine.application.pipelines import (
    consume_pipeline_recovery_sync,
    decide_pipeline_recovery_sync,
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
    SnapshotId,
)
from lighthouse_engine.domain.pipelines import (
    PipelineDefinition,
    PipelineStepDefinition,
    PipelineVersionApprovalStatus,
    PipelineVersionDefinition,
)
from lighthouse_engine.domain.recovery import (
    RECOVERY_DEFAULT_TTL_SECONDS,
    RECOVERY_TOKEN_PREFIX,
    ProposedColumnMapping,
    apply_column_mapping_to_schema,
    issue_recovery_approval_token,
    verify_recovery_approval_token,
)
from lighthouse_engine.domain.transformations import (
    TRANSFORMATION_CONFIGURATION_VERSION,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationLogicalType,
    TransformationSchema,
    TransformationSchemaColumn,
)
from lighthouse_engine.errors import (
    InvalidInputError,
    InvalidPipelineAuthorizationError,
    StateConflictError,
)
from lighthouse_engine.infrastructure.database import (
    PipelineRecoveryApprovalORM,
    apply_pipeline_approval_decision_tx,
    build_alembic_config,
    create_pipeline_tx,
    create_pipeline_version_tx,
    get_recovery_approval_tx,
    upgrade_database_to_head,
)

_SECRET = b"part-5-4-test-hmac-secret-32byte"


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


def _read_headers() -> dict[str, str]:
    return {"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"}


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
            "X-Lighthouse-Filename": "drifted.csv",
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
            name="Recovery test pipeline",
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
        decision_note="Approved for Part 5.4 recovery tests.",
        decided_by="test_suite",
        decided_at_utc=now,
    )
    return persisted


# ---------------------------------------------------------------------------
# 1. Pure domain mapping & HMAC token security (EXP-04C)
# ---------------------------------------------------------------------------


def test_proposed_mapping_validation_and_provenance() -> None:
    expected = _str_schema("id", "amount")
    incoming = _str_schema("id", "total_amount")
    mapping = ProposedColumnMapping.from_mapping({"id": "id", "total_amount": "amount"})
    mapped = apply_column_mapping_to_schema(expected, incoming, mapping)
    assert [c.name for c in mapped.columns] == ["id", "amount"]
    assert [c.source_column_ref for c in mapped.columns] == ["id", "total_amount"]

    # Reject duplicate target / missing incoming / extra incoming
    with pytest.raises(InvalidInputError):
        ProposedColumnMapping.from_mapping({"a": "id", "b": "id"})
    with pytest.raises(StateConflictError):
        apply_column_mapping_to_schema(
            expected, incoming, ProposedColumnMapping.from_mapping({"id": "id"})
        )
    with pytest.raises(StateConflictError):
        apply_column_mapping_to_schema(
            expected,
            incoming,
            ProposedColumnMapping.from_mapping({"id": "id", "other": "amount"}),
        )


def test_recovery_token_binding_tampering_and_exact_expiry_boundary() -> None:
    issued = dt.datetime(2026, 6, 15, 12, 0, 0, tzinfo=dt.UTC)
    token, binding = issue_recovery_approval_token(
        signing_secret=_SECRET,
        recovery_id="prec_tok_001",
        pipeline_id=PipelineId("pip_1"),
        version_id=PipelineVersionId("pver_1"),
        version_number=1,
        definition_fingerprint="1" * 64,
        dataset_id=DatasetId("ds_1"),
        source_snapshot_id=SnapshotId("snap_1"),
        materialization_id=MaterializationId("mat_1"),
        input_artifact_id=ArtifactId("art_1"),
        input_artifact_sha256="2" * 64,
        expected_schema_fingerprint="3" * 64,
        actual_schema_fingerprint="4" * 64,
        drift_status="compatible_rename_candidate",
        mapping_fingerprint="5" * 64,
        nonce="nonce_abc",
        issued_at_utc=issued,
        ttl_seconds=RECOVERY_DEFAULT_TTL_SECONDS,
    )
    assert token.startswith(f"{RECOVERY_TOKEN_PREFIX}1.")

    # 1 second before 24h expiry -> valid
    verified = verify_recovery_approval_token(
        token,
        signing_secret=_SECRET,
        expected_recovery_id="prec_tok_001",
        expected_pipeline_id=PipelineId("pip_1"),
        expected_version_id=PipelineVersionId("pver_1"),
        expected_definition_fingerprint="1" * 64,
        expected_dataset_id=DatasetId("ds_1"),
        expected_materialization_id=MaterializationId("mat_1"),
        expected_input_artifact_sha256="2" * 64,
        expected_actual_schema_fingerprint="4" * 64,
        expected_mapping_fingerprint="5" * 64,
        now_utc=binding.expires_at_utc - dt.timedelta(seconds=1),
    )
    assert verified.recovery_id == "prec_tok_001"

    # Exact boundary now == expires_at -> expired (EXP-04C)
    with pytest.raises(StateConflictError, match="expired"):
        verify_recovery_approval_token(
            token,
            signing_secret=_SECRET,
            expected_recovery_id="prec_tok_001",
            expected_pipeline_id=PipelineId("pip_1"),
            expected_version_id=PipelineVersionId("pver_1"),
            expected_definition_fingerprint="1" * 64,
            expected_dataset_id=DatasetId("ds_1"),
            expected_materialization_id=MaterializationId("mat_1"),
            expected_input_artifact_sha256="2" * 64,
            expected_actual_schema_fingerprint="4" * 64,
            expected_mapping_fingerprint="5" * 64,
            now_utc=binding.expires_at_utc,
        )

    # Tampered signature rejected
    with pytest.raises(InvalidPipelineAuthorizationError):
        verify_recovery_approval_token(
            token[:-1] + ("A" if token[-1] != "A" else "B"),
            signing_secret=_SECRET,
            expected_recovery_id="prec_tok_001",
            expected_pipeline_id=PipelineId("pip_1"),
            expected_version_id=PipelineVersionId("pver_1"),
            expected_definition_fingerprint="1" * 64,
            expected_dataset_id=DatasetId("ds_1"),
            expected_materialization_id=MaterializationId("mat_1"),
            expected_input_artifact_sha256="2" * 64,
            expected_actual_schema_fingerprint="4" * 64,
            expected_mapping_fingerprint="5" * 64,
            now_utc=issued,
        )

    # Wrong dataset rejected (cross-dataset reuse prevention)
    with pytest.raises(InvalidPipelineAuthorizationError):
        verify_recovery_approval_token(
            token,
            signing_secret=_SECRET,
            expected_recovery_id="prec_tok_001",
            expected_pipeline_id=PipelineId("pip_1"),
            expected_version_id=PipelineVersionId("pver_1"),
            expected_definition_fingerprint="1" * 64,
            expected_dataset_id=DatasetId("ds_other"),
            expected_materialization_id=MaterializationId("mat_1"),
            expected_input_artifact_sha256="2" * 64,
            expected_actual_schema_fingerprint="4" * 64,
            expected_mapping_fingerprint="5" * 64,
            now_utc=issued,
        )


# ---------------------------------------------------------------------------
# 2. End-to-end API, replay, expiry, triggers & deletion integration
# ---------------------------------------------------------------------------


def test_recovery_approval_lifecycle_api_triggers_and_deletion(tmp_path: Path) -> None:
    cfg = _app_cfg(tmp_path, "ws_recovery_54")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        headers = _mut_headers(client)
        rheaders = _read_headers()
        ds = _ingest_and_materialize(
            client,
            headers=headers,
            csv_bytes=b"id,total_amount\n1,10\n",
            dataset_name="Drifted Recovery DS",
            idem_key="p54-rec-1",
        )
        sf = app.state.session_factory
        _seed_approved_pipeline(sf, pipeline_id="pip_p54", version_id="pver_p54")
        mapping = {"id": "id", "total_amount": "amount"}

        # Explicit approve via HTTP API
        resp = client.post(
            "/api/v1/pipelines/pip_p54/versions/pver_p54/recovery-decision",
            headers=headers,
            json={
                "materialization_id": ds["materialization_id"],
                "proposed_mapping": mapping,
                "decision": "approve",
                "explicit_confirmation": True,
                "decided_by": "operator_1",
                "decision_note": "Confirmed rename total_amount -> amount.",
                "recovery_id": "prec_api_001",
            },
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["status"] == "approved"
        assert body["recovery_token"].startswith("lh_piprec_v1.")
        rec_token = body["recovery_token"]

        # GET lookup works & checks pipeline/version ownership
        got = client.get(
            "/api/v1/pipelines/pip_p54/versions/pver_p54/recovery-approvals/prec_api_001",
            headers=rheaders,
        )
        assert got.status_code == 200
        assert got.json()["mapping_fingerprint"] == body["mapping_fingerprint"]
        wrong_owner = client.get(
            "/api/v1/pipelines/pip_other/versions/pver_p54/recovery-approvals/prec_api_001",
            headers=rheaders,
        )
        assert wrong_owner.status_code == 409

        # Consume once succeeds; replay is blocked with 409.
        now = dt.datetime.fromisoformat(body["decided_at_utc"])
        consumed, _ = consume_pipeline_recovery_sync(
            cfg,
            sf,
            recovery_id="prec_api_001",
            recovery_token=rec_token,
            pipeline_id=PipelineId("pip_p54"),
            version_id=PipelineVersionId("pver_p54"),
            materialization_id=MaterializationId(ds["materialization_id"]),
            execution_id=ExecutionId("pipex_rec_001"),
            proposed_mapping=mapping,
            signing_secret=app.state.pipeline_signing_secret,
            now_utc=now + dt.timedelta(seconds=10),
        )
        assert consumed.status == "consumed"
        assert str(consumed.consumed_execution_id) == "pipex_rec_001"

        with pytest.raises(StateConflictError):
            consume_pipeline_recovery_sync(
                cfg,
                sf,
                recovery_id="prec_api_001",
                recovery_token=rec_token,
                pipeline_id=PipelineId("pip_p54"),
                version_id=PipelineVersionId("pver_p54"),
                materialization_id=MaterializationId(ds["materialization_id"]),
                execution_id=ExecutionId("pipex_rec_002"),
                proposed_mapping=mapping,
                signing_secret=app.state.pipeline_signing_secret,
                now_utc=now + dt.timedelta(seconds=20),
            )

        # Reject decision (DF-T010) issues no token.
        rej = client.post(
            "/api/v1/pipelines/pip_p54/versions/pver_p54/recovery-decision",
            headers=headers,
            json={
                "materialization_id": ds["materialization_id"],
                "proposed_mapping": mapping,
                "decision": "reject",
                "explicit_confirmation": True,
                "decided_by": "operator_1",
                "recovery_id": "prec_api_rej",
            },
        )
        assert rej.status_code == 200, rej.text
        assert rej.json()["status"] == "rejected"
        assert "recovery_token" not in rej.json()

        # Expired approval transitions approved -> expired on consumption attempt.
        exp_res = decide_pipeline_recovery_sync(
            cfg,
            sf,
            pipeline_id=PipelineId("pip_p54"),
            version_id=PipelineVersionId("pver_p54"),
            materialization_id=MaterializationId(ds["materialization_id"]),
            proposed_mapping=mapping,
            decision="approve",
            explicit_confirmation=True,
            decided_by="operator_1",
            signing_secret=app.state.pipeline_signing_secret,
            recovery_id="prec_api_exp",
            now_utc=now,
            ttl_seconds=60,
        )
        assert exp_res.recovery_token is not None
        with pytest.raises(StateConflictError, match="expired"):
            consume_pipeline_recovery_sync(
                cfg,
                sf,
                recovery_id="prec_api_exp",
                recovery_token=exp_res.recovery_token,
                pipeline_id=PipelineId("pip_p54"),
                version_id=PipelineVersionId("pver_p54"),
                materialization_id=MaterializationId(ds["materialization_id"]),
                execution_id=ExecutionId("pipex_rec_exp"),
                proposed_mapping=mapping,
                signing_secret=app.state.pipeline_signing_secret,
                now_utc=now + dt.timedelta(seconds=60),
            )

        # DB immutability & transition triggers fire.
        with pytest.raises(IntegrityError):
            with sf() as session:
                session.execute(
                    text(
                        "UPDATE pipeline_recovery_approvals "
                        "SET decided_by = 'tampered' WHERE id = 'prec_api_001'"
                    )
                )
                session.commit()
        with pytest.raises(IntegrityError):
            with sf() as session:
                session.execute(
                    text(
                        "UPDATE pipeline_recovery_approvals "
                        "SET status = 'approved' WHERE id = 'prec_api_rej'"
                    )
                )
                session.commit()

        # Dataset deletion removes recovery approvals cleanly.
        plan = client.get(f"/api/v1/datasets/{ds['dataset_id']}/deletion-plan", headers=rheaders)
        assert plan.status_code == 200, plan.text
        auth_del = client.post(
            f"/api/v1/datasets/{ds['dataset_id']}/deletion-authorization",
            headers=headers,
            json={
                "expected_plan_fingerprint": plan.json()["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        )
        assert auth_del.status_code == 200, auth_del.text
        exec_del = client.post(
            f"/api/v1/datasets/{ds['dataset_id']}/deletion-execution",
            headers=headers,
            json={
                "expected_plan_fingerprint": plan.json()["plan_fingerprint"],
                "confirmation_token": auth_del.json()["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert exec_del.status_code == 200, exec_del.text
        assert exec_del.json()["status"] == "completed"
        assert get_recovery_approval_tx(sf, recovery_id="prec_api_001") is None
        with sf() as session:
            assert (
                session.scalar(
                    select(PipelineRecoveryApprovalORM.id).where(
                        PipelineRecoveryApprovalORM.dataset_id == ds["dataset_id"]
                    )
                )
                is None
            )


def test_recovery_migration_downgrade_guards(tmp_path: Path) -> None:
    empty_db = tmp_path / "empty_rec.sqlite"
    head = upgrade_database_to_head(empty_db)
    assert head == "g4b5c6d7e8f9"
    alembic_cfg = build_alembic_config(empty_db)
    command.downgrade(alembic_cfg, "f3a4b5c6d7e8")
    command.upgrade(alembic_cfg, "head")
    eng = create_engine(f"sqlite:///{empty_db}")
    try:
        with eng.connect() as conn:
            rev = conn.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
        assert rev == "g4b5c6d7e8f9"
    finally:
        eng.dispose()


def test_end_to_end_recovery_api_executes_isolated_worker_with_mapping(tmp_path: Path) -> None:
    import polars as pl

    cfg = _app_cfg(tmp_path, "ws_recovery_e2e_54")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        headers = _mut_headers(client)
        rheaders = _read_headers()
        ds = _ingest_and_materialize(
            client,
            headers=headers,
            csv_bytes=b"id,total_amount\n1,  42  \n2,  99  \n",
            dataset_name="E2E Recovery DS",
            idem_key="p54-e2e-1",
        )
        sf = app.state.session_factory
        _seed_approved_pipeline(sf, pipeline_id="pip_p54_e2e", version_id="pver_p54_e2e")
        mapping = {"id": "id", "total_amount": "amount"}

        # 1. Drift detected; normal authorize blocked.
        drift = client.get(
            "/api/v1/pipelines/pip_p54_e2e/versions/pver_p54_e2e/schema-drift",
            params={"materialization_id": ds["materialization_id"]},
            headers=rheaders,
        )
        assert drift.status_code == 200
        assert drift.json()["status"] == "compatible_rename_candidate"
        blocked_auth = client.post(
            "/api/v1/pipelines/pip_p54_e2e/versions/pver_p54_e2e/authorize",
            headers=headers,
            json={
                "materialization_id": ds["materialization_id"],
                "explicit_confirmation": True,
            },
        )
        assert blocked_auth.status_code == 409

        # 2. Explicit human approval.
        approved = client.post(
            "/api/v1/pipelines/pip_p54_e2e/versions/pver_p54_e2e/recovery-decision",
            headers=headers,
            json={
                "materialization_id": ds["materialization_id"],
                "proposed_mapping": mapping,
                "decision": "approve",
                "explicit_confirmation": True,
                "decided_by": "operator_e2e",
                "recovery_id": "prec_e2e_001",
            },
        )
        assert approved.status_code == 200, approved.text
        rec_token = approved.json()["recovery_token"]

        # 3. Wrong mapping rejected before consumption.
        wrong_map = client.post(
            "/api/v1/pipelines/pip_p54_e2e/versions/pver_p54_e2e/execute-recovery",
            headers=headers,
            json={
                "materialization_id": ds["materialization_id"],
                "recovery_id": "prec_e2e_001",
                "recovery_token": rec_token,
                "proposed_mapping": {"id": "amount", "total_amount": "id"},
                "explicit_confirmation": True,
            },
        )
        assert wrong_map.status_code in {401, 403, 409}, wrong_map.text
        still_approved = get_recovery_approval_tx(sf, recovery_id="prec_e2e_001")
        assert still_approved is not None and still_approved.status == "approved"

        # 4. Real isolated worker executes with approved mapping.
        executed = client.post(
            "/api/v1/pipelines/pip_p54_e2e/versions/pver_p54_e2e/execute-recovery",
            headers=headers,
            json={
                "materialization_id": ds["materialization_id"],
                "recovery_id": "prec_e2e_001",
                "recovery_token": rec_token,
                "proposed_mapping": mapping,
                "explicit_confirmation": True,
            },
        )
        assert executed.status_code == 200, executed.text
        receipt = executed.json()
        assert receipt["integrity_verified"] is True

        # Verify actual Parquet output has mapped column names and trimmed values!
        out_path = cfg.layout.root / receipt["output_relative_path"]
        assert out_path.is_file()
        df_out = pl.read_parquet(out_path)
        assert df_out.columns == ["id", "amount"]
        assert df_out["id"].to_list() == ["1", "2"]
        assert df_out["amount"].to_list() == ["42", "99"]

        # Verify recovery approval is durably consumed and bound to execution_id.
        rec_after = get_recovery_approval_tx(sf, recovery_id="prec_e2e_001")
        assert rec_after is not None
        assert rec_after.status == "consumed"
        assert str(rec_after.consumed_execution_id) == receipt["execution_id"]

        # 5. Replay rejected with 409.
        replay = client.post(
            "/api/v1/pipelines/pip_p54_e2e/versions/pver_p54_e2e/execute-recovery",
            headers=headers,
            json={
                "materialization_id": ds["materialization_id"],
                "recovery_id": "prec_e2e_001",
                "recovery_token": rec_token,
                "proposed_mapping": mapping,
                "explicit_confirmation": True,
            },
        )
        assert replay.status_code == 409, replay.text


def test_recovery_execution_enforces_v2_quality_contract_blocking(tmp_path: Path) -> None:
    from lighthouse_engine.domain.quality_contracts import (
        QUALITY_CONTRACT_V2_SCHEMA_VERSION,
        QualityContractConfiguration,
    )
    from lighthouse_engine.infrastructure.database import ArtifactORM

    cfg = _app_cfg(tmp_path, "ws_recovery_v2_block_54")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        headers = _mut_headers(client)
        ds = _ingest_and_materialize(
            client,
            headers=headers,
            # Drifted header (total_amount -> amount) AND conflicting duplicate ID=1!
            csv_bytes=b"id,total_amount\n1,10\n1,20\n",
            dataset_name="Drifted V2 Blocked DS",
            idem_key="p54-v2-block",
        )
        now = dt.datetime(2026, 6, 15, 12, 0, 0, tzinfo=dt.UTC)
        sf = app.state.session_factory
        version = PipelineVersionDefinition(
            pipeline_id=PipelineId("pip_p54_v2"),
            version_id=PipelineVersionId("pver_p54_v2"),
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
            quality_contract=QualityContractConfiguration.from_mapping(
                {
                    "schema_version": QUALITY_CONTRACT_V2_SCHEMA_VERSION,
                    "standard_tolerance_percent": "0",
                    "rules": [],
                    "duplicate_handling": {
                        "key_columns": ["id"],
                        "missing_identifier_policy": {
                            "action": "quarantine",
                            "severity": "CRITICAL",
                        },
                        "exact_duplicate_disposition": "preserve",
                    },
                }
            ),
        )
        create_pipeline_tx(
            sf,
            definition=PipelineDefinition(
                pipeline_id=version.pipeline_id,
                name="Recovery V2 blocking pipeline",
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
            decision_id="pad_p54_v2",
            target_status=PipelineVersionApprovalStatus.APPROVED,
            explicit_confirmation=True,
            expected_definition_fingerprint=persisted.definition_fingerprint(),
            reason_code="test_approval",
            decision_note="Approved for Part 5.4 v2 blocking test.",
            decided_by="test_suite",
            decided_at_utc=now,
        )
        mapping = {"id": "id", "total_amount": "amount"}
        approved = client.post(
            "/api/v1/pipelines/pip_p54_v2/versions/pver_p54_v2/recovery-decision",
            headers=headers,
            json={
                "materialization_id": ds["materialization_id"],
                "proposed_mapping": mapping,
                "decision": "approve",
                "explicit_confirmation": True,
                "decided_by": "operator_v2",
                "recovery_id": "prec_v2_001",
            },
        )
        assert approved.status_code == 200, approved.text
        token = approved.json()["recovery_token"]

        blocked = client.post(
            "/api/v1/pipelines/pip_p54_v2/versions/pver_p54_v2/execute-recovery",
            headers=headers,
            json={
                "materialization_id": ds["materialization_id"],
                "recovery_id": "prec_v2_001",
                "recovery_token": token,
                "proposed_mapping": mapping,
                "explicit_confirmation": True,
            },
        )
        assert blocked.status_code == 422, blocked.text
        assert blocked.json()["error"]["code"] == "PIPELINE_QUALITY_CONTRACT_FAILED"

        # No processed_output published & recovery token stays consumed (no replay!).
        with sf() as session:
            assert (
                session.scalar(
                    select(ArtifactORM.id).where(
                        ArtifactORM.dataset_id == ds["dataset_id"],
                        ArtifactORM.category == "processed_output",
                    )
                )
                is None
            )
        rec = get_recovery_approval_tx(sf, recovery_id="prec_v2_001")
        assert rec is not None and rec.status == "consumed"

        replay = client.post(
            "/api/v1/pipelines/pip_p54_v2/versions/pver_p54_v2/execute-recovery",
            headers=headers,
            json={
                "materialization_id": ds["materialization_id"],
                "recovery_id": "prec_v2_001",
                "recovery_token": token,
                "proposed_mapping": mapping,
                "explicit_confirmation": True,
            },
        )
        assert replay.status_code == 409, replay.text
