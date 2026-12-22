"""Focused domain and HTTP integration tests for Part 5.3 — Schema Drift Detection."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

from fastapi.testclient import TestClient

from lighthouse_engine.api import create_app
from lighthouse_engine.config import AppConfig, PipelineExecutionPolicy
from lighthouse_engine.domain.connectors import CANONICAL_REPRESENTATION_VERSION
from lighthouse_engine.domain.identifiers import PipelineId, PipelineVersionId
from lighthouse_engine.domain.pipelines import (
    PipelineDefinition,
    PipelineStepDefinition,
    PipelineVersionApprovalStatus,
    PipelineVersionDefinition,
)
from lighthouse_engine.domain.schema_drift import SchemaDriftStatus, detect_schema_drift
from lighthouse_engine.domain.transformations import (
    TRANSFORMATION_CONFIGURATION_VERSION,
    TRANSFORMED_REPRESENTATION_VERSION,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationLogicalType,
    TransformationSchema,
    TransformationSchemaColumn,
)
from lighthouse_engine.infrastructure.database import (
    apply_pipeline_approval_decision_tx,
    create_pipeline_tx,
    create_pipeline_version_tx,
)


def _schema(
    *cols: tuple[str, TransformationLogicalType, bool],
    rep: str = CANONICAL_REPRESENTATION_VERSION,
) -> TransformationSchema:
    return TransformationSchema(
        columns=tuple(
            TransformationSchemaColumn(
                name=name,
                position=idx,
                column_type=TransformationColumnType(ltype),
                nullable=nullable,
            )
            for idx, (name, ltype, nullable) in enumerate(cols)
        ),
        representation_version=rep,
    )


def _str_schema(*names: str, rep: str = CANONICAL_REPRESENTATION_VERSION) -> TransformationSchema:
    return _schema(*((n, TransformationLogicalType.STRING, True) for n in names), rep=rep)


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
            "X-Lighthouse-Filename": "incoming.csv",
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


# ---------------------------------------------------------------------------
# Pure domain tests (EXP-04B, DF-T008, DF-T009)
# ---------------------------------------------------------------------------


def test_drift_matched_and_reordered_only() -> None:
    expected = _str_schema("id", "amount", "date")
    matched = detect_schema_drift(expected, _str_schema("id", "amount", "date"))
    assert matched.status == SchemaDriftStatus.MATCHED
    assert matched.is_compatible is True
    assert matched.requires_approval is False
    assert matched.auto_applied is False
    assert matched.rename_candidate is None

    reordered = detect_schema_drift(expected, _str_schema("amount", "id", "date"))
    assert reordered.status == SchemaDriftStatus.REORDERED_ONLY
    assert reordered.is_compatible is False
    assert reordered.requires_approval is True
    assert reordered.auto_applied is False
    assert reordered.reordered_columns == ("amount", "id")
    assert reordered.rename_candidate is None


def test_df_t008_compatible_rename_candidate_requires_approval() -> None:
    expected = _str_schema("id", "amount")
    actual = _str_schema("id", "donor_age")  # EXP-04B semantic counterexample
    report = detect_schema_drift(expected, actual)
    assert report.status == SchemaDriftStatus.COMPATIBLE_RENAME_CANDIDATE
    assert report.is_compatible is False
    assert report.requires_approval is True
    assert report.auto_applied is False
    assert report.missing_columns == ("amount",)
    assert report.unexpected_columns == ("donor_age",)
    assert report.rename_candidate is not None
    assert report.rename_candidate.expected_column_name == "amount"
    assert report.rename_candidate.incoming_column_name == "donor_age"
    assert report.rename_candidate.requires_approval is True
    assert report.rename_candidate.auto_applied is False
    assert "semantic" in report.rename_candidate.confidence_note.lower()


def test_df_t009_ambiguous_drift_never_auto_maps() -> None:
    expected = _str_schema("id", "amount", "currency")
    # 2 missing, 2 unexpected
    r_2_2 = detect_schema_drift(expected, _str_schema("id", "total", "unit"))
    assert r_2_2.status == SchemaDriftStatus.AMBIGUOUS_DRIFT
    assert r_2_2.requires_approval is True
    assert r_2_2.auto_applied is False
    assert r_2_2.rename_candidate is None
    assert r_2_2.missing_columns == ("amount", "currency")
    assert r_2_2.unexpected_columns == ("total", "unit")

    # 2 missing, 1 unexpected
    r_2_1 = detect_schema_drift(expected, _str_schema("id", "total"))
    assert r_2_1.status == SchemaDriftStatus.AMBIGUOUS_DRIFT
    assert r_2_1.rename_candidate is None

    # 1 missing, 2 unexpected
    r_1_2 = detect_schema_drift(expected, _str_schema("id", "amount_a", "amount_b", "currency"))
    assert r_1_2.status == SchemaDriftStatus.AMBIGUOUS_DRIFT
    assert r_1_2.rename_candidate is None


def test_incompatible_drift_cases() -> None:
    expected = _str_schema("id", "amount")
    # Missing-only
    assert detect_schema_drift(expected, _str_schema("id")).status == (
        SchemaDriftStatus.INCOMPATIBLE_DRIFT
    )
    # Extra-only
    assert detect_schema_drift(expected, _str_schema("id", "amount", "note")).status == (
        SchemaDriftStatus.INCOMPATIBLE_DRIFT
    )
    # Representation mismatch
    assert (
        detect_schema_drift(
            expected,
            _str_schema("id", "amount", rep=TRANSFORMED_REPRESENTATION_VERSION),
        ).status
        == SchemaDriftStatus.INCOMPATIBLE_DRIFT
    )

    # Type mismatch on same column name (using transformed representation)
    typed_actual = _schema(
        ("id", TransformationLogicalType.STRING, True),
        ("amount", TransformationLogicalType.INT64, True),
        rep=TRANSFORMED_REPRESENTATION_VERSION,
    )
    r_type = detect_schema_drift(expected, typed_actual)
    assert r_type.status == SchemaDriftStatus.INCOMPATIBLE_DRIFT
    assert r_type.representation_mismatch is True
    assert r_type.type_mismatches == ("amount",)

    # Nullability mismatch (using transformed representation)
    null_actual = _schema(
        ("id", TransformationLogicalType.STRING, True),
        ("amount", TransformationLogicalType.STRING, False),
        rep=TRANSFORMED_REPRESENTATION_VERSION,
    )
    r_null = detect_schema_drift(expected, null_actual)
    assert r_null.status == SchemaDriftStatus.INCOMPATIBLE_DRIFT
    assert r_null.nullability_mismatches == ("amount",)

    # 1-missing / 1-unexpected with incompatible types -> never suggests rename candidate
    incompat_pair = _schema(
        ("id", TransformationLogicalType.STRING, True),
        ("total_amount", TransformationLogicalType.INT64, True),
        rep=TRANSFORMED_REPRESENTATION_VERSION,
    )
    r_pair = detect_schema_drift(expected, incompat_pair)
    assert r_pair.status == SchemaDriftStatus.INCOMPATIBLE_DRIFT
    assert r_pair.rename_candidate is None

    # Determinism check
    assert (
        r_pair.to_canonical_dict()
        == detect_schema_drift(expected, incompat_pair).to_canonical_dict()
    )


# ---------------------------------------------------------------------------
# End-to-end HTTP API & authorization blocking integration
# ---------------------------------------------------------------------------


def test_schema_drift_api_and_authorization_blocking(tmp_path: Path) -> None:
    cfg = _app_cfg(tmp_path, "ws_schema_drift_53")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        headers = _mut_headers(client)
        rheaders = _read_headers()
        ds_match = _ingest_and_materialize(
            client,
            headers=headers,
            csv_bytes=b"id,amount\n1,10\n",
            dataset_name="Matched DS",
            idem_key="p53-match",
        )
        ds_rename = _ingest_and_materialize(
            client,
            headers=headers,
            csv_bytes=b"id,total_amount\n1,10\n",
            dataset_name="Rename DS",
            idem_key="p53-rename",
        )
        ds_ambig = _ingest_and_materialize(
            client,
            headers=headers,
            csv_bytes=b"donor_id,total_amount\n1,10\n",
            dataset_name="Ambiguous DS",
            idem_key="p53-ambig",
        )

        now = dt.datetime(2026, 6, 15, 12, 0, 0, tzinfo=dt.UTC)
        sf = app.state.session_factory
        version = PipelineVersionDefinition(
            pipeline_id=PipelineId("pip_p53_drift"),
            version_id=PipelineVersionId("pver_p53_drift"),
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
                name="Drift test pipeline",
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
            decision_id="pad_p53_drift",
            target_status=PipelineVersionApprovalStatus.APPROVED,
            explicit_confirmation=True,
            expected_definition_fingerprint=persisted.definition_fingerprint(),
            reason_code="test_approval",
            decision_note="Approved for Part 5.3 drift tests.",
            decided_by="test_suite",
            decided_at_utc=now,
        )

        base_url = "/api/v1/pipelines/pip_p53_drift/versions/pver_p53_drift/schema-drift"

        # Matched
        r_m = client.get(
            base_url,
            params={"materialization_id": ds_match["materialization_id"]},
            headers=rheaders,
        )
        assert r_m.status_code == 200, r_m.text
        assert r_m.json()["status"] == "matched"
        assert r_m.json()["requires_approval"] is False
        assert r_m.json()["auto_applied"] is False

        # DF-T008: single compatible rename candidate
        r_r = client.get(
            base_url,
            params={"materialization_id": ds_rename["materialization_id"]},
            headers=rheaders,
        )
        assert r_r.status_code == 200, r_r.text
        body_r = r_r.json()
        assert body_r["status"] == "compatible_rename_candidate"
        assert body_r["requires_approval"] is True
        assert body_r["auto_applied"] is False
        assert body_r["rename_candidate"]["expected_column_name"] == "amount"
        assert body_r["rename_candidate"]["incoming_column_name"] == "total_amount"

        # DF-T009: ambiguous drift
        r_a = client.get(
            base_url,
            params={"materialization_id": ds_ambig["materialization_id"]},
            headers=rheaders,
        )
        assert r_a.status_code == 200, r_a.text
        body_a = r_a.json()
        assert body_a["status"] == "ambiguous_drift"
        assert body_a["requires_approval"] is True
        assert body_a["auto_applied"] is False
        assert body_a["rename_candidate"] is None

        # Authorize blocks both drifted datasets with 409 and never issues tokens.
        auth_r = client.post(
            "/api/v1/pipelines/pip_p53_drift/versions/pver_p53_drift/authorize",
            headers=headers,
            json={
                "materialization_id": ds_rename["materialization_id"],
                "explicit_confirmation": True,
            },
        )
        assert auth_r.status_code == 409, auth_r.text
        assert "confirmation_token" not in auth_r.json()

        auth_a = client.post(
            "/api/v1/pipelines/pip_p53_drift/versions/pver_p53_drift/authorize",
            headers=headers,
            json={
                "materialization_id": ds_ambig["materialization_id"],
                "explicit_confirmation": True,
            },
        )
        assert auth_a.status_code == 409, auth_a.text
        assert "confirmation_token" not in auth_a.json()

        # Cross-origin read guard rejects untrusted Origin
        r_unauth = client.get(
            base_url,
            params={"materialization_id": ds_match["materialization_id"]},
            headers={"Origin": "https://evil.example", "X-Lighthouse-Request": "1"},
        )
        assert r_unauth.status_code == 403

        # Wrong pipeline_id / unknown version_id
        r_wrong = client.get(
            "/api/v1/pipelines/pip_other/versions/pver_p53_drift/schema-drift",
            params={"materialization_id": ds_match["materialization_id"]},
            headers=rheaders,
        )
        assert r_wrong.status_code == 409
        r_missing = client.get(
            "/api/v1/pipelines/pip_p53_drift/versions/pver_missing/schema-drift",
            params={"materialization_id": ds_match["materialization_id"]},
            headers=rheaders,
        )
        assert r_missing.status_code == 404
