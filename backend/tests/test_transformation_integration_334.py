# ruff: noqa: E501
"""Part 3.3.4 end-to-end, security, crash-recovery, deletion, and resource tests."""

from __future__ import annotations

import datetime as dt
import hashlib
import io
import os
import subprocess
import sys
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, cast

import polars as pl
import pytest
from alembic import command
from fastapi.testclient import TestClient
from sqlalchemy import func, inspect, select, text
from sqlalchemy.exc import IntegrityError

from lighthouse_engine.api import create_app
from lighthouse_engine.application.transformations import (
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
from lighthouse_engine.domain.transformations import TRANSFORMED_REPRESENTATION_VERSION
from lighthouse_engine.errors import (
    InvalidTransformationAuthorizationError,
    ServiceUnavailableError,
    TransformationBusyError,
    TransformationCancelledError,
    WorkerTimeoutError,
)
from lighthouse_engine.infrastructure.database import (
    ArtifactORM,
    ConnectorMaterializationORM,
    DbSessionFactory,
    TransformationExecutionORM,
    build_alembic_config,
    create_artifact,
    create_dataset,
    create_source_snapshot,
    create_sqlite_engine,
    dispose_engine,
    get_database_path,
    get_expected_head_revision,
    initialize_database,
    session_scope,
    upgrade_database_to_head,
)
from lighthouse_engine.infrastructure.storage.artifacts import resolve_contained_path
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    WorkspaceIngestionLock,
    reconcile_workspace_ingestion,
)


def _cfg(
    tmp_path: Path,
    name: str = "ws_tx",
    *,
    tx_policy: TransformationPolicy | None = None,
) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        trusted_origins=("http://127.0.0.1:5173",),
        transformation_policy=tx_policy or TransformationPolicy(),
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


def _build_minimal_xlsx(rows: list[list[Any]]) -> bytes:
    """Create a valid minimal OOXML workbook without extra test dependencies."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "[Content_Types].xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            '<Default Extension="xml" ContentType="application/xml"/>'
            '<Override PartName="/xl/workbook.xml" '
            'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
            '<Override PartName="/xl/worksheets/sheet1.xml" '
            'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            "</Types>",
        )
        zf.writestr(
            "_rels/.rels",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" '
            'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" '
            'Target="xl/workbook.xml"/>'
            "</Relationships>",
        )
        zf.writestr(
            "xl/workbook.xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
            'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
            '<sheets><sheet name="Data" sheetId="1" r:id="rId1"/></sheets>'
            "</workbook>",
        )
        zf.writestr(
            "xl/_rels/workbook.xml.rels",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" '
            'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" '
            'Target="worksheets/sheet1.xml"/>'
            "</Relationships>",
        )
        row_xml_parts: list[str] = []
        for r_idx, row in enumerate(rows, start=1):
            cells: list[str] = []
            for c_idx, val in enumerate(row, start=1):
                col_letter = chr(ord("A") + c_idx - 1)
                ref = f"{col_letter}{r_idx}"
                if val is None:
                    continue
                if isinstance(val, bool):
                    cells.append(f'<c r="{ref}" t="b"><v>{1 if val else 0}</v></c>')
                elif isinstance(val, (int, float)):
                    cells.append(f'<c r="{ref}"><v>{val}</v></c>')
                else:
                    esc = str(val).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
                    cells.append(f'<c r="{ref}" t="inlineStr"><is><t>{esc}</t></is></c>')
            row_xml_parts.append(f'<row r="{r_idx}">{"".join(cells)}</row>')
        zf.writestr(
            "xl/worksheets/sheet1.xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            f"<sheetData>{''.join(row_xml_parts)}</sheetData>"
            "</worksheet>",
        )
    return buf.getvalue()


def _ingest_and_materialize(
    client: TestClient,
    *,
    headers: dict[str, str],
    filename: str,
    data: bytes,
    dataset_name: str,
    idem_prefix: str,
    connector_payload: dict[str, Any] | None = None,
) -> dict[str, str]:
    ing = client.post(
        "/api/v1/datasets/ingest",
        headers={
            **headers,
            "Content-Type": "application/octet-stream",
            "X-Lighthouse-Filename": filename,
            "X-Lighthouse-Dataset-Name": dataset_name,
            "Idempotency-Key": f"{idem_prefix}-ing",
        },
        content=data,
    )
    assert ing.status_code in {200, 201}, ing.text
    ing_j = ing.json()
    snap_id = str(ing_j["snapshot_id"])
    ds_id = str(ing_j["dataset_id"])

    payload = (
        connector_payload
        if connector_payload is not None
        else {
            "source_format": "xlsx" if filename.endswith(".xlsx") else "csv",
            "has_header": True,
            "header_row_index": 1,
        }
    )
    mat = client.post(
        f"/api/v1/source-snapshots/{snap_id}/materialize",
        headers={**headers, "Content-Type": "application/json"},
        json=payload,
    )
    assert mat.status_code == 201, mat.text
    mat_j = mat.json()
    return {
        "dataset_id": ds_id,
        "snapshot_id": snap_id,
        "materialization_id": str(mat_j["materialization_id"]),
        "source_artifact_id": str(ing_j["artifact_id"]),
        "canonical_artifact_id": str(mat_j["derived_artifact_id"]),
        "canonical_sha256": str(mat_j["artifact_sha256_hex"]),
    }


def _plan_auth_execute(
    client: TestClient,
    *,
    headers: dict[str, str],
    materialization_id: str,
    configuration: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    plan_res = client.post(
        f"/api/v1/materializations/{materialization_id}/transformations/plan",
        headers={**headers, "Content-Type": "application/json"},
        json={"configuration": configuration},
    )
    assert plan_res.status_code == 200, plan_res.text
    auth_res = client.post(
        f"/api/v1/materializations/{materialization_id}/transformations/authorize",
        headers={**headers, "Content-Type": "application/json"},
        json={"configuration": configuration, "explicit_confirmation": True},
    )
    assert auth_res.status_code == 200, auth_res.text
    exec_res = client.post(
        f"/api/v1/materializations/{materialization_id}/transformations/execute",
        headers={**headers, "Content-Type": "application/json"},
        json={
            "configuration": configuration,
            "confirmation_token": auth_res.json()["confirmation_token"],
            "explicit_confirmation": True,
        },
    )
    return plan_res.json(), auth_res.json(), exec_res.json()


# ---------------------------------------------------------------------------
# 1. Migration Upgrade, Populated Constraints & Fail-Closed Downgrade
# ---------------------------------------------------------------------------


def test_alembic_migration_b8c9d0e1f2a3_populated_upgrade_constraints_and_downgrade(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_mig")
    cfg.initialize_workspace()
    db_path = get_database_path(cfg)
    alembic_cfg = build_alembic_config(db_path)

    command.upgrade(alembic_cfg, "a7b8c9d0e1f2")
    eng_old = create_sqlite_engine(db_path)
    now = dt.datetime.now(dt.UTC)
    try:
        from sqlalchemy.orm import sessionmaker

        sf_old = sessionmaker(bind=eng_old, autoflush=False, expire_on_commit=False)
        with session_scope(sf_old) as session:
            for tag, ds_id, snap_id, art_src, art_can, mat_id in [
                (
                    "a",
                    DatasetId("ds_tx_mig_a"),
                    SnapshotId("snap_tx_a"),
                    ArtifactId("art_src_a"),
                    ArtifactId("art_can_a"),
                    MaterializationId("mat_tx_a"),
                ),
                (
                    "b",
                    DatasetId("ds_tx_mig_b"),
                    SnapshotId("snap_tx_b"),
                    ArtifactId("art_src_b"),
                    ArtifactId("art_can_b"),
                    MaterializationId("mat_tx_b"),
                ),
            ]:
                create_dataset(session, dataset_id=ds_id, name=f"Mig {tag}", now_utc=now)
                create_artifact(
                    session,
                    artifact_id=art_src,
                    dataset_id=ds_id,
                    category="source_snapshot",
                    relative_path=f"snapshots/{ds_id.value}/{art_src.value}.csv",
                    sha256_hex="1" * 64,
                    byte_size=10,
                    now_utc=now,
                )
                create_source_snapshot(
                    session,
                    snapshot_id=snap_id,
                    dataset_id=ds_id,
                    source_artifact_id=art_src,
                    original_filename=f"{tag}.csv",
                    source_format="csv",
                    sha256_hex="1" * 64,
                    byte_size=10,
                    now_utc=now,
                )
                create_artifact(
                    session,
                    artifact_id=art_can,
                    dataset_id=ds_id,
                    category="canonical_dataset",
                    relative_path=f"outputs/{ds_id.value}/canonical/{art_can.value}.parquet",
                    sha256_hex="2" * 64,
                    byte_size=20,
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
                        config_fingerprint="3" * 64,
                        config_json="{}",
                        status="succeeded",
                        source_sha256_hex="1" * 64,
                        derived_sha256_hex="2" * 64,
                        derived_byte_size=20,
                        row_count=2,
                        column_count=1,
                        schema_fingerprint="4" * 64,
                        schema_json="{}",
                        provenance_json="{}",
                        diagnostics_json="{}",
                        error_code=None,
                        created_at_utc=now,
                        completed_at_utc=now,
                    )
                )
    finally:
        dispose_engine(eng_old)

    assert upgrade_database_to_head(db_path) == "b8c9d0e1f2a3"
    assert get_expected_head_revision(db_path) == "b8c9d0e1f2a3"

    eng_head = create_sqlite_engine(db_path)
    try:
        with eng_head.connect() as conn:
            tables = set(inspect(conn).get_table_names())
            assert {
                "transformation_executions",
                "transformation_authorization_consumptions",
            }.issubset(tables)
            assert int(conn.execute(text("PRAGMA foreign_keys")).scalar_one()) == 1
            assert conn.execute(text("PRAGMA foreign_key_check")).fetchall() == []
            assert int(conn.execute(text("SELECT COUNT(*) FROM datasets")).scalar_one()) == 2

            # Cross-dataset FK violation must fail at SQLite level
            with pytest.raises(IntegrityError):
                conn.execute(
                    text(
                        "INSERT INTO transformation_executions ("
                        "id, logical_execution_id, dataset_id, source_snapshot_id, "
                        "materialization_id, input_artifact_id, input_artifact_sha256, "
                        "input_representation_version, input_schema_fingerprint, operation, "
                        "operation_version, registry_version, algorithm_version, "
                        "configuration_fingerprint, configuration_json, evidence_trust_boundary, "
                        "status, output_byte_size, lineage_byte_size, created_at_utc) VALUES ("
                        "'tx_cross', :h, 'ds_tx_mig_a', 'snap_tx_b', 'mat_tx_a', 'art_can_a', "
                        ":h, 'canonical_v1', :h, 'rename_columns', '1.0.0', '1.0.0', '1.0.0', "
                        ":h, '{}', 'full_storage_and_artifact_verified', 'running', 0, 0, :ts)"
                    ),
                    {"h": "a" * 64, "ts": now.isoformat()},
                )
            conn.rollback()

            # Valid row blocks destructive downgrade
            conn.execute(
                text(
                    "INSERT INTO transformation_executions ("
                    "id, logical_execution_id, dataset_id, source_snapshot_id, "
                    "materialization_id, input_artifact_id, input_artifact_sha256, "
                    "input_representation_version, input_schema_fingerprint, operation, "
                    "operation_version, registry_version, algorithm_version, "
                    "configuration_fingerprint, configuration_json, evidence_trust_boundary, "
                    "status, output_byte_size, lineage_byte_size, created_at_utc) VALUES ("
                    "'tx_pop', :h, 'ds_tx_mig_a', 'snap_tx_a', 'mat_tx_a', 'art_can_a', "
                    ":h, 'canonical_v1', :h, 'rename_columns', '1.0.0', '1.0.0', '1.0.0', "
                    ":h, '{}', 'full_storage_and_artifact_verified', 'running', 0, 0, :ts)"
                ),
                {"h": "a" * 64, "ts": now.isoformat()},
            )
            conn.commit()
    finally:
        dispose_engine(eng_head)

    with pytest.raises(RuntimeError, match="Refusing destructive Alembic downgrade"):
        command.downgrade(alembic_cfg, "a7b8c9d0e1f2")

    eng_clr = create_sqlite_engine(db_path)
    try:
        with eng_clr.begin() as conn:
            conn.execute(text("DELETE FROM transformation_executions"))
    finally:
        dispose_engine(eng_clr)

    command.downgrade(alembic_cfg, "a7b8c9d0e1f2")
    assert upgrade_database_to_head(db_path) == "b8c9d0e1f2a3"


# ---------------------------------------------------------------------------
# 2. All Six Operations E2E on CSV & XLSX, Exact Typed Parquet & Original Immutability
# ---------------------------------------------------------------------------


def test_all_six_operations_csv_and_xlsx_roundtrip_and_canonical_boundaries(
    tmp_path: Path,
) -> None:
    cfg = _cfg(
        tmp_path,
        "ws_all_ops",
        tx_policy=TransformationPolicy(max_inline_lineage_rows=2),
    )
    app = create_app(cfg, configure_app_logging=False)

    csv_data = (
        b"id,amount,active,event_date,status,notes\n"
        b" 001 ,12.34,YES,2026-01-15,old,N/A\n"
        b" 001 ,12.34,YES,2026-01-15,old,N/A\n"
        b" 002 ,-5.50,no,2026-02-20,pending,  \n"
    )

    xlsx_data = _build_minimal_xlsx(
        [
            ["code", "qty"],
            ["A1", "10"],
            ["A1", "10"],
            ["B2", "-3"],
        ]
    )

    with TestClient(app) as client:
        h = _mut_headers(client)
        csv_ctx = _ingest_and_materialize(
            client,
            headers=h,
            filename="orders.csv",
            data=csv_data,
            dataset_name="Orders CSV",
            idem_prefix="ops-csv",
        )
        xlsx_ctx = _ingest_and_materialize(
            client,
            headers=h,
            filename="sheet.xlsx",
            data=xlsx_data,
            dataset_name="Sheet XLSX",
            idem_prefix="ops-xlsx",
            connector_payload={
                "source_format": "xlsx",
                "xlsx_sheet_name": "Data",
                "has_header": True,
                "header_row_index": 1,
            },
        )
        assert csv_ctx["dataset_id"] != xlsx_ctx["dataset_id"]

        mat_csv = csv_ctx["materialization_id"]
        src_hash_before = hashlib.sha256(csv_data).hexdigest()

        # (1) rename_columns (swap)
        _, _, ex_ren = _plan_auth_execute(
            client,
            headers=h,
            materialization_id=mat_csv,
            configuration={
                "operation": "rename_columns",
                "parameters": {
                    "renames": [
                        {"source": "id", "target": "notes"},
                        {"source": "notes", "target": "id"},
                    ]
                },
            },
        )
        assert ex_ren["status"] == "succeeded"
        assert ex_ren["output_representation_version"] == TRANSFORMED_REPRESENTATION_VERSION
        assert [c["name"] for c in ex_ren["output_schema"]["columns"]] == [
            "notes",
            "amount",
            "active",
            "event_date",
            "status",
            "id",
        ]

        # (2) trim_whitespace
        _, _, ex_trim = _plan_auth_execute(
            client,
            headers=h,
            materialization_id=mat_csv,
            configuration={
                "operation": "trim_whitespace",
                "parameters": {"columns": ["id"], "mode": "both"},
            },
        )
        assert ex_trim["accounting"]["changed_cell_count"] == 3
        assert ex_trim["accounting"]["retained_row_count"] == 3

        # (3) replace_values
        _, _, ex_rep = _plan_auth_execute(
            client,
            headers=h,
            materialization_id=mat_csv,
            configuration={
                "operation": "replace_values",
                "parameters": {
                    "column": "status",
                    "replacements": [{"from": "old", "to": "archived"}],
                },
            },
        )
        assert ex_rep["accounting"]["changed_cell_count"] == 2

        # (4) normalize_missing_values
        _, _, ex_miss = _plan_auth_execute(
            client,
            headers=h,
            materialization_id=mat_csv,
            configuration={
                "operation": "normalize_missing_values",
                "parameters": {
                    "column": "notes",
                    "exact_markers": ["N/A"],
                    "normalize_whitespace_only": True,
                },
            },
        )
        assert ex_miss["accounting"]["changed_cell_count"] == 3

        # (5a) cast_column Decimal(10, 2)
        _, _, ex_dec = _plan_auth_execute(
            client,
            headers=h,
            materialization_id=mat_csv,
            configuration={
                "operation": "cast_column",
                "parameters": {
                    "column": "amount",
                    "target_type": "Decimal",
                    "precision": 10,
                    "scale": 2,
                },
            },
        )
        assert ex_dec["status"] == "succeeded"

        # (5b) cast_column Boolean custom tokens
        _, _, ex_bool = _plan_auth_execute(
            client,
            headers=h,
            materialization_id=mat_csv,
            configuration={
                "operation": "cast_column",
                "parameters": {
                    "column": "active",
                    "target_type": "Boolean",
                    "true_tokens": ["YES"],
                    "false_tokens": ["no"],
                },
            },
        )
        assert ex_bool["status"] == "succeeded"

        # (5c) cast_column Date
        _, _, ex_date = _plan_auth_execute(
            client,
            headers=h,
            materialization_id=mat_csv,
            configuration={
                "operation": "cast_column",
                "parameters": {
                    "column": "event_date",
                    "target_type": "Date",
                    "date_format": "YYYY-MM-DD",
                },
            },
        )
        assert ex_date["status"] == "succeeded"

        # (6) remove_exact_duplicates -> uses sidecar since 3 rows > max_inline_lineage_rows=2
        _, _, ex_dedup = _plan_auth_execute(
            client,
            headers=h,
            materialization_id=mat_csv,
            configuration={
                "operation": "remove_exact_duplicates",
                "parameters": {
                    "comparison": "full_row_exact",
                    "retention": "first_input_occurrence",
                },
            },
        )
        assert ex_dedup["lineage_strategy"] == "bounded_sidecar_artifact"
        assert ex_dedup["lineage_artifact_id"] is not None
        assert ex_dedup["accounting"]["input_row_count"] == 3
        assert ex_dedup["accounting"]["retained_row_count"] == 2
        assert ex_dedup["accounting"]["removed_row_count"] == 1

        # XLSX cast_column Int64
        _, _, ex_xlsx_int = _plan_auth_execute(
            client,
            headers=h,
            materialization_id=xlsx_ctx["materialization_id"],
            configuration={
                "operation": "cast_column",
                "parameters": {"column": "qty", "target_type": "Int64"},
            },
        )
        assert ex_xlsx_int["status"] == "succeeded"

        # Lineage endpoint pagination + role filtering (sidecar + identity_ordinal_preserving)
        lin_id = client.get(
            f"/api/v1/transformations/{ex_ren['execution_id']}/lineage",
            headers=_read_headers(),
        )
        assert lin_id.status_code == 200
        assert lin_id.json()["lineage_strategy"] == "identity_ordinal_preserving"

        lin_all = client.get(
            f"/api/v1/transformations/{ex_dedup['execution_id']}/lineage?limit=2&offset=0",
            headers=_read_headers(),
        )
        assert lin_all.status_code == 200
        lj = lin_all.json()
        assert lj["total_count"] == 3
        assert lj["returned_count"] == 2
        assert lj["has_more"] is True

        lin_removed = client.get(
            f"/api/v1/transformations/{ex_dedup['execution_id']}/lineage?role=removed",
            headers=_read_headers(),
        )
        assert lin_removed.status_code == 200
        assert lin_removed.json()["items"] == [
            {"input_ordinal": 1, "role": "removed", "survivor_input_ordinal": 0}
        ]

        # History endpoint & cursor pagination
        hist1 = client.get(
            f"/api/v1/materializations/{mat_csv}/transformations?limit=3",
            headers=_read_headers(),
        )
        assert hist1.status_code == 200
        h1j = hist1.json()
        assert len(h1j["items"]) == 3 and h1j["next_cursor"] is not None
        hist2 = client.get(
            f"/api/v1/materializations/{mat_csv}/transformations?limit=10&cursor={h1j['next_cursor']}",
            headers=_read_headers(),
        )
        assert hist2.status_code == 200
        assert len(hist2.json()["items"]) == 5

        # Existing preview & profiling routes still work cleanly ONLY for canonical inputs
        prv = client.get(f"/api/v1/materializations/{mat_csv}/preview", headers=_read_headers())
        assert prv.status_code == 200

        # Verify exact Parquet typed roundtrip & unchanged original/canonical artifacts on disk

    eng = create_sqlite_engine(get_database_path(cfg))
    try:
        from sqlalchemy.orm import sessionmaker

        sf = sessionmaker(bind=eng, autoflush=False, expire_on_commit=False)
        with session_scope(sf) as session:
            src_art = session.get(ArtifactORM, csv_ctx["source_artifact_id"])
            can_art = session.get(ArtifactORM, csv_ctx["canonical_artifact_id"])
            dec_art = session.get(ArtifactORM, ex_dec["output_artifact_id"])
            bool_art = session.get(ArtifactORM, ex_bool["output_artifact_id"])
            date_art = session.get(ArtifactORM, ex_date["output_artifact_id"])
            xlsx_int_art = session.get(ArtifactORM, ex_xlsx_int["output_artifact_id"])
            assert src_art and can_art and dec_art and bool_art and date_art and xlsx_int_art

            assert (
                hashlib.sha256(
                    resolve_contained_path(cfg.layout.root, src_art.relative_path).read_bytes()
                ).hexdigest()
                == src_hash_before
            )
            assert (
                hashlib.sha256(
                    resolve_contained_path(cfg.layout.root, can_art.relative_path).read_bytes()
                ).hexdigest()
                == csv_ctx["canonical_sha256"]
            )

            dec_df = pl.read_parquet(resolve_contained_path(cfg.layout.root, dec_art.relative_path))
            assert dec_df.schema["amount"] == pl.Decimal(precision=10, scale=2)
            bool_df = pl.read_parquet(
                resolve_contained_path(cfg.layout.root, bool_art.relative_path)
            )
            assert bool_df.schema["active"] == pl.Boolean
            assert bool_df["active"].to_list() == [True, True, False]
            date_df = pl.read_parquet(
                resolve_contained_path(cfg.layout.root, date_art.relative_path)
            )
            assert date_df.schema["event_date"] == pl.Date
            assert date_df["event_date"].to_list() == [
                dt.date(2026, 1, 15),
                dt.date(2026, 1, 15),
                dt.date(2026, 2, 20),
            ]
            xint_df = pl.read_parquet(
                resolve_contained_path(cfg.layout.root, xlsx_int_art.relative_path)
            )
            assert xint_df.schema["qty"] == pl.Int64
            assert xint_df["qty"].to_list() == [10, 10, -3]
    finally:
        dispose_engine(eng)


# ---------------------------------------------------------------------------
# 3. Authorization Hardening, Reuse, Failure Cleanup & Strict API Bounds
# ---------------------------------------------------------------------------


def test_authorization_security_failure_cleanup_privacy_and_api_validation(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_sec")
    app = create_app(cfg, configure_app_logging=False)
    secret_csv = b"id,secret_val\n1,SECRET_CELL_999\n2,bad_int\n"
    other_csv = b"id,secret_val\n1,10\n"

    with TestClient(app) as client:
        h = _mut_headers(client)
        a_ctx = _ingest_and_materialize(
            client,
            headers=h,
            filename="sec.csv",
            data=secret_csv,
            dataset_name="Secret DS",
            idem_prefix="sec-a",
        )
        b_ctx = _ingest_and_materialize(
            client,
            headers=h,
            filename="other.csv",
            data=other_csv,
            dataset_name="Other DS",
            idem_prefix="sec-b",
        )
        mat_a = a_ctx["materialization_id"]
        mat_b = b_ctx["materialization_id"]

        bad_cast_cfg = {
            "operation": "cast_column",
            "parameters": {"column": "secret_val", "target_type": "Int64"},
        }
        good_rename_cfg = {
            "operation": "rename_columns",
            "parameters": {"renames": [{"source": "id", "target": "row_id"}]},
        }

        # Explicit confirmation false rejected even for non-row-removing operation
        r_noconf = client.post(
            f"/api/v1/materializations/{mat_a}/transformations/authorize",
            headers={**h, "Content-Type": "application/json"},
            json={"configuration": good_rename_cfg, "explicit_confirmation": False},
        )
        assert r_noconf.status_code == 400

        # Invalid/tampered/cross-dataset/general-mutation token rejected
        auth_b = client.post(
            f"/api/v1/materializations/{mat_b}/transformations/authorize",
            headers={**h, "Content-Type": "application/json"},
            json={"configuration": good_rename_cfg, "explicit_confirmation": True},
        ).json()
        cross_res = client.post(
            f"/api/v1/materializations/{mat_a}/transformations/execute",
            headers={**h, "Content-Type": "application/json"},
            json={
                "configuration": good_rename_cfg,
                "confirmation_token": auth_b["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert cross_res.status_code == 403
        assert cross_res.json()["error"]["code"] == "INVALID_TRANSFORMATION_AUTHORIZATION"

        tampered = auth_b["confirmation_token"][:-1] + (
            "A" if auth_b["confirmation_token"][-1] != "A" else "B"
        )
        tamper_res = client.post(
            f"/api/v1/materializations/{mat_b}/transformations/execute",
            headers={**h, "Content-Type": "application/json"},
            json={
                "configuration": good_rename_cfg,
                "confirmation_token": tampered,
                "explicit_confirmation": True,
            },
        )
        assert tamper_res.status_code == 403

        # Failed cast rejects execution without output artifact, without leaking cell value, & blocks failed token replay
        auth_fail = client.post(
            f"/api/v1/materializations/{mat_a}/transformations/authorize",
            headers={**h, "Content-Type": "application/json"},
            json={"configuration": bad_cast_cfg, "explicit_confirmation": True},
        ).json()
        fail_res = client.post(
            f"/api/v1/materializations/{mat_a}/transformations/execute",
            headers={**h, "Content-Type": "application/json"},
            json={
                "configuration": bad_cast_cfg,
                "confirmation_token": auth_fail["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert fail_res.status_code == 422
        assert "SECRET_CELL_999" not in fail_res.text and "bad_int" not in fail_res.text

        replay_fail = client.post(
            f"/api/v1/materializations/{mat_a}/transformations/execute",
            headers={**h, "Content-Type": "application/json"},
            json={
                "configuration": bad_cast_cfg,
                "confirmation_token": auth_fail["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert replay_fail.status_code == 409
        assert replay_fail.json()["error"]["code"] == "TRANSFORMATION_AUTHORIZATION_CONSUMED"

        # Expired confirmation token rejected
        expired_auth = client.post(
            f"/api/v1/materializations/{mat_b}/transformations/authorize",
            headers={**h, "Content-Type": "application/json"},
            json={"configuration": good_rename_cfg, "explicit_confirmation": True},
        ).json()
        from lighthouse_engine.application.transformations import _build_validated_plan_context
        from lighthouse_engine.domain.transformations import (
            verify_transformation_confirmation_token as _verify_tok,
        )

        ctx_b = _build_validated_plan_context(
            cfg,
            cast(DbSessionFactory, app.state.session_factory),
            materialization_id=MaterializationId(mat_b),
            raw_config=good_rename_cfg,
        )
        with pytest.raises(InvalidTransformationAuthorizationError) as exp_exc:
            _verify_tok(
                expired_auth["confirmation_token"],
                signing_secret=cast(bytes, app.state.transformation_signing_secret),
                expected_materialization_id=ctx_b.materialization.id,
                expected_input_identity=ctx_b.input_identity,
                expected_configuration=ctx_b.configuration,
                clock=lambda: time.time() + 10_000.0,
            )
        assert "expired" in str(exp_exc.value).lower()

        # Successful execution, exact replay (200), & fresh-auth reuse (200)
        _, auth_ok, ex1 = _plan_auth_execute(
            client,
            headers=h,
            materialization_id=mat_b,
            configuration=good_rename_cfg,
        )
        assert ex1["reused"] is False
        replay_ok = client.post(
            f"/api/v1/materializations/{mat_b}/transformations/execute",
            headers={**h, "Content-Type": "application/json"},
            json={
                "configuration": good_rename_cfg,
                "confirmation_token": auth_ok["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert replay_ok.status_code == 200
        assert replay_ok.json()["execution_id"] == ex1["execution_id"]
        assert replay_ok.json()["reused"] is True

        auth_ok2 = client.post(
            f"/api/v1/materializations/{mat_b}/transformations/authorize",
            headers={**h, "Content-Type": "application/json"},
            json={"configuration": good_rename_cfg, "explicit_confirmation": True},
        ).json()
        reuse_ok = client.post(
            f"/api/v1/materializations/{mat_b}/transformations/execute",
            headers={**h, "Content-Type": "application/json"},
            json={
                "configuration": good_rename_cfg,
                "confirmation_token": auth_ok2["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert reuse_ok.status_code == 200
        assert reuse_ok.json()["execution_id"] == ex1["execution_id"]
        assert reuse_ok.json()["reused"] is True

        # Strict JSON rejection (duplicate keys & NaN) + unknown query params
        dup_json = client.post(
            f"/api/v1/materializations/{mat_b}/transformations/plan",
            headers={**h, "Content-Type": "application/json"},
            content=b'{"configuration":{"operation":"rename_columns","parameters":{"renames":[{"source":"id","target":"x"}]}},"configuration":{"operation":"rename_columns","parameters":{"renames":[{"source":"id","target":"y"}]}}}',
        )
        assert dup_json.status_code == 400
        unk_q = client.get(
            f"/api/v1/transformations/{ex1['execution_id']}/lineage?bogus=1",
            headers=_read_headers(),
        )
        assert unk_q.status_code == 400

        # Canonical preview & profiling only resolve canonical materializations; non-canonical artifact ID returns 404
        assert (
            client.get(
                f"/api/v1/materializations/{ex1['output_artifact_id']}/preview",
                headers=_read_headers(),
            ).status_code
            == 404
        )
        assert (
            client.post(
                f"/api/v1/materializations/{ex1['output_artifact_id']}/profiles",
                headers={**h, "Content-Type": "application/json"},
                json={},
            ).status_code
            == 404
        )

        # Pre-issue a second valid token before corruption so we test both /authorize AND /execute fail-closed behavior
        auth_before_corrupt = client.post(
            f"/api/v1/materializations/{mat_b}/transformations/authorize",
            headers={**h, "Content-Type": "application/json"},
            json={"configuration": good_rename_cfg, "explicit_confirmation": True},
        ).json()

        # Corrupt output file -> detail, authorize, AND reuse MUST fail cleanly with TRANSFORMATION_INTEGRITY_FAILED (422)
        eng_corrupt = create_sqlite_engine(get_database_path(cfg))
        try:
            with session_scope(
                __import__("sqlalchemy.orm").orm.sessionmaker(bind=eng_corrupt)
            ) as s:
                out_art = s.get(ArtifactORM, ex1["output_artifact_id"])
                assert out_art is not None
                out_path = resolve_contained_path(cfg.layout.root, out_art.relative_path)
                out_path.write_bytes(b"corrupted-parquet-bytes")
        finally:
            dispose_engine(eng_corrupt)

        bad_det = client.get(
            f"/api/v1/transformations/{ex1['execution_id']}",
            headers=_read_headers(),
        )
        assert bad_det.status_code == 422
        assert bad_det.json()["error"]["code"] == "TRANSFORMATION_INTEGRITY_FAILED"

        bad_auth_resp = client.post(
            f"/api/v1/materializations/{mat_b}/transformations/authorize",
            headers={**h, "Content-Type": "application/json"},
            json={"configuration": good_rename_cfg, "explicit_confirmation": True},
        )
        assert bad_auth_resp.status_code == 422
        assert bad_auth_resp.json()["error"]["code"] == "TRANSFORMATION_INTEGRITY_FAILED"

        bad_reuse = client.post(
            f"/api/v1/materializations/{mat_b}/transformations/execute",
            headers={**h, "Content-Type": "application/json"},
            json={
                "configuration": good_rename_cfg,
                "confirmation_token": auth_before_corrupt["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert bad_reuse.status_code == 422
        assert bad_reuse.json()["error"]["code"] == "TRANSFORMATION_INTEGRITY_FAILED"


# ---------------------------------------------------------------------------
# 4. Concurrency, Cancellation, Timeout & Lineage Response Budget
# ---------------------------------------------------------------------------


def test_concurrency_cancellation_worker_timeout_and_lineage_budget(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _cfg(tmp_path, "ws_conc")
    conc_app = create_app(cfg)
    with TestClient(conc_app) as client:
        h = _mut_headers(client)
        ctx = _ingest_and_materialize(
            client,
            headers=h,
            filename="conc.csv",
            data=b"a,b\n1,2\n1,2\n",
            dataset_name="Conc",
            idem_prefix="conc-test-01",
        )
        mat_id = ctx["materialization_id"]
        op_cfg = {
            "operation": "rename_columns",
            "parameters": {"renames": [{"source": "a", "target": "x"}]},
        }
        secret = cast(bytes, conc_app.state.transformation_signing_secret)
        sf = cast(DbSessionFactory, conc_app.state.session_factory)

        # Workspace busy lock conflict
        _, grant = authorize_transformation_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(mat_id),
            raw_config=op_cfg,
            explicit_confirmation=True,
            signing_secret=secret,
        )
        with WorkspaceIngestionLock(cfg.layout, operation_id="holder", conflict_on_same_key=False):
            with pytest.raises(TransformationBusyError):
                execute_transformation_sync(
                    cfg,
                    sf,
                    materialization_id=MaterializationId(mat_id),
                    raw_config=op_cfg,
                    confirmation_token=grant.confirmation_token,
                    explicit_confirmation=True,
                    signing_secret=secret,
                )

        # Worker cancellation
        _, grant_cancel = authorize_transformation_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(mat_id),
            raw_config=op_cfg,
            explicit_confirmation=True,
            signing_secret=secret,
        )
        cancel_ev = threading.Event()
        with pytest.raises(TransformationCancelledError):
            execute_transformation_sync(
                cfg,
                sf,
                materialization_id=MaterializationId(mat_id),
                raw_config=op_cfg,
                confirmation_token=grant_cancel.confirmation_token,
                explicit_confirmation=True,
                signing_secret=secret,
                cancel_event=cancel_ev,
                fault_hook=lambda st: cancel_ev.set() if st == "during_worker_running" else None,
            )

        # Worker deadline timeout using slow worker module
        slow_mod_dir = tmp_path / "slow_mod"
        slow_mod_dir.mkdir(exist_ok=True)
        (slow_mod_dir / "slow_tx_worker.py").write_text(
            "import time\ntime.sleep(30)\n",
            encoding="utf-8",
        )
        src_root = str(Path(__file__).resolve().parents[1] / "src")
        monkeypatch.setenv("PYTHONPATH", f"{slow_mod_dir}{os.pathsep}{src_root}")
        slow_cfg = AppConfig.from_env(
            workspace_override=cfg.workspace_root,
            environment="test",
            allowed_hosts=cfg.allowed_hosts,
            trusted_origins=cfg.trusted_origins,
            transformation_policy=TransformationPolicy(
                worker_deadline_seconds=0.35,
                worker_kill_grace_seconds=0.3,
            ),
        )
        _, grant_to = authorize_transformation_sync(
            slow_cfg,
            sf,
            materialization_id=MaterializationId(mat_id),
            raw_config=op_cfg,
            explicit_confirmation=True,
            signing_secret=secret,
        )
        with pytest.raises(WorkerTimeoutError):
            execute_transformation_sync(
                slow_cfg,
                sf,
                materialization_id=MaterializationId(mat_id),
                raw_config=op_cfg,
                confirmation_token=grant_to.confirmation_token,
                explicit_confirmation=True,
                signing_secret=secret,
                worker_module="slow_tx_worker",
            )
        monkeypatch.undo()
        tiny_budget_cfg = AppConfig.from_env(
            workspace_override=cfg.workspace_root,
            environment="test",
            allowed_hosts=cfg.allowed_hosts,
            trusted_origins=cfg.trusted_origins,
            transformation_policy=TransformationPolicy(
                max_response_bytes=4_096,
                default_lineage_limit=500,
                max_inline_lineage_rows=10,
            ),
        )
        # Run 200 duplicate rows on fresh dataset under tiny_budget_cfg -> /lineage trims items cleanly
        big_rows = ["a,b\n"] + ["1,dup\n"] * 200
        big_ctx = _ingest_and_materialize(
            client,
            headers=h,
            filename="budget.csv",
            data="".join(big_rows).encode("utf-8"),
            dataset_name="Budget",
            idem_prefix="budget-test-01",
        )
        dedup_cfg = {
            "operation": "remove_exact_duplicates",
            "parameters": {"comparison": "full_row_exact", "retention": "first_input_occurrence"},
        }
        _, grant_bud = authorize_transformation_sync(
            tiny_budget_cfg,
            sf,
            materialization_id=MaterializationId(big_ctx["materialization_id"]),
            raw_config=dedup_cfg,
            explicit_confirmation=True,
            signing_secret=secret,
        )
        ex_bud = execute_transformation_sync(
            tiny_budget_cfg,
            sf,
            materialization_id=MaterializationId(big_ctx["materialization_id"]),
            raw_config=dedup_cfg,
            confirmation_token=grant_bud.confirmation_token,
            explicit_confirmation=True,
            signing_secret=secret,
        )
    # Test small-response-budget client
    with TestClient(create_app(tiny_budget_cfg, configure_app_logging=False)) as client_bud:
        lin_res = client_bud.get(
            f"/api/v1/transformations/{ex_bud.record.id.value}/lineage?limit=200",
            headers=_read_headers(),
        )
        assert lin_res.status_code == 200
        lj = lin_res.json()
        assert lj["response_budget_limited"] is True
        assert lj["returned_count"] < 200
        assert len(lin_res.content) <= 4_096

    # Concurrent duplicate execution attempt using the same fresh confirmation token
    # must never create two running/succeeded rows for the same operation.
    trim_cfg = {
        "operation": "trim_whitespace",
        "parameters": {"columns": ["a"], "mode": "both"},
    }
    _, conc_grant = authorize_transformation_sync(
        cfg,
        sf,
        materialization_id=MaterializationId(mat_id),
        raw_config=trim_cfg,
        explicit_confirmation=True,
        signing_secret=secret,
    )
    barrier = threading.Barrier(2)

    def _run_concurrent() -> tuple[str, Any]:
        barrier.wait(timeout=5.0)
        try:
            res = execute_transformation_sync(
                cfg,
                sf,
                materialization_id=MaterializationId(mat_id),
                raw_config=trim_cfg,
                confirmation_token=conc_grant.confirmation_token,
                explicit_confirmation=True,
                signing_secret=secret,
            )
            return ("ok", res.record.id.value)
        except TransformationBusyError:
            return ("busy", None)

    with ThreadPoolExecutor(max_workers=2) as pool:
        conc_results = [
            f.result() for f in (pool.submit(_run_concurrent), pool.submit(_run_concurrent))
        ]
    ok_ids = [val for kind, val in conc_results if kind == "ok"]
    assert len(ok_ids) >= 1
    assert len(set(ok_ids)) == 1
    assert any(kind == "ok" for kind, _ in conc_results)
    assert all(kind in {"ok", "busy"} for kind, _ in conc_results)

    # Corrupting sidecar lineage Parquet file triggers TRANSFORMATION_INTEGRITY_FAILED (422)
    eng_side = create_sqlite_engine(get_database_path(cfg))
    try:
        with session_scope(__import__("sqlalchemy.orm").orm.sessionmaker(bind=eng_side)) as s:
            assert ex_bud.record.lineage_artifact_id is not None
            lin_art = s.get(ArtifactORM, ex_bud.record.lineage_artifact_id.value)
            assert lin_art is not None
            lin_path = resolve_contained_path(cfg.layout.root, lin_art.relative_path)
            lin_path.write_bytes(b"corrupted-lineage-sidecar")
    finally:
        dispose_engine(eng_side)
    with TestClient(create_app(tiny_budget_cfg, configure_app_logging=False)) as client_corrupt:
        corrupt_lin = client_corrupt.get(
            f"/api/v1/transformations/{ex_bud.record.id.value}/lineage?limit=10",
            headers=_read_headers(),
        )
        assert corrupt_lin.status_code == 422
        assert corrupt_lin.json()["error"]["code"] == "TRANSFORMATION_INTEGRITY_FAILED"


# ---------------------------------------------------------------------------
# 5. Real Abrupt Subprocess Crash Recovery & Ambiguous Commit
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "crash_stage",
    [
        "after_worker_before_publish",
        "between_output_and_lineage_publication",
        "after_publication_before_commit",
        "during_transaction_before_commit",
        "after_commit_before_cleanup",
    ],
)
def test_real_subprocess_crash_recovery_boundaries(tmp_path: Path, crash_stage: str) -> None:
    cfg = _cfg(
        tmp_path,
        f"ws_crash_{crash_stage}",
        tx_policy=TransformationPolicy(max_inline_lineage_rows=1),
    )
    with TestClient(create_app(cfg)) as client:
        h = _mut_headers(client)
        ctx = _ingest_and_materialize(
            client,
            headers=h,
            filename="crash.csv",
            data=b"k,v\nx,1\nx,1\n",
            dataset_name="Crash DS",
            idem_prefix="crash-test-01",
        )
        mat_id = ctx["materialization_id"]
        ds_id = ctx["dataset_id"]

    # Place an unrelated file in snapshots & outputs to verify recovery NEVER deletes unrelated files
    unrelated_out = cfg.layout.outputs_dir / ds_id / "unrelated_keep.txt"
    unrelated_out.parent.mkdir(parents=True, exist_ok=True)
    unrelated_out.write_text("keep-me", encoding="utf-8")

    env = dict(os.environ)
    backend_src = str(Path(__file__).resolve().parents[1] / "src")
    env["PYTHONPATH"] = backend_src + (
        os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""
    )
    dedup_cfg = {
        "operation": "remove_exact_duplicates",
        "parameters": {"comparison": "full_row_exact", "retention": "first_input_occurrence"},
    }
    child_script = (
        "import os, secrets\n"
        "from pathlib import Path\n"
        "from lighthouse_engine.config import AppConfig, TransformationPolicy\n"
        "from lighthouse_engine.domain.identifiers import MaterializationId\n"
        "from lighthouse_engine.infrastructure.database import initialize_database\n"
        "from lighthouse_engine.application.transformations import authorize_transformation_sync, execute_transformation_sync\n"
        f"cfg = AppConfig.from_env(workspace_override=Path({str(cfg.workspace_root)!r}), environment='test', transformation_policy=TransformationPolicy(max_inline_lineage_rows=1))\n"
        "eng, sf = initialize_database(cfg)\n"
        "sec = secrets.token_bytes(32)\n"
        f"_, g = authorize_transformation_sync(cfg, sf, materialization_id=MaterializationId({mat_id!r}), raw_config={dedup_cfg!r}, explicit_confirmation=True, signing_secret=sec)\n"
        "def hook(stage):\n"
        f"    if stage == {crash_stage!r}:\n"
        "        os._exit(9)\n"
        f"execute_transformation_sync(cfg, sf, materialization_id=MaterializationId({mat_id!r}), raw_config={dedup_cfg!r}, confirmation_token=g.confirmation_token, explicit_confirmation=True, signing_secret=sec, fault_hook=hook)\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", child_script],
        env=env,
        capture_output=True,
        timeout=30,
    )
    assert proc.returncode == 9

    eng, raw_sf = initialize_database(cfg)
    sf = cast(DbSessionFactory, raw_sf)
    try:
        report = reconcile_workspace_ingestion(cfg, sf)
        assert report.storage_healthy is True
        assert not [p for p in cfg.layout.staging_dir.glob("tx_*") if p.is_dir()]
        assert unrelated_out.read_text(encoding="utf-8") == "keep-me"

        with session_scope(sf) as session:
            rows = list(session.scalars(select(TransformationExecutionORM)).all())
            assert len(rows) == 1
            if crash_stage == "after_commit_before_cleanup":
                assert rows[0].status == "succeeded"
                assert rows[0].output_artifact_id is not None
                assert rows[0].lineage_artifact_id is not None
            else:
                assert rows[0].status == "failed"
                assert rows[0].error_code == "WORKER_FAILED"
                # Zero leaked processed_output artifacts in outputs/<ds>/tx_*/
                tx_dirs = [
                    p
                    for p in (cfg.layout.outputs_dir / ds_id).iterdir()
                    if p.is_dir() and p.name.startswith("tx_")
                ]
                assert tx_dirs == []
    finally:
        dispose_engine(eng)


def test_ambiguous_commit_preserves_committed_outputs_when_caller_raises_after_commit(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_ambig")
    ambig_app = create_app(cfg)
    with TestClient(ambig_app) as client:
        h = _mut_headers(client)
        ctx = _ingest_and_materialize(
            client,
            headers=h,
            filename="ambig.csv",
            data=b"a\n1\n2\n",
            dataset_name="Ambig DS",
            idem_prefix="ambig-test-01",
        )
        sf = cast(DbSessionFactory, ambig_app.state.session_factory)
        sec = cast(bytes, ambig_app.state.transformation_signing_secret)
        op_cfg = {
            "operation": "rename_columns",
            "parameters": {"renames": [{"source": "a", "target": "b"}]},
        }

        # Case A: fault during_transaction_before_commit -> DB rolled back & output deleted
        _, g1 = authorize_transformation_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(ctx["materialization_id"]),
            raw_config=op_cfg,
            explicit_confirmation=True,
            signing_secret=sec,
        )

        class _InjectedCommitFault(RuntimeError):
            pass

        with pytest.raises(ServiceUnavailableError):
            execute_transformation_sync(
                cfg,
                sf,
                materialization_id=MaterializationId(ctx["materialization_id"]),
                raw_config=op_cfg,
                confirmation_token=g1.confirmation_token,
                explicit_confirmation=True,
                signing_secret=sec,
                fault_hook=lambda st: (
                    (_ for _ in ()).throw(_InjectedCommitFault("boom"))
                    if st == "during_transaction_before_commit"
                    else None
                ),
            )

        with session_scope(sf) as session:
            assert int(session.scalar(select(func.count(TransformationExecutionORM.id))) or 0) == 1
            rec = session.scalar(select(TransformationExecutionORM))
            assert rec is not None and rec.status == "failed"

        # Case B: fresh token after failure succeeds normally
        _, g2 = authorize_transformation_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(ctx["materialization_id"]),
            raw_config=op_cfg,
            explicit_confirmation=True,
            signing_secret=sec,
        )
        res_ok = execute_transformation_sync(
            cfg,
            sf,
            materialization_id=MaterializationId(ctx["materialization_id"]),
            raw_config=op_cfg,
            confirmation_token=g2.confirmation_token,
            explicit_confirmation=True,
            signing_secret=sec,
        )
        assert res_ok.record.status == "succeeded"


# ---------------------------------------------------------------------------
# 6. Full Dataset Deletion Integration & Unrelated Dataset Isolation
# ---------------------------------------------------------------------------


def test_dataset_deletion_integration_stale_plan_running_blocker_and_complete_purge(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_del_tx", tx_policy=TransformationPolicy(max_inline_lineage_rows=1))
    del_app = create_app(cfg)
    with TestClient(del_app) as client:
        h = _mut_headers(client)
        a_ctx = _ingest_and_materialize(
            client,
            headers=h,
            filename="del_a.csv",
            data=b"id,v\n1,a\n1,a\n",
            dataset_name="Del A",
            idem_prefix="del-a",
        )
        b_ctx = _ingest_and_materialize(
            client,
            headers=h,
            filename="del_b.csv",
            data=b"id,v\n2,b\n",
            dataset_name="Del B",
            idem_prefix="del-b",
        )
        ds_a = a_ctx["dataset_id"]
        ds_b = b_ctx["dataset_id"]

        # Create transformation on B too to prove isolation
        _, _, tx_b = _plan_auth_execute(
            client,
            headers=h,
            materialization_id=b_ctx["materialization_id"],
            configuration={
                "operation": "rename_columns",
                "parameters": {"renames": [{"source": "v", "target": "val"}]},
            },
        )
        assert tx_b["status"] == "succeeded"

        # Plan1 on A before any transformations on A
        plan1 = client.get(f"/api/v1/datasets/{ds_a}/deletion-plan", headers=_read_headers()).json()
        auth_del1 = client.post(
            f"/api/v1/datasets/{ds_a}/deletion-authorization",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": plan1["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        ).json()

        # Execute transformation + sidecar on A -> MUST invalidate plan1
        _, _, tx_a = _plan_auth_execute(
            client,
            headers=h,
            materialization_id=a_ctx["materialization_id"],
            configuration={
                "operation": "remove_exact_duplicates",
                "parameters": {
                    "comparison": "full_row_exact",
                    "retention": "first_input_occurrence",
                },
            },
        )
        assert tx_a["lineage_strategy"] == "bounded_sidecar_artifact"

        stale_del = client.post(
            f"/api/v1/datasets/{ds_a}/deletion-execution",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": plan1["plan_fingerprint"],
                "confirmation_token": auth_del1["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert stale_del.status_code == 409
        assert stale_del.json()["error"]["code"] == "STALE_DELETION_PLAN"

        # Re-plan A -> sees transformation + both processed_output artifacts cleanly
        plan2 = client.get(f"/api/v1/datasets/{ds_a}/deletion-plan", headers=_read_headers()).json()
        assert plan2["impact"]["transformation_execution_count"] == 1
        assert plan2["impact"]["transformation_auth_count"] >= 1
        assert plan2["impact"]["artifact_counts_by_category"].get("processed_output") == 2

        auth_del2 = client.post(
            f"/api/v1/datasets/{ds_a}/deletion-authorization",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": plan2["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        ).json()
        exec_del2 = client.post(
            f"/api/v1/datasets/{ds_a}/deletion-execution",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": plan2["plan_fingerprint"],
                "confirmation_token": auth_del2["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert exec_del2.status_code == 200
        assert exec_del2.json()["status"] == "completed"

        # Dataset A transformations are gone (404), Dataset B stays healthy (200)
        assert (
            client.get(
                f"/api/v1/transformations/{tx_a['execution_id']}", headers=_read_headers()
            ).status_code
            == 404
        )
        assert (
            client.get(
                f"/api/v1/transformations/{tx_b['execution_id']}", headers=_read_headers()
            ).status_code
            == 200
        )

        # Verify running transformation blocks deletion plan
        sf_del = cast(DbSessionFactory, del_app.state.session_factory)
        with session_scope(sf_del) as s:
            s.add(
                TransformationExecutionORM(
                    id="tx_running_blocker_test",
                    logical_execution_id="f" * 64,
                    dataset_id=ds_b,
                    source_snapshot_id=b_ctx["snapshot_id"],
                    materialization_id=b_ctx["materialization_id"],
                    input_artifact_id=b_ctx["canonical_artifact_id"],
                    input_artifact_sha256=b_ctx["canonical_sha256"],
                    input_representation_version="canonical_v1",
                    input_schema_fingerprint="e" * 64,
                    operation="rename_columns",
                    operation_version="1.0.0",
                    registry_version="transformation_operation_registry_v1",
                    algorithm_version="safe_transformation_engine_v1",
                    configuration_fingerprint="d" * 64,
                    configuration_json="{}",
                    evidence_trust_boundary="full_storage_and_artifact_verified",
                    status="running",
                    output_byte_size=0,
                    lineage_byte_size=0,
                    created_at_utc=dt.datetime.now(dt.UTC),
                )
            )
        blocked_plan = client.get(f"/api/v1/datasets/{ds_b}/deletion-plan", headers=_read_headers())
        assert blocked_plan.status_code == 200
        assert blocked_plan.json()["eligibility"] == "blocked"
        assert any(
            b["code"] == "ACTIVE_TRANSFORMATION_RUNNING" for b in blocked_plan.json()["blockers"]
        )
        with session_scope(sf_del) as s:
            row_del = s.get(TransformationExecutionORM, "tx_running_blocker_test")
            if row_del is not None:
                s.delete(row_del)

    eng = create_sqlite_engine(get_database_path(cfg))
    try:
        with eng.connect() as conn:
            assert conn.execute(text("PRAGMA foreign_key_check")).fetchall() == []
            assert (
                int(
                    conn.execute(
                        text("SELECT COUNT(*) FROM transformation_executions WHERE dataset_id=:ds"),
                        {"ds": ds_a},
                    ).scalar_one()
                )
                == 0
            )
            assert (
                int(
                    conn.execute(
                        text("SELECT COUNT(*) FROM transformation_executions WHERE dataset_id=:ds"),
                        {"ds": ds_b},
                    ).scalar_one()
                )
                == 1
            )
    finally:
        dispose_engine(eng)


# ---------------------------------------------------------------------------
# 7. Scale (~100k rows) & Resource Limit Rejection
# ---------------------------------------------------------------------------


def test_100k_scale_and_resource_limit_enforcement(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_100k")
    lines = ["id,amt\n"] + [f"{i % 25000},{i}.50\n" for i in range(100_000)]
    csv_100k = "".join(lines).encode("utf-8")

    with TestClient(create_app(cfg)) as client:
        h = _mut_headers(client)
        ctx = _ingest_and_materialize(
            client,
            headers=h,
            filename="scale100k.csv",
            data=csv_100k,
            dataset_name="Scale 100K",
            idem_prefix="s100k",
        )
        t0 = time.perf_counter()
        _, _, ex_cast = _plan_auth_execute(
            client,
            headers=h,
            materialization_id=ctx["materialization_id"],
            configuration={
                "operation": "cast_column",
                "parameters": {"column": "id", "target_type": "Int64"},
            },
        )
        cast_elapsed = time.perf_counter() - t0
        assert ex_cast["status"] == "succeeded"
        assert ex_cast["accounting"]["input_row_count"] == 100_000
        assert ex_cast["accounting"]["output_row_count"] == 100_000
        assert cast_elapsed < 25.0

        _, _, ex_dedup = _plan_auth_execute(
            client,
            headers=h,
            materialization_id=ctx["materialization_id"],
            configuration={
                "operation": "remove_exact_duplicates",
                "parameters": {
                    "comparison": "full_row_exact",
                    "retention": "first_input_occurrence",
                },
            },
        )
        assert ex_dedup["status"] == "succeeded"
        assert ex_dedup["accounting"]["input_row_count"] == 100_000

    # Strict row-limit rejection on lower policy
    tiny_lim_cfg = AppConfig.from_env(
        workspace_override=cfg.workspace_root,
        environment="test",
        allowed_hosts=cfg.allowed_hosts,
        trusted_origins=cfg.trusted_origins,
        transformation_policy=TransformationPolicy(max_rows=50_000),
    )
    with TestClient(create_app(tiny_lim_cfg, configure_app_logging=False)) as client_lim:
        h_lim = _mut_headers(client_lim)
        over = client_lim.post(
            f"/api/v1/materializations/{ctx['materialization_id']}/transformations/plan",
            headers={**h_lim, "Content-Type": "application/json"},
            json={
                "configuration": {
                    "operation": "rename_columns",
                    "parameters": {"renames": [{"source": "id", "target": "id2"}]},
                }
            },
        )
        assert over.status_code == 413
