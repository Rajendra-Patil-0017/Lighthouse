"""Part 2.3.1 dataset registry, history, schema, pagination, query-count, and live HTTP tests."""

from __future__ import annotations

import datetime as dt
import hashlib
import http.client
import io
import json
import socket
import threading
import time
from pathlib import Path
from uuid import uuid4

import pytest
import uvicorn
from fastapi.testclient import TestClient
from sqlalchemy import event, text

from lighthouse_engine.api import create_app
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.connectors import CANONICAL_REPRESENTATION_VERSION, CONNECTOR_VERSION
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    MaterializationId,
    SnapshotId,
)
from lighthouse_engine.errors import DataIntegrityError
from lighthouse_engine.infrastructure.database import (
    create_artifact,
    create_dataset,
    create_source_snapshot,
    record_failed_materialization_tx,
    session_scope,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import WorkspaceIngestionLock


def _cfg(
    tmp_path: Path,
    name: str = "ws",
    *,
    trusted_origins: tuple[str, ...] = ("http://127.0.0.1:5173",),
) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        trusted_origins=trusted_origins,
    )


def _mut_headers(client: TestClient, *, origin: str = "http://127.0.0.1:5173") -> dict[str, str]:
    tok_resp = client.get(
        "/api/v1/security/mutation-token",
        headers={"Origin": origin, "X-Lighthouse-Request": "1"},
    )
    assert tok_resp.status_code == 200
    return {
        "Origin": origin,
        "X-Lighthouse-Request": "1",
        "X-Lighthouse-Mutation-Token": str(tok_resp.json()["token"]),
    }


def _ingest_csv(
    client: TestClient,
    *,
    headers: dict[str, str],
    filename: str,
    data: bytes,
    idem_key: str,
    dataset_name: str | None = None,
    dataset_id: str | None = None,
) -> dict[str, object]:
    req_headers = {
        **headers,
        "Content-Type": "application/octet-stream",
        "X-Lighthouse-Filename": filename,
        "Idempotency-Key": idem_key,
    }
    if dataset_name is not None:
        req_headers["X-Lighthouse-Dataset-Name"] = dataset_name
    if dataset_id is not None:
        req_headers["X-Lighthouse-Dataset-Id"] = dataset_id
    resp = client.post("/api/v1/datasets/ingest", content=data, headers=req_headers)
    assert resp.status_code in {200, 201}, resp.text
    return dict(resp.json())


def _materialize(
    client: TestClient,
    *,
    headers: dict[str, str],
    snapshot_id: str,
    body: dict[str, object],
) -> tuple[int, dict[str, object]]:
    resp = client.post(
        f"/api/v1/source-snapshots/{snapshot_id}/materialize",
        json=body,
        headers=headers,
    )
    return resp.status_code, dict(resp.json())


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_empty_registry_missing_invalid_ids_and_security(tmp_path: Path) -> None:
    """Verify empty registry, identifier/missing errors, unknown params, and GET security."""
    cfg = _cfg(tmp_path, "empty_sec")
    with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
        r = client.get("/api/v1/datasets")
        assert r.status_code == 200
        assert "no-store" in r.headers.get("cache-control", "").lower()
        assert "Origin" in r.headers.get("vary", "")
        assert r.headers["X-Request-ID"].startswith("req_")
        assert r.json() == {
            "items": [],
            "limit": 25,
            "sort": "created_desc",
            "has_more": False,
            "next_cursor": None,
        }

        # Invalid identifiers -> 400; non-existent valid IDs -> 404
        for bad_url in (
            "/api/v1/datasets/bad$id",
            "/api/v1/datasets/CON",
            "/api/v1/datasets/bad$id/snapshots",
            "/api/v1/source-snapshots/bad$id",
            "/api/v1/source-snapshots/bad$id/materializations",
            "/api/v1/materializations/bad$id",
            "/api/v1/materializations/bad$id/schema",
        ):
            assert client.get(bad_url).status_code == 400

        for missing_url in (
            "/api/v1/datasets/ds_0000000000000000",
            "/api/v1/datasets/ds_0000000000000000/snapshots",
            "/api/v1/source-snapshots/snap_0000000000000000",
            "/api/v1/source-snapshots/snap_0000000000000000/materializations",
            "/api/v1/materializations/mat_0000000000000000",
            "/api/v1/materializations/mat_0000000000000000/schema",
        ):
            assert client.get(missing_url).status_code == 404

        # Unknown query params & invalid Host & cross-origin browser metadata reads rejected
        assert client.get("/api/v1/datasets?foo=bar").status_code == 400
        assert client.get("/api/v1/datasets/ds_0000000000000000?extra=1").status_code == 400
        assert client.get("/api/v1/datasets", headers={"Host": "evil.example"}).status_code == 400
        assert (
            client.get("/api/v1/datasets", headers={"Origin": "https://evil.example"}).status_code
            == 403
        )
        assert (
            client.get("/api/v1/datasets", headers={"Sec-Fetch-Site": "cross-site"}).status_code
            == 403
        )
        assert (
            client.get("/api/v1/datasets", headers={"Sec-Fetch-Site": "same-origin"}).status_code
            == 200
        )


def test_pagination_identical_timestamps_cursors_and_concurrent_insert(tmp_path: Path) -> None:
    """Verify keyset pagination with tied timestamps, cursor validation, and new inserts."""
    cfg = _cfg(tmp_path, "paging")
    with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
        sf = client.app.state.session_factory  # type: ignore[attr-defined]
        tied_ts = dt.datetime(2026, 12, 9, 12, 0, 0, tzinfo=dt.UTC)
        ds_ids = ["ds_0001", "ds_0002", "ds_0003", "ds_0004", "ds_0005"]
        with session_scope(sf) as sess:
            for d_id in ds_ids:
                create_dataset(
                    sess, dataset_id=DatasetId(d_id), name=f"Name {d_id}", now_utc=tied_ts
                )

        # Exhaustive pagination with limit=2 across tied timestamps -> exact descending ID order
        seen: list[str] = []
        cursor: str | None = None
        pages = 0
        while True:
            url = "/api/v1/datasets?limit=2" + (f"&cursor={cursor}" if cursor else "")
            r = client.get(url)
            assert r.status_code == 200, r.text
            body = r.json()
            pages += 1
            seen.extend(item["dataset_id"] for item in body["items"])
            if not body["has_more"]:
                assert body["next_cursor"] is None
                break
            assert isinstance(body["next_cursor"], str)
            cursor = body["next_cursor"]

        assert pages == 3
        assert seen == ["ds_0005", "ds_0004", "ds_0003", "ds_0002", "ds_0001"]

        # Invalid page sizes, unsupported sorts, and malformed/cross-collection cursors rejected
        for bad_q in (
            "/api/v1/datasets?limit=0",
            "/api/v1/datasets?limit=-5",
            "/api/v1/datasets?limit=101",
            "/api/v1/datasets?sort=name_asc",
            "/api/v1/datasets?cursor=not-valid-base64!!!",
            f"/api/v1/datasets?cursor={'a' * 1025}",
        ):
            assert client.get(bad_q).status_code == 400
        assert client.get("/api/v1/datasets?limit=abc").status_code == 422

        p1 = client.get("/api/v1/datasets?limit=2").json()
        ds_cursor = p1["next_cursor"]
        # Dataset cursor rejected on dataset snapshots collection
        assert (
            client.get(f"/api/v1/datasets/ds_0005/snapshots?cursor={ds_cursor}").status_code == 400
        )

        # Insert a newer dataset after fetching page 1; page 2 continues older slice cleanly
        with session_scope(sf) as sess:
            create_dataset(
                sess,
                dataset_id=DatasetId("ds_9999"),
                name="Concurrent New",
                now_utc=tied_ts + dt.timedelta(seconds=5),
            )
        p2 = client.get(f"/api/v1/datasets?limit=2&cursor={ds_cursor}").json()
        assert [item["dataset_id"] for item in p2["items"]] == ["ds_0003", "ds_0002"]


def test_version_semantics_histories_failure_isolation_and_schema(tmp_path: Path) -> None:
    """Verify multi-source/multi-config histories, failure preservation, schema, and privacy."""
    cfg = _cfg(tmp_path, "versions")
    log_buf = io.StringIO()
    with TestClient(create_app(cfg, logger_stream=log_buf)) as client:
        hdrs = _mut_headers(client)
        secret_cell = "SECRET_PII_DO_NOT_ECHO_9999"

        # 1. Upload v1 CSV and verify 'not_materialized' before running connector
        v1 = _ingest_csv(
            client,
            headers=hdrs,
            filename="ledger_v1.csv",
            data=f"  id  ,00code,amt\n001,{secret_cell},12.3400\n002,A,0.50\n".encode(),
            idem_key="idem-ver-1",
            dataset_name="MonthlyLedger",
        )
        ds_id = str(v1["dataset_id"])
        snap_v1 = str(v1["snapshot_id"])

        d_init = client.get(f"/api/v1/datasets/{ds_id}")
        assert d_init.status_code == 200
        j_init = d_init.json()
        assert j_init["snapshot_count"] == 1
        assert j_init["successful_materialization_count"] == 0
        assert j_init["latest_source_snapshot"]["snapshot_id"] == snap_v1
        assert j_init["latest_source_processing_status"] == "not_materialized"
        assert j_init["latest_source_integrity_status"] == "presence_verified"
        assert j_init["latest_source_integrity_level"] == "level_1_presence"
        assert j_init["latest_successful_materialization"] is None

        # 2. Materialize v1 with two configs -> both succeeded histories exist
        st_m1, m1 = _materialize(
            client,
            headers=hdrs,
            snapshot_id=snap_v1,
            body={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
        )
        assert st_m1 == 201
        st_m2, m2 = _materialize(
            client,
            headers=hdrs,
            snapshot_id=snap_v1,
            body={
                "source_format": "csv",
                "csv_delimiter_mode": "explicit",
                "csv_delimiter": ",",
                "blank_row_policy": "reject",
            },
        )
        assert st_m2 == 201

        # Record failed attempt on v1 after v1 succeeded; prior success remains preserved
        sf = client.app.state.session_factory  # type: ignore[attr-defined]
        now = dt.datetime.now(dt.UTC)
        record_failed_materialization_tx(
            sf,
            materialization_id=MaterializationId("mat_fail_v1_01"),
            dataset_id=DatasetId(ds_id),
            source_snapshot_id=SnapshotId(snap_v1),
            source_artifact_id=ArtifactId(str(v1["artifact_id"])),
            source_sha256_hex=str(v1["sha256_hex"]),
            connector_version=CONNECTOR_VERSION,
            canonical_version=CANONICAL_REPRESENTATION_VERSION,
            source_format="csv",
            config_fingerprint="f" * 64,
            config_json=json.dumps({"source_format": "csv"}),
            diagnostics_json=json.dumps(
                {
                    "items": [
                        {"code": "EMPTY_RECORD", "severity": "error", "message": "blank row"}
                    ],
                    "omitted_count": 3,
                }
            ),
            error_code="CONNECTOR_VALIDATION_FAILED",
            created_at_utc=now,
            completed_at_utc=now,
        )

        # Failed materialization detail & schema (409) & status filters
        m_fail = client.get("/api/v1/materializations/mat_fail_v1_01").json()
        assert m_fail["status"] == "failed"
        assert m_fail["derived_artifact_id"] is None
        assert m_fail["diagnostics"]["omitted_count"] == 3
        assert client.get("/api/v1/materializations/mat_fail_v1_01/schema").status_code == 409

        hist_succ = client.get(
            f"/api/v1/source-snapshots/{snap_v1}/materializations?status=succeeded&limit=1"
        )
        assert hist_succ.status_code == 200
        assert len(hist_succ.json()["items"]) == 1 and hist_succ.json()["has_more"] is True
        # Cross-filter cursor rejected cleanly
        succ_cursor = hist_succ.json()["next_cursor"]
        assert (
            client.get(
                f"/api/v1/source-snapshots/{snap_v1}/materializations?status=failed&cursor={succ_cursor}"
            ).status_code
            == 400
        )

        # 3. Upload v2 CSV with malformed quoting, materialize -> v2 fails while v1 stays
        v2 = _ingest_csv(
            client,
            headers=hdrs,
            filename="ledger_v2.csv",
            data=b'  id  ,00code,amt\nx"y"z,bad,1\n',
            idem_key="idem-ver-2",
            dataset_id=ds_id,
        )
        snap_v2 = str(v2["snapshot_id"])
        st_v2_fail, _ = _materialize(
            client,
            headers=hdrs,
            snapshot_id=snap_v2,
            body={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
        )
        assert st_v2_fail == 422

        ds_after = client.get(f"/api/v1/datasets/{ds_id}").json()
        assert ds_after["snapshot_count"] == 2
        assert ds_after["latest_source_snapshot"]["snapshot_id"] == snap_v2
        assert ds_after["latest_source_processing_status"] == "failed"
        assert (
            ds_after["latest_successful_materialization"]["materialization_id"]
            == m2["materialization_id"]
        )
        assert ds_after["latest_successful_materialization"]["source_snapshot_id"] == snap_v1
        assert ds_after["latest_successful_materialization"]["matches_latest_source"] is False
        assert (
            ds_after["latest_successful_materialization"]["selection_basis"]
            == "most_recent_successful_by_created_at_desc"
        )

        # Schema metadata retrieval preserves headers without touching Parquet disk file
        schema_r = client.get(f"/api/v1/materializations/{m1['materialization_id']}/schema")
        assert schema_r.status_code == 200
        s_body = schema_r.json()
        assert s_body["schema_source"] == "registered_metadata"
        assert [c["name"] for c in s_body["columns"]] == ["  id  ", "00code", "amt"]
        assert [c["dtype"] for c in s_body["columns"]] == ["String", "String", "String"]

        # Verify zero workspace paths, mutation token, or cell values in responses/logs
        all_responses_text = json.dumps([d_init.json(), ds_after, m_fail, s_body])
        assert str(cfg.workspace_root) not in all_responses_text
        assert secret_cell not in all_responses_text
        assert secret_cell not in log_buf.getvalue()
        assert hdrs["X-Lighthouse-Mutation-Token"] not in log_buf.getvalue()


def test_missing_corrupt_artifacts_malformed_json_readonly_and_query_counts(
    tmp_path: Path,
) -> None:
    """Verify Level 1 artifact checks, malformed JSON 422, GET invariance, and SQL counts."""
    cfg = _cfg(tmp_path, "integrity_qc")
    with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
        hdrs = _mut_headers(client)

        # Seed 15 datasets and verify SQL query count is constant O(1) vs 2 datasets
        for idx in range(15):
            ing = _ingest_csv(
                client,
                headers=hdrs,
                filename=f"ds_{idx}.csv",
                data=f"col_a,col_b\n{idx},val_{idx}\n".encode(),
                idem_key=f"idem-qc-{idx}",
                dataset_name=f"DS_{idx}",
            )
            if idx % 2 == 0:
                st, _ = _materialize(
                    client,
                    headers=hdrs,
                    snapshot_id=str(ing["snapshot_id"]),
                    body={"source_format": "csv"},
                )
                assert st == 201

        db_engine = client.app.state.db_engine  # type: ignore[attr-defined]
        executed_sql: list[str] = []

        def _capture_sql(_conn: object, _cur: object, stmt: str, *_args: object) -> None:
            if not stmt.lstrip().upper().startswith(("PRAGMA", "BEGIN", "COMMIT", "ROLLBACK")):
                executed_sql.append(stmt)

        event.listen(db_engine, "before_cursor_execute", _capture_sql)
        try:
            executed_sql.clear()
            r_small = client.get("/api/v1/datasets?limit=2")
            assert r_small.status_code == 200
            small_queries = list(executed_sql)

            executed_sql.clear()
            r_large = client.get("/api/v1/datasets?limit=15")
            assert r_large.status_code == 200
            large_queries = list(executed_sql)
        finally:
            event.remove(db_engine, "before_cursor_execute", _capture_sql)

        # Strictly constant query count (<= 4) independent of page item count, zero large JSON reads
        assert len(small_queries) <= 4
        assert len(large_queries) == len(small_queries)
        for sql_text in large_queries:
            assert "schema_json" not in sql_text
            assert "provenance_json" not in sql_text
            assert "config_json" not in sql_text

        # Check SQLite EXPLAIN QUERY PLAN for snapshot & materialization history index usage
        with db_engine.connect() as conn:
            plan_snap = conn.execute(
                text(
                    "EXPLAIN QUERY PLAN SELECT id FROM source_snapshots "
                    "WHERE dataset_id = 'ds_missing' ORDER BY created_at_utc DESC, id DESC LIMIT 26"
                )
            ).fetchall()
            plan_mat = conn.execute(
                text(
                    "EXPLAIN QUERY PLAN SELECT id FROM connector_materializations "
                    "WHERE source_snapshot_id = 'snap_missing' "
                    "ORDER BY created_at_utc DESC, id DESC LIMIT 26"
                )
            ).fetchall()
            assert any("ix_source_snapshots_dataset_created" in str(r) for r in plan_snap)
            assert any("ix_materializations_snapshot_created" in str(r) for r in plan_mat)

        # Pick first dataset (has materialized v1) & check GET endpoints remain strictly read-only
        first = r_large.json()["items"][0]
        ds_id = str(first["dataset_id"])
        snap_id = str(first["latest_source_snapshot"]["snapshot_id"])
        mat_id = str(first["latest_successful_materialization"]["materialization_id"])

        sf = client.app.state.session_factory  # type: ignore[attr-defined]
        with sf() as sess:
            before_ts = sess.execute(
                text("SELECT updated_at_utc FROM datasets WHERE id = :id"), {"id": ds_id}
            ).scalar_one()
            before_counts = (
                sess.execute(text("SELECT COUNT(*) FROM datasets")).scalar_one(),
                sess.execute(text("SELECT COUNT(*) FROM source_snapshots")).scalar_one(),
                sess.execute(text("SELECT COUNT(*) FROM connector_materializations")).scalar_one(),
            )

        # Metadata GETs succeed concurrently even while WorkspaceIngestionLock is held
        wlock = WorkspaceIngestionLock(
            cfg.layout,
            operation_id="concurrent_read_probe",
            idempotency_key=None,
            conflict_on_same_key=False,
        )
        wlock.acquire()
        try:
            for url in (
                "/api/v1/datasets",
                f"/api/v1/datasets/{ds_id}",
                f"/api/v1/datasets/{ds_id}/snapshots",
                f"/api/v1/source-snapshots/{snap_id}",
                f"/api/v1/source-snapshots/{snap_id}/materializations",
                f"/api/v1/materializations/{mat_id}",
                f"/api/v1/materializations/{mat_id}/schema",
            ):
                assert client.get(url).status_code == 200
        finally:
            wlock.release()

        with sf() as sess:
            after_ts = sess.execute(
                text("SELECT updated_at_utc FROM datasets WHERE id = :id"), {"id": ds_id}
            ).scalar_one()
            after_counts = (
                sess.execute(text("SELECT COUNT(*) FROM datasets")).scalar_one(),
                sess.execute(text("SELECT COUNT(*) FROM source_snapshots")).scalar_one(),
                sess.execute(text("SELECT COUNT(*) FROM connector_materializations")).scalar_one(),
            )
        assert before_ts == after_ts and before_counts == after_counts

        # Missing source and size-mismatched derived artifact -> history stays, Level 1 errors
        with sf() as sess:
            src_rel = sess.execute(
                text(
                    "SELECT a.relative_path FROM artifacts a "
                    "JOIN source_snapshots s ON s.source_artifact_id = a.id WHERE s.id = :sid"
                ),
                {"sid": snap_id},
            ).scalar_one()
            drv_rel = sess.execute(
                text(
                    "SELECT a.relative_path FROM artifacts a "
                    "JOIN connector_materializations m ON m.derived_artifact_id = a.id "
                    "WHERE m.id = :mid"
                ),
                {"mid": mat_id},
            ).scalar_one()

        (cfg.layout.root / src_rel).unlink()
        (cfg.layout.root / drv_rel).write_bytes(b"short")

        snap_hist = client.get(f"/api/v1/datasets/{ds_id}/snapshots")
        assert snap_hist.status_code == 200
        assert len(snap_hist.json()["items"]) == 1

        det_after = client.get(f"/api/v1/materializations/{mat_id}").json()
        assert det_after["source_integrity_status"] == "missing"
        assert det_after["source_integrity_level"] == "level_1_presence"
        assert det_after["derived_integrity_status"] == "size_mismatch"
        assert det_after["derived_integrity_level"] == "level_1_presence"

        # Malformed persisted schema_json -> 422; checksum parity mismatch -> invalid_metadata
        with session_scope(sf) as sess:
            sess.execute(
                text("UPDATE connector_materializations SET schema_json = '{bad' WHERE id = :id"),
                {"id": mat_id},
            )
            sess.execute(
                text("UPDATE source_snapshots SET sha256_hex = :bad WHERE id = :sid"),
                {"bad": "0" * 64, "sid": snap_id},
            )
        assert client.get(f"/api/v1/materializations/{mat_id}/schema").status_code == 422
        assert (
            client.get(f"/api/v1/datasets/{ds_id}").json()["latest_source_integrity_status"]
            == "invalid_metadata"
        )

        # Cross-dataset artifact parity helper exercise
        with session_scope(sf) as sess:
            now = dt.datetime.now(dt.UTC)
            other_ds = DatasetId(f"ds_{uuid4().hex[:12]}")
            create_dataset(sess, dataset_id=other_ds, name="Other", now_utc=now)
            art_other = ArtifactId(f"art_{uuid4().hex[:12]}")
            create_artifact(
                sess,
                artifact_id=art_other,
                dataset_id=other_ds,
                category="source_snapshot",
                relative_path=f"snapshots/{other_ds.value}/{art_other.value}.csv",
                sha256_hex="b" * 64,
                byte_size=10,
                now_utc=now,
            )
            with pytest.raises(DataIntegrityError):
                create_source_snapshot(
                    sess,
                    snapshot_id=SnapshotId(f"snap_{uuid4().hex[:12]}"),
                    dataset_id=DatasetId(ds_id),
                    source_artifact_id=art_other,
                    original_filename="x.csv",
                    source_format="csv",
                    sha256_hex="b" * 64,
                    byte_size=10,
                    now_utc=now,
                )


def test_targeted_live_uvicorn_metadata_lifecycle(tmp_path: Path) -> None:
    """Live HTTP verification against real Uvicorn TCP server for all Part 2.3.1 routes."""
    cfg = _cfg(tmp_path, "live_ws")
    ws_dir = cfg.workspace_root
    port = _free_port()
    base_host = "127.0.0.1"
    server = uvicorn.Server(
        uvicorn.Config(
            create_app(cfg, logger_stream=io.StringIO()),
            host=base_host,
            port=port,
            log_level="warning",
            access_log=False,
        )
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()

    def _http(
        method: str,
        path: str,
        *,
        headers: dict[str, str] | None = None,
        body: bytes | None = None,
    ) -> tuple[int, dict[str, object], dict[str, str]]:
        conn = http.client.HTTPConnection(base_host, port, timeout=5.0)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8")
            return (
                int(resp.status),
                dict(json.loads(raw)),
                {k.lower(): v for k, v in resp.getheaders()},
            )
        finally:
            conn.close()

    try:
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and not server.started:
            time.sleep(0.05)
        assert server.started, "Live Uvicorn server failed to start."
        st_r, _, _ = _http("GET", "/api/v1/health/ready")
        assert st_r == 200

        # 1. Empty registry
        st_e, body_e, hdrs_e = _http("GET", "/api/v1/datasets")
        assert st_e == 200 and body_e["items"] == []
        assert "no-store" in hdrs_e.get("cache-control", "").lower()

        # 2. Unauthorized cross-origin read blocked (403)
        st_x, _, _ = _http("GET", "/api/v1/datasets", headers={"Origin": "https://evil.example"})
        assert st_x == 403

        # 3. Bootstrap token + ingest synthetic CSV
        st_t, body_t, _ = _http(
            "GET",
            "/api/v1/security/mutation-token",
            headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
        )
        assert st_t == 200
        tok = str(body_t["token"])
        raw_csv = b"donor_id,amount\n001,10.50\n002,25.00\n"
        st_ing, body_ing, _ = _http(
            "POST",
            "/api/v1/datasets/ingest",
            headers={
                "Origin": "http://127.0.0.1:5173",
                "X-Lighthouse-Request": "1",
                "X-Lighthouse-Mutation-Token": tok,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": "donations.csv",
                "Idempotency-Key": "idem-live-231-1",
            },
            body=raw_csv,
        )
        assert st_ing == 201
        ds_id = str(body_ing["dataset_id"])
        snap_id = str(body_ing["snapshot_id"])

        # 4. Dataset registry reflects imported source
        st_reg, body_reg, _ = _http("GET", "/api/v1/datasets")
        assert st_reg == 200 and len(body_reg["items"]) == 1
        assert body_reg["items"][0]["latest_source_processing_status"] == "not_materialized"

        # 5. Materialize + inspect detail, histories, and schema
        st_mat, body_mat, _ = _http(
            "POST",
            f"/api/v1/source-snapshots/{snap_id}/materialize",
            headers={
                "Origin": "http://127.0.0.1:5173",
                "X-Lighthouse-Request": "1",
                "X-Lighthouse-Mutation-Token": tok,
                "Content-Type": "application/json",
            },
            body=json.dumps({"source_format": "csv"}).encode("utf-8"),
        )
        assert st_mat == 201
        mat_id = str(body_mat["materialization_id"])

        st_det, body_det, _ = _http("GET", f"/api/v1/datasets/{ds_id}")
        assert st_det == 200
        assert body_det["latest_source_processing_status"] == "materialized"
        assert body_det["latest_source_integrity_status"] == "presence_verified"
        assert body_det["latest_successful_integrity_status"] == "presence_verified"

        st_sh, body_sh, _ = _http("GET", f"/api/v1/datasets/{ds_id}/snapshots")
        assert st_sh == 200 and body_sh["items"][0]["snapshot_id"] == snap_id

        st_mh, body_mh, _ = _http("GET", f"/api/v1/source-snapshots/{snap_id}/materializations")
        assert st_mh == 200 and body_mh["items"][0]["materialization_id"] == mat_id

        st_sc, body_sc, _ = _http("GET", f"/api/v1/materializations/{mat_id}/schema")
        assert st_sc == 200 and [c["name"] for c in body_sc["columns"]] == ["donor_id", "amount"]

        # 6. Source SHA-256 untouched after all reads
        snap_files = list((ws_dir / "snapshots" / ds_id).glob("*.csv"))
        assert len(snap_files) == 1
        assert hashlib.sha256(snap_files[0].read_bytes()).hexdigest() == str(body_ing["sha256_hex"])
    finally:
        server.should_exit = True
        thread.join(timeout=5)
