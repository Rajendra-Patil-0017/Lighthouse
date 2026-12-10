"""Part 2.3.3 integrated dataset management, historical versions, budgets, and locking tests."""

from __future__ import annotations

import asyncio
import hashlib
import io
import os
import threading
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from lighthouse_engine.api import create_app
from lighthouse_engine.application.previews import get_materialization_preview_async
from lighthouse_engine.config import AppConfig, PreviewResourcePolicy
from lighthouse_engine.domain.identifiers import MaterializationId
from lighthouse_engine.errors import PreviewBusyError
from lighthouse_engine.infrastructure.storage.ingestion_store import WorkspaceIngestionLock


def _cfg(
    tmp_path: Path,
    name: str = "ws",
    *,
    preview_policy: PreviewResourcePolicy | None = None,
) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        trusted_origins=("http://127.0.0.1:5173",),
        preview_policy=preview_policy,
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


def _ingest(
    client: TestClient,
    *,
    headers: dict[str, str],
    filename: str,
    data: bytes,
    idem_key: str,
    dataset_id: str | None = None,
) -> dict[str, object]:
    hdrs = {
        **headers,
        "Content-Type": "application/octet-stream",
        "X-Lighthouse-Filename": filename,
        "Idempotency-Key": idem_key,
    }
    if dataset_id is not None:
        hdrs["X-Lighthouse-Dataset-Id"] = dataset_id
    resp = client.post("/api/v1/datasets/ingest", content=data, headers=hdrs)
    assert resp.status_code in {200, 201}, resp.text
    return dict(resp.json())


def test_combined_worker_and_http_response_budgets_no_premature_failure(tmp_path: Path) -> None:
    """Verify wide/long-cell payloads exceeding 2 MiB raw never fail worker IPC prematurely."""
    # Case A: 40 rows x 40 cols x 1,800 bytes (~2.88 MiB > default 2 MiB max_worker_output_bytes).
    # Must NOT raise 503 WORKER_FAILED; must trim cleanly via HTTP budget with zero skipped rows.
    cfg = _cfg(tmp_path, "comb_default")
    cols_header = ",".join(f"col_{i:02d}" for i in range(40))
    cell_a = "A" * 1800
    data_lines = [cols_header]
    for r in range(40):
        row_vals = [f"r{r:03d}_{i:02d}_{cell_a[7:]}" for i in range(40)]
        data_lines.append(",".join(row_vals))
    raw_csv = ("\n".join(data_lines) + "\n").encode("utf-8")

    with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
        hdrs = _mut_headers(client)
        ing = _ingest(
            client, headers=hdrs, filename="wide_heavy.csv", data=raw_csv, idem_key="idem-comb-a1"
        )
        mat_r = client.post(
            f"/api/v1/source-snapshots/{ing['snapshot_id']}/materialize",
            json={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
            headers=hdrs,
        )
        assert mat_r.status_code == 201, mat_r.text
        mat_id = str(mat_r.json()["materialization_id"])

        col_q = "&".join(f"columns=col_{i:02d}" for i in range(40))
        seen_indices: list[int] = []
        offset = 0
        pages = 0
        while True:
            r = client.get(
                f"/api/v1/materializations/{mat_id}/preview?offset={offset}&limit=40&{col_q}"
            )
            assert r.status_code == 200, r.text
            body = r.json()
            assert len(r.content) == body["serialized_bytes"] <= 1_048_576
            pages += 1
            seen_indices.extend(int(row["canonical_row_index"]) for row in body["rows"])
            if not body["has_more"]:
                assert body["next_offset"] is None
                break
            assert body["response_budget_limited"] is True
            assert isinstance(body["next_offset"], int)
            offset = int(body["next_offset"])
        assert pages >= 3
        assert seen_indices == list(range(40))

    # Case B: Tight custom worker IPC (8,192 B) + response budget (4,096 B) + UTF-8 truncation
    tight_cfg = _cfg(
        tmp_path,
        "comb_tight",
        preview_policy=PreviewResourcePolicy(
            default_rows_per_page=10,
            max_rows_per_page=10,
            max_cell_utf8_bytes=2_048,
            max_worker_output_bytes=8_192,
            max_response_bytes=4_096,
        ),
    )
    with TestClient(create_app(tight_cfg, logger_stream=io.StringIO())) as client_t:
        ht = _mut_headers(client_t)
        esc_long = "é" * 1300 + '\\"' * 5
        csv_t = (
            "k,msg\n"
            + "\n".join(f'{r:02d},"{esc_long.replace('"', '""')}"' for r in range(6))
            + "\n"
        ).encode("utf-8")
        ing_t = _ingest(
            client_t, headers=ht, filename="trunc_tight.csv", data=csv_t, idem_key="idem-comb-b1"
        )
        mat_t = client_t.post(
            f"/api/v1/source-snapshots/{ing_t['snapshot_id']}/materialize",
            json={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
            headers=ht,
        ).json()
        mt_id = str(mat_t["materialization_id"])

        collected_t: list[int] = []
        off_t = 0
        while True:
            rt = client_t.get(f"/api/v1/materializations/{mt_id}/preview?offset={off_t}&limit=6")
            assert rt.status_code == 200, rt.text
            bt = rt.json()
            assert len(rt.content) == bt["serialized_bytes"] <= 4_096
            assert all(tc["truncated"] is True for tc in bt["truncated_cells"])
            collected_t.extend(int(row["canonical_row_index"]) for row in bt["rows"])
            if not bt["has_more"]:
                break
            assert bt["response_budget_limited"] is True
            off_t = int(bt["next_offset"])
        assert collected_t == list(range(6))

    # Case C: Single row exceeds worker output budget -> 413 PAYLOAD_TOO_LARGE (never 503)
    row_too_big_cfg = _cfg(
        tmp_path,
        "comb_row_413",
        preview_policy=PreviewResourcePolicy(
            default_rows_per_page=10,
            max_rows_per_page=10,
            max_response_bytes=8_192,
            max_worker_output_bytes=4_096,
        ),
    )
    with TestClient(create_app(row_too_big_cfg, logger_stream=io.StringIO())) as client_413:
        h4 = _mut_headers(client_413)
        big_single = ("a,b,c\n" + ",".join("x" * 1600 for _ in range(3)) + "\n").encode("utf-8")
        ing_4 = _ingest(
            client_413, headers=h4, filename="rowbig.csv", data=big_single, idem_key="idem-comb-c1"
        )
        mat_4 = client_413.post(
            f"/api/v1/source-snapshots/{ing_4['snapshot_id']}/materialize",
            json={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
            headers=h4,
        ).json()
        r_413 = client_413.get(f"/api/v1/materializations/{mat_4['materialization_id']}/preview")
        assert r_413.status_code == 413
        assert r_413.json()["error"]["code"] == "PAYLOAD_TOO_LARGE"


def test_integrated_historical_version_workflow_and_no_fallback(tmp_path: Path) -> None:
    """Verify multi-snapshot, multi-config, and newer-failed isolation without silent fallback."""
    cfg = _cfg(tmp_path, "hist_ver")
    with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
        hdrs = _mut_headers(client)

        # Snapshot v1 with preserved blank middle row
        v1 = _ingest(
            client,
            headers=hdrs,
            filename="ledger_v1.csv",
            data=b"id,amt\n001,10.50\n,\n002,20.00\n",
            idem_key="idem-hv-1",
        )
        ds_id = str(v1["dataset_id"])
        snap1 = str(v1["snapshot_id"])
        assert client.get(f"/api/v1/source-snapshots/{snap1}/connector-info").status_code == 200

        m1_preserve = client.post(
            f"/api/v1/source-snapshots/{snap1}/materialize",
            json={
                "source_format": "csv",
                "csv_delimiter_mode": "explicit",
                "csv_delimiter": ",",
                "blank_row_policy": "preserve",
            },
            headers=hdrs,
        )
        assert m1_preserve.status_code == 201
        m1_id = str(m1_preserve.json()["materialization_id"])

        m2_reject_fail = client.post(
            f"/api/v1/source-snapshots/{snap1}/materialize",
            json={
                "source_format": "csv",
                "csv_delimiter_mode": "explicit",
                "csv_delimiter": ",",
                "blank_row_policy": "reject",
            },
            headers=hdrs,
        )
        assert m2_reject_fail.status_code == 422

        # Snapshot v2 malformed CSV -> fails materialization
        v2 = _ingest(
            client,
            headers=hdrs,
            filename="ledger_v2.csv",
            data=b'id,amt\nx"y"z,bad\n',
            idem_key="idem-hv-2",
            dataset_id=ds_id,
        )
        snap2 = str(v2["snapshot_id"])
        m3_fail = client.post(
            f"/api/v1/source-snapshots/{snap2}/materialize",
            json={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
            headers=hdrs,
        )
        assert m3_fail.status_code == 422

        ds_detail = client.get(f"/api/v1/datasets/{ds_id}").json()
        assert ds_detail["latest_source_snapshot"]["snapshot_id"] == snap2
        assert ds_detail["latest_source_processing_status"] == "failed"
        assert ds_detail["latest_successful_materialization"]["materialization_id"] == m1_id
        assert ds_detail["latest_successful_materialization"]["matches_latest_source"] is False

        snap2_mats = client.get(f"/api/v1/source-snapshots/{snap2}/materializations").json()
        assert len(snap2_mats["items"]) == 1 and snap2_mats["items"][0]["status"] == "failed"
        m_fail_id = str(snap2_mats["items"][0]["materialization_id"])

        # Explicit failed materialization rejects preview without falling back to m1_id
        assert client.get(f"/api/v1/materializations/{m_fail_id}/preview").status_code == 409
        assert client.get(f"/api/v1/materializations/{m1_id}/schema").json()["row_count"] == 3
        p_hist = client.get(f"/api/v1/materializations/{m1_id}/preview").json()
        assert p_hist["materialization_id"] == m1_id and p_hist["total_rows"] == 3


def test_concurrency_responsiveness_during_materialization_and_preview(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify busy locks reject overlapping previews while metadata & health routes stay up."""
    cfg = _cfg(tmp_path, "conc_233")
    with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
        hdrs = _mut_headers(client)
        ing = _ingest(
            client,
            headers=hdrs,
            filename="conc.csv",
            data=b"id,val\n001,alpha\n",
            idem_key="idem-conc-233",
        )
        ds_id = str(ing["dataset_id"])
        mat = client.post(
            f"/api/v1/source-snapshots/{ing['snapshot_id']}/materialize",
            json={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
            headers=hdrs,
        ).json()
        mat_id = str(mat["materialization_id"])

        # 1. While WorkspaceIngestionLock is held (materialization/deletion active), preview -> 409,
        # while metadata listing & health probes succeed cleanly.
        lock = WorkspaceIngestionLock(cfg.layout, operation_id="mat_active_sim")
        lock.acquire()
        try:
            assert client.get(f"/api/v1/materializations/{mat_id}/preview").status_code == 409
            assert client.get("/api/v1/datasets").status_code == 200
            assert client.get(f"/api/v1/datasets/{ds_id}").status_code == 200
            assert client.get("/api/v1/health").status_code == 200
            assert client.get("/api/v1/health/ready").status_code == 200
        finally:
            lock.release()

        # 2. Overlapping live preview requests during active preview worker -> second gets 409
        slow_dir = tmp_path / "slow_conc"
        slow_dir.mkdir(exist_ok=True)
        (slow_dir / "slow_prev_233.py").write_text(
            "import json, sys, time\n"
            "from pathlib import Path\n"
            "from lighthouse_engine.infrastructure.connectors.worker_runner import (\n"
            "    _acquire_worker_lock, _release_worker_lock\n"
            ")\n"
            "req = json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))\n"
            "h = _acquire_worker_lock(Path(req['staging_dir']))\n"
            "try:\n"
            "    time.sleep(30)\n"
            "finally:\n"
            "    _release_worker_lock(h)\n",
            encoding="utf-8",
        )
        src_root = str(Path(__file__).resolve().parents[1] / "src")
        monkeypatch.setenv("PYTHONPATH", f"{slow_dir}{os.pathsep}{src_root}")
        sf = client.app.state.session_factory  # type: ignore[attr-defined]
        entered = threading.Event()

        async def _concurrent_cancel() -> None:
            def _hook(stage: str) -> None:
                if stage == "during_worker_running":
                    entered.set()

            first = asyncio.create_task(
                get_materialization_preview_async(
                    cfg,
                    sf,
                    materialization_id=MaterializationId(mat_id),
                    worker_module="slow_prev_233",
                    fault_hook=_hook,
                )
            )
            while not entered.is_set():
                await asyncio.sleep(0.02)
            # Second concurrent preview must fail cleanly with PreviewBusyError
            with pytest.raises(PreviewBusyError):
                await get_materialization_preview_async(
                    cfg,
                    sf,
                    materialization_id=MaterializationId(mat_id),
                )
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first

        asyncio.run(_concurrent_cancel())
        time.sleep(0.05)
        assert not list(cfg.layout.staging_dir.glob("prv_*"))
        assert client.get(f"/api/v1/materializations/{mat_id}/preview").status_code == 200
        # Source bytes still intact
        snap_files = list((cfg.layout.snapshots_dir / ds_id).glob("*.csv"))
        assert hashlib.sha256(snap_files[0].read_bytes()).hexdigest() == str(ing["sha256_hex"])
