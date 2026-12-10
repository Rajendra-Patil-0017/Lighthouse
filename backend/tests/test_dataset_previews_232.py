"""Part 2.3.2 bounded canonical Parquet preview, provenance, budget, and live HTTP tests."""

from __future__ import annotations

import asyncio
import hashlib
import http.client
import io
import json
import os
import socket
import threading
import time
import zipfile
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import polars as pl
import pytest
import uvicorn
from fastapi.testclient import TestClient
from sqlalchemy import text

from lighthouse_engine.api import create_app
from lighthouse_engine.api.schemas import CanonicalPreviewResponse
from lighthouse_engine.application.previews import get_materialization_preview_async
from lighthouse_engine.config import AppConfig, PreviewResourcePolicy
from lighthouse_engine.domain.identifiers import MaterializationId
from lighthouse_engine.domain.previews import truncate_utf8_preview
from lighthouse_engine.errors import WorkerTimeoutError
from lighthouse_engine.infrastructure.database import session_scope
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    WorkspaceIngestionLock,
    reconcile_workspace_ingestion,
)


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


def _ingest_bytes(
    client: TestClient,
    *,
    headers: dict[str, str],
    filename: str,
    data: bytes,
    idem_key: str,
    dataset_id: str | None = None,
    dataset_name: str | None = None,
) -> dict[str, object]:
    req_hdrs = {
        **headers,
        "Content-Type": "application/octet-stream",
        "X-Lighthouse-Filename": filename,
        "Idempotency-Key": idem_key,
    }
    if dataset_id is not None:
        req_hdrs["X-Lighthouse-Dataset-Id"] = dataset_id
    if dataset_name is not None:
        req_hdrs["X-Lighthouse-Dataset-Name"] = dataset_name
    resp = client.post("/api/v1/datasets/ingest", content=data, headers=req_hdrs)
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


def _build_xlsx_bytes(sheet_xml: str, *, sheet_name: str = "Donations") -> bytes:
    buf = io.BytesIO()
    content_types = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType='
        '"application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Override PartName="/xl/workbook.xml" ContentType='
        '"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
        '<Override PartName="/xl/worksheets/sheet1.xml" ContentType='
        '"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        "</Types>"
    )
    root_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type='
        '"http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" '
        'Target="xl/workbook.xml"/>'
        "</Relationships>"
    )
    workbook = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        "<sheets>"
        f'<sheet name="{sheet_name}" sheetId="1" r:id="rId1"/>'
        "</sheets>"
        "</workbook>"
    )
    wb_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type='
        '"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" '
        'Target="worksheets/sheet1.xml"/>'
        "</Relationships>"
    )
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("[Content_Types].xml", content_types.encode("utf-8"))
        zf.writestr("_rels/.rels", root_rels.encode("utf-8"))
        zf.writestr("xl/workbook.xml", workbook.encode("utf-8"))
        zf.writestr("xl/_rels/workbook.xml.rels", wb_rels.encode("utf-8"))
        zf.writestr("xl/worksheets/sheet1.xml", sheet_xml.encode("utf-8"))
    return buf.getvalue()


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_csv_preview_pagination_literal_projection_preservation_and_truncation(
    tmp_path: Path,
) -> None:
    """Verify paging, ordered weird-name projection, string preservation, and UTF-8 truncation."""
    cfg = _cfg(tmp_path, "csv_prev")
    long_utf8 = "é" * 1200  # 2,400 UTF-8 bytes (> 2,048 max_cell_utf8_bytes)
    csv_text = (
        '"*","  padded_hdr  ","col[0]","sum(a)","中文_amt"\n'
        '000123,"  keep_ws  ",12.3400,NA,"99999999999999999999"\n'
        '1.23e+10,"",NULL,"line1\nline2","🧭数据"\n'
        f'007,plain,0.50,"",{long_utf8}\n'
        '008,"x",1.00,ok,tail_4\n'
        '009,"y",2.00,ok,tail_5\n'
    ).encode()

    with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
        hdrs = _mut_headers(client)
        ing = _ingest_bytes(
            client,
            headers=hdrs,
            filename="tricky.csv",
            data=csv_text,
            idem_key="idem-232-csv-1",
            dataset_name="TrickyCSV",
        )
        ds_id = str(ing["dataset_id"])
        snap1 = str(ing["snapshot_id"])
        st, mat = _materialize(
            client,
            headers=hdrs,
            snapshot_id=snap1,
            body={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
        )
        assert st == 201
        mat_id = str(mat["materialization_id"])

        # Upload newer v2 that fails materialization; explicit preview of historical mat_id works
        ing2 = _ingest_bytes(
            client,
            headers=hdrs,
            filename="tricky_bad.csv",
            data=b'a,b\nx"y"z,1\n',
            idem_key="idem-232-csv-2",
            dataset_id=ds_id,
        )
        st2, _ = _materialize(
            client,
            headers=hdrs,
            snapshot_id=str(ing2["snapshot_id"]),
            body={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
        )
        assert st2 == 422

        # First page (limit=2, offset=0) -> deterministic, literal values intact
        p1 = client.get(f"/api/v1/materializations/{mat_id}/preview?limit=2&offset=0")
        assert p1.status_code == 200, p1.text
        parsed1 = CanonicalPreviewResponse.model_validate(p1.json())
        assert parsed1.integrity_check_level == "level_2_checksum"
        assert parsed1.integrity_status == "checksum_verified"
        assert parsed1.total_rows == 5
        assert parsed1.returned_rows == 2
        assert parsed1.has_more is True
        assert parsed1.next_offset == 2
        assert parsed1.default_columns_applied is False
        assert parsed1.serialized_bytes == len(p1.content)
        assert parsed1.rows[0].values == [
            "000123",
            "  keep_ws  ",
            "12.3400",
            "NA",
            "99999999999999999999",
        ]
        assert parsed1.rows[1].values == ["1.23e+10", "", "NULL", "line1\nline2", "🧭数据"]
        assert parsed1.rows[0].source_position.logical_record_number == 2
        assert parsed1.rows[0].source_position.physical_line_known is False
        assert parsed1.rows[0].source_position.physical_line_number is None

        # Middle page with UTF-8 truncation (offset=2, limit=2) -> multibyte boundary preserved
        p2 = client.get(f"/api/v1/materializations/{mat_id}/preview?limit=2&offset=2")
        assert p2.status_code == 200
        parsed2 = CanonicalPreviewResponse.model_validate(p2.json())
        assert parsed2.has_more is True and parsed2.next_offset == 4
        assert len(parsed2.truncated_cells) == 1
        tcell = parsed2.truncated_cells[0]
        assert tcell.canonical_row_index == 2
        assert tcell.projected_column_index == 4
        assert tcell.original_utf8_bytes == 2400
        assert tcell.returned_utf8_bytes == 2048
        assert tcell.truncated is True
        trunc_val = parsed2.rows[0].values[4]
        assert isinstance(trunc_val, str) and len(trunc_val.encode("utf-8")) == 2048
        assert trunc_val == "é" * 1024

        # Last partial page + offset at total_rows + beyond total_rows
        p3 = client.get(f"/api/v1/materializations/{mat_id}/preview?limit=2&offset=4")
        assert p3.status_code == 200
        b3 = p3.json()
        assert b3["returned_rows"] == 1 and b3["has_more"] is False and b3["next_offset"] is None
        assert b3["rows"][0]["canonical_row_index"] == 4
        for edge_off in (5, 50):
            pe = client.get(f"/api/v1/materializations/{mat_id}/preview?limit=2&offset={edge_off}")
            assert pe.status_code == 200
            assert pe.json()["returned_rows"] == 0 and pe.json()["has_more"] is False

        # Ordered literal projection with '*' and expression-like header (never expands wildcard!)
        query = urlencode([("columns", "sum(a)"), ("columns", "*"), ("columns", "  padded_hdr  ")])
        pp = client.get(f"/api/v1/materializations/{mat_id}/preview?{query}")
        assert pp.status_code == 200, pp.text
        proj = pp.json()
        assert [c["name"] for c in proj["selected_columns"]] == ["sum(a)", "*", "  padded_hdr  "]
        assert proj["rows"][0]["values"] == ["NA", "000123", "  keep_ws  "]
        assert proj == client.get(f"/api/v1/materializations/{mat_id}/preview?{query}").json()

        # Verify original canonical Parquet on disk retains full un-truncated 2,400-byte value!
        det = client.get(f"/api/v1/materializations/{mat_id}").json()
        sf = client.app.state.session_factory  # type: ignore[attr-defined]
        with sf() as sess:
            rel = sess.execute(
                text("SELECT relative_path FROM artifacts WHERE id = :aid"),
                {"aid": det["derived_artifact_id"]},
            ).scalar_one()
        disk_df = pl.read_parquet(cfg.layout.root / rel)
        assert disk_df.row(2)[4] == long_utf8

        # Column selection validation errors + invalid offset/limit/unknown param rejections
        assert (
            client.get(f"/api/v1/materializations/{mat_id}/preview?columns=nope").status_code == 400
        )
        dup_q = urlencode([("columns", "*"), ("columns", "*")])
        assert client.get(f"/api/v1/materializations/{mat_id}/preview?{dup_q}").status_code == 400
        assert client.get(f"/api/v1/materializations/{mat_id}/preview?columns=").status_code == 400
        for bad_q in (
            "offset=-1",
            "limit=0",
            "limit=101",
            "offset=abc",
            "offset=999999999999999",
            "foo=1",
        ):
            assert (
                client.get(f"/api/v1/materializations/{mat_id}/preview?{bad_q}").status_code == 400
            )

        # Direct multibyte truncation boundary check (3-byte emoji/CJK + 4-byte emoji at max=5)
        s_val, s_orig, s_ret, s_flag = truncate_utf8_preview("🧭é", max_bytes=5)
        assert s_flag is True and s_orig == 6 and s_ret == 4 and s_val == "🧭"


def test_wide_default_projection_and_authoritative_provenance_mapping(tmp_path: Path) -> None:
    """Verify wide default columns, XLSX provenance, >256 ranges, and malformed provenance."""
    cfg = _cfg(tmp_path, "wide_prov")
    with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
        hdrs = _mut_headers(client)

        # 1. Wide 25-column CSV defaults to first 20 columns with explicit disclosure
        wide_headers = ",".join(f"c_{i}" for i in range(25))
        wide_row = ",".join(f"v_{i}" for i in range(25))
        ing_w = _ingest_bytes(
            client,
            headers=hdrs,
            filename="wide.csv",
            data=f"{wide_headers}\n{wide_row}\n".encode(),
            idem_key="idem-232-wide",
        )
        st_mw, mw = _materialize(
            client,
            headers=hdrs,
            snapshot_id=str(ing_w["snapshot_id"]),
            body={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
        )
        assert st_mw == 201
        pw = client.get(f"/api/v1/materializations/{mw['materialization_id']}/preview").json()
        assert pw["total_columns"] == 25
        assert len(pw["selected_columns"]) == 20
        assert pw["default_columns_applied"] is True
        assert pw["omitted_default_columns"] == 5

        # 2. XLSX with header_row_index=2, sparse empty vs missing cells, and explicit range B2:D6
        sheet_xml = (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            "<sheetData>"
            '<row r="1"><c r="A1" t="inlineStr"><is><t>Banner Title</t></is></c></row>'
            '<row r="2">'
            '<c r="B2" t="inlineStr"><is><t>id</t></is></c>'
            '<c r="C2" t="inlineStr"><is><t>note</t></is></c>'
            '<c r="D2" t="inlineStr"><is><t>amt</t></is></c>'
            "</row>"
            '<row r="4">'
            '<c r="B4" t="inlineStr"><is><t>001</t></is></c>'
            '<c r="C4" t="inlineStr"><is><t></t></is></c>'
            '<c r="D4"><v>10.50</v></c>'
            "</row>"
            '<row r="6">'
            '<c r="B6" t="inlineStr"><is><t>002</t></is></c>'
            '<c r="D6"><v>20.00</v></c>'
            "</row>"
            "</sheetData>"
            "</worksheet>"
        )
        xlsx_bytes = _build_xlsx_bytes(sheet_xml, sheet_name="Ledger")
        ing_x = _ingest_bytes(
            client,
            headers=hdrs,
            filename="ledger.xlsx",
            data=xlsx_bytes,
            idem_key="idem-232-xlsx",
        )
        st_mx, mx = _materialize(
            client,
            headers=hdrs,
            snapshot_id=str(ing_x["snapshot_id"]),
            body={
                "source_format": "xlsx",
                "xlsx_sheet_name": "Ledger",
                "xlsx_table_range": "B2:D6",
                "header_row_index": 2,
                "blank_row_policy": "preserve",
            },
        )
        assert st_mx == 201
        px = client.get(f"/api/v1/materializations/{mx['materialization_id']}/preview").json()
        assert px["provenance_granularity"] == "xlsx_worksheet_row_with_column_summary_only"
        # Row 4 has empty string C4 (""); Row 5 is sparse None; Row 6 omits C6 (None)
        assert px["rows"][1]["source_position"]["worksheet_row_number"] == 4
        assert px["rows"][1]["values"] == ["001", "", "10.50"]
        assert px["rows"][2]["source_position"]["worksheet_row_number"] == 5
        assert px["rows"][2]["values"] == [None, None, None]
        assert px["rows"][3]["source_position"]["worksheet_row_number"] == 6
        assert px["rows"][3]["values"] == ["002", None, "20.00"]

        # 3. 300-row CSV with 300 noncontiguous ranges (exceeding 2.3.1's 256 display cap)
        csv_300 = ("code\n" + "\n".join(f"R_{i:03d}" for i in range(300))).encode("utf-8")
        ing_300 = _ingest_bytes(
            client,
            headers=hdrs,
            filename="r300.csv",
            data=csv_300,
            idem_key="idem-232-300",
        )
        st_m300, m300 = _materialize(
            client,
            headers=hdrs,
            snapshot_id=str(ing_300["snapshot_id"]),
            body={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
        )
        assert st_m300 == 201
        m300_id = str(m300["materialization_id"])

        noncontig = [[2 + i * 2, 1] for i in range(300)]
        sf = client.app.state.session_factory  # type: ignore[attr-defined]
        with session_scope(sf) as sess:
            sess.execute(
                text("UPDATE connector_materializations SET provenance_json = :p WHERE id = :id"),
                {
                    "p": json.dumps(
                        {
                            "source_row_ranges": noncontig,
                            "header_line_range": [1, 1],
                            "data_line_range": [2, 600],
                        }
                    ),
                    "id": m300_id,
                },
            )
        # Public 2.3.1 detail truncates ranges at 256, whereas 2.3.2 reads row 299 accurately!
        d_pub = client.get(f"/api/v1/materializations/{m300_id}").json()
        assert d_pub["provenance"]["omitted_row_ranges"] == 44
        p_end = client.get(f"/api/v1/materializations/{m300_id}/preview?offset=295&limit=5").json()
        assert p_end["rows"][4]["canonical_row_index"] == 299
        assert p_end["rows"][4]["source_position"]["logical_record_number"] == 2 + 299 * 2

        # 4. Malformed / inconsistent provenance -> 422 DATA_INTEGRITY
        for bad_prov in (
            {"source_row_ranges": [[2, 10]]},  # wrong count != 300
            {"source_row_ranges": [[1, 300]]},  # overlaps header_row_index=1
            {"source_row_ranges": [[10, 150], [20, 150]]},  # overlapping ranges
            {"source_row_ranges": "invalid"},
        ):
            with session_scope(sf) as sess:
                sess.execute(
                    text(
                        "UPDATE connector_materializations SET provenance_json = :p WHERE id = :id"
                    ),
                    {"p": json.dumps(bad_prov), "id": m300_id},
                )
            assert client.get(f"/api/v1/materializations/{m300_id}/preview").status_code == 422


def test_response_budget_single_row_limit_concurrency_timeout_cancel_and_reconcile(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify wire byte budget trimming, 413 single row, 409 lock, timeout, cancel, recovery."""
    # Set tight response budget so JSON-escaped newlines/quotes shrink a 10-row request safely.
    tight_policy = PreviewResourcePolicy(
        default_rows_per_page=10,
        max_rows_per_page=20,
        max_cells_per_preview=40,
        max_response_bytes=1_650,
        preview_deadline_seconds=10.0,
        preview_kill_grace_seconds=0.5,
    )
    cfg = _cfg(tmp_path, "budget_exec", preview_policy=tight_policy)
    with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
        hdrs = _mut_headers(client)
        rows_csv = ['"txt"']
        for i in range(6):
            # Escaped quotes + newlines inflate UTF-8 JSON bytes beyond raw character counts
            rows_csv.append('"' + f"r{i}_\\" + '""a\\""' * 8 + "\\n" * 4 + '"')
        data = ("\n".join(rows_csv) + "\n").encode("utf-8")
        ing = _ingest_bytes(
            client, headers=hdrs, filename="esc.csv", data=data, idem_key="idem-budget-1"
        )
        st_m, mat = _materialize(
            client,
            headers=hdrs,
            snapshot_id=str(ing["snapshot_id"]),
            body={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
        )
        assert st_m == 201
        mat_id = str(mat["materialization_id"])

        # Request 6 rows -> budget limits returned rows cleanly & next_offset skips ZERO rows!
        r_p1 = client.get(f"/api/v1/materializations/{mat_id}/preview?limit=6&offset=0")
        assert r_p1.status_code == 200, r_p1.text
        b1 = r_p1.json()
        assert len(r_p1.content) == b1["serialized_bytes"] <= tight_policy.max_response_bytes
        assert b1["response_budget_limited"] is True
        assert 1 <= b1["returned_rows"] < 6
        assert b1["has_more"] is True and b1["next_offset"] == b1["returned_rows"]

        r_p2 = client.get(
            f"/api/v1/materializations/{mat_id}/preview?limit=6&offset={b1['next_offset']}"
        )
        assert r_p2.status_code == 200
        assert r_p2.json()["rows"][0]["canonical_row_index"] == b1["returned_rows"]

        # Exceeding max_cells_per_preview (2 cols * 2 rows = 4 > 2) -> 400 INVALID_INPUT
        cfg_tiny = _cfg(
            tmp_path,
            "tiny_budget",
            preview_policy=PreviewResourcePolicy(max_response_bytes=512, max_cells_per_preview=2),
        )
        with TestClient(create_app(cfg_tiny, logger_stream=io.StringIO())) as client_t:
            ht = _mut_headers(client_t)
            ing_t = _ingest_bytes(
                client_t,
                headers=ht,
                filename="tiny.csv",
                data=b"a,b\n1,2\n3,4\n5,6\n",
                idem_key="idem-tiny-1",
            )
            _, mt = _materialize(
                client_t,
                headers=ht,
                snapshot_id=str(ing_t["snapshot_id"]),
                body={
                    "source_format": "csv",
                    "csv_delimiter_mode": "explicit",
                    "csv_delimiter": ",",
                },
            )
            mt_id = str(mt["materialization_id"])
            # 2 rows * 2 cols = 4 > max_cells_per_preview=2 -> 400 INVALID_INPUT
            assert (
                client_t.get(f"/api/v1/materializations/{mt_id}/preview?limit=2").status_code == 400
            )
            # Single row cannot fit in 512 bytes -> 413 PAYLOAD_TOO_LARGE
            r_413 = client_t.get(f"/api/v1/materializations/{mt_id}/preview?limit=1")
            assert r_413.status_code == 413
            assert "no-store" in r_413.headers.get("cache-control", "").lower()

        # Active WorkspaceIngestionLock -> 409 PREVIEW_BUSY + no-store
        lock = WorkspaceIngestionLock(cfg.layout, operation_id="ext_hold")
        lock.acquire()
        try:
            r_busy = client.get(f"/api/v1/materializations/{mat_id}/preview")
            assert r_busy.status_code == 409
            assert r_busy.json()["error"]["code"] == "PREVIEW_BUSY"
            assert "no-store" in r_busy.headers.get("cache-control", "").lower()
        finally:
            lock.release()

        # Orphaned prv_ staging dir cleaned while active .worker.lock stays protected
        stale_prv = cfg.layout.staging_dir / "prv_orphaned_old"
        stale_prv.mkdir(parents=True, exist_ok=True)
        (stale_prv / "verified.parquet").write_bytes(b"stale")
        rep = reconcile_workspace_ingestion(cfg, client.app.state.session_factory)  # type: ignore[attr-defined]
        assert not stale_prv.exists() and rep.storage_healthy is True

        # Timeout & async cancellation against synthetic hanging preview worker module
        slow_mod_dir = tmp_path / "slow_mod"
        slow_mod_dir.mkdir(exist_ok=True)
        (slow_mod_dir / "slow_preview_worker.py").write_text(
            "import time\ntime.sleep(30)\n", encoding="utf-8"
        )
        sf = client.app.state.session_factory  # type: ignore[attr-defined]
        src_root = str(Path(__file__).resolve().parents[1] / "src")
        monkeypatch.setenv("PYTHONPATH", f"{slow_mod_dir}{os.pathsep}{src_root}")
        slow_cfg = AppConfig.from_env(
            workspace_override=cfg.workspace_root,
            environment="test",
            allowed_hosts=cfg.allowed_hosts,
            trusted_origins=cfg.trusted_origins,
            preview_policy=PreviewResourcePolicy(
                default_rows_per_page=10,
                max_rows_per_page=20,
                preview_deadline_seconds=0.7,
                preview_kill_grace_seconds=0.5,
            ),
        )

        async def _run_timeout_and_cancel() -> None:
            with pytest.raises(WorkerTimeoutError):
                await get_materialization_preview_async(
                    slow_cfg,
                    sf,
                    materialization_id=MaterializationId(mat_id),
                    worker_module="slow_preview_worker",
                )
            task = asyncio.create_task(
                get_materialization_preview_async(
                    slow_cfg,
                    sf,
                    materialization_id=MaterializationId(mat_id),
                    worker_module="slow_preview_worker",
                )
            )
            await asyncio.sleep(0.25)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        asyncio.run(_run_timeout_and_cancel())
        # Verify workspace lock and staging dirs released cleanly after timeout & cancel
        assert client.get(f"/api/v1/materializations/{mat_id}/preview?limit=1").status_code == 200
        assert not list(cfg.layout.staging_dir.glob("prv_*"))


def test_integrity_corruption_security_privacy_and_readonly_invariance(tmp_path: Path) -> None:
    """Verify integrity tamper detection, schema mismatches, origin security, and immutability."""
    log_buf = io.StringIO()
    cfg = _cfg(tmp_path, "sec_int")
    secret_cell = "CONFIDENTIAL_PREVIEW_CELL_9988"
    with TestClient(create_app(cfg, logger_stream=log_buf)) as client:
        hdrs = _mut_headers(client)
        ing = _ingest_bytes(
            client,
            headers=hdrs,
            filename="sec.csv",
            data=f"col_a,col_b\n001,{secret_cell}\n002,safe\n".encode(),
            idem_key="idem-232-sec",
        )
        st_m, mat = _materialize(
            client,
            headers=hdrs,
            snapshot_id=str(ing["snapshot_id"]),
            body={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
        )
        assert st_m == 201
        mat_id = str(mat["materialization_id"])

        # Baseline read + DB/file immutability + privacy log verification
        sf = client.app.state.session_factory  # type: ignore[attr-defined]
        with sf() as sess:
            before_ts = sess.execute(text("SELECT updated_at_utc FROM datasets")).scalar_one()
            mat_cnt_before = sess.execute(
                text("SELECT COUNT(*) FROM connector_materializations")
            ).scalar_one()
            art_rel = sess.execute(
                text("SELECT relative_path FROM artifacts WHERE id = :aid"),
                {"aid": mat["derived_artifact_id"]},
            ).scalar_one()
        parquet_abs = cfg.layout.root / art_rel
        parquet_sha_before = hashlib.sha256(parquet_abs.read_bytes()).hexdigest()

        r_ok = client.get(
            f"/api/v1/materializations/{mat_id}/preview",
            headers={"Origin": "http://127.0.0.1:5173"},
        )
        assert r_ok.status_code == 200
        assert "no-store" in r_ok.headers.get("cache-control", "").lower()
        assert str(cfg.workspace_root) not in r_ok.text
        assert secret_cell not in log_buf.getvalue()
        assert str(cfg.workspace_root) not in log_buf.getvalue()

        with sf() as sess:
            assert (
                sess.execute(text("SELECT updated_at_utc FROM datasets")).scalar_one() == before_ts
            )
            assert (
                sess.execute(text("SELECT COUNT(*) FROM connector_materializations")).scalar_one()
                == mat_cnt_before
            )
        assert hashlib.sha256(parquet_abs.read_bytes()).hexdigest() == parquet_sha_before

        # Security header checks (evil origin -> 403, untrusted Host -> 400, missing ID -> 404)
        r_evil = client.get(
            f"/api/v1/materializations/{mat_id}/preview",
            headers={"Origin": "https://evil.example"},
        )
        assert r_evil.status_code == 403
        assert "no-store" in r_evil.headers.get("cache-control", "").lower()
        assert (
            client.get(
                f"/api/v1/materializations/{mat_id}/preview",
                headers={"Host": "evil.example"},
            ).status_code
            == 400
        )
        assert client.get("/api/v1/materializations/mat_missing_999/preview").status_code == 404
        assert client.get("/api/v1/materializations/bad$id/preview").status_code == 400

        # Failed materialization -> 409 CONFLICT
        ing_fail = _ingest_bytes(
            client, headers=hdrs, filename="bad.csv", data=b'a\nx"y"z\n', idem_key="idem-232-fail-2"
        )
        assert (
            _materialize(
                client,
                headers=hdrs,
                snapshot_id=str(ing_fail["snapshot_id"]),
                body={
                    "source_format": "csv",
                    "csv_delimiter_mode": "explicit",
                    "csv_delimiter": ",",
                },
            )[0]
            == 422
        )
        with sf() as sess:
            fail_id = sess.execute(
                text("SELECT id FROM connector_materializations WHERE status = 'failed' LIMIT 1")
            ).scalar_one()
        assert client.get(f"/api/v1/materializations/{fail_id}/preview").status_code == 409

        # Same-size byte corruption on Parquet -> 422 DATA_INTEGRITY; truncated -> 422
        orig_bytes = parquet_abs.read_bytes()
        flipped = orig_bytes[:-1] + bytes([orig_bytes[-1] ^ 0xFF])
        assert len(flipped) == len(orig_bytes)
        parquet_abs.write_bytes(flipped)
        assert client.get(f"/api/v1/materializations/{mat_id}/preview").status_code == 422
        parquet_abs.write_bytes(orig_bytes[:16])
        assert client.get(f"/api/v1/materializations/{mat_id}/preview").status_code == 422

        # Physical schema / row-count mismatch (even with matching checksum!) -> 422 DATA_INTEGRITY
        bad_df = pl.DataFrame({"col_a": ["001"], "wrong_hdr": ["x"]})
        bad_df.write_parquet(parquet_abs, compression="zstd")
        bad_bytes = parquet_abs.read_bytes()
        bad_sha = hashlib.sha256(bad_bytes).hexdigest()
        with session_scope(sf) as sess:
            sess.execute(
                text("UPDATE artifacts SET sha256_hex = :s, byte_size = :b WHERE id = :aid"),
                {"s": bad_sha, "b": len(bad_bytes), "aid": mat["derived_artifact_id"]},
            )
            sess.execute(
                text(
                    "UPDATE connector_materializations "
                    "SET derived_sha256_hex = :s, derived_byte_size = :b WHERE id = :mid"
                ),
                {"s": bad_sha, "b": len(bad_bytes), "mid": mat_id},
            )
        assert client.get(f"/api/v1/materializations/{mat_id}/preview").status_code == 422

        # Missing file -> 404; wrong category -> 422; unsafe path -> 422/400
        parquet_abs.unlink()
        assert client.get(f"/api/v1/materializations/{mat_id}/preview").status_code == 404
        parquet_abs.write_bytes(orig_bytes)
        with session_scope(sf) as sess:
            sess.execute(
                text("UPDATE artifacts SET sha256_hex = :s, byte_size = :b WHERE id = :aid"),
                {"s": parquet_sha_before, "b": len(orig_bytes), "aid": mat["derived_artifact_id"]},
            )
            sess.execute(
                text(
                    "UPDATE connector_materializations "
                    "SET derived_sha256_hex = :s, derived_byte_size = :b WHERE id = :mid"
                ),
                {"s": parquet_sha_before, "b": len(orig_bytes), "mid": mat_id},
            )
            sess.execute(
                text("UPDATE artifacts SET relative_path = '../escape.parquet' WHERE id = :aid"),
                {"aid": mat["derived_artifact_id"]},
            )
        assert client.get(f"/api/v1/materializations/{mat_id}/preview").status_code in {400, 422}


def test_targeted_live_uvicorn_csv_xlsx_previews(tmp_path: Path) -> None:
    """Task 13 live HTTP Uvicorn TCP verification covering CSV, XLSX, provenance, and tamper."""
    cfg = _cfg(tmp_path, "live_232")
    port = _free_port()
    server = uvicorn.Server(
        uvicorn.Config(
            create_app(cfg, logger_stream=io.StringIO()),
            host="127.0.0.1",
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
    ) -> tuple[int, dict[str, Any], bytes, dict[str, str]]:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10.0)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            resp = conn.getresponse()
            raw = resp.read()
            return (
                int(resp.status),
                dict(json.loads(raw.decode("utf-8"))),
                raw,
                {k.lower(): v for k, v in resp.getheaders()},
            )
        finally:
            conn.close()

    try:
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and not server.started:
            time.sleep(0.05)
        assert server.started

        st_t, body_t, _, _ = _http(
            "GET",
            "/api/v1/security/mutation-token",
            headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
        )
        assert st_t == 200
        tok = str(body_t["token"])
        hdrs = {
            "Origin": "http://127.0.0.1:5173",
            "X-Lighthouse-Request": "1",
            "X-Lighthouse-Mutation-Token": tok,
        }

        # 1-7: Live CSV lifecycle
        csv_bytes = b"id,amt,txt\n001,10.50,first\n002,25.00,second\n003,30.00,third\n"
        st_i, ing_c, _, _ = _http(
            "POST",
            "/api/v1/datasets/ingest",
            headers={
                **hdrs,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": "live.csv",
                "Idempotency-Key": "live-csv-232",
            },
            body=csv_bytes,
        )
        assert st_i == 201
        st_m, mat_c, _, _ = _http(
            "POST",
            f"/api/v1/source-snapshots/{ing_c['snapshot_id']}/materialize",
            headers={**hdrs, "Content-Type": "application/json"},
            body=json.dumps(
                {"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","}
            ).encode("utf-8"),
        )
        assert st_m == 201
        mc_id = str(mat_c["materialization_id"])

        s1, p1, raw1, _ = _http(
            "GET",
            f"/api/v1/materializations/{mc_id}/preview?limit=2&offset=0",
            headers={"Origin": "http://127.0.0.1:5173"},
        )
        assert s1 == 200 and len(raw1) == p1["serialized_bytes"] <= 1_048_576
        assert p1["rows"][0]["values"] == ["001", "10.50", "first"]
        assert p1["rows"][0]["source_position"]["logical_record_number"] == 2
        s2, p2, _, _ = _http(
            "GET",
            f"/api/v1/materializations/{mc_id}/preview?limit=2&offset={p1['next_offset']}&columns=txt&columns=id",
            headers={"Origin": "http://127.0.0.1:5173"},
        )
        assert s2 == 200 and p2["rows"][0]["values"] == ["third", "003"]

        # 8-12: Live XLSX lifecycle (null vs empty, truncation, wire size)
        long_str = "z" * 2_200
        sheet = (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            "<sheetData>"
            '<row r="1">'
            '<c r="A1" t="inlineStr"><is><t>k</t></is></c>'
            '<c r="B1" t="inlineStr"><is><t>e</t></is></c>'
            '<c r="C1" t="inlineStr"><is><t>big</t></is></c>'
            "</row>"
            '<row r="2">'
            '<c r="A2" t="inlineStr"><is><t>009</t></is></c>'
            '<c r="B2" t="inlineStr"><is><t></t></is></c>'
            f'<c r="C2" t="inlineStr"><is><t>{long_str}</t></is></c>'
            "</row>"
            '<row r="3"><c r="A3" t="inlineStr"><is><t>010</t></is></c></row>'
            "</sheetData></worksheet>"
        )
        xlsx_bytes = _build_xlsx_bytes(sheet, sheet_name="LiveSheet")
        sx_i, ing_x, _, _ = _http(
            "POST",
            "/api/v1/datasets/ingest",
            headers={
                **hdrs,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": "live.xlsx",
                "Idempotency-Key": "live-xlsx-232",
            },
            body=xlsx_bytes,
        )
        assert sx_i == 201
        sx_m, mat_x, _, _ = _http(
            "POST",
            f"/api/v1/source-snapshots/{ing_x['snapshot_id']}/materialize",
            headers={**hdrs, "Content-Type": "application/json"},
            body=json.dumps({"source_format": "xlsx", "xlsx_sheet_name": "LiveSheet"}).encode(
                "utf-8"
            ),
        )
        assert sx_m == 201
        mx_id = str(mat_x["materialization_id"])
        sx_p, px, raw_x, _ = _http("GET", f"/api/v1/materializations/{mx_id}/preview")
        assert sx_p == 200 and len(raw_x) == px["serialized_bytes"] <= 1_048_576
        assert px["rows"][0]["source_position"]["worksheet_row_number"] == 2
        assert px["rows"][0]["values"][:2] == ["009", ""]
        assert px["rows"][1]["values"][:2] == ["010", None]
        assert px["truncated_cells"][0]["original_utf8_bytes"] == 2200

        # 13-16: Unauthorized origin, same-size canonical corruption, unchanged source SHA-256
        s_evil, _, _, hdrs_evil = _http(
            "GET",
            f"/api/v1/materializations/{mc_id}/preview",
            headers={"Origin": "https://evil.example"},
        )
        assert s_evil == 403 and "no-store" in hdrs_evil.get("cache-control", "").lower()

        src_files = list(
            (cfg.workspace_root / "snapshots" / str(ing_c["dataset_id"])).glob("*.csv")
        )
        assert hashlib.sha256(src_files[0].read_bytes()).hexdigest() == str(ing_c["sha256_hex"])

        can_files = list(
            (cfg.workspace_root / "outputs" / str(ing_c["dataset_id"]) / "canonical").glob(
                "*.parquet"
            )
        )
        raw_pq = can_files[0].read_bytes()
        can_files[0].write_bytes(raw_pq[:-1] + bytes([raw_pq[-1] ^ 0xFF]))
        s_cor, _, _, _ = _http("GET", f"/api/v1/materializations/{mc_id}/preview")
        assert s_cor == 422
    finally:
        server.should_exit = True
        thread.join(timeout=5)
        assert not list(cfg.layout.staging_dir.glob("prv_*"))
