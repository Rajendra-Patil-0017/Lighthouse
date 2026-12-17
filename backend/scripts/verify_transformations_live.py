"""Live Uvicorn HTTP verification for Part 3.3.4 transformations & regressions."""

from __future__ import annotations

import io
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path
from typing import Any


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


_NO_PROXY_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _http_json(
    method: str,
    url: str,
    *,
    headers: dict[str, str],
    body: bytes | dict[str, Any] | None = None,
) -> tuple[int, dict[str, Any]]:
    data: bytes | None
    req_headers = dict(headers)
    if isinstance(body, dict):
        data = json.dumps(body).encode("utf-8")
        req_headers["Content-Type"] = "application/json"
    else:
        data = body
    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    try:
        with _NO_PROXY_OPENER.open(req, timeout=30) as resp:
            return int(resp.status), json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return int(exc.code), json.loads(exc.read().decode("utf-8"))


def _minimal_xlsx() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "[Content_Types].xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="rels" '
            'ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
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
            'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/'
            'officeDocument" '
            'Target="xl/workbook.xml"/>'
            "</Relationships>",
        )
        zf.writestr(
            "xl/workbook.xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
            'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
            '<sheets><sheet name="LiveSheet" sheetId="1" r:id="rId1"/></sheets>'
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
        zf.writestr(
            "xl/worksheets/sheet1.xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>'
            '<row r="1">'
            '<c r="A1" t="inlineStr"><is><t>k</t></is></c>'
            '<c r="B1" t="inlineStr"><is><t>v</t></is></c></row>'
            '<row r="2">'
            '<c r="A2" t="inlineStr"><is><t>001</t></is></c>'
            '<c r="B2"><v>42</v></c></row>'
            "</sheetData></worksheet>",
        )
    return buf.getvalue()


def main() -> int:
    port = _find_free_port()
    base = f"http://127.0.0.1:{port}/api/v1"
    origin = "http://127.0.0.1:5173"
    with tempfile.TemporaryDirectory(prefix="lh_live_334_") as tmp:
        ws = Path(tmp) / "ws"
        env = dict(os.environ)
        backend_src = str(Path(__file__).resolve().parents[1] / "src")
        env["PYTHONPATH"] = backend_src + (
            os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""
        )
        env["LIGHTHOUSE_WORKSPACE"] = str(ws)
        env["LIGHTHOUSE_ENVIRONMENT"] = "local"
        env["LIGHTHOUSE_ALLOWED_HOSTS"] = json.dumps(["127.0.0.1", "localhost"])
        env["LIGHTHOUSE_TRUSTED_ORIGINS"] = json.dumps([origin])

        server_code = (
            "import os, json\n"
            "from pathlib import Path\n"
            "import uvicorn\n"
            "from lighthouse_engine.api import create_app\n"
            "from lighthouse_engine.config import AppConfig\n"
            "cfg = AppConfig.from_env(\n"
            "    workspace_override=Path(os.environ['LIGHTHOUSE_WORKSPACE']),\n"
            "    environment='local',\n"
            "    allowed_hosts=tuple(json.loads(os.environ['LIGHTHOUSE_ALLOWED_HOSTS'])),\n"
            "    trusted_origins=tuple(json.loads(os.environ['LIGHTHOUSE_TRUSTED_ORIGINS'])),\n"
            ")\n"
            "app = create_app(cfg, configure_app_logging=False)\n"
            f"uvicorn.run(app, host='127.0.0.1', port={port}, log_level='warning')\n"
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", server_code],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            read_h = {"Origin": origin, "X-Lighthouse-Request": "1"}
            last_err = ""
            for _ in range(80):
                if proc.poll() is not None:
                    err_out = (
                        proc.stderr.read().decode("utf-8", errors="replace") if proc.stderr else ""
                    )
                    raise RuntimeError(f"Live Uvicorn exited early ({proc.returncode}): {err_out}")
                try:
                    st, body = _http_json("GET", f"{base}/health/ready", headers=read_h)
                    if st == 200 and body.get("status") == "ready":
                        break
                    last_err = f"status={st} body={body}"
                except Exception as exc:  # noqa: BLE001
                    last_err = f"{type(exc).__name__}: {exc}"
                    time.sleep(0.15)
            else:
                raise RuntimeError(f"Live Uvicorn server failed to become ready ({last_err}).")

            st, tok_j = _http_json("GET", f"{base}/security/mutation-token", headers=read_h)
            assert st == 200
            mut_h = {**read_h, "X-Lighthouse-Mutation-Token": str(tok_j["token"])}

            # 1. Ingest & Materialize CSV
            csv_bytes = (
                b"id,amt,flag,dt\n"
                b" 1 ,10.50,yes,2026-01-01\n"
                b" 1 ,10.50,yes,2026-01-01\n"
                b" 2 ,N/A,no,2026-01-02\n"
            )
            st, ing_csv = _http_json(
                "POST",
                f"{base}/datasets/ingest",
                headers={
                    **mut_h,
                    "Content-Type": "application/octet-stream",
                    "X-Lighthouse-Filename": "live.csv",
                    "X-Lighthouse-Dataset-Name": "Live CSV",
                    "Idempotency-Key": "live-334-csv-ingest",
                },
                body=csv_bytes,
            )
            assert st in {200, 201}, ing_csv
            ds_csv = ing_csv["dataset_id"]
            st, mat_csv = _http_json(
                "POST",
                f"{base}/source-snapshots/{ing_csv['snapshot_id']}/materialize",
                headers=mut_h,
                body={"source_format": "csv", "has_header": True, "header_row_index": 1},
            )
            assert st == 201, mat_csv
            mat_id = mat_csv["materialization_id"]

            # Regression checks: preview, profile, quality assessment still pass
            st, prv = _http_json("GET", f"{base}/materializations/{mat_id}/preview", headers=read_h)
            assert st == 200 and prv["returned_rows"] == 3
            st, prof = _http_json(
                "POST", f"{base}/materializations/{mat_id}/profiles", headers=mut_h, body={}
            )
            assert st == 201, prof
            st, qa = _http_json(
                "POST",
                f"{base}/profiles/{prof['profile_id']}/assessments",
                headers=mut_h,
                body={"expectations": []},
            )
            assert st == 201, qa

            # 2. All 6 Transformation operations live HTTP roundtrip
            configs = [
                {
                    "operation": "rename_columns",
                    "parameters": {"renames": [{"source": "dt", "target": "tx_date"}]},
                },
                {"operation": "trim_whitespace", "parameters": {"columns": ["id"]}},
                {
                    "operation": "replace_values",
                    "parameters": {
                        "column": "amt",
                        "replacements": [{"from": "N/A", "to": "0.00"}],
                    },
                },
                {
                    "operation": "normalize_missing_values",
                    "parameters": {"column": "amt", "exact_markers": ["N/A"]},
                },
                {
                    "operation": "cast_column",
                    "parameters": {
                        "column": "flag",
                        "target_type": "Boolean",
                        "true_tokens": ["yes"],
                        "false_tokens": ["no"],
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
            exec_ids: list[str] = []
            for cfg_obj in configs:
                st_p, plan_j = _http_json(
                    "POST",
                    f"{base}/materializations/{mat_id}/transformations/plan",
                    headers=mut_h,
                    body={"configuration": cfg_obj},
                )
                assert st_p == 200, plan_j
                st_a, auth_j = _http_json(
                    "POST",
                    f"{base}/materializations/{mat_id}/transformations/authorize",
                    headers=mut_h,
                    body={"configuration": cfg_obj, "explicit_confirmation": True},
                )
                assert st_a == 200, auth_j
                st_e, ex_j = _http_json(
                    "POST",
                    f"{base}/materializations/{mat_id}/transformations/execute",
                    headers=mut_h,
                    body={
                        "configuration": cfg_obj,
                        "confirmation_token": auth_j["confirmation_token"],
                        "explicit_confirmation": True,
                    },
                )
                assert st_e == 201 and ex_j["status"] == "succeeded", ex_j
                exec_ids.append(ex_j["execution_id"])

            # Verify detail, history, lineage, & XLSX transformation
            st_d, det = _http_json("GET", f"{base}/transformations/{exec_ids[-1]}", headers=read_h)
            assert st_d == 200 and det["integrity_verified"] is True
            st_h, hist = _http_json(
                "GET", f"{base}/materializations/{mat_id}/transformations", headers=read_h
            )
            assert st_h == 200 and len(hist["items"]) == 6
            st_l, lin = _http_json(
                "GET", f"{base}/transformations/{exec_ids[-1]}/lineage", headers=read_h
            )
            assert st_l == 200 and lin["removed_row_count"] == 1

            st_x, ing_x = _http_json(
                "POST",
                f"{base}/datasets/ingest",
                headers={
                    **mut_h,
                    "Content-Type": "application/octet-stream",
                    "X-Lighthouse-Filename": "live.xlsx",
                    "X-Lighthouse-Dataset-Name": "Live XLSX",
                    "Idempotency-Key": "live-334-xlsx-ingest",
                },
                body=_minimal_xlsx(),
            )
            assert st_x == 201
            st_mx, mat_x = _http_json(
                "POST",
                f"{base}/source-snapshots/{ing_x['snapshot_id']}/materialize",
                headers=mut_h,
                body={"source_format": "xlsx", "xlsx_sheet_name": "LiveSheet"},
            )
            assert st_mx == 201
            st_xa, ax = _http_json(
                "POST",
                f"{base}/materializations/{mat_x['materialization_id']}/transformations/authorize",
                headers=mut_h,
                body={
                    "configuration": {
                        "operation": "cast_column",
                        "parameters": {"column": "v", "target_type": "Int64"},
                    },
                    "explicit_confirmation": True,
                },
            )
            assert st_xa == 200
            st_xe, ex_x = _http_json(
                "POST",
                f"{base}/materializations/{mat_x['materialization_id']}/transformations/execute",
                headers=mut_h,
                body={
                    "configuration": {
                        "operation": "cast_column",
                        "parameters": {"column": "v", "target_type": "Int64"},
                    },
                    "confirmation_token": ax["confirmation_token"],
                    "explicit_confirmation": True,
                },
            )
            assert st_xe == 201 and ex_x["status"] == "succeeded"

            # Deletion cleanup of Live CSV
            st_dp, del_p = _http_json(
                "GET", f"{base}/datasets/{ds_csv}/deletion-plan", headers=read_h
            )
            assert st_dp == 200 and del_p["impact"]["transformation_execution_count"] == 6
            st_da, del_a = _http_json(
                "POST",
                f"{base}/datasets/{ds_csv}/deletion-authorization",
                headers=mut_h,
                body={
                    "expected_plan_fingerprint": del_p["plan_fingerprint"],
                    "explicit_confirmation": True,
                },
            )
            assert st_da == 200
            st_de, del_e = _http_json(
                "POST",
                f"{base}/datasets/{ds_csv}/deletion-execution",
                headers=mut_h,
                body={
                    "expected_plan_fingerprint": del_p["plan_fingerprint"],
                    "confirmation_token": del_a["confirmation_token"],
                    "explicit_confirmation": True,
                },
            )
            assert st_de == 200 and del_e["status"] == "completed"
            print(
                "LIVE_334_VERIFICATION_OK: 6 CSV ops, 1 XLSX op, regression checks, "
                "and dataset deletion succeeded."
            )
            return 0
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()


if __name__ == "__main__":
    raise SystemExit(main())
