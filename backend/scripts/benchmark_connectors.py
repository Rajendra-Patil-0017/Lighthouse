"""Reproducible sequential adaptive Part 2.2 CSV & XLSX connector benchmark."""

from __future__ import annotations

import ctypes
import json
import sys
import tempfile
import time
import zipfile
from ctypes import wintypes
from pathlib import Path

from lighthouse_engine.config import ConnectorResourcePolicy, IngestionPolicy
from lighthouse_engine.domain.connectors import ConnectorConfig
from lighthouse_engine.infrastructure.connectors import (
    discover_xlsx_workbook,
    run_isolated_connector_worker,
)


def _host_ram() -> tuple[int | None, float | None, float | None]:
    if sys.platform != "win32":
        return None, None, None

    class _MEMORYSTATUSEX(ctypes.Structure):
        _fields_ = [
            ("dwLength", wintypes.DWORD),
            ("dwMemoryLoad", wintypes.DWORD),
            ("ullTotalPhys", ctypes.c_uint64),
            ("ullAvailPhys", ctypes.c_uint64),
            ("ullTotalPageFile", ctypes.c_uint64),
            ("ullAvailPageFile", ctypes.c_uint64),
            ("ullTotalVirtual", ctypes.c_uint64),
            ("ullAvailVirtual", ctypes.c_uint64),
            ("ullAvailExtendedVirtual", ctypes.c_uint64),
        ]

    st = _MEMORYSTATUSEX()
    st.dwLength = ctypes.sizeof(st)
    ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(st))
    return (
        int(st.dwMemoryLoad),
        round(st.ullTotalPhys / (1024**3), 2),
        round(st.ullAvailPhys / (1024**3), 2),
    )


def _parent_rss_mib() -> float | None:
    if sys.platform != "win32":
        return None

    class _PMC(ctypes.Structure):
        _fields_ = [
            ("cb", wintypes.DWORD),
            ("PageFaultCount", wintypes.DWORD),
            ("PeakWorkingSetSize", ctypes.c_size_t),
            ("WorkingSetSize", ctypes.c_size_t),
            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
            ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
            ("PagefileUsage", ctypes.c_size_t),
            ("PeakPagefileUsage", ctypes.c_size_t),
        ]

    k32 = ctypes.windll.kernel32
    psapi = ctypes.windll.psapi
    k32.GetCurrentProcess.restype = wintypes.HANDLE
    psapi.GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.POINTER(_PMC), wintypes.DWORD]
    psapi.GetProcessMemoryInfo.restype = wintypes.BOOL
    c = _PMC()
    c.cb = ctypes.sizeof(c)
    psapi.GetProcessMemoryInfo(k32.GetCurrentProcess(), ctypes.byref(c), c.cb)
    return round(c.WorkingSetSize / (1024**2), 2)


def _write_csv(path: Path, rows: int) -> None:
    with path.open("w", encoding="utf-8", newline="\n") as fh:
        fh.write("row_id,account_code,amount_str,region,status,notes\n")
        for i in range(1, rows + 1):
            fh.write(f"{i:06d},00{(i % 9000) + 1000},{(i * 1.25):.4f},R{i % 7},OK,note_{i}\n")


def _write_xlsx(path: Path, rows: int) -> None:
    lines = [
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>'
        '<row r="1">'
        '<c r="A1" t="inlineStr"><is><t>row_id</t></is></c>'
        '<c r="B1" t="inlineStr"><is><t>account_code</t></is></c>'
        '<c r="C1" t="inlineStr"><is><t>amount_str</t></is></c>'
        '<c r="D1" t="inlineStr"><is><t>region</t></is></c>'
        '<c r="E1" t="inlineStr"><is><t>status</t></is></c>'
        '<c r="F1" t="inlineStr"><is><t>notes</t></is></c>'
        "</row>"
    ]
    for i in range(1, rows + 1):
        r = i + 1
        lines.append(
            f'<row r="{r}">'
            f'<c r="A{r}" t="inlineStr"><is><t>{i:06d}</t></is></c>'
            f'<c r="B{r}" t="inlineStr"><is><t>00{(i % 9000) + 1000}</t></is></c>'
            f'<c r="C{r}"><v>{(i * 1.25):.4f}</v></c>'
            f'<c r="D{r}" t="inlineStr"><is><t>R{i % 7}</t></is></c>'
            f'<c r="E{r}" t="inlineStr"><is><t>OK</t></is></c>'
            f'<c r="F{r}" t="inlineStr"><is><t>note_{i}</t></is></c>'
            "</row>"
        )
    lines.append("</sheetData></worksheet>")
    sheet_xml = "".join(lines).encode("utf-8")

    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "_rels/.rels",
            b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            b'<Relationship Id="rId1" '
            b'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/'
            b'officeDocument" Target="xl/workbook.xml"/></Relationships>',
        )
        zf.writestr(
            "xl/workbook.xml",
            b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            b'<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
            b'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
            b'<sheets><sheet name="Data" sheetId="1" state="visible" r:id="rId1"/></sheets>'
            b"</workbook>",
        )
        zf.writestr(
            "xl/_rels/workbook.xml.rels",
            b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            b'<Relationship Id="rId1" '
            b'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" '
            b'Target="worksheets/sheet1.xml"/></Relationships>',
        )
        zf.writestr(
            "[Content_Types].xml",
            b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            b'<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            b'<Default Extension="rels" '
            b'ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            b'<Default Extension="xml" ContentType="application/xml"/>'
            b'<Override PartName="/xl/workbook.xml" ContentType='
            b'"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
            b'<Override PartName="/xl/worksheets/sheet1.xml" ContentType='
            b'"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            b"</Types>",
        )
        zf.writestr("xl/worksheets/sheet1.xml", sheet_xml)


def main() -> None:
    """Run sequential synthetic 100->10,000 connector benchmarks in isolated temp staging."""
    ing_policy = IngestionPolicy()
    conn_policy = ConnectorResourcePolicy(batch_rows=2500, polars_max_threads=2)
    results: list[dict[str, object]] = []
    tiers = [100, 1000, 5000, 10000]

    with tempfile.TemporaryDirectory(prefix="lh_bench_") as tmp:
        root = Path(tmp)
        for fmt in ("csv", "xlsx"):
            for rows in tiers:
                mem_load, total_gib, avail_gib = _host_ram()
                st = root / f"{fmt}_{rows}"
                st.mkdir(parents=True, exist_ok=True)
                src = root / f"bench_{rows}.{fmt}"
                if fmt == "csv":
                    _write_csv(src, rows)
                    cfg = ConnectorConfig(
                        source_format="csv", csv_delimiter_mode="explicit", csv_delimiter=","
                    )
                    disc_ms = None
                else:
                    _write_xlsx(src, rows)
                    t0 = time.monotonic()
                    _ = discover_xlsx_workbook(
                        src, ingestion_policy=ing_policy, connector_policy=conn_policy
                    )
                    disc_ms = round((time.monotonic() - t0) * 1000.0, 2)
                    cfg = ConnectorConfig(source_format="xlsx", xlsx_sheet_name="Data")

                out_pq = st / "out.parquet"
                out = run_isolated_connector_worker(
                    input_path=src,
                    staging_dir=st,
                    target_parquet_path=out_pq,
                    connector_config=cfg,
                    ingestion_policy=ing_policy,
                    connector_policy=conn_policy,
                )
                results.append(
                    {
                        "format": fmt,
                        "rows": out.row_count,
                        "cols": out.column_count,
                        "input_bytes": src.stat().st_size,
                        "parquet_bytes": out.parquet_bytes,
                        "discover_ms": disc_ms,
                        "worker_duration_ms": out.duration_ms,
                        "worker_peak_rss_mib": (
                            round(out.sampled_peak_rss_bytes / (1024**2), 2)
                            if out.sampled_peak_rss_bytes is not None
                            else None
                        ),
                        "parent_rss_mib": _parent_rss_mib(),
                        "host_mem_load_pct": mem_load,
                        "host_avail_gib": avail_gib,
                        "host_total_gib": total_gib,
                    }
                )
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
