"""Part 0.4 Parquet storage, XML formula audit, and SQLite metadata experiments."""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
import time
import xml.etree.ElementTree as ET
import zipfile
from decimal import Decimal
from pathlib import Path
from typing import Any

import polars as pl
import xlsxwriter

from scripts.generate_benchmark_fixtures import write_excel_formula_audit_fixtures

NS_MAIN = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"


def inspect_xlsx_sheet_cells(
    xlsx_path: Path, sheet_xml_path: str = "xl/worksheets/sheet1.xml"
) -> list[dict[str, Any]]:
    """Inspect cell XML elements (<f>, <v>, t attribute) inside an .xlsx archive."""
    with zipfile.ZipFile(xlsx_path, "r") as zf:
        root = ET.fromstring(zf.read(sheet_xml_path))
    cells: list[dict[str, Any]] = []
    for cell in root.findall(f".//{NS_MAIN}c"):
        f_el = cell.find(f"{NS_MAIN}f")
        v_el = cell.find(f"{NS_MAIN}v")
        is_el = cell.find(f"{NS_MAIN}is/{NS_MAIN}t")
        cells.append(
            {
                "ref": cell.attrib.get("r"),
                "type_attr": cell.attrib.get("t"),
                "formula": f_el.text if f_el is not None else None,
                "cached_v": v_el.text if v_el is not None else None,
                "inline_t": is_el.text if is_el is not None else None,
            }
        )
    return cells


def run_part03_xml_audit(scratch_dir: Path) -> dict[str, Any]:
    """Verify Task 3B/3D XML structure for Excel formulas and formula-safe string exports."""
    fixtures = write_excel_formula_audit_fixtures(scratch_dir)
    default_cells = inspect_xlsx_sheet_cells(fixtures["formula_writer_default"])
    uncached_cells = inspect_xlsx_sheet_cells(fixtures["formula_truly_uncached"])

    default_df = pl.read_excel(fixtures["formula_writer_default"], sheet_name="Summary")
    uncached_df = pl.read_excel(fixtures["formula_truly_uncached"], sheet_name="Summary")

    # Task 3D: Verify XML for Polars write_excel vs XlsxWriter default vs strings_to_formulas=False
    formula_like = ["=1+1", "+SUM(A1:A2)", "-100.25", "@cmd"]
    p_polars = scratch_dir / "probe_polars.xlsx"
    pl.DataFrame({"val": formula_like}).write_excel(p_polars, worksheet="Probe")
    polars_xml_cells = inspect_xlsx_sheet_cells(p_polars)

    p_xw_safe = scratch_dir / "probe_xw_safe.xlsx"
    wb_safe = xlsxwriter.Workbook(str(p_xw_safe), {"strings_to_formulas": False})
    ws_safe = wb_safe.add_worksheet("Probe")
    ws_safe.write_string(0, 0, "val")
    for idx, val in enumerate(formula_like, start=1):
        ws_safe.write_string(idx, 0, val)
    wb_safe.close()
    safe_xml_cells = inspect_xlsx_sheet_cells(p_xw_safe)

    return {
        "writer_default_xml_cells": [c for c in default_cells if c["ref"] in {"C2", "D2"}],
        "writer_default_read": default_df.to_dicts(),
        "truly_uncached_xml_cells": [c for c in uncached_cells if c["ref"] in {"C2", "D2"}],
        "truly_uncached_read": uncached_df.to_dicts(),
        "polars_write_excel_has_formula_elements": any(
            c["formula"] is not None for c in polars_xml_cells
        ),
        "xlsxwriter_safe_has_formula_elements": any(
            c["formula"] is not None for c in safe_xml_cells
        ),
    }


def _typed_benchmark_frame(csv_path: Path) -> pl.DataFrame:
    """Read clean benchmark CSV and cast to typed logical schema."""
    raw = pl.read_csv(csv_path, infer_schema=False, empty_string_is_null=False)
    return raw.with_columns(
        pl.col("donation_date").str.to_date("%Y-%m-%d", strict=True),
        pl.col("amount").cast(pl.Decimal(18, 2), strict=True),
    )


def run_exp_03e_csv_vs_parquet(csv_path: Path, scratch_dir: Path) -> dict[str, Any]:
    """EXP-03E: Compare CSV and Parquet (uncompressed, zstd, snappy) size and I/O."""
    scratch_dir.mkdir(parents=True, exist_ok=True)
    typed_df = _typed_benchmark_frame(csv_path)
    csv_bytes = csv_path.stat().st_size

    t_csv0 = time.perf_counter()
    csv_full = pl.read_csv(csv_path, infer_schema=False, empty_string_is_null=False)
    t_csv_full = time.perf_counter() - t_csv0

    t_csv_sel0 = time.perf_counter()
    csv_sel = pl.read_csv(csv_path, columns=["donation_id", "amount"], infer_schema=False)
    t_csv_sel = time.perf_counter() - t_csv_sel0

    t_csv_filt0 = time.perf_counter()
    csv_filt = (
        pl.scan_csv(csv_path, infer_schema=False).filter(pl.col("region") == "South").collect()
    )
    t_csv_filt = time.perf_counter() - t_csv_filt0

    formats: list[dict[str, Any]] = [
        {
            "format": "csv",
            "compression": "none",
            "rows": csv_full.height,
            "columns": csv_full.width,
            "file_bytes": csv_bytes,
            "compression_ratio_vs_csv": 1.0,
            "write_seconds": None,
            "read_full_seconds": round(t_csv_full, 5),
            "read_selected_seconds": round(t_csv_sel, 5),
            "read_filtered_seconds": round(t_csv_filt, 5),
            "selected_shape": list(csv_sel.shape),
            "filtered_rows": csv_filt.height,
            "logical_roundtrip_ok": True,
        }
    ]

    for codec in ("uncompressed", "zstd", "snappy"):
        pq_path = scratch_dir / f"bench_{codec}.parquet"
        tw0 = time.perf_counter()
        typed_df.write_parquet(pq_path, compression=codec)
        t_write = time.perf_counter() - tw0

        pq_bytes = pq_path.stat().st_size

        tr0 = time.perf_counter()
        pq_full = pl.read_parquet(pq_path)
        t_read_full = time.perf_counter() - tr0

        ts0 = time.perf_counter()
        pq_sel = pl.read_parquet(pq_path, columns=["donation_id", "amount"])
        t_read_sel = time.perf_counter() - ts0

        tf0 = time.perf_counter()
        pq_filt = pl.scan_parquet(pq_path).filter(pl.col("region") == "South").collect()
        t_read_filt = time.perf_counter() - tf0

        formats.append(
            {
                "format": "parquet",
                "compression": codec,
                "rows": pq_full.height,
                "columns": pq_full.width,
                "file_bytes": pq_bytes,
                "compression_ratio_vs_csv": round(csv_bytes / pq_bytes, 3),
                "write_seconds": round(t_write, 5),
                "read_full_seconds": round(t_read_full, 5),
                "read_selected_seconds": round(t_read_sel, 5),
                "read_filtered_seconds": round(t_read_filt, 5),
                "selected_shape": list(pq_sel.shape),
                "filtered_rows": pq_filt.height,
                "logical_roundtrip_ok": pq_full.equals(typed_df),
                "schema": {k: str(v) for k, v in pq_full.schema.items()},
            }
        )

    return {"row_count": typed_df.height, "formats": formats}


def run_exp_03f_parquet_roundtrip_and_probes(scratch_dir: Path) -> dict[str, Any]:
    """EXP-03F: Verify logical type fidelity and failure probes on Parquet."""
    scratch_dir.mkdir(parents=True, exist_ok=True)
    expected_df = pl.DataFrame(
        {
            "donation_id": pl.Series(["000001", "000002", "000003"], dtype=pl.String),
            "donor_name": pl.Series(["Meera — मीरा", "José Álvarez", "EmptyNote"], dtype=pl.String),
            "donation_date": pl.Series(
                [dt.date(2026, 1, 5), dt.date(2026, 1, 6), dt.date(2026, 1, 7)], dtype=pl.Date
            ),
            "amount": pl.Series(
                [Decimal("2500.50"), Decimal("0.10"), Decimal("-100.25")],
                dtype=pl.Decimal(18, 2),
            ),
            "sequence_no": pl.Series([1, 2, 3], dtype=pl.Int64),
            "verified": pl.Series([True, False, None], dtype=pl.Boolean),
            "notes": pl.Series(["", None, "Approved"], dtype=pl.String),
        }
    )

    pq_path = scratch_dir / "integrity.parquet"
    expected_df.write_parquet(pq_path, compression="zstd")
    reimported = pl.read_parquet(pq_path)

    # Corrupt/missing probes
    missing_pq = scratch_dir / "missing.parquet"
    empty_pq = scratch_dir / "empty.parquet"
    empty_pq.write_bytes(b"")
    fake_pq = scratch_dir / "fake.parquet"
    fake_pq.write_text("not-parquet-content", encoding="utf-8")
    truncated_pq = scratch_dir / "truncated.parquet"
    truncated_pq.write_bytes(pq_path.read_bytes()[:64])

    probes: list[dict[str, Any]] = []
    for label, path in (
        ("missing_parquet", missing_pq),
        ("empty_parquet", empty_pq),
        ("non_parquet_as_parquet", fake_pq),
        ("truncated_parquet", truncated_pq),
    ):
        try:
            pl.read_parquet(path)
            probes.append({"scenario": label, "failed": False})
        except Exception as exc:  # noqa: BLE001
            probes.append(
                {
                    "scenario": label,
                    "failed": True,
                    "error_type": type(exc).__name__,
                    "error": str(exc),
                }
            )

    return {
        "schema_matches": expected_df.schema == reimported.schema,
        "logical_values_equal": expected_df.equals(reimported),
        "exact_decimal_sum_matches": reimported["amount"].sum() == Decimal("2400.35"),
        "notes_distinguishes_empty_and_null": reimported["notes"].to_list()
        == ["", None, "Approved"],
        "original_schema": {k: str(v) for k, v in expected_df.schema.items()},
        "reimported_schema": {k: str(v) for k, v in reimported.schema.items()},
        "failure_probes": probes,
    }


def _open_sqlite(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def run_exp_03g_sqlite_metadata(scratch_dir: Path) -> dict[str, Any]:
    """EXP-03G: Test file-backed SQLite metadata schema, FK/PK constraints, and WAL."""
    scratch_dir.mkdir(parents=True, exist_ok=True)
    db_path = scratch_dir / "lab_metadata.sqlite"
    schema_sql = """
    CREATE TABLE datasets (
        dataset_id TEXT PRIMARY KEY,
        slug TEXT NOT NULL UNIQUE,
        created_at TEXT NOT NULL
    );
    CREATE TABLE dataset_versions (
        version_id TEXT PRIMARY KEY,
        dataset_id TEXT NOT NULL REFERENCES datasets(dataset_id),
        row_count INTEGER NOT NULL,
        sha256 TEXT NOT NULL
    );
    CREATE TABLE pipeline_versions (
        pipeline_version_id TEXT PRIMARY KEY,
        config_json TEXT NOT NULL
    );
    CREATE TABLE executions (
        run_id TEXT PRIMARY KEY,
        version_id TEXT NOT NULL REFERENCES dataset_versions(version_id),
        pipeline_version_id TEXT NOT NULL REFERENCES pipeline_versions(pipeline_version_id),
        status TEXT NOT NULL
    );
    CREATE TABLE output_artifacts (
        artifact_id TEXT PRIMARY KEY,
        run_id TEXT NOT NULL REFERENCES executions(run_id),
        relative_path TEXT NOT NULL,
        checksum TEXT NOT NULL
    );
    CREATE INDEX idx_executions_status ON executions(status);
    """

    conn = _open_sqlite(db_path)
    try:
        fk_enabled = conn.execute("PRAGMA foreign_keys").fetchone()[0]
        wal_mode = conn.execute("PRAGMA journal_mode = WAL").fetchone()[0]
        conn.executescript(schema_sql)

        cfg = {"steps": ["trim", "cast_decimal"], "scale": 2}
        conn.execute(
            "INSERT INTO datasets VALUES (?, ?, ?)",
            ("ds_01", "ngo-donations-synth", "2026-01-05T00:00:00Z"),
        )
        conn.execute(
            "INSERT INTO dataset_versions VALUES (?, ?, ?, ?)",
            ("ver_01", "ds_01", 100, "a" * 64),
        )
        conn.execute(
            "INSERT INTO pipeline_versions VALUES (?, ?)",
            ("pipe_v1", json.dumps(cfg)),
        )
        conn.execute(
            "INSERT INTO executions VALUES (?, ?, ?, ?)",
            ("run_01", "ver_01", "pipe_v1", "COMPLETED"),
        )
        conn.execute(
            "INSERT INTO output_artifacts VALUES (?, ?, ?, ?)",
            ("art_01", "run_01", "outputs/run_01.parquet", "b" * 64),
        )
        conn.commit()

        # Verify rollback
        conn.execute(
            "INSERT INTO datasets VALUES (?, ?, ?)",
            ("ds_rollback", "rollback-slug", "2026-01-06T00:00:00Z"),
        )
        conn.rollback()
        rollback_absent = (
            conn.execute(
                "SELECT COUNT(*) FROM datasets WHERE dataset_id = ?", ("ds_rollback",)
            ).fetchone()[0]
            == 0
        )

        # Verify PK uniqueness failure
        pk_failed = False
        try:
            conn.execute(
                "INSERT INTO datasets VALUES (?, ?, ?)",
                ("ds_01", "dup-pk", "2026-01-06T00:00:00Z"),
            )
        except sqlite3.IntegrityError:
            pk_failed = True
            conn.rollback()

        # Verify FK failure
        fk_failed = False
        try:
            conn.execute(
                "INSERT INTO executions VALUES (?, ?, ?, ?)",
                ("run_bad", "missing_ver", "pipe_v1", "FAILED"),
            )
        except sqlite3.IntegrityError:
            fk_failed = True
            conn.rollback()
    finally:
        conn.close()

    # Reopen and verify persistence + indexed lookup + JSON round trip
    conn2 = _open_sqlite(db_path)
    try:
        persisted_runs = conn2.execute(
            "SELECT run_id, status FROM executions WHERE status = ?", ("COMPLETED",)
        ).fetchall()
        raw_cfg = conn2.execute(
            "SELECT config_json FROM pipeline_versions WHERE pipeline_version_id = ?",
            ("pipe_v1",),
        ).fetchone()[0]
        artifact_count = conn2.execute("SELECT COUNT(*) FROM output_artifacts").fetchone()[0]
    finally:
        conn2.close()

    return {
        "foreign_keys_pragma": fk_enabled,
        "journal_mode": wal_mode,
        "rollback_verified": rollback_absent,
        "primary_key_enforced": pk_failed,
        "foreign_key_enforced": fk_failed,
        "persisted_completed_runs": persisted_runs,
        "json_config_roundtrip_ok": json.loads(raw_cfg) == cfg,
        "artifact_count_after_reopen": artifact_count,
    }
