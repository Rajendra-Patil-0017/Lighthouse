"""Part 0.3 CSV & Excel data ingestion feasibility experiments (EXP-02A..EXP-02H)."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import platform
import subprocess
import sys
import tempfile
import time
from decimal import Decimal
from pathlib import Path
from typing import Any

import fastexcel
import polars as pl
import psutil
import xlsxwriter

from scripts.generate_ingestion_fixtures import (
    CLEAN_ROWS,
    FINANCIAL_TEST_VALUES,
    SEED,
    generate_all_fixtures,
)

LAB_ROOT = Path(__file__).resolve().parents[1]
PROVISIONAL_DECIMAL_PRECISION = 18
PROVISIONAL_DECIMAL_SCALE = 2
GIB = 1024**3


def sha256_file(path: Path) -> str:
    """Return the SHA-256 hex digest of a file without modifying it."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def memory_snapshot() -> dict[str, Any]:
    """Capture current system memory metrics via psutil."""
    vm = psutil.virtual_memory()
    return {
        "total_bytes": vm.total,
        "available_bytes": vm.available,
        "available_gib": round(vm.available / GIB, 3),
        "percent_used": vm.percent,
    }


def _safe_run(fn: Any) -> dict[str, Any]:
    try:
        return {"ok": True, "result": fn()}
    except Exception as exc:  # noqa: BLE001
        return {
            "ok": False,
            "error_type": type(exc).__name__,
            "error": str(exc),
        }


def run_exp_02a_valid_csv(fixtures_dir: Path) -> dict[str, Any]:
    """EXP-02A: Compare inferred, raw-string, eager, and lazy CSV ingestion."""
    clean_csv = fixtures_dir / "clean_donations.csv"
    leading_csv = fixtures_dir / "leading_zero_min.csv"

    inferred_df = pl.read_csv(clean_csv)
    raw_df = pl.read_csv(clean_csv, infer_schema=False, empty_string_is_null=False)
    lazy_df = pl.scan_csv(clean_csv, infer_schema=False, empty_string_is_null=False).collect()

    lz_inferred = pl.read_csv(leading_csv)
    lz_explicit = pl.read_csv(leading_csv, schema_overrides={"donation_id": pl.String})

    return {
        "clean_inferred_shape": list(inferred_df.shape),
        "clean_inferred_schema": {k: str(v) for k, v in inferred_df.schema.items()},
        "clean_inferred_donation_ids": inferred_df["donation_id"].to_list(),
        "clean_raw_schema": {k: str(v) for k, v in raw_df.schema.items()},
        "clean_raw_donation_ids": raw_df["donation_id"].to_list(),
        "clean_raw_matches_expected": raw_df.to_dicts() == CLEAN_ROWS,
        "lazy_matches_eager": lazy_df.equals(raw_df),
        "leading_zero_inferred_ids": lz_inferred["donation_id"].to_list(),
        "leading_zero_inferred_dtype": str(lz_inferred.schema["donation_id"]),
        "leading_zero_explicit_ids": lz_explicit["donation_id"].to_list(),
        "leading_zero_explicit_dtype": str(lz_explicit.schema["donation_id"]),
    }


def run_exp_02b_csv_edge_cases(fixtures_dir: Path) -> list[dict[str, Any]]:
    """EXP-02B: Evaluate the 16 CSV edge cases and classify default vs explicit behavior."""
    cases: list[tuple[str, str, dict[str, Any], str]] = [
        ("1. UTF-8 clean", "clean_donations.csv", {"infer_schema": False}, "SUPPORTED"),
        ("2. UTF-8 with BOM", "utf8_bom.csv", {"infer_schema": False}, "SUPPORTED"),
        ("3. Unicode multilingual", "utf8_unicode.csv", {"infer_schema": False}, "SUPPORTED"),
        ("4. Quoted delimiters", "quoted_and_newlines.csv", {"infer_schema": False}, "SUPPORTED"),
        (
            "5. Embedded newlines in quotes",
            "quoted_and_newlines.csv",
            {"infer_schema": False},
            "SUPPORTED",
        ),
        ("6. Empty file (0 bytes)", "empty_file.csv", {"infer_schema": False}, "SUPPORTED"),
        ("7. Header-only file", "header_only.csv", {"infer_schema": False}, "SUPPORTED"),
        (
            "8. Missing header name",
            "missing_header_name.csv",
            {"infer_schema": False},
            "UNSAFE DEFAULT",
        ),
        (
            "9. Duplicate header names",
            "duplicate_headers.csv",
            {"infer_schema": False},
            "UNSAFE DEFAULT",
        ),
        (
            "10. Inconsistent row lengths (default)",
            "inconsistent_row_lengths.csv",
            {"infer_schema": False},
            "SUPPORTED",
        ),
        (
            "10b. Inconsistent row lengths (truncate_ragged_lines)",
            "inconsistent_row_lengths.csv",
            {"infer_schema": False, "truncate_ragged_lines": True},
            "UNSAFE DEFAULT",
        ),
        (
            "11. Malformed quoted fields",
            "malformed_quotes.csv",
            {"infer_schema": False},
            "UNSAFE DEFAULT",
        ),
        (
            "12. Invalid UTF-8 encoding",
            "invalid_encoding.csv",
            {"infer_schema": False, "encoding": "utf8"},
            "SUPPORTED",
        ),
        (
            "13. Mixed-type column (inferred vs raw)",
            "mixed_types.csv",
            {"infer_schema": False},
            "REQUIRES EXPLICIT CONFIGURATION",
        ),
        (
            "14. Missing vs empty strings (empty_string_is_null=False)",
            "missing_vs_empty.csv",
            {"infer_schema": False, "empty_string_is_null": False},
            "REQUIRES EXPLICIT CONFIGURATION",
        ),
        (
            "15. Extra trailing delimiters",
            "extra_delimiters.csv",
            {"infer_schema": False},
            "SUPPORTED",
        ),
        (
            "16. Semicolon delimiter (explicit separator)",
            "semicolon_delimited.csv",
            {"infer_schema": False, "separator": ";"},
            "REQUIRES EXPLICIT CONFIGURATION",
        ),
    ]

    results: list[dict[str, Any]] = []
    for label, filename, kwargs, classification in cases:
        path = fixtures_dir / filename
        outcome = _safe_run(lambda p=path, kw=kwargs: pl.read_csv(p, **kw))
        entry: dict[str, Any] = {
            "case": label,
            "fixture": filename,
            "reader_config": kwargs,
            "classification": classification,
            "parsed": outcome["ok"],
        }
        if outcome["ok"]:
            df: pl.DataFrame = outcome["result"]
            entry["row_count"] = df.height
            entry["schema"] = {k: str(v) for k, v in df.schema.items()}
            entry["sample_rows"] = df.head(3).to_dicts()
        else:
            entry["error_type"] = outcome["error_type"]
            entry["error"] = outcome["error"]
        results.append(entry)
    return results


def run_exp_02c_excel_ingestion(fixtures_dir: Path) -> dict[str, Any]:
    """EXP-02C: Evaluate fastexcel-backed Polars Excel ingestion."""
    multi_path = fixtures_dir / "donations_multisheet.xlsx"
    reader = fastexcel.read_excel(multi_path)
    sheet_names = reader.sheet_names

    donations_inferred = pl.read_excel(multi_path, sheet_name="Donations")
    donations_str_id = pl.read_excel(
        multi_path,
        sheet_name="Donations",
        schema_overrides={"donation_id_text": pl.String, "amount_text": pl.String},
    )
    summary_df = pl.read_excel(multi_path, sheet_name="Summary")
    dup_df = pl.read_excel(multi_path, sheet_name="DupHeaders")
    mixed_df = pl.read_excel(multi_path, sheet_name="MixedAndMerged")

    missing_sheet = _safe_run(lambda: pl.read_excel(multi_path, sheet_name="NonExistent"))
    empty_sheet = _safe_run(lambda: pl.read_excel(multi_path, sheet_name="EmptySheet"))
    header_only = _safe_run(lambda: pl.read_excel(multi_path, sheet_name="HeaderOnly"))

    return {
        "sheet_names": sheet_names,
        "donations_inferred_schema": {k: str(v) for k, v in donations_inferred.schema.items()},
        "donations_inferred_rows": donations_inferred.to_dicts(),
        "donations_str_override_ids": donations_str_id["donation_id_text"].to_list(),
        "numeric_formatted_ids_extracted": donations_inferred["donation_id_num_fmt"].to_list(),
        "summary_formula_rows": summary_df.to_dicts(),
        "summary_formula_schema": {k: str(v) for k, v in summary_df.schema.items()},
        "duplicate_headers_columns": dup_df.columns,
        "mixed_and_merged_rows": mixed_df.to_dicts(),
        "mixed_and_merged_schema": {k: str(v) for k, v in mixed_df.schema.items()},
        "missing_sheet_outcome": missing_sheet,
        "empty_sheet_outcome": {
            "ok": empty_sheet["ok"],
            "error_type": empty_sheet.get("error_type"),
            "error": empty_sheet.get("error"),
        },
        "header_only_outcome": {
            "ok": header_only["ok"],
            "shape": list(header_only["result"].shape) if header_only["ok"] else None,
            "columns": header_only["result"].columns if header_only["ok"] else None,
            "error_type": header_only.get("error_type"),
        },
    }


def run_exp_02d_schema_inference(fixtures_dir: Path) -> dict[str, Any]:
    """EXP-02D: Compare automatic schema inference vs raw-string ingestion."""
    clean_csv = fixtures_dir / "clean_donations.csv"
    mixed_csv = fixtures_dir / "mixed_types.csv"

    inferred_clean = pl.read_csv(clean_csv, try_parse_dates=False)
    inferred_dates = pl.read_csv(clean_csv, try_parse_dates=True)
    raw_clean = pl.read_csv(clean_csv, infer_schema=False)
    inferred_mixed = pl.read_csv(mixed_csv)

    return {
        "clean_inferred_no_dates": {k: str(v) for k, v in inferred_clean.schema.items()},
        "clean_inferred_with_dates": {k: str(v) for k, v in inferred_dates.schema.items()},
        "clean_raw_strings": {k: str(v) for k, v in raw_clean.schema.items()},
        "mixed_inferred": {k: str(v) for k, v in inferred_mixed.schema.items()},
        "clean_inferred_id_loss": inferred_clean["donation_id"].to_list(),
        "clean_raw_id_preserved": raw_clean["donation_id"].to_list(),
    }


def run_exp_02e_financial_precision(fixtures_dir: Path) -> dict[str, Any]:
    """EXP-02E: Evaluate Decimal precision across Python Decimal, CSV, and Excel."""
    fin_csv = fixtures_dir / "financial_valid.csv"
    bad_csv = fixtures_dir / "financial_invalid.csv"
    fin_xlsx = fixtures_dir / "financial_precision.xlsx"

    py_decimals = [Decimal(v) for v in FINANCIAL_TEST_VALUES]
    expected_sum_all = sum(py_decimals)
    expected_sum_2dp = sum(Decimal(v) for v in FINANCIAL_TEST_VALUES if v != "12.345")

    csv_raw = pl.read_csv(fin_csv, infer_schema=False)
    csv_strict_cast = csv_raw.select(
        pl.col("label"),
        pl.col("amount")
        .cast(pl.Decimal(PROVISIONAL_DECIMAL_PRECISION, PROVISIONAL_DECIMAL_SCALE), strict=False)
        .alias("dec_non_strict"),
    )
    csv_2dp = csv_raw.filter(pl.col("amount") != "12.345").with_columns(
        pl.col("amount")
        .cast(pl.Decimal(PROVISIONAL_DECIMAL_PRECISION, PROVISIONAL_DECIMAL_SCALE), strict=True)
        .alias("dec_2dp")
    )
    csv_to_decimal_full = csv_raw.select(
        pl.col("label"),
        pl.col("amount").str.to_decimal(scale=3).alias("dec_scale3"),
    )
    csv_2dp_sum = csv_2dp["dec_2dp"].sum()
    csv_scale3_sum = csv_to_decimal_full["dec_scale3"].sum()

    # Check strict cast failure when scale exceeds 2 (12.345 -> Decimal(18, 2))
    scale_exceeded_strict = _safe_run(
        lambda: csv_raw.select(
            pl.col("amount").cast(
                pl.Decimal(PROVISIONAL_DECIMAL_PRECISION, PROVISIONAL_DECIMAL_SCALE),
                strict=True,
            )
        )
    )
    overflow_strict = _safe_run(
        lambda: pl.DataFrame({"amount": ["9" * 25 + ".00"]}).select(
            pl.col("amount").cast(pl.Decimal(18, 2), strict=True)
        )
    )

    bad_raw = pl.read_csv(bad_csv, infer_schema=False)
    invalid_results: list[dict[str, Any]] = []
    for row in bad_raw.to_dicts():
        val = row["amount"]
        strict_res = _safe_run(
            lambda v=val: pl.DataFrame({"amount": [v]}).select(
                pl.col("amount").cast(pl.Decimal(18, 2), strict=True)
            )
        )
        non_strict = (
            pl.DataFrame({"amount": [val]})
            .select(pl.col("amount").cast(pl.Decimal(18, 2), strict=False))
            .item(0, 0)
        )
        invalid_results.append(
            {
                "input": val,
                "strict_cast_ok": strict_res["ok"],
                "strict_error_type": strict_res.get("error_type"),
                "non_strict_result": None if non_strict is None else str(non_strict),
            }
        )

    # Excel text vs numeric cells
    xlsx_df = pl.read_excel(
        fin_xlsx,
        schema_overrides={"amount_text": pl.String, "amount_num": pl.Float64},
    )
    xlsx_text_dec = xlsx_df.filter(pl.col("amount_text") != "12.345").select(
        pl.col("amount_text").cast(pl.Decimal(18, 2), strict=True)
    )
    xlsx_num_float_repr = [repr(x) for x in xlsx_df["amount_num"].to_list()]
    xlsx_num_via_decimal = [
        str(x)
        for x in xlsx_df.select(pl.col("amount_num").cast(pl.Decimal(18, 2), strict=True))[
            "amount_num"
        ].to_list()
    ]

    return {
        "provisional_precision": PROVISIONAL_DECIMAL_PRECISION,
        "provisional_scale": PROVISIONAL_DECIMAL_SCALE,
        "python_expected_sum_2dp": str(expected_sum_2dp),
        "python_expected_sum_all": str(expected_sum_all),
        "polars_csv_2dp_sum": str(csv_2dp_sum),
        "polars_csv_2dp_matches_python": csv_2dp_sum == expected_sum_2dp,
        "polars_csv_scale3_sum": str(csv_scale3_sum),
        "polars_csv_scale3_matches_python": csv_scale3_sum == expected_sum_all,
        "excess_scale_12_345_non_strict_value": str(
            csv_strict_cast.filter(pl.col("label") == "row_10")["dec_non_strict"].item(0)
        ),
        "excess_scale_12_345_strict_outcome": scale_exceeded_strict,
        "overflow_strict_outcome": overflow_strict,
        "invalid_financial_values": invalid_results,
        "excel_text_2dp_sum": str(xlsx_text_dec["amount_text"].sum()),
        "excel_numeric_float_reprs": xlsx_num_float_repr,
        "excel_numeric_cast_to_dec18_2": xlsx_num_via_decimal,
    }


def run_exp_02f_malformed_inputs(fixtures_dir: Path) -> list[dict[str, Any]]:
    """EXP-02F: Verify failure reporting on malformed and unsupported files."""
    probes: list[tuple[str, Any]] = [
        ("empty_csv", lambda: pl.read_csv(fixtures_dir / "empty_file.csv", infer_schema=False)),
        (
            "malformed_quotes_csv",
            lambda: pl.read_csv(fixtures_dir / "malformed_quotes.csv", infer_schema=False),
        ),
        (
            "invalid_encoding_csv",
            lambda: pl.read_csv(
                fixtures_dir / "invalid_encoding.csv", infer_schema=False, encoding="utf8"
            ),
        ),
        ("empty_xlsx", lambda: pl.read_excel(fixtures_dir / "empty_workbook.xlsx")),
        ("non_excel_as_xlsx", lambda: pl.read_excel(fixtures_dir / "not_an_excel.xlsx")),
        ("truncated_xlsx", lambda: pl.read_excel(fixtures_dir / "truncated.xlsx")),
        ("missing_file_csv", lambda: pl.read_csv(fixtures_dir / "does_not_exist.csv")),
        ("missing_file_xlsx", lambda: pl.read_excel(fixtures_dir / "does_not_exist.xlsx")),
        ("unsupported_ext_xlsx_reader", lambda: pl.read_excel(fixtures_dir / "unsupported.txt")),
        (
            "missing_worksheet",
            lambda: pl.read_excel(
                fixtures_dir / "donations_multisheet.xlsx", sheet_name="MissingTab"
            ),
        ),
    ]

    outcomes: list[dict[str, Any]] = []
    for name, fn in probes:
        res = _safe_run(fn)
        row: dict[str, Any] = {"scenario": name, "succeeded": res["ok"]}
        if res["ok"]:
            df: pl.DataFrame = res["result"]
            row["shape"] = list(df.shape)
            row["rows"] = df.head(3).to_dicts()
        else:
            row["error_type"] = res["error_type"]
            row["error"] = res["error"]
        outcomes.append(row)
    return outcomes


def _measure_child_ingestion(fmt: str, path: Path, rows_expected: int) -> dict[str, Any]:
    """Run one isolated ingestion in a fresh child process and sample peak RSS."""
    if fmt == "csv":
        code = (
            "import polars as pl; "
            f"df = pl.read_csv(r'{path}', infer_schema=False); "
            f"assert df.height == {rows_expected}"
        )
    else:
        code = (
            "import polars as pl; "
            f"df = pl.read_excel(r'{path}', sheet_name='Donations', infer_schema_length=0); "
            f"assert df.height == {rows_expected}"
        )

    mem_before = memory_snapshot()
    t0 = time.perf_counter()
    proc = subprocess.Popen(  # noqa: S603
        [sys.executable, "-c", code],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    ps_proc = psutil.Process(proc.pid)
    start_rss = None
    peak_rss = 0
    end_rss = None
    samples = 0

    while proc.poll() is None:
        try:
            procs = [ps_proc, *ps_proc.children(recursive=True)]
            rss = 0
            for p in procs:
                try:
                    rss += p.memory_info().rss
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
            if rss > 0:
                if start_rss is None:
                    start_rss = rss
                peak_rss = max(peak_rss, rss)
                end_rss = rss
                samples += 1
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            break
        time.sleep(0.005)

    stdout, stderr = proc.communicate(timeout=30)
    elapsed = time.perf_counter() - t0
    mem_after = memory_snapshot()

    return {
        "format": fmt,
        "rows": rows_expected,
        "columns": 9,
        "file_bytes": path.stat().st_size,
        "reader_config": (
            {"infer_schema": False}
            if fmt == "csv"
            else {"sheet_name": "Donations", "engine": "calamine", "infer_schema_length": 0}
        ),
        "exit_code": proc.returncode,
        "elapsed_seconds": round(elapsed, 4),
        "start_rss_mib": round(start_rss / (1024**2), 2) if start_rss else None,
        "end_rss_mib": round(end_rss / (1024**2), 2) if end_rss else None,
        "observed_peak_rss_mib": round(peak_rss / (1024**2), 2) if peak_rss else None,
        "rss_samples": samples,
        "sampling_interval_ms": 5,
        "system_avail_before_gib": mem_before["available_gib"],
        "system_avail_after_gib": mem_after["available_gib"],
        "stderr": stderr.decode("utf-8", errors="replace").strip(),
    }


def run_exp_02g_resource_measurements(fixtures_dir: Path) -> dict[str, Any]:
    """EXP-02G: Small-scale sequential child-process resource measurements."""
    gate_mem = memory_snapshot()
    measurements: list[dict[str, Any]] = []
    workloads: list[tuple[str, int]] = [
        ("csv", 100),
        ("xlsx", 100),
        ("csv", 1000),
        ("xlsx", 1000),
    ]

    for fmt, count in workloads:
        ext = "csv" if fmt == "csv" else "xlsx"
        measurements.append(
            _measure_child_ingestion(fmt, fixtures_dir / f"scale_{count}.{ext}", count)
        )

    scale_10k_check = memory_snapshot()
    if scale_10k_check["available_gib"] >= 1.5:
        generate_all_fixtures(fixtures_dir, scale_counts=[10000])
        measurements.append(
            _measure_child_ingestion("csv", fixtures_dir / "scale_10000.csv", 10000)
        )
        scale_10k_status = "EXECUTED"
    else:
        scale_10k_status = (
            f"SKIPPED_BY_GATE (available RAM {scale_10k_check['available_gib']} GiB < 1.5 GiB)"
        )

    return {
        "initial_gate_memory": gate_mem,
        "scale_10k_csv_status": scale_10k_status,
        "repetitions": 1,
        "methodology": (
            "Fresh sequential Python child processes timed with time.perf_counter(); "
            "process-tree RSS (venv launcher + Python interpreter child) sampled from parent "
            "via psutil.Process.children(recursive=True) every 5 ms. "
            "Short-lived spikes shorter than 5 ms may be missed."
        ),
        "measurements": measurements,
    }


def run_exp_02h_round_trips(fixtures_dir: Path, scratch_dir: Path) -> dict[str, Any]:
    """EXP-02H: Evaluate CSV/Excel round-trip correctness and formula safety."""
    clean_csv = fixtures_dir / "clean_donations.csv"
    src_df = pl.read_csv(clean_csv, infer_schema=False, empty_string_is_null=False)

    # CSV round trip
    rt_csv = scratch_dir / "roundtrip.csv"
    src_df.write_csv(rt_csv)
    rt_csv_df = pl.read_csv(rt_csv, infer_schema=False, empty_string_is_null=False)

    # Excel round trip with typed date + text ID + decimal-like string
    typed_df = pl.DataFrame(
        {
            "donation_id": ["000001", "000002"],
            "donor_name": ["Meera — मीरा", "José Álvarez"],
            "donation_date": [dt.date(2026, 1, 5), dt.date(2026, 1, 6)],
            "amount_text": ["2500.50", "0.10"],
            "notes": ["Line", None],
        }
    )
    rt_xlsx = scratch_dir / "roundtrip.xlsx"
    typed_df.write_excel(rt_xlsx, worksheet="Export")
    rt_xlsx_df = pl.read_excel(
        rt_xlsx,
        sheet_name="Export",
        schema_overrides={"donation_id": pl.String, "amount_text": pl.String},
    )

    # Formula safety probe: strings starting with =, +, -, @
    formula_like = ["=1+1", "+SUM(A1:A2)", "-100.25", "@cmd"]
    probe_df = pl.DataFrame({"val": formula_like})

    polars_xlsx = scratch_dir / "formula_probe_polars.xlsx"
    probe_df.write_excel(polars_xlsx, worksheet="Probe")
    polars_probe_back = pl.read_excel(polars_xlsx, sheet_name="Probe")

    safe_xlsx = scratch_dir / "formula_probe_safe_xlsxwriter.xlsx"
    wb = xlsxwriter.Workbook(str(safe_xlsx), {"strings_to_formulas": False})
    ws = wb.add_worksheet("Probe")
    ws.write_string(0, 0, "val")
    for idx, text in enumerate(formula_like, start=1):
        ws.write_string(idx, 0, text)
    wb.close()
    safe_probe_back = pl.read_excel(safe_xlsx, sheet_name="Probe")

    return {
        "csv_roundtrip_logical_equal": rt_csv_df.equals(src_df),
        "csv_roundtrip_byte_equal": rt_csv.read_bytes() == clean_csv.read_bytes(),
        "excel_roundtrip_shape": list(rt_xlsx_df.shape),
        "excel_roundtrip_schema": {k: str(v) for k, v in rt_xlsx_df.schema.items()},
        "excel_roundtrip_rows": [
            {k: (v.isoformat() if isinstance(v, dt.date) else v) for k, v in row.items()}
            for row in rt_xlsx_df.to_dicts()
        ],
        "excel_roundtrip_logical_equal": rt_xlsx_df.equals(typed_df),
        "formula_probe_input": formula_like,
        "formula_probe_polars_write_excel": polars_probe_back["val"].to_list(),
        "formula_probe_xlsxwriter_strings_to_formulas_false": safe_probe_back["val"].to_list(),
    }


def run_all_experiments(
    fixtures_dir: Path | None = None,
    results_path: Path | None = None,
) -> dict[str, Any]:
    """Execute EXP-02A..EXP-02H, verify source checksums, and save JSON report."""
    f_dir = fixtures_dir or (LAB_ROOT / "datasets" / "generated")
    r_path = results_path or (LAB_ROOT / "results" / "exp-02-ingestion.json")

    generated = generate_all_fixtures(f_dir, scale_counts=[100, 1000])
    tracked_inputs = [
        f_dir / "clean_donations.csv",
        f_dir / "donations_multisheet.xlsx",
        f_dir / "financial_precision.xlsx",
    ]
    hashes_before = {p.name: sha256_file(p) for p in tracked_inputs}

    with tempfile.TemporaryDirectory(prefix="lh_exp02h_") as tmp_dir:
        scratch = Path(tmp_dir)
        exp_results = {
            "EXP-02A": run_exp_02a_valid_csv(f_dir),
            "EXP-02B": run_exp_02b_csv_edge_cases(f_dir),
            "EXP-02C": run_exp_02c_excel_ingestion(f_dir),
            "EXP-02D": run_exp_02d_schema_inference(f_dir),
            "EXP-02E": run_exp_02e_financial_precision(f_dir),
            "EXP-02F": run_exp_02f_malformed_inputs(f_dir),
            "EXP-02G": run_exp_02g_resource_measurements(f_dir),
            "EXP-02H": run_exp_02h_round_trips(f_dir, scratch),
        }

    hashes_after = {p.name: sha256_file(p) for p in tracked_inputs}
    checksums_unchanged = hashes_before == hashes_after

    report: dict[str, Any] = {
        "experiment_id": "EXP-02-INGESTION",
        "timestamp_utc": dt.datetime.now(dt.UTC).isoformat(),
        "environment": {
            "os": f"{platform.system()} {platform.release()}",
            "machine": platform.machine(),
            "python_version": platform.python_version(),
            "cpu_logical": psutil.cpu_count(logical=True),
            "seed": SEED,
        },
        "dependencies": {
            "polars": pl.__version__,
            "fastexcel": fastexcel.__version__,
            "xlsxwriter": xlsxwriter.__version__,
            "psutil": psutil.__version__,
        },
        "fixture_count": len(generated),
        "source_checksums_before": hashes_before,
        "source_checksums_after": hashes_after,
        "source_checksums_unchanged": checksums_unchanged,
        "experiments": exp_results,
        "measurement_limitations": [
            "Single-host Windows 11 7.69 GiB RAM observation; cross-platform behavior untested.",
            "Child-process RSS sampled every 5 ms; sub-5 ms allocation peaks may not be captured.",
            "Excel numeric cells store IEEE-754 float64 internally; "
            "exact text precision requires text cells.",
        ],
        "overall_suitability": (
            "CONDITIONAL — Polars + fastexcel + XlsxWriter suitable for continued Phase 0.4 "
            "validation only with explicit raw-string ingestion, strict decimal casting, and "
            "non-silent malformed-input guards."
        ),
    }

    r_path.parent.mkdir(parents=True, exist_ok=True)
    r_path.write_text(
        json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
            default=lambda o: o.isoformat() if isinstance(o, (dt.date, dt.datetime)) else str(o),
        ),
        encoding="utf-8",
    )
    return report


if __name__ == "__main__":
    output = run_all_experiments()
    print(
        f"Completed {output['experiment_id']}; "
        f"checksums_unchanged={output['source_checksums_unchanged']}"
    )
