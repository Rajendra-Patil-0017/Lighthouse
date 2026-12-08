"""Part 0.4 adaptive child-process benchmark runner and report generator."""

from __future__ import annotations

import datetime as dt
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import fastexcel
import polars as pl
import psutil
import xlsxwriter

from experiments.ingestion import memory_snapshot, sha256_file
from experiments.processing import (
    run_exp_03b_eager_vs_lazy,
    run_exp_03c_transformations,
    run_exp_03d_decimal_experiments,
)
from experiments.storage import (
    run_exp_03e_csv_vs_parquet,
    run_exp_03f_parquet_roundtrip_and_probes,
    run_exp_03g_sqlite_metadata,
    run_part03_xml_audit,
)
from scripts.generate_benchmark_fixtures import generate_benchmark_suite

LAB_ROOT = Path(__file__).resolve().parents[1]
CHILD_TIMEOUT_SECONDS = 30
REPETITIONS = 3
POLARS_BENCH_THREADS = 2


def _child_workload_script(csv_path: Path, mode: str, threads: int) -> str:
    """Return isolated child script separating startup/import from read/transform time."""
    return (
        "import json, os, time; "
        f"os.environ['POLARS_MAX_THREADS'] = '{threads}'; "
        "t0 = time.perf_counter(); "
        "import polars as pl; "
        "t_import = time.perf_counter() - t0; "
        "t1 = time.perf_counter(); "
        f"path = r'{csv_path}'; "
        f"mode = '{mode}'; "
        "cols = ['donation_id', 'donor_name', 'donation_date', 'amount', 'region', 'notes']; "
        + (
            "df = pl.read_csv(path, columns=cols, infer_schema=False, empty_string_is_null=False); "
            "t_read = time.perf_counter() - t1; "
            "t2 = time.perf_counter(); "
            "res = (df.with_columns(["
            "pl.col('donor_name').str.strip_chars(),"
            "pl.col('amount').cast(pl.Decimal(18, 2), strict=True).alias('amount_dec'),"
            "pl.col('donation_date').str.to_date('%Y-%m-%d', strict=True),"
            "(pl.col('notes') == '').alias('notes_empty'),"
            "]).filter(pl.col('amount_dec') > 0)"
            ".unique(subset=['donation_id', 'amount_dec'], maintain_order=False)"
            ".group_by('region').agg([pl.len().alias('n'), "
            "pl.col('amount_dec').sum().alias('sum')]).sort('region')); "
            "t_exec = time.perf_counter() - t2; "
            if mode == "eager"
            else (
                "lf = (pl.scan_csv(path, infer_schema=False, empty_string_is_null=False)"
                ".select(cols)"
                ".with_columns(["
                "pl.col('donor_name').str.strip_chars(),"
                "pl.col('amount').cast(pl.Decimal(18, 2), strict=True).alias('amount_dec'),"
                "pl.col('donation_date').str.to_date('%Y-%m-%d', strict=True),"
                "(pl.col('notes') == '').alias('notes_empty'),"
                "]).filter(pl.col('amount_dec') > 0)"
                ".unique(subset=['donation_id', 'amount_dec'], maintain_order=False)"
                ".group_by('region').agg([pl.len().alias('n'), "
                "pl.col('amount_dec').sum().alias('sum')]).sort('region')); "
                "t_read = time.perf_counter() - t1; "
                "t2 = time.perf_counter(); "
                + (
                    "res = lf.collect(engine='streaming'); "
                    if mode == "streaming"
                    else "res = lf.collect(); "
                )
                + "t_exec = time.perf_counter() - t2; "
            )
        )
        + "print(json.dumps({'import_s': round(t_import, 5), 'read_s': round(t_read, 5), "
        "'exec_s': round(t_exec, 5), 'out_rows': res.height}))"
    )


def _run_child_benchmark(csv_path: Path, row_count: int, mode: str) -> dict[str, Any]:
    """Run one workload repetition in a fresh child process with 5 ms RSS sampling."""
    script = _child_workload_script(csv_path, mode=mode, threads=POLARS_BENCH_THREADS)
    mem_before = memory_snapshot()
    t0 = time.perf_counter()
    proc = subprocess.Popen(  # noqa: S603
        [sys.executable, "-c", script],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env={**os.environ, "POLARS_MAX_THREADS": str(POLARS_BENCH_THREADS)},
    )
    ps_proc = psutil.Process(proc.pid)
    peak_rss = 0
    samples = 0

    while proc.poll() is None:
        if time.perf_counter() - t0 > CHILD_TIMEOUT_SECONDS:
            proc.kill()
            return {
                "rows": row_count,
                "mode": mode,
                "ok": False,
                "error": f"timeout_exceeded_{CHILD_TIMEOUT_SECONDS}s",
            }
        try:
            procs = [ps_proc, *ps_proc.children(recursive=True)]
            rss = 0
            for p in procs:
                try:
                    rss += p.memory_info().rss
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
            if rss > 0:
                peak_rss = max(peak_rss, rss)
                samples += 1
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            break
        time.sleep(0.005)

    stdout, stderr = proc.communicate(timeout=5)
    total_elapsed = time.perf_counter() - t0
    mem_after = memory_snapshot()

    if proc.returncode != 0:
        return {
            "rows": row_count,
            "mode": mode,
            "ok": False,
            "exit_code": proc.returncode,
            "error": stderr.decode("utf-8", errors="replace").strip(),
        }

    timings = json.loads(stdout.decode("utf-8").strip())
    return {
        "rows": row_count,
        "mode": mode,
        "ok": True,
        "end_to_end_seconds": round(total_elapsed, 4),
        "import_seconds": timings["import_s"],
        "read_seconds": timings["read_s"],
        "transform_seconds": timings["exec_s"],
        "output_rows": timings["out_rows"],
        "observed_peak_tree_rss_mib": round(peak_rss / (1024**2), 2),
        "rss_samples": samples,
        "avail_ram_before_gib": mem_before["available_gib"],
        "avail_ram_after_gib": mem_after["available_gib"],
    }


def _summarize_repetitions(reps: list[dict[str, Any]]) -> dict[str, Any]:
    ok_reps = [r for r in reps if r.get("ok")]
    if not ok_reps:
        return {"ok": False, "repetitions": reps}
    return {
        "ok": True,
        "rows": ok_reps[0]["rows"],
        "mode": ok_reps[0]["mode"],
        "repetition_count": len(ok_reps),
        "median_end_to_end_seconds": round(
            statistics.median(r["end_to_end_seconds"] for r in ok_reps), 4
        ),
        "median_transform_seconds": round(
            statistics.median(r["transform_seconds"] for r in ok_reps), 5
        ),
        "median_peak_tree_rss_mib": round(
            statistics.median(r["observed_peak_tree_rss_mib"] for r in ok_reps), 2
        ),
        "raw_repetitions": reps,
    }


def run_exp_03h_adaptive_benchmarks(bench_dir: Path) -> dict[str, Any]:
    """EXP-03H: Progressive adaptive benchmarks (10, 100, 1,000, adaptive 10k/100k)."""
    summaries: list[dict[str, Any]] = []
    attempted_sizes = [10, 100, 1000]

    for count in attempted_sizes:
        csv_path = bench_dir / f"bench_clean_{count}.csv"
        for mode in ("eager", "lazy", "streaming"):
            reps = [_run_child_benchmark(csv_path, count, mode) for _ in range(REPETITIONS)]
            summaries.append(_summarize_repetitions(reps))

    # Adaptive headroom check before attempting 10,000 rows:
    # Previous 1,000-row run succeeded stably with < 100 MiB peak RSS; check current RAM > 0.20 GiB
    # and no prior failures before safely generating and running 10,000 rows.
    pre_10k_mem = memory_snapshot()
    prior_ok = all(s["ok"] for s in summaries)
    last_1k_rss = max(
        (s["median_peak_tree_rss_mib"] for s in summaries if s.get("rows") == 1000 and s["ok"]),
        default=999.0,
    )
    deferred: dict[str, str] = {
        "1000000": "DEFERRED_BY_POLICY (future performance milestone; requires separate auth)"
    }

    if prior_ok and pre_10k_mem["available_gib"] >= 0.20 and last_1k_rss < 150.0:
        attempted_sizes.append(10000)
        info_10k = generate_benchmark_suite(bench_dir, row_counts=[10000])
        csv_10k = Path(info_10k["clean"]["10000"]["path"])
        for mode in ("eager", "lazy", "streaming"):
            reps = [_run_child_benchmark(csv_10k, 10000, mode) for _ in range(REPETITIONS)]
            summaries.append(_summarize_repetitions(reps))

        # Check headroom after 10k before optional 100,000 rows
        pre_100k_mem = memory_snapshot()
        ok_10k = all(s["ok"] for s in summaries if s.get("rows") == 10000)
        rss_10k = max(
            (
                s["median_peak_tree_rss_mib"]
                for s in summaries
                if s.get("rows") == 10000 and s["ok"]
            ),
            default=999.0,
        )
        if ok_10k and pre_100k_mem["available_gib"] >= 0.50 and rss_10k < 250.0:
            attempted_sizes.append(100000)
            info_100k = generate_benchmark_suite(bench_dir, row_counts=[100000])
            csv_100k = Path(info_100k["clean"]["100000"]["path"])
            for mode in ("eager", "lazy", "streaming"):
                reps = [_run_child_benchmark(csv_100k, 100000, mode) for _ in range(REPETITIONS)]
                summaries.append(_summarize_repetitions(reps))
        else:
            deferred["100000"] = (
                "DEFERRED_BY_ADAPTIVE_POLICY "
                f"(available RAM {pre_100k_mem['available_gib']} GiB, 10k RSS {rss_10k} MiB)"
            )
    else:
        deferred["10000"] = (
            "DEFERRED_BY_ADAPTIVE_POLICY "
            f"(available RAM {pre_10k_mem['available_gib']} GiB, prior_ok={prior_ok})"
        )
        deferred["100000"] = "DEFERRED_BY_ADAPTIVE_POLICY (10k not cleared)"

    max_success = max(
        (s["rows"] for s in summaries if s["ok"]),
        default=0,
    )
    return {
        "polars_max_threads": POLARS_BENCH_THREADS,
        "sampling_interval_ms": 5,
        "child_timeout_seconds": CHILD_TIMEOUT_SECONDS,
        "attempted_sizes": attempted_sizes,
        "max_successful_rows": max_success,
        "deferred_workloads": deferred,
        "summaries": summaries,
    }


def run_all_part04_experiments(
    bench_dir: Path | None = None,
    results_path: Path | None = None,
) -> dict[str, Any]:
    """Execute Part 0.3 XML audit and EXP-03A..EXP-03H, writing machine-readable JSON."""
    b_dir = bench_dir or (LAB_ROOT / "datasets" / "generated" / "benchmarks")
    r_path = results_path or (LAB_ROOT / "results" / "exp-03-processing-storage.json")

    start_mem = memory_snapshot()
    disk_free = shutil.disk_usage(LAB_ROOT).free

    # EXP-03A
    dataset_meta = generate_benchmark_suite(b_dir, row_counts=[10, 100, 1000])
    clean_1k = b_dir / "bench_clean_1000.csv"
    dirty_csv = b_dir / "bench_dirty_transform.csv"
    hashes_before = {
        "bench_clean_1000.csv": sha256_file(clean_1k),
        "bench_dirty_transform.csv": sha256_file(dirty_csv),
    }

    with tempfile.TemporaryDirectory(prefix="lh_part04_") as tmp_dir:
        scratch = Path(tmp_dir)
        xml_audit = run_part03_xml_audit(scratch / "xml_audit")
        exp_03b = run_exp_03b_eager_vs_lazy(clean_1k)
        exp_03c = run_exp_03c_transformations(dirty_csv)
        exp_03d = run_exp_03d_decimal_experiments()
        exp_03e = run_exp_03e_csv_vs_parquet(clean_1k, scratch / "storage")
        exp_03f = run_exp_03f_parquet_roundtrip_and_probes(scratch / "pq_roundtrip")
        exp_03g = run_exp_03g_sqlite_metadata(scratch / "sqlite")

    exp_03h = run_exp_03h_adaptive_benchmarks(b_dir)

    hashes_after = {
        "bench_clean_1000.csv": sha256_file(clean_1k),
        "bench_dirty_transform.csv": sha256_file(dirty_csv),
    }

    end_mem = memory_snapshot()

    # Strip absolute path strings from dataset_meta before serializing
    sanitized_meta = {
        "clean": {
            k: {mk: mv for mk, mv in v.items() if mk != "path"}
            for k, v in dataset_meta["clean"].items()
        },
        "dirty": {k: v for k, v in dataset_meta["dirty"].items() if k != "path"},
    }

    report: dict[str, Any] = {
        "experiment_id": "EXP-03-PROCESSING-STORAGE",
        "timestamp_utc": dt.datetime.now(dt.UTC).isoformat(),
        "environment": {
            "os": f"{platform.system()} {platform.release()}",
            "machine": platform.machine(),
            "python_version": platform.python_version(),
            "cpu_logical": psutil.cpu_count(logical=True),
            "disk_free_bytes": disk_free,
            "start_memory": start_mem,
            "end_memory": end_mem,
        },
        "dependencies": {
            "polars": pl.__version__,
            "fastexcel": fastexcel.__version__,
            "xlsxwriter": xlsxwriter.__version__,
            "psutil": psutil.__version__,
        },
        "source_checksums_unchanged": hashes_before == hashes_after,
        "part03_xml_audit": xml_audit,
        "experiments": {
            "EXP-03A": sanitized_meta,
            "EXP-03B": exp_03b,
            "EXP-03C": exp_03c,
            "EXP-03D": exp_03d,
            "EXP-03E": exp_03e,
            "EXP-03F": exp_03f,
            "EXP-03G": exp_03g,
            "EXP-03H": exp_03h,
        },
        "measurement_limitations": [
            "Summed process-tree RSS can double-count shared DLL pages across parent/child.",
            "5 ms polling interval may miss transient allocation spikes shorter than 5 ms.",
            "Single-host Windows 11 observations; cross-platform Linux/macOS behavior untested.",
        ],
        "technology_recommendations": {
            "polars": "CONDITIONAL — preferred engine with pre-cast decimal scale validation",
            "parquet": "RECOMMENDED FOR PRODUCTION DESIGN — lossless internal storage + zstd",
            "sqlite": (
                "RECOMMENDED FOR PRODUCTION DESIGN — metadata/audit store "
                "(Part 0.5 crash tests pending)"
            ),
            "duckdb": "NOT NEEDED — no capability or performance gap identified in Phase 0.4",
        },
    }

    r_path.parent.mkdir(parents=True, exist_ok=True)
    r_path.write_text(
        json.dumps(report, indent=2, ensure_ascii=False, default=str),
        encoding="utf-8",
    )
    return report


if __name__ == "__main__":
    out = run_all_part04_experiments()
    exp_h = out["experiments"]["EXP-03H"]
    print(
        f"Completed {out['experiment_id']}; "
        f"checksums_unchanged={out['source_checksums_unchanged']}; "
        f"max_rows={exp_h['max_successful_rows']}; "
        f"deferred={exp_h['deferred_workloads']}"
    )
