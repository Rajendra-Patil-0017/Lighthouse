"""Part 0.5 reliability experiment runner (EXP-04A..EXP-04H) and JSON reporter."""

from __future__ import annotations

import datetime as dt
import json
import platform
import subprocess
import sys
import tempfile
from fractions import Fraction
from pathlib import Path
from typing import Any

import fastexcel
import polars as pl
import psutil
import xlsxwriter

from experiments.ingestion import memory_snapshot
from experiments.publication import (
    FAILURE_BOUNDARIES,
    InjectedCrashError,
    PublicationIntegrityError,
    UnsafePathError,
    delete_dataset_artifacts,
    get_accessible_latest_output,
    init_publication_schema,
    open_reliability_db,
    publish_dataframe_run,
    reconcile_publication_state,
    run_isolated_worker,
)
from experiments.reliability import (
    ApprovalError,
    ApprovalRecord,
    ExecutionLifecycle,
    ExecutionState,
    InvalidTransitionError,
    detect_schema_drift,
    evaluate_donations_contract,
    parse_raw_csv_headers,
    run_financial_boundary_probe,
)

LAB_ROOT = Path(__file__).resolve().parents[1]


def _exp_04a_lifecycle() -> dict[str, Any]:
    happy = ExecutionLifecycle("run_happy")
    happy.transition(ExecutionState.RUNNING, "start")
    happy.validated = True
    happy.transition(ExecutionState.PUBLISHING, "validated")
    happy.transition(ExecutionState.SUCCEEDED, "committed")

    approval_flow = ExecutionLifecycle("run_approval")
    approval_flow.transition(ExecutionState.RUNNING, "start")
    approval_flow.transition(ExecutionState.AWAITING_APPROVAL, "rename_candidate")
    approval_flow.transition(ExecutionState.REVALIDATING, "approved")
    approval_flow.transition(ExecutionState.RUNNING, "revalidated")
    approval_flow.validated = True
    approval_flow.transition(ExecutionState.PUBLISHING, "validated")
    approval_flow.transition(ExecutionState.SUCCEEDED, "committed")

    # Reject terminal restart & cancel during PUBLISHING & publish without validation
    blocked: list[str] = []
    for label, fn in (
        ("restart_terminal", lambda: happy.transition(ExecutionState.RUNNING, "retry")),
        (
            "cancel_during_publishing",
            lambda: _attempt_cancel_during_publish(),
        ),
        (
            "publish_without_validation",
            lambda: _attempt_unvalidated_publish(),
        ),
        (
            "duplicate_transition",
            lambda: _attempt_duplicate_transition(),
        ),
    ):
        try:
            fn()
        except InvalidTransitionError as exc:
            blocked.append(f"{label}: {exc}")

    return {
        "happy_state": happy.state,
        "approval_flow_state": approval_flow.state,
        "approval_history_len": len(approval_flow.history),
        "blocked_transitions": blocked,
    }


def _attempt_cancel_during_publish() -> None:
    lc = ExecutionLifecycle("run_pub_cancel")
    lc.transition(ExecutionState.RUNNING, "start")
    lc.validated = True
    lc.transition(ExecutionState.PUBLISHING, "publishing")
    lc.transition(ExecutionState.CANCELLED, "user_cancel")


def _attempt_unvalidated_publish() -> None:
    lc = ExecutionLifecycle("run_unvalidated")
    lc.transition(ExecutionState.RUNNING, "start")
    lc.transition(ExecutionState.PUBLISHING, "skip_validation")


def _attempt_duplicate_transition() -> None:
    lc = ExecutionLifecycle("run_dup")
    lc.transition(ExecutionState.RUNNING, "start")
    lc.transition(ExecutionState.RUNNING, "start_again")


def _exp_04b_schema_drift() -> dict[str, Any]:
    expected = {
        "donation_id": "string",
        "donor_name": "string",
        "donation_date": "date",
        "amount": "decimal",
        "currency": "string",
    }
    base_row = {
        "donation_id": "000001",
        "donor_name": "Asha Nair",
        "donation_date": "2026-01-05",
        "amount": "500.00",
        "currency": "INR",
    }
    rename_row = {
        "donation_id": "000001",
        "donor_name": "Asha Nair",
        "donation_date": "2026-01-05",
        "donation_amount": "500.00",
        "currency": "INR",
    }
    # Counterexample: donor_age is numeric-compatible with decimal, but semantically wrong
    counter_row = {
        "donation_id": "000001",
        "donor_name": "Asha Nair",
        "donation_date": "2026-01-05",
        "donor_age": "42",
        "currency": "INR",
    }
    return {
        "unchanged": detect_schema_drift(expected, list(expected.keys()), [base_row]),
        "reordered": detect_schema_drift(
            expected,
            ["currency", "amount", "donation_date", "donor_name", "donation_id"],
            [base_row],
        ),
        "rename_candidate": detect_schema_drift(
            expected,
            ["donation_id", "donor_name", "donation_date", "donation_amount", "currency"],
            [rename_row],
        ),
        "semantic_counterexample": detect_schema_drift(
            expected,
            ["donation_id", "donor_name", "donation_date", "donor_age", "currency"],
            [counter_row],
        ),
        "duplicate_raw_headers": detect_schema_drift(
            expected, parse_raw_csv_headers("donation_id,amount,amount\n"), [base_row]
        ),
        "blank_raw_header": detect_schema_drift(
            expected, parse_raw_csv_headers("donation_id,,amount\n"), [base_row]
        ),
    }


def _exp_04c_approvals() -> dict[str, Any]:
    t0 = dt.datetime(2026, 1, 5, 10, 0, tzinfo=dt.UTC)
    mapping = {"donation_amount": "amount"}
    rec = ApprovalRecord.create(
        execution_id="run_1",
        snapshot_id="snap_1",
        snapshot_checksum="chk_1",
        pipeline_version_id="pipe_1",
        expected_schema_fingerprint="fp_1",
        proposed_mapping=mapping,
        now_utc=t0,
    )
    status = rec.decide(
        "APPROVED",
        now_utc=t0 + dt.timedelta(minutes=5),
        execution_id="run_1",
        snapshot_id="snap_1",
        snapshot_checksum="chk_1",
        pipeline_version_id="pipe_1",
        proposed_mapping=mapping,
    )
    idempotent = rec.decide(
        "APPROVED",
        now_utc=t0 + dt.timedelta(minutes=6),
        execution_id="run_1",
        snapshot_id="snap_1",
        snapshot_checksum="chk_1",
        pipeline_version_id="pipe_1",
        proposed_mapping=mapping,
    )
    revalidated = rec.revalidate_for_execution(
        now_utc=t0 + dt.timedelta(hours=1),
        execution_id="run_1",
        snapshot_id="snap_1",
        current_snapshot_checksum="chk_1",
        pipeline_version_id="pipe_1",
        proposed_mapping=mapping,
    )

    boundary_expired = False
    try:
        rec.revalidate_for_execution(
            now_utc=t0 + dt.timedelta(hours=24),
            execution_id="run_1",
            snapshot_id="snap_1",
            current_snapshot_checksum="chk_1",
            pipeline_version_id="pipe_1",
            proposed_mapping=mapping,
        )
    except ApprovalError:
        boundary_expired = True

    return {
        "approved_status": status,
        "idempotent_repeat_status": idempotent,
        "revalidated_before_ttl": revalidated,
        "expired_at_exact_24h_boundary": boundary_expired,
    }


def _exp_04d_contracts() -> dict[str, Any]:
    clean_rows = [
        {"donation_id": "000001", "donor_name": "Asha", "amount": "500.00", "notes": ""},
        {"donation_id": "000002", "donor_name": "Bikram", "amount": "100.00", "notes": "OK"},
    ]
    warn_only = evaluate_donations_contract(clean_rows, execution_id="r1")

    conflict_rows = [
        {"donation_id": "000001", "donor_name": "Asha", "amount": "500.00", "notes": "A"},
        {"donation_id": "000001", "donor_name": "Asha", "amount": "500.00", "notes": "A"},
        {"donation_id": "000001", "donor_name": "Asha", "amount": "900.00", "notes": "B"},
    ]
    conflict_res = evaluate_donations_contract(
        conflict_rows, execution_id="r2", dedup_identical_policy=True
    )

    threshold_rows = [
        {"donation_id": "000001", "donor_name": "", "amount": "100.00", "notes": "N"},
        *[
            {"donation_id": f"{i:06d}", "donor_name": "D", "amount": "10.00", "notes": "N"}
            for i in range(2, 21)
        ],
    ]
    eq_5pct = evaluate_donations_contract(
        threshold_rows, execution_id="r3", standard_threshold=Fraction(1, 20)
    )
    gt_0pct = evaluate_donations_contract(
        threshold_rows, execution_id="r4", standard_threshold=Fraction(0, 1)
    )
    return {
        "warning_only_eligible": warn_only["eligible_to_publish"],
        "warning_count": len(warn_only["warnings"]),
        "conflict_3row_quarantined": conflict_res["quarantined_records"],
        "conflict_accounting_holds": conflict_res["accounting_holds"],
        "threshold_exact_5pct_eligible": eq_5pct["eligible_to_publish"],
        "threshold_0pct_blocked": not gt_0pct["eligible_to_publish"],
    }


def _exp_04ef_publication_and_crashes(scratch: Path) -> dict[str, Any]:
    ws = scratch / "pub_ws"
    db_path = ws / "meta.sqlite"
    init_publication_schema(db_path)

    conn = open_reliability_db(db_path)
    try:
        conn.execute("INSERT INTO datasets VALUES ('ds1', 'synth', 'snapshots/ds1/raw.csv')")
        conn.execute("INSERT INTO shared_pipelines VALUES ('p1', 'donations')")
        conn.commit()
    finally:
        conn.close()

    base_df = pl.DataFrame({"donation_id": ["000001"], "amount": ["500.00"]})
    baseline = publish_dataframe_run(
        workspace=ws,
        db_path=db_path,
        dataset_id="ds1",
        pipeline_id="p1",
        run_id="run_base",
        df=base_df,
    )

    # Duplicate run_id no-overwrite test
    dup_rejected = False
    try:
        publish_dataframe_run(
            workspace=ws,
            db_path=db_path,
            dataset_id="ds1",
            pipeline_id="p1",
            run_id="run_base",
            df=base_df,
        )
    except PublicationIntegrityError:
        dup_rejected = True

    boundary_results: list[dict[str, Any]] = []
    for idx, boundary in enumerate(FAILURE_BOUNDARIES, start=1):
        run_id = f"run_fail_{idx}"
        if boundary == "during_reconciliation":
            try:
                reconcile_publication_state(ws, db_path, fail_at=boundary)
                injected = False
            except InjectedCrashError:
                injected = True
            rec = reconcile_publication_state(ws, db_path)
            latest = get_accessible_latest_output(ws, db_path, "ds1")
            boundary_results.append(
                {
                    "boundary": boundary,
                    "method": "exception",
                    "injected": injected,
                    "latest_run_after_reconcile": latest["run_id"] if latest else None,
                    "expected_latest_run": "run_fail_7",
                    "previous_preserved": latest is not None and latest["run_id"] == "run_fail_7",
                    "reconcile": rec,
                }
            )
            continue

        try:
            publish_dataframe_run(
                workspace=ws,
                db_path=db_path,
                dataset_id="ds1",
                pipeline_id="p1",
                run_id=run_id,
                df=pl.DataFrame({"donation_id": ["000002"], "amount": ["999.00"]}),
                fail_at=boundary,
            )
            injected = False
        except InjectedCrashError:
            injected = True

        rec = reconcile_publication_state(ws, db_path)
        latest = get_accessible_latest_output(ws, db_path, "ds1")
        expected_run = "run_base" if boundary != "after_sqlite_commit_before_return" else run_id
        boundary_results.append(
            {
                "boundary": boundary,
                "method": "exception",
                "injected": injected,
                "latest_run_after_reconcile": latest["run_id"] if latest else None,
                "expected_latest_run": expected_run,
                "previous_preserved": latest is not None and latest["run_id"] == expected_run,
                "reconcile": rec,
            }
        )

    # Actual abrupt child-process terminations (os._exit(99))
    abrupt_results: list[dict[str, Any]] = []
    for boundary, expected_latest in (
        ("after_publish_before_sqlite_commit", "run_fail_7"),
        ("after_sqlite_commit_before_return", "run_abrupt_commit"),
    ):
        run_id = (
            "run_abrupt_orphan"
            if boundary == "after_publish_before_sqlite_commit"
            else "run_abrupt_commit"
        )
        cfg = json.dumps(
            {
                "workspace": str(ws),
                "db_path": str(db_path),
                "dataset_id": "ds1",
                "pipeline_id": "p1",
                "run_id": run_id,
                "fail_at": boundary,
            }
        )
        proc = subprocess.run(  # noqa: S603
            [sys.executable, "-m", "experiments.publication", "--crash-pub", cfg],
            capture_output=True,
            timeout=15,
            check=False,
        )
        rec1 = reconcile_publication_state(ws, db_path)
        rec2 = reconcile_publication_state(ws, db_path)
        latest = get_accessible_latest_output(ws, db_path, "ds1")
        abrupt_results.append(
            {
                "boundary": boundary,
                "method": "abrupt_child_os_exit",
                "child_exit_code": proc.returncode,
                "latest_run": latest["run_id"] if latest else None,
                "expected_latest_run": expected_latest,
                "reconcile_first": rec1,
                "reconcile_second_idempotent": rec2,
            }
        )

    return {
        "baseline_run": baseline["run_id"],
        "duplicate_run_rejected": dup_rejected,
        "exception_boundaries": boundary_results,
        "abrupt_child_terminations": abrupt_results,
    }


def _exp_04g_deletion(scratch: Path) -> dict[str, Any]:
    ws = scratch / "del_ws"
    db_path = ws / "meta.sqlite"
    init_publication_schema(db_path)

    for ds in ("ds_target", "ds_keep"):
        (ws / "snapshots" / ds).mkdir(parents=True, exist_ok=True)
        (ws / "outputs" / ds / "r1").mkdir(parents=True, exist_ok=True)
        (ws / "quarantine" / ds).mkdir(parents=True, exist_ok=True)
        (ws / "snapshots" / ds / "donor_secret.csv").write_text(
            "SECRET_DONOR_123", encoding="utf-8"
        )
        (ws / "outputs" / ds / "r1" / "output.parquet").write_bytes(b"PAR1")
        (ws / "quarantine" / ds / "bad.ndjson").write_text("SECRET_ROW", encoding="utf-8")

    conn = open_reliability_db(db_path)
    try:
        conn.execute("INSERT INTO shared_pipelines VALUES ('p_shared', 'shared')")
        conn.execute(
            "INSERT INTO datasets VALUES "
            "('ds_target', 'SecretFile.csv', 'snapshots/ds_target/donor_secret.csv')"
        )
        conn.execute(
            "INSERT INTO datasets VALUES "
            "('ds_keep', 'KeepFile.csv', 'snapshots/ds_keep/donor_secret.csv')"
        )
        conn.execute(
            "INSERT INTO recovery_mappings VALUES "
            "('m1', 'ds_target', '{\"secret_col\":\"amount\"}')"
        )
        conn.commit()
    finally:
        conn.close()

    traversal_blocked = False
    try:
        delete_dataset_artifacts(
            workspace=ws,
            db_path=db_path,
            dataset_id="ds_target",
            external_paths=[ws.parent / "outside.txt"],
        )
    except UnsafePathError:
        traversal_blocked = True

    res1 = delete_dataset_artifacts(workspace=ws, db_path=db_path, dataset_id="ds_target")
    res2 = delete_dataset_artifacts(workspace=ws, db_path=db_path, dataset_id="ds_target")

    conn2 = open_reliability_db(db_path)
    try:
        keep_exists = (
            conn2.execute("SELECT COUNT(*) FROM datasets WHERE dataset_id = 'ds_keep'").fetchone()[
                0
            ]
            == 1
        )
        shared_exists = conn2.execute("SELECT COUNT(*) FROM shared_pipelines").fetchone()[0] == 1
        audit_rows = conn2.execute("SELECT dataset_id, status FROM deletion_audit").fetchall()
    finally:
        conn2.close()

    return {
        "traversal_blocked": traversal_blocked,
        "first_delete_status": res1["status"],
        "repeat_delete_status": res2["status"],
        "unrelated_dataset_preserved": keep_exists
        and (ws / "snapshots" / "ds_keep" / "donor_secret.csv").is_file(),
        "shared_pipeline_preserved": shared_exists,
        "audit_rows": audit_rows,
    }


def _exp_04h_workers(scratch: Path) -> dict[str, Any]:
    outcomes = {}
    for idx, mode in enumerate(
        (
            "success",
            "structured_failure",
            "unexpected_exception",
            "nonzero_exit",
            "timeout",
            "abrupt_kill",
            "exit0_missing_result",
            "exit0_corrupt_json",
        ),
        start=1,
    ):
        timeout = 0.4 if mode == "timeout" else 5.0
        outcomes[mode] = run_isolated_worker(
            worker_dir=scratch / f"w_{idx}",
            mode=mode,
            timeout_seconds=timeout,
        )
    return outcomes


def run_all_part05_experiments(results_path: Path | None = None) -> dict[str, Any]:
    """Execute EXP-04A..EXP-04H + financial boundary checks and write JSON report."""
    r_path = results_path or (LAB_ROOT / "results" / "exp-04-reliability.json")
    start_mem = memory_snapshot()

    with tempfile.TemporaryDirectory(prefix="lh_part05_") as tmp_dir:
        scratch = Path(tmp_dir)
        exp_a = _exp_04a_lifecycle()
        exp_b = _exp_04b_schema_drift()
        exp_c = _exp_04c_approvals()
        exp_d = _exp_04d_contracts()
        fin_bounds = run_financial_boundary_probe()
        exp_ef = _exp_04ef_publication_and_crashes(scratch)
        exp_g = _exp_04g_deletion(scratch)
        exp_h = _exp_04h_workers(scratch)

    end_mem = memory_snapshot()
    report: dict[str, Any] = {
        "experiment_id": "EXP-04-RELIABILITY",
        "timestamp_utc": dt.datetime.now(dt.UTC).isoformat(),
        "environment": {
            "os": f"{platform.system()} {platform.release()}",
            "machine": platform.machine(),
            "python_version": platform.python_version(),
            "start_memory": start_mem,
            "end_memory": end_mem,
        },
        "dependencies": {
            "polars": pl.__version__,
            "fastexcel": fastexcel.__version__,
            "xlsxwriter": xlsxwriter.__version__,
            "psutil": psutil.__version__,
        },
        "experiments": {
            "EXP-04A_lifecycle": exp_a,
            "EXP-04B_schema_drift": exp_b,
            "EXP-04C_approvals": exp_c,
            "EXP-04D_contracts_quarantine": exp_d,
            "financial_boundaries": fin_bounds,
            "EXP-04EF_publication_and_crashes": exp_ef,
            "EXP-04G_deletion_privacy": exp_g,
            "EXP-04H_workers": exp_h,
        },
        "known_limitations": [
            "Windows sandbox denies os.link hardlinks (WinError 5); "
            "exclusive mkdir(exist_ok=False) + os.replace used instead.",
            "Process-crash tests establish process-crash recovery on Windows NTFS, "
            "not sudden power-loss hardware durability.",
            "SQLite DELETE does not forensically erase WAL/freelist pages or external backups.",
        ],
    }

    r_path.parent.mkdir(parents=True, exist_ok=True)
    r_path.write_text(
        json.dumps(report, indent=2, ensure_ascii=False, default=str), encoding="utf-8"
    )
    return report


if __name__ == "__main__":
    out = run_all_part05_experiments()
    print(f"Completed {out['experiment_id']}")
