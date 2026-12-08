"""Part 0.5 crash-safe publication, failure injection, deletion, and worker isolation."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any

import polars as pl

from experiments.ingestion import sha256_file

FAILURE_BOUNDARIES = (
    "before_staging",
    "during_staging",
    "after_staging_before_validation",
    "after_validation_before_publish",
    "after_publish_before_sqlite_commit",
    "during_sqlite_before_commit",
    "after_sqlite_commit_before_return",
    "during_reconciliation",
)


class InjectedCrashError(RuntimeError):
    """Simulated exception at a named publication boundary."""


class PublicationIntegrityError(RuntimeError):
    """Raised when publication ownership, no-overwrite, or checksum validation fails."""


class UnsafePathError(ValueError):
    """Raised when a path escapes the authorized workspace root or traverses symlinks."""


def open_reliability_db(db_path: Path) -> sqlite3.Connection:
    """Open SQLite connection with FK enforcement, WAL, and FULL synchronous durability."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = FULL")
    return conn


def init_publication_schema(db_path: Path) -> None:
    """Create temporary experimental publication/deletion metadata tables."""
    conn = open_reliability_db(db_path)
    try:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS datasets (
                dataset_id TEXT PRIMARY KEY,
                source_label TEXT NOT NULL,
                snapshot_relpath TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS shared_pipelines (
                pipeline_id TEXT PRIMARY KEY,
                name TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS executions (
                run_id TEXT PRIMARY KEY,
                dataset_id TEXT NOT NULL REFERENCES datasets(dataset_id),
                pipeline_id TEXT NOT NULL REFERENCES shared_pipelines(pipeline_id),
                state TEXT NOT NULL,
                output_relpath TEXT,
                output_sha256 TEXT,
                integrity_status TEXT NOT NULL DEFAULT 'UNVERIFIED'
            );
            CREATE TABLE IF NOT EXISTS latest_output_pointer (
                dataset_id TEXT PRIMARY KEY REFERENCES datasets(dataset_id),
                run_id TEXT NOT NULL REFERENCES executions(run_id),
                output_relpath TEXT NOT NULL,
                output_sha256 TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS recovery_mappings (
                mapping_id TEXT PRIMARY KEY,
                dataset_id TEXT NOT NULL REFERENCES datasets(dataset_id),
                mapping_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS deletion_audit (
                audit_id TEXT PRIMARY KEY,
                dataset_id TEXT NOT NULL,
                deleted_at TEXT NOT NULL,
                status TEXT NOT NULL
            );
            """
        )
        conn.commit()
    finally:
        conn.close()


def ensure_contained_path(workspace_root: Path, candidate: Path) -> Path:
    """Validate candidate stays strictly inside workspace_root without crossing symlinks."""
    root_resolved = workspace_root.resolve()
    if candidate.is_symlink():
        raise UnsafePathError(f"Symlink paths are disallowed: {candidate}")
    for parent in candidate.parents:
        if parent == root_resolved:
            break
        if parent.exists() and parent.is_symlink():
            raise UnsafePathError(f"Symlink ancestor disallowed: {parent}")
    resolved = candidate.resolve()
    if not resolved.is_relative_to(root_resolved) or resolved == root_resolved:
        raise UnsafePathError(f"Path escapes workspace root: {candidate}")
    return resolved


def publish_dataframe_run(
    *,
    workspace: Path,
    db_path: Path,
    dataset_id: str,
    pipeline_id: str,
    run_id: str,
    df: pl.DataFrame,
    fail_at: str | None = None,
    abrupt_exit: bool = False,
) -> dict[str, Any]:
    """Execute crash-safe staged publication with no-overwrite guarantee."""
    staging_dir = workspace / "staging"
    outputs_root = workspace / "outputs" / dataset_id
    staging_dir.mkdir(parents=True, exist_ok=True)
    outputs_root.mkdir(parents=True, exist_ok=True)

    final_run_dir = outputs_root / run_id
    final_file = final_run_dir / "output.parquet"
    staged_file = staging_dir / f"{run_id}.parquet.tmp"

    # Step 1 & 2: Register execution & reserve exclusive destination ownership
    conn = open_reliability_db(db_path)
    try:
        existing = conn.execute(
            "SELECT state FROM executions WHERE run_id = ?", (run_id,)
        ).fetchone()
        if existing is not None:
            raise PublicationIntegrityError(f"Duplicate run_id rejected: {run_id}")
        if final_run_dir.exists() or final_file.exists():
            raise PublicationIntegrityError(
                f"Destination already exists; refuse overwrite: {final_run_dir}"
            )
        conn.execute(
            "INSERT INTO executions (run_id, dataset_id, pipeline_id, state) VALUES (?, ?, ?, ?)",
            (run_id, dataset_id, pipeline_id, "PUBLISHING"),
        )
        conn.commit()
    finally:
        conn.close()

    def _maybe_crash(boundary: str) -> None:
        if fail_at == boundary:
            if abrupt_exit:
                os._exit(99)
            raise InjectedCrashError(f"Injected failure at {boundary}")

    _maybe_crash("before_staging")

    # Step 3 & 4: Stage output on same filesystem + fsync
    if fail_at == "during_staging":
        staged_file.write_bytes(b"PARTIAL_PAR1")
        if abrupt_exit:
            os._exit(99)
        raise InjectedCrashError("Injected partial write during_staging")

    df.write_parquet(staged_file, compression="zstd")
    with staged_file.open("rb+") as handle:
        handle.flush()
        os.fsync(handle.fileno())

    _maybe_crash("after_staging_before_validation")

    # Step 5 & 6: Validate staged output & compute SHA-256
    validated = pl.read_parquet(staged_file)
    if validated.height != df.height or validated.schema != df.schema:
        raise PublicationIntegrityError("Staged Parquet failed validation")
    checksum = sha256_file(staged_file)

    _maybe_crash("after_validation_before_publish")

    # Step 7: Claim exclusive final_run_dir atomically (no-clobber) and move staged artifact
    try:
        final_run_dir.mkdir(parents=False, exist_ok=False)
    except FileExistsError as exc:
        raise PublicationIntegrityError(
            f"Destination directory race detected: {final_run_dir}"
        ) from exc

    os.replace(staged_file, final_file)

    _maybe_crash("after_publish_before_sqlite_commit")

    # Step 8: Single SQLite transaction updating execution + latest pointer
    rel_path = final_file.relative_to(workspace).as_posix()
    conn = open_reliability_db(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            """
            UPDATE executions
               SET state = 'SUCCEEDED',
                   output_relpath = ?,
                   output_sha256 = ?,
                   integrity_status = 'VERIFIED'
             WHERE run_id = ? AND state = 'PUBLISHING'
            """,
            (rel_path, checksum, run_id),
        )
        _maybe_crash("during_sqlite_before_commit")
        conn.execute(
            """
            INSERT INTO latest_output_pointer (dataset_id, run_id, output_relpath, output_sha256)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(dataset_id) DO UPDATE SET
                run_id = excluded.run_id,
                output_relpath = excluded.output_relpath,
                output_sha256 = excluded.output_sha256
            """,
            (dataset_id, run_id, rel_path, checksum),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    _maybe_crash("after_sqlite_commit_before_return")

    return {
        "run_id": run_id,
        "state": "SUCCEEDED",
        "output_relpath": rel_path,
        "output_sha256": checksum,
    }


def reconcile_publication_state(
    workspace: Path,
    db_path: Path,
    *,
    fail_at: str | None = None,
) -> dict[str, Any]:
    """Idempotently reconcile interrupted runs, staging leftovers, orphans, and checksums."""
    if fail_at == "during_reconciliation":
        raise InjectedCrashError("Injected failure during_reconciliation")

    staging_dir = workspace / "staging"
    outputs_dir = workspace / "outputs"
    quarantine_orphans_dir = workspace / "orphan_artifacts"

    removed_staging: list[str] = []
    if staging_dir.exists():
        for tmp_file in sorted(staging_dir.glob("*.tmp")):
            ensure_contained_path(workspace, tmp_file).unlink()
            removed_staging.append(tmp_file.name)

    conn = open_reliability_db(db_path)
    marked_interrupted: list[str] = []
    invalidated_outputs: list[str] = []
    quarantined_orphans: list[str] = []
    try:
        # 1. Mark any leftover PUBLISHING executions as FAILED (interrupted)
        publishing = conn.execute(
            "SELECT run_id FROM executions WHERE state = 'PUBLISHING'"
        ).fetchall()
        for (run_id,) in publishing:
            conn.execute(
                """
                UPDATE executions
                   SET state = 'FAILED', integrity_status = 'INTERRUPTED'
                 WHERE run_id = ? AND state = 'PUBLISHING'
                """,
                (run_id,),
            )
            marked_interrupted.append(run_id)

        # 2. Verify all SUCCEEDED outputs exist and match stored SHA-256
        succeeded = conn.execute(
            """
            SELECT run_id, output_relpath, output_sha256, integrity_status
              FROM executions
             WHERE state = 'SUCCEEDED'
            """
        ).fetchall()
        committed_relpaths: set[str] = set()
        for run_id, relpath, expected_sha, current_status in succeeded:
            if not relpath or not expected_sha:
                continue
            committed_relpaths.add(relpath)
            target = workspace / relpath
            valid = target.is_file() and sha256_file(target) == expected_sha
            if not valid and current_status != "MISSING_OR_CORRUPT":
                conn.execute(
                    "UPDATE executions SET integrity_status = 'MISSING_OR_CORRUPT' "
                    "WHERE run_id = ?",
                    (run_id,),
                )
                invalidated_outputs.append(run_id)

        conn.commit()
    finally:
        conn.close()

    # 3. Isolate unreferenced final artifacts without deleting or promoting them
    if outputs_dir.exists():
        for parquet_file in sorted(outputs_dir.glob("*/*/output.parquet")):
            rel = parquet_file.relative_to(workspace).as_posix()
            if rel not in committed_relpaths:
                quarantine_orphans_dir.mkdir(parents=True, exist_ok=True)
                orphan_run_dir = parquet_file.parent
                dest = (
                    quarantine_orphans_dir / f"{orphan_run_dir.parent.name}_{orphan_run_dir.name}"
                )
                if not dest.exists():
                    ensure_contained_path(workspace, orphan_run_dir)
                    shutil.move(str(orphan_run_dir), str(dest))
                    quarantined_orphans.append(rel)

    return {
        "removed_staging": removed_staging,
        "marked_interrupted": marked_interrupted,
        "invalidated_outputs": invalidated_outputs,
        "quarantined_orphans": quarantined_orphans,
    }


def get_accessible_latest_output(
    workspace: Path, db_path: Path, dataset_id: str
) -> dict[str, Any] | None:
    """Return latest pointer only if execution is SUCCEEDED and artifact checksum matches."""
    conn = open_reliability_db(db_path)
    try:
        row = conn.execute(
            """
            SELECT p.run_id, p.output_relpath, p.output_sha256, e.integrity_status
              FROM latest_output_pointer p
              JOIN executions e ON e.run_id = p.run_id
             WHERE p.dataset_id = ? AND e.state = 'SUCCEEDED'
            """,
            (dataset_id,),
        ).fetchone()
    finally:
        conn.close()

    if row is None:
        return None
    run_id, relpath, expected_sha, status = row
    target = workspace / relpath
    if (
        status == "MISSING_OR_CORRUPT"
        or not target.is_file()
        or sha256_file(target) != expected_sha
    ):
        return {
            "run_id": run_id,
            "accessible": False,
            "reason": "MISSING_OR_CORRUPT",
        }
    return {
        "run_id": run_id,
        "accessible": True,
        "output_relpath": relpath,
        "output_sha256": expected_sha,
    }


# ---------------------------------------------------------------------------
# EXP-04G: Dataset deletion & privacy
# ---------------------------------------------------------------------------


def delete_dataset_artifacts(
    *,
    workspace: Path,
    db_path: Path,
    dataset_id: str,
    external_paths: list[Path] | None = None,
    interrupt_after_files: bool = False,
) -> dict[str, Any]:
    """Delete all dataset-owned files and metadata while preserving unrelated datasets/pipelines."""
    for candidate in external_paths or []:
        ensure_contained_path(workspace, candidate)

    owned_dirs = [
        workspace / "snapshots" / dataset_id,
        workspace / "outputs" / dataset_id,
        workspace / "quarantine" / dataset_id,
        workspace / "previews" / dataset_id,
        workspace / "staging" / dataset_id,
    ]
    removed_dirs: list[str] = []
    for d in owned_dirs:
        if d.exists():
            safe_d = ensure_contained_path(workspace, d)
            shutil.rmtree(safe_d)
            removed_dirs.append(d.relative_to(workspace).as_posix())

    if interrupt_after_files:
        raise InjectedCrashError("Interrupted deletion after filesystem removal")

    conn = open_reliability_db(db_path)
    try:
        exists = conn.execute(
            "SELECT 1 FROM datasets WHERE dataset_id = ?", (dataset_id,)
        ).fetchone()
        if exists is None:
            return {
                "dataset_id": dataset_id,
                "status": "ALREADY_DELETED_OR_ABSENT",
                "removed_dirs": removed_dirs,
            }

        conn.execute("BEGIN IMMEDIATE")
        conn.execute("DELETE FROM latest_output_pointer WHERE dataset_id = ?", (dataset_id,))
        conn.execute("DELETE FROM recovery_mappings WHERE dataset_id = ?", (dataset_id,))
        conn.execute("DELETE FROM executions WHERE dataset_id = ?", (dataset_id,))
        conn.execute("DELETE FROM datasets WHERE dataset_id = ?", (dataset_id,))
        conn.execute(
            "INSERT INTO deletion_audit (audit_id, dataset_id, deleted_at, status) "
            "VALUES (?, ?, ?, ?)",
            (
                f"del_{dataset_id}_{int(dt.datetime.now(dt.UTC).timestamp())}",
                dataset_id,
                dt.datetime.now(dt.UTC).isoformat(),
                "DELETED",
            ),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    return {
        "dataset_id": dataset_id,
        "status": "DELETED",
        "removed_dirs": removed_dirs,
    }


# ---------------------------------------------------------------------------
# EXP-04H: Isolated worker execution & failure handling
# ---------------------------------------------------------------------------


def run_isolated_worker(
    *,
    worker_dir: Path,
    mode: str,
    timeout_seconds: float = 5.0,
) -> dict[str, Any]:
    """Run one bounded worker subprocess via structured JSON request/result files."""
    worker_dir.mkdir(parents=True, exist_ok=True)
    req_path = worker_dir / "request.json"
    res_path = worker_dir / "result.json"
    req_path.write_text(json.dumps({"mode": mode}), encoding="utf-8")

    cmd = [
        sys.executable,
        "-m",
        "experiments.publication",
        "--worker-request",
        str(req_path),
        "--worker-result",
        str(res_path),
    ]

    if mode == "abrupt_kill":
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)  # noqa: S603
        proc.kill()
        proc.communicate(timeout=5)
        return {"outcome": "ABRUPT_TERMINATION", "exit_code": proc.returncode}

    try:
        completed = subprocess.run(  # noqa: S603
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout_seconds,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return {"outcome": "TIMEOUT", "exit_code": None}

    if completed.returncode != 0:
        return {
            "outcome": "NON_ZERO_EXIT",
            "exit_code": completed.returncode,
            "has_result_file": res_path.is_file(),
        }

    # Exit code 0 alone does NOT prove success; parent validates structured result
    if not res_path.is_file():
        return {"outcome": "INVALID_RESPONSE", "reason": "missing_result_file", "exit_code": 0}
    try:
        parsed = json.loads(res_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {"outcome": "INVALID_RESPONSE", "reason": "malformed_json", "exit_code": 0}

    if not isinstance(parsed, dict) or parsed.get("status") not in {"OK", "FAILED"}:
        return {"outcome": "INVALID_RESPONSE", "reason": "invalid_schema", "exit_code": 0}

    if parsed["status"] == "FAILED":
        return {"outcome": "STRUCTURED_FAILURE", "exit_code": 0, "error_code": parsed.get("code")}

    return {"outcome": "SUCCESS", "exit_code": 0, "result": parsed}


def _worker_entrypoint(req_path: Path, res_path: Path) -> int:
    req = json.loads(req_path.read_text(encoding="utf-8"))
    mode = req["mode"]
    if mode == "success":
        res_path.write_text(json.dumps({"status": "OK", "rows": 5}), encoding="utf-8")
        return 0
    if mode == "structured_failure":
        res_path.write_text(
            json.dumps({"status": "FAILED", "code": "CONTRACT_REJECTED"}), encoding="utf-8"
        )
        return 0
    if mode == "unexpected_exception":
        raise RuntimeError("Simulated unexpected worker exception")
    if mode == "nonzero_exit":
        return 2
    if mode == "timeout":
        import time

        time.sleep(10)
        return 0
    if mode == "abrupt_kill":
        import time

        time.sleep(10)
        return 0
    if mode == "exit0_missing_result":
        return 0
    if mode == "exit0_corrupt_json":
        res_path.write_text("{corrupt", encoding="utf-8")
        return 0
    return 3


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--worker-request", type=Path)
    parser.add_argument("--worker-result", type=Path)
    parser.add_argument("--crash-pub", type=str)
    args = parser.parse_args()

    if args.worker_request and args.worker_result:
        sys.exit(_worker_entrypoint(args.worker_request, args.worker_result))

    if args.crash_pub:
        cfg = json.loads(args.crash_pub)
        df = pl.DataFrame({"donation_id": ["000001"], "amount": ["500.00"]})
        publish_dataframe_run(
            workspace=Path(cfg["workspace"]),
            db_path=Path(cfg["db_path"]),
            dataset_id=cfg["dataset_id"],
            pipeline_id=cfg["pipeline_id"],
            run_id=cfg["run_id"],
            df=df,
            fail_at=cfg["fail_at"],
            abrupt_exit=True,
        )
