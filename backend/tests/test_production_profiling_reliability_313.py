# ruff: noqa: E501
"""Mandatory Part 3.1.3 crash-recovery, supervision, IPC, ownership, and concurrency tests."""

from __future__ import annotations

import copy
import datetime as dt
import hashlib
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from alembic import command
from fastapi.testclient import TestClient
from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

import lighthouse_engine.application.profiling as app_profiling
from lighthouse_engine.api import create_app
from lighthouse_engine.application.profiling import (
    _validate_extended_profile_payload,
    execute_manual_profile_sync,
    reconcile_profiling_staging,
)
from lighthouse_engine.config import (
    AppConfig,
    ProductionProfilingPolicy,
)
from lighthouse_engine.domain.connectors import CanonicalSchema, SchemaColumn
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    MaterializationId,
    ProfileId,
    SnapshotId,
)
from lighthouse_engine.domain.profiling import (
    EXTENDED_PROFILING_PROFILE_VERSION,
    SemanticProfilingConfiguration,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    ProfilingCancelledError,
    ProfilingInvalidResultError,
    ProfilingTimeoutError,
    ProfilingWorkerFailedError,
    ServiceUnavailableError,
)
from lighthouse_engine.infrastructure.connectors import run_isolated_profiling_worker
from lighthouse_engine.infrastructure.database import (
    DeletionOperationORM,
    ProfilingRecord,
    ProfilingRecordORM,
    build_alembic_config,
    create_sqlite_engine,
    dispose_engine,
    get_database_path,
    get_expected_head_revision,
    initialize_database,
    insert_profile_record_tx,
    session_scope,
    upgrade_database_to_head,
    validate_persisted_profile_integrity,
)
from lighthouse_engine.infrastructure.database.profiling_repository import get_profile_record_tx
from lighthouse_engine.infrastructure.storage.ingestion_store import WorkspaceIngestionLock


def _cfg(
    tmp_path: Path,
    name: str = "ws",
    *,
    production_profiling_policy: ProductionProfilingPolicy | None = None,
) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        trusted_origins=("http://127.0.0.1:5173",),
        production_profiling_policy=production_profiling_policy or ProductionProfilingPolicy(),
    )


def _mut_headers(client: TestClient) -> dict[str, str]:
    tok = client.get(
        "/api/v1/security/mutation-token",
        headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
    )
    assert tok.status_code == 200
    return {
        "Origin": "http://127.0.0.1:5173",
        "X-Lighthouse-Request": "1",
        "X-Lighthouse-Mutation-Token": str(tok.json()["token"]),
    }


def _ingest_and_materialize(
    client: TestClient,
    *,
    headers: dict[str, str],
    filename: str = "sample.csv",
    csv_bytes: bytes = b"id,amount,note\n001,10.00,alpha\n002,20.50,beta\n001,10.00,alpha\n",
    idem_key: str,
    dataset_name: str = "Profiling Dataset",
) -> tuple[str, str, str]:
    ing = client.post(
        "/api/v1/datasets/ingest",
        content=csv_bytes,
        headers={
            **headers,
            "Content-Type": "application/octet-stream",
            "X-Lighthouse-Filename": filename,
            "X-Lighthouse-Dataset-Name": dataset_name,
            "Idempotency-Key": idem_key,
        },
    )
    assert ing.status_code in {200, 201}, ing.text
    ing_json = ing.json()
    snap_id = str(ing_json["snapshot_id"])
    ds_id = str(ing_json["dataset_id"])

    mat = client.post(
        f"/api/v1/source-snapshots/{snap_id}/materialize",
        headers={**headers, "Content-Type": "application/json"},
        json={"source_format": "csv"},
    )
    assert mat.status_code in {200, 201}, mat.text
    return ds_id, snap_id, str(mat.json()["materialization_id"])


def _pid_is_alive(pid: int) -> bool:
    if sys.platform == "win32":
        import ctypes

        handle = ctypes.windll.kernel32.OpenProcess(0x1000, False, pid)
        if not handle:
            return False
        try:
            exit_code = ctypes.c_ulong()
            ctypes.windll.kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code))
            return int(exit_code.value) == 259
        finally:
            ctypes.windll.kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def _hash_tree(root: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    for entry in sorted(root.rglob("*")):
        if entry.is_file() and entry.parent.name != "metadata":
            rel = entry.relative_to(root).as_posix()
            if rel.startswith(("snapshots/", "outputs/")):
                out[rel] = hashlib.sha256(entry.read_bytes()).hexdigest()
    return out


def _backend_src_dir() -> Path:
    return Path(__file__).resolve().parents[1] / "src"


def _write_test_worker(directory: Path, name: str, body: str) -> str:
    directory.mkdir(parents=True, exist_ok=True)
    mod_file = directory / f"{name}.py"
    mod_file.write_text(body, encoding="utf-8")
    return name


# ---------------------------------------------------------------------------
# TASK 6: Real abrupt parent-process termination recovery
# ---------------------------------------------------------------------------


def test_abrupt_parent_kill_while_worker_holds_lock_triggers_cleanup_and_preserves_data(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_crash_parent_kill")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        headers = _mut_headers(client)
        _, _, mat_id = _ingest_and_materialize(client, headers=headers, idem_key="idem-crash-kill")
    before_hashes = _hash_tree(cfg.layout.root)

    worker_mod_dir = tmp_path / "custom_mods"
    marker_dir = tmp_path / "signals"
    marker_dir.mkdir()
    _write_test_worker(
        worker_mod_dir,
        "slow_lock_worker",
        f"""
import os, sys, time
from pathlib import Path
from lighthouse_engine.infrastructure.connectors.worker_runner import _acquire_worker_lock, _release_worker_lock

def main():
    req_path = Path(sys.argv[1])
    staging = req_path.parent
    lock = _acquire_worker_lock(staging)
    try:
        release_path = staging / ".profiling_job_release"
        deadline = time.monotonic() + 10.0
        while not release_path.is_file() and time.monotonic() < deadline:
            time.sleep(0.01)
        Path({json.dumps(str(marker_dir))}).joinpath("worker.pid").write_text(str(os.getpid()), encoding="utf-8")
        Path({json.dumps(str(marker_dir))}).joinpath("locked.flag").write_text("1", encoding="utf-8")
        time.sleep(30.0)
        return 0
    finally:
        _release_worker_lock(lock)

if __name__ == "__main__":
    raise SystemExit(main())
""",
    )

    parent_script = f"""
import sys
from pathlib import Path
from lighthouse_engine.application.profiling import execute_manual_profile_sync
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.identifiers import MaterializationId
from lighthouse_engine.infrastructure.database import initialize_database, dispose_engine

cfg = AppConfig.from_env(workspace_override=Path({json.dumps(str(cfg.workspace_root))}), environment="test")
eng, sf = initialize_database(cfg)
try:
    execute_manual_profile_sync(cfg, sf, materialization_id=MaterializationId({json.dumps(mat_id)}), worker_module="slow_lock_worker")
finally:
    dispose_engine(eng)
"""
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join([str(_backend_src_dir()), str(worker_mod_dir)])
    parent_proc = subprocess.Popen([sys.executable, "-c", parent_script], env=env)
    try:
        deadline = time.monotonic() + 15.0
        locked_flag = marker_dir / "locked.flag"
        while time.monotonic() < deadline and not locked_flag.is_file():
            assert parent_proc.poll() is None, "Parent exited unexpectedly before lock acquired."
            time.sleep(0.05)
        assert locked_flag.is_file(), "Timed out waiting for profiling child lock."
        worker_pid = int((marker_dir / "worker.pid").read_text(encoding="utf-8"))
        assert _pid_is_alive(worker_pid)

        parent_proc.kill()
        parent_proc.wait(timeout=10.0)

        if sys.platform == "win32":
            exit_deadline = time.monotonic() + 5.0
            while time.monotonic() < exit_deadline and _pid_is_alive(worker_pid):
                time.sleep(0.05)
            assert not _pid_is_alive(worker_pid), "Win32 Job Object failed to terminate child."
            rec = reconcile_profiling_staging(cfg)
        else:
            # On POSIX there is no Win32 Job Object: while the orphaned worker still holds
            # .worker.lock, reconciliation must protect active staging before cleanup.
            active_rec = reconcile_profiling_staging(cfg)
            assert active_rec["preserved"] >= 1
            assert active_rec["removed"] == 0
            try:
                os.kill(worker_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            # Retry reconciliation directly rather than polling os.kill(pid, 0),
            # because a zombie worker can appear alive even after releasing its lock.
            reconcile_deadline = time.monotonic() + 5.0
            rec = {"removed": 0, "preserved": 0}
            while time.monotonic() < reconcile_deadline:
                rec = reconcile_profiling_staging(cfg)
                if rec["removed"] >= 1:
                    break
                time.sleep(0.05)
            assert rec["removed"] >= 1, (
                f"Expected staging cleanup after SIGKILL of worker {worker_pid}, last={rec}"
            )
    finally:
        if parent_proc.poll() is None:
            parent_proc.kill()
            parent_proc.wait(timeout=5.0)

    # Reconciliation cleans dead staging cleanly and zero partial profiles were written.
    assert rec["removed"] >= 1
    assert rec["preserved"] == 0
    assert _hash_tree(cfg.layout.root) == before_hashes

    eng, sf = initialize_database(cfg)
    try:
        with session_scope(sf) as session:
            count = int(session.scalar(select(func.count(ProfilingRecordORM.id))) or 0)
            assert count == 0
    finally:
        dispose_engine(eng)

    # Normal profiling succeeds cleanly afterwards.
    app2 = create_app(cfg, configure_app_logging=False)
    with TestClient(app2) as client2:
        h2 = _mut_headers(client2)
        prof = client2.post(
            f"/api/v1/materializations/{mat_id}/profiles",
            headers={**h2, "Content-Type": "application/json"},
            json={},
        )
        assert prof.status_code == 201, prof.text


def test_reconciliation_preserves_live_worker_lock_and_cleans_after_exit(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_live_orphan")
    cfg.initialize_workspace()
    live_dir = cfg.layout.staging_dir / "prof_live_orphan_test"
    live_dir.mkdir(parents=True)
    flag_path = tmp_path / "orphan_locked.flag"
    release_path = tmp_path / "orphan_release.flag"

    script = f"""
import sys, time
from pathlib import Path
from lighthouse_engine.infrastructure.connectors.worker_runner import _acquire_worker_lock, _release_worker_lock
h = _acquire_worker_lock(Path({json.dumps(str(live_dir))}))
Path({json.dumps(str(flag_path))}).write_text("1", encoding="utf-8")
while not Path({json.dumps(str(release_path))}).exists():
    time.sleep(0.05)
_release_worker_lock(h)
"""
    env = os.environ.copy()
    env["PYTHONPATH"] = str(_backend_src_dir())
    orphan_proc = subprocess.Popen([sys.executable, "-c", script], env=env)
    try:
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and not flag_path.is_file():
            time.sleep(0.05)
        assert flag_path.is_file()

        rec_live = reconcile_profiling_staging(cfg)
        assert rec_live["preserved"] == 1
        assert rec_live["removed"] == 0
        assert live_dir.is_dir()

        release_path.write_text("go", encoding="utf-8")
        orphan_proc.wait(timeout=10.0)
    finally:
        if orphan_proc.poll() is None:
            orphan_proc.kill()
            orphan_proc.wait(timeout=5.0)

    rec_after = reconcile_profiling_staging(cfg)
    assert rec_after["removed"] == 1
    assert rec_after["preserved"] == 0
    assert not live_dir.exists()

    rec_idempotent = reconcile_profiling_staging(cfg)
    assert rec_idempotent == {"removed": 0, "preserved": 0}


def test_abrupt_parent_exit_after_profile_commit_reuses_and_reconciles_staging(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_crash_after_commit")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        headers = _mut_headers(client)
        _, _, mat_id = _ingest_and_materialize(
            client, headers=headers, idem_key="idem-crash-postcommit"
        )

    parent_script = f"""
import os
from pathlib import Path
import lighthouse_engine.application.profiling as prof_mod
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.identifiers import MaterializationId
from lighthouse_engine.infrastructure.database import initialize_database, dispose_engine

orig_insert = prof_mod.insert_profile_record_tx
def crash_right_after_commit(sf, *, record):
    res = orig_insert(sf, record=record)
    Path({json.dumps(str(tmp_path / "committed.flag"))}).write_text(str(res[0].id), encoding="utf-8")
    os._exit(137)

prof_mod.insert_profile_record_tx = crash_right_after_commit
cfg = AppConfig.from_env(workspace_override=Path({json.dumps(str(cfg.workspace_root))}), environment="test")
eng, sf = initialize_database(cfg)
prof_mod.execute_manual_profile_sync(cfg, sf, materialization_id=MaterializationId({json.dumps(mat_id)}))
"""
    env = os.environ.copy()
    env["PYTHONPATH"] = str(_backend_src_dir())
    proc = subprocess.Popen([sys.executable, "-c", parent_script], env=env)
    rc = proc.wait(timeout=30.0)
    assert rc == 137
    committed_id = (tmp_path / "committed.flag").read_text(encoding="utf-8")
    leftover_prof_dirs = [p for p in cfg.layout.staging_dir.glob("prof_*") if p.is_dir()]
    assert len(leftover_prof_dirs) == 1

    # App startup runs reconcile_profiling_staging and leaves committed record intact.
    app2 = create_app(cfg, configure_app_logging=False)
    with TestClient(app2) as client2:
        assert not [p for p in cfg.layout.staging_dir.glob("prof_*") if p.is_dir()]
        rec = get_profile_record_tx(app2.state.session_factory, profile_id=ProfileId(committed_id))
        assert rec is not None
        validate_persisted_profile_integrity(rec)

        h2 = _mut_headers(client2)
        reuse_resp = client2.post(
            f"/api/v1/materializations/{mat_id}/profiles",
            headers={**h2, "Content-Type": "application/json"},
            json={},
        )
        assert reuse_resp.status_code == 200
        assert reuse_resp.json()["reused"] is True
        assert reuse_resp.json()["profile_id"] == committed_id


# ---------------------------------------------------------------------------
# TASK 7: Worker supervision, timeouts, cancellation, threads & Job memory limit
# ---------------------------------------------------------------------------


def _profiling_policy_dict(policy: ProductionProfilingPolicy) -> dict[str, Any]:
    return {
        "max_concurrent_profiles": policy.max_concurrent_profiles,
        "worker_deadline_seconds": policy.worker_deadline_seconds,
        "worker_kill_grace_seconds": policy.worker_kill_grace_seconds,
        "polars_max_threads": policy.polars_max_threads,
        "max_decoded_string_bytes": policy.max_decoded_string_bytes,
        "max_profile_json_bytes": policy.max_profile_json_bytes,
        "max_worker_request_bytes": policy.max_worker_request_bytes,
        "max_worker_response_bytes": policy.max_worker_response_bytes,
        "windows_process_memory_limit_bytes": policy.windows_process_memory_limit_bytes,
        "max_canonical_parquet_bytes": 134_217_728,
        "max_rows": 250_000,
        "max_columns": 256,
        "max_cells": 5_000_000,
    }


def _sample_parquet_and_schema(staging: Path) -> tuple[Path, dict[str, Any]]:
    pq = staging / "verified.parquet"
    pl.DataFrame({"a": ["1", "2"]}, schema={"a": pl.String()}, strict=True).write_parquet(
        pq, compression="zstd"
    )
    schema = CanonicalSchema(
        columns=(SchemaColumn(name="a", position=0, source_column_ref="column_1"),),
        source_format="csv",
        connector_version="2.2.0",
        canonical_version="canonical_v1",
        has_header=True,
        header_row_index=1,
        nullability_policy="all_nullable_string",
    ).to_canonical_dict()
    return pq, schema


def test_profiling_worker_timeout_cancellation_handshake_threads_and_memory_limit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    staging = tmp_path / "staging" / "prof_sup"
    staging.mkdir(parents=True)
    pq, schema = _sample_parquet_and_schema(staging)

    mod_dir = tmp_path / "sup_mods"
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join([str(_backend_src_dir()), str(mod_dir)]))

    # 1. Timeout confirms child OS exit
    _write_test_worker(
        mod_dir,
        "timeout_worker",
        f"""
import os, sys, time
from pathlib import Path
staging = Path(sys.argv[1]).parent
Path({json.dumps(str(tmp_path / "timeout.pid"))}).write_text(str(os.getpid()), encoding="utf-8")
release_path = staging / ".profiling_job_release"
while not release_path.is_file():
    time.sleep(0.01)
time.sleep(30.0)
""",
    )
    fast_pol = _profiling_policy_dict(ProductionProfilingPolicy(worker_deadline_seconds=1.5))
    pids: list[int] = []
    with pytest.raises(ProfilingTimeoutError):
        run_isolated_profiling_worker(
            parquet_path=pq,
            staging_dir=staging,
            expected_schema=schema,
            expected_row_count=2,
            semantic_configuration=SemanticProfilingConfiguration().to_canonical_dict(),
            profiling_policy=fast_pol,
            worker_module="timeout_worker",
            active_pids=pids,
        )
    assert len(pids) == 1
    assert not _pid_is_alive(pids[0])

    # 2. Request cancellation terminates child and confirms OS exit
    import threading

    cancel = threading.Event()
    _write_test_worker(
        mod_dir,
        "cancel_worker",
        f"""
import os, sys, time
from pathlib import Path
staging = Path(sys.argv[1]).parent
Path({json.dumps(str(tmp_path / "cancel.pid"))}).write_text(str(os.getpid()), encoding="utf-8")
release_path = staging / ".profiling_job_release"
while not release_path.is_file():
    time.sleep(0.01)
time.sleep(30.0)
""",
    )

    def _trigger_cancel(stage: str) -> None:
        if stage == "during_worker_running" and (tmp_path / "cancel.pid").is_file():
            cancel.set()

    with pytest.raises(ProfilingCancelledError):
        run_isolated_profiling_worker(
            parquet_path=pq,
            staging_dir=staging,
            expected_schema=schema,
            expected_row_count=2,
            semantic_configuration=SemanticProfilingConfiguration().to_canonical_dict(),
            profiling_policy=_profiling_policy_dict(ProductionProfilingPolicy()),
            cancel_event=cancel,
            worker_module="cancel_worker",
            fault_hook=_trigger_cancel,
        )
    c_pid = int((tmp_path / "cancel.pid").read_text(encoding="utf-8"))
    assert not _pid_is_alive(c_pid)

    # 3. Verify Polars effective thread pool size inside child + Job release handshake
    observed_file = tmp_path / "child_obs.json"
    _write_test_worker(
        mod_dir,
        "inspect_child_worker",
        f"""
import json, os, sys
from pathlib import Path
import polars as pl
from lighthouse_engine.infrastructure.connectors.worker_runner import main as real_main
rc = real_main()
Path({json.dumps(str(observed_file))}).write_text(
    json.dumps({{
        "polars_threads": pl.thread_pool_size(),
        "env_polars": os.environ.get("POLARS_MAX_THREADS"),
        "env_rayon": os.environ.get("RAYON_NUM_THREADS"),
        "release_exists": (Path(sys.argv[1]).parent / ".profiling_job_release").exists(),
    }}),
    encoding="utf-8",
)
raise SystemExit(rc)
""",
    )
    out = run_isolated_profiling_worker(
        parquet_path=pq,
        staging_dir=staging,
        expected_schema=schema,
        expected_row_count=2,
        semantic_configuration=SemanticProfilingConfiguration().to_canonical_dict(),
        profiling_policy=_profiling_policy_dict(ProductionProfilingPolicy(polars_max_threads=2)),
        worker_module="inspect_child_worker",
    )
    assert out.profile["profile_schema_version"] == EXTENDED_PROFILING_PROFILE_VERSION
    obs = json.loads(observed_file.read_text(encoding="utf-8"))
    assert obs["polars_threads"] == 2
    assert obs["env_polars"] == "2"
    assert obs["env_rayon"] == "2"
    assert obs["release_exists"] is True

    # 4. Windows Job Object enforced process memory limit (64 MiB limit blocks 160 MiB commit)
    if sys.platform == "win32":
        mem_mod = _write_test_worker(
            mod_dir,
            "mem_hog_worker",
            """
import json, sys, time
from pathlib import Path
req = Path(sys.argv[1])
res = Path(sys.argv[2])
release_path = req.parent / ".profiling_job_release"
while not release_path.is_file():
    time.sleep(0.01)
buf = bytearray(160 * 1024 * 1024)
res.write_text(json.dumps({"ok": True, "len": len(buf)}), encoding="utf-8")
""",
        )
        small_mem = _profiling_policy_dict(
            ProductionProfilingPolicy(windows_process_memory_limit_bytes=67_108_864)
        )
        with pytest.raises(ProfilingWorkerFailedError):
            run_isolated_profiling_worker(
                parquet_path=pq,
                staging_dir=staging,
                expected_schema=schema,
                expected_row_count=2,
                semantic_configuration=SemanticProfilingConfiguration().to_canonical_dict(),
                profiling_policy=small_mem,
                worker_module=mem_mod,
            )


# ---------------------------------------------------------------------------
# TASK 8: Exhaustive parent validation & strict IPC checks
# ---------------------------------------------------------------------------


def test_parent_rejects_malformed_ipc_duplicate_keys_nan_and_raw_value_leaks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    staging = tmp_path / "staging" / "prof_ipc"
    staging.mkdir(parents=True)
    pq, schema = _sample_parquet_and_schema(staging)
    mod_dir = tmp_path / "ipc_mods"
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join([str(_backend_src_dir()), str(mod_dir)]))

    # Duplicate keys rejected by _strict_json_object
    dup_mod = _write_test_worker(
        mod_dir,
        "dup_json_worker",
        """
import sys
from pathlib import Path
Path(sys.argv[2]).write_text('{"ok": true, "ok": false}', encoding="utf-8")
""",
    )
    with pytest.raises(ProfilingWorkerFailedError):
        run_isolated_profiling_worker(
            parquet_path=pq,
            staging_dir=staging,
            expected_schema=schema,
            expected_row_count=2,
            semantic_configuration=SemanticProfilingConfiguration().to_canonical_dict(),
            profiling_policy=_profiling_policy_dict(ProductionProfilingPolicy()),
            worker_module=dup_mod,
        )

    # Non-zero exit code even with ok=true rejected
    nz_mod = _write_test_worker(
        mod_dir,
        "nonzero_ok_worker",
        """
import json, sys
from pathlib import Path
Path(sys.argv[2]).write_text(json.dumps({"ok": True, "profile": {}}), encoding="utf-8")
raise SystemExit(2)
""",
    )
    with pytest.raises(ProfilingWorkerFailedError):
        run_isolated_profiling_worker(
            parquet_path=pq,
            staging_dir=staging,
            expected_schema=schema,
            expected_row_count=2,
            semantic_configuration=SemanticProfilingConfiguration().to_canonical_dict(),
            profiling_policy=_profiling_policy_dict(ProductionProfilingPolicy()),
            worker_module=nz_mod,
        )

    # Oversized IPC response rejected
    big_mod = _write_test_worker(
        mod_dir,
        "oversized_ipc_worker",
        """
import json, sys
from pathlib import Path
Path(sys.argv[2]).write_text(json.dumps({"ok": True, "pad": "a" * 5000}), encoding="utf-8")
""",
    )
    tiny_resp = _profiling_policy_dict(ProductionProfilingPolicy(max_worker_response_bytes=1024))
    with pytest.raises(ProfilingWorkerFailedError):
        run_isolated_profiling_worker(
            parquet_path=pq,
            staging_dir=staging,
            expected_schema=schema,
            expected_row_count=2,
            semantic_configuration=SemanticProfilingConfiguration().to_canonical_dict(),
            profiling_policy=tiny_resp,
            worker_module=big_mod,
        )

    # Generate one genuine valid payload, then test targeted semantic/structural corruptions
    valid_out = run_isolated_profiling_worker(
        parquet_path=pq,
        staging_dir=staging,
        expected_schema=schema,
        expected_row_count=2,
        semantic_configuration=SemanticProfilingConfiguration().to_canonical_dict(),
        profiling_policy=_profiling_policy_dict(ProductionProfilingPolicy()),
    )
    base_payload = valid_out.profile
    fp = SemanticProfilingConfiguration().fingerprint()

    def _mutate(fn: Any) -> dict[str, Any]:
        clone = copy.deepcopy(base_payload)
        fn(clone)
        return clone

    bad_payloads = [
        _mutate(lambda p: p.__setitem__("profile_schema_version", "v999")),
        _mutate(lambda p: p.__setitem__("algorithm_version", "bad_algo")),
        _mutate(lambda p: p["columns"][0].__setitem__("examples", ["secret"])),
        _mutate(lambda p: p["structural_profile"]["columns"][0].__setitem__("null_count", 99)),
        _mutate(lambda p: p["columns"][0]["numeric"].__setitem__("integer_candidate_count", 999)),
        _mutate(lambda p: p["columns"][0]["dates"].__setitem__("iso_date_shape_count", 1)),
        _mutate(
            lambda p: p["columns"][0]["cardinality_all_cells"].__setitem__(
                "singleton_value_count", 99
            )
        ),
        _mutate(
            lambda p: p["columns"][0]["frequency_distribution"][0].__setitem__(
                "represented_value_count", 99
            )
        ),
        _mutate(
            lambda p: p["columns"][0]["length_statistics"]["character_length_buckets"][
                0
            ].__setitem__("represented_value_count", 99)
        ),
        _mutate(lambda p: p["dataset_duplicates"].__setitem__("duplicate_groups", 42)),
        _mutate(lambda p: p["columns"][0]["boolean"].__setitem__("ratio", float("nan"))),
    ]
    for idx, bad in enumerate(bad_payloads):
        with pytest.raises(ProfilingInvalidResultError, match=".+"):
            _validate_extended_profile_payload(
                bad,
                expected_rows=2,
                expected_columns=("a",),
                configuration_fingerprint=fp,
            )
        assert idx >= 0


# ---------------------------------------------------------------------------
# TASK 9 & 10: Migration, cross-dataset ownership & ambiguous commit recovery
# ---------------------------------------------------------------------------


def test_migration_head_ownership_constraints_and_downgrade_roundtrip(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_mig_313")
    cfg.initialize_workspace()
    db_path = get_database_path(cfg)
    alembic_cfg = build_alembic_config(db_path)

    # Upgrade to e4a1b2c3d4e5 first and populate Dataset A + Dataset B
    command.upgrade(alembic_cfg, "e4a1b2c3d4e5")
    now = dt.datetime.now(dt.UTC)
    eng_old = create_sqlite_engine(db_path)
    try:
        with eng_old.begin() as conn:
            for ds_suffix in ("a", "b"):
                conn.execute(
                    text(
                        "INSERT INTO datasets (id, name, created_at_utc, updated_at_utc) "
                        "VALUES (:id, :name, :ts, :ts)"
                    ),
                    {"id": f"ds_{ds_suffix}", "name": f"DS {ds_suffix}", "ts": now.isoformat()},
                )
                conn.execute(
                    text(
                        "INSERT INTO artifacts (id, dataset_id, category, relative_path, "
                        "sha256_hex, byte_size, created_at_utc) VALUES "
                        "(:art_src, :ds, 'source_snapshot', :p_src, :sha, 10, :ts), "
                        "(:art_can, :ds, 'canonical_dataset', :p_can, :sha, 20, :ts)"
                    ),
                    {
                        "art_src": f"art_src_{ds_suffix}",
                        "art_can": f"art_can_{ds_suffix}",
                        "ds": f"ds_{ds_suffix}",
                        "p_src": f"snapshots/ds_{ds_suffix}/s.csv",
                        "p_can": f"outputs/ds_{ds_suffix}/canonical/c.parquet",
                        "sha": ds_suffix * 64,
                        "ts": now.isoformat(),
                    },
                )
                conn.execute(
                    text(
                        "INSERT INTO source_snapshots (id, dataset_id, source_artifact_id, "
                        "original_filename, source_format, sha256_hex, byte_size, created_at_utc) "
                        "VALUES (:snap, :ds, :art_src, 's.csv', 'csv', :sha, 10, :ts)"
                    ),
                    {
                        "snap": f"snap_{ds_suffix}",
                        "ds": f"ds_{ds_suffix}",
                        "art_src": f"art_src_{ds_suffix}",
                        "sha": ds_suffix * 64,
                        "ts": now.isoformat(),
                    },
                )
                conn.execute(
                    text(
                        "INSERT INTO connector_materializations ("
                        "id, dataset_id, source_snapshot_id, source_artifact_id, source_sha256_hex, "
                        "derived_artifact_id, derived_sha256_hex, derived_byte_size, "
                        "connector_version, canonical_version, source_format, config_fingerprint, "
                        "config_json, schema_fingerprint, schema_json, provenance_json, "
                        "diagnostics_json, row_count, column_count, status, error_code, "
                        "created_at_utc, completed_at_utc) VALUES ("
                        ":mat, :ds, :snap, :art_src, :sha, :art_can, :sha, 20, "
                        "'2.2.0', 'canonical_v1', 'csv', :sha, '{}', :sha, '{}', '{}', '[]', "
                        "1, 1, 'succeeded', NULL, :ts, :ts)"
                    ),
                    {
                        "mat": f"mat_{ds_suffix}",
                        "ds": f"ds_{ds_suffix}",
                        "snap": f"snap_{ds_suffix}",
                        "art_src": f"art_src_{ds_suffix}",
                        "art_can": f"art_can_{ds_suffix}",
                        "sha": ds_suffix * 64,
                        "ts": now.isoformat(),
                    },
                )
            p_bytes = b'{"ok":true}'
            conn.execute(
                text(
                    "INSERT INTO profiling_records ("
                    "id, dataset_id, source_snapshot_id, materialization_id, canonical_artifact_id, "
                    "canonical_artifact_sha256, canonical_schema_fingerprint, "
                    "configuration_fingerprint, algorithm_version, result_schema_version, "
                    "profile_identity_fingerprint, profile_json, profile_result_sha256, "
                    "profile_byte_size, created_at_utc) VALUES ("
                    "'prof_a', 'ds_a', 'snap_a', 'mat_a', 'art_can_a', :sha, :sha, :sha, "
                    "'polars_full_extended_aggregate_v1', 'extended_profile_v1', :sha, :pjson, "
                    ":psha, :plen, :ts)"
                ),
                {
                    "sha": "a" * 64,
                    "pjson": p_bytes.decode("utf-8"),
                    "psha": hashlib.sha256(p_bytes).hexdigest(),
                    "plen": len(p_bytes),
                    "ts": now.isoformat(),
                },
            )
    finally:
        dispose_engine(eng_old)

    # Upgrade to head (a7b8c9d0e1f2): preserves existing rows & enforces composite FKs
    assert upgrade_database_to_head(db_path) == "g4b5c6d7e8f9"
    assert get_expected_head_revision(db_path) == "g4b5c6d7e8f9"

    eng_head = create_sqlite_engine(db_path)
    try:
        sf_head = sessionmaker(bind=eng_head, autoflush=False, expire_on_commit=False)
        with eng_head.connect() as conn:
            assert int(conn.execute(text("PRAGMA foreign_keys")).scalar_one()) == 1
            assert conn.execute(text("PRAGMA foreign_key_check")).fetchall() == []
            assert (
                int(conn.execute(text("SELECT COUNT(*) FROM profiling_records")).scalar_one()) == 1
            )

            # Raw SQL cross-dataset FK violations MUST fail at SQLite level
            cross_cases = [
                ("prof_bad_art", "ds_a", "snap_a", "mat_a", "art_can_b"),
                ("prof_bad_snap", "ds_a", "snap_b", "mat_a", "art_can_a"),
                ("prof_bad_mat", "ds_a", "snap_a", "mat_b", "art_can_a"),
            ]
            for pid, ds, snap, mat, art in cross_cases:
                with pytest.raises(IntegrityError):
                    conn.execute(
                        text(
                            "INSERT INTO profiling_records ("
                            "id, dataset_id, source_snapshot_id, materialization_id, "
                            "canonical_artifact_id, canonical_artifact_sha256, "
                            "canonical_schema_fingerprint, configuration_fingerprint, "
                            "algorithm_version, result_schema_version, "
                            "profile_identity_fingerprint, profile_json, profile_result_sha256, "
                            "profile_byte_size, created_at_utc) VALUES ("
                            ":pid, :ds, :snap, :mat, :art, :sha, :sha, :sha, "
                            "'polars_full_extended_aggregate_v1', 'extended_profile_v1', :pid_fp, "
                            "'{}', :sha, 2, :ts)"
                        ),
                        {
                            "pid": pid,
                            "ds": ds,
                            "snap": snap,
                            "mat": mat,
                            "art": art,
                            "sha": "a" * 64,
                            "pid_fp": hashlib.sha256(pid.encode()).hexdigest(),
                            "ts": now.isoformat(),
                        },
                    )

        # Application repository ALSO rejects cross-dataset ownership cleanly
        bad_rec = ProfilingRecord(
            id=ProfileId("prof_repo_cross"),
            dataset_id=DatasetId("ds_a"),
            source_snapshot_id=SnapshotId("snap_a"),
            materialization_id=MaterializationId("mat_b"),
            canonical_artifact_id=ArtifactId("art_can_b"),
            canonical_artifact_sha256="b" * 64,
            canonical_schema_fingerprint="b" * 64,
            configuration_fingerprint="c" * 64,
            algorithm_version="polars_full_extended_aggregate_v1",
            result_schema_version=EXTENDED_PROFILING_PROFILE_VERSION,
            profile_identity_fingerprint="1" * 64,
            profile_json="{}",
            profile_result_sha256=hashlib.sha256(b"{}").hexdigest(),
            profile_byte_size=2,
            created_at_utc=now,
        )
        with pytest.raises(DataIntegrityError):
            insert_profile_record_tx(sf_head, record=bad_rec)
    finally:
        dispose_engine(eng_head)

    # Safe downgrade f1a2b3c4d5e6 -> e4a1b2c3d4e5 keeps prof_a
    command.downgrade(alembic_cfg, "e4a1b2c3d4e5")
    # Downgrade e4a1b2c3d4e5 -> d7f1a2b3c4d5 REFUSES while profiling_records non-empty
    with pytest.raises(RuntimeError, match="Refusing to downgrade"):
        command.downgrade(alembic_cfg, "d7f1a2b3c4d5")

    eng_del = create_sqlite_engine(db_path)
    try:
        with eng_del.begin() as conn:
            conn.execute(text("DELETE FROM profiling_records"))
    finally:
        dispose_engine(eng_del)

    command.downgrade(alembic_cfg, "d7f1a2b3c4d5")
    assert upgrade_database_to_head(db_path) == "g4b5c6d7e8f9"


def test_ambiguous_profile_commit_pre_and_post_commit_failures(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _cfg(tmp_path, "ws_ambiguous")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        headers = _mut_headers(client)
        _, _, mat_id = _ingest_and_materialize(client, headers=headers, idem_key="idem-ambig")

        # Scenario A: DB raises before committing -> zero rows persisted
        def _fail_before_commit(
            sf: Any, *, record: ProfilingRecord
        ) -> tuple[ProfilingRecord, bool]:
            raise ServiceUnavailableError("Simulated SQLite write interruption before commit.")

        monkeypatch.setattr(app_profiling, "insert_profile_record_tx", _fail_before_commit)
        with pytest.raises(ServiceUnavailableError):
            execute_manual_profile_sync(
                cfg,
                app.state.session_factory,
                materialization_id=MaterializationId(mat_id),
            )
        monkeypatch.undo()

        with session_scope(app.state.session_factory) as session:
            assert int(session.scalar(select(func.count(ProfilingRecordORM.id))) or 0) == 0

        # Scenario B: DB commits cleanly, then caller receives lost-ack exception
        real_insert = app_profiling.insert_profile_record_tx

        def _commit_then_fail(sf: Any, *, record: ProfilingRecord) -> tuple[ProfilingRecord, bool]:
            real_insert(sf, record=record)
            raise ServiceUnavailableError("Simulated ambiguous lost-commit ack.")

        monkeypatch.setattr(app_profiling, "insert_profile_record_tx", _commit_then_fail)
        recovered = execute_manual_profile_sync(
            cfg,
            app.state.session_factory,
            materialization_id=MaterializationId(mat_id),
        )
        monkeypatch.undo()
        assert recovered.reused is False
        assert not [p for p in cfg.layout.staging_dir.glob("prof_*") if p.is_dir()]

        with session_scope(app.state.session_factory) as session:
            assert int(session.scalar(select(func.count(ProfilingRecordORM.id))) or 0) == 1

        replay = execute_manual_profile_sync(
            cfg,
            app.state.session_factory,
            materialization_id=MaterializationId(mat_id),
        )
        assert replay.reused is True
        assert replay.record.id == recovered.record.id


# ---------------------------------------------------------------------------
# TASK 11, 12, 14: Exact deletion, resource/Unicode limits, concurrency & pagination
# ---------------------------------------------------------------------------


def test_deletion_stale_plan_exact_profile_deletion_and_active_deletion_blocks_profiling(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_del_prof")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        h = _mut_headers(client)
        ds_a, _, mat_a = _ingest_and_materialize(
            client, headers=h, filename="a.csv", idem_key="idem-del-a", dataset_name="Dataset A"
        )
        ds_b, _, mat_b = _ingest_and_materialize(
            client, headers=h, filename="b.csv", idem_key="idem-del-b", dataset_name="Dataset B"
        )

        p_a1 = client.post(
            f"/api/v1/materializations/{mat_a}/profiles",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        p_b1 = client.post(
            f"/api/v1/materializations/{mat_b}/profiles",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        assert p_a1.status_code == 201 and p_b1.status_code == 201
        prof_b_id = str(p_b1.json()["profile_id"])

        # Plan 1 covers A with 1 profile; creating a 2nd config profile makes plan 1 stale
        plan1 = client.get(f"/api/v1/datasets/{ds_a}/deletion-plan").json()
        assert plan1["impact"]["profile_record_count"] == 1
        auth1 = client.post(
            f"/api/v1/datasets/{ds_a}/deletion-authorization",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": plan1["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        )
        assert auth1.status_code == 200
        tok1 = str(auth1.json()["confirmation_token"])

        p_a2 = client.post(
            f"/api/v1/materializations/{mat_a}/profiles",
            headers={**h, "Content-Type": "application/json"},
            json={"max_scientific_exponent_analysis": 50},
        )
        assert p_a2.status_code == 201

        stale_exec = client.post(
            f"/api/v1/datasets/{ds_a}/deletion-execution",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": plan1["plan_fingerprint"],
                "confirmation_token": tok1,
                "explicit_confirmation": True,
            },
        )
        assert stale_exec.status_code == 409
        assert stale_exec.json()["error"]["code"] == "STALE_DELETION_PLAN"

        # Active/recovery-blocked deletion state blocks profiling execution, history & detail
        plan2 = client.get(f"/api/v1/datasets/{ds_a}/deletion-plan").json()
        assert plan2["impact"]["profile_record_count"] == 2
        auth2 = client.post(
            f"/api/v1/datasets/{ds_a}/deletion-authorization",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": plan2["plan_fingerprint"],
                "explicit_confirmation": True,
            },
        ).json()

        # Simulate active deletion operation in DB to verify active-deletion gates
        with session_scope(app.state.session_factory) as session:
            now = dt.datetime.now(dt.UTC)
            session.add(
                DeletionOperationORM(
                    id="del_active_prof_gate",
                    dataset_id=ds_a,
                    plan_fingerprint=plan2["plan_fingerprint"],
                    auth_nonce_sha256="1" * 64,
                    auth_token_sha256="2" * 64,
                    status="staging",
                    eligibility="eligible",
                    staging_relpath="staging/del_del_active_prof_gate",
                    expected_snapshot_count=1,
                    expected_ingestion_count=1,
                    expected_materialization_count=1,
                    expected_artifact_count=2,
                    deleted_snapshot_count=0,
                    deleted_ingestion_count=0,
                    deleted_materialization_count=0,
                    deleted_artifact_count=0,
                    purged_file_count=0,
                    missing_file_count=0,
                    restored_file_count=0,
                    metadata_committed=False,
                    error_code=None,
                    created_at_utc=now,
                    updated_at_utc=now,
                    completed_at_utc=None,
                )
            )
            session.flush()

        assert (
            client.post(
                f"/api/v1/materializations/{mat_a}/profiles",
                headers={**h, "Content-Type": "application/json"},
                json={},
            ).status_code
            == 409
        )
        assert client.get(f"/api/v1/materializations/{mat_a}/profiles").status_code == 409
        assert client.get(f"/api/v1/profiles/{p_a1.json()['profile_id']}").status_code == 409

        with session_scope(app.state.session_factory) as session:
            session.execute(text("DELETE FROM deletion_operations WHERE id='del_active_prof_gate'"))

        # Execute real deletion of Dataset A
        exec_ok = client.post(
            f"/api/v1/datasets/{ds_a}/deletion-execution",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expected_plan_fingerprint": plan2["plan_fingerprint"],
                "confirmation_token": auth2["confirmation_token"],
                "explicit_confirmation": True,
            },
        )
        assert exec_ok.status_code == 200
        assert client.get(f"/api/v1/profiles/{p_a1.json()['profile_id']}").status_code == 404
        assert client.get(f"/api/v1/profiles/{p_a2.json()['profile_id']}").status_code == 404
        assert client.get(f"/api/v1/profiles/{prof_b_id}").status_code == 200


def test_unicode_max_column_envelope_decoded_preflight_pagination_and_lock_conflicts(
    tmp_path: Path,
) -> None:
    cfg = _cfg(
        tmp_path,
        "ws_bounds",
        production_profiling_policy=ProductionProfilingPolicy(max_decoded_string_bytes=200_000),
    )
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        h = _mut_headers(client)

        # 256 Unicode columns (~small values) succeed inside 1 MiB JSON & 1.5 MiB IPC
        uni_cols = [f"col_αβγ_{i:03d}" for i in range(256)]
        row_vals = [f"v{i}" for i in range(256)]
        uni_csv = (",".join(uni_cols) + "\n" + ",".join(row_vals) + "\n").encode("utf-8")
        _, _, mat_uni = _ingest_and_materialize(
            client, headers=h, filename="uni256.csv", csv_bytes=uni_csv, idem_key="idem-uni256"
        )
        p_uni = client.post(
            f"/api/v1/materializations/{mat_uni}/profiles",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        assert p_uni.status_code == 201, p_uni.text
        assert p_uni.json()["profile_byte_size"] <= 1_048_576

        # Multi-config + marker order normalization + keyset pagination
        cfg1 = client.post(
            f"/api/v1/materializations/{mat_uni}/profiles",
            headers={**h, "Content-Type": "application/json"},
            json={"potential_missing_markers": ["N/A", "NA"]},
        )
        cfg1_reordered = client.post(
            f"/api/v1/materializations/{mat_uni}/profiles",
            headers={**h, "Content-Type": "application/json"},
            json={"potential_missing_markers": ["NA", "N/A"]},
        )
        assert cfg1.status_code == 201
        assert cfg1_reordered.status_code == 200
        assert cfg1_reordered.json()["reused"] is True
        assert cfg1_reordered.json()["profile_id"] == cfg1.json()["profile_id"]

        cfg2 = client.post(
            f"/api/v1/materializations/{mat_uni}/profiles",
            headers={**h, "Content-Type": "application/json"},
            json={"max_scientific_exponent_analysis": 99},
        )
        assert cfg2.status_code == 201

        page1 = client.get(f"/api/v1/materializations/{mat_uni}/profiles?limit=2")
        assert page1.status_code == 200
        j1 = page1.json()
        assert len(j1["items"]) == 2
        assert j1["next_cursor"] is not None
        page2 = client.get(
            f"/api/v1/materializations/{mat_uni}/profiles?limit=2&cursor={j1['next_cursor']}"
        )
        assert page2.status_code == 200
        j2 = page2.json()
        assert len(j2["items"]) == 1
        assert j2["next_cursor"] is None
        seen_ids = {item["profile_id"] for item in j1["items"]} | {
            item["profile_id"] for item in j2["items"]
        }
        assert len(seen_ids) == 3

        assert (
            client.get(f"/api/v1/materializations/{mat_uni}/profiles?cursor=malformed").status_code
            == 400
        )
        assert client.get("/api/v1/profiles/prof_does_not_exist").status_code == 404

        # High-compression CSV > 200_000 decoded bytes triggers worker preflight failure cleanly
        big_csv = ("txt\n" + ("A" * 1024 + "\n") * 250).encode("utf-8")
        _, _, mat_big = _ingest_and_materialize(
            client, headers=h, filename="big_decoded.csv", csv_bytes=big_csv, idem_key="idem-bigdec"
        )
        big_resp = client.post(
            f"/api/v1/materializations/{mat_big}/profiles",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        assert big_resp.status_code == 413

        # Active workspace lock conflict across profiling, ingestion, preview, and deletion
        with WorkspaceIngestionLock(
            cfg.layout, operation_id="op_hold_lock", conflict_on_same_key=False
        ):
            assert (
                client.post(
                    f"/api/v1/materializations/{mat_uni}/profiles",
                    headers={**h, "Content-Type": "application/json"},
                    json={"max_scientific_exponent_analysis": 123},
                ).status_code
                == 409
            )
            assert client.get(f"/api/v1/materializations/{mat_uni}/preview").status_code == 409
            assert (
                client.post(
                    "/api/v1/datasets/ingest",
                    content=b"a\n1\n",
                    headers={
                        **h,
                        "Content-Type": "application/octet-stream",
                        "X-Lighthouse-Filename": "busy.csv",
                        "Idempotency-Key": "idem-busy-lock",
                    },
                ).status_code
                == 409
            )
