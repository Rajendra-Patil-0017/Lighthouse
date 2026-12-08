"""Automated tests for EXP-04E/F crash-safe publication, child crash, and reconciliation."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import polars as pl
import pytest

from experiments.publication import (
    FAILURE_BOUNDARIES,
    InjectedCrashError,
    PublicationIntegrityError,
    get_accessible_latest_output,
    init_publication_schema,
    open_reliability_db,
    publish_dataframe_run,
    reconcile_publication_state,
)


def _setup_workspace(tmp_path: Path) -> tuple[Path, Path]:
    ws = tmp_path / "pub_ws"
    db_path = ws / "meta.sqlite"
    init_publication_schema(db_path)
    conn = open_reliability_db(db_path)
    try:
        conn.execute("INSERT INTO datasets VALUES ('ds1', 'synth', 'snapshots/ds1/raw.csv')")
        conn.execute("INSERT INTO shared_pipelines VALUES ('p1', 'donations')")
        conn.commit()
    finally:
        conn.close()
    return ws, db_path


def test_publication_no_overwrite_and_all_exception_boundaries(tmp_path: Path) -> None:
    """Verify baseline publish, duplicate/existing rejection, and 8 exception boundaries."""
    ws, db_path = _setup_workspace(tmp_path)
    df1 = pl.DataFrame({"donation_id": ["000001"], "amount": ["500.00"]})
    base = publish_dataframe_run(
        workspace=ws,
        db_path=db_path,
        dataset_id="ds1",
        pipeline_id="p1",
        run_id="run_base",
        df=df1,
    )
    assert base["state"] == "SUCCEEDED"

    # Duplicate run_id and existing destination directory are blocked
    with pytest.raises(PublicationIntegrityError):
        publish_dataframe_run(
            workspace=ws,
            db_path=db_path,
            dataset_id="ds1",
            pipeline_id="p1",
            run_id="run_base",
            df=df1,
        )

    preexisting_dir = ws / "outputs" / "ds1" / "run_preexisting"
    preexisting_dir.mkdir(parents=True)
    with pytest.raises(PublicationIntegrityError):
        publish_dataframe_run(
            workspace=ws,
            db_path=db_path,
            dataset_id="ds1",
            pipeline_id="p1",
            run_id="run_preexisting",
            df=df1,
        )

    df2 = pl.DataFrame({"donation_id": ["000002"], "amount": ["999.00"]})
    for idx, boundary in enumerate(FAILURE_BOUNDARIES, start=1):
        if boundary == "during_reconciliation":
            with pytest.raises(InjectedCrashError):
                reconcile_publication_state(ws, db_path, fail_at=boundary)
            reconcile_publication_state(ws, db_path)
            continue

        run_id = f"run_exc_{idx}"
        with pytest.raises(InjectedCrashError):
            publish_dataframe_run(
                workspace=ws,
                db_path=db_path,
                dataset_id="ds1",
                pipeline_id="p1",
                run_id=run_id,
                df=df2,
                fail_at=boundary,
            )
        reconcile_publication_state(ws, db_path)
        latest = get_accessible_latest_output(ws, db_path, "ds1")
        expected = run_id if boundary == "after_sqlite_commit_before_return" else "run_base"
        assert latest is not None
        assert latest["accessible"] is True
        assert latest["run_id"] == expected


def test_abrupt_child_termination_recovery_and_corrupt_artifact_detection(
    tmp_path: Path,
) -> None:
    """Verify real os._exit child termination recovery, idempotency, and corruption checks."""
    ws, db_path = _setup_workspace(tmp_path)
    publish_dataframe_run(
        workspace=ws,
        db_path=db_path,
        dataset_id="ds1",
        pipeline_id="p1",
        run_id="run_base",
        df=pl.DataFrame({"donation_id": ["000001"], "amount": ["500.00"]}),
    )

    # 1. Abrupt exit AFTER file publish BEFORE SQLite commit -> must NOT promote orphan
    cfg_orphan = json.dumps(
        {
            "workspace": str(ws),
            "db_path": str(db_path),
            "dataset_id": "ds1",
            "pipeline_id": "p1",
            "run_id": "run_orphan_crash",
            "fail_at": "after_publish_before_sqlite_commit",
        }
    )
    p1 = subprocess.run(  # noqa: S603
        [sys.executable, "-m", "experiments.publication", "--crash-pub", cfg_orphan],
        capture_output=True,
        timeout=15,
        check=False,
    )
    assert p1.returncode == 99

    rec1 = reconcile_publication_state(ws, db_path)
    assert "run_orphan_crash" in rec1["marked_interrupted"]
    assert "outputs/ds1/run_orphan_crash/output.parquet" in rec1["quarantined_orphans"]
    # Idempotency check
    rec2 = reconcile_publication_state(ws, db_path)
    assert rec2 == {
        "removed_staging": [],
        "marked_interrupted": [],
        "invalidated_outputs": [],
        "quarantined_orphans": [],
    }
    latest1 = get_accessible_latest_output(ws, db_path, "ds1")
    assert latest1 is not None and latest1["run_id"] == "run_base"

    # 2. Abrupt exit AFTER SQLite commit BEFORE normal return -> artifact remains valid
    cfg_commit = json.dumps(
        {
            "workspace": str(ws),
            "db_path": str(db_path),
            "dataset_id": "ds1",
            "pipeline_id": "p1",
            "run_id": "run_commit_crash",
            "fail_at": "after_sqlite_commit_before_return",
        }
    )
    p2 = subprocess.run(  # noqa: S603
        [sys.executable, "-m", "experiments.publication", "--crash-pub", cfg_commit],
        capture_output=True,
        timeout=15,
        check=False,
    )
    assert p2.returncode == 99
    reconcile_publication_state(ws, db_path)
    latest2 = get_accessible_latest_output(ws, db_path, "ds1")
    assert latest2 is not None and latest2["accessible"] is True
    assert latest2["run_id"] == "run_commit_crash"

    # 3. Corrupt committed output -> reconciliation flags MISSING_OR_CORRUPT
    committed_file = ws / latest2["output_relpath"]
    committed_file.write_bytes(b"CORRUPTED")
    rec_corrupt = reconcile_publication_state(ws, db_path)
    assert rec_corrupt["invalidated_outputs"] == ["run_commit_crash"]
    after_corrupt = get_accessible_latest_output(ws, db_path, "ds1")
    assert after_corrupt is not None and after_corrupt["accessible"] is False
