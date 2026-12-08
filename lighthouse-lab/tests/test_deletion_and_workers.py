"""Automated tests for EXP-04G dataset deletion/privacy and EXP-04H worker isolation."""

from __future__ import annotations

from pathlib import Path

import pytest

from experiments.publication import (
    InjectedCrashError,
    UnsafePathError,
    delete_dataset_artifacts,
    init_publication_schema,
    open_reliability_db,
    run_isolated_worker,
)


def test_dataset_deletion_ownership_interruption_privacy_and_path_safety(tmp_path: Path) -> None:
    """Verify full dataset deletion, unrelated preservation, interrupted retry, and path guard."""
    ws = tmp_path / "del_ws"
    db_path = ws / "meta.sqlite"
    init_publication_schema(db_path)

    for ds in ("ds_target", "ds_keep"):
        (ws / "snapshots" / ds).mkdir(parents=True)
        (ws / "outputs" / ds / "v1").mkdir(parents=True)
        (ws / "quarantine" / ds).mkdir(parents=True)
        (ws / "previews" / ds).mkdir(parents=True)
        (ws / "snapshots" / ds / "SecretDonorFile.csv").write_text("SECRET_VAL", encoding="utf-8")
        (ws / "outputs" / ds / "v1" / "output.parquet").write_bytes(b"PAR1")

    conn = open_reliability_db(db_path)
    try:
        conn.execute("INSERT INTO shared_pipelines VALUES ('p_shared', 'shared_pipe')")
        conn.execute(
            "INSERT INTO datasets VALUES "
            "('ds_target', 'SecretDonorFile.csv', 'snapshots/ds_target/SecretDonorFile.csv')"
        )
        conn.execute(
            "INSERT INTO datasets VALUES "
            "('ds_keep', 'Keep.csv', 'snapshots/ds_keep/SecretDonorFile.csv')"
        )
        conn.execute(
            "INSERT INTO recovery_mappings VALUES ('map1', 'ds_target', '{\"secret\":\"amount\"}')"
        )
        conn.commit()
    finally:
        conn.close()

    # External path traversal rejected
    outside = tmp_path / "outside.txt"
    outside.write_text("do not delete", encoding="utf-8")
    with pytest.raises(UnsafePathError):
        delete_dataset_artifacts(
            workspace=ws,
            db_path=db_path,
            dataset_id="ds_target",
            external_paths=[outside],
        )
    assert outside.is_file()

    # Interrupted deletion after file removal -> resumable on retry
    with pytest.raises(InjectedCrashError):
        delete_dataset_artifacts(
            workspace=ws,
            db_path=db_path,
            dataset_id="ds_target",
            interrupt_after_files=True,
        )
    assert not (ws / "snapshots" / "ds_target").exists()

    res1 = delete_dataset_artifacts(workspace=ws, db_path=db_path, dataset_id="ds_target")
    assert res1["status"] == "DELETED"
    res2 = delete_dataset_artifacts(workspace=ws, db_path=db_path, dataset_id="ds_target")
    assert res2["status"] == "ALREADY_DELETED_OR_ABSENT"

    # Active DB state keeps unrelated dataset + shared pipeline, leaks zero target filenames/secrets
    conn2 = open_reliability_db(db_path)
    try:
        assert (
            conn2.execute("SELECT COUNT(*) FROM datasets WHERE dataset_id='ds_target'").fetchone()[
                0
            ]
            == 0
        )
        assert conn2.execute("SELECT COUNT(*) FROM recovery_mappings").fetchone()[0] == 0
        assert (
            conn2.execute("SELECT COUNT(*) FROM datasets WHERE dataset_id='ds_keep'").fetchone()[0]
            == 1
        )
        assert conn2.execute("SELECT COUNT(*) FROM shared_pipelines").fetchone()[0] == 1
        audit = conn2.execute("SELECT dataset_id, status FROM deletion_audit").fetchall()
        assert audit == [("ds_target", "DELETED")]
    finally:
        conn2.close()
    assert (ws / "snapshots" / "ds_keep" / "SecretDonorFile.csv").is_file()


def test_isolated_worker_outcomes(tmp_path: Path) -> None:
    """Verify parent handles success, failure, exception, timeout, kill, and bad exit-0."""
    assert run_isolated_worker(worker_dir=tmp_path / "w1", mode="success")["outcome"] == "SUCCESS"
    assert (
        run_isolated_worker(worker_dir=tmp_path / "w2", mode="structured_failure")["outcome"]
        == "STRUCTURED_FAILURE"
    )
    assert (
        run_isolated_worker(worker_dir=tmp_path / "w3", mode="unexpected_exception")["outcome"]
        == "NON_ZERO_EXIT"
    )
    assert (
        run_isolated_worker(worker_dir=tmp_path / "w4", mode="nonzero_exit")["outcome"]
        == "NON_ZERO_EXIT"
    )
    assert (
        run_isolated_worker(worker_dir=tmp_path / "w5", mode="timeout", timeout_seconds=0.4)[
            "outcome"
        ]
        == "TIMEOUT"
    )
    assert (
        run_isolated_worker(worker_dir=tmp_path / "w6", mode="abrupt_kill")["outcome"]
        == "ABRUPT_TERMINATION"
    )
    assert (
        run_isolated_worker(worker_dir=tmp_path / "w7", mode="exit0_missing_result")["outcome"]
        == "INVALID_RESPONSE"
    )
    assert (
        run_isolated_worker(worker_dir=tmp_path / "w8", mode="exit0_corrupt_json")["outcome"]
        == "INVALID_RESPONSE"
    )
