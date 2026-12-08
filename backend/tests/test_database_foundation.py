"""Automated tests for Lighthouse SQLite engine, Alembic migrations, and persistence."""

from __future__ import annotations

import datetime as dt
import os
import subprocess
import sys
from pathlib import Path

import pytest
from alembic import command
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.exc import IntegrityError

from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.identifiers import ArtifactId, DatasetId, SnapshotId
from lighthouse_engine.errors import DataIntegrityError, InvalidInputError, StateConflictError
from lighthouse_engine.infrastructure.database import (
    ArtifactORM,
    DatasetORM,
    SourceSnapshotORM,
    build_alembic_config,
    create_artifact,
    create_dataset,
    create_session_factory,
    create_source_snapshot,
    create_sqlite_engine,
    dispose_engine,
    get_artifact,
    get_database_path,
    get_dataset,
    get_expected_head_revision,
    get_source_snapshot,
    get_sqlite_url,
    initialize_database,
    inspect_database_readiness,
    list_dataset_metadata,
    session_scope,
    upgrade_database_to_head,
    verify_sqlite_pragmas,
)


def _cfg(tmp_path: Path, name: str = "ws") -> AppConfig:
    return AppConfig.from_env(workspace_override=tmp_path / name, environment="test")


def test_importing_database_package_has_no_filesystem_side_effects(tmp_path: Path) -> None:
    """Verify importing database infrastructure creates no SQLite files or dirs."""
    ws = tmp_path / "never_created"
    env = {**os.environ, "LIGHTHOUSE_WORKSPACE": str(ws)}
    proc = subprocess.run(  # noqa: S603
        [sys.executable, "-c", "import lighthouse_engine.infrastructure.database"],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert not ws.exists()


def test_database_path_derivation_and_sqlite_pragmas(tmp_path: Path) -> None:
    """Verify DB path inside metadata/ and per-connection FK/WAL/FULL/busy_timeout PRAGMAs."""
    cfg = _cfg(tmp_path)
    cfg.initialize_workspace()
    db_path = get_database_path(cfg)
    assert db_path == cfg.layout.metadata_dir / "lighthouse.sqlite3"
    assert not db_path.exists()

    engine = create_sqlite_engine(db_path)
    try:
        p1 = verify_sqlite_pragmas(engine)
        p2 = verify_sqlite_pragmas(engine)
        for pragmas in (p1, p2):
            assert pragmas["foreign_keys"] == 1
            assert pragmas["journal_mode"] == "wal"
            assert pragmas["synchronous"] in (2, "FULL")
            assert pragmas["busy_timeout_ms"] >= 5000
    finally:
        dispose_engine(engine)


def test_alembic_upgrade_repeat_reopen_and_disposable_downgrade(tmp_path: Path) -> None:
    """Verify Alembic head revision, idempotent upgrade, reopen, and round-trip downgrade."""
    cfg = _cfg(tmp_path)
    cfg.initialize_workspace()
    db_path = get_database_path(cfg)
    expected_head = get_expected_head_revision(db_path)

    # Readiness must be read-only and must not create DB before initialize_database
    readiness_before = inspect_database_readiness(cfg, None)
    assert readiness_before.database_status == "not_initialized"
    assert readiness_before.schema_status == "not_initialized"
    assert not db_path.exists()

    rev1 = upgrade_database_to_head(db_path)
    rev2 = upgrade_database_to_head(db_path)
    assert rev1 == expected_head
    assert rev2 == expected_head

    engine, _factory = initialize_database(cfg)
    try:
        with engine.connect() as conn:
            tables = set(inspect(conn).get_table_names())
        assert {"alembic_version", "datasets", "artifacts", "source_snapshots"}.issubset(tables)
        state = inspect_database_readiness(cfg, engine)
        assert state.database_status == "ok"
        assert state.schema_status == "ok"
        assert state.current_revision == expected_head
    finally:
        dispose_engine(engine)

    # Disposable downgrade base -> upgrade head round-trip
    alembic_cfg = build_alembic_config(db_path)
    command.downgrade(alembic_cfg, "base")
    engine_after_down = create_sqlite_engine(db_path)
    try:
        with engine_after_down.connect() as conn:
            tables_down = set(inspect(conn).get_table_names())
        assert "datasets" not in tables_down
        assert "artifacts" not in tables_down
        assert "source_snapshots" not in tables_down
    finally:
        dispose_engine(engine_after_down)

    upgrade_database_to_head(db_path)
    engine_reup = create_sqlite_engine(db_path)
    try:
        assert inspect_database_readiness(cfg, engine_reup).schema_status == "ok"
    finally:
        dispose_engine(engine_reup)


def test_upgrade_refuses_unexpected_tables_and_unknown_revision(tmp_path: Path) -> None:
    """Verify controlled startup refusal without dropping unexpected SQLite state."""
    cfg_tables = _cfg(tmp_path, "unexpected_tables")
    cfg_tables.initialize_workspace()
    db_tables = get_database_path(cfg_tables)
    raw1 = create_engine(get_sqlite_url(db_tables))
    try:
        with raw1.begin() as conn:
            conn.execute(text("CREATE TABLE foreign_user_data (id INTEGER PRIMARY KEY, val TEXT)"))
            conn.execute(text("INSERT INTO foreign_user_data (id, val) VALUES (1, 'keep_me')"))
    finally:
        raw1.dispose()

    with pytest.raises(DataIntegrityError):
        upgrade_database_to_head(db_tables)

    # Verify original table survived untouched
    verify_raw1 = create_engine(get_sqlite_url(db_tables))
    try:
        with verify_raw1.connect() as conn:
            row = conn.execute(text("SELECT val FROM foreign_user_data WHERE id = 1")).scalar_one()
            assert row == "keep_me"
    finally:
        verify_raw1.dispose()

    cfg_rev = _cfg(tmp_path, "unknown_rev")
    cfg_rev.initialize_workspace()
    db_rev = get_database_path(cfg_rev)
    raw2 = create_engine(get_sqlite_url(db_rev))
    try:
        with raw2.begin() as conn:
            conn.execute(text("CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL)"))
            conn.execute(text("INSERT INTO alembic_version (version_num) VALUES ('deadbeef1234')"))
    finally:
        raw2.dispose()

    with pytest.raises(DataIntegrityError):
        upgrade_database_to_head(db_rev)

    engine_rev = create_sqlite_engine(db_rev)
    try:
        readiness = inspect_database_readiness(cfg_rev, engine_rev)
        assert readiness.database_status == "ok"
        assert readiness.schema_status == "incompatible_schema"
    finally:
        dispose_engine(engine_rev)


def test_persistence_crud_constraints_timestamps_and_rollback(tmp_path: Path) -> None:
    """Verify CRUD round-trip, UTC timestamps, composite FK ownership, and rollback isolation."""
    cfg = _cfg(tmp_path, "crud")
    cfg.initialize_workspace()
    engine, _ = initialize_database(cfg)
    factory = create_session_factory(engine)
    now = dt.datetime(2026, 4, 15, 10, 30, 0, tzinfo=dt.timezone(dt.timedelta(hours=5, minutes=30)))

    try:
        ds1 = DatasetId("ds_01")
        ds2 = DatasetId("ds_02")
        art1 = ArtifactId("art_01")
        art2 = ArtifactId("art_02")
        snap1 = SnapshotId("snap_01")

        # Committed unit of work across dataset -> artifact -> snapshot
        with session_scope(factory) as session:
            d1 = create_dataset(session, dataset_id=ds1, name="Synthetic Donations", now_utc=now)
            create_dataset(session, dataset_id=ds2, name="Other Dataset", now_utc=now)
            a1 = create_artifact(
                session,
                artifact_id=art1,
                dataset_id=ds1,
                category="source_snapshot",
                relative_path="snapshots/ds_01/art_01.csv",
                sha256_hex="a" * 64,
                byte_size=128,
                now_utc=now,
            )
            a2 = create_artifact(
                session,
                artifact_id=art2,
                dataset_id=ds2,
                category="source_snapshot",
                relative_path="snapshots/ds_02/art_02.csv",
                sha256_hex="b" * 64,
                byte_size=0,
                now_utc=now,
            )
            s1 = create_source_snapshot(
                session,
                snapshot_id=snap1,
                dataset_id=ds1,
                source_artifact_id=art1,
                original_filename="donations_q1.csv",
                source_format="csv",
                sha256_hex="a" * 64,
                byte_size=128,
                now_utc=now,
            )
            assert d1.created_at_utc.tzinfo == dt.UTC
            assert d1.created_at_utc == dt.datetime(2026, 4, 15, 5, 0, 0, tzinfo=dt.UTC)
            assert a1.byte_size == 128
            assert a2.byte_size == 0
            assert s1.source_artifact_id == art1

        # Read back after closing write session
        with session_scope(factory) as read_session:
            assert get_dataset(read_session, ds1) is not None
            assert get_dataset(read_session, DatasetId("ds_missing")) is None
            assert get_artifact(read_session, art1) is not None
            assert get_source_snapshot(read_session, snap1) is not None
            bundle = list_dataset_metadata(read_session, ds1)
            assert bundle is not None
            assert bundle.dataset.id == ds1
            assert [a.id for a in bundle.artifacts] == [art1]
            assert [s.id for s in bundle.snapshots] == [snap1]

        # Duplicate PK raises StateConflictError without leaking SQL/values
        with pytest.raises(StateConflictError) as dup_exc:
            with session_scope(factory) as session:
                create_dataset(session, dataset_id=ds1, name="SECRET_SQL_VAL", now_utc=now)
        assert "SECRET_SQL_VAL" not in dup_exc.value.public_message
        assert "INSERT" not in dup_exc.value.public_message

        # Cross-dataset artifact reference rejected by application guard
        with pytest.raises(DataIntegrityError):
            with session_scope(factory) as session:
                create_source_snapshot(
                    session,
                    snapshot_id=SnapshotId("snap_cross"),
                    dataset_id=ds1,
                    source_artifact_id=art2,
                    original_filename="cross.csv",
                    source_format="csv",
                    sha256_hex="b" * 64,
                    byte_size=0,
                    now_utc=now,
                )

        # Raw ORM bypass also blocked by composite SQLite FK (fk_snapshots_artifact_same_dataset)
        with pytest.raises(IntegrityError):
            with session_scope(factory) as session:
                session.add(
                    SourceSnapshotORM(
                        id="snap_raw_cross",
                        dataset_id=ds1.value,
                        source_artifact_id=art2.value,
                        original_filename="raw.csv",
                        source_format="csv",
                        sha256_hex="b" * 64,
                        byte_size=0,
                        created_at_utc=now.astimezone(dt.UTC),
                    )
                )

        # Negative byte_size rejected by domain validation and DB check constraint
        with pytest.raises(InvalidInputError):
            with session_scope(factory) as session:
                create_artifact(
                    session,
                    artifact_id=ArtifactId("art_neg"),
                    dataset_id=ds1,
                    category="source_snapshot",
                    relative_path="snapshots/ds_01/art_neg.csv",
                    sha256_hex="c" * 64,
                    byte_size=-1,
                    now_utc=now,
                )

        with pytest.raises(IntegrityError):
            with session_scope(factory) as session:
                session.add(
                    ArtifactORM(
                        id="art_raw_neg",
                        dataset_id=ds1.value,
                        category="source_snapshot",
                        relative_path="snapshots/ds_01/art_raw_neg.csv",
                        sha256_hex="c" * 64,
                        byte_size=-5,
                        created_at_utc=now.astimezone(dt.UTC),
                    )
                )

        # Explicit exception inside session_scope rolls back all work in that unit of work
        with pytest.raises(RuntimeError, match="abort"):
            with session_scope(factory) as session:
                create_dataset(
                    session,
                    dataset_id=DatasetId("ds_rolled_back"),
                    name="Should Roll Back",
                    now_utc=now,
                )
                raise RuntimeError("abort")

        with session_scope(factory) as verify_session:
            assert get_dataset(verify_session, DatasetId("ds_rolled_back")) is None
            assert verify_session.get(DatasetORM, "ds_rolled_back") is None
    finally:
        dispose_engine(engine)


def test_workspace_database_isolation(tmp_path: Path) -> None:
    """Verify two separate workspaces use separate SQLite DBs without cross-contamination."""
    cfg_a = _cfg(tmp_path, "ws_a")
    cfg_b = _cfg(tmp_path, "ws_b")
    cfg_a.initialize_workspace()
    cfg_b.initialize_workspace()

    engine_a, _ = initialize_database(cfg_a)
    engine_b, _ = initialize_database(cfg_b)
    now = dt.datetime.now(dt.UTC)

    try:
        fac_a = create_session_factory(engine_a)
        fac_b = create_session_factory(engine_b)
        with session_scope(fac_a) as sa:
            create_dataset(sa, dataset_id=DatasetId("ds_only_a"), name="A", now_utc=now)
        with session_scope(fac_b) as sb:
            assert get_dataset(sb, DatasetId("ds_only_a")) is None
    finally:
        dispose_engine(engine_a)
        dispose_engine(engine_b)
