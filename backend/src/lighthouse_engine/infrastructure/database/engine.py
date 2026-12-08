"""SQLAlchemy engine, per-connection SQLite PRAGMAs, and session lifecycle."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from sqlalchemy import Engine, create_engine, event, text
from sqlalchemy.orm import Session, sessionmaker

from lighthouse_engine.config import AppConfig
from lighthouse_engine.errors import ServiceUnavailableError

DEFAULT_BUSY_TIMEOUT_MS = 5000
DbSessionFactory = sessionmaker[Session]


def get_database_path(config: AppConfig) -> Path:
    """Return the workspace-derived SQLite database file path without creating it."""
    return config.layout.metadata_dir / "lighthouse.sqlite3"


def get_sqlite_url(db_path: Path) -> str:
    """Build a SQLAlchemy SQLite URL from an absolute path."""
    return f"sqlite:///{db_path.resolve().as_posix()}"


def create_sqlite_engine(
    db_path: Path,
    *,
    busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS,
) -> Engine:
    """Construct a synchronous SQLite engine enforcing FK, WAL, and FULL durability."""
    if not db_path.is_absolute():
        raise ServiceUnavailableError("Database path must be absolute.")

    engine = create_engine(
        get_sqlite_url(db_path),
        connect_args={"timeout": busy_timeout_ms / 1000.0},
        echo=False,
        future=True,
    )

    @event.listens_for(engine, "connect")
    def _configure_sqlite_connection(dbapi_conn: Any, _conn_record: Any) -> None:
        cursor = dbapi_conn.cursor()
        try:
            cursor.execute("PRAGMA foreign_keys = ON")
            cursor.execute("PRAGMA synchronous = FULL")
            cursor.execute(f"PRAGMA busy_timeout = {int(busy_timeout_ms)}")
            cursor.execute("PRAGMA journal_mode = WAL")
            mode_row = cursor.fetchone()
            fk_row = cursor.execute("PRAGMA foreign_keys").fetchone()
        except sqlite3.DatabaseError as exc:
            raise ServiceUnavailableError(
                "SQLite connection initialization failed.",
                internal_detail=type(exc).__name__,
            ) from exc
        finally:
            cursor.close()

        if fk_row is None or fk_row[0] != 1:
            raise ServiceUnavailableError("SQLite foreign_keys enforcement could not be enabled.")
        if mode_row is None or str(mode_row[0]).lower() != "wal":
            raise ServiceUnavailableError("SQLite WAL journal mode could not be enabled.")

    return engine


def create_session_factory(engine: Engine) -> sessionmaker[Session]:
    """Create a session factory with explicit commit/rollback boundaries."""
    return sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


@contextmanager
def session_scope(session_factory: sessionmaker[Session]) -> Iterator[Session]:
    """Provide a transactional SQLAlchemy session scope with guaranteed cleanup."""
    session = session_factory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def verify_sqlite_pragmas(engine: Engine) -> dict[str, Any]:
    """Inspect active SQLite PRAGMA settings on a fresh connection."""
    with engine.connect() as conn:
        fk = conn.execute(text("PRAGMA foreign_keys")).scalar_one()
        journal = conn.execute(text("PRAGMA journal_mode")).scalar_one()
        sync = conn.execute(text("PRAGMA synchronous")).scalar_one()
        timeout = conn.execute(text("PRAGMA busy_timeout")).scalar_one()
    return {
        "foreign_keys": int(fk),
        "journal_mode": str(journal).lower(),
        "synchronous": int(sync),
        "busy_timeout_ms": int(timeout),
    }


def dispose_engine(engine: Engine) -> None:
    """Dispose SQLAlchemy engine connection pool cleanly."""
    engine.dispose()
