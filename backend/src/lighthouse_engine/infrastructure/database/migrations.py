"""Authoritative Alembic migration verification and startup helpers."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from alembic import command
from alembic.config import Config as AlembicConfig
from alembic.script import ScriptDirectory
from sqlalchemy import Engine, inspect, text
from sqlalchemy.exc import SQLAlchemyError

from lighthouse_engine.config import AppConfig
from lighthouse_engine.errors import DataIntegrityError, ServiceUnavailableError
from lighthouse_engine.infrastructure.database.engine import (
    create_session_factory,
    create_sqlite_engine,
    dispose_engine,
    get_database_path,
    get_sqlite_url,
)


def _backend_root() -> Path:
    return Path(__file__).resolve().parents[4]


def build_alembic_config(db_path: Path) -> AlembicConfig:
    """Build an Alembic Config bound to the backend migrations directory and target SQLite DB."""
    root = _backend_root()
    alembic_ini = root / "alembic.ini"
    migrations_dir = root / "migrations"
    if not alembic_ini.is_file() or not migrations_dir.is_dir():
        raise ServiceUnavailableError("Alembic configuration directory is unavailable.")

    cfg = AlembicConfig(str(alembic_ini))
    cfg.set_main_option("script_location", str(migrations_dir))
    cfg.set_main_option("sqlalchemy.url", get_sqlite_url(db_path))
    return cfg


def get_expected_head_revision(db_path: Path) -> str:
    """Return the single expected head revision from the Alembic script directory."""
    cfg = build_alembic_config(db_path)
    script = ScriptDirectory.from_config(cfg)
    head = script.get_current_head()
    if head is None:
        raise ServiceUnavailableError("No Alembic head revision is defined.")
    return head


def get_known_revisions(db_path: Path) -> frozenset[str]:
    """Return all known Alembic revision IDs in the migration graph."""
    cfg = build_alembic_config(db_path)
    script = ScriptDirectory.from_config(cfg)
    return frozenset(rev.revision for rev in script.walk_revisions())


@dataclass(frozen=True, slots=True)
class DatabaseReadinessState:
    """Non-mutating database and schema readiness status."""

    database_status: str
    schema_status: str
    current_revision: str | None = None
    expected_revision: str | None = None


def inspect_database_readiness(config: AppConfig, engine: Engine | None) -> DatabaseReadinessState:
    """Read-only check of DB file existence, connectivity, and Alembic head revision."""
    db_path = get_database_path(config)
    if engine is None or not db_path.is_file():
        return DatabaseReadinessState(
            database_status="not_initialized",
            schema_status="not_initialized",
        )

    try:
        expected_head = get_expected_head_revision(db_path)
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
            tables = set(inspect(conn).get_table_names())
            if "alembic_version" not in tables:
                return DatabaseReadinessState(
                    database_status="ok",
                    schema_status="not_initialized",
                    expected_revision=expected_head,
                )
            revs = conn.execute(text("SELECT version_num FROM alembic_version")).scalars().all()
    except (SQLAlchemyError, ServiceUnavailableError):
        return DatabaseReadinessState(database_status="error", schema_status="error")

    if len(revs) != 1:
        return DatabaseReadinessState(
            database_status="ok",
            schema_status="incompatible_schema",
            expected_revision=expected_head,
        )
    current_rev = str(revs[0])
    if current_rev != expected_head:
        return DatabaseReadinessState(
            database_status="ok",
            schema_status="incompatible_schema",
            current_revision=current_rev,
            expected_revision=expected_head,
        )
    return DatabaseReadinessState(
        database_status="ok",
        schema_status="ok",
        current_revision=current_rev,
        expected_revision=expected_head,
    )


def upgrade_database_to_head(db_path: Path) -> str:
    """Safely upgrade empty or known-revision SQLite DB; refuse unexpected schemas."""
    expected_head = get_expected_head_revision(db_path)
    known = get_known_revisions(db_path)

    # Check existing schema before invoking Alembic so unexpected DBs are never overwritten
    if db_path.is_file():
        probe_engine = create_sqlite_engine(db_path)
        try:
            with probe_engine.connect() as conn:
                tables = set(inspect(conn).get_table_names())
                if tables and "alembic_version" not in tables:
                    raise DataIntegrityError(
                        "Existing database contains unexpected tables without Alembic history.",
                        context={"entity_type": "database"},
                    )
                if "alembic_version" in tables:
                    revs = (
                        conn.execute(text("SELECT version_num FROM alembic_version"))
                        .scalars()
                        .all()
                    )
                    if len(revs) == 0 and tables == {"alembic_version"}:
                        pass
                    elif len(revs) != 1 or revs[0] not in known:
                        raise DataIntegrityError(
                            "Existing database has an unsupported Alembic schema revision.",
                            context={"entity_type": "database"},
                        )
        except SQLAlchemyError as exc:
            raise ServiceUnavailableError(
                "Unable to inspect database migration state.",
                internal_detail=type(exc).__name__,
            ) from exc
        finally:
            dispose_engine(probe_engine)

    cfg = build_alembic_config(db_path)
    command.upgrade(cfg, "head")
    return expected_head


def initialize_database(config: AppConfig) -> tuple[Engine, object]:
    """Authorized startup helper: migrate to head safely and return (engine, session_factory)."""
    db_path = get_database_path(config)
    upgrade_database_to_head(db_path)
    engine = create_sqlite_engine(db_path)
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        session_factory = create_session_factory(engine)
    except Exception:
        dispose_engine(engine)
        raise
    return engine, session_factory
