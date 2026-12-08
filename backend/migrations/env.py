"""Alembic migration environment linked to Lighthouse SQLAlchemy metadata."""

from __future__ import annotations

from logging.config import fileConfig
from pathlib import Path

from alembic import context

from lighthouse_engine.config import AppConfig
from lighthouse_engine.infrastructure.database.engine import (
    create_sqlite_engine,
    dispose_engine,
    get_database_path,
    get_sqlite_url,
)
from lighthouse_engine.infrastructure.database.models import Base

config = context.config

if config.config_file_name is not None and config.attributes.get("configure_logger", True):
    fileConfig(config.config_file_name, disable_existing_loggers=False)

target_metadata = Base.metadata


def _resolve_db_path() -> Path:
    configured_url = config.get_main_option("sqlalchemy.url")
    if configured_url and configured_url.startswith("sqlite:///"):
        return Path(configured_url.removeprefix("sqlite:///"))
    app_cfg = AppConfig.from_env()
    return get_database_path(app_cfg)


def run_migrations_offline() -> None:
    """Run migrations in offline SQL-emission mode."""
    db_path = _resolve_db_path()
    context.configure(
        url=get_sqlite_url(db_path),
        target_metadata=target_metadata,
        literal_binds=True,
        render_as_batch=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Run migrations against an authorized SQLite workspace database."""
    db_path = _resolve_db_path()
    db_path.parent.mkdir(parents=True, exist_ok=True)
    engine = create_sqlite_engine(db_path)
    try:
        with engine.connect() as connection:
            context.configure(
                connection=connection,
                target_metadata=target_metadata,
                render_as_batch=True,
            )
            with context.begin_transaction():
                context.run_migrations()
    finally:
        dispose_engine(engine)


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
