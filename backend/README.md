# Lighthouse Engine (`backend`)

Production Python backend package (`lighthouse-engine`, importable as `lighthouse_engine`) for Lighthouse.

## Current Scope (Parts 1.1–1.3 + Parts 2.1–2.3)

- Minimal domain identifiers, enums, read-model pagination contracts (`metadata.py`), UTF-8 truncation & authoritative provenance mapping (`previews.py`), and transition invariants (`lighthouse_engine.domain`)
- Structured application errors including `PREVIEW_BUSY` (`lighthouse_engine.errors`)
- Explicit workspace and local network configuration including `IngestionPolicy`, `ConnectorResourcePolicy`, `PreviewResourcePolicy`, and `trusted_origins` (`lighthouse_engine.config`)
- Safe workspace path containment (`lighthouse_engine.infrastructure.paths`)
- Privacy-conscious allowlisted logging (`lighthouse_engine.infrastructure.logging`)
- SQLite `WAL` / `FULL` persistence, Alembic migrations (`6e11cee40bf5` -> `2a4f9d7c1b08` -> `8b3c1e9f4a12`), bounded O(1) registry/history window queries (`queries.py`), metadata CRUD, SHA-256 + Level 1 presence + Level 2 canonical Parquet verification, CSV/XLSX envelope validation, preservation-first CSV/XLSX canonical Parquet connectors and bounded `pl.nth` preview scanner (`polars`), supervised subprocess isolation, and startup crash reconciliation (`lighthouse_engine.infrastructure.database`, `lighthouse_engine.infrastructure.storage`, `lighthouse_engine.infrastructure.connectors`)
- Application foundation inspection, streaming ingestion, connector materialization, read-only metadata registry/history services, and size-budgeted Parquet preview orchestration (`lighthouse_engine.application`)
- FastAPI HTTP transport foundation, secure ingestion, connector, metadata registry, and bounded preview APIs (`/api/v1/health`, `/api/v1/health/ready`, `/api/v1/system/info`, `/api/v1/security/mutation-token`, `POST /api/v1/datasets/ingest`, `GET /api/v1/source-snapshots/{snapshot_id}/connector-info`, `POST /api/v1/source-snapshots/{snapshot_id}/materialize`, `GET /api/v1/datasets`, `GET /api/v1/datasets/{dataset_id}`, `GET /api/v1/datasets/{dataset_id}/snapshots`, `GET /api/v1/source-snapshots/{snapshot_id}`, `GET /api/v1/source-snapshots/{snapshot_id}/materializations`, `GET /api/v1/materializations/{materialization_id}`, `GET /api/v1/materializations/{materialization_id}/schema`, `GET /api/v1/materializations/{materialization_id}/preview`, `/openapi.json`, `/docs`) (`lighthouse_engine.api`)

Dataset deletion (`Part 2.4`), profiling, transformations, quarantine, and dataset/upload/preview UI (`Phase 3+`) are **not implemented yet**. See [docs/architecture/API_FOUNDATION.md](../docs/architecture/API_FOUNDATION.md), [docs/architecture/PERSISTENCE_FOUNDATION.md](../docs/architecture/PERSISTENCE_FOUNDATION.md), [docs/architecture/SECURE_INGESTION.md](../docs/architecture/SECURE_INGESTION.md), [docs/architecture/DATA_CONNECTORS.md](../docs/architecture/DATA_CONNECTORS.md), [docs/architecture/DATASET_MANAGEMENT.md](../docs/architecture/DATASET_MANAGEMENT.md), and [docs/architecture/DATA_PREVIEWS.md](../docs/architecture/DATA_PREVIEWS.md) for details.

## Prerequisites & Commands

Prerequisites: `uv` and `uv`-managed Python `3.12.16` (pinned in `.python-version`).

Run all commands from `backend/`:

```powershell
# Verify lockfile and synchronize isolated backend virtual environment
uv lock --check
uv sync --locked

# Verify installed package import and Python version
uv run --locked python --version
uv run --locked python -c "import lighthouse_engine; print(lighthouse_engine.__file__)"

# Launch local development server (loopback 127.0.0.1:8000, access log disabled)
uv run --locked uvicorn lighthouse_engine.api.app:create_app --factory --host 127.0.0.1 --port 8000 --no-access-log

# Run production foundation and API tests
uv run --locked pytest -q

# Run Ruff lint/format checks and Mypy static type checking
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy

# Inspect or apply Alembic migrations using LIGHTHOUSE_WORKSPACE (defaults to OS data dir)
uv run --locked alembic current
uv run --locked alembic upgrade head
```
