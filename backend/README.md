# Lighthouse Engine (`backend`)

Production Python backend package (`lighthouse-engine`, importable as `lighthouse_engine`) for Lighthouse.

## Current Scope (Parts 1.1–1.3 + Parts 2.1–2.4.3 + Part 3.1 + Part 3.2 + Parts 3.3.1–3.3.3)

- Minimal domain identifiers (`DatasetId`, `SnapshotId`, `MaterializationId`, `ProfileId`, `AssessmentId`, `DeletionOperationId`, ...), enums, read-model pagination contracts (`metadata.py`), UTF-8 truncation & authoritative provenance mapping (`previews.py`), non-destructive deletion planning & HMAC confirmation tokens (`deletion.py`), structural/semantic/extended profiling contracts & payload verification (`profiling.py`), versioned quality assessment foundation (`quality.py`) and deterministic expectation evaluation, serialization, digest, & 3-layer result validation (`quality_evaluation.py`), safe transformation foundation contracts (`transformations.py`: 6-operation registry, pre-cast numeric/date/boolean guards, `transformed_tabular_v1` schema, conservation accounting, lineage, execution identity, and future authorization binding), and transition invariants (`lighthouse_engine.domain`)
- Structured application errors including `PREVIEW_BUSY`, `DELETION_BUSY`, `DELETION_BLOCKED`, `STALE_DELETION_PLAN`, `INVALID_DELETION_AUTHORIZATION`, `PROFILING_BUSY`, `PROFILING_TIMEOUT`, `PROFILING_CANCELLED`, `PROFILING_INVALID_RESULT`, `PROFILING_RESOURCE_LIMIT_EXCEEDED`, `PROFILING_WORKER_FAILED`, `PROFILE_INTEGRITY_FAILED`, `QUALITY_ASSESSMENT_RESOURCE_LIMIT_EXCEEDED`, `QUALITY_ASSESSMENT_BUSY`, `QUALITY_ASSESSMENT_CANCELLED`, and `QUALITY_ASSESSMENT_INTEGRITY_FAILED` (`lighthouse_engine.errors`)
- Explicit workspace and local network configuration including `IngestionPolicy`, `ConnectorResourcePolicy`, `PreviewResourcePolicy`, `DeletionPlanningPolicy`, `StructuralProfilingPolicy`, `ProductionProfilingPolicy`, `QualityAssessmentPolicy`, and `trusted_origins` (`lighthouse_engine.config`)
- Safe workspace path containment (`lighthouse_engine.infrastructure.paths`)
- Privacy-conscious allowlisted logging (`lighthouse_engine.infrastructure.logging`)
- SQLite `WAL` / `FULL` persistence, Alembic migrations (`6e11cee40bf5` -> `2a4f9d7c1b08` -> `8b3c1e9f4a12` -> `c4e9a1f2b803` -> `d7f1a2b3c4d5` -> `e4a1b2c3d4e5` -> `f1a2b3c4d5e6` -> `a7b8c9d0e1f2`), bounded O(1) registry/history window & deletion dependency queries (`queries.py`), immutable quality assessment repository (`quality_assessment_repository.py`), metadata CRUD, SHA-256 + Level 1 presence & deletion ownership + Level 2 canonical Parquet verification, CSV/XLSX envelope validation, preservation-first CSV/XLSX canonical Parquet connectors, bounded `pl.nth` preview scanner, full-dataset structural/semantic/extended Polars profilers & internal 6-operation Polars transformation executor (`infrastructure/profiling.py`, `infrastructure/transformations.py`), supervised subprocess isolation with Win32 Job Object limits (`KILL_ON_CLOSE` + `PROCESS_MEMORY`), durable deletion journal recovery, and startup crash reconciliation (`lighthouse_engine.infrastructure.database`, `lighthouse_engine.infrastructure.storage`, `lighthouse_engine.infrastructure.connectors`)
- Application foundation inspection, streaming ingestion, connector materialization, read-only metadata registry/history services, size-budgeted Parquet preview orchestration, crash-safe deletion execution & recovery, supervised manual production profiling, and Level-2-verified quality assessment execution & paginated retrieval (`lighthouse_engine.application`)
- FastAPI HTTP transport foundation, secure ingestion, connector, metadata registry, bounded preview, deletion planning/authorization/execution, manual profiling, and quality assessment APIs (`/api/v1/health`, `/api/v1/health/ready`, `/api/v1/system/info`, `/api/v1/security/mutation-token`, `POST /api/v1/datasets/ingest`, `GET /api/v1/source-snapshots/{snapshot_id}/connector-info`, `POST /api/v1/source-snapshots/{snapshot_id}/materialize`, `GET /api/v1/datasets`, `GET /api/v1/datasets/{dataset_id}`, `GET /api/v1/datasets/{dataset_id}/snapshots`, `GET /api/v1/datasets/{dataset_id}/deletion-plan`, `POST /api/v1/datasets/{dataset_id}/deletion-authorization`, `POST /api/v1/datasets/{dataset_id}/deletion-execution`, `GET /api/v1/deletion-operations/{operation_id}`, `GET /api/v1/source-snapshots/{snapshot_id}`, `GET /api/v1/source-snapshots/{snapshot_id}/materializations`, `GET /api/v1/materializations/{materialization_id}`, `GET /api/v1/materializations/{materialization_id}/schema`, `GET /api/v1/materializations/{materialization_id}/preview`, `POST /api/v1/materializations/{materialization_id}/profiles`, `GET /api/v1/materializations/{materialization_id}/profiles`, `GET /api/v1/profiles/{profile_id}`, `POST /api/v1/profiles/{profile_id}/assessments`, `GET /api/v1/profiles/{profile_id}/assessments`, `GET /api/v1/quality-assessments/{assessment_id}`, `GET /api/v1/quality-assessments/{assessment_id}/observations`, `GET /api/v1/quality-assessments/{assessment_id}/outcomes`, `/openapi.json`, `/docs`) (`lighthouse_engine.api`)

The `Part 3.1` Data Profiling Engine (`3.1.1`–`3.1.4`), `Part 3.2` Quality Assessment (`3.2.1`–`3.2.3`, accepted for Windows scope), `Part 3.3.1` Safe Transformation Foundation (`domain/transformations.py`, COMPLETE — accepted with documented Windows development scope warnings), `Part 3.3.2` internal column/value execution (`infrastructure/transformations.py`, COMPLETE — accepted with documented Windows development scope warnings), and `Part 3.3.3` internal exact casting/deduplication (`infrastructure/transformations.py`, COMPLETE — accepted with documented Windows development scope warnings) are in place. Persistent transformation execution/APIs/artifact publication (`3.3.4`), `Part 3.4+` (recommendations, pipelines), and frontend profiling/quality/transformation UI (`Part 6.1`) remain **not implemented**. See [docs/architecture/API_FOUNDATION.md](../docs/architecture/API_FOUNDATION.md), [docs/architecture/PERSISTENCE_FOUNDATION.md](../docs/architecture/PERSISTENCE_FOUNDATION.md), [docs/architecture/SECURE_INGESTION.md](../docs/architecture/SECURE_INGESTION.md), [docs/architecture/DATA_CONNECTORS.md](../docs/architecture/DATA_CONNECTORS.md), [docs/architecture/DATASET_MANAGEMENT.md](../docs/architecture/DATASET_MANAGEMENT.md), [docs/architecture/DATA_PREVIEWS.md](../docs/architecture/DATA_PREVIEWS.md), [docs/architecture/DATASET_DELETION.md](../docs/architecture/DATASET_DELETION.md), [docs/architecture/DATA_PROFILING.md](../docs/architecture/DATA_PROFILING.md), [docs/architecture/DATA_QUALITY_ASSESSMENT.md](../docs/architecture/DATA_QUALITY_ASSESSMENT.md), and [docs/architecture/DATA_TRANSFORMATIONS.md](../docs/architecture/DATA_TRANSFORMATIONS.md).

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
