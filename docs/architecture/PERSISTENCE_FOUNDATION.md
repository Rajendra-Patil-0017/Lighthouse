# Lighthouse Persistence & Artifact Storage Foundation (`Part 1.3` + `Parts 2.1–2.4.3` + `Part 3.1` + `Part 3.2.3`)

> **Scope notice:** Parts 1.3, 2.1–2.4.3, 3.1, and 3.2.3 establish the production SQLite engine, Alembic migrations (`6e11cee40bf5` -> `2a4f9d7c1b08` -> `8b3c1e9f4a12` -> `c4e9a1f2b803` -> `d7f1a2b3c4d5` -> `e4a1b2c3d4e5` -> `f1a2b3c4d5e6` -> `a7b8c9d0e1f2`), relational metadata models (including `profiling_records` and `quality_assessment_records`), bounded registry/history windows, workspace artifact storage, integrity utilities, exclusive staging, durable deletion journals, exact-token replay evidence, startup reconciliation, and crash-safe execution. See [DATASET_DELETION.md](DATASET_DELETION.md), [DATA_PROFILING.md](DATA_PROFILING.md), and [DATA_QUALITY_ASSESSMENT.md](DATA_QUALITY_ASSESSMENT.md). Phase 3.3+ transformation/pipeline/UI workflows remain **not implemented**.

## 1. Metadata vs. Artifact Division

Lighthouse keeps relational metadata inside SQLite and stores bulk files on the workspace filesystem under explicit ownership rules:

```mermaid
flowchart LR
    SQL["SQLite (metadata/lighthouse.sqlite3)<br/>WAL + synchronous=FULL + foreign_keys=ON"] ---|metadata rows| TABLES["datasets, artifacts, source_snapshots"]
    FS["Workspace Subdirectories<br/>(snapshots/, staging/, outputs/, quarantine/, ...)"] ---|immutable bytes| BYTES["Opaque-ID file paths + SHA-256 verification"]
```

- **SQLite** persists metadata, opaque ownership references, byte sizes, SHA-256 digests, and ISO-8601 UTC timestamps—never raw spreadsheet rows or large binary blobs.
- **Filesystem** holds immutable artifact payloads at portable relative paths derived solely from validated opaque identifiers (e.g., `snapshots/<dataset_id>/<artifact_id>.<ext>`).

## 2. SQLite Configuration & PRAGMA Policy

- **Database file path**: `<workspace_root>/metadata/lighthouse.sqlite3` (`get_database_path(config)`). Importing modules or constructing `AppConfig` never creates the database file.
- **Connection settings** (`create_sqlite_engine`):
  - Synchronous SQLAlchemy 2.x `Engine` (`sqlite:///<posix_path>`) with `connect_args={"timeout": 5.0}`.
  - Per-connection `connect` listener explicitly executes and verifies:
    - `PRAGMA foreign_keys = ON` (mandatory; fails startup if disabled)
    - `PRAGMA synchronous = FULL` (protects committed WAL frames from process termination)
    - `PRAGMA busy_timeout = 5000`
    - `PRAGMA journal_mode = WAL` (mandatory; fails startup if unavailable)
- **Pool disposal**: FastAPI lifespan `finally` block calls `dispose_engine()` (`app.state.db_disposed = True`) so pooled connections and WAL handles close cleanly on shutdown.
- **Process crash vs. power-loss honesty**: `WAL` + `synchronous=FULL` guarantees SQLite transactional integrity across normal shutdowns and abrupt worker exits without claiming hardware write-cache power-loss immunity.

## 3. Alembic Migration Strategy

- **Configuration**: `backend/alembic.ini` (`script_location = migrations`, `prepend_sys_path = src`, `path_separator = os`), `backend/migrations/env.py` (toggling `PRAGMA foreign_keys = OFF` outside SQLAlchemy autobegin for SQLite batch rebuilds + post-migration `PRAGMA foreign_key_check`), `backend/migrations/script.py.mako`. Revisions are `6e11cee40bf5`, `2a4f9d7c1b08`, `8b3c1e9f4a12`, `c4e9a1f2b803`, `d7f1a2b3c4d5`, `e4a1b2c3d4e5`, `f1a2b3c4d5e6` (composite same-dataset/ownership foreign keys for `profiling_records`), and current head `a7b8c9d0e1f2` (`quality_assessment_records` with composite ownership foreign keys and `uq_profiling_records_ownership`). See [SECURE_INGESTION.md](SECURE_INGESTION.md), [DATA_CONNECTORS.md](DATA_CONNECTORS.md), [DATASET_DELETION.md](DATASET_DELETION.md), [DATA_PROFILING.md](DATA_PROFILING.md), and [DATA_QUALITY_ASSESSMENT.md](DATA_QUALITY_ASSESSMENT.md).
- **Startup policy** (`upgrade_database_to_head` / `initialize_database`):
  - Empty / nonexistent database or cleanly downgraded empty `alembic_version` upgrades deterministically to `head`.
  - Unknown tables without `alembic_version`, or an `alembic_version` row not matching any known revision, raise `DataIntegrityError` immediately without dropping, overwriting, or resetting the existing SQLite file.
- **Readiness isolation**: `GET /api/v1/health/ready` uses read-only `inspect_database_readiness()`, returning `200 ready` only when `configuration`, `workspace`, `database`, and `schema` are all `"ok"`, and `503 not_ready` otherwise—never auto-creating or migrating the database on a health probe.

## 4. Minimal Initial Metadata Schema

```mermaid
erDiagram
    datasets ||--o{ artifacts : owns
    datasets ||--o{ source_snapshots : contains
    artifacts ||--o{ source_snapshots : backs

    datasets {
        string id PK
        string name
        string created_at_utc
        string updated_at_utc
    }
    artifacts {
        string id PK
        string dataset_id FK
        string category
        string relative_path UK
        string sha256_hex
        integer byte_size
        string created_at_utc
    }
    source_snapshots {
        string id PK
        string dataset_id FK
        string source_artifact_id FK
        string original_filename
        string source_format
        string sha256_hex
        integer byte_size
        string created_at_utc
    }
```

- **Integrity constraints**:
  - `artifacts`: `PK(id)`, `FK(dataset_id -> datasets.id ON DELETE RESTRICT)`, `UNIQUE(relative_path)`, `UNIQUE(id, dataset_id)` (`uq_artifacts_id_dataset`), `CHECK(byte_size >= 0)`, `CHECK(category IN (...))`.
  - `source_snapshots`: `PK(id)`, `FK(dataset_id -> datasets.id ON DELETE RESTRICT)`, composite `FK((source_artifact_id, dataset_id) -> artifacts(id, dataset_id) ON DELETE RESTRICT)` (`fk_snapshots_artifact_same_dataset`), `CHECK(byte_size >= 0)`, `CHECK(source_format IN ('csv', 'xlsx'))`.
  - **UTC timestamps**: Custom `UtcDateTime` SQLAlchemy `TypeDecorator` stores ISO-8601 UTC strings and restores timezone-aware `datetime.UTC` objects.
  - **Composite cross-dataset defense**: Even if application code is bypassed, SQLite rejects creating a `source_snapshot` referencing an `artifact` owned by a different `dataset_id`.

## 5. Transaction Boundaries & Safe Errors

- **Caller-owned units of work**: `session_factory` (`autoflush=False`, `expire_on_commit=False`) and `session_scope(factory)` manage `commit()` / `rollback()` / `close()` once per unit of work. Repository helpers (`create_dataset`, `create_artifact`, `create_source_snapshot`, `get_*`, `list_dataset_metadata`) call `session.flush()` only and never commit internally.
- **Privacy-safe error translation**: `IntegrityError` and `SQLAlchemyError` map cleanly to `StateConflictError`, `DataIntegrityError`, or `ServiceUnavailableError` without exposing raw SQL statements, table/column values, or private filesystem paths in public messages.

## 6. Artifact Path Containment, Exclusive Writes & SHA-256 Integrity

- **Portable opaque paths**: `build_owned_artifact_relative_path()` builds relative paths exclusively from validated opaque IDs and validated lowercase extensions—user-supplied display names or filenames are never used as filesystem paths.
- **Active categories**: `SOURCE_SNAPSHOT` (`snapshots/<dataset_id>/<artifact_id>.<ext>`) and `CANONICAL_DATASET` (`outputs/<dataset_id>/canonical/<artifact_id>.parquet`), plus reserved future categories (`PROCESSED_OUTPUT`, `QUARANTINE`, `STAGING`, `ORPHAN`, `PREVIEW`) in `RESERVED_FUTURE_CATEGORIES`.
- **Containment & Windows case safety**: `resolve_owned_artifact_path()` validates containment via `resolve_contained_path()` and checks existing workspace entries pre-resolution (`_assert_no_case_collision`) to prevent NTFS/APFS case-insensitive collisions (e.g., `ds_Case` vs. `ds_case`).
- **Atomic no-overwrite writes**: `write_exclusive_artifact_bytes()` opens new files with `os.O_CREAT | os.O_EXCL | os.O_WRONLY` (`os.O_BINARY` when present) and `os.fsync(fd)`, raising `StateConflictError` on any existing path without clobbering.
- **Bounded SHA-256 integrity**: `compute_file_integrity()` reads files in fixed `65536`-byte chunks (never loading large files into RAM), and `verify_file_integrity()` returns explicit `IntegrityStatus` states (`VALID`, `MISSING`, `SIZE_MISMATCH`, `CHECKSUM_MISMATCH`, `INACCESSIBLE`).

## 7. Known Boundaries & Deferred Capabilities

- **Windows/macOS TOCTOU & POSIX lock note**: Exclusive `O_CREAT | O_EXCL` prevents file clobbering, and `WAL` + `busy_timeout` handles bounded single-host concurrency, while unprivileged Windows sandboxes cannot run OS symlink/junction integration tests.
- **Scope distinction (`Parts 2.1–2.3.1`)**: Registry and history list queries run at `integrity_check_level = "none"` (database only), single-entity detail routes run bounded Level 1 presence/byte-size/parity checks (`inspect_artifact_level1_presence` / `inspect_committed_snapshot_presence`) without disk hashing, and Level 2 full streaming SHA-256 hashing over one kept-open descriptor (`open_verified_source_snapshot`) is reserved for parsing/materialization and future preview reads. See [DATASET_MANAGEMENT.md](DATASET_MANAGEMENT.md).
- **Deferred to Parts 2.3.2–5**: Bounded Parquet row previews (`Part 2.3.2`), dataset deletion (`Part 2.4`), pipeline versioning tables, execution lifecycle state tables, recovery approvals, and quarantine records (`Part 2.1` raw ingestion and `Part 2.2` derived Parquet materialization are documented in [SECURE_INGESTION.md](SECURE_INGESTION.md) and [DATA_CONNECTORS.md](DATA_CONNECTORS.md)).
