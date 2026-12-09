# Lighthouse Production Architecture (`Part 1.1` Foundation)

> **Implementation boundary:** Parts 1.1–1.4.4 (foundation backend, SQLite/Alembic persistence, and React/Vite frontend shell) plus Parts 2.1–2.2 (secure source snapshot ingestion and preservation-first CSV/XLSX canonical Parquet connectors) are implemented (`2.1`–`2.2` pending review). Dataset listing/previews (`Part 2.3`), deletion (`Part 2.4`), profiling, transformations, quarantine, pipeline execution (`Phase 3+`), and upload/preview UI (`Phase 6`, gated on `0/10` outreach) are **not implemented**.

## 1. Architectural Goals

- Guarantee zero silent data loss, zero silent financial truncation, and zero silent overwrites of previously published outputs.
- Support a zero-budget, local-first, single-user workflow operable on modest ~8 GB RAM hardware across Windows, Linux, and macOS.
- Maintain clear dependency separation without microservices, distributed queues, or speculative enterprise abstractions.

## 2. Selected Modular-Monolith Architecture & Dependency Direction

Lighthouse uses a single-process **modular monolith** (`backend/src/lighthouse_engine/`) paired with bounded subprocess execution for heavy/crash-isolated pipeline runs (future Parts 4.4 / 5.5).

```mermaid
flowchart TD
    UI["Presentation Layer (Future React/TS UI - Phase 1.4+)"] --> API["API Layer (Future FastAPI - Part 1.2)"]
    API --> APP["Application Layer (lighthouse_engine.application)"]
    APP --> DOM["Domain Layer (lighthouse_engine.domain)"]
    APP --> CFG["Configuration (lighthouse_engine.config)"]
    APP --> ERR["Structured Errors (lighthouse_engine.errors)"]
    APP --> INFRA["Infrastructure Layer (lighthouse_engine.infrastructure)"]
    INFRA --> DOM
    INFRA --> ERR
    DOM --> ERR
```

### Dependency Rules (Enforced by Automated Tests)

1. `domain` imports only Python stdlib and `lighthouse_engine.errors`—never `application`, `infrastructure`, `config`, FastAPI, SQLite, or Polars.
2. `application` coordinates use cases over `domain`, `config`, `errors`, and `infrastructure` without FastAPI transport types.
3. `infrastructure` owns concrete filesystem containment, structured logging, and (in future parts) SQLite, Polars/Parquet, and worker subprocesses.
4. Production code in `backend/` never imports `lighthouse-lab/` (`experiments/` or `scripts/`).
5. Rejected alternatives: microservices, generic repository frameworks, DI containers, event buses, CQRS/event sourcing, plugin systems, and distributed queues (Redis/Celery/Spark/Kafka).

## 3. Logical Layers & Package Responsibilities

| Module | Layer | Status | Responsibility |
|---|---|---|---|
| `lighthouse_engine/__init__.py` | Package root | `Implemented` | Exposes `__version__` with zero import-time side effects. |
| `lighthouse_engine/errors.py` | Core shared | `Implemented` | Stable `ErrorCode` enum, `LighthouseError`, public-safe `to_public_dict()`, internal detail separation. |
| `lighthouse_engine/domain/identifiers.py` | Domain | `Implemented` | ASCII-safe opaque IDs (`DatasetId`, `SnapshotId`, `PipelineId`, `PipelineVersionId`, `ExecutionId`, `ArtifactId`). |
| `lighthouse_engine/domain/models.py` | Domain | `Implemented` | `ExecutionStatus` (10 states), transition table, `ContractSeverity`, `ApprovalStatus`, UTC enforcement, immutable `SourceSnapshotRef` / `PipelineVersionRef`. |
| `lighthouse_engine/config.py` | Config | `Implemented` | `AppConfig`, `WorkspaceLayout`, OS-appropriate `default_workspace_root()`, explicit `initialize_workspace()`. |
| `lighthouse_engine/infrastructure/paths.py` | Infrastructure | `Implemented` | `ensure_safe_relative_path()` and `resolve_contained_path()` with symlink/junction checks. |
| `lighthouse_engine/infrastructure/logging.py` | Infrastructure | `Implemented` | Opt-in stdlib JSON logging with `ALLOWED_LOG_METADATA_KEYS` allowlist. |
| `lighthouse_engine/application/foundation.py` | Application | `Implemented` | Read-only `describe_foundation()` boundary summary. |
| FastAPI transport (`api/`) | API | `Implemented (Part 1.2)` | App factory, DB lifespan init/disposal, `/api/v1/health`, `/health/ready`, `/system/info`, error translation, request correlation, `TrustedHostMiddleware`. See [API_FOUNDATION.md](API_FOUNDATION.md). |
| React / Vite frontend (`frontend/`) | Web UI | `Implemented & Verified (Parts 1.4.3–1.4.4)` | React 19 + TypeScript + Vite 6 + Tailwind v4 shell, `DESIGN.md` semantic tokens, synchronized themes, `/api/v1` readiness client, and Vite `502`/`504` proxy isolation. See [FRONTEND_FOUNDATION.md](FRONTEND_FOUNDATION.md) and [FRONTEND_VERIFICATION.md](FRONTEND_VERIFICATION.md). |
| SQLite & artifact storage (`infrastructure/database/`, `infrastructure/storage/`) | Infrastructure | `Implemented (Part 1.3)` | SQLite `WAL`/`FULL` engine, Alembic (`6e11cee40bf5`), `datasets`/`artifacts`/`source_snapshots` CRUD, exclusive write, SHA-256 integrity. See [PERSISTENCE_FOUNDATION.md](PERSISTENCE_FOUNDATION.md). |
| CSV & XLSX canonical connectors (`infrastructure/connectors/`) | Infrastructure | `Implemented (Part 2.2)` | Preservation-first RFC-4180 CSV & Expat OOXML XLSX extractors, `polars` `pl.String` Zstd Parquet batches, supervised worker subprocess, and roundtrip checks (`polars` isolated strictly here). See [DATA_CONNECTORS.md](DATA_CONNECTORS.md). |
| Profiling, transforms & quarantine storage | Infrastructure | `Approved future (Parts 2.3–5)` | Dataset preview/deletion, profiling, six transforms, quarantine, and pipeline publication. |

## 4. Local-First Deployment, Configuration & Workspace Ownership

- **Deployment**: Local single-user process (`uvicorn` / FastAPI on `127.0.0.1:8000` + `frontend/` Vite dev shell on `127.0.0.1:5173`, with standalone compiled asset serving deferred to a later packaging step); no mandatory cloud, login, or external AI APIs.
- **Workspace selection**: Precedence is (1) explicit `workspace_override`, (2) `LIGHTHOUSE_WORKSPACE` environment variable, (3) platform user-data directory (`%LOCALAPPDATA%\Lighthouse` on Windows, `~/Library/Application Support/Lighthouse` on macOS, `$XDG_DATA_HOME/lighthouse` or `~/.local/share/lighthouse` on Linux).
- **Import-time safety**: Importing `lighthouse_engine` or instantiating `AppConfig` never creates directories or configures global logging; `config.initialize_workspace()` must be called explicitly.
- **Owned subdirectories**: `metadata/`, `snapshots/`, `outputs/`, `quarantine/`, `staging/`, `orphan_artifacts/`, `cache/`, `logs/`. Repository root and arbitrary user folders are never written automatically.

## 5. Planned Data Storage Division (`Part 1.3+`, Not Yet Implemented)

```mermaid
flowchart LR
    META["SQLite (WAL, synchronous=FULL, foreign_keys=ON)"] --- NOTE1["Datasets, snapshots, pipelines, executions, approvals, quality summaries, artifact ownership, latest_output_pointer"]
    FS["Filesystem (Parquet zstd + raw snapshots)"] --- NOTE2["snapshots/, outputs/, quarantine/, staging/, orphan_artifacts/, cache/"]
```

- **SQLite** stores relational metadata, execution states, approval bindings, checksums, and `latest_output_pointer`—never entire tabular spreadsheet datasets.
- **Filesystem** stores immutable original files and `zstd`-compressed Parquet processed outputs/quarantines.
- **Consistency boundary**: SQLite and filesystem writes are not jointly atomic; crash-safe publication relies on same-filesystem `fsync` staging, exclusive run-directory reservation (`mkdir(exist_ok=False)`), `os.replace`, single-transaction SQLite pointer updates, and idempotent startup reconciliation.

## 6. Error Handling, Logging & Privacy Boundaries

- User-facing errors serialize via `LighthouseError.to_public_dict()` (`error_code`, `message`, allowlisted scalar `context`) and omit `internal_detail`, tracebacks, credentials, raw records, financial amounts, and private paths.
- Logging is explicitly initialized via `configure_logging()` and emits structured JSON via `log_event()` restricted to `ALLOWED_LOG_METADATA_KEYS`, rather than relying on regex redaction alone.

## 7. Security & Path Containment Assumptions

- Opaque IDs match `^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`.
- `resolve_contained_path()` rejects empty paths, NUL bytes, traversal (`..`), absolute/drive/UNC paths, symlinks, junctions (`is_junction()`), and resolved escapes via `is_relative_to()`.
- **Known limitations**: Path validation alone does not prevent TOCTOU symlink swaps between check and open, nor does it authorize deletion without explicit ownership verification. OS symlink/junction creation is unprivileged-blocked in the current Windows sandbox; cross-host link behavior requires target-OS verification.

## 8. Phase 0 Reliability Invariants Register (Required Future Behavior)

*(Documented requirements from Parts 0.3–0.5; **not** implemented in Part 1.1.)*

- **Ingestion**: Retain original snapshots; inspect raw CSV headers before reader renaming; ingest raw strings (`infer_schema=False`); keep `truncate_ragged_lines=False` and `ignore_errors=False`; distinguish Excel text vs formatted numeric cells; never execute spreadsheet formulas or trust stale cached formula `<v>` values.
- **Financial correctness**: Pre-cast ASCII `[0-9]` grammar/scale validation before `pl.Decimal`; never truncate excess scale silently; checked decimal aggregation; reject unguarded `Int64` minor-unit summation (silent overflow wrap risk); never treat lossy floats as restored exact decimals.
- **Execution & approvals**: Enforce 10-state lifecycle and terminal immutability; bind one-time recovery approvals to execution ID, snapshot ID/checksum, pipeline version, schema fingerprint, and mapping; revalidate before execution; prevent replay.
- **Contracts & quarantine**: Critical blocks publication; default standard tolerance is `0%`; count distinct affected original records; group duplicate conflicts on raw rows before casts/filters; block all-quarantined outputs; account for `input = retained + removed + quarantined`.
- **Publication, reconciliation, deletion & workers**: Unique run ownership, same-FS `fsync` staging, no-overwrite destination claim, idempotent reconciliation preventing active-worker interference, ownership-validated deletion (disclosing non-forensic WAL/freelist/SSD limits), and bounded single-worker subprocesses where exit code 0 never substitutes for validated output state.

## 9. Adaptive Resource Policy, Testing & Future Milestones

- **Adaptive resource policy**: Execute tests sequentially with small synthetic fixtures on ~7.69 GiB host RAM without artificial RAM stop thresholds, scaling `10k+` workloads only when measured headroom allows.
- **Testing strategy**: Keep `backend/tests/` isolated from `lighthouse-lab/tests/`; preserve `DF-T001`–`DF-T015` as `NOT IMPLEMENTED` until production features exist.
- **Deferred decisions & milestones**: `10k+` benchmarks, Linux/macOS CI, `Decimal` scale/currency policies, 24h approval TTL validation, 10-user outreach gate before Phase 1.4 UI, and upcoming **Part 1.3 (Database & Storage Foundation)**.
