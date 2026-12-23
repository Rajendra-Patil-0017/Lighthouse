# Lighthouse

**Navigate data with confidence.**

[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Python 3.12](https://img.shields.io/badge/python-3.12.16-blue.svg)](backend/pyproject.toml)
[![CI](https://github.com/Rajendra-Patil-0017/Lighthouse/actions/workflows/ci.yml/badge.svg)](https://github.com/Rajendra-Patil-0017/Lighthouse/actions/workflows/ci.yml)

Lighthouse is an open-source, local-first Data Engineering & Reliability Platform for individuals and small teams who process recurring CSV and Excel datasets.

**Core promise:** *When incoming data changes, reusable workflows should never fail silently.*

---

## The Problem Lighthouse Solves

Recurring spreadsheet workflows break silently in predictable ways:

- Column headers change or swap order between exports without notice.
- Leading zeros in identifiers (`"00123"`) are stripped during automatic type inference.
- Trailing financial decimals or large numeric strings are coerced into binary `float64` values.
- Missing-value markers (`"NA"`, `"NULL"`, `""`, whitespace-only strings) collapse into nulls without distinction.
- Conflicting duplicate transaction IDs or invalid rows are dropped or overwritten arbitrarily.
- Destructive cleanup or interrupted processing leaves storage and metadata out of sync.

## Why Lighthouse Exists

Generic data-cleaning tools, ad-hoc scripts, and BI dashboards optimize for rapid interactive exploration or visual reporting. Lighthouse focuses on **data reliability and preservation** before transformation or reporting:

- Original imported files are stored as immutable (explicitly deletable) source snapshots.
- Canonical tabular outputs preserve every cell strictly as nullable UTF-8 strings (`pl.String`) with explicit null vs. empty-string distinction.
- Quality observations remain strictly separated from user-configured expectations—observations never invent violations or scores on your behalf.
- Destructive operations require deterministic dependency planning, explicit authorization, and crash-recoverable execution.
- Everything runs locally on a single user machine (`127.0.0.1`) with no mandatory accounts, external cloud services, or paid AI dependencies.

## Core Engineering Principles

1. **Zero silent data loss** — Strict CSV parsing (`truncate_ragged_lines=False`, `ignore_errors=False`) and hardened OOXML XLSX extraction preserve raw literals without silent coercion.
2. **Original source preservation** — Uploaded spreadsheets remain unmodified under workspace ownership; canonical Parquet outputs are derived in isolated directories.
3. **Exact representation first** — Leading zeros, trailing numeric zeros, whitespace, and decimal literals are preserved cleanly prior to explicit schema/contract stages.
4. **Evidence before assumptions** — Structural and semantic profiling record exact populations and undefined denominators explicitly rather than substituting `0%` or `100%`.
5. **Human-approved recovery & deletion** — Risky operations (future schema recovery, dataset deletion) use deterministic fingerprints, explicit confirmation, and durable journals.
6. **Crash-safe local persistence** — SQLite (`WAL`, `synchronous=FULL`, `foreign_keys=ON`) and exclusive staging directories protect state across abrupt process exits.

## Current Development Status & Capabilities

Lighthouse is an **early-stage (`0.1.0.dev0`) active project**, progressing through a [32-part development roadmap](docs/DEVELOPMENT_ROADMAP.md). Phases **0–6** and **Parts 7.1–7.2** are implemented and accepted with documented warnings (`31/32` milestones); **Part 7.3 — Final Regression and Release Gate** is in progress. Phase 6 UI remains provisional because user outreach is `0/10`.

### Implemented (Verified in Repository)

- **Phase 0 (`Parts 0.1–0.5` — Feasibility Laboratory)**: Isolated [`lighthouse-lab/`](lighthouse-lab/README.md) with synthetic CSV/XLSX fixtures and `44` automated feasibility tests (`EXP-02`, `EXP-03`, `EXP-04`).
- **Phase 1 (`Parts 1.1–1.4.4` — Foundation Backend & Web Shell)**:
  - FastAPI modular monolith (`backend/src/lighthouse_engine/`) with SQLite `WAL`/`FULL` persistence, Alembic migrations, structured error sanitization, server-generated `X-Request-ID`, and `TrustedHostMiddleware`.
  - React 19 + TypeScript + Vite 6 + Tailwind CSS v4 foundation UI (`frontend/`) implementing the *Modern Engineering Studio* system (`Light`/`Dark`/`System` themes, responsive shell, Overview, System & Settings, and explicit planned-module boundaries).
- **Phase 2 (`Parts 2.1–2.4.3` — Ingestion, Connectors, Previews & Deletion)**:
  - **Secure File Ingestion (`2.1–2.1.1`)**: Bounded raw binary upload (`POST /api/v1/datasets/ingest`), local mutation-token & trusted-origin validation, CSV UTF-8 and hardened Expat OOXML archive envelope checks, SHA-256 verification, idempotency, and interrupted-ingestion recovery.
  - **Preservation-First Connectors (`2.2`)**: Read-only structure inspection (`GET /api/v1/source-snapshots/{snapshot_id}/connector-info`) and supervised subprocess materialization (`POST /api/v1/source-snapshots/{snapshot_id}/materialize`) producing canonical nullable-`String` Zstd Parquet artifacts.
  - **Dataset Management & Bounded Previews (`2.3.1–2.3.3`)**: Keyset-paginated dataset, snapshot, and materialization metadata APIs, ordered schema retrieval, and Level 2 SHA-256 verified Parquet row previews (`GET /api/v1/materializations/{materialization_id}/preview`) with UTF-8 boundary truncation, source-row provenance, and a `1 MiB` response budget.
  - **Dataset Deletion Lifecycle (`2.4.1–2.4.3`)**: Non-destructive dependency discovery and ownership validation (`GET /deletion-plan`), HMAC confirmation tokens (`POST /deletion-authorization`), and crash-safe durable-journal deletion (`POST /deletion-execution`). *(Windows scope accepted with documented warning; real-POSIX hard-link interruption platform test pending on Linux/macOS.)*
- **Phase 3 (`Parts 3.1–3.3.4` — Profiling, Quality Assessment & Transformations)**:
  - **Data Profiling Engine (`3.1.1–3.1.4`)**: Supervised manual full-dataset structural completeness, missing-marker observation, semantic/numeric/date/length evidence, exact cardinality/duplicate-row metrics, and SQLite profile persistence (`polars_full_extended_aggregate_v2`).
  - **Data Quality Assessment (`3.2.1–3.2.3`, accepted for Windows scope)**: `71`-metric controlled built-in registry (`quality_metric_registry_v1`), deterministic expectation evaluator (`evaluate_quality_assessment` with exact `int`/`Fraction` comparisons across `eq`/`ne`/`gt`/`gte`/`lt`/`lte`), immutable SQLite persistence (Alembic revision `a7b8c9d0e1f2`), Level 2 verification, bounded observation/outcome pagination APIs, and deletion integration.
  - **Safe Transformation Engine (`3.3.1–3.3.3` accepted; `3.3.4` implemented — pending developer acceptance for Windows scope)**: Versioned six-operation registry (`rename_columns`, `trim_whitespace`, `replace_values`, `normalize_missing_values`, `cast_column`, `remove_exact_duplicates`), strict pre-cast Int64/Decimal/Boolean/Date policies, `transformed_tabular_v1` derived Parquet outputs (`ArtifactCategory.PROCESSED_OUTPUT`), operation-specific single-use HMAC-SHA256 manual authorization (`transformation_authorization_consumptions`), supervised worker isolation with Job Object memory caps, immutable execution & sidecar lineage persistence (`transformation_executions`, Alembic revision `b8c9d0e1f2a3`), crash reconciliation, dataset deletion integration, and bounded `/transformations` plan/authorize/execute/history/detail/lineage HTTP routes.
- **Recommendation and Preview Engine (`3.4`, pending developer acceptance)**: Deterministic evidence-backed recommendations (`domain/recommendations.py`) from validated `ExtendedProfileResult v2` and optional compatible `QualityAssessmentResult` evidence, immutable SQLite persistence (`recommendation_sets`, Alembic revision `c9d0e1f2a3b4`) with composite ownership FKs and deletion integration, supervised read-only transformation impact simulation (`simulate_transformation_impact`) catching conversion/whitespace traps without authorizing or executing transformations, and bounded `/profiles/{id}/recommendations`, `/materializations/{id}/recommendations`, `/recommendation-sets/{id}`, `/recommendation-sets/{id}/items`, `/recommendation-sets/{id}/items/{item_id}/preview`, and `/materializations/{id}/transformations/preview` routes.

### Implemented (Accepted with Documented Warnings)

- **Phases `0–6` (`Parts 0.1–6.3`)**: Feasibility lab (`lighthouse-lab/`), FastAPI/SQLite/Alembic foundation (head `g4b5c6d7e8f9`), React 19 + Vite 6 shell, secure CSV/XLSX ingestion & canonical Zstd Parquet connectors, metadata/preview APIs, crash-safe dataset deletion, profiling (`v2`), quality assessment, 6-operation safe transformations, recommendations & read-only impact preview, reusable linear pipelines with version-specific approvals & worker lifecycle, quality contracts (`v1`/`v2`), duplicate handling & quarantine, schema-drift detection, human-approved recovery, crash-safe publication, and provisional Phase 6 UI workspaces (`Datasets & Profiling`, `Pipelines & Recovery`, `Quality Dashboard & Export`; live Chrome CDP verified `2026-12-23`, outreach `0/10`).
- **Parts `7.1–7.2` (Accepted with Warnings)**: Comprehensive product audit and reproducible synthetic NGO donations case study ([docs/case-studies/ngo-donations/](docs/case-studies/ngo-donations/README.md), `9/9` automated workflow checks passing).

### Remaining / Caveats

- **Part `7.3` — Final Regression and Release Gate**: In progress (pending owner acceptance).
- **User outreach gate**: `0/10` interviews completed; Phase 6 UI remains provisional.
- **Partial / unverified items**: `DF-T002` per-row decimal-cast quarantine is partial (`cast_column` fails closed), native-POSIX deletion/pipeline/storage behavior is unverified, three Windows sandbox deletion tests fail with `os.link()` `[WinError 5]`, and the historical Windows staged-Parquet `FileNotFoundError` remains unresolved. See [docs/ACCEPTANCE_TESTS.md](docs/ACCEPTANCE_TESTS.md) for full `DF-T001`–`DF-T015` status.

See [docs/MVP_SCOPE.md](docs/MVP_SCOPE.md) and [docs/DEVELOPMENT_ROADMAP.md](docs/DEVELOPMENT_ROADMAP.md) for the complete charter.

## High-Level Architecture

Lighthouse runs as a single-user local modular monolith paired with supervised worker subprocesses for heavy Parquet materialization, preview reads, and profiling:

```text
React + Vite Shell (127.0.0.1:5173, /api proxy)
        │
        ▼ HTTP JSON / binary stream (/api/v1)
FastAPI Transport Layer (lighthouse_engine.api)
        │
        ▼
Application Layer (lighthouse_engine.application)
   ├── Domain Layer (lighthouse_engine.domain)  ──▶ stdlib + errors only
   └── Infrastructure Layer (lighthouse_engine.infrastructure)
         ├── SQLite (WAL, synchronous=FULL, foreign_keys=ON, Alembic)
         ├── Local Workspace Filesystem (snapshots/, outputs/, staging/)
         └── Supervised Subprocess Workers (Polars, Parquet, Expat OOXML)
```

Strict isolation rules enforced by automated tests:
- `lighthouse_engine.domain` imports only Python stdlib and `lighthouse_engine.errors`.
- `polars` is isolated inside `lighthouse_engine.infrastructure`.
- Production packages (`backend/`, `frontend/`) never import `lighthouse-lab/`.

## Technology Stack

| Layer | Technologies |
|---|---|
| Backend | Python `3.12` (`3.12.16` pinned), FastAPI, Pydantic v2, SQLAlchemy, Alembic, SQLite, Polars (`>=2.2.0`), Uvicorn |
| Frontend | React `19`, TypeScript `5.8`, Vite `6`, Tailwind CSS `v4`, React Router `v7`, TanStack Query `v5`, Radix UI |
| Tooling | `uv`, `pnpm`, Pytest, Ruff, Mypy, ESLint, Vitest |

## Prerequisites

- **Git**
- **[uv](https://docs.astral.sh/uv/)** (Python toolchain & lockfile manager; `0.13.12` verified locally) with Python `3.12.16` (auto-managed by `uv` from `.python-version`)
- **Node.js `22.x`** (`v22.18.0` verified) and **pnpm `11.x`** (`11.20.0` verified) for `frontend/`

> **Windows note:** Always invoke Python tools via `uv run --locked ...` rather than bare `python`, so the `uv`-managed `3.12.16` environment is used instead of Microsoft Store `WindowsApps` aliases.

## Getting Started

Clone the repository and synchronize each workspace component using its lockfile:

```bash
git clone https://github.com/Rajendra-Patil-0017/Lighthouse.git
cd Lighthouse
```

### 1. Backend (`backend/`)

```bash
cd backend
uv lock --check
uv sync --locked
```

### 2. Frontend (`frontend/`)

```bash
cd frontend
pnpm install --frozen-lockfile
```

### 3. Feasibility Laboratory (`lighthouse-lab/`, optional)

```bash
cd lighthouse-lab
uv lock --check
uv sync --locked
```

## Running the Project Locally

Start the backend API server on loopback (`127.0.0.1:8000`):

```bash
cd backend
uv run --locked uvicorn lighthouse_engine.api.app:create_app --factory --host 127.0.0.1 --port 8000 --no-access-log
```

In a second terminal, start the frontend development shell (`127.0.0.1:5173`, proxying `/api` to `127.0.0.1:8000`):

```bash
cd frontend
pnpm dev
```

- Web foundation shell: `http://127.0.0.1:5173/`
- OpenAPI schema: `http://127.0.0.1:8000/openapi.json` and `http://127.0.0.1:8000/docs`
- Workspace storage defaults to the user's local OS data directory or the path in `LIGHTHOUSE_WORKSPACE`.

## Running Tests & Quality Checks

### Backend (`backend/`)

```bash
uv lock --check
uv run --locked pytest -q
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy
```

*(Note: On restricted Windows sandboxes where NTFS `os.link()` returns `WinError 5 Access is denied`, 3 POSIX hard-link simulation tests in `tests/test_dataset_deletion_execution_242.py` require native NTFS permissions outside the sandbox or a POSIX filesystem.)*

### Frontend (`frontend/`)

```bash
pnpm typecheck
pnpm lint
pnpm test:run
pnpm build
```

### Feasibility Laboratory (`lighthouse-lab/`)

```bash
uv lock --check
uv run --locked pytest -q
uv run --locked ruff check .
uv run --locked ruff format --check .
```

### Optional Live Integration & Benchmark Scripts

Portable live proxy/browser scripts (using isolated temporary workspaces and local Chrome) and resource benchmarks live in [`frontend/scripts/`](frontend/scripts/) and [`backend/scripts/`](backend/scripts/). See [backend/README.md](backend/README.md) and [frontend/README.md](frontend/README.md) for commands.

## Repository Structure

```text
Lighthouse/
├── .github/workflows/ci.yml   # GitHub Actions CI checks (backend, lab, frontend)
├── backend/                   # Production Python package (lighthouse_engine)
│   ├── migrations/            # Alembic migrations (head: b8c9d0e1f2a3)
│   ├── scripts/               # Standalone connector/preview/profiling benchmarks
│   ├── src/lighthouse_engine/ # api/, application/, domain/, infrastructure/
│   └── tests/                 # Backend unit, integration, crash & reliability tests
├── frontend/                  # Production React + TypeScript + Vite foundation shell
│   ├── scripts/               # Live proxy and headless browser verification scripts
│   └── src/                   # Components, API client, theme & foundation pages
├── lighthouse-lab/            # Isolated Phase 0 feasibility experiments & synthetic fixtures
├── docs/                      # Architecture specs, UI design system, roadmap & acceptance docs
├── CONTRIBUTING.md            # Contribution guide & reliability standards
├── SECURITY.md                # Security policy & vulnerability disclosure process
└── LICENSE                    # MIT License
```

## Contributing

Contributions aligned with Lighthouse's reliability principles and current roadmap are welcome. Please read [CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull request.

## Security

Please review [SECURITY.md](SECURITY.md) before reporting suspected security issues or data-integrity flaws. Do not disclose vulnerabilities in public GitHub issues.

## License

Licensed under the [MIT License](LICENSE) (`Copyright (c) 2026 Rajendra-Patil-0017`).

## Further Documentation

- **Project Charter & Decisions**: [PROJECT_CONTEXT.md](docs/PROJECT_CONTEXT.md), [MVP_SCOPE.md](docs/MVP_SCOPE.md), [TECHNICAL_DECISIONS.md](docs/TECHNICAL_DECISIONS.md), [DEVELOPMENT_ROADMAP.md](docs/DEVELOPMENT_ROADMAP.md), [ACCEPTANCE_TESTS.md](docs/ACCEPTANCE_TESTS.md), [PHASE_0_FEASIBILITY_DECISIONS.md](docs/PHASE_0_FEASIBILITY_DECISIONS.md)
- **Architecture**: [PRODUCTION_ARCHITECTURE.md](docs/architecture/PRODUCTION_ARCHITECTURE.md), [API_FOUNDATION.md](docs/architecture/API_FOUNDATION.md), [PERSISTENCE_FOUNDATION.md](docs/architecture/PERSISTENCE_FOUNDATION.md), [SECURE_INGESTION.md](docs/architecture/SECURE_INGESTION.md), [DATA_CONNECTORS.md](docs/architecture/DATA_CONNECTORS.md), [DATASET_MANAGEMENT.md](docs/architecture/DATASET_MANAGEMENT.md), [DATA_PREVIEWS.md](docs/architecture/DATA_PREVIEWS.md), [DATASET_DELETION.md](docs/architecture/DATASET_DELETION.md), [DATA_PROFILING.md](docs/architecture/DATA_PROFILING.md), [DATA_QUALITY_ASSESSMENT.md](docs/architecture/DATA_QUALITY_ASSESSMENT.md), [DATA_TRANSFORMATIONS.md](docs/architecture/DATA_TRANSFORMATIONS.md)
- **Frontend & Design System**: [FRONTEND_FOUNDATION.md](docs/architecture/FRONTEND_FOUNDATION.md), [FRONTEND_VERIFICATION.md](docs/architecture/FRONTEND_VERIFICATION.md), [DESIGN.md](docs/design/DESIGN.md), [UI_UX_RESEARCH.md](docs/design/UI_UX_RESEARCH.md)
- **Verification & Subpackage Guides**: [PART_3_2_3_FINAL_ACCEPTANCE.md](docs/verification/PART_3_2_3_FINAL_ACCEPTANCE.md), [backend/README.md](backend/README.md), [frontend/README.md](frontend/README.md), [lighthouse-lab/README.md](lighthouse-lab/README.md), [AGENTS.md](AGENTS.md)
