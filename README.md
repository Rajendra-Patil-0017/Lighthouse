# Lighthouse

**Navigate data with confidence.**

Lighthouse is an open-source, local-first Data Engineering & Reliability Platform built for individuals and small teams with basic spreadsheet knowledge who process recurring datasets.

**Core product promise:** *When incoming data changes, reusable workflows should never fail silently.*

## Current Development Stage

Lighthouse has completed **Phase 0 — Technical Feasibility** (`Parts 0.1–0.5` accepted in `lighthouse-lab/`), **Phase 1 — Production Foundation** (`Parts 1.1–1.4.4` complete with documented warnings; `Part 1.4.4` technically accepted on Windows Chrome `158.0.8127.108`), **Part 2.1 — Secure File Ingestion** (`2.1`–`2.1.1`), **Part 2.2 — Production CSV & XLSX Connectors**, **Part 2.3 — Dataset Management & Bounded Canonical Previews** (`2.3.1`–`2.3.3`), **Part 2.4 — Dataset Deletion Lifecycle** (Windows scope accepted with documented warnings), **Part 3.1 — Data Profiling Engine** (accepted for verified Windows scope with warnings), and **Part 3.2 — Data Quality Scoring** (`3.2.1` accepted; `3.2.2`–`3.2.3` pending developer review). Transformations, recommendations, and pipeline execution (**Phase 3.3+**) remain not started (`0/10` user-outreach interviews completed).

> **Note:** `Part 2.4.3` deletion acceptance (Windows scope with documented real-POSIX hard-link warning), `Part 3.1` Data Profiling Engine (`polars_full_extended_aggregate_v2`), and `Part 3.2` Quality Assessment (`domain/quality.py`, `domain/quality_evaluation.py`, `quality_assessment_records` migration `a7b8c9d0e1f2`, and bounded APIs) are implemented and verified, while `Phase 3.3+` (recommendations, transformations, pipeline execution, quarantine, and publication workflows) remains **not implemented yet**, and all acceptance tests `DF-T001`–`DF-T015` remain `NOT IMPLEMENTED`. The repository currently contains the Phase 0 feasibility laboratory (`lighthouse-lab/`), the Phase 1 + Parts 2.1–2.4.3 + Part 3.1 + Part 3.2 backend (`backend/`), the verified Phase 1 frontend application foundation (`frontend/`), and authoritative specifications in `docs/`.

## Planned MVP Scope (v0.1.0)

Lighthouse Core v0.1.0 is planned to support:

- CSV and Excel ingestion with immutable (explicitly deletable) original snapshots
- Dataset profiling and explainable data quality recommendations
- Six deterministic transformation operations and reusable linear pipelines
- Version-specific pipeline approval and manual execution
- Data quality contracts, quarantine handling, and duplicate/conflict handling
- Conservative column rename detection with mandatory human-approved recovery
- Crash-safe publication, execution history, CSV/Excel export, and a quality dashboard
- Synthetic NGO monthly donations reference case study

See [docs/MVP_SCOPE.md](docs/MVP_SCOPE.md) for the complete scope charter, deferred features, and prohibited approaches.

## Repository Separation & Verification

- `backend/` — Production `lighthouse-engine` modular-monolith package (`src/` layout, `backend/pyproject.toml`, `backend/uv.lock`, `backend/.venv`). Must never import `lighthouse-lab/`.
- `frontend/` — Production React 19 + TypeScript + Vite 6 + Tailwind v4 foundation shell (`frontend/package.json`, `frontend/pnpm-lock.yaml`, `frontend/src/`). Communicates strictly over `/api/v1` HTTP routes.
- `lighthouse-lab/` — Isolated Phase 0 feasibility experiments and synthetic fixtures (`lighthouse-lab/pyproject.toml`, `lighthouse-lab/uv.lock`, `lighthouse-lab/.venv`).

From `frontend/`:

```powershell
pnpm install --frozen-lockfile
pnpm typecheck
pnpm lint
pnpm test:run
pnpm build
# Portable live integration smoke tests, browser audit & ingestion/connector live verification (uses temp workspaces):
..\backend\.venv\Scripts\python.exe scripts\live_proxy_smoke.py
node scripts\verify_browser.mjs
node scripts\verify_ingestion_live.mjs
node scripts\verify_connector_live.mjs
node scripts\verify_dataset_management_live.mjs
node scripts\verify_deletion_live.mjs
node scripts\verify_profiling_live.mjs
node scripts\verify_quality_assessment_live.mjs
# Local dev UI (loopback 127.0.0.1:5173; proxies /api -> 127.0.0.1:8000):
pnpm dev
```

From `backend/`:

```powershell
uv lock --check
uv sync --locked
uv run --locked pytest -q
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy
# Portable preview and profiling resource benchmarks (temp workspaces):
uv run --locked python scripts/benchmark_previews.py
uv run --locked python scripts/benchmark_production_profiling.py
# Local server (loopback only):
uv run --locked uvicorn lighthouse_engine.api.app:create_app --factory --host 127.0.0.1 --port 8000 --no-access-log
```

From `lighthouse-lab/`:

```powershell
# Verify lockfile matches pyproject.toml
uv lock --check

# Synchronize the isolated virtual environment from uv.lock
uv sync --locked

# Run environment smoke tests
uv run --locked pytest -q

# Verify linting and formatting
uv run --locked ruff check .
uv run --locked ruff format --check .
```

## Documentation

- [docs/PROJECT_CONTEXT.md](docs/PROJECT_CONTEXT.md) — Background, target users, constraints, and candidate stack
- [docs/MVP_SCOPE.md](docs/MVP_SCOPE.md) — Approved MVP requirements, deferred items, and boundaries
- [docs/TECHNICAL_DECISIONS.md](docs/TECHNICAL_DECISIONS.md) — Core reliability and architectural decisions
- [docs/DEVELOPMENT_ROADMAP.md](docs/DEVELOPMENT_ROADMAP.md) — 32-part phased roadmap and implementation status
- [docs/ACCEPTANCE_TESTS.md](docs/ACCEPTANCE_TESTS.md) — Reliability acceptance test register (`DF-T001`–`DF-T015`)
- [docs/PHASE_0_FEASIBILITY_DECISIONS.md](docs/PHASE_0_FEASIBILITY_DECISIONS.md) — Consolidated Phase 0 feasibility findings and Phase 1 invariants
- [docs/architecture/PRODUCTION_ARCHITECTURE.md](docs/architecture/PRODUCTION_ARCHITECTURE.md) — Production modular-monolith architecture and boundaries
- [docs/architecture/API_FOUNDATION.md](docs/architecture/API_FOUNDATION.md) — FastAPI factory, endpoints, error schema, and local security boundaries
- [docs/architecture/PERSISTENCE_FOUNDATION.md](docs/architecture/PERSISTENCE_FOUNDATION.md) — SQLite WAL/FK configuration, Alembic migrations, metadata schema, and artifact SHA-256 storage
- [docs/architecture/SECURE_INGESTION.md](docs/architecture/SECURE_INGESTION.md) — Part 2.1 secure file ingestion architecture, mutation security, envelope checks, and failure recovery
- [docs/architecture/DATA_CONNECTORS.md](docs/architecture/DATA_CONNECTORS.md) — Part 2.2 preservation-first CSV/XLSX connectors, canonical Zstd Parquet storage, and isolated worker execution
- [docs/architecture/DATASET_MANAGEMENT.md](docs/architecture/DATASET_MANAGEMENT.md) — Part 2.3.1 paginated dataset registry, snapshot/materialization history, schema retrieval, and explicit version/integrity semantics
- [docs/architecture/DATA_PREVIEWS.md](docs/architecture/DATA_PREVIEWS.md) — Part 2.3.2 verified Parquet previews, source-row mapping, UTF-8 truncation, and 1 MiB response budgeting
- [docs/architecture/DATASET_DELETION.md](docs/architecture/DATASET_DELETION.md) — Part 2.4.1 planning and authorization plus Part 2.4.2 crash-safe execution, journal recovery, and receipt contract
- [docs/architecture/FRONTEND_FOUNDATION.md](docs/architecture/FRONTEND_FOUNDATION.md) — Part 1.4.3 React/Vite frontend architecture, Vite dev proxy, and state/API boundaries
- [docs/architecture/FRONTEND_VERIFICATION.md](docs/architecture/FRONTEND_VERIFICATION.md) — Part 1.4.4 live browser, proxy failure, responsive, accessibility, and screenshot verification report
- [docs/design/UI_UX_RESEARCH.md](docs/design/UI_UX_RESEARCH.md) — Part 1.4.1 UI/UX research, workflow hypotheses, design system, and reliability UX rules (`docs/design/`)
- [docs/design/COMPETITIVE_ANALYSIS.md](docs/design/COMPETITIVE_ANALYSIS.md) — Competitive interface analysis matrix
- [docs/design/INFORMATION_ARCHITECTURE.md](docs/design/INFORMATION_ARCHITECTURE.md) — Proposed navigation hierarchy and Part 1.4 vs. Phase 2+ routes
- [docs/design/DESIGN_DIRECTIONS.md](docs/design/DESIGN_DIRECTIONS.md) — Three conceptual UI directions (`Engineering Workspace`, `Minimal Data Studio`, `Reliability Command Center`)
- [docs/design/STITCH_DESIGN_BRIEF.md](docs/design/STITCH_DESIGN_BRIEF.md) — Google Stitch MCP capability assessment and structured design brief
- [docs/design/stitch/DESIGN_EXPLORATION.md](docs/design/stitch/DESIGN_EXPLORATION.md) — Part 1.4.2 generated Stitch concept inventory, visual/accessibility audit, and asset links
- [docs/design/stitch/DESIGN_COMPARISON.md](docs/design/stitch/DESIGN_COMPARISON.md) — Weighted evaluation of Directions A, B, and C
- [docs/design/DESIGN.md](docs/design/DESIGN.md) — Authoritative *Modern Engineering Studio* design system (`Part 1.4.2.1`, awaiting final developer review)
- [docs/architecture/DATA_PROFILING.md](docs/architecture/DATA_PROFILING.md) — Parts 3.1.1–3.1.4 structural, semantic/statistical, and supervised production profiling contracts and resource boundaries
- [docs/architecture/DATA_QUALITY_ASSESSMENT.md](docs/architecture/DATA_QUALITY_ASSESSMENT.md) — Parts 3.2.1–3.2.3 quality assessment contracts, deterministic evaluator, persistence (`a7b8c9d0e1f2`), and bounded APIs
- [docs/design/stitch/refined/REFINEMENT_REPORT.md](docs/design/stitch/refined/REFINEMENT_REPORT.md) — Critical visual review, contrast audit, and asset/handoff references (`docs/design/stitch/refined/`)
- [backend/README.md](backend/README.md) — Production backend package guide
- [frontend/README.md](frontend/README.md) — Production frontend foundation guide
- [lighthouse-lab/README.md](lighthouse-lab/README.md) — Experimental laboratory guide and reporting template
- [AGENTS.md](AGENTS.md) — Persistent coding-agent rules

## License

Intended license: **MIT**.

*(A `LICENSE` file has not been added yet because formal copyright holder attribution has not been specified in repository documentation.)*

## Current Limitations

- Phase 3.3+ transformation, pipeline execution, quarantine, and publication workflows are not implemented yet (`DF-T001`–`DF-T015` remain `NOT IMPLEMENTED`); real-POSIX interrupted hard-link verification, non-Windows/Firefox/Safari browser checks, and standalone `frontend/dist/` serving remain deferred.
- Development host currently has ~7.69 GiB total physical RAM with tight available memory, requiring conservative dataset sizes during initial experiments.
- User demand has not yet been validated (`0/10` potential users contacted); Part 1.4 frontend foundation was authorized early, while detailed Phase 2–6 workflows require completing user outreach.
- Original `DataForge` Master Project Blueprint v0.2 PDF and Technical Decision Addendum files are not present in the workspace; `docs/` serves as the consolidated working specification.
