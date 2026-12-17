# AGENTS.md — Lighthouse Engineering Instructions

## Project Overview & Stage

**Lighthouse** (*Navigate data with confidence*) is an open-source, local-first Data Engineering & Reliability Platform designed so reusable workflows never fail silently when incoming data changes.

- **Current stage**: Phase 1 — Production Foundation **COMPLETE WITH WARNINGS** (`Parts 1.1–1.4.3` accepted; `Part 1.4.4` technically accepted with documented warnings on Windows Chrome), **Parts 2.1–2.1.1 — Secure File Ingestion & Hardening**, **Part 2.2 — Production CSV & XLSX Connectors**, **Part 2.3 — Dataset Management & Bounded Previews** (`2.3.1`–`2.3.3`), **Parts 2.4.1–2.4.3 — Dataset Deletion Planning, Crash-Safe Execution & Acceptance**, **Part 3.1 — Data Profiling Engine** (`3.1.1`–`3.1.4` accepted with Windows warnings), **Part 3.2 — Data Quality Assessment Engine** (`3.2.1`–`3.2.3` accepted for documented Windows development scope), **Part 3.3.1 — Safe Transformation Foundation** (`COMPLETE — accepted with documented Windows development scope warnings`), **Part 3.3.2 — Safe Column & Value Transformation Execution** (`COMPLETE — accepted with documented Windows development scope warnings`), **Part 3.3.3 — Exact Type Conversions, Duplicate Removal & Complete Record Accounting** (`COMPLETE — accepted with documented Windows development scope warnings`), and **Part 3.3.4 — Production Transformation Integration & Final Acceptance** (`COMPLETE WITH WARNINGS — pending developer acceptance`, [PART_3_3_FINAL_ACCEPTANCE.md](docs/verification/PART_3_3_FINAL_ACCEPTANCE.md)) are in place (`15/32` overall = `46.875%` preserved until developer acceptance, advancing to `16/32` = `50%` upon acceptance; Phase 3 `2/4` accepted, `3/4` upon acceptance; Part 3.3 internal `3/4` accepted, `4/4` upon acceptance). `Part 3.4` (recommendations), `Phase 4+` (pipelines, quarantine, recovery), frontend feature UI (`Phase 6`), and `DF-T001`–`DF-T015` remain `NOT IMPLEMENTED`. Real-POSIX interrupted hard-link and non-Windows memory-limit verification remain pending.
- **Important**: Production backend code lives strictly inside `backend/src/lighthouse_engine/`, production frontend code lives strictly inside `frontend/src/`, and experimental work lives strictly inside `lighthouse-lab/`. Never import `lighthouse-lab` from `backend/` or `frontend/`. Frontend foundation work (`Part 1.4.1–1.4.4`) is authorized prior to completing the 10-user outreach gate, but actual user outreach (`0/10` so far) remains mandatory before finalizing detailed Phase 2–6 feature workflows.
- **Hardware & adaptive resource policy**: Development runs on an ~7.69 GiB RAM Windows host. Do not block work solely on fixed available-RAM cutoffs; execute experiments sequentially, keep datasets progressive (`10 -> 100 -> 1,000`, scaling to `10k+` only when observed child RSS/duration/RAM headroom is safe), and fall back to smaller equivalent workloads if real memory pressure occurs.

## Authoritative Documentation

Read the relevant docs before making architectural or implementation decisions:

- [README.md](README.md) — Project overview and quickstart commands.
- [docs/PROJECT_CONTEXT.md](docs/PROJECT_CONTEXT.md) — Problem statement, target users, constraints, and stack.
- [docs/MVP_SCOPE.md](docs/MVP_SCOPE.md) — Approved MVP scope, deferred features, and prohibited approaches.
- [docs/TECHNICAL_DECISIONS.md](docs/TECHNICAL_DECISIONS.md) — Confirmed reliability and architecture decisions.
- [docs/DEVELOPMENT_ROADMAP.md](docs/DEVELOPMENT_ROADMAP.md) — Full 32-part roadmap and current status.
- [docs/ACCEPTANCE_TESTS.md](docs/ACCEPTANCE_TESTS.md) — Production reliability acceptance test register (`DF-T001`–`DF-T015`).
- [docs/PHASE_0_FEASIBILITY_DECISIONS.md](docs/PHASE_0_FEASIBILITY_DECISIONS.md) — Consolidated Phase 0 feasibility findings and Phase 1 invariants.
- [docs/architecture/PRODUCTION_ARCHITECTURE.md](docs/architecture/PRODUCTION_ARCHITECTURE.md) — Production modular-monolith boundaries, storage split, and foundation design.
- [docs/architecture/API_FOUNDATION.md](docs/architecture/API_FOUNDATION.md) — FastAPI factory, `/api/v1` endpoints, error mapping, and local security boundaries.
- [docs/architecture/PERSISTENCE_FOUNDATION.md](docs/architecture/PERSISTENCE_FOUNDATION.md) — SQLite configuration, Alembic migrations, metadata schema, and artifact SHA-256 storage.
- [docs/architecture/SECURE_INGESTION.md](docs/architecture/SECURE_INGESTION.md) — Part 2.1 secure file ingestion policy, mutation security, CSV/XLSX envelope checks, and crash recovery.
- [docs/architecture/DATA_CONNECTORS.md](docs/architecture/DATA_CONNECTORS.md) — Part 2.2 preservation-first CSV/XLSX connectors, canonical Zstd Parquet storage, and isolated subprocess execution.
- [docs/architecture/DATASET_MANAGEMENT.md](docs/architecture/DATASET_MANAGEMENT.md) — Part 2.3.1 paginated dataset registry, snapshot/materialization history, explicit version/integrity semantics, and read-only metadata APIs.
- [docs/architecture/DATA_PREVIEWS.md](docs/architecture/DATA_PREVIEWS.md) — Part 2.3.2 Level 2 verified bounded Parquet previews, literal `pl.nth` projection, UTF-8 truncation, 1 MiB JSON budget, and source-row provenance.
- [docs/architecture/DATASET_DELETION.md](docs/architecture/DATASET_DELETION.md) — Part 2.4.1 non-destructive deletion dependency discovery, Level 1 ownership/safety validation, deterministic plan fingerprinting, HMAC authorization contract, and Part 2.4.2 execution handoff.
- [docs/architecture/DATA_PROFILING.md](docs/architecture/DATA_PROFILING.md) — Parts 3.1.1–3.1.4 structural, semantic/statistical, production profiling service, verified benchmark envelope, and future Part 3.2 quality-scoring integration contract.
- [docs/architecture/DATA_QUALITY_ASSESSMENT.md](docs/architecture/DATA_QUALITY_ASSESSMENT.md) — Parts 3.2.1–3.2.3 quality assessment foundation, controlled metric registry, deterministic evaluator, immutable SQLite persistence (`a7b8c9d0e1f2`), bounded APIs, and deletion integration.
- [docs/architecture/DATA_TRANSFORMATIONS.md](docs/architecture/DATA_TRANSFORMATIONS.md) — Parts 3.3.1–3.3.4 safe transformation foundation, Polars `2.2.0` execution, HMAC authorization, supervised workers, SQLite persistence (`b8c9d0e1f2a3`), crash recovery, and bounded APIs; reconciled in [PART_3_3_FINAL_ACCEPTANCE.md](docs/verification/PART_3_3_FINAL_ACCEPTANCE.md).
- [docs/architecture/FRONTEND_FOUNDATION.md](docs/architecture/FRONTEND_FOUNDATION.md) — Part 1.4.3 frontend foundation architecture and Vite `/api` proxy boundaries.
- [docs/architecture/FRONTEND_VERIFICATION.md](docs/architecture/FRONTEND_VERIFICATION.md) — Part 1.4.4 browser, responsive, accessibility, and proxy verification findings.
- [docs/design/STITCH_DESIGN_BRIEF.md](docs/design/STITCH_DESIGN_BRIEF.md) — Part 1.4.1 UI/UX strategy, design directions, IA, and Stitch design brief (`docs/design/`).
- [docs/design/stitch/DESIGN_COMPARISON.md](docs/design/stitch/DESIGN_COMPARISON.md) — Part 1.4.2 Stitch design exploration, weighted scoring, and hybrid selection (`docs/design/stitch/`).
- [docs/design/DESIGN.md](docs/design/DESIGN.md) — Authoritative *Modern Engineering Studio* visual system (`Part 1.4.2.1`) and [DESIGN_HANDOFF.md](docs/design/stitch/refined/DESIGN_HANDOFF.md).
- [backend/README.md](backend/README.md) — Production backend setup and verification commands.
- [frontend/README.md](frontend/README.md) — Production frontend setup and verification commands.
- [lighthouse-lab/README.md](lighthouse-lab/README.md) — Laboratory setup, rules, and experiment reporting template.

## Engineering Rules

1. **Apply Ponytail**: Inspect and apply the `ponytail` skill where available. Prefer minimal, boring, standard-library/native solutions over speculative abstractions or extra dependencies.
2. **Inspect before editing**: Read existing files and verify actual directory/repository state before making changes. Preserve existing verified behavior and user files (including `.qodo/`).
3. **Strict scope compliance**: Implement only the currently authorized part. Do not proceed to the next roadmap milestone without explicit developer authorization.
4. **Separate lab and production**: Keep feasibility scripts, prototypes, and temporary experiments inside `lighthouse-lab/`, and production code inside `backend/`. Do not import `lighthouse-lab` from production modules.
5. **Reproducible, deterministic workflows**: Pin versions via `uv` (`pyproject.toml`, `uv.lock`, `.python-version`). Avoid machine-specific absolute paths in code or configuration.
6. **Approval for changes**: Obtain explicit approval before changing approved architecture, scope, reliability policies, or adding unapproved dependencies/paid services.
7. **Data safety and privacy**: Never silently discard data, invent missing values, or expose credentials/personal data. Use only synthetic data in experiments.
8. **Mandatory verification**: After changes, run the relevant automated tests (`pytest` / `pnpm test:run`), linter (`ruff check .` / `pnpm lint`), formatter check (`ruff format --check .`), and static type check (`mypy` in `backend/`, `pnpm typecheck` in `frontend/`), plus builds (`pnpm build`) where applicable.
9. **Honest reporting**: Report actual executed commands and outputs. Clearly separate verified results from assumptions, never mark skipped or unexecuted tests as passed, and never fabricate benchmark or test results.
