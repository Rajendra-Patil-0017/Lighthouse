# Contributing to Lighthouse

Thank you for your interest in contributing to **Lighthouse** (*Navigate data with confidence*).

Lighthouse is an independent, open-source, local-first Data Engineering & Reliability Platform. Its primary goal is ensuring recurring CSV and Excel workflows fail loudly, transparently, and recoverably rather than corrupting data silently.

Before contributing, review [README.md](README.md), [docs/MVP_SCOPE.md](docs/MVP_SCOPE.md), and [docs/DEVELOPMENT_ROADMAP.md](docs/DEVELOPMENT_ROADMAP.md) so your work aligns with the project's architecture and current milestone scope.

---

## Core Contributor Principles

All code, tests, and documentation changes must uphold Lighthouse's data-reliability guarantees:

1. **Zero silent data loss** — Never drop rows, truncate fields, coerce failed parses to `null`, or swallow errors silently.
2. **Preserve original data** — Original source snapshots (`snapshots/`) are immutable once committed; derived data belongs under `outputs/`.
3. **Avoid implicit or destructive conversions** — Keep canonical tabular representations lossless (`pl.String`), preserving leading zeros, outer whitespace, trailing numeric zeros, and `""` vs. `None` distinctions.
4. **Explicit handling of decimal precision and identifiers** — Financial and identifier values must never be subjected to lossy binary floating-point math (`float64`).
5. **Human-approved recovery and deletion** — Schema recovery and destructive lifecycle actions must require explicit user confirmation bound to verified state fingerprints.
6. **Crash-safe and bounded by default** — Account for interrupted runs, partial writes, SQLite/filesystem divergence, lock contention, and bounded ~8 GiB host memory.
7. **Include verification with behavioral changes** — Add focused regression tests covering edge cases, integrity failures, and crash/recovery paths where applicable.
8. **Document reliability and compatibility impact** — Update architecture docs in `docs/` when altering schemas, API contracts, limits, or error semantics.
9. **Minimal complexity** — Prefer stdlib, native platform guarantees, and existing helpers over speculative abstractions, new frameworks, or extra dependencies.

### Architectural Boundaries

- `backend/src/lighthouse_engine/domain/` must import only Python stdlib and `lighthouse_engine.errors`.
- `polars` usage is restricted to `lighthouse_engine.infrastructure`.
- Production code (`backend/`, `frontend/`) must **never** import from `lighthouse-lab/`.
- Do not introduce new dependencies or Alembic migrations unless strictly necessary and discussed first.
- Never include real personal, financial, or sensitive user datasets in tests, fixtures, or issues—use synthetic data only.
- Avoid machine-specific absolute paths in code, configuration, or tests.

---

## Types of Contributions

- **Bug reports & reliability edge cases** — Parser edge cases, checksum/ownership mismatches, lock/cancellation bugs, or SQLite/filesystem inconsistencies.
- **Automated tests** — Especially cross-platform (Linux/macOS/Windows) edge cases and crash-recovery coverage.
- **Focused bug fixes & security hardening** — Minimal, well-tested fixes inside implemented modules.
- **Documentation improvements** — Clarifying setup, API contracts, architecture docs, or troubleshooting notes.
- **Feature proposals** — Discuss alignment with [docs/MVP_SCOPE.md](docs/MVP_SCOPE.md) and [docs/DEVELOPMENT_ROADMAP.md](docs/DEVELOPMENT_ROADMAP.md) in an issue before implementing deferred or unscheduled roadmap phases. *(Note: Full Phase 6 feature UI workflows remain gated on completing user-outreach validation.)*

---

## Reporting Bugs & Proposing Features

- **Bugs:** Search existing issues first. Include your OS, Python/Node versions, commit SHA, exact steps to reproduce using **synthetic** data, expected vs. actual behavior, and error codes (`X-Request-ID` / `ErrorResponse` code, not private paths).
- **Features:** Explain the concrete reliability problem, how it fits Lighthouse's local-first single-user scope, and any impact on memory limits, persistence, or existing invariants.
- **Security vulnerabilities:** **Do not** open public issues for security bugs. Follow [SECURITY.md](SECURITY.md).

---

## Development Environment Setup

### Prerequisites

- Git
- [uv](https://docs.astral.sh/uv/) (manages CPython `3.12.16` via `.python-version`)
- Node.js `22.x` and `pnpm` (`11.x`) for `frontend/`

> **Windows note:** Run Python commands through `uv run --locked ...` rather than bare `python` to avoid Microsoft Store `WindowsApps` aliases.

### Install Dependencies

```bash
git clone https://github.com/Rajendra-Patil-0017/Lighthouse.git
cd Lighthouse
```

Backend (`backend/`):

```bash
cd backend
uv lock --check
uv sync --locked
```

Frontend (`frontend/`):

```bash
cd frontend
pnpm install --frozen-lockfile
```

Feasibility laboratory (`lighthouse-lab/`, optional if working on Phase 0 experiments):

```bash
cd lighthouse-lab
uv lock --check
uv sync --locked
```

---

## Running Lighthouse Locally

Start the backend API on loopback (`127.0.0.1:8000`):

```bash
cd backend
uv run --locked uvicorn lighthouse_engine.api.app:create_app --factory --host 127.0.0.1 --port 8000 --no-access-log
```

Start the frontend development server (`127.0.0.1:5173`, proxying `/api` to `127.0.0.1:8000`):

```bash
cd frontend
pnpm dev
```

Tests automatically create isolated temporary workspaces (`tmp_path`). When running the server manually, set `LIGHTHOUSE_WORKSPACE` to an explicit scratch directory if you do not want to use the default OS application-data folder.

---

## Running Tests, Linting, Formatting & Type Checks

Run all checks for the areas you touched (and confirm CI parity) before opening a pull request:

### Backend (`backend/`)

```bash
uv lock --check
uv run --locked pytest -q
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy
```

Key backend conventions (configured in [backend/pyproject.toml](backend/pyproject.toml)):
- Line length `100`, Ruff rules `["E", "F", "I", "UP", "B"]`, target Python `3.12`.
- Strict Mypy typing across `src/` (`disallow_untyped_defs = true`, `no_implicit_optional = true`).

### Frontend (`frontend/`)

```bash
pnpm typecheck
pnpm lint
pnpm test:run
pnpm build
```

Key frontend conventions (configured in [frontend/eslint.config.js](frontend/eslint.config.js)):
- TypeScript strict mode (`no-explicit-any`, `consistent-type-imports`).
- Do not modify `frontend/src/` foundation layout or design tokens without checking [docs/design/DESIGN.md](docs/design/DESIGN.md).

### Laboratory (`lighthouse-lab/`)

```bash
uv lock --check
uv run --locked pytest -q
uv run --locked ruff check .
uv run --locked ruff format --check .
```

---

## Pull Request Workflow

1. Create a focused branch from `main` (e.g., `fix/csv-header-validation` or `docs/update-setup-steps`).
2. Keep commits focused, clean, and atomic; follow existing [Conventional Commit](https://www.conventionalcommits.org/) style (`feat(...)`, `fix(...)`, `docs(...)`, `chore(...)`).
3. Run `git diff --check` and all relevant local verification commands above.
4. Open a pull request against `main` summarizing:
   - What changed and why.
   - Reliability, data-integrity, or schema compatibility impact.
   - Exact verification commands executed and their results (noting any platform-specific skips).
5. Address maintainer review feedback cleanly without bundling unrelated refactors or feature scope creep.

---

## License

Lighthouse is released under the [MIT License](LICENSE). By submitting a contribution, you agree that your contribution will be licensed under the MIT License (`Copyright (c) 2026 Rajendra-Patil-0017`). No separate Contributor License Agreement (CLA) is required.
