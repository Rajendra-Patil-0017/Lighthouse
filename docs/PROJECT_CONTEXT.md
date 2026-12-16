# Project Context

> **Specification status:** Consolidated working specification derived from approved Part 0.2 project requirements. The original `DataForge` Master Project Blueprint v0.2 PDF and Technical Decision Addendum documents are not present in this workspace.

## Project Identity

- **Project name**: Lighthouse
- **Previous project name**: DataForge *(renamed to Lighthouse; refers to the same project)*
- **Product category**: Open-source Data Engineering & Reliability Platform
- **Tagline**: Navigate data with confidence.
- **Intended license**: MIT *(copyright holder attribution pending)*
- **Core promise**: *When incoming data changes, reusable workflows should never fail silently.*

## Problem Statement

Individuals and small teams who rely on spreadsheets for recurring data workflows frequently face silent breakages when incoming files change—such as renamed columns, unexpected text in financial fields, conflicting duplicate identifiers, or partial write failures. Standard spreadsheet workflows often coerce bad values silently or overwrite prior outputs without auditability.

## Product Vision

Provide a local-first, single-user reliability platform where recurring CSV and Excel workflows can be profiled, transformed deterministically, guarded by explicit quality contracts, recovered safely with human approval when schemas shift, and published atomically without risking silent data loss.

## Target Users & Reference Case Study

- **Target audience**: Individuals and small teams with basic spreadsheet knowledge who process recurring datasets.
- **Reference case study**: An NGO processing monthly donations spreadsheets using **synthetic data**.
  - Focuses on normalization, exact decimal casting, duplicate-key conflict detection, and contract validation.
  - **Disclaimer**: No actual NGO adoption, real donor data, or social-impact metrics are claimed or verified.

## Development Constraints

- Independent personal flagship project; solo developer assisted by AI coding agents.
- ~15–25 development hours per week; flexible, quality-first timeline.
- Zero-budget development; no mandatory cloud services or paid AI APIs.
- Local-first, single-user architecture.
- Long-term target: Windows, Linux, and macOS compatibility.
- Current development host: Windows 11 x86_64 with ~7.69 GiB usable physical RAM (requiring memory-conscious experiments).
- Progressive development with mandatory verification gates.

## Candidate Technology Stack

*(Uninstalled and subject to Phase 0 feasibility experiments; only `pytest` and `ruff` are installed in Part 0.2.)*

- **Backend / Data**: Python 3.12, Polars, FastAPI, Pydantic, SQLite, SQLAlchemy, Alembic, Parquet, `fastexcel`, `XlsxWriter`, `psutil`
- **Frontend**: React, TypeScript, Vite, Tailwind CSS, TanStack Table
- **Tooling / Testing**: `uv`, `pnpm`, Pytest, Ruff, Pyright, Vitest, Playwright

## Confirmed Requirements vs. Unverified Assumptions

### Confirmed Requirements

- Local-first, single-user application with zero mandatory cloud or AI services.
- Exact decimal representation for financial values (no binary float financial arithmetic).
- Immutable source snapshots (explicitly deletable) and snapshot-replacement monthly runs.
- Deterministic linear pipelines with version-specific approval and human-approved recovery.
- Crash-safe publication preserving prior successful outputs on failure.

### Unverified Assumptions

- Actual end-user demand among target spreadsheet users has not yet been validated.
- Polars, `fastexcel`, `XlsxWriter`, and SQLite performance/memory behavior on an ~8 GiB Windows host remains to be benchmarked (Parts 0.3–0.4).
- Exact 24-hour recovery approval expiry is provisional and requires implementation-level verification.
- Cross-platform behavior on Linux and macOS is a long-term goal not yet tested.

## Current Development Stage & User Research Gate

- **Current stage**: Phase 1 — Production Foundation (`Parts 1.1–1.4.4`), Phase 2 — Ingestion/Connectors/Management/Previews/Deletion (`Parts 2.1–2.4.3`), and Phase 3.1–3.2 — Data Profiling & Quality Assessment (`Parts 3.1.1–3.2.3`, accepted for documented Windows scope), plus `Part 3.3.1` Safe Transformation Foundation (`domain/transformations.py`, COMPLETE — accepted with documented Windows development scope warnings), `Part 3.3.2` Safe Column & Value Transformation Execution (`infrastructure/transformations.py`, COMPLETE — accepted with documented Windows development scope warnings), and `Part 3.3.3` Exact Type Conversions & Duplicate Removal (`infrastructure/transformations.py`, COMPLETE — accepted with documented Windows development scope warnings) are in place; `Part 3.3.4` (persistence, workers, APIs, derived artifact publication), `Part 3.4+` (recommendations, pipelines, quarantine, recovery), and `Phase 6` feature UI remain unimplemented.
- **User research gate**: At least **ten potential users** must be contacted before production UI development begins (Phase 1.4). All outreach results—including unsuccessful attempts—must be recorded honestly.

## Career & Portfolio Objectives

Lighthouse is designed to support progressive portfolio demonstrations using synthetic data, beginning with verifiable ingestion and dataset profiling before advancing to full pipeline execution, reliability recovery, and UI workflows.
