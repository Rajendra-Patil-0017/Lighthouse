# Lighthouse Competitive UI/UX Analysis

> **Access Date:** `2026-12-07`  
> **Method & Integrity Note:** Findings below distinguish directly observed characteristics from official documentation/announcements vs. Lighthouse design recommendations. No screenshots, proprietary assets, or unverified behaviors were fabricated.

---

## 1. Prioritized Product Profiles

### 1.1 Microsoft Power Query (Power Query Editor)
- **Source**: Microsoft Learn — Power Query documentation ([learn.microsoft.com/en-us/power-query](https://learn.microsoft.com/en-us/power-query/), accessed `2026-12-07`).
- **Observed Characteristics**:
  - Multi-pane layout: top ribbon (*Home, Transform, Add Column, View*), left *Queries* pane, top formula bar (M code), center *Data Preview* grid, and right *Query Settings / Applied Steps* vertical step list.
  - Clicking any historical step in *Applied Steps* updates the central preview grid to the exact state at that step; steps expose gear icons for editing parameters.
  - Optional *Column Quality* (valid / error / empty %) and *Column Distribution* histograms sit directly above column headers.
- **Usability Weaknesses**: Heavy Office-style ribbon tabs add cognitive clutter; implicit *Changed Type* auto-inference runs silently after ingestion unless manually removed; formula bar exposes M syntax prematurely to non-technical users.
- **Adopt**: Chronological linear **Applied Steps** inspector with click-to-preview state per step + inline column quality summary bars directly in column headers.
- **Avoid**: Multi-tab Excel ribbon chrome and silent auto-inserted type-conversion steps.

### 1.2 OpenRefine
- **Source**: OpenRefine Official User Manual ([docs.openrefine.org](https://docs.openrefine.org/), [Facets](https://docs.openrefine.org/manual/exploring/facets), [Transforming](https://docs.openrefine.org/manual/transforming), accessed `2026-12-07`).
- **Observed Characteristics**:
  - Tabular grid supporting paginated millions-of-rows inspection (`Rows` vs `Records` toggle) driven by column-header dropdown menus.
  - Left panel houses interactive **Facets** (Text frequency counts, Numeric histograms, Timeline) + a dedicated **Undo / Redo** chronological step ledger with JSON extract/apply replay.
  - Supports deterministic cell transformations and value clustering (*Key Collision*, *Nearest Neighbor*).
- **Usability Weaknesses**: Dated Java-era UI visual hierarchy; GREL expression dialogs intimidate non-programmers; lacks modern deployment-ready validation contracts and atomic publication separation.
- **Adopt**: Instant value-frequency **Facet** filtering to spot dirty categories/outliers fast + transparent replayable step history.
- **Avoid**: Raw expression modals (`GREL`) as the primary user path and legacy multi-pane clutter.

### 1.3 Dataiku DSS (Prepare Recipe & Data Quality Rules)
- **Source**: Dataiku DSS Documentation — Prepare Recipe & Data Quality Rules ([dataiku.com](https://www.dataiku.com/), Data Preparation / Quality Rules docs, accessed `2026-12-07`).
- **Observed Characteristics**:
  - Split workspace pairing a sequential vertical **Script** pane (step cards for filter, flag, cleanse) on the left with a live column preview grid on the right.
  - Distinguishes **Filter invalid rows** from **Flag invalid rows** (isolating bad records rather than silently deleting) and pairs dataset-level **Data Quality Rules** with *Extract Failed Rows* audit isolation.
  - Semantic column meanings drive context-aware column analyzer profiles and cleanup suggestions.
- **Usability Weaknesses**: Surrounded by heavy enterprise Flow DAGs, collaboration permissions, workspaces, and ML/AI suites irrelevant to single-user local spreadsheet work.
- **Adopt**: Clean **Linear Script Panel + Live Preview Grid** split and first-class **"Flag / Quarantine invalid rows instead of dropping"** UX semantics.
- **Avoid**: Visual Flow DAGs, enterprise project governance menus, and ML workspace bloat.

### 1.4 Dagster UI
- **Source**: Dagster Docs — Asset Checks & UI Logging ([docs.dagster.io/guides/automate/asset-checks](https://docs.dagster.io/guides/automate/asset-checks), [docs.dagster.io/dagster-ui/logging](https://docs.dagster.io/dagster-ui/logging), accessed `2026-12-07`).
- **Observed Characteristics**:
  - Integrates asset freshness/health badges (*Healthy*, *Warning*, *Degraded*, *Unknown*) directly beside execution runs, blocking **Asset Checks** (`Passed`, `Failed`, `Not Run`), and filterable structured logs (`DEBUG`/`INFO`/`WARNING`/`ERROR`).
  - Blocking checks visually halt downstream publication when `ERROR`-severity checks fail.
- **Usability Weaknesses**: Engineering-heavy graph lineage terminology (*materialization*, *partition backfills*, *sensors*) assumes Python/orchestration fluency unfamiliar to spreadsheet users.
- **Adopt**: First-class operational visibility—explicit separation of *Run executed* vs *Quality checks passed*, blocking failure states, and clean filterable run history/logs.
- **Avoid**: Node-graph lineage canvas as primary navigation and DevOps jargon (*materializations*, *daemons*, *ticks*).

### 1.5 DuckDB Local UI
- **Source**: DuckDB Documentation & Announcement ([duckdb.org/docs](https://duckdb.org/docs/), [Introducing the DuckDB Local UI](https://duckdb.org/2025/03/12/duckdb-ui.html), accessed `2026-12-07`).
- **Observed Characteristics**:
  - Lightweight localhost browser app launched explicitly from local CLI (`duckdb -ui` on `http://localhost:4213`) running entirely against local files/memory.
  - Clean catalog sidebar (tables/views), virtualized high-speed results grid, inline per-column summary statistics (histograms, null %, distinct counts), and instant CSV/XLSX/Parquet export.
- **Usability Weaknesses**: SQL-notebook centric—assumes users author SQL queries rather than governed repeatable cleanup pipelines with contracts and recovery approvals.
- **Adopt**: Calm local-first browser ergonomics, fast table + inline column stats sidebar/inspector, and frictionless local export controls.
- **Avoid**: SQL notebook editors (unsupported/out-of-scope for Lighthouse's deterministic 6-operation MVP).

### 1.6 Tableau Prep (Supporting Reference)
- **Source**: Tableau Help Documentation ([help.tableau.com](https://help.tableau.com/), Tableau Prep workspace docs, accessed `2026-12-07`).
- **Observed Characteristics**: Coordinates a linear *Changes* log alongside a card-based *Profile Pane* (value distributions) linked interactively to the bottom *Data Grid* (clicking a bar filters rows immediately).
- **Adopt (Selective)**: Linked **Profile Card <-> Row Grid** filtering for future Phase 3 profiling so users can click a problematic value/error bar and immediately inspect matching rows.
- **Avoid**: Multi-branch visual Flow canvas.

---

## 2. Competitive Analysis Matrix

| Product | Functional Strengths | Visual Strengths | Observed Limitations | Relevant Lighthouse Pattern | Source |
|---|---|---|---|---|---|
| **Microsoft Power Query** | Linear *Applied Steps* with click-to-inspect state; column quality bars | Clear 3-pane step/preview mental model | Heavy Office ribbon; silent auto type casting; M formula exposure | **Linear step-list inspector + inline column quality bars** (without auto-cast or ribbon bloat) | Microsoft Learn (`2026-12-07`) |
| **OpenRefine** | Faceted frequency filtering; transparent Undo/Redo operation ledger | Fast high-density cell scanning | Dated visual hierarchy; intimidating GREL scripting; weak output contracts | **Facet-style outlier/value frequency filtering + step ledger** (point-and-click, no GREL) | OpenRefine Manual (`2026-12-07`) |
| **Dataiku DSS** | Sequential Prepare script + row-flagging vs deletion; dataset Quality Rules | Clean script-beside-grid split; distinct invalid-cell highlights | Complex enterprise platform; heavy Flow DAG; steep onboarding | **Linear pipeline step rail beside preview grid + quarantine-first failure semantics** | Dataiku Docs (`2026-12-07`) |
| **Dagster UI** | Blocking asset checks; clear health/failure propagation; structured logs | High-clarity status badges & run timelines | Graph-first mental model; data-eng jargon unhelpful for spreadsheet operators | **Explicit execution vs contract pass/block visibility & run history audit trail** | Dagster Docs (`2026-12-07`) |
| **DuckDB Local UI** | Instant localhost UX; inline null/distinct/histogram table summaries; clean export | Crisp modern catalog + virtualized grid | SQL-first notebook assumes coding fluency; no approval/quarantine workflow | **Lightweight localhost shell, responsive table explorer, inline column stats** | DuckDB Docs (`2026-12-07`) |
| **Tableau Prep** | Coordinated Profile cards filtering Data Grid rows + *Changes* audit trail | Immediate visual link between issue summaries & rows | Branching visual Flow canvas unnecessary for linear pipelines | **Linked issue/profile selection filtering underlying data/quarantine grid** | Tableau Help (`2026-12-07`) |

---

## 3. Scope Guardrail Rationale: Why No Visual DAG Editor?

1. **MVP Scope Contract**: `docs/MVP_SCOPE.md` defines **reusable linear pipelines** (6 deterministic operations) and explicitly lists *Visual DAG pipeline builder* and *React Flow integration* under **LATER — Deferred Features**.
2. **Cognitive Fit**: Monthly spreadsheet workflows (load file -> normalize -> cast decimals -> deduplicate -> check contract -> export) are inherently **sequential**. Linear numbered step lists (like Power Query *Applied Steps* and Dataiku *Prepare*) are far easier for non-engineers to audit and troubleshoot than pan-and-zoom node graphs.
3. **Hardware Fit**: Avoiding graph-canvas libraries protects the target `~7.69 GiB` RAM local environment and keeps Part 1.4 lightweight.
