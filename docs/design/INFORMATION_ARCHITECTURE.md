# Lighthouse Information Architecture (`Part 1.4` & Future MVP)

> **Access Date:** `2026-12-07`  
> **Guiding Rule:** Organize navigation around **operator goals** (workspace health, datasets, repeatable pipelines, run verification/recovery), not micro-features. Every module cleanly separates **Part 1.4 Foundation** functionality from **Future MVP Phases (2–7)**.

---

## 1. Evaluation of Candidate Navigation Modules

| Candidate Module | Verdict | Placement & Reasoning |
|---|---|---|
| **Overview** | **Primary Nav (Item 1)** | Entry point answering: *"Is Lighthouse healthy & ready? Is anything blocked or awaiting my recovery approval? What changed last?"* |
| **Datasets** | **Primary Nav (Item 2)** | Central inventory of uploaded datasets, immutable snapshots (`snapshots/`), profiling stats, quarantined outputs, and CSV/XLSX exports (via contextual sub-tabs inside Dataset Detail—never separate top-level nav items). |
| **Pipelines** | **Primary Nav (Item 3)** | Reusable linear step lists (`Applied Steps` pattern), quality contract thresholds, version approval controls, and manual execution triggers. |
| **Executions & Recovery** | **Primary Nav (Item 4)** | Consolidated **Executions** ledger (run timeline, `Input = Retained + Removed + Quarantined` audit, blocking errors) with **Recovery Approvals** surfaced prominently as a top alert queue & dedicated contextual drawer/view when drift occurs. Avoids an empty dead "Recovery" nav tab during happy paths while ensuring blocked runs are impossible to miss. |
| **Data Quality** | **Contextual (Inside Datasets + Overview + Executions)** | Quality isn't an isolated task—operators need column quality summaries when inspecting a dataset, contract thresholds when editing a pipeline, and failure counts inside an execution run. Overview also summarizes recent quality/quarantine health. |
| **Settings / System** | **Footer Utility Nav (Bottom of Sidebar)** | Workspace path visibility (non-editable/safe summary), Light/Dark theme toggle, backend API diagnostics (`/api/v1/health/ready`, `/system/info`, version), and accessibility preferences (density / reduced-motion hints). Keeps primary workflow uncluttered. |

---

## 2. Proposed Navigation Hierarchy (4 Primary + 1 Utility)

```mermaid
flowchart LR
    SHELL["App Shell<br/>(Persistent Sidebar + Compact Health Header)"] --> OVR["Overview (/)<br/>Part 1.4: Live Readiness & Foundation Status<br/>Future: Attention Queue, Recent Runs, Quick Upload"]
    SHELL --> DS["Datasets (/datasets)<br/>Part 1.4: Planned Placeholder / Boundary Card<br/>Future: Dataset List -> Detail Tabs (Preview | Profile | Snapshots | Quarantine | Export)"]
    SHELL --> PIP["Pipelines (/pipelines)<br/>Part 1.4: Planned Placeholder / Boundary Card<br/>Future: Pipeline List -> Detail Tabs (Linear Steps | Quality Contracts | Versions & Approval)"]
    SHELL --> EXE["Executions (/executions)<br/>Part 1.4: Planned Placeholder / Boundary Card<br/>Future: Run History Ledger -> Run Detail (Audit | Quarantine Rows | Recovery Approval)"]
    SHELL --> SYS["System & Settings (/system)<br/>Part 1.4: Live Backend Diagnostics, Theme & Workspace Summary<br/>Future: Export/Retention Preferences"]
```

---

## 3. Foundation Routes (`Part 1.4`) vs. Future Feature Routes (`Phase 2+`)

| Route | Part 1.4 Foundation Behavior (Real Backend) | Future MVP Behavior (Phases 2–5) |
|---|---|---|
| `/` (**Overview**) | Live backend connection card calling `/api/v1/health`, `/api/v1/health/ready` (showing exact 4 checks: `configuration`, `workspace`, `database`, `schema`), `/api/v1/system/info`, plus clearly labeled **"Planned MVP Capabilities"** roadmap preview (`Not Yet Implemented`). | Action-needed queue (awaiting recovery approvals, blocked publications), recent executions table, last verified published output anchor, upload dropzone. |
| `/datasets` (**Datasets**) | Honest **Planned Module (`Phase 2`)** state explaining immutable snapshot storage & path containment already built in Part 1.3 vs. CSV/XLSX upload pending Phase 2.1–2.2. | Searchable dataset table -> `/datasets/:id` with sub-tabs: *Overview & Preview*, *Profile & Recommendations*, *Snapshots (Immutable/Delete)*, *Quarantine*, *Export*. |
| `/pipelines` (**Pipelines**) | Honest **Planned Module (`Phase 4`)** state explaining deterministic linear 6-op model + version approval rules. | Reusable linear pipeline table -> `/pipelines/:id` with *Linear Steps Rail + Live Preview*, *Quality Contract Rules*, *Approval History & Manual Run*. |
| `/executions` (**Executions**) | Honest **Planned Module (`Phase 4–5`)** state explaining execution state machine & recovery guarantees. | Filterable run history ledger + pending recovery filter -> `/executions/:id` showing step progress, `Input = Retained + Removed + Quarantined`, logs, and one-time recovery approval panel. |
| `/system` (**System & Settings**) | Live diagnostic checks (`/api/v1/health/ready`, API/schema status, Light/Dark theme switch, accessibility notes, OpenAPI `/openapi.json` link). | Default display preferences (number formatting preview, density, theme); safe deletion disclosures. |

---

## 4. Breadcrumbs, Contextual Entry Points & Error Recovery Flow

- **Breadcrumbs**: Shown on all nested routes (`Datasets > Monthly NGO Donations > Snapshot snap_01`), never needed on top-level root routes (`Overview`, `System`).
- **Multiple Safe Entry Points to Recovery**: Because missing a blocked monthly run defeats Lighthouse's core promise, any `AWAITING_RECOVERY_APPROVAL` or `FAILED` execution surfaces simultaneously as:
  1. A **global status counter pill** in the top bar (or Overview attention banner) linking directly to `/executions/:id/recovery`,
  2. A status badge on the affected **Dataset** row, and
  3. Top-sorted filter chip (`Needs Action`) in **Executions**.
- **Destructive Actions Placement**: *Delete Snapshot* / *Delete Dataset* lives inside Dataset Detail -> Danger Section (never inside table row swipe/icon buttons) behind explicit confirmation listing affected artifacts.
