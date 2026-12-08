# Google Stitch Design Exploration (`Part 1.4.2`)

> **Exploration Date:** `2026-12-07`  
> **Status:** `DESIGN EXPLORATION COMPLETE — AWAITING DEVELOPER SELECTION`  
> **Project:** `Lighthouse — Frontend Design Exploration` (`projects/16853736077128776545`, `PRIVATE`, `DESKTOP` `2560x2048` exported preview framing `1440x900` workspace)

---

## 1. Stitch MCP Verification & Non-Sensitive Input Discipline

- **Server Status**: Verified `StitchMCP` configured, authenticated, and operational (`create_project`, `get_project`, `list_projects`, `list_screens`, `generate_screen_from_text`, `download_file` verified live).
- **Privacy & Safety**: Only non-sensitive architectural specs and plain-language readiness labels were sent to Stitch—no credentials, API tokens, real donor data, local file paths, or backend code. Signed `downloadUrl` strings were omitted from committed `metadata.json` files.
- **Reference Handling**: Exported `reference.html` files load `cdn.tailwindcss.com` and Google Fonts (`Inter`, `JetBrains Mono`, `Material Symbols Outlined`) strictly for design reference previews; production React implementation (`Part 1.4.3`) will bundle styling and fonts cleanly offline without copying Stitch CDN scripts.

---

## 2. Generated Concepts & Export Inventory

| Direction | Screen ID | Exported Assets | Theme | Design System ID |
|---|---|---|---|---|
| **A — Engineering Workspace** | `cbcc8a68a3694930af9cbec642c5b4e3` | [overview.png](direction-a/overview.png), [reference.html](direction-a/reference.html), [metadata.json](direction-a/metadata.json) | Dark-first (`#0a1322` / `#131c2b`) | `assets/d4b9d4bd12914a2aaccb73d6b1b8c88f` |
| **B — Minimal Data Studio** | `f8a19be2fe1b46139e79dcd2a57f2a51` | [overview.png](direction-b/overview.png), [reference.html](direction-b/reference.html), [metadata.json](direction-b/metadata.json) | Light-first (`#f9f9ff` / `#ffffff`) | `assets/2968e4bdabd843c3a9c87be9e9375475` |
| **C — Reliability Command Center** | `d3d4598b87604d4f8916e88e02a96bc9` | [overview.png](direction-c/overview.png), [reference.html](direction-c/reference.html), [metadata.json](direction-c/metadata.json) | High-contrast mixed (`#0B1423` rail + `#ffffff` cards) | Inline Stitch project variant |

---

## 3. Visual Inspection & Accessibility Audit Results

### Direction A — Engineering Workspace ([overview.png](direction-a/overview.png))
- **Visual Characteristics**: Compact ~216px dark rail with `Planned` pills on `Datasets`/`Pipelines`/`Executions`, crisp `44px` header (`Overview` + `Local Deployment` + `API Connected (v1)`), side-by-side **System Readiness Matrix** + **Foundation Summary** (`v0.1.0.dev0`), and a crisp bottom **Planned Platform Modules** table.
- **Observed Strengths**: High data density well-suited to `1366x768` laptops; explicit `Planned` tags in both sidebar and main table; clean tabular alignment (`tabular-nums`); strong dark contrast (`#dae2f8` on `#0a1322` = `14.36:1`, `#87929a` on `#131c2b` = `5.38:1`, `#4de082` = `10.01:1`).
- **Observed Weaknesses / Issues**:
  1. Header badge `"5/5 Operational"` risks subtly reading as full-platform operational status rather than *"5/5 Foundation Checks Passed"*.
  2. Top-left Lighthouse emblem rendered as a pale yellow `T`/column icon rather than a clean geometric lighthouse beacon.
  3. Below `y ~550px`, dark floor space remains empty, and `Planned` sidebar rows lack `aria-disabled` / `aria-current="page"` markup in `reference.html`.

### Direction B — Minimal Data Studio ([overview.png](direction-b/overview.png))
- **Visual Characteristics**: Light-first `#f9f9ff`/`#ffffff` workspace with `240px` sidebar, crisp single-column **Workspace Readiness** checklist (`Local API is connected`, `Configuration is valid`, `Workspace folder is available`, `Database is ready`, `Schema is up to date`), collapsed `> Technical details` + `Version 0.1.0.dev0 · API v1 · Local single-user mode` badge, and 3 **Upcoming Capabilities (Not Yet Implemented)** cards.
- **Observed Strengths**: Lowest cognitive friction for non-technical spreadsheet operators; plain-language wording completely avoids internal DB jargon; clear promise orientation (*"When incoming spreadsheets change..."*); clean semantic `<aside>`/`<nav>`/`<main>` with `aria-current="page"`.
- **Observed Weaknesses / Issues**:
  1. Left sidebar omits `Planned` badges on `Datasets`/`Pipelines`/`Executions`, giving users no hint before clicking that those views are placeholders.
  2. Stitch's generated outline/muted token `#707881` on `#ffffff` measures **`4.48:1`**, narrowly failing WCAG AA normal-text `4.50:1` (must be replaced with `#475569` at `7.24:1` or `#40474f` at `9.41:1`).
  3. Bottom ~40% of desktop viewport is empty; `Theme: Light` looks like a static badge rather than an obvious toggle switch.

### Direction C — Reliability Command Center ([overview.png](direction-c/overview.png))
- **Visual Characteristics**: Dark Midnight Navy `#0B1423` sidebar paired with a signature top `52px` **Integrity & Readiness** strip, an explicit amber-tinted scope-clarification banner, two-column **System Foundation Verification** (`PASS` badges + `Verified on startup`) and **Environment & Error Handling Guarantees** (`Zero-Silent-Failure Contract`), and a 3-stage bottom roadmap strip.
- **Observed Strengths**: Explicitly communicates that *foundation checks ready* does **not** imply validated datasets (`Foundation Checks Active — Processing Modules Planned`); strong `PASS` hierarchy; clear separation of future Critical/Warning/Blocked semantics.
- **Observed Weaknesses / Real Visual Bugs Caught**:
  1. **Header Clipping Bug**: In the `52px` top strip, `"Schema: Up"` is visibly **truncated/clipped** under the `"Foundation Stage Only"` badge due to horizontal crowding across 6 items.
  2. **Amber Semantic Conflict**: Using an amber warning box (`!`) for the informational *"Foundation Checks Active"* notice makes a healthy `200 OK` state look like a degraded warning.
  3. **Premature Error Dots**: Red/amber bullets under `"Zero-Silent-Failure Contract"` inside Band 2 look at a quick glance like active critical/warning alerts rather than future contract definitions.
  4. **Baseline Wrapping & Low-Contrast Footer**: `"Stage 2: Linear Pipelines"` wraps onto two lines misaligning with Stages 1 and 3; sidebar `"Theme: Light"` label lacks contrast on `#0B1423`; `#707881` (`4.48:1`) appears in card tags.

---

## 4. Non-Ready, Disconnected & Responsive Accommodation Plan

*(Only the shared ready-state Overview was generated in Part 1.4.2 per instructions; remaining states and responsive breakpoints require Part 1.4.3–1.4.4 implementation and live browser testing.)*

| State / Viewport | How Chosen Shell Must Accommodate It (Part 1.4.3 Specification) |
|---|---|
| **Initial Loading** | Skeleton placeholders preserving exact card/table row height (no cumulative layout shift) with `prefers-reduced-motion` static shimmer/opacity. |
| **Backend Connected, Not Ready (`503`)** | Replace green `Ready` indicators cleanly with itemized failed/uninitialized checks (`database` / `schema: incompatible_schema`) + `role="alert"` banner; keep liveness (`API Connected`) distinct from `503` readiness. |
| **Backend Disconnected / Invalid JSON** | Wipe stale cached readiness ticks immediately; show persistent red offline banner explaining local backend is unreachable + retry action. |
| **Planned Modules (`/datasets`, `/pipelines`, `/executions`)** | Honest empty/planned boundary panel explaining Phase 2–5 scope without fake upload forms or active run triggers. |
| **Laptops (`1366x768`, `1280px`) & Tablet/Mobile (`<1024px`)** | Top bar wraps/condenses before clipping (`min-w-0` + priority collapsing); sidebar collapses to icon rail or slide-over drawer `<1024px`; tables scroll strictly inside their container without page horizontal overflow. |
| **Accessibility Notice** | Static HTML/PNG inspection confirms landmark structure and highlights `#707881` contrast fixes; **working keyboard focus (`SC 2.4.11`), focus trapping in drawers, screen-reader `aria-live` announcements, and full WCAG 2.2 AA compliance remain Part 1.4.3–1.4.4 verification requirements**. |
