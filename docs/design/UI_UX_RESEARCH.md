# Lighthouse UI/UX Research, Design System & Reliability Strategy

> **Access & Status Date:** `2026-12-07`  
> **Scope Notice:** This document captures **Part 1.4.1** pre-implementation UI/UX research, provisional workflow hypotheses, design-system recommendations, reliability UX rules, and accessibility/responsive targets. No production frontend code exists yet (`Parts 1.4.2–1.4.4` and `Phases 2–7` remain unimplemented).

---

## 1. Project Understanding & Scope Separation

| Category | Actual State (`2026-12-07`) | UI Implication |
|---|---|---|
| **Currently Implemented (`backend/`, Parts 1.1–1.3)** | Domain IDs/enums, `AppConfig` workspace ownership, path containment, allowlisted logs, FastAPI v1 (`GET /api/v1/health`, `/api/v1/health/ready`, `/api/v1/system/info`, `/openapi.json`), SQLite `WAL`/`FULL` + Alembic `6e11cee40bf5` (`datasets`, `artifacts`, `source_snapshots`), exclusive artifact writes, bounded SHA-256 verification. | **Part 1.4** UI shell can connect to real liveness, 4-check readiness (`configuration`, `workspace`, `database`, `schema`), and system-info APIs immediately. |
| **Approved Future MVP (17 MUST HAVE items)** | CSV/XLSX ingestion & export, immutable deletable snapshots, profiling, explainable recommendations, 6 deterministic transforms, linear pipelines, version approval, quality contracts, quarantine & duplicate conflict handling, manual execution, conservative rename detection, human-approved recovery, crash-safe publication, execution history, basic quality dashboard, synthetic NGO donations case study. | Navigation and workflows must cleanly accommodate these 17 modules without clutter—planned modules must clearly display *"Planned / Not Yet Implemented"* states rather than fake functionality. |
| **Explicitly Deferred (`LATER`)** | Visual DAG builder, React Flow, JSON/REST/SQL connectors, scheduled execution, folder watching, advanced privacy/schema recovery, column lineage, append ingestion, online demo, AI assistance. | **Do not** design DAG node graphs, schedule cron editors, SQL consoles, chat/AI assistants, or multi-tenant team switchers. |
| **Unvalidated Product Assumptions** | Non-technical spreadsheet users' comfort with explicit approval gates, tolerance thresholds, quarantine inspection terminology, 24h recovery approval TTL, and `Decimal(18, 2)` scale expectations. | **0 of >=10** user interviews completed. Workflow specs below are **design hypotheses**, pending outreach before locking detailed Phase 2–6 feature UIs. |

---

## 2. Target User & Provisional Workflow Hypotheses

**Hypothesis Profile**: Individuals or small-team operators (e.g., an NGO finance/operations coordinator using recurring monthly CSV/XLSX exports) who know basic spreadsheets, repeat similar cleanup routines monthly, depend on exact currency numbers, and are harmed when silent coercions or overwrites corrupt reports.

### 2.1 Primary Happy-Path Hypothesis

`Import Dataset` -> `Inspect Raw Snapshot & Profile` -> `Review Detected Issues & Suggestions` -> `Configure & Order Linear Pipeline Steps` -> `Approve Specific Pipeline Version` -> `Execute Manually` -> `Inspect Quality Contract & Publication Status` -> `Export Validated Output`

### 2.2 Exceptional & Reliability Workflow Hypotheses

| Scenario | Required UI Communication & Entry Point |
|---|---|
| **Invalid / Corrupt File** | Structured error card with plain-language cause (`HTTP_400`/`DATA_INTEGRITY`), server `X-Request-ID`, zero raw paths/secrets leaked, no half-created dataset entry. |
| **Schema Drift (Extra/Missing Columns)** | Prominent pre-execution banner halting automatic run; clear diff showing expected vs. incoming columns. |
| **Unexpected Column Rename** | Side-by-side candidate mapping suggestion (`old -> candidate_new`) requiring explicit human confirmation bound to snapshot checksum + pipeline version—never silent auto-map. |
| **Failed Execution** | Explicit terminal failure state (`FAILED`/`CANCELLED`), step where failure occurred, safe diagnostic summary, and one-click confirmation that prior published output remains untouched. |
| **Quarantined Records** | Dedicated quarantine inspector separating clean row count (`retained`) from `removed` (approved dedup) and `quarantined` (failed casts / conflicting IDs) with plain-English rule reason per row. |
| **Rejected / Expired Recovery** | Clear `REJECTED`/`EXPIRED` badge explaining run was aborted safely and no output was altered; option to edit pipeline or re-review new mapping. |
| **Previous Output Preservation** | Always surface *"Last Published Output (vN, Timestamp, Checksum)"* distinctly alongside any failed/blocked/awaiting-approval run so users never assume latest upload overwrote good data. |

### 2.3 Unresolved Questions Requiring User Outreach (`>= 10` Potential Users Gate)

1. Do spreadsheet operators understand the distinction between **snapshot import**, **execution**, and **publication**, or does that terminology create friction?
2. Which metrics build actual trust after a failed monthly run—record-accounting equations (`Input = Retained + Removed + Quarantined`), SHA-256 checksums, or side-by-side before/after cell diffs?
3. How do non-technical users prefer to resolve conflicting duplicate transaction IDs without accidentally picking one arbitrarily?
4. Does an approval step before running a modified pipeline feel reassuring or tedious on tight monthly deadlines?
5. Is a dense technical workspace (table-first) or a guided calm layout easier to scan on standard `1366x768` / `1440x900` Windows laptops?

---

## 3. Visual & Interaction Research Synthesis

Evaluated production engineering and developer-workspace tools: **Linear** ([linear.app/method](https://linear.app/method), accessed `2026-12-07`), **Raycast** ([raycast.com/blog](https://raycast.com/blog), accessed `2026-12-07`), **Supabase Studio** ([supabase.com](https://supabase.com), accessed `2026-12-07`), and **GitHub Primer** ([primer.style](https://primer.style/), accessed `2026-12-07`).

| Principle Observed | Adopt for Lighthouse | Avoid for Lighthouse |
|---|---|---|
| **Surface Hierarchy & Borders** (Linear, Supabase, Primer) | Crisp `1px` hairline structural borders + subtle surface stepping (`#FFFFFF` / `#F8FAFC` light; `#0B1423` / `#1E293B` dark) so dense tables separate cleanly without heavy drop shadows. | Pure `#000000` canvas, heavy glassmorphism/blur, glowing neon cards, decorative gradients. |
| **Semantic Primitives** (Primer) | Functional token roles (`--bg-surface`, `--text-primary`, `--status-danger-bg`) engineered for >=4.5:1 text and >=3.0:1 UI contrast across Light & Dark themes. | Hardcoded raw hex colors scattered inside components or marketing-style rainbow pills. |
| **Typography & Tabular Discipline** (Linear, Supabase, Raycast) | Clean sans-serif (`Inter`) for UI prose + `tabular-nums` + monospace (`JetBrains Mono`) for opaque IDs, timestamps, checksums, and request IDs. | Tight negative tracking on small data labels or serif display headers inside working tables. |
| **Keyboard Navigation & Action Density** (Linear, Raycast) | Full keyboard traversal (`Tab`, arrow grid navigation in later phases), persistent `Esc` dismissal, `Ctrl/Cmd+K` as an optional fast jump *accelerator* (not the sole discovery path). | Hiding essential reliability actions inside undocumented single-letter shortcuts or mandatory command bars. |
| **Structured Table Anatomy** (GitHub Primer `DataTable`, Supabase Table Editor) | Dedicated table header bar (title, count, search/filter, explicit status), sortable column buttons, clear row identifiers, skeleton loading without layout shift. | Oversized padded "SaaS stat cards" pushing the actual dataset table below the fold. |

---

## 4. Initial Design System Recommendations

### 4.1 Color Evaluation & WCAG Contrast Audit

Evaluated the six candidate tokens from project guidelines using exact WCAG 2.2 relative luminance math:

| Candidate / Recommended Token | Role | Contrast Check (Verified) | Design Decision |
|---|---|---|---|
| **Midnight Navy** `#0B1423` | Dark canvas base / Light primary brand header/ink | `#0B1423` on `#F8FAFC`: **`17.63:1`** (AAA) | **Adopt** as primary Light ink & Dark app floor. |
| **Graphite** `#1E293B` | Dark elevated cards/sidebar / Light secondary ink | `#1E293B` on `#F8FAFC`: **`13.98:1`** (AAA); `#E2E8F0` on `#1E293B`: **`11.87:1`** | **Adopt** for elevated Dark surfaces & strong UI text. |
| **Cloud** `#F8FAFC` | Light app canvas | `#F8FAFC` on `#0B1423`: **`17.63:1`** (AAA) | **Adopt** with Pure `#FFFFFF` card surface above `#F8FAFC` canvas. |
| **Slate** `#64748B` -> **Slate-600** `#475569` | Muted/secondary copy | `#64748B` on `#F8FAFC`: **`4.55:1`** (fails on `#F1F5F9` at **`4.34:1`**); `#475569` on `#F8FAFC`: **`7.24:1`** / on `#F1F5F9`: **`6.92:1`** | **Adjust Light muted text to `#475569`** for reliable AA/AAA margin; `#94A3B8` on Dark `#0B1423` (**`7.19:1`**). |
| **Ocean Blue** `#38BDF8` + **Sky-700** `#0369A1` | Interactive CTA, active nav, focus rings | `#38BDF8` on `#F8FAFC`: **`2.05:1`** (FAILS); on `#0B1423`: **`8.61:1`** (PASS). `#0369A1` on `#F8FAFC`: **`5.67:1`**; `#FFFFFF` on `#0369A1`: **`5.93:1`** | **Use `#0369A1` (Light) and `#38BDF8` (Dark)** as primary interactive accent! |
| **Beacon Amber** `#FBBF24` + **Amber-700** `#B45309` | **Reserved for Warning / Needs-Approval states & small brand mark only** | `#FBBF24` on `#F8FAFC`: **`1.60:1`** (FAILS); on `#0B1423`: **`11.05:1`** (PASS). `#B45309` on `#FFFBEB`: **`4.84:1`** | **Resolve semantic conflict:** Never use Amber for neutral CTAs; reserve Amber (`#B45309` light / `#FBBF24` dark) strictly for warning/approval cues & small beacon icon accent. |
| **Success** `#15803D` (L) / `#4ADE80` (D) | Validated, ready, published | `#15803D` on `#F0FDF4`: **`4.79:1`**; `#4ADE80` on `#0B1423`: **`10.58:1`** | Pair always with icon + text label (never color alone). |
| **Danger** `#B91C1C` (L) / `#F87171` (D) | Failed, corrupt, blocked, destructive | `#B91C1C` on `#FEF2F2`: **`5.91:1`**; `#F87171` on `#0B1423`: **`6.67:1`** | Explicit icon (`AlertOctagon`) + plain-language cause. |

### 4.2 Typography, Spacing, Borders & Motion

- **Font Stack**: `Inter` (self-hosted/system fallback `system-ui, -apple-system, sans-serif`) for UI prose; `JetBrains Mono` (`ui-monospace, monospace`) for IDs (`ds_...`, `req_...`), SHA-256 prefixes, schema types, and numeric `font-variant-numeric: tabular-nums`.
- **Scale**: Page title `20px` (600), Section heading `15px` (600), Body/table cell `13–14px` (400/500), Technical metadata `12px` (500 mono). Line-height `1.45`–`1.5` prose, `1.3` compact table rows.
- **Spacing & Radius**: `4px` base unit (`8px`, `12px`, `16px`, `24px`); `6px` radius for controls/inputs, `8px` for cards/panels, `4px` for badges (restrained, sharp workspace feel).
- **Borders & Icons**: `1px solid` semantic hairline borders (`#E2E8F0` light, `#1E293B`/`#334155` dark); Lucide icons (`16px` inline, `20px` nav) paired with explicit text labels for critical states.
- **Motion & Focus**: Subtle `120ms` state transitions disabled automatically under `prefers-reduced-motion: reduce`; `2px` solid outer focus ring with `2px` offset meeting >=3:1 contrast.

---

## 5. Reliability-Focused UX Principles (Mandatory Future Requirements)

1. **Processed != Published**: Execution summary must show pipeline run completion separately from publication status (`PUBLISHED` vs. `BLOCKED_BY_CONTRACT` vs. `STAGED`).
2. **No Silent Failures**: Any halted, aborted, rejected, or corrupt run surfaces a persistent failure banner on both Overview and Dataset views with failure stage and `request_id`.
3. **Explainable Quarantine**: Every quarantined row shows the exact violated rule, severity (`Critical` / `Standard`), and why it could not pass—never an unexplained row count drop.
4. **Original vs. Transformed Diff**: Transformation previews allow comparing raw string value (`snapshots/`) against candidate transformed value side-by-side.
5. **Stale / Unavailable Integrity**: If `/api/v1/health/ready` reports `503` or file verification fails (`MISSING`, `CHECKSUM_MISMATCH`), replace stale metrics with explicit warning states.
6. **Destructive Action Guardrails**: Dataset/snapshot deletion requires naming affected artifacts, confirming shared pipelines are preserved, and disclosing WAL/SSD non-forensic limits.
7. **Conservative Rename Recovery**: Schema drift never auto-maps; candidates display similarity rationale and ask explicit one-time confirmation bound to snapshot checksum + pipeline version.
8. **Previous Published Output Anchor**: Always keep a stable link/indicator to the last verified output whenever a new run fails or awaits approval.
9. **Meaningful Execution History**: History rows record timestamp, dataset snapshot ID, pipeline version, row accounting (`Input = Retained + Removed + Quarantined`), and final status.
10. **Honest Quality Representation**: Avoid opaque composite "A+ 98%" vanity scores without raw pass/warn/quarantine/critical breakdowns; never show green success checks while checks are incomplete or skipped.

---

## 6. Responsive & Accessibility Strategy (WCAG 2.2 AA Targets)

| Viewport | Breakpoint | Strategy |
|---|---|---|
| **Desktop / Laptop (Primary)** | `>= 1024px` (`1280px`–`1440px+`) | Persistent `220px`–`240px` left sidebar (collapsible to icon rail on `1024px`), top `48px` status header, fluid main workspace (`max-w` tables scroll horizontally inside container, never page overflow). |
| **Tablet** | `768px`–`1023px` | Collapsible overlay drawer sidebar, stacked detail drawers for step inspection / run diffs. |
| **Mobile (Read/Status)** | `< 768px` | Hamburger drawer navigation, stacked readiness & execution status cards, clean error/approval summaries; clearly communicates desktop preference for complex multi-column transformation editing. |

- **Accessibility Targets (WCAG 2.2 AA)**: Semantic landmarks (`<nav>`, `<main>`, `<header>`), skip-to-content link, `2px` `3:1` visible focus rings not obscured by sticky bars (`2.4.11` / `2.4.13`), `aria-live="polite"` for status updates and `role="alert"` for failures, `aria-invalid` + `aria-describedby` on form errors, `prefers-reduced-motion` compliance, and **no claim of full WCAG compliance until automated + keyboard + screen-reader testing runs in Parts 1.4.3–1.4.4**.
