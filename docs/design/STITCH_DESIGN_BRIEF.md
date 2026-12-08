# Google Stitch MCP Assessment & Design Brief (`Part 1.4.1`)

> **Access Date:** `2026-12-07`  
> **Critical Rule:** **Zero designs were generated** during Part 1.4.1. This brief prepares **Part 1.4.2 — Google Stitch Design Exploration**, starting strictly with the **Application Shell & Overview Screen** across the three directions.

---

## 1. Google Stitch MCP Capability Assessment (Verified)

Inspected `<appDataDir>\mcp\StitchMCP\instructions.md`, all tool JSON schemas, and invoked read-only `list_projects` against the live `StitchMCP` server:

- **Configuration & Auth Status**: **Configured, authenticated, and responsive** (`list_projects` succeeded cleanly against live Google Stitch projects). Zero API keys or user credentials are exposed in docs.
- **Exposed Tools (18 tools verified)**:
  - **Projects**: `create_project`, `get_project`, `list_projects`, `update_project`, `delete_project`.
  - **Screen Generation & Iteration**: `generate_screen_from_text` (`DESKTOP`/`TABLET`/`MOBILE`/`AGNOSTIC`, `GEMINI_3_8_FLASH`/`GEMINI_3_5_FLASH_LITE`), `edit_screens`, `generate_variants` (`variantCount`, `creativeRange`, `aspects`).
  - **Screen Inspection & Export (HTML + Screenshots)**: `list_screens`, `get_screen`, `update_screen`, `download_file` (returns `html` HTML source and base64 `image` PNG screenshots by resource name).
  - **Design System (`DESIGN.md`)**: `upload_design_md`, `create_design_system`, `create_design_system_from_design_md`, `update_design_system`, `list_design_systems`, `apply_design_system`.
- **Capabilities Verified**:
  - Project creation: **Supported** (`create_project`)
  - Text-to-screen generation: **Supported** (`generate_screen_from_text`)
  - Iterative editing & variants: **Supported** (`edit_screens`, `generate_variants`)
  - Screenshot & HTML export: **Supported** (`download_file` on `screenshot.name` / `html_code.name`)
  - `DESIGN.md` design-system management: **Supported** (`upload_design_md` + `create_design_system_from_design_md` + `apply_design_system`)

---

## 2. Master Stitch Design Brief (`Part 1.4.2` Input)

### 2.1 Identity, Audience & Scope Guardrails
- **Product Name & Tagline**: **Lighthouse** — *Navigate data with confidence.*
- **Promise**: *When incoming data changes, reusable workflows should never fail silently.*
- **Deployment**: Local-first single-user browser web app (`127.0.0.1`), zero cloud/team bloat, MIT open-source aesthetic.
- **Target Audience**: Individuals and small teams with basic spreadsheet knowledge processing recurring monthly CSV/Excel datasets (synthetic reference scenario: monthly NGO donations).
- **Current Real Backend (`Part 1.3`)**: FastAPI `/api/v1/health`, `/api/v1/health/ready` (4 real checks: `configuration`, `workspace`, `database`, `schema`), `/api/v1/system/info`, SQLite (`WAL`/`FULL`, Alembic `6e11cee40bf5`), SHA-256 artifact storage.
- **Future MVP Scope (17 items)**: Ingestion, snapshots, profiling, suggestions, 6 deterministic transforms, linear pipelines, version approval, contracts, quarantine/conflicts, manual execution, rename recovery, crash-safe publication, history, CSV/XLSX export, quality dashboard.
- **Explicit Restrictions (Do NOT Include)**:
  - **NO** visual DAG node graphs, React Flow canvases, or drag-and-drop wiring.
  - **NO** AI chatbots/copilots, login/signup avatars, organization/billing switchers, notification bells, cron schedulers, cloud sync indicators, or SaaS pricing cards.
  - **NO** decorative gradients, heavy glassmorphism, neon glow effects, or vanity "99% Data Health" scores without real breakdown context.
  - **NO** real PII, real donor names, financial secrets, or OS-specific machine paths (`C:\Users\...`). Any conceptual preview rows must use clearly labeled synthetic data (e.g., `Synthetic Monthly Donations — Placeholder Preview`).

### 2.2 Functional & Visual References
- **Functional**: Power Query (*Applied Steps* clarity, column quality header bars), Dataiku (*Script + Preview split*, quarantine-vs-delete), Dagster (*Run vs Blocking Check health separation*), DuckDB Local UI (*fast calm localhost catalog + export*).
- **Visual**: GitHub Primer (*semantic contrast discipline*, `DataTable` header bar, base spacing), Linear/Supabase (*`1px` hairline structural borders, subtle surface elevation steps, `Inter` + `JetBrains Mono` tabular numerals*).

### 2.3 Navigation, Layout & State Matrix
- **Navigation**: 4 primary left-sidebar links (**Overview**, **Datasets**, **Pipelines**, **Executions**) + bottom utility (**System & Settings** + Light/Dark theme switch).
- **Tokens**:
  - Light surfaces: Canvas `#F8FAFC` (Cloud), Cards `#FFFFFF`, Borders `#E2E8F0`, Primary ink `#0B1423`, Secondary ink `#475569` (`7.24:1`), Primary CTA `#0369A1` (`#FFFFFF` text, `5.93:1`).
  - Dark surfaces: Canvas `#0B1423` (Midnight Navy), Elevated `#1E293B` (Graphite), Borders `#334155`, Primary ink `#F8FAFC`, Secondary `#94A3B8` (`7.19:1`), Primary CTA `#38BDF8` (`#0B1423` text, `8.61:1`).
  - Semantics (always Icon + Text): Success `#15803D` (L) / `#4ADE80` (D); Warning / Needs Approval `#B45309` on `#FFFBEB` (L) / `#FBBF24` on `#0B1423` (D); Danger / Failed `#B91C1C` on `#FEF2F2` (L) / `#F87171` on `#0B1423` (D).
  - Fonts: `Inter` UI + `JetBrains Mono` (`tabular-nums`) for IDs, checksums, timestamps.
- **Required States to Represent Clearly**:
  1. **Loading**: Crisp non-shifting skeleton rows matching table/card geometry (`prefers-reduced-motion` static fallback).
  2. **Backend Ready (`200 OK`)**: All 4 checks green (`Configuration: ok`, `Workspace: ok`, `Database: ok`, `Schema: ok`).
  3. **Backend Not Ready (`503`) / Schema Incompatible**: Explicit warning/error banner naming failing check (`database` / `schema: incompatible_schema`) with safe guidance—no silent green UI.
  4. **Disconnected / Unreachable**: Top-level persistent offline banner explaining local backend is stopped + safe retry button (`X-Request-ID` / status explanation when available).
  5. **Empty State**: Helpful plain-English prompt explaining next step when no datasets/runs exist yet.
  6. **Planned Module Presentation (`Part 1.4`)**: Honest, structured *"Planned in Phase 2–5 (Not Yet Implemented)"* cards summarizing what the module will guarantee rather than broken buttons or fake mock data pretending to execute.
- **Responsive & Accessibility**: Desktop-first (`1280px–1440px`), collapsible sidebar tablet/mobile drawer (`<768px`), visible `2px` focus rings (`>=3:1`), `4.5:1+` text contrast, ARIA landmarks & alert banners.

---

## 3. Separate Part 1.4.2 Stitch Exploration Prompts (Shell & Overview First)

> **Execution Rule for Part 1.4.2**: Generate ONLY the **Application Shell & Overview Screen (`/`)** first for Directions A, B, and C (using `generate_screen_from_text` on `DESKTOP`, plus `MOBILE` check once chosen) before designing secondary views.

### Prompt A — Direction A: Engineering Workspace (Shell & Overview)
> Design a local-first desktop web application shell and Overview screen for **Lighthouse** ("Navigate data with confidence"), an open-source single-user spreadsheet reliability platform. Style: compact engineering workspace inspired by Supabase Studio and Linear—`216px` dark-slate or crisp-light structured left sidebar with 4 nav items (`Overview`, `Datasets`, `Pipelines`, `Executions`) and bottom `System & Settings` utility + Light/Dark toggle. Top `44px` compact bar with app breadcrumb and backend status badge. Main Overview packs maximum utility cleanly without SaaS gradients: (1) compact 4-cell System Readiness strip showing live API checks (`Configuration: OK`, `Workspace: OK`, `Database: SQLite WAL OK`, `Schema: Alembic 6e11cee40bf5 OK`), (2) Conceptual Preview Notice Banner clarifying Phase 2+ modules are planned, (3) dense hairline-bordered table of recent pipeline executions using `Inter` + `JetBrains Mono` (`tabular-nums`) columns (`Run ID`, `Dataset`, `Pipeline`, `Status`, `Row Accounting`, `Timestamp`) with synthetic non-PII labels (e.g., `Synthetic Monthly Donations — Preview`) clearly marked as conceptual data. Colors: Midnight Navy `#0B1423`, Graphite `#1E293B`, Ocean Blue `#38BDF8` accent on dark / `#0369A1` on `#F8FAFC` light; crisp `1px` borders, zero drop shadows, zero AI chat or SaaS marketing fluff.

### Prompt B — Direction B: Minimal Data Studio (Shell & Overview)
> Design a calm, approachable light-first desktop web application shell and Overview screen for **Lighthouse** ("Navigate data with confidence"), built for individuals and small teams with basic spreadsheet knowledge. Style: minimal data studio inspired by DuckDB Local UI and GitHub Primer—`240px` clean sidebar (`Overview`, `Datasets`, `Pipelines`, `Executions`, footer `System & Settings`), generous `24px` whitespace on `#F8FAFC` Cloud canvas with crisp `#FFFFFF` flat `1px`-bordered containers (`#E2E8F0`). Main Overview features: (1) Calm header explaining Lighthouse's core promise ("When incoming data changes, reusable workflows never fail silently"), (2) Simple plain-English **Workspace Readiness Card** verifying Local API, Workspace Folders, Database, and Schema (`All 4 foundation checks passed`) with expandable technical details collapsed cleanly, (3) Three clean **MVP Foundation Roadmap Cards** showing planned upcoming modules (*Datasets & Immutable Snapshots*, *Linear Cleaning Pipelines*, *Executions & Safe Recovery*) clearly marked `"Planned — Phase 2+"` with no fake active forms or DAG diagrams. Typography: `Inter` (`14px` body, `20px` titles), `#0B1423` primary ink, `#475569` secondary text, `#0369A1` primary CTA with crisp `#FFFFFF` text, Amber `#B45309` strictly reserved for needs-review notices. Accessible `2px` focus ring styling, calm uncluttered layout, zero PII.

### Prompt C — Direction C: Reliability Command Center (Shell & Overview)
> Design an integrity-first desktop web application shell and Overview screen for **Lighthouse** ("Navigate data with confidence"), emphasizing zero silent failures, quarantined row accountability, and safe recovery gates. Style: structured operational reliability console inspired by Dagster UI checks and GitHub status surfaces—persistent `228px` sidebar (`Overview`, `Datasets`, `Pipelines`, `Executions`, bottom `System & Settings`) paired with a prominent `52px` **Integrity & Readiness Header Strip** displaying live backend checks (`API Ready`, `SQLite WAL + FULL`, `Schema Head`, `Actions Required: 1`). Main Overview clearly separates **Operational Attention Queue** from **Foundation Readiness** and **Recent Run Integrity Ledger** (clearly labeled conceptual synthetic preview for Phase 2+): shows an explicit side-by-side conceptual warning card demonstrating how Lighthouse halts a renamed-column import (`Awaiting Human Recovery Approval — Previous Published Output Preserved Safely`), strict muted `1px` hairline cards (`#FFFFFF` on `#F8FAFC` / `#1E293B` on `#0B1423`), unmistakable semantic badges paired with icons + text (Green `#15803D`, Amber `#B45309`, Red `#B91C1C`), `Inter` + `JetBrains Mono` tabular figures. No visual DAG canvases, no SaaS gradients, no decorative charts, no real personal data.
