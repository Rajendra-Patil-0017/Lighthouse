# Frontend Implementation Handoff — Modern Engineering Studio (`Part 1.4.3` Guide)

> **Status:** Authoritative implementation guide implemented in `frontend/` (`Part 1.4.3`, pending `Part 1.4.4` visual & accessibility review).  
> **Primary Design System:** [../../DESIGN.md](../../DESIGN.md)  
> **Primary References:** [overview-dark.png](overview-dark.png) · [overview-light.png](overview-light.png) · [system-settings.png](system-settings.png) · [application-states.png](application-states.png) · [mobile-overview.png](mobile-overview.png)

---

## 1. Layout & Shell Architecture

- **`AppShell`**: Flex/grid viewport container (`h-dvh overflow-hidden` on `>=1024px`, normal vertical flow on `<1024px`). Houses `Sidebar` (`<aside>`), scrollable column wrapper containing sticky/fixed `Header` (`<header>`) + scrollable `MainWorkspace` (`<main>` with `id="main-content"` and a visual **Skip to main content** link).
- **`Sidebar`**:
  - Desktop expanded: `212px` width; collapsed icon rail: `56px` width (persisted locally alongside theme preference).
  - Top: geometric Lighthouse Beacon SVG (`20×20px`, `#FBBF24` top lantern strictly inside SVG) + `Lighthouse` / `Local-First Reliability` + collapse toggle button.
  - Primary `<nav aria-label="Primary Navigation">`: 4 items only (`Overview`, `Datasets`, `Pipelines`, `Executions`). Unimplemented routes carry `Planned` pill + either accessible placeholder route OR `aria-disabled="true"` with clear explanation.
  - Footer utility: `System & Settings`, interactive 3-way segmented `ThemeSwitcher` (`Light` | `Dark` | `System`), quiet `Local Workspace` caption.
- **Responsive Drawer (`<1024px`)**: `Sidebar` converts to slide-over `<nav>` overlay opened from the `44×44px` header hamburger button; traps focus while open and closes on `Escape`, route change, or backdrop click.
- **`Header` (`44px` desktop / `48px` mobile)**: Current route title/breadcrumb left; **single** concise connectivity/deployment badge (`API Connected · Local (v1)` / `Not Ready` / `Disconnected`) + `Refresh` icon button right. **Never** crowd all 5 foundation checks into the header.
- **`MainWorkspace`**: Centered readable column (`max-w-[1160px]`) with `24px` padding (`16px` mobile) for `Overview` and `System & Settings`, designed to expand smoothly for future wide dataset tables (`overflow-x-auto` contained inside table wrapper).

---

## 2. Reusable Component Architecture (Shallow & Minimal)

Keep component granularity minimal (no over-fragmentation):
1. **`AppShell` / `Sidebar` / `MobileDrawer` / `Header`**: Shared persistent chrome across `/`, `/system`, and planned placeholders.
2. **`ThemeProvider` + `ThemeSwitcher`**: Manages `light | dark | system`, stores explicit choice in `localStorage`, attaches `data-theme` to `document.documentElement`, and subscribes to `matchMedia('(prefers-color-scheme: dark)')` when `system` is selected.
3. **`InlineAlert`**: Renders Info (`--status-info-*` for scope clarification), Warning (`--status-warning-*` strictly for `503`/stale), or Error (`--status-error-*` strictly for offline/invalid API). Uses `role="status"`/`aria-live="polite"` for info and `role="alert"` for errors.
4. **`ReadinessPanel` + `StatusBadge`**: Renders the 5 foundation rows inside one calm panel separated by interior dividers (never nested card walls). Pairs semantic status dots with plain text (`Connected`, `Valid`, `Available`, `Ready`, `Up to date`, `Unavailable`, `Update required`) + loading skeletons (`State B`).
5. **`TechnicalDisclosure`**: Native `<details>`/`<summary>` or ARIA-expanded button disclosing safe backend diagnostics (`/api/v1` base group, correlation ID mode, last check timestamp).
6. **`PlannedModuleBoundary`**: Shared placeholder view for `/datasets`, `/pipelines`, and `/executions` (`Planned — Phase 2+`, scope summary, `"Return to Overview"` primary action).

---

## 3. Design Token Mapping Strategy (`CSS Custom Properties + Tailwind`)

- Define all Light tokens (`--bg-app`, `--bg-surface`, `--text-primary`, `--text-secondary`, `--accent-primary`, etc.) under `:root, [data-theme="light"]` and Dark equivalents under `[data-theme="dark"]` in one root stylesheet.
- Map Tailwind utility tokens directly to CSS custom properties (`bg-[var(--bg-surface)]` or Tailwind v4 `@theme` CSS variable bindings) so **zero raw Stitch `#hex` classes** (`#707881` etc.) or dark:/light: duplication drift can creep in.
- Bundle fonts offline (`@fontsource/inter`, `@fontsource/jetbrains-mono`, `lucide-react`) or clean system fallbacks—**never load external Tailwind/Google Font CDNs** from `reference/*.html`.

---

## 4. Exact Backend API Contract Mapping (`backend/src/lighthouse_engine/api/`)

All backend fields below reflect actual Part 1.2–1.3 schemas (`routes.py`, `schemas.py`):

| Endpoint | Raw Backend Field(s) | UI Presentation & Plain-Language Mapping |
|---|---|---|
| `GET /api/v1/health` (`200 OK`) | `status: "ok"`, `service: "lighthouse"` | Top bar liveness (`API Connected`); distinguishes reachable process from `503` readiness. |
| `GET /api/v1/health/ready` (`200` or `503`) | `status: "ready" \| "not_ready"`, `checks.configuration`, `checks.workspace`, `checks.database`, `checks.schema` | Maps `"ok"` -> `Valid`/`Available`/`Ready`/`Up to date`; `"not_initialized"` -> `Not initialized`; `"incompatible_schema"` -> `Update required`; `"error"` -> `Unavailable`. Aggregate count (`"N/5 foundation checks ready"`) is **derived client-side** from `/health` + the 4 `/health/ready` keys. **Never invent dataset/pipeline counts.** |
| `GET /api/v1/system/info` (`200 OK`) | `name`, `version`, `api_version`, `deployment_mode`, `development_stage` | **Application Details** / **System Information** rows (`Lighthouse`, `0.1.0.dev0`, `v1`, `Local Single-User`, `Foundation`). Safe diagnostic hint notes server-generated `req_*` correlation IDs (`X-Request-ID` response header if valid format). |

- **Disconnected / Timeout / Invalid JSON**: Clear live ticks; if prior successful checks exist, render **State F (Stale)** warning strip (`Last checked <relative time> · Stale — refresh failed`) above dimmed historical checks; otherwise render **State D (Disconnected)** or **State E (Invalid Response)** with `Retry`.

---

## 5. Planned Modules & Comparison Guidance

- **Datasets (`/datasets`), Pipelines (`/pipelines`), Executions (`/executions`)**: Render `PlannedModuleBoundary` explaining exact approved Phase 2–5 scope without upload forms, fake dataset rows, charts, or run buttons.
- **Visual vs. Implementation Overrides**: Where a static Stitch preview contains an accessibility or factual defect (e.g., Stitch `#707881` muted gray -> strictly enforce `#475569`; State F `"v1.4.2 (cached)"` -> strictly `"Up to date (historical)"`; ASCII `"->"` text -> clean Lucide arrow icon), **always prioritize [../../DESIGN.md](../../DESIGN.md), WCAG 2.2 AA contrast/keyboard behavior, and backend truthfulness over literal pixel copying**.
