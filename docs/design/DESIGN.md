# Lighthouse Design System — Modern Engineering Studio (`DESIGN.md`)

> **Design Approval Status:** **`APPROVED FOR PART 1.4.3 IMPLEMENTATION — JOINT VISUAL REVIEW IN PART 1.4.4`**  
> **Canonical Location:** `docs/design/DESIGN.md`  
> **Stitch Project:** `Lighthouse — Frontend Design Exploration` (`projects/16853736077128776545`)  
> **Date:** `2026-12-07`

---

## 1. Product Identity

- **Name**: **Lighthouse** (*Navigate data with confidence.*)
- **Promise**: *When incoming data changes, reusable workflows should never fail silently.*
- **Category & License**: Open-source (intended MIT), local-first single-user Data Engineering & Reliability Platform (`127.0.0.1`).
- **Target Audience**: Individuals and small teams processing recurring CSV/Excel spreadsheets who need approachable clarity paired with reproducible engineering guarantees.
- **Visual Personality (`Modern Engineering Studio`)**: **Modern, minimal, and professional** (~60% Direction A Engineering Workspace structure, ~30% Direction B Minimal Data Studio clarity & light polish, ~10% Direction C explicit reliability/scope boundaries).

---

## 2. Design Philosophy

- **Functionality Before Decoration**: Every border, badge, and text block must carry operational meaning—never SaaS marketing fluff, hero graphics, or fake KPI charts.
- **Non-Generic Identity**: Reject AI-dashboard tropes (gradients, glowing cards, deep rounded containers, oversized metric boxes, fake recent-activity feeds, AI chat widgets, or auth/team switchers). Rely instead on restrained surface elevation, `1px` structural hairlines, crisp alignment, and high-signal plain language.
- **Local-First Honesty**: Separate API liveness, foundation readiness, and unbuilt processing guarantees explicitly so green startup checks never imply validated datasets.

---

## 3. Brand Identity

- **Wordmark**: `Lighthouse` (`14px`, weight `600`, `Inter`) paired with a subtle `Local-First Reliability` subcaption (`11px`, muted secondary ink) inside the top sidebar header.
- **Temporary Beacon Mark**: Custom geometric architectural lighthouse tower SVG (`20×20px` in sidebar, `16×16px` favicon/drawer) with tapered body and a crisp `#FBBF24` top lantern beacon dot/arc **strictly inside the emblem**. Never resembles a bare `T`, generic shield, or compass; does not carry heavy rays or gradients. Must remain legible at `16px`, `24px`, and `32px`. *(Temporary mark pending later legal/brand clearance.)*
- **Iconography**: Uniform `16px` (`1.5px`–`1.75px` stroke) outline icons (`Lucide` in Part 1.4.3), aligned vertically centered with `8px` (`0.5rem`) text gaps.

---

## 4. Color System (Audited Light & Dark Semantic Tokens)

All tokens replace Stitch's borderline `#707881` (`4.48:1`) outline/muted color with verified accessible tokens (`>= 4.5:1` normal text, `>= 3.0:1` essential UI boundaries).

| Semantic Token | Light Theme | Dark Theme | Intended Usage |
|---|---|---|---|
| `--bg-app` | `#F8FAFC` | `#0B1423` | Root application viewport canvas |
| `--bg-sidebar` | `#FFFFFF` | `#0A1322` | Persistent navigation rail background |
| `--bg-surface` | `#FFFFFF` | `#131C2B` | Primary workspace panels (Readiness, Details, Settings) |
| `--bg-surface-subtle` | `#F1F5F9` | `#17202F` | Segmented controls, planned strip, hover states, code tags |
| `--bg-surface-elevated` | `#FFFFFF` | `#1E293B` | Drawers, dropdowns, modals, active toggle pills |
| `--text-primary` | `#0B1423` | `#E2E8F0` | Headings, active nav, labels (`17.63:1` L / `13.4:1`+ D) |
| `--text-secondary` | `#475569` | `#94A3B8` | Descriptions, table sub-copy (`7.24:1` L / `5.8:1`+ D) |
| `--text-muted` | `#475569` | `#94A3B8` | Metadata captions, disabled nav labels (never `#707881`) |
| `--border-subtle` | `#E2E8F0` | `#243247` | Panel outlines and interior horizontal dividers |
| `--border-strong` | `#CBD5E1` | `#334155` | Interactive inputs, focus boundaries, buttons |
| `--accent-primary` | `#0369A1` | `#38BDF8` | Primary buttons, links, active borders, active nav ink |
| `--accent-on-primary` | `#FFFFFF` | `#0B1423` | Text/icons inside solid primary action buttons (`5.93:1` L / `8.61:1` D) |
| `--accent-surface` | `#F0F9FF` | `#112236` | Active nav tint & neutral informational scope banner fill |
| `--accent-brand-beacon` | `#FBBF24` | `#FBBF24` | Strictly inside geometric lighthouse beacon SVG emblem |
| `--focus-ring` | `#0369A1` | `#38BDF8` | `2px` solid outer outline (`2px` offset) |
| `--status-success-fg` / `-bg` | `#15803D` / `#F0FDF4` | `#4ADE80` / `#0D281D` | Connected, Valid, Available, Ready, Up to date |
| `--status-warning-fg` / `-bg` | `#B45309` / `#FFFBEB` | `#FBBF24` / `#281D0A` | Needs update, Stale cache, Recoverable schema warning |
| `--status-error-fg` / `-bg` | `#B91C1C` / `#FEF2F2` | `#F87171` / `#2D1419` | Disconnected, DB unavailable, Invalid API response |
| `--status-info-fg` / `-bg` | `#0369A1` / `#F0F9FF` | `#38BDF8` / `#112236` | Neutral scope clarification banners (`!=` warning) |
| `--bg-hover` | `#F1F5F9` | `#1E293B` | Subtle nav item & ghost button hover fill |
| `--state-selected` | `#F0F9FF` | `#16253A` | Active navigation item & active segmented option |
| `--state-disabled-fg` | `#475569` (at `75%`+ / badge) | `#94A3B8` | Unimplemented planned routes with explicit `"Planned"` tag |

---

## 5. Typography

- **UI Sans (`--font-sans`)**: `'Inter', system-ui, -apple-system, 'Segoe UI', Roboto, sans-serif` (self-hosted or clean offline fallback—never CDN-dependent).
- **Technical Mono (`--font-mono`)**: `'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, Consolas, monospace` paired with `font-variant-numeric: tabular-nums` **strictly** for app versions (`0.1.0.dev0`), API version (`v1`), `req_*` correlation IDs, checksums, and future tabular figures. Never render prose paragraphs in monospace.

| Role | Size | Weight | Line Height | Usage |
|---|---:|---:|---:|---|
| Page Heading (`h1`) | `20px` (`1.25rem`) | `600` | `1.3` (`26px`) | `Workspace Overview`, `System & Settings` |
| Panel Heading (`h2`) | `15px` (`0.9375rem`) | `600` | `1.4` (`21px`) | `Foundation Readiness`, `Application Details`, `Appearance` |
| Subsection Heading (`h3`) | `13px` (`0.8125rem`) | `600` | `1.4` (`18px`) | Planned capability titles, State panel titles |
| Body / Row Label | `14px` (`0.875rem`) | `500` / `400` | `1.45` (`20px`) | Primary descriptions, settings labels |
| Secondary / Sub-copy | `13px` (`0.8125rem`) | `400` | `1.45` (`19px`) | Supporting explanations, checklist notes |
| Technical / Badge Meta | `12px` (`0.75rem`) | `500` | `1.35` (`16px`) | Status pills, `Planned` badges, `0.1.0.dev0` |

---

## 6. Spacing & Geometry (`4px` Base Unit)

- **Scale**: `4`, `8`, `12`, `16`, `20`, `24`, `32px`.
- **Application Shell Dimensions**:
  - Sidebar width: `212px` expanded / `56px` collapsed icon rail (`>=1024px`).
  - Header height: `44px` desktop (`48px` mobile for touch clearance).
  - Workspace page padding: `24px` desktop/tablet (`16px` mobile).
  - Panel padding: `20px` (`p-5`), interior divider rows `40px` min-height (`py-2.5`).
  - Section gap: `16px` between two-column panels, `20px`–`24px` vertical stack.
- **Border Radius**: `6px` for buttons, nav items, inputs, and badges; `8px` for panels and banners; `4px` for small monospace tags. Prefer **surface contrast + subtle `1px` outer border + faint interior dividers** instead of repeating bordered sub-boxes inside panels.

---

## 7. Application Shell

- **Left Sidebar (`<aside>`)**: Beacon SVG + `Lighthouse` wordmark + collapse rail button; **4 primary nav links** (`Overview`, `Datasets [Planned]`, `Pipelines [Planned]`, `Executions [Planned]`); footer utility (`System & Settings`, 3-way `Light | Dark | System` switcher, `Local Workspace` indicator).
- **Top Header (`<header>`)**: Active route breadcrumb/title on left (plus mobile drawer hamburger `<1024px`); single calm `API Connected · Local (v1)` (or current connectivity pill) + Refresh icon button on right. Never pack all 5 checks into the header.
- **Main Content (`<main>`)**: Independently scrollable workspace container anchored to max-width `1120px–1200px` (`Overview` / `System & Settings`) expanding fluidly for future wide tables.

---

## 8. Foundation Component Specifications

Every interactive component specifies **Default**, **Hover**, **Active**, **Focus** (`2px` outer ring `--focus-ring`, `2px` offset), and **Disabled** states:
- **Primary Button**: Solid `--accent-primary` (`#0369A1` L / `#38BDF8` D), `--accent-on-primary` label, `36px` height (`44px` mobile), `6px` radius, `10%` darken/brighten on hover.
- **Secondary / Ghost / Icon Button**: `1px solid --border-strong` (`--bg-surface`) or transparent ghost; `--bg-hover` on hover; `>=32×32px` desktop (`>=44×44px` touch).
- **Navigation Item**: `34px` height, `6px` radius; active uses `--state-selected` + `2px` left/accent cue; planned links set `aria-disabled="true"` (or route to honest placeholder page) with muted `Planned` pill.
- **Status Indicator & Readiness Row**: `6px–8px` semantic dot/icon paired ALWAYS with explicit plain-language text (`Connected`, `Valid`, `Available`, `Ready`, `Up to date`, `Unavailable`, `Update required`).
- **Inline Alert / Scope Banner**: Full-width `8px` panel with icon + plain text: `--status-info-*` for foundation scope clarification, `--status-warning-*` strictly for `503`/stale, `--status-error-*` strictly for offline/invalid responses.
- **Technical Disclosure (`<details>` / Accordion)**: Collapsed by default on Overview; expands cleanly inside System & Settings and Overview to show safe diagnostics (`API endpoint group: /api/v1`, correlation ID mode, last check timestamp).
- **Skeleton Loader & Mobile Drawer**: Non-shifting height-matched rectangles; slide-over focus-trapped `<nav>` drawer below `1024px` dismissing on `Esc` or backdrop click.

---

## 9. Application States (Exhaustive Contract)

- **State A (`Ready`)**: `/api/v1/health` `200` + `/api/v1/health/ready` `200` (`configuration/workspace/database/schema == "ok"`). Shows `5/5 foundation checks ready` + neutral Sky info notice.
- **State B (`Loading`)**: Shell rendered immediately; readiness rows display calm skeletons without spinner takeover or layout shift.
- **State C (`Connected, Not Ready — HTTP 503`)**: Top pill reads `API Connected · Not Ready` (never falsely says Disconnected); failing checks (`not_initialized`, `incompatible_schema`, `error`) render itemized red/amber guidance + `Retry Check`.
- **State D (`Disconnected`)**: Top pill + red banner show `Backend Disconnected`; all checks render `Unavailable (—)` (never green); displays non-interactive CLI launch hint (`uvicorn`) + `Retry Connection`.
- **State E (`Invalid Response`)**: Red error card stating response failed contract validation + safe correlation ref (`req_*` if present in header, otherwise none) + `Retry`; never dumps raw JSON/HTML.
- **State F (`Stale`)**: When a refresh fails after a prior check succeeded, banner switches to Amber `Last checked <time> · Stale (refresh failed)` and dims prior checks as `Historical — Not Live`.
- **State G (`Planned Features`)**: `/datasets`, `/pipelines`, `/executions` display honest `Planned — Phase 2+` boundary panel + `Return to Overview` CTA with zero fake upload/run buttons.

---

## 10. Responsive Rules

- **Desktop (`>=1280px` / `1440×900` ref)**: `212px` sidebar (collapsible to `56px`), `44px` header, 2-col Readiness + Details grid + 3-col Planned strip.
- **Laptop (`1280×720`, `1366×768`)**: Single concise header pill guarantees zero clipping; compact vertical spacing keeps readiness & details comfortably visible above fold.
- **Tablet (`768px–1023px`) & Mobile (`390×844` ref)**: Sidebar switches to slide-over drawer via `44×44px` header menu trigger; 2-col and 3-col grids stack cleanly into single column (`16px` gutter, zero page horizontal scroll).

---

## 11. Motion & Restraint

- `120ms cubic-bezier(0.16, 1, 0.3, 1)` for hover, focus ring, sidebar width, and disclosure chevrons.
- Zero ambient background animation; `@media (prefers-reduced-motion: reduce)` disables all transitions and skeleton shimmer animations cleanly.

---

## 12. Accessibility

- Verified contrast targets met across updated tokens (`#0B1423`/`#FFFFFF` `18.44:1`, `#475569`/`#F8FAFC` `7.24:1`, `#FFFFFF`/`#0369A1` `5.93:1`, `#15803D`/`#F0FDF4` `4.79:1`, `#B45309`/`#FFFBEB` `4.84:1`, `#B91C1C`/`#FEF2F2` `5.91:1`, `#E2E8F0`/`#0B1423` >`13:1`, `#94A3B8`/`#0B1423` `7.19:1`, `#38BDF8`/`#0B1423` `8.61:1`).
- **Required Part 1.4.3–1.4.4 Runtime Verification** (unverified on static PNGs): skip-to-main link, full keyboard Tab order, `SC 2.4.11` unobstructed `2px` focus rings, drawer focus trap + `Esc` close, `aria-live="polite"` / `role="alert"` readiness announcements, and `>=44×44px` touch targets.

---

## 13. Security & Privacy

- Display **only** safe fields returned by `/api/v1/health`, `/api/v1/health/ready`, and `/api/v1/system/info`. Never render private OS absolute paths (`workspace_root`), machine hostnames, usernames, environment variables, auth forms, fake donor records, or unrequested PII.

---

## 14. Explicitly Prohibited Visual Patterns

- Gradients/glowing borders, glassmorphism, welcome hero banners, decorative illustrations, fake dataset/pipeline KPIs or sparklines, visual DAG editors, AI assistant buttons, user avatars, and raw CDN Tailwind/Google Fonts `<script>` links in production builds.

---

## 15. Implementation Guidance (`Part 1.4.3`)

- Define CSS variables for Light (`:root` / `[data-theme="light"]`) and Dark (`[data-theme="dark"]`) in a single tokens stylesheet mapped cleanly to Tailwind theme utilities; persist `light | dark | system` locally and honor `window.matchMedia('(prefers-color-scheme: dark)')`. Keep React component tree shallow (`AppShell`, `Sidebar`, `Header`, `ReadinessPanel`, `PlannedBanner`, `ThemeSwitcher`).

---

## 16. Design Asset References

- Dark Master: [overview-dark.png](stitch/refined/overview-dark.png) (`d02693213ae44542b689739cabea19c7`)
- Light Master: [overview-light.png](stitch/refined/overview-light.png) (`0b4c074202264a4cb7c0b8378e0708dd`)
- System & Settings: [system-settings.png](stitch/refined/system-settings.png) (`bef9d58f17e84197a4005420a597b63d`)
- Application States: [application-states.png](stitch/refined/application-states.png) (`445e1bbfb11a4b9f9bb1d3cabd6fd486`)
- Mobile Responsive: [mobile-overview.png](stitch/refined/mobile-overview.png) (`e39eff8cec47494eb63d082ae07bfe1c`)

---

## 17. Remaining Limitations

- Static PNGs do not prove live keyboard focus order, screen-reader `aria-live` announcements, dynamic `1366×768` resize reflow, or `matchMedia` switching.
- `application-states.png` State F still displayed `"v1.4.2 (cached)"` on one sub-row in the Stitch render—Part 1.4.3 implementation must display `"Up to date (historical)"` (matching actual schema state vocabulary, never invented semver numbers).
- Detailed future Phase 2–6 workflow screens remain gated on the `>=10` user outreach milestone (`0/10` completed).

---

## 18. Design Approval Status

**`REFINED DESIGN CANDIDATE — AWAITING FINAL DEVELOPER REVIEW`**  
Developer approval of the *Modern Engineering Studio* hybrid direction authorizes refinement and documentation only; visual inspection of the generated dark/light renders, Settings, State sheet, and Mobile companion is required before Part 1.4.3 begins.
