# Lighthouse Conceptual Design Directions (`Part 1.4.1`)

> **Status:** Conceptual exploration only (`Part 1.4.1`). High-fidelity screens are **not** generated here—these three genuinely distinct directions feed **Part 1.4.2 (Google Stitch Exploration)** for developer selection.

---

## 1. Comparison Overview

| Dimension | Direction A — Engineering Workspace | Direction B — Minimal Data Studio | Direction C — Reliability Command Center |
|---|---|---|---|
| **Mental Model** | Developer / DB Studio (Linear / Supabase inspired) | Calm Spreadsheet Studio (Notion / DuckDB UI / Airtable calm) | Operational Safety Monitor (Dagster / GitHub Checks / Flight Deck) |
| **Primary User Fit** | Technical power-users & solo developer maintainers | Non-technical spreadsheet operators & small NGO/ops teams | Audit-sensitive finance/operations teams handling high-risk runs |
| **Visual Density** | High (`36px` table rows, tight `12px–16px` gutters) | Spacious / Calm (`44px` rows, `24px` whitespace, prose labels) | Structured Medium (`40px` rows, persistent state headers & diffs) |
| **Default Theme Bias** | Dark-capable / crisp dual-mode (`#0B1423` + `#F8FAFC`) | Light-first (`#FFFFFF` cards on `#F8FAFC` Cloud) | High-contrast neutral (`#FFFFFF` / `#0B1423` with strong semantic banners) |
| **Signature Strength** | Maximum workspace efficiency on `1366x768` laptops | Lowest cognitive friction for basic spreadsheet users | Unmistakable failure, quarantine, and approval visibility |

---

## 2. Direction A — Engineering Workspace

- **Design Philosophy**: Treat data preparation as a disciplined local engineering tool—compact chrome, crisp `1px` borders, zero wasted vertical space, immediate visibility of identifiers, schema types, and API diagnostics.
- **Target User Suitability**: Best for technical builders, solo developers, and data analysts comfortable with database catalogs and monospace metadata; **higher learning curve** for non-technical charity/office coordinators.
- **Visual & Layout Strategy**: Narrow `216px` collapsible left rail + compact `44px` breadcrumb/status bar + split-pane inspection (fixed `280px` step/config rail beside dense grid). Minimal badges, monochrome icons, crisp `1px solid` cell dividers.
- **Typography & Color Strategy**: Heavy reliance on `Inter` (`13px` UI) + `JetBrains Mono` (`12px` IDs, SHA-256 prefixes, schema types). Dark-friendly `#0B1423`/`#1E293B` layered surfaces with restrained Sky (`#38BDF8` dark / `#0369A1` light) focus/action highlights.
- **Strengths / Weaknesses**: (+) Fits maximum columns and step history on screen simultaneously; (-) Risk of feeling intimidating or "too code-heavy" for target small-team spreadsheet users.
- **Accessibility**: Requires strict line-height (`>=1.35`) and hit-target (`>=32px` min interactive controls, `>=44px` on touch) verification so compact rows don't crowd click/focus rings.
- **Suitability**: Strong foundation aesthetics, but benefits from softening jargon for non-technical users.

---

## 3. Direction B — Minimal Data Studio

- **Design Philosophy**: Feel like an organized, trustworthy spreadsheet studio—calm whitespace, plain-English explanations over backend jargon, guided step clarity, and progressive disclosure of technical artifacts (hashes/schema JSON stay tucked in expandable *"Technical Details"* sections).
- **Target User Suitability**: Ideal primary fit for Lighthouse's stated audience (*"individuals and small teams with basic spreadsheet knowledge"*).
- **Visual & Layout Strategy**: Light-first `240px` soft left sidebar, generous main canvas (`#F8FAFC` Cloud with `#FFFFFF` flat `1px`-bordered containers), calm empty/planned cards explaining *"what this step protects against"* in plain sentences. Linear step lists look like readable checklists rather than code scripts.
- **Typography & Color Strategy**: `Inter` (`14px` body, clear `18px–20px` section headings, `1.5` line-height), restrained `JetBrains Mono` reserved strictly for numeric money cells (`tabular-nums`) and small copyable IDs. Primary ink `#0B1423`, secondary `#475569` (`7.24:1`), Sky-700 `#0369A1` CTAs (`5.93:1` white label), Beacon Amber strictly reserved for *"Needs Review"* warnings.
- **Strengths / Weaknesses**: (+) Most approachable for non-engineers; calm clarity prevents panic when errors happen; (-) Requires careful horizontal discipline so spacious padding doesn't force excessive scrolling on `1280px` laptops.
- **Accessibility**: Highest natural legibility (`14px` base, clean focus spacing, low visual noise).
- **Suitability**: Strongest alignment with target audience usability, provided reliability/failure warnings are not softened into invisibility.

---

## 4. Direction C — Reliability Command Center

- **Design Philosophy**: Foreground Lighthouse's core differentiator (*"never fail silently"*): integrity status, backend readiness (`configuration`, `workspace`, `database`, `schema`), quarantine blocks, and recovery gates sit first-class at the top of every workspace screen rather than behind sub-tabs.
- **Target User Suitability**: Operations/finance reviewers managing monthly compliance workflows where verifying checksums, approvals, and publication status matters more than quick ad-hoc editing.
- **Visual & Layout Strategy**: Persistent `52px` **Integrity & Readiness Strip** across the top (`API Ready`, `DB WAL / Schema Head`, `Pending Approvals: N`), paired with a structured left sidebar and split **Status + Audit Ledger** cards featuring clear pass/block/preserve indicators (`Last Published Output` anchor pinned visibly).
- **Typography & Color Strategy**: High-contrast pairs (`#0B1423` on `#FFFFFF`, `#F8FAFC` on `#0B1423`), unmistakable semantic alert containers (`#B91C1C` / `#FEF2F2` danger, `#B45309` / `#FFFBEB` needs approval, `#15803D` / `#F0FDF4` published) always paired with explicit text + icons.
- **Strengths / Weaknesses**: (+) Impossible for failures or stale outputs to go unnoticed; communicates product trust instantly; (-) Can feel overly alarmist/heavy if too many status banners compete during ordinary daily dataset inspection.
- **Accessibility**: Strong semantic contrast and clear alert landmarks (`role="alert"`), though badge density must avoid screen-reader verbosity.
- **Suitability**: Essential behavioral DNA for Lighthouse's execution and overview screens, though lighter calm framing during dataset cleanup improves daily ergonomics.

---

## 5. Provisional Recommendation (Pending Developer Choice & Part 1.4.2)

- **Recommended Baseline for Exploration**: **Direction B (Minimal Data Studio) infused with Direction C's explicit Reliability/Readiness Strip** (and optional compact table toggle / dark mode inspired by Direction A).
  - *Why*: Direction B respects the stated target user (*basic spreadsheet knowledge*) and avoids intimidating engineering jargon, while borrowing Direction C's explicit readiness checks, failure-vs-published separation, and approval visibility guarantees Lighthouse's core promise (*"never fail silently"*).
- **Non-Binding Note**: All three directions must be preserved distinctly in **Part 1.4.2 Stitch exploration** so the developer selects or blends them intentionally—do not treat this recommendation as final approval.
