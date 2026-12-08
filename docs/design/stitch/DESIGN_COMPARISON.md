# Lighthouse Design Direction Comparison & Weighted Evaluation (`Part 1.4.2`)

> **Date:** `2026-12-07`  
> **Gate Status:** **Awaiting Developer Selection** — No direction is marked final or developer-approved.

---

## 1. Side-by-Side Comparison

| Attribute | A — Engineering Workspace | B — Minimal Data Studio | C — Reliability Command Center |
|---|---|---|---|
| **Navigation & Labels** | Compact `216px` dark rail with `Planned` pills | Spacious `240px` light rail (missing `Planned` pills) | `228px` dark navy rail with light canvas (missing `Planned` pills) |
| **Header Hierarchy** | `44px` breadcrumb + `Local Deployment` + `API Connected (v1)` | `48px` title + calm `Local App · Ready` pill | `52px` inline 5-check strip (**clips `"Schema: Up"`!**) |
| **Main Content Layout** | 2-col table/spec split + bottom 3-row table | Centered single-col checklist + 3 clean cards | Warning banner + 2-col verification/contract cards + 3-stage strip |
| **Information Density** | Compact (`tabular-nums`, dense rows) | Calm & spacious (~40% blank lower canvas) | Dense operational cards (multi-line descriptions) |
| **Surface & Typography** | Dark `#0a1322` / `#131c2b`, strong `#dae2f8` ink | Clean `#f9f9ff` / `#ffffff`, `#0B1423` ink, weak `#707881` muted (`4.48:1`) | Mixed navy rail + white cards, amber info banner conflict |
| **Plain-Language Clarity** | Clean table wording (`Up to date`), slight `"5/5 Operational"` overreach | Highest plain-language clarity; hides jargon cleanly | Verbose engineering prose inside verification rows & contract bullets |

---

## 2. Weighted Design Evaluation Matrix

*Scores `0–10` reflect directly observed PNG renders and HTML token audits; weighted sum out of `10.00`.*

| Criterion | Weight | Dir A | Dir B | Dir C | Evidence Justification |
|---|---:|---:|---:|---:|---|
| **Suitability for Lighthouse's purpose** | 20% | 8.0 | 8.0 | 8.5 | **C** explicitly distinguishes foundation checks from active data guarantees; **A** clearly tags all `Planned` modules; **B** conveys the core promise cleanly in plain prose. |
| **Usability and approachability** | 20% | 7.0 | 9.0 | 6.5 | **B** is immediately calm and welcoming for spreadsheet operators; **A** suits engineers well; **C** feels heavy and cramped in Band 2 & Band 3. |
| **Visual hierarchy & professional appearance** | 15% | 8.5 | 8.5 | 6.5 | **A** and **B** maintain disciplined hairline spacing and alignment; **C** suffers visible top-strip text clipping (`"Schema: Up"`), Baseline wrapping on Stage 2, and amber banner noise. |
| **Reliability & failure-state communication** | 15% | 7.5 | 7.0 | 8.0 | **C** best foregrounds readiness checks & failure separation (though misusing Amber on healthy state lowers score); **A** frames matrix clearly; **B**'s checklist is slightly quiet for urgent future blocks. |
| **Workspace efficiency** | 10% | 9.0 | 7.0 | 7.5 | **A** maximizes usable viewport cleanly for `1366x768` laptops; **B** leaves ~40% unused height; **C** packs prose heavily into fixed cards. |
| **Accessibility (Static visual/HTML audit)** | 10% | 8.0 | 7.0 | 6.5 | **A** achieved strong measured contrast across text tokens (`>=5.38:1`); **B** & **C** used `#707881` (`4.48:1`, under `4.50:1`), and **C** has low-contrast dark footer controls plus horizontal clipping. |
| **Maintainability & practicality** | 5% | 8.5 | 9.0 | 7.0 | **B** and **A** use simple modular layout grids easily rebuilt in React + Tailwind without custom clipping-prone toolbars like **C**'s strip. |
| **Distinctive visual identity** | 5% | 7.5 | 7.5 | 8.0 | **C** feels most uniquely integrity-focused; **A** & **B** look crisp and purposeful without SaaS slop, though subtle Lighthouse brand icon refinement is needed in all three. |
| **Weighted Total** | **100%** | **7.90** | **8.05** | **7.33** | **B leads slightly (`8.05`), followed closely by A (`7.90`); C (`7.33`) needs layout & semantic cleanup.** |

- **Mandatory Rejection Conditions Check**: None of A, B, or C uses fabricated execution/dataset counts, visual DAGs, AI chat, or SaaS pricing bloat; however, **Direction C** cannot be recommended cleanly *as-is* due to top-bar text clipping (`"Schema: Up"`) and Amber semantic overload on a healthy `200` state.

---

## 3. Recommended Direction (For Developer Review Only)

- **Recommended Option**: **Justified Hybrid — Minimal Data Studio (`Direction B`) Foundation + Targeted `Direction A` & `Direction C` Reliability Patterns**:
  1. **Retain from Direction B (Base Architecture & Tone)**: Light-first clean workspace (`#F8FAFC`/`#FFFFFF`), plain-language checklist wording, calm typography hierarchy (`Inter` + restrained `JetBrains Mono`), centered readable layout, and modular `Upcoming Capabilities` separation.
  2. **Adopt from Direction A (Compact Shell & Dark Theme)**: Crisp `Planned` badges in the left sidebar (`Datasets`, `Pipelines`, `Executions`), `tabular-nums` alignment on metadata, optional compact table density / dark theme palette (`#0a1322` / `#131c2b` with `#38BDF8` accent), and `216px`–`224px` laptop-efficient rail width.
  3. **Adopt from Direction C (Explicit Reliability Boundaries — Without Top-Strip Clipping)**: A clean, concise **Scope Clarification Info Banner** (neutral Sky/Slate `#0369A1` *info* styling—**not** Amber warning) explicitly separating *Foundation Ready* from *Processing Modules Planned*, plus crisp `PASS` / `NOT READY` / `DISCONNECTED` badge grammar reserved strictly for real system state changes.

---

## 4. Required Refinements After Developer Selection

Before finalizing `DESIGN.md` or writing React code:
1. Replace `#707881` (`4.48:1`) everywhere with `#475569` (`7.24:1` on Cloud) so muted labels clear WCAG AA comfortably.
2. Add explicit `Planned` pills and `aria-disabled` semantics to disabled sidebar routes (`Datasets`, `Pipelines`, `Executions`).
3. Replace `"5/5 Operational"` wording (Direction A) with *"5/5 Foundation Checks Ready"* so users never mistake DB readiness for full pipeline readiness.
4. If keeping a top readiness strip (from C), restrict it to 1 concise aggregate pill + expandable/clickable breakdown so `1280px`/`1366px` laptops never clip status text.
5. Refine the geometric Lighthouse beacon mark (`#FBBF24` light glow kept strictly inside the emblem SVG, never as warning text/UI).
6. Model non-ready (`503`), disconnected, and loading/error states explicitly before React scaffolding.
