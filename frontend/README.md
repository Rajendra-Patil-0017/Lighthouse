# Lighthouse Frontend (`frontend`)

Production web interface foundation for **Lighthouse** (*Navigate data with confidence*), implementing and verifying the **Modern Engineering Studio** design system (`Parts 1.4.3–1.4.4`).

## Current Scope (`Parts 1.4.3–1.4.4`)

- React 19, TypeScript (strict), Vite 6, Tailwind CSS v4 (`@tailwindcss/vite`), React Router v7, TanStack Query v5, Lucide React, and accessible Radix Dialog/Tooltip primitives
- Semantic Light, Dark, and System theme management (`ThemeProvider`, synchronized compact sidebar switch + detailed Settings cards, `localStorage` persistence, OS `matchMedia` tracking)
- Responsive collapsible application shell (`212px` / `56px` desktop rail, `<1024px` accessible mobile slide-over drawer with trigger focus restoration, compact `44px`/`48px` header)
- Live backend foundation integration (`/api/v1/health`, `/api/v1/health/ready`, `/api/v1/system/info`) via Vite dev proxy (`/api -> http://127.0.0.1:8000` with explicit `502`/`504` `X-Lighthouse-Proxy-Error` JSON errors) and full-body timeout/contract validation
- Functional `Overview` (`/`), `System & Settings` (`/settings`), honest `Planned` module boundaries (`/datasets`, `/pipelines`, `/executions`), and `404` route handling

> **Boundary Notice:** Dataset uploads, CSV/Excel ingestion, profiling, transformations, pipeline execution, quarantine, and recovery workflows (`Phase 2+`) are **not implemented yet**. Live multi-viewport browser QA was conducted on Windows headless Chrome (`1440×900` down to `320×800`, documented in `../docs/architecture/FRONTEND_VERIFICATION.md`); standalone `dist/` serving and non-Windows/Firefox/Safari testing remain open.

## Prerequisites & Commands

Run commands from `frontend/` using `Node v22.18.0` and `pnpm 11.20.0`:

```powershell
# Install locked dependencies (outside sandbox on Windows if .npmrc/.pnpm-store requires it)
pnpm install --frozen-lockfile

# Start local development UI (loopback 127.0.0.1:5173; proxies /api -> 127.0.0.1:8000)
pnpm dev

# Run TypeScript type check, ESLint, Vitest unit/RTL suite, and Vite production build
pnpm typecheck
pnpm lint
pnpm test:run
pnpm build

# Run portable live proxy smoke test, Chromium audit, and live Part 2.1 ingestion verification (uses temp workspaces)
..\backend\.venv\Scripts\python.exe scripts\live_proxy_smoke.py
node scripts\verify_browser.mjs
node scripts\verify_ingestion_live.mjs
```

*(Optional env overrides: `LIGHTHOUSE_BACKEND_PORT`, `LIGHTHOUSE_FRONTEND_PORT`, `LIGHTHOUSE_BACKEND_PYTHON`, `LIGHTHOUSE_BROWSER_EXE`, `LIGHTHOUSE_SCREENSHOT_DIR`. Generated screenshots default to git-ignored `frontend/verification/part-1.4.4/`.)*

*(Note: A workspace-local `pnpm-workspace.yaml` enables `esbuild` build scripts and sets `verifyDepsBeforeRun: false` so `pnpm typecheck`, `pnpm lint`, `pnpm test:run`, and `pnpm build` run offline after `pnpm install` without probing external global pnpm stores.)*
