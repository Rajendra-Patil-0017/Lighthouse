# Lighthouse Frontend Verification Report (`Part 1.4.4`)

> **Verification Scope:** Part 1.4.4 audit (technically accepted with documented warnings; Phase 1 foundation complete; Phase 2 not started), proxy error-classification repair, runtime contract hardening, responsive/accessibility/theme verification in Windows Chromium, screenshot capture, portable verification script preservation, and regression test expansion for [`frontend/`](../../frontend).  
> **Limitations:** Verified on Windows 11 using headless Google Chrome `158.0.8127.108` (`1440×900` down to `320×800`); macOS/Linux, Firefox/Safari, full screen-reader assistive-tech testing, standalone `frontend/dist/` serving, `0/10` user-outreach interviews, and Phase 2+ workflows (`DF-T001`–`DF-T015`) remain unimplemented/unverified.

---

## 1. API Contract & Proxy Failure Classification Audit

- **Proxy Upstream Errors ([`frontend/vite.config.ts`](../../frontend/vite.config.ts))**: Added `configureApiProxy()` on Vite's `/api` `http-proxy` instance before Vite's default listener (`!res.headersSent && !res.writableEnded`), converting upstream connection/timeout failures into controlled JSON `{ proxy_error: { code, message } }` responses with HTTP `502` (`PROXY_UPSTREAM_UNAVAILABLE`) or `504` (`PROXY_UPSTREAM_TIMEOUT`), `Cache-Control: no-store`, `X-Lighthouse-Proxy-Error: true`, zero raw exception strings or upstream URLs, and no fabricated `X-Request-ID`.
- **Client Lifecycle & Contract Hardening ([`client.ts`](../../frontend/src/lib/api/client.ts), [`contracts.ts`](../../frontend/src/lib/api/contracts.ts))**:
  - Extended `DEFAULT_TIMEOUT_MS` (`5000ms`) cancellation coverage across both `fetch()` and `response.text()` body reading so hanging response bodies time out cleanly.
  - Replaced `hasExactKeys` with `hasRequiredKeys` on `/api/v1/health`, `/api/v1/health/ready`, and `/api/v1/system/info` so valid required fields and status literals remain strictly enforced while tolerating harmless additive v1 fields.
  - Added `proxy_unavailable` and `gateway_error` classifications to separate Vite proxy disconnects (`X-Lighthouse-Proxy-Error: true`), unattributed gateway failures (`502`/`504` HTML without `X-Request-ID`), genuine backend `http_error` (`500` with `ErrorResponse`/`req_*`), and non-JSON HTML (`invalid_json`).
  - Added safe HTTP `503` `ErrorResponse` fallback handling on `/api/v1/health/ready`, displaying individual readiness checks as `Unknown` rather than inventing database/schema failures or throwing `invalid_schema`.
- **Status Model Consistency ([`statusModel.ts`](../../frontend/src/features/system-status/statusModel.ts))**:
  - Filtered out `cancelled` (`AbortError`) states from active error derivation, added explicit `server_error` (`Backend Error` / `API Gateway Error`) when zero endpoints succeed with `http_error`/`gateway_error`, suppressed prior cached `safeRequestId` values on offline/stale banners when refresh itself failed without reaching the backend, and surfaced `"Endpoint Timing"` (`Aligned check window` vs `Independent check windows`) in Technical diagnostics.

---

## 2. Live Chromium Browser, Responsive & Accessibility Results

Verified via Chrome DevTools Protocol against Google Chrome `158.0.8127.108` running Vite `6.4.6` (`http://127.0.0.1:5173`) + Uvicorn FastAPI (`http://127.0.0.1:8000`) against isolated temporary workspaces:

- **Network & Console**: `716` requests observed (`0` external non-`127.0.0.1` requests), `0` console errors, `0` uncaught exceptions. Self-hosted `@fontsource/inter` (`400`/`500`/`600`) and `@fontsource/jetbrains-mono` (`500`) verified loaded in `document.fonts`.
- **Responsive Matrix**: Tested `1440×900`, `1366×768`, `1280×720`, `1024×768` (`sidebarVisible: true`, `headerHeight: 44`), `1023×768`, `768×1024`, `390×844`, `360×800`, and `320×800` (`sidebarVisible: false`, `hamburgerVisible: true`, `headerHeight: 48`). Every tested width measured `overflows: false` (`scrollWidth === innerWidth`). Added `min-w-0 flex-1` in [`StatePrimitives.tsx`](../../frontend/src/components/states/StatePrimitives.tsx) and compact mobile `<LighthouseMark>` in [`AppShell.tsx`](../../frontend/src/components/layout/AppShell.tsx).
- **Theme System**: Verified Light/Dark/System persistence across reload, corrupt `localStorage` fallback to `system`, live OS `prefers-color-scheme` switching, Settings ↔ Sidebar synchronization, and live computed contrast (`Light h1`: `18.44:1`, `Light subtitle`: `7.58:1`; `Dark h1`: `13.86:1`, `Dark subtitle`: `6.67:1`).
- **Accessibility & Scrolling**: Fixed [`NavigationDrawer.tsx`](../../frontend/src/components/layout/NavigationDrawer.tsx) + [`AppShell.tsx`](../../frontend/src/components/layout/AppShell.tsx) `onCloseAutoFocus` focus restoration back to `Open navigation menu` on `Escape` (`focusRestoredToTrigger: true`). Verified `Tab -> Skip to main content -> Enter -> #main-content`, `prefers-reduced-motion: reduce` (`transitionDuration: 1e-05s`), and Settings `<main>` scroll preservation across theme changes (`scrollTop: 489 -> 489`).
- **Failure & Recovery Scenarios**:
  - **Real**: Healthy `200` (`5/5 foundation checks ready`), live backend stopped while loaded (`Status Stale · Retry`, `Connected (historical)` without stale `Request ID`), cold load with backend stopped (`Proxy · Backend Offline` via Vite `502`), backend restart + Retry recovery (`5/5`, historical cleared), and uninitialized workspace real HTTP `503` (`API Connected · Not Ready`, `2/5 foundation checks ready`).
  - **Simulated (CDP `Fetch` Interception)**: Backend HTTP `500` simulation using synthetic test-fixture ID `req_sim500browser`, partial endpoint failure simulation using synthetic test-fixture ID `req_simpartial500` (`API Connected · Partial`), and malformed `200` HTML (`Unexpected backend response`, no raw HTML leaked). *(Note: `req_sim500browser` and `req_simpartial500` are simulated test-fixture strings injected by CDP interception, not real backend-generated IDs.)*

## 3. Reproducible Live Proxy & Browser Verification Scripts

- **Proxy Smoke Test**: [`frontend/scripts/live_proxy_smoke.py`](../../frontend/scripts/live_proxy_smoke.py) (`python ../backend/.venv/Scripts/python.exe scripts/live_proxy_smoke.py` from `frontend/`).
- **Full Browser Verification**: [`frontend/scripts/verify_browser.mjs`](../../frontend/scripts/verify_browser.mjs) (`node scripts/verify_browser.mjs` from `frontend/`; requires Chromium/Chrome/Edge and stores screenshots under git-ignored `frontend/verification/part-1.4.4/`).

---

## 4. Captured Screenshots (`frontend/verification/part-1.4.4/`, git-ignored)

Primary review captures located under `frontend/verification/part-1.4.4/`:
- `overview-light-desktop.png` (`1440×900`, real backend)
- `overview-dark-desktop.png` (`1440×900`, real backend)
- `overview-light-laptop.png` (`1366×768`, real backend)
- `system-settings-light.png` & `system-settings-diagnostics.png` (`1440×900`, real backend)
- `system-settings-dark.png` (`1440×900`, real backend)
- `sidebar-collapsed.png` (`1440×900`, real backend)
- `overview-mobile.png` & `mobile-navigation.png` (`390×844`, real backend)
- `stale-information.png` (`1440×900`, real stopped backend after load)
- `backend-disconnected.png` (`1440×900`, real stopped backend on cold load)
- `backend-not-ready.png` (`1440×900`, real uninitialized `503` backend)
