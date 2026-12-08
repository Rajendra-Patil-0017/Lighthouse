# Lighthouse Frontend Architecture Foundation (`Part 1.4.3`)

> **Scope Notice:** Part 1.4.3–1.4.4 implement and verify the production React/TypeScript/Tailwind foundation shell, semantic design system, synchronized theme management, runtime-validated `/api/v1` client, explicit proxy-failure distinction, TanStack Query state, and live `Overview` + `System & Settings` views (see [FRONTEND_VERIFICATION.md](FRONTEND_VERIFICATION.md)). Dataset ingestion (`Phase 2`), pipelines (`Phase 4`), and recovery UI (`Phase 5`) remain unbuilt.

---

## 1. Architectural Structure (`frontend/src/`)

- **`app/`**: `AppProviders` (`ApplicationErrorBoundary`, `ThemeProvider`, `QueryClientProvider`, `TooltipProvider`), `AppRoutes` (`BrowserRouter` + `/`, `/datasets`, `/pipelines`, `/executions`, `/settings`, `*`), and `App`.
- **`styles/index.css`**: Bundled offline `@fontsource/inter` and `@fontsource/jetbrains-mono`, Light/Dark CSS custom properties mapped cleanly to [DESIGN.md](../design/DESIGN.md), `prefers-reduced-motion` safeguards, and high-contrast `:focus-visible` `2px` outlines.
- **`lib/api/`**: Strict TypeScript contracts matching `backend/src/lighthouse_engine/api/schemas.py` (`contracts.ts`) and a bounded-timeout (`5000ms`), abort-aware `fetch` client (`client.ts`) rejecting invalid JSON/schemas cleanly without rendering raw backend HTML or internals.
- **`lib/query.ts` & `lib/theme.tsx` / `lib/themeContext.ts`**: Shared TanStack Query cache (`retry: false` against unavailable local servers) and synchronized `light | dark | system` theme state.
- **`features/system-status/`**: Pure `deriveFoundationStatusModel()` computing `verifiedCount/5` dynamically across live `/health`, `/health/ready`, and `/system/info` snapshots, shared hook `useFoundationStatus()`, and reusable `FoundationReadinessPanel` / `ApplicationMetadataPanel`.
- **`components/`**: Minimal shadcn/Radix UI primitives (`Button`, `SimpleTooltip`, `StatusBadge`, `PlannedBadge`, `Skeleton`, `SectionPanel`), accessible `AppShell` (`212px`/`56px` sidebar + `<1024px` `NavigationDrawer`), and state primitives (`InlineAlert`, `FoundationStatusBanner`, `PlannedModuleCard`, `ApplicationErrorBoundary`).

---

## 2. Local Development Integration vs. Compiled Assets

- **Development Mode (`pnpm dev`)**: Vite binds to `http://127.0.0.1:5173` and forwards `/api/*` via `changeOrigin: true` to FastAPI on `http://127.0.0.1:8000`. Relative `/api/v1/...` requests avoid loosening FastAPI's restrictive `TrustedHostMiddleware` or empty-by-default CORS rules.
- **Production Build Limitation (`pnpm build`)**: Compiled files in `frontend/dist/` contain static HTML/CSS/JS bundles without an active Vite dev proxy; serving compiled UI assets in standalone local distribution will be integrated intentionally in a later packaging step rather than assumed here.

---

## 3. Applied Design Corrections & Security Boundaries

- Replaced Stitch's `#707881` (`4.48:1`) muted token strictly with `#475569` (`7.24:1` on Cloud) in Light and `#94A3B8` in Dark.
- Eliminated literal `"->"` links (using Lucide `ArrowRight`), omitted invented State F `"v1.4.2"` tags (using explicit `" (historical)"` labeling), synchronized sidebar/Settings theme controls on one state, and converted planned links to navigable explanatory placeholder pages (`Datasets`, `Pipelines`, `Executions`) without `aria-disabled` inconsistencies or fake dropzones.
- Zero external runtime CDNs, zero Google Fonts `<link>` tags, zero analytics/auth/AI SDKs, and zero raw SQLite/filesystem access.
