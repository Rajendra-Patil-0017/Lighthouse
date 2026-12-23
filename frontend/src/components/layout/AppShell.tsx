import { useCallback, useRef, useState, type ReactNode } from "react";
import { Menu, RefreshCw } from "lucide-react";
import { useLocation } from "react-router";
import { StatusBadge } from "@/components/ui/Primitives";
import { SimpleTooltip } from "@/components/ui/Tooltip";
import { useFoundationStatus } from "@/features/system-status/useFoundationStatus";
import { cn } from "@/lib/utils";
import { NavigationDrawer } from "./NavigationDrawer";
import { LighthouseMark } from "./LighthouseMark";
import { SidebarContent } from "./SidebarContent";

const SIDEBAR_STORAGE_KEY = "lighthouse.sidebar_collapsed";

function readCollapsedState(): boolean {
  try {
    return window.localStorage.getItem(SIDEBAR_STORAGE_KEY) === "true";
  } catch {
    return false;
  }
}

function writeCollapsedState(collapsed: boolean): void {
  try {
    window.localStorage.setItem(SIDEBAR_STORAGE_KEY, String(collapsed));
  } catch {
    // Ignore restricted/full storage cleanly.
  }
}

function getRouteLabel(pathname: string): string {
  switch (pathname) {
    case "/":
      return "Overview";
    case "/datasets":
      return "Datasets";
    case "/quality":
      return "Quality";
    case "/pipelines":
      return "Pipelines";
    case "/executions":
      return "Executions";
    case "/settings":
      return "System & Settings";
    default:
      return "Page Not Found";
  }
}

export function AppShell({ children }: { children: ReactNode }) {
  const { pathname } = useLocation();
  const status = useFoundationStatus();
  const menuTriggerRef = useRef<HTMLButtonElement | null>(null);
  const [collapsed, setCollapsed] = useState<boolean>(() => readCollapsedState());
  const [mobileOpen, setMobileOpen] = useState(false);

  const toggleCollapse = useCallback(() => {
    setCollapsed((prev) => {
      const next = !prev;
      writeCollapsedState(next);
      return next;
    });
  }, []);

  const routeLabel = getRouteLabel(pathname);

  return (
    <div className="flex min-h-dvh w-full bg-[var(--bg-app)] text-[var(--text-primary)] lg:h-dvh lg:overflow-hidden">
      <a
        href="#main-content"
        className="sr-only focus:not-sr-only focus:fixed focus:top-2 focus:left-2 focus:z-50 focus:rounded-[6px] focus:bg-[var(--accent-primary)] focus:px-3 focus:py-2 focus:text-[13px] focus:font-medium focus:text-[var(--accent-on-primary)]"
      >
        Skip to main content
      </a>

      {/* Desktop persistent sidebar */}
      <aside
        className={cn(
          "lh-transition hidden shrink-0 border-r border-[var(--border-subtle)] bg-[var(--bg-sidebar)] lg:block",
          collapsed ? "w-[56px]" : "w-[212px]",
        )}
      >
        <SidebarContent collapsed={collapsed} onToggleCollapse={toggleCollapse} />
      </aside>

      {/* Tablet/Mobile slide-over drawer */}
      <NavigationDrawer
        open={mobileOpen}
        onOpenChange={setMobileOpen}
        triggerRef={menuTriggerRef}
      />

      {/* Main Column */}
      <div className="flex min-w-0 flex-1 flex-col">
        <header className="flex h-[48px] shrink-0 items-center justify-between gap-2 border-b border-[var(--border-subtle)] bg-[var(--bg-surface)] px-3 lg:h-[44px] lg:px-6">
          <div className="flex min-w-0 items-center gap-2">
            <button
              ref={menuTriggerRef}
              type="button"
              aria-label="Open navigation menu"
              aria-expanded={mobileOpen}
              onClick={() => {
                setMobileOpen(true);
              }}
              className="lh-transition inline-flex h-11 w-11 shrink-0 items-center justify-center rounded-[6px] text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)] lg:hidden cursor-pointer"
            >
              <Menu className="h-5 w-5" aria-hidden="true" />
            </button>
            <LighthouseMark className="h-4 w-4 shrink-0 lg:hidden" />
            <span className="truncate text-[14px] font-semibold text-[var(--text-primary)]">
              {routeLabel}
            </span>
          </div>

          <div className="flex shrink-0 items-center gap-1.5 sm:gap-2">
            <StatusBadge
              tone={status.headerBadgeTone}
              label={status.headerBadgeLabel}
              className="max-w-[190px] sm:max-w-none truncate"
            />
            <SimpleTooltip content="Refresh backend status" side="bottom">
              <button
                type="button"
                aria-label="Refresh backend status"
                disabled={status.isRefreshing}
                onClick={() => {
                  void status.refreshAll();
                }}
                className="lh-transition inline-flex h-11 w-11 items-center justify-center rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)] disabled:opacity-50 lg:h-8 lg:w-8 cursor-pointer"
              >
                <RefreshCw
                  className={cn("h-4 w-4", status.isRefreshing && "animate-spin")}
                  aria-hidden="true"
                />
              </button>
            </SimpleTooltip>
          </div>
        </header>

        <main
          id="main-content"
          tabIndex={-1}
          className="min-w-0 flex-1 overflow-y-auto px-4 py-5 outline-none lg:px-6 lg:py-6"
        >
          <div className="mx-auto w-full max-w-[1160px]">{children}</div>
        </main>
      </div>
    </div>
  );
}
