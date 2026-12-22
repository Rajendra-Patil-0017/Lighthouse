import {
  BarChart3,
  GitBranch,
  LayoutGrid,
  Monitor,
  Moon,
  PanelLeftClose,
  PanelLeftOpen,
  PlayCircle,
  Settings,
  Sun,
  Table2,
} from "lucide-react";
import { NavLink } from "react-router";
import { PlannedBadge } from "@/components/ui/Primitives";
import { SimpleTooltip } from "@/components/ui/Tooltip";
import { useTheme, type ThemePreference } from "@/lib/themeContext";
import { cn } from "@/lib/utils";
import { LighthouseMark } from "./LighthouseMark";
import { ThemeSelector } from "./ThemeSelector";

interface NavItemConfig {
  to: string;
  label: string;
  Icon: typeof LayoutGrid;
  planned?: boolean;
  end?: boolean;
}

const PRIMARY_NAV: readonly NavItemConfig[] = [
  { to: "/", label: "Overview", Icon: LayoutGrid, end: true },
  { to: "/datasets", label: "Datasets", Icon: Table2 },
  { to: "/quality", label: "Quality", Icon: BarChart3 },
  { to: "/pipelines", label: "Pipelines", Icon: GitBranch },
  { to: "/executions", label: "Executions", Icon: PlayCircle, planned: true },
];

const THEME_CYCLE_ORDER: readonly ThemePreference[] = ["system", "light", "dark"];

function ThemeCycleButton({ collapsed }: { collapsed: boolean }) {
  const { preference, setPreference } = useTheme();
  const nextIndex = (THEME_CYCLE_ORDER.indexOf(preference) + 1) % THEME_CYCLE_ORDER.length;
  const nextPref = THEME_CYCLE_ORDER[nextIndex] ?? "system";
  const Icon = preference === "light" ? Sun : preference === "dark" ? Moon : Monitor;

  return (
    <SimpleTooltip content={`Theme: ${preference} (click for ${nextPref})`} enabled={collapsed}>
      <button
        type="button"
        aria-label={`Theme preference: ${preference}. Switch to ${nextPref}`}
        onClick={() => {
          setPreference(nextPref);
        }}
        className="lh-transition flex h-9 w-full items-center justify-center rounded-[6px] text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)] cursor-pointer"
      >
        <Icon className="h-4 w-4 shrink-0" aria-hidden="true" />
      </button>
    </SimpleTooltip>
  );
}

export function SidebarContent({
  collapsed = false,
  onToggleCollapse,
  onNavigate,
  showCollapseToggle = true,
}: {
  collapsed?: boolean;
  onToggleCollapse?: () => void;
  onNavigate?: () => void;
  showCollapseToggle?: boolean;
}) {
  return (
    <div className="flex h-full flex-col justify-between bg-[var(--bg-sidebar)] text-[var(--text-primary)]">
      <div>
        {/* Brand + Collapse Header */}
        <div
          className={cn(
            "flex h-[44px] items-center border-b border-[var(--border-subtle)] px-3",
            collapsed ? "justify-center" : "justify-between gap-2",
          )}
        >
          {!collapsed && (
            <div className="flex min-w-0 items-center gap-2.5">
              <LighthouseMark className="h-5 w-5 shrink-0" />
              <div className="min-w-0 leading-tight">
                <p className="truncate text-[14px] font-semibold tracking-[-0.01em] text-[var(--text-primary)]">
                  Lighthouse
                </p>
                <p className="truncate text-[11px] text-[var(--text-secondary)]">
                  Local-First Reliability
                </p>
              </div>
            </div>
          )}

          {collapsed && <LighthouseMark className="h-5 w-5 shrink-0" />}

          {showCollapseToggle && onToggleCollapse && !collapsed && (
            <SimpleTooltip content="Collapse sidebar" enabled>
              <button
                type="button"
                aria-label="Collapse navigation sidebar"
                aria-expanded="true"
                onClick={onToggleCollapse}
                className="lh-transition inline-flex h-7 w-7 shrink-0 items-center justify-center rounded-[6px] text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)] cursor-pointer"
              >
                <PanelLeftClose className="h-4 w-4" aria-hidden="true" />
              </button>
            </SimpleTooltip>
          )}
        </div>

        {showCollapseToggle && onToggleCollapse && collapsed && (
          <div className="flex justify-center border-b border-[var(--border-subtle)] py-1.5 px-2">
            <SimpleTooltip content="Expand sidebar" enabled>
              <button
                type="button"
                aria-label="Expand navigation sidebar"
                aria-expanded="false"
                onClick={onToggleCollapse}
                className="lh-transition inline-flex h-8 w-full items-center justify-center rounded-[6px] text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)] cursor-pointer"
              >
                <PanelLeftOpen className="h-4 w-4" aria-hidden="true" />
              </button>
            </SimpleTooltip>
          </div>
        )}

        {/* Primary Navigation */}
        <nav aria-label="Primary Navigation" className="space-y-1 p-2">
          {PRIMARY_NAV.map(({ to, label, Icon, planned, end }) => (
            <SimpleTooltip
              key={to}
              content={planned ? `${label} (Planned)` : label}
              enabled={collapsed}
            >
              <NavLink
                to={to}
                end={Boolean(end)}
                onClick={() => {
                  onNavigate?.();
                }}
                aria-label={planned ? `${label} (Planned)` : label}
                className={({ isActive }) =>
                  cn(
                    "lh-transition flex h-9 items-center rounded-[6px] text-[13px] font-medium",
                    collapsed ? "justify-center px-2" : "justify-between gap-2 px-2.5",
                    isActive
                      ? "bg-[var(--state-selected)] text-[var(--accent-primary)]"
                      : "text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]",
                  )
                }
              >
                <span className="flex min-w-0 items-center gap-2.5">
                  <Icon className="h-4 w-4 shrink-0" aria-hidden="true" />
                  {!collapsed && <span className="truncate">{label}</span>}
                </span>
                {!collapsed && planned && <PlannedBadge />}
              </NavLink>
            </SimpleTooltip>
          ))}
        </nav>
      </div>

      {/* Footer Utilities */}
      <div className="space-y-2 border-t border-[var(--border-subtle)] p-2">
        <SimpleTooltip content="System & Settings" enabled={collapsed}>
          <NavLink
            to="/settings"
            onClick={() => {
              onNavigate?.();
            }}
            aria-label="System & Settings"
            className={({ isActive }) =>
              cn(
                "lh-transition flex h-9 items-center rounded-[6px] text-[13px] font-medium",
                collapsed ? "justify-center px-2" : "gap-2.5 px-2.5",
                isActive
                  ? "bg-[var(--state-selected)] text-[var(--accent-primary)]"
                  : "text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]",
              )
            }
          >
            <Settings className="h-4 w-4 shrink-0" aria-hidden="true" />
            {!collapsed && <span className="truncate">System & Settings</span>}
          </NavLink>
        </SimpleTooltip>

        {collapsed ? (
          <ThemeCycleButton collapsed />
        ) : (
          <div className="space-y-2 px-0.5 pt-0.5">
            <ThemeSelector variant="compact" />
            <p className="px-1 text-[11px] text-[var(--text-secondary)]">Local Workspace</p>
          </div>
        )}
      </div>
    </div>
  );
}
