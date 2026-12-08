import { Check, Monitor, Moon, Sun } from "lucide-react";
import { useTheme, type ThemePreference } from "@/lib/themeContext";
import { cn } from "@/lib/utils";

const OPTIONS: readonly {
  value: ThemePreference;
  label: string;
  description: string;
  Icon: typeof Sun;
}[] = [
  {
    value: "light",
    label: "Light",
    description: "High-contrast studio canvas suited to bright daytime rooms.",
    Icon: Sun,
  },
  {
    value: "dark",
    label: "Dark",
    description: "Restrained navy-slate surface reducing glare for extended sessions.",
    Icon: Moon,
  },
  {
    value: "system",
    label: "System",
    description: "Follows your operating-system light or dark appearance automatically.",
    Icon: Monitor,
  },
];

export function ThemeSelector({
  variant = "compact",
}: {
  variant?: "compact" | "detailed";
}) {
  const { preference, setPreference } = useTheme();

  if (variant === "compact") {
    return (
      <div
        role="radiogroup"
        aria-label="Theme preference"
        className="grid grid-cols-3 gap-0.5 rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] p-0.5"
      >
        {OPTIONS.map(({ value, label, Icon }) => {
          const active = preference === value;
          return (
            <button
              key={value}
              type="button"
              role="radio"
              aria-checked={active}
              onClick={() => {
                setPreference(value);
              }}
              className={cn(
                "lh-transition inline-flex items-center justify-center gap-1 rounded-[4px] px-1.5 py-1 text-[11px] font-medium cursor-pointer",
                active
                  ? "bg-[var(--bg-surface-elevated)] text-[var(--text-primary)] shadow-xs border border-[var(--border-subtle)]"
                  : "text-[var(--text-secondary)] hover:text-[var(--text-primary)]",
              )}
            >
              <Icon className="h-3 w-3 shrink-0" aria-hidden="true" />
              <span>{label}</span>
            </button>
          );
        })}
      </div>
    );
  }

  return (
    <div
      role="radiogroup"
      aria-label="Appearance theme"
      className="grid grid-cols-1 gap-3 md:grid-cols-3"
    >
      {OPTIONS.map(({ value, label, description, Icon }) => {
        const active = preference === value;
        return (
          <button
            key={value}
            type="button"
            role="radio"
            aria-checked={active}
            onClick={() => {
              setPreference(value);
            }}
            className={cn(
              "lh-transition flex flex-col items-start gap-2 rounded-[8px] border p-4 text-left cursor-pointer",
              active
                ? "border-[var(--accent-primary)] bg-[var(--accent-surface)]"
                : "border-[var(--border-subtle)] bg-[var(--bg-surface)] hover:bg-[var(--bg-hover)]",
            )}
          >
            <div className="flex w-full items-center justify-between gap-2">
              <span className="inline-flex items-center gap-2 text-[14px] font-medium text-[var(--text-primary)]">
                <Icon className="h-4 w-4 text-[var(--accent-primary)]" aria-hidden="true" />
                <span>{label}</span>
              </span>
              <span
                className={cn(
                  "inline-flex h-4 w-4 items-center justify-center rounded-full border",
                  active
                    ? "border-[var(--accent-primary)] bg-[var(--accent-primary)] text-[var(--accent-on-primary)]"
                    : "border-[var(--border-strong)] bg-transparent",
                )}
                aria-hidden="true"
              >
                {active && <Check className="h-2.5 w-2.5" />}
              </span>
            </div>
            <p className="text-[13px] leading-[1.45] text-[var(--text-secondary)]">{description}</p>
          </button>
        );
      })}
    </div>
  );
}
