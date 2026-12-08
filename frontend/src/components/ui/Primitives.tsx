import type { ReactNode } from "react";
import type { CheckTone } from "@/features/system-status/statusModel";
import { cn } from "@/lib/utils";

const toneStyles: Record<CheckTone, { container: string; dot: string }> = {
  success: {
    container:
      "border-[var(--status-success-border)] bg-[var(--status-success-bg)] text-[var(--status-success-fg)]",
    dot: "bg-[var(--status-success-fg)]",
  },
  warning: {
    container:
      "border-[var(--status-warning-border)] bg-[var(--status-warning-bg)] text-[var(--status-warning-fg)]",
    dot: "bg-[var(--status-warning-fg)]",
  },
  error: {
    container:
      "border-[var(--status-error-border)] bg-[var(--status-error-bg)] text-[var(--status-error-fg)]",
    dot: "bg-[var(--status-error-fg)]",
  },
  muted: {
    container:
      "border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] text-[var(--text-secondary)]",
    dot: "bg-[var(--text-secondary)]",
  },
  loading: {
    container:
      "border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] text-[var(--text-secondary)]",
    dot: "bg-[var(--text-secondary)] animate-pulse",
  },
};

export function StatusBadge({
  tone,
  label,
  showDot = true,
  className,
}: {
  tone: CheckTone;
  label: string;
  showDot?: boolean;
  className?: string;
}) {
  const styles = toneStyles[tone];
  return (
    <span
      className={cn(
        "inline-flex items-center gap-1.5 rounded-[6px] border px-2 py-0.5 text-[12px] font-medium whitespace-nowrap",
        styles.container,
        className,
      )}
    >
      {showDot && <span className={cn("h-1.5 w-1.5 rounded-full shrink-0", styles.dot)} aria-hidden="true" />}
      <span>{label}</span>
    </span>
  );
}

export function PlannedBadge({ label = "Planned", className }: { label?: string; className?: string }) {
  return (
    <span
      className={cn(
        "inline-flex items-center rounded-[4px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-1.5 py-0.5 text-[11px] font-medium text-[var(--text-secondary)]",
        className,
      )}
    >
      {label}
    </span>
  );
}

export function Skeleton({ className }: { className?: string }) {
  return (
    <div
      aria-hidden="true"
      className={cn("animate-pulse rounded-[4px] bg-[var(--bg-surface-subtle)]", className)}
    />
  );
}

export function SectionPanel({
  children,
  className,
}: {
  children: ReactNode;
  className?: string;
}) {
  return (
    <section
      className={cn(
        "rounded-[8px] border border-[var(--border-subtle)] bg-[var(--bg-surface)]",
        className,
      )}
    >
      {children}
    </section>
  );
}
