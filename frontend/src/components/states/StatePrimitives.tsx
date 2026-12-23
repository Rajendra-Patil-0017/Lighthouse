import { Component, type ReactNode } from "react";
import { AlertCircle, AlertTriangle, Info, RefreshCw, Terminal, WifiOff } from "lucide-react";
import { Link } from "react-router";
import type { FoundationStatusModel } from "@/features/system-status/statusModel";
import { Button } from "@/components/ui/Button";
import { PlannedBadge, SectionPanel } from "@/components/ui/Primitives";
import { cn } from "@/lib/utils";

type AlertTone = "info" | "warning" | "error";

const alertStyles: Record<AlertTone, { box: string; icon: string; Icon: typeof Info }> = {
  info: {
    box: "border-[var(--status-info-border)] bg-[var(--status-info-bg)] text-[var(--text-primary)]",
    icon: "text-[var(--status-info-fg)]",
    Icon: Info,
  },
  warning: {
    box: "border-[var(--status-warning-border)] bg-[var(--status-warning-bg)] text-[var(--text-primary)]",
    icon: "text-[var(--status-warning-fg)]",
    Icon: AlertTriangle,
  },
  error: {
    box: "border-[var(--status-error-border)] bg-[var(--status-error-bg)] text-[var(--text-primary)]",
    icon: "text-[var(--status-error-fg)]",
    Icon: AlertCircle,
  },
};

export function InlineAlert({
  tone,
  title,
  children,
  action,
  className,
}: {
  tone: AlertTone;
  title?: string;
  children: ReactNode;
  action?: ReactNode;
  className?: string;
}) {
  const { box, icon, Icon } = alertStyles[tone];
  return (
    <div
      role={tone === "error" ? "alert" : "status"}
      className={cn(
        "flex flex-col gap-3 rounded-[8px] border px-4 py-3 sm:flex-row sm:items-start sm:justify-between",
        box,
        className,
      )}
    >
      <div className="flex min-w-0 flex-1 items-start gap-2.5">
        <Icon className={cn("mt-0.5 h-4 w-4 shrink-0", icon)} aria-hidden="true" />
        <div className="min-w-0 flex-1 space-y-1 text-[13px] leading-[1.45]">
          {title && <p className="font-semibold text-[var(--text-primary)]">{title}</p>}
          <div className="text-[var(--text-secondary)]">{children}</div>
        </div>
      </div>
      {action && <div className="shrink-0">{action}</div>}
    </div>
  );
}

function formatRelativeTime(timestampMs: number | null): string {
  if (!timestampMs) {
    return "earlier";
  }
  const diffSec = Math.max(0, Math.round((Date.now() - timestampMs) / 1000));
  if (diffSec < 60) {
    return `${String(diffSec)}s ago`;
  }
  const mins = Math.round(diffSec / 60);
  return `${String(mins)}m ago`;
}

export function FoundationStatusBanner({
  status,
  onRetry,
}: {
  status: FoundationStatusModel;
  onRetry: () => void;
}) {
  const retryButton = (
    <Button
      variant="secondary"
      size="sm"
      onClick={onRetry}
      disabled={status.isRefreshing}
    >
      <RefreshCw
        className={cn("h-3.5 w-3.5", status.isRefreshing && "animate-spin")}
        aria-hidden="true"
      />
      <span>{status.isRefreshing ? "Retrying..." : "Retry check"}</span>
    </Button>
  );

  if (status.overallState === "ready") {
    return (
      <InlineAlert tone="info">
        Foundation checks verify local API and persistence readiness. Datasets, quality dashboards,
        and linear pipeline recovery workflows are available in the workspace (provisional).
      </InlineAlert>
    );
  }

  if (status.overallState === "loading") {
    return (
      <InlineAlert tone="info">
        Verifying local backend liveness, workspace storage, database, and schema status.
      </InlineAlert>
    );
  }

  if (status.overallState === "stale") {
    return (
      <InlineAlert
        tone="warning"
        title={`Showing historical values · Last verified ${formatRelativeTime(status.lastVerifiedAt)}`}
        action={retryButton}
      >
        <p>
          The latest refresh could not confirm current backend state. Previously known checks are
          marked historical below and should not be treated as live.
        </p>
        {status.safeRequestId && (
          <p className="font-mono-tabular mt-1 text-[12px] text-[var(--text-secondary)]">
            Request ID: {status.safeRequestId}
          </p>
        )}
      </InlineAlert>
    );
  }

  if (status.overallState === "not_ready") {
    return (
      <InlineAlert
        tone="warning"
        title="Backend connected, but workspace foundation is not ready"
        action={retryButton}
      >
        <p>
          {status.safeErrorMessage ??
            "The local API is responding, while one or more storage or schema checks returned a non-ready status. Review the checks below after resolving local initialization."}
        </p>
        {status.safeRequestId && (
          <p className="font-mono-tabular mt-1 text-[12px] text-[var(--text-secondary)]">
            Request ID: {status.safeRequestId}
          </p>
        )}
      </InlineAlert>
    );
  }

  if (status.overallState === "invalid_response") {
    return (
      <InlineAlert
        tone="error"
        title="Unexpected backend response"
        action={retryButton}
      >
        <p>
          {status.safeErrorMessage ??
            "The local backend returned an unexpected payload format that failed contract validation."}
        </p>
        {status.safeRequestId && (
          <p className="font-mono-tabular mt-1 text-[12px] text-[var(--text-secondary)]">
            Request ID: {status.safeRequestId}
          </p>
        )}
      </InlineAlert>
    );
  }

  if (status.overallState === "server_error") {
    const isGateway = status.lastErrorKind === "gateway_error";
    return (
      <InlineAlert
        tone="error"
        title={isGateway ? "Local API gateway failure" : "Local backend returned a server error"}
        action={retryButton}
      >
        <p>
          {status.safeErrorMessage ??
            "The local backend could not complete foundation diagnostics."}
        </p>
        {status.safeRequestId && (
          <p className="font-mono-tabular mt-1 text-[12px] text-[var(--text-secondary)]">
            Request ID: {status.safeRequestId}
          </p>
        )}
      </InlineAlert>
    );
  }

  if (status.overallState === "partial_failure") {
    return (
      <InlineAlert
        tone="warning"
        title="Partial backend information"
        action={retryButton}
      >
        <p>
          Some foundation endpoints responded while others did not complete. Verified items remain
          marked individually below.
        </p>
        {status.safeErrorMessage && (
          <p className="mt-1 text-[12px] text-[var(--text-secondary)]">
            {status.safeErrorMessage}
          </p>
        )}
        {status.safeRequestId && (
          <p className="font-mono-tabular mt-1 text-[12px] text-[var(--text-secondary)]">
            Request ID: {status.safeRequestId}
          </p>
        )}
      </InlineAlert>
    );
  }

  return (
    <InlineAlert
      tone="error"
      title={
        status.isProxyUnavailable
          ? "Local backend unreachable via development proxy"
          : "Local backend disconnected"
      }
      action={retryButton}
    >
      <div className="space-y-2">
        <p className="flex items-center gap-1.5">
          <WifiOff className="h-3.5 w-3.5 shrink-0 text-[var(--status-error-fg)]" aria-hidden="true" />
          <span>
            {status.isProxyUnavailable
              ? "The local dev proxy could not connect to the Lighthouse backend. Start the API server and retry."
              : "Unable to reach the local Lighthouse API. Start the backend server in your terminal and retry."}
          </span>
        </p>
        <div className="flex min-w-0 items-center gap-2 rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2.5 py-1.5 text-[12px]">
          <Terminal className="h-3.5 w-3.5 shrink-0 text-[var(--text-secondary)]" aria-hidden="true" />
          <code className="font-mono-tabular min-w-0 text-[var(--text-primary)] break-all">
            uv run --locked uvicorn lighthouse_engine.api.app:create_app --factory --host 127.0.0.1 --port 8000 --no-access-log
          </code>
        </div>
      </div>
    </InlineAlert>
  );
}

export function PlannedModuleCard({
  title,
  phaseLabel,
  description,
  safeguards,
}: {
  title: string;
  phaseLabel: string;
  description: string;
  safeguards: readonly string[];
}) {
  return (
    <SectionPanel className="p-6 max-w-2xl">
      <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[var(--border-subtle)] pb-4">
        <div className="space-y-1">
          <p className="text-[12px] font-medium uppercase tracking-wider text-[var(--status-info-fg)]">
            {phaseLabel}
          </p>
          <h2 className="text-[16px] font-semibold text-[var(--text-primary)]">{title}</h2>
        </div>
        <PlannedBadge />
      </div>

      <p className="mt-4 text-[14px] leading-[1.55] text-[var(--text-secondary)]">{description}</p>

      <div className="mt-5 space-y-2">
        <p className="text-[12px] font-semibold uppercase tracking-wider text-[var(--text-secondary)]">
          Planned Reliability Boundaries
        </p>
        <ul className="space-y-2 text-[13px] text-[var(--text-secondary)]">
          {safeguards.map((item) => (
            <li key={item} className="flex items-start gap-2">
              <span
                className="mt-1.5 h-1.5 w-1.5 shrink-0 rounded-full bg-[var(--accent-primary)]"
                aria-hidden="true"
              />
              <span>{item}</span>
            </li>
          ))}
        </ul>
      </div>

      <div className="mt-6 border-t border-[var(--border-subtle)] pt-4">
        <Link
          to="/"
          className="lh-transition inline-flex h-9 items-center justify-center rounded-[6px] bg-[var(--accent-primary)] px-3.5 text-[13px] font-medium text-[var(--accent-on-primary)] hover:bg-[var(--accent-primary-hover)]"
        >
          Return to Overview
        </Link>
      </div>
    </SectionPanel>
  );
}

interface BoundaryState {
  hasError: boolean;
}

export class ApplicationErrorBoundary extends Component<{ children: ReactNode }, BoundaryState> {
  state: BoundaryState = { hasError: false };

  static getDerivedStateFromError(): BoundaryState {
    return { hasError: true };
  }

  render() {
    if (this.state.hasError) {
      return (
        <div className="flex min-h-dvh items-center justify-center bg-[var(--bg-app)] p-6 text-[var(--text-primary)]">
          <SectionPanel className="max-w-md p-6 space-y-4">
            <div className="flex items-center gap-2 text-[var(--status-error-fg)]">
              <AlertCircle className="h-5 w-5" aria-hidden="true" />
              <h1 className="text-[16px] font-semibold text-[var(--text-primary)]">
                Interface Render Error
              </h1>
            </div>
            <p className="text-[14px] leading-[1.5] text-[var(--text-secondary)]">
              A rendering error interrupted this view. Reloading restores a clean interface state
              without altering local workspace data.
            </p>
            <Button
              variant="primary"
              onClick={() => {
                window.location.reload();
              }}
            >
              Reload Application
            </Button>
          </SectionPanel>
        </div>
      );
    }
    return this.props.children;
  }
}
