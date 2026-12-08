import { useState } from "react";
import { ArrowRight, ChevronDown, ChevronRight, RefreshCw } from "lucide-react";
import { Link } from "react-router";
import type { FoundationStatusModel } from "@/features/system-status/statusModel";
import { Button } from "@/components/ui/Button";
import { SectionPanel, Skeleton, StatusBadge } from "@/components/ui/Primitives";
import { cn } from "@/lib/utils";

function formatTimestamp(ms: number | null): string {
  if (!ms) {
    return "Not yet verified";
  }
  return new Date(ms).toLocaleTimeString([], {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

export function FoundationReadinessPanel({
  status,
  onRefresh,
  showRefreshButton = false,
  showTechnicalDiagnostics = false,
}: {
  status: FoundationStatusModel;
  onRefresh?: () => void;
  showRefreshButton?: boolean;
  showTechnicalDiagnostics?: boolean;
}) {
  const [diagExpanded, setDiagExpanded] = useState(false);

  return (
    <SectionPanel className="p-5 h-full">
      <div className="flex flex-wrap items-center justify-between gap-2 pb-4 border-b border-[var(--border-subtle)]">
        <div>
          <h2 className="text-[15px] font-semibold text-[var(--text-primary)]">
            Foundation Readiness
          </h2>
          <p className="text-[13px] text-[var(--text-secondary)]">
            Local API liveness and persistence checks
          </p>
        </div>
        <div className="flex items-center gap-2">
          <StatusBadge
            tone={status.readinessSummaryTone}
            label={status.readinessSummaryLabel}
          />
          {showRefreshButton && onRefresh && (
            <Button
              variant="primary"
              size="sm"
              onClick={onRefresh}
              disabled={status.isRefreshing}
            >
              <RefreshCw
                className={cn("h-3.5 w-3.5", status.isRefreshing && "animate-spin")}
                aria-hidden="true"
              />
              <span>{status.isRefreshing ? "Checking..." : "Refresh Checks"}</span>
            </Button>
          )}
        </div>
      </div>

      <div className="divide-y divide-[var(--border-subtle)]">
        {status.checks.map((item) => (
          <div
            key={item.key}
            className="flex min-h-[44px] items-center justify-between gap-3 py-2.5"
          >
            <div className="min-w-0">
              <p className="text-[14px] font-medium text-[var(--text-primary)]">{item.label}</p>
              <p className="text-[12px] text-[var(--text-secondary)]">{item.description}</p>
            </div>
            {item.tone === "loading" ? (
              <Skeleton className="h-5 w-20 shrink-0" />
            ) : (
              <StatusBadge tone={item.tone} label={item.statusLabel} />
            )}
          </div>
        ))}
      </div>

      {showTechnicalDiagnostics && (
        <div className="mt-3 border-t border-[var(--border-subtle)] pt-3">
          <button
            type="button"
            aria-expanded={diagExpanded}
            onClick={() => {
              setDiagExpanded((prev) => !prev);
            }}
            className="lh-transition inline-flex items-center gap-1.5 text-[13px] font-medium text-[var(--text-secondary)] hover:text-[var(--text-primary)] cursor-pointer"
          >
            {diagExpanded ? (
              <ChevronDown className="h-4 w-4" aria-hidden="true" />
            ) : (
              <ChevronRight className="h-4 w-4" aria-hidden="true" />
            )}
            <span>Technical diagnostics</span>
          </button>

          {diagExpanded && (
            <dl className="mt-3 divide-y divide-[var(--border-subtle)] rounded-[6px] bg-[var(--bg-surface-subtle)] px-3 py-1 text-[13px]">
              <div className="flex items-center justify-between gap-3 py-2">
                <dt className="text-[var(--text-secondary)]">API Endpoint Group</dt>
                <dd className="font-mono-tabular text-[var(--text-primary)]">/api/v1</dd>
              </div>
              <div className="flex items-center justify-between gap-3 py-2">
                <dt className="text-[var(--text-secondary)]">Latest Check Time</dt>
                <dd className="font-mono-tabular text-[var(--text-primary)]">
                  {formatTimestamp(status.lastVerifiedAt)}
                </dd>
              </div>
              <div className="flex items-center justify-between gap-3 py-2">
                <dt className="text-[var(--text-secondary)]">Endpoint Timing</dt>
                <dd className="text-[var(--text-primary)]">
                  {status.hasDivergentTimestamps
                    ? "Independent check windows"
                    : "Aligned check window"}
                </dd>
              </div>
              <div className="flex items-center justify-between gap-3 py-2">
                <dt className="text-[var(--text-secondary)]">Verification State</dt>
                <dd className="text-[var(--text-primary)]">
                  {status.isStale
                    ? "Historical (refresh failed)"
                    : status.overallState === "ready"
                      ? "Verified"
                      : status.overallState.replace("_", " ")}
                </dd>
              </div>
              <div className="flex items-center justify-between gap-3 py-2">
                <dt className="text-[var(--text-secondary)]">Latest Request ID</dt>
                <dd className="font-mono-tabular text-[var(--text-primary)]">
                  {status.safeRequestId ?? "Unavailable"}
                </dd>
              </div>
            </dl>
          )}
        </div>
      )}
    </SectionPanel>
  );
}

export function ApplicationMetadataPanel({
  status,
  showSettingsLink = true,
  panelTitle = "Application Details",
}: {
  status: FoundationStatusModel;
  showSettingsLink?: boolean;
  panelTitle?: string;
}) {
  const [diagExpanded, setDiagExpanded] = useState(false);
  const info = status.systemInfo;

  const rows: ReadonlyArray<{ label: string; value: string | null; mono?: boolean }> = [
    { label: "Application", value: info?.name ?? null },
    { label: "Version", value: info?.version ?? null, mono: true },
    { label: "API Version", value: info?.api_version ?? null, mono: true },
    {
      label: "Deployment Mode",
      value: info
        ? info.deployment_mode === "local"
          ? "Local Single-User"
          : "Test Environment"
        : null,
    },
    {
      label: "Current Stage",
      value: info ? "Foundation" : null,
    },
  ];

  return (
    <SectionPanel className="p-5 h-full flex flex-col justify-between">
      <div>
        <div className="flex items-center justify-between gap-2 pb-4 border-b border-[var(--border-subtle)]">
          <h2 className="text-[15px] font-semibold text-[var(--text-primary)]">{panelTitle}</h2>
          {status.systemInfoHistorical && (
            <StatusBadge tone="muted" label="Historical" showDot={false} />
          )}
        </div>

        <dl className="divide-y divide-[var(--border-subtle)]">
          {rows.map(({ label, value, mono }) => (
            <div key={label} className="flex min-h-[40px] items-center justify-between gap-3 py-2">
              <dt className="text-[13px] text-[var(--text-secondary)]">{label}</dt>
              {status.isInitialLoading ? (
                <Skeleton className="h-4 w-24" />
              ) : (
                <dd
                  className={cn(
                    "text-[13px] font-medium",
                    value ? "text-[var(--text-primary)]" : "text-[var(--text-secondary)]",
                    mono && "font-mono-tabular",
                  )}
                >
                  {value ?? "Unavailable"}
                </dd>
              )}
            </div>
          ))}
        </dl>

        {status.systemInfoUnavailableReason && (
          <p className="mt-2 text-[12px] text-[var(--status-error-fg)]">
            {status.systemInfoUnavailableReason}
          </p>
        )}

        <div className="mt-2 border-t border-[var(--border-subtle)] pt-3">
          <button
            type="button"
            aria-expanded={diagExpanded}
            onClick={() => {
              setDiagExpanded((prev) => !prev);
            }}
            className="lh-transition inline-flex items-center gap-1.5 text-[13px] font-medium text-[var(--text-secondary)] hover:text-[var(--text-primary)] cursor-pointer"
          >
            {diagExpanded ? (
              <ChevronDown className="h-4 w-4" aria-hidden="true" />
            ) : (
              <ChevronRight className="h-4 w-4" aria-hidden="true" />
            )}
            <span>Technical details</span>
          </button>

          {diagExpanded && (
            <dl className="mt-2.5 space-y-1.5 rounded-[6px] bg-[var(--bg-surface-subtle)] p-3 text-[12px]">
              <div className="flex items-center justify-between gap-2">
                <dt className="text-[var(--text-secondary)]">Last Checked</dt>
                <dd className="font-mono-tabular text-[var(--text-primary)]">
                  {formatTimestamp(status.lastVerifiedAt)}
                </dd>
              </div>
              <div className="flex items-center justify-between gap-2">
                <dt className="text-[var(--text-secondary)]">Request ID</dt>
                <dd className="font-mono-tabular text-[var(--text-primary)]">
                  {status.safeRequestId ?? "Unavailable"}
                </dd>
              </div>
            </dl>
          )}
        </div>
      </div>

      {showSettingsLink && (
        <div className="mt-4 pt-3 border-t border-[var(--border-subtle)]">
          <Link
            to="/settings"
            className="lh-transition inline-flex items-center gap-1.5 text-[13px] font-medium text-[var(--accent-primary)] hover:underline"
          >
            <span>Open System & Settings</span>
            <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
          </Link>
        </div>
      )}
    </SectionPanel>
  );
}
