import { Link } from "react-router";
import { FoundationStatusBanner } from "@/components/states/StatePrimitives";
import { PlannedBadge } from "@/components/ui/Primitives";
import {
  ApplicationMetadataPanel,
  FoundationReadinessPanel,
} from "@/features/system-status/ReadinessPanels";
import { useFoundationStatus } from "@/features/system-status/useFoundationStatus";

const WORKSPACE_CAPABILITIES = [
  {
    to: "/datasets",
    title: "Datasets & Snapshots",
    description:
      "Import CSV and Excel files locally while preserving immutable original snapshots, column profiling, and explainable quality summaries.",
    planned: false,
  },
  {
    to: "/pipelines",
    title: "Deterministic Linear Pipelines",
    description:
      "Compose ordered cleaning steps, set explicit quality contract rules, and approve specific pipeline versions before execution.",
    planned: false,
  },
  {
    to: "/executions",
    title: "Executions & Safe Recovery",
    description:
      "Persisted cross-session execution history and quarantine browsing are not yet implemented. Immediate receipts are shown inside Pipelines.",
    planned: true,
  },
] as const;

export function OverviewPage() {
  const status = useFoundationStatus();

  return (
    <div className="space-y-5">
      <div className="space-y-1">
        <h1 className="text-[20px] font-semibold tracking-[-0.015em] text-[var(--text-primary)]">
          Workspace Overview
        </h1>
        <p className="text-[14px] text-[var(--text-secondary)]">
          Navigate data with confidence — when incoming data changes, reusable workflows should
          never fail silently.
        </p>
      </div>

      <FoundationStatusBanner
        status={status}
        onRetry={() => {
          void status.refreshAll();
        }}
      />

      <div className="grid grid-cols-1 gap-4 lg:grid-cols-12 lg:items-stretch">
        <div className="lg:col-span-7">
          <FoundationReadinessPanel status={status} />
        </div>
        <div className="lg:col-span-5">
          <ApplicationMetadataPanel status={status} showSettingsLink />
        </div>
      </div>

      <section
        aria-labelledby="workspace-capabilities-heading"
        className="rounded-[8px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] p-5"
      >
        <div className="flex flex-wrap items-center justify-between gap-2 pb-3 border-b border-[var(--border-subtle)]">
          <h2
            id="workspace-capabilities-heading"
            className="text-[14px] font-semibold text-[var(--text-primary)]"
          >
            Workspace Capabilities
          </h2>
          <span className="text-[12px] text-[var(--text-secondary)]">
            Provisional · Execution History Planned
          </span>
        </div>

        <div className="mt-4 grid grid-cols-1 gap-5 md:grid-cols-3">
          {WORKSPACE_CAPABILITIES.map(({ to, title, description, planned }) => (
            <div key={to} className="space-y-1.5">
              <div className="flex items-center justify-between gap-2">
                <Link
                  to={to}
                  className="text-[13px] font-semibold text-[var(--text-primary)] hover:text-[var(--accent-primary)] hover:underline"
                >
                  {title}
                </Link>
                {planned && <PlannedBadge />}
              </div>
              <p className="text-[13px] leading-[1.45] text-[var(--text-secondary)]">
                {description}
              </p>
            </div>
          ))}
        </div>
      </section>
    </div>
  );
}
