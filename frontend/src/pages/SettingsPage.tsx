import { ThemeSelector } from "@/components/layout/ThemeSelector";
import { FoundationStatusBanner } from "@/components/states/StatePrimitives";
import { SectionPanel } from "@/components/ui/Primitives";
import {
  ApplicationMetadataPanel,
  FoundationReadinessPanel,
} from "@/features/system-status/ReadinessPanels";
import { useFoundationStatus } from "@/features/system-status/useFoundationStatus";

export function SettingsPage() {
  const status = useFoundationStatus();

  return (
    <div className="max-w-[960px] space-y-5">
      <div className="space-y-1">
        <h1 className="text-[20px] font-semibold tracking-[-0.015em] text-[var(--text-primary)]">
          System & Settings
        </h1>
        <p className="text-[14px] text-[var(--text-secondary)]">
          Manage interface appearance and verify local backend foundation status.
        </p>
      </div>

      {status.overallState !== "ready" && (
        <FoundationStatusBanner
          status={status}
          onRetry={() => {
            void status.refreshAll();
          }}
        />
      )}

      <SectionPanel className="p-5 space-y-4">
        <div className="space-y-1">
          <h2 className="text-[15px] font-semibold text-[var(--text-primary)]">Appearance</h2>
          <p className="text-[13px] text-[var(--text-secondary)]">
            Choose how Lighthouse renders locally. Your selection synchronizes with the sidebar
            quick switch and is stored only in this browser.
          </p>
        </div>
        <ThemeSelector variant="detailed" />
      </SectionPanel>

      <ApplicationMetadataPanel
        status={status}
        showSettingsLink={false}
        panelTitle="System Information"
      />

      <FoundationReadinessPanel
        status={status}
        showRefreshButton
        showTechnicalDiagnostics
        onRefresh={() => {
          void status.refreshAll();
        }}
      />
    </div>
  );
}
