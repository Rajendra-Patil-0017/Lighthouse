import { Link } from "react-router";
import { SectionPanel } from "@/components/ui/Primitives";

export function NotFoundPage() {
  return (
    <div className="space-y-5">
      <div className="space-y-1">
        <h1 className="text-[20px] font-semibold tracking-[-0.015em] text-[var(--text-primary)]">
          Page Not Found
        </h1>
        <p className="text-[14px] text-[var(--text-secondary)]">
          The requested workspace route does not exist in Lighthouse.
        </p>
      </div>

      <SectionPanel className="max-w-lg p-6 space-y-4">
        <p className="text-[14px] leading-[1.5] text-[var(--text-secondary)]">
          Use the navigation sidebar or return to Overview to inspect backend readiness and planned
          MVP modules.
        </p>
        <div className="flex flex-wrap gap-2">
          <Link
            to="/"
            className="lh-transition inline-flex h-9 items-center justify-center rounded-[6px] bg-[var(--accent-primary)] px-3.5 text-[13px] font-medium text-[var(--accent-on-primary)] hover:bg-[var(--accent-primary-hover)]"
          >
            Return to Overview
          </Link>
          <Link
            to="/settings"
            className="lh-transition inline-flex h-9 items-center justify-center rounded-[6px] border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3.5 text-[13px] font-medium text-[var(--text-primary)] hover:bg-[var(--bg-hover)]"
          >
            System & Settings
          </Link>
        </div>
      </SectionPanel>
    </div>
  );
}
