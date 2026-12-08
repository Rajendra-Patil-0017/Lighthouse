import { PlannedModuleCard } from "@/components/states/StatePrimitives";

export type PlannedModuleKey = "datasets" | "pipelines" | "executions";

const MODULE_SPECS: Record<
  PlannedModuleKey,
  {
    title: string;
    phaseLabel: string;
    description: string;
    safeguards: readonly string[];
  }
> = {
  datasets: {
    title: "Datasets & Snapshots",
    phaseLabel: "Planned · Phase 2–3",
    description:
      "Dataset ingestion, immutable source snapshots, profiling, and export workflows have not been built yet. Backend metadata tables and artifact containment utilities are prepared in Part 1.3 ahead of ingestion connectors.",
    safeguards: [
      "CSV and Excel ingestion preserving leading-zero identifiers and exact decimals",
      "Immutable, explicitly deletable original snapshots tracked by SHA-256 checksums",
      "Dataset profiling, plain-language quality checks, and quarantine review",
      "Safe CSV and Excel export without hidden formula execution",
    ],
  },
  pipelines: {
    title: "Linear Pipelines & Quality Contracts",
    phaseLabel: "Planned · Phase 4–5",
    description:
      "Reusable deterministic linear pipelines and explicit quality contracts are not implemented yet. Lighthouse MVP uses ordered sequential steps rather than a visual DAG node graph.",
    safeguards: [
      "Six deterministic data transformation operations configured sequentially",
      "Version-specific pipeline approval before manual execution",
      "Critical, standard, and warning quality contract severities",
      "Exact financial decimal arithmetic without silent float coercion",
    ],
  },
  executions: {
    title: "Executions & Safe Recovery",
    phaseLabel: "Planned · Phase 4–5",
    description:
      "Manual execution orchestration, quarantine accounting, schema-drift recovery approvals, and crash-safe output publication are not implemented yet.",
    safeguards: [
      "Conservative column rename detection requiring explicit one-time human approval",
      "Full record accounting separating retained, removed, and quarantined rows",
      "Execution history ledger tracking pipeline version, snapshot, and outcome",
      "Crash-safe publication preserving prior verified outputs on failure or rejection",
    ],
  },
};

export function PlannedModulePage({ moduleKey }: { moduleKey: PlannedModuleKey }) {
  const spec = MODULE_SPECS[moduleKey];

  return (
    <div className="space-y-5">
      <div className="space-y-1">
        <h1 className="text-[20px] font-semibold tracking-[-0.015em] text-[var(--text-primary)]">
          {spec.title}
        </h1>
        <p className="text-[14px] text-[var(--text-secondary)]">
          Approved MVP capability scheduled for an upcoming development phase.
        </p>
      </div>

      <PlannedModuleCard
        title={spec.title}
        phaseLabel={spec.phaseLabel}
        description={spec.description}
        safeguards={spec.safeguards}
      />
    </div>
  );
}
