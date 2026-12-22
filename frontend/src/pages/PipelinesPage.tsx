import { useState } from "react";
import { GitBranch, Plus } from "lucide-react";
import { InlineAlert } from "@/components/states/StatePrimitives";
import { Button } from "@/components/ui/Button";
import { SectionPanel, Skeleton, StatusBadge } from "@/components/ui/Primitives";
import {
  CreatePipelineDialog,
  CreateVersionDialog,
  GovernanceDecisionDialog,
} from "@/features/pipelines/PipelineDialogs";
import { PipelineExecutionPanel } from "@/features/pipelines/PipelineExecutionPanel";
import {
  usePipelineDetail,
  usePipelinesList,
  usePipelineVersionDetail,
} from "@/features/pipelines/usePipelines";
import { LighthouseApiError } from "@/lib/api/client";
import type { PipelineApprovalStatus } from "@/lib/api/pipelinesContracts";

function approvalTone(status: PipelineApprovalStatus) {
  if (status === "approved") return "success";
  if (status === "rejected") return "error";
  if (status === "retired") return "muted";
  return "warning";
}

function errorMessage(err: unknown): string {
  if (err instanceof LighthouseApiError) return err.message;
  return err instanceof Error ? err.message : "Failed to load pipelines.";
}

export function PipelinesPage() {
  const listQuery = usePipelinesList();
  const [selectedPipelineId, setSelectedPipelineId] = useState<string | null>(null);
  const [selectedVersionId, setSelectedVersionId] = useState<string | null>(null);
  const [showCreatePipeline, setShowCreatePipeline] = useState(false);
  const [showCreateVersion, setShowCreateVersion] = useState(false);
  const [governanceTarget, setGovernanceTarget] = useState<
    "approved" | "rejected" | "retired" | null
  >(null);

  const detailQuery = usePipelineDetail(selectedPipelineId);
  const versionQuery = usePipelineVersionDetail(selectedPipelineId, selectedVersionId);

  const pipelines = listQuery.data?.data.items ?? [];
  const selectedPipeline = detailQuery.data?.data ?? null;
  const versions = selectedPipeline?.versions ?? [];
  const activeVersion =
    versionQuery.data?.data.version ??
    versions.find((v) => v.version_id === selectedVersionId) ??
    null;

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-[20px] font-semibold tracking-[-0.02em] text-[var(--text-primary)]">
            Pipelines & Recovery
          </h1>
          <p className="text-[13px] text-[var(--text-secondary)]">
            Provisional workspace · Immutable versions, explicit governance, drift detection, and
            human-approved recovery.
          </p>
        </div>
        <Button
          variant="primary"
          size="sm"
          type="button"
          onClick={() => {
            setShowCreatePipeline(true);
          }}
        >
          <Plus className="h-4 w-4" /> New Pipeline
        </Button>
      </div>

      <div className="grid gap-4 lg:grid-cols-[280px_1fr]">
        {/* Pipeline Registry */}
        <SectionPanel className="space-y-2 p-3">
          <p className="px-1 text-[12px] font-semibold text-[var(--text-secondary)]">
            Pipeline Registry ({pipelines.length})
          </p>
          {listQuery.isLoading && <Skeleton className="h-20 w-full" />}
          {listQuery.error && (
            <InlineAlert tone="error" title="Could not load pipelines">
              {errorMessage(listQuery.error)}
            </InlineAlert>
          )}
          {!listQuery.isLoading && !listQuery.error && pipelines.length === 0 && (
            <div className="space-y-1 p-3 text-center text-[12px] text-[var(--text-secondary)]">
              <GitBranch className="mx-auto h-5 w-5 opacity-60" aria-hidden="true" />
              <p className="font-medium text-[var(--text-primary)]">No pipelines yet</p>
              <p>Create your first reusable pipeline container.</p>
            </div>
          )}
          <div className="space-y-1">
            {pipelines.map((p) => {
              const selected = p.pipeline_id === selectedPipelineId;
              return (
                <button
                  key={p.pipeline_id}
                  type="button"
                  onClick={() => {
                    setSelectedPipelineId(p.pipeline_id);
                    setSelectedVersionId(null);
                  }}
                  className={`w-full rounded-[6px] border px-3 py-2 text-left transition ${
                    selected
                      ? "border-[var(--accent-primary)] bg-[var(--state-selected)]"
                      : "border-transparent hover:bg-[var(--bg-hover)]"
                  }`}
                >
                  <p className="truncate text-[13px] font-medium text-[var(--text-primary)]">
                    {p.name}
                  </p>
                  <p className="truncate font-mono text-[11px] text-[var(--text-secondary)]">
                    {p.pipeline_id}
                  </p>
                </button>
              );
            })}
          </div>
        </SectionPanel>

        {/* Main Workspace */}
        <div className="space-y-4">
          {!selectedPipelineId && (
            <SectionPanel className="p-8 text-center">
              <GitBranch
                className="mx-auto h-6 w-6 text-[var(--text-secondary)] opacity-60"
                aria-hidden="true"
              />
              <p className="mt-2 text-[14px] font-medium text-[var(--text-primary)]">
                Select a pipeline
              </p>
              <p className="mt-1 text-[12px] text-[var(--text-secondary)]">
                Choose a pipeline from the registry or create a new one to manage immutable versions
                and runs.
              </p>
            </SectionPanel>
          )}

          {selectedPipelineId && detailQuery.isLoading && (
            <SectionPanel className="p-6">
              <Skeleton className="h-24 w-full" />
            </SectionPanel>
          )}

          {selectedPipelineId && detailQuery.error && (
            <SectionPanel className="p-6">
              <InlineAlert tone="error" title="Failed to load pipeline">
                {errorMessage(detailQuery.error)}
              </InlineAlert>
            </SectionPanel>
          )}

          {selectedPipeline && (
            <>
              <SectionPanel className="space-y-3 p-4">
                <div className="flex flex-wrap items-start justify-between gap-2">
                  <div>
                    <h2 className="text-[16px] font-semibold text-[var(--text-primary)]">
                      {selectedPipeline.name}
                    </h2>
                    <p className="font-mono text-[11px] text-[var(--text-secondary)]">
                      {selectedPipeline.pipeline_id} · {selectedPipeline.total_versions} version(s)
                    </p>
                    {selectedPipeline.description && (
                      <p className="mt-1 text-[12px] text-[var(--text-secondary)]">
                        {selectedPipeline.description}
                      </p>
                    )}
                  </div>
                  <Button
                    variant="secondary"
                    size="sm"
                    type="button"
                    onClick={() => {
                      setShowCreateVersion(true);
                    }}
                  >
                    <Plus className="h-3.5 w-3.5" /> New Draft Version
                  </Button>
                </div>

                {versions.length === 0 ? (
                  <p className="text-[12px] text-[var(--text-secondary)]">
                    No immutable versions created yet.
                  </p>
                ) : (
                  <div className="flex flex-wrap gap-2">
                    {versions.map((v) => {
                      const active = v.version_id === selectedVersionId;
                      return (
                        <button
                          key={v.version_id}
                          type="button"
                          onClick={() => {
                            setSelectedVersionId(v.version_id);
                          }}
                          className={`flex items-center gap-2 rounded-[6px] border px-3 py-1.5 text-[12px] ${
                            active
                              ? "border-[var(--accent-primary)] bg-[var(--state-selected)]"
                              : "border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] hover:bg-[var(--bg-hover)]"
                          }`}
                        >
                          <span className="font-mono font-medium">
                            v{v.version_number} ({v.version_id})
                          </span>
                          <StatusBadge tone={approvalTone(v.approval_status)} label={v.approval_status} />
                        </button>
                      );
                    })}
                  </div>
                )}
              </SectionPanel>

              {activeVersion && (
                <>
                  <SectionPanel className="space-y-3 p-4">
                    <div className="flex flex-wrap items-start justify-between gap-2">
                      <div>
                        <div className="flex items-center gap-2">
                          <h3 className="text-[14px] font-semibold text-[var(--text-primary)]">
                            Version v{activeVersion.version_number} ·{" "}
                            <span className="font-mono">{activeVersion.version_id}</span>
                          </h3>
                          <StatusBadge
                            tone={approvalTone(activeVersion.approval_status)}
                            label={activeVersion.approval_status}
                          />
                        </div>
                        <p className="mt-1 break-all font-mono text-[11px] text-[var(--text-secondary)]">
                          Definition fingerprint: {activeVersion.definition_fingerprint}
                        </p>
                        <p className="font-mono text-[11px] text-[var(--text-secondary)]">
                          Steps: {activeVersion.step_count} · Input schema:{" "}
                          {activeVersion.expected_input_schema_fingerprint.slice(0, 16)}…
                        </p>
                      </div>
                      <div className="flex flex-wrap gap-2">
                        {activeVersion.approval_status === "draft" && (
                          <>
                            <Button
                              variant="primary"
                              size="sm"
                              type="button"
                              onClick={() => {
                                setGovernanceTarget("approved");
                              }}
                            >
                              Approve
                            </Button>
                            <Button
                              variant="secondary"
                              className="border-[var(--status-error-border)] text-[var(--status-error-fg)]"
                              size="sm"
                              type="button"
                              onClick={() => {
                                setGovernanceTarget("rejected");
                              }}
                            >
                              Reject
                            </Button>
                          </>
                        )}
                        {activeVersion.approval_status === "approved" && (
                          <Button
                            variant="secondary"
                            size="sm"
                            type="button"
                            onClick={() => {
                              setGovernanceTarget("retired");
                            }}
                          >
                            Retire
                          </Button>
                        )}
                      </div>
                    </div>

                    {versionQuery.data?.data.quality_contract && (
                      <div className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] p-2.5 text-[11px]">
                        <p className="font-semibold text-[var(--text-primary)]">
                          Quality Contract:{" "}
                          <span className="font-mono">
                            {versionQuery.data.data.quality_contract.schema_version}
                          </span>
                        </p>
                        <p className="text-[var(--text-secondary)]">
                          Rules: {versionQuery.data.data.quality_contract.rules.length} · Tolerance:{" "}
                          {versionQuery.data.data.quality_contract.standard_tolerance_percent}%
                          {versionQuery.data.data.quality_contract.duplicate_handling
                            ? ` · Duplicate keys: ${versionQuery.data.data.quality_contract.duplicate_handling.key_columns.join(", ")}`
                            : ""}
                        </p>
                      </div>
                    )}

                    {(versionQuery.data?.data.approval_history.length ?? 0) > 0 && (
                      <div className="space-y-1">
                        <p className="text-[12px] font-medium text-[var(--text-secondary)]">
                          Approval History
                        </p>
                        <ul className="space-y-1 text-[11px] text-[var(--text-secondary)]">
                          {versionQuery.data?.data.approval_history.map((d) => (
                            <li
                              key={d.decision_id}
                              className="rounded border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2.5 py-1.5"
                            >
                              <span className="font-mono text-[var(--text-primary)]">
                                {d.previous_status} → {d.new_status}
                              </span>{" "}
                              by {d.decided_by} ({d.reason_code}) · {d.decided_at_utc}
                            </li>
                          ))}
                        </ul>
                      </div>
                    )}
                  </SectionPanel>

                  <PipelineExecutionPanel
                    pipelineId={selectedPipeline.pipeline_id}
                    version={activeVersion}
                  />
                </>
              )}
            </>
          )}
        </div>
      </div>

      {showCreatePipeline && (
        <CreatePipelineDialog
          onClose={() => {
            setShowCreatePipeline(false);
          }}
          onCreated={(id) => {
            setSelectedPipelineId(id);
            setSelectedVersionId(null);
          }}
        />
      )}
      {showCreateVersion && selectedPipelineId && (
        <CreateVersionDialog
          pipelineId={selectedPipelineId}
          onClose={() => {
            setShowCreateVersion(false);
          }}
          onCreated={(vid) => {
            setSelectedVersionId(vid);
          }}
        />
      )}
      {governanceTarget && selectedPipelineId && activeVersion && (
        <GovernanceDecisionDialog
          pipelineId={selectedPipelineId}
          version={activeVersion}
          targetStatus={governanceTarget}
          onClose={() => {
            setGovernanceTarget(null);
          }}
        />
      )}
    </div>
  );
}
