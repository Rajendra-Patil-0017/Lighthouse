import { useEffect, useState } from "react";
import { AlertTriangle, CheckCircle2, Play, Search, ShieldCheck } from "lucide-react";
import { Button } from "@/components/ui/Button";
import { SectionPanel, StatusBadge } from "@/components/ui/Primitives";
import {
  useDatasetsRegistry,
  useDatasetSnapshots,
  useMaterializationSchema,
} from "@/features/datasets/useDatasets";
import {
  useAuthorizePipelineMutation,
  useExecutePipelineMutation,
  useExecuteRecoveryMutation,
  usePipelineRecoveryApproval,
  usePipelineSchemaDrift,
  useSubmitRecoveryDecisionMutation,
} from "@/features/pipelines/usePipelines";
import { LighthouseApiError } from "@/lib/api/client";
import type {
  PipelineAuthorizationResponse,
  PipelineExecutionReceipt,
  PipelineRecoveryDecisionResponse,
  PipelineVersionSummary,
} from "@/lib/api/pipelinesContracts";

function formatError(err: unknown): string {
  if (err instanceof LighthouseApiError) {
    return err.errorCode ? `${err.errorCode}: ${err.message}` : err.message;
  }
  return err instanceof Error ? err.message : "Operation failed.";
}

export function PipelineExecutionPanel({
  pipelineId,
  version,
}: {
  pipelineId: string;
  version: PipelineVersionSummary;
}) {
  const datasetsQuery = useDatasetsRegistry();
  const [selectedDatasetId, setSelectedDatasetId] = useState<string>("");
  const snapshotsQuery = useDatasetSnapshots(selectedDatasetId || null);
  const [selectedMatId, setSelectedMatId] = useState<string>("");
  const schemaQuery = useMaterializationSchema(selectedMatId || null);

  const [driftEnabled, setDriftEnabled] = useState(false);
  const driftQuery = usePipelineSchemaDrift(
    pipelineId,
    version.version_id,
    selectedMatId || null,
    driftEnabled,
  );

  // Single-use tokens live strictly in React component memory — never localStorage/URL/query cache.
  const [authConfirmChecked, setAuthConfirmChecked] = useState(false);
  const [authGrant, setAuthGrant] = useState<PipelineAuthorizationResponse | null>(null);
  const [execConfirmChecked, setExecConfirmChecked] = useState(false);

  // Drift recovery state (in-memory only for recovery_token).
  const [mapping, setMapping] = useState<Record<string, string>>({});
  const [recoveryBy, setRecoveryBy] = useState("local_operator");
  const [recoveryNote, setRecoveryNote] = useState("");
  const [recoveryDecisionConfirm, setRecoveryDecisionConfirm] = useState(false);
  const [recoveryDecision, setRecoveryDecision] =
    useState<PipelineRecoveryDecisionResponse | null>(null);
  const [lookupRecoveryId, setLookupRecoveryId] = useState("");
  const [activeLookupId, setActiveLookupId] = useState<string | null>(null);
  const [recoveryExecConfirm, setRecoveryExecConfirm] = useState(false);

  const [receipts, setReceipts] = useState<PipelineExecutionReceipt[]>([]);
  const [panelError, setPanelError] = useState<string | null>(null);

  const authorizeMut = useAuthorizePipelineMutation();
  const executeMut = useExecutePipelineMutation();
  const recoveryDecisionMut = useSubmitRecoveryDecisionMutation();
  const executeRecoveryMut = useExecuteRecoveryMutation();
  const lookupRecoveryQuery = usePipelineRecoveryApproval(
    pipelineId,
    version.version_id,
    activeLookupId,
  );

  // Clear tokens whenever target materialization or version changes.
  useEffect(() => {
    setAuthGrant(null);
    setAuthConfirmChecked(false);
    setExecConfirmChecked(false);
    setRecoveryDecision(null);
    setRecoveryDecisionConfirm(false);
    setRecoveryExecConfirm(false);
    setDriftEnabled(false);
    setPanelError(null);
    setMapping({});
  }, [pipelineId, version.version_id, selectedMatId]);

  // Seed mapping keys from actual materialization columns when drift is detected.
  useEffect(() => {
    const cols = schemaQuery.data?.data.columns ?? [];
    if (cols.length > 0 && Object.keys(mapping).length === 0) {
      const init: Record<string, string> = {};
      for (const c of cols) {
        init[c.name] = c.name;
      }
      setMapping(init);
    }
  }, [schemaQuery.data, mapping]);

  const materializations = (snapshotsQuery.data?.data.items ?? []).flatMap((snap) =>
    snap.latest_successful_materialization_id
      ? [
          {
            id: snap.latest_successful_materialization_id,
            label: `${snap.original_filename} · ${snap.latest_successful_materialization_id}`,
          },
        ]
      : [],
  );

  const handleAuthorize = () => {
    setPanelError(null);
    if (!selectedMatId || !authConfirmChecked) return;
    authorizeMut.mutate(
      {
        pipelineId,
        versionId: version.version_id,
        materializationId: selectedMatId,
        explicitConfirmation: true,
      },
      {
        onSuccess: (res) => {
          setAuthGrant(res.data);
          setExecConfirmChecked(false);
        },
        onError: (err) => {
          setAuthGrant(null);
          setPanelError(formatError(err));
        },
      },
    );
  };

  const handleExecute = () => {
    setPanelError(null);
    if (!authGrant || !execConfirmChecked) return;
    const tokenToUse = authGrant.confirmation_token;
    const matId = authGrant.materialization_id;
    executeMut.mutate(
      {
        pipelineId,
        versionId: version.version_id,
        materializationId: matId,
        confirmationToken: tokenToUse,
        explicitConfirmation: true,
      },
      {
        onSuccess: (res) => {
          setReceipts((prev) => [res.data, ...prev]);
          // Immediately clear single-use token.
          setAuthGrant(null);
          setExecConfirmChecked(false);
          setAuthConfirmChecked(false);
        },
        onError: (err) => {
          // Always clear single-use token on failure to avoid accidental replay.
          setAuthGrant(null);
          setExecConfirmChecked(false);
          setPanelError(formatError(err));
        },
      },
    );
  };

  const handleRecoveryDecision = (decision: "approve" | "reject") => {
    setPanelError(null);
    if (!selectedMatId || !recoveryDecisionConfirm) return;
    recoveryDecisionMut.mutate(
      {
        pipelineId,
        versionId: version.version_id,
        payload: {
          materialization_id: selectedMatId,
          proposed_mapping: mapping,
          decision,
          explicit_confirmation: true,
          decided_by: recoveryBy.trim() || "local_operator",
          decision_note: recoveryNote.trim(),
        },
      },
      {
        onSuccess: (res) => {
          setRecoveryDecision(res.data);
          setRecoveryDecisionConfirm(false);
          setRecoveryExecConfirm(false);
        },
        onError: (err) => {
          setPanelError(formatError(err));
        },
      },
    );
  };

  const handleExecuteRecovery = () => {
    setPanelError(null);
    if (
      !recoveryDecision ||
      !recoveryDecision.recovery_token ||
      !recoveryExecConfirm ||
      !selectedMatId
    ) {
      return;
    }
    const tokenToUse = recoveryDecision.recovery_token;
    const recId = recoveryDecision.recovery_id;
    const recMapping = recoveryDecision.proposed_mapping;
    executeRecoveryMut.mutate(
      {
        pipelineId,
        versionId: version.version_id,
        payload: {
          materialization_id: selectedMatId,
          recovery_id: recId,
          recovery_token: tokenToUse,
          proposed_mapping: recMapping,
          explicit_confirmation: true,
        },
      },
      {
        onSuccess: (res) => {
          setReceipts((prev) => [res.data, ...prev]);
          // Immediately clear single-use recovery token.
          setRecoveryDecision((prev) =>
            prev ? { ...prev, status: "consumed", recovery_token: undefined } : null,
          );
          setRecoveryExecConfirm(false);
        },
        onError: (err) => {
          setRecoveryDecision((prev) => (prev ? { ...prev, recovery_token: undefined } : null));
          setRecoveryExecConfirm(false);
          setPanelError(formatError(err));
        },
      },
    );
  };

  const drift = driftQuery.data?.data ?? null;

  return (
    <div className="space-y-4">
      <SectionPanel className="space-y-4 p-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h3 className="text-[14px] font-semibold text-[var(--text-primary)]">
              Run & Schema Drift Inspection
            </h3>
            <p className="text-[12px] text-[var(--text-secondary)]">
              Select a canonical materialization and inspect schema compatibility before authorizing
              execution.
            </p>
          </div>
          {version.approval_status !== "approved" && (
            <StatusBadge tone="warning" label="Requires approved version" />
          )}
        </div>

        <div className="grid gap-3 sm:grid-cols-2">
          <label className="block space-y-1">
            <span className="text-[12px] font-medium text-[var(--text-secondary)]">Dataset</span>
            <select
              aria-label="Select dataset"
              value={selectedDatasetId}
              onChange={(e) => {
                setSelectedDatasetId(e.target.value);
                setSelectedMatId("");
              }}
              className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2.5 py-2 text-[12px] text-[var(--text-primary)]"
            >
              <option value="">Choose dataset...</option>
              {(datasetsQuery.data?.data.items ?? []).map((ds) => (
                <option key={ds.dataset_id} value={ds.dataset_id}>
                  {ds.name} ({ds.dataset_id})
                </option>
              ))}
            </select>
          </label>
          <label className="block space-y-1">
            <span className="text-[12px] font-medium text-[var(--text-secondary)]">
              Materialization
            </span>
            <select
              aria-label="Select materialization"
              value={selectedMatId}
              onChange={(e) => {
                setSelectedMatId(e.target.value);
              }}
              disabled={!selectedDatasetId}
              className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2.5 py-2 font-mono text-[12px] text-[var(--text-primary)]"
            >
              <option value="">Choose materialization...</option>
              {materializations.map((m) => (
                <option key={m.id} value={m.id}>
                  {m.label}
                </option>
              ))}
            </select>
          </label>
        </div>

        {selectedMatId && (
          <div className="flex flex-wrap items-center gap-2">
            <Button
              variant="secondary"
              size="sm"
              type="button"
              onClick={() => {
                setPanelError(null);
                setDriftEnabled(true);
                void driftQuery.refetch();
              }}
              disabled={driftQuery.isFetching}
            >
              <Search className="h-3.5 w-3.5" />
              {driftQuery.isFetching ? "Checking..." : "Check Schema Drift"}
            </Button>
            {schemaQuery.data && (
              <span className="text-[12px] text-[var(--text-secondary)]">
                Actual columns:{" "}
                <span className="font-mono text-[var(--text-primary)]">
                  {schemaQuery.data.data.columns.map((c) => c.name).join(", ")}
                </span>
              </span>
            )}
          </div>
        )}

        {driftQuery.error && (
          <p className="rounded-[6px] border border-[var(--status-error-border)] bg-[var(--status-error-bg)] px-3 py-2 text-[12px] text-[var(--status-error-fg)]">
            {formatError(driftQuery.error)}
          </p>
        )}

        {drift && (
          <div className="space-y-3 rounded-[8px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] p-3 text-[12px]">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                {drift.status === "matched" ? (
                  <CheckCircle2 className="h-4 w-4 text-[var(--status-success-fg)]" />
                ) : (
                  <AlertTriangle className="h-4 w-4 text-[var(--status-warning-fg)]" />
                )}
                <span className="font-semibold text-[var(--text-primary)]">
                  Drift status: <span className="font-mono">{drift.status}</span>
                </span>
              </div>
              <StatusBadge
                tone={drift.status === "matched" ? "success" : "warning"}
                label={drift.auto_applied ? "Auto-applied" : "Not auto-applied"}
              />
            </div>

            {drift.missing_columns.length > 0 && (
              <p>
                Missing expected:{" "}
                <span className="font-mono">{drift.missing_columns.join(", ")}</span>
              </p>
            )}
            {drift.unexpected_columns.length > 0 && (
              <p>
                Unexpected incoming:{" "}
                <span className="font-mono">{drift.unexpected_columns.join(", ")}</span>
              </p>
            )}
            {drift.reordered_columns.length > 0 && (
              <p>
                Reordered: <span className="font-mono">{drift.reordered_columns.join(", ")}</span>
              </p>
            )}
            {drift.rename_candidate && (
              <p className="rounded-[6px] border border-[var(--status-warning-border)] bg-[var(--status-warning-bg)] px-2.5 py-1.5 text-[var(--status-warning-fg)]">
                Rename candidate (requires explicit approval, never auto-applied):{" "}
                <span className="font-mono">
                  {drift.rename_candidate.incoming_column_name} →{" "}
                  {drift.rename_candidate.expected_column_name}
                </span>
              </p>
            )}

            {/* Matched schema -> Two-step authorization & execution */}
            {drift.status === "matched" && version.approval_status === "approved" && (
              <div className="space-y-3 border-t border-[var(--border-subtle)] pt-3">
                {!authGrant ? (
                  <>
                    <label className="flex items-start gap-2 text-[var(--text-primary)]">
                      <input
                        type="checkbox"
                        checked={authConfirmChecked}
                        onChange={(e) => {
                          setAuthConfirmChecked(e.target.checked);
                        }}
                        className="mt-0.5"
                      />
                      <span>
                        Step 1: I explicitly request a single-use execution authorization token for{" "}
                        <span className="font-mono">{version.version_id}</span> on{" "}
                        <span className="font-mono">{selectedMatId}</span>.
                      </span>
                    </label>
                    <Button
                      variant="primary"
                      size="sm"
                      type="button"
                      disabled={!authConfirmChecked || authorizeMut.isPending}
                      onClick={handleAuthorize}
                    >
                      <ShieldCheck className="h-3.5 w-3.5" />
                      {authorizeMut.isPending ? "Authorizing..." : "Request Authorization"}
                    </Button>
                  </>
                ) : (
                  <div className="space-y-2 rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] p-3">
                    <p className="font-semibold text-[var(--text-primary)]">
                      Authorization issued (held in memory only)
                    </p>
                    <p className="font-mono text-[11px] text-[var(--text-secondary)]">
                      Expires: {authGrant.expires_at_utc} · Input SHA-256:{" "}
                      {authGrant.input_artifact_sha256.slice(0, 16)}…
                    </p>
                    <label className="flex items-start gap-2 text-[var(--text-primary)]">
                      <input
                        type="checkbox"
                        checked={execConfirmChecked}
                        onChange={(e) => {
                          setExecConfirmChecked(e.target.checked);
                        }}
                        className="mt-0.5"
                      />
                      <span>
                        Step 2: I explicitly confirm consuming this single-use token to execute the
                        pipeline in an isolated worker.
                      </span>
                    </label>
                    <div className="flex gap-2">
                      <Button
                        variant="primary"
                        size="sm"
                        type="button"
                        disabled={!execConfirmChecked || executeMut.isPending}
                        onClick={handleExecute}
                      >
                        <Play className="h-3.5 w-3.5" />
                        {executeMut.isPending ? "Executing..." : "Confirm & Execute"}
                      </Button>
                      <Button
                        variant="secondary"
                        size="sm"
                        type="button"
                        onClick={() => {
                          setAuthGrant(null);
                          setExecConfirmChecked(false);
                        }}
                      >
                        Cancel & Clear Token
                      </Button>
                    </div>
                  </div>
                )}
              </div>
            )}

            {/* Drifted schema -> Human-approved recovery workflow */}
            {drift.status !== "matched" && version.approval_status === "approved" && (
              <div className="space-y-3 border-t border-[var(--border-subtle)] pt-3">
                <p className="font-semibold text-[var(--text-primary)]">
                  Explicit Column Mapping (Incoming → Expected) · Never auto-applied
                </p>
                <div className="space-y-1.5">
                  {Object.entries(mapping).map(([incoming, expected]) => (
                    <div key={incoming} className="grid grid-cols-[1fr_auto_1fr] items-center gap-2">
                      <span className="rounded bg-[var(--bg-surface)] px-2 py-1 font-mono text-[11px]">
                        {incoming}
                      </span>
                      <span className="text-[var(--text-secondary)]">→</span>
                      <input
                        type="text"
                        aria-label={`Target column for ${incoming}`}
                        value={expected}
                        onChange={(e) => {
                          const v = e.target.value;
                          setMapping((prev) => ({ ...prev, [incoming]: v }));
                        }}
                        className="rounded border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2 py-1 font-mono text-[11px]"
                      />
                    </div>
                  ))}
                </div>
                <div className="grid gap-2 sm:grid-cols-2">
                  <input
                    type="text"
                    placeholder="Decided by"
                    value={recoveryBy}
                    onChange={(e) => {
                      setRecoveryBy(e.target.value);
                    }}
                    className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2.5 py-1.5 text-[12px]"
                  />
                  <input
                    type="text"
                    placeholder="Decision note"
                    value={recoveryNote}
                    onChange={(e) => {
                      setRecoveryNote(e.target.value);
                    }}
                    className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2.5 py-1.5 text-[12px]"
                  />
                </div>
                <label className="flex items-start gap-2 text-[var(--text-primary)]">
                  <input
                    type="checkbox"
                    checked={recoveryDecisionConfirm}
                    onChange={(e) => {
                      setRecoveryDecisionConfirm(e.target.checked);
                    }}
                    className="mt-0.5"
                  />
                  <span>
                    I explicitly confirm this human recovery decision for the mapping shown above.
                  </span>
                </label>
                <div className="flex flex-wrap gap-2">
                  <Button
                    variant="primary"
                    size="sm"
                    type="button"
                    disabled={!recoveryDecisionConfirm || recoveryDecisionMut.isPending}
                    onClick={() => {
                      handleRecoveryDecision("approve");
                    }}
                  >
                    Approve Recovery Mapping
                  </Button>
                  <Button
                    variant="secondary"
                    className="border-[var(--status-error-border)] text-[var(--status-error-fg)]"
                    size="sm"
                    type="button"
                    disabled={!recoveryDecisionConfirm || recoveryDecisionMut.isPending}
                    onClick={() => {
                      handleRecoveryDecision("reject");
                    }}
                  >
                    Reject Drift
                  </Button>
                </div>

                {recoveryDecision && (
                  <div className="space-y-2 rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] p-3">
                    <div className="flex items-center justify-between gap-2">
                      <span className="font-mono text-[11px] font-semibold">
                        {recoveryDecision.recovery_id}
                      </span>
                      <StatusBadge
                        tone={
                          recoveryDecision.status === "approved"
                            ? "success"
                            : recoveryDecision.status === "consumed"
                              ? "muted"
                              : "warning"
                        }
                        label={recoveryDecision.status}
                      />
                    </div>
                    <p className="text-[11px] text-[var(--text-secondary)]">
                      Expires: {recoveryDecision.expires_at_utc}
                    </p>
                    {recoveryDecision.status === "approved" && recoveryDecision.recovery_token && (
                      <>
                        <label className="flex items-start gap-2 text-[var(--text-primary)]">
                          <input
                            type="checkbox"
                            checked={recoveryExecConfirm}
                            onChange={(e) => {
                              setRecoveryExecConfirm(e.target.checked);
                            }}
                            className="mt-0.5"
                          />
                          <span>
                            I separately confirm executing with this single-use recovery token
                            (token is cleared immediately after use).
                          </span>
                        </label>
                        <div className="flex gap-2">
                          <Button
                            variant="primary"
                            size="sm"
                            type="button"
                            disabled={!recoveryExecConfirm || executeRecoveryMut.isPending}
                            onClick={handleExecuteRecovery}
                          >
                            {executeRecoveryMut.isPending
                              ? "Executing Recovery..."
                              : "Execute Approved Recovery"}
                          </Button>
                          <Button
                            variant="secondary"
                            size="sm"
                            type="button"
                            onClick={() => {
                              setRecoveryDecision((prev) =>
                                prev ? { ...prev, recovery_token: undefined } : null,
                              );
                              setRecoveryExecConfirm(false);
                            }}
                          >
                            Clear Token
                          </Button>
                        </div>
                      </>
                    )}
                  </div>
                )}
              </div>
            )}
          </div>
        )}

        {panelError && (
          <p className="rounded-[6px] border border-[var(--status-error-border)] bg-[var(--status-error-bg)] px-3 py-2 text-[12px] text-[var(--status-error-fg)]">
            {panelError}
          </p>
        )}
      </SectionPanel>

      {/* Persisted Recovery Lookup */}
      <SectionPanel className="space-y-2 p-4">
        <h4 className="text-[13px] font-semibold text-[var(--text-primary)]">
          Inspect Persisted Recovery Approval
        </h4>
        <div className="flex gap-2">
          <input
            type="text"
            placeholder="Recovery ID (e.g. prec_...)"
            value={lookupRecoveryId}
            onChange={(e) => {
              setLookupRecoveryId(e.target.value);
            }}
            className="flex-1 rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2.5 py-1.5 font-mono text-[12px]"
          />
          <Button
            variant="secondary"
            size="sm"
            type="button"
            onClick={() => {
              setActiveLookupId(lookupRecoveryId.trim() || null);
            }}
          >
            Lookup
          </Button>
        </div>
        {lookupRecoveryQuery.data && (
          <div className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] p-2.5 font-mono text-[11px] text-[var(--text-primary)]">
            Status: {lookupRecoveryQuery.data.data.status} · Decided by:{" "}
            {lookupRecoveryQuery.data.data.decided_by} · Mapping:{" "}
            {JSON.stringify(lookupRecoveryQuery.data.data.proposed_mapping)}
          </div>
        )}
        {lookupRecoveryQuery.error && (
          <p className="text-[12px] text-[var(--status-error-fg)]">
            {formatError(lookupRecoveryQuery.error)}
          </p>
        )}
      </SectionPanel>

      {/* Honest Session-Only Execution Receipts */}
      <SectionPanel className="space-y-2 p-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <h4 className="text-[13px] font-semibold text-[var(--text-primary)]">
            Session Execution Receipts ({receipts.length})
          </h4>
          <span className="text-[11px] text-[var(--text-secondary)]">
            Current session only · Backend has no execution-history or quarantine browsing API
          </span>
        </div>
        {receipts.length === 0 ? (
          <p className="text-[12px] text-[var(--text-secondary)]">
            No executions run in this browser session yet.
          </p>
        ) : (
          <div className="space-y-2">
            {receipts.map((r) => (
              <div
                key={r.execution_id}
                className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] p-3 text-[12px]"
              >
                <div className="flex items-center justify-between gap-2">
                  <span className="font-mono font-semibold text-[var(--text-primary)]">
                    {r.execution_id}
                  </span>
                  <StatusBadge
                    tone={r.integrity_verified ? "success" : "warning"}
                    label={r.integrity_verified ? "Verified" : "Unverified"}
                  />
                </div>
                <p className="mt-1 break-all font-mono text-[11px] text-[var(--text-secondary)]">
                  Output: {r.output_artifact_id} · SHA-256: {r.output_sha256_hex}
                </p>
                {r.quality_contract_result && (
                  <p className="mt-1 text-[11px] text-[var(--text-secondary)]">
                    Quality contract: publishable=
                    {String(r.quality_contract_result.publishable)} · affected=
                    {r.quality_contract_result.affected_source_records}/
                    {r.quality_contract_result.total_source_records}
                  </p>
                )}
              </div>
            ))}
          </div>
        )}
      </SectionPanel>
    </div>
  );
}
