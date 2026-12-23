import { type SyntheticEvent, useState } from "react";
import { Plus, Trash2, X } from "lucide-react";
import { Button } from "@/components/ui/Button";
import {
  useCreatePipelineMutation,
  useCreatePipelineVersionMutation,
  usePipelineApprovalMutation,
} from "@/features/pipelines/usePipelines";
import type {
  PipelineStepPayload,
  PipelineVersionSummary,
  QualityContractPayload,
  QualityContractRule,
  QualityContractSeverity,
  TransformationSchemaColumnPayload,
} from "@/lib/api/pipelinesContracts";
import {
  buildStepPayload,
  defaultDraftStep,
  type DraftStep,
  type SupportedStepOperation,
} from "@/features/pipelines/stepPayload";
import { LighthouseApiError } from "@/lib/api/client";

function formatError(err: unknown): string {
  if (err instanceof LighthouseApiError) {
    return err.errorCode ? `${err.errorCode}: ${err.message}` : err.message;
  }
  return err instanceof Error ? err.message : "Operation failed.";
}

function ModalShell({
  title,
  subtitle,
  onClose,
  children,
}: {
  title: string;
  subtitle?: string;
  onClose: () => void;
  children: React.ReactNode;
}) {
  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/50 p-4"
      role="dialog"
      aria-modal="true"
      aria-label={title}
    >
      <div className="flex max-h-[90vh] w-full max-w-2xl flex-col overflow-hidden rounded-[10px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] shadow-xl">
        <div className="flex items-start justify-between border-b border-[var(--border-subtle)] px-5 py-4">
          <div>
            <h2 className="text-[16px] font-semibold text-[var(--text-primary)]">{title}</h2>
            {subtitle && (
              <p className="mt-0.5 text-[12px] text-[var(--text-secondary)]">{subtitle}</p>
            )}
          </div>
          <button
            type="button"
            onClick={onClose}
            aria-label="Close dialog"
            className="rounded-[6px] p-1 text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
          >
            <X className="h-4 w-4" />
          </button>
        </div>
        <div className="overflow-y-auto px-5 py-4">{children}</div>
      </div>
    </div>
  );
}

export function CreatePipelineDialog({
  onClose,
  onCreated,
}: {
  onClose: () => void;
  onCreated: (pipelineId: string) => void;
}) {
  const mutation = useCreatePipelineMutation();
  const [pipelineId, setPipelineId] = useState(() => `pipe_${String(Date.now()).slice(-8)}`);
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [localError, setLocalError] = useState<string | null>(null);

  const handleSubmit = (e: SyntheticEvent) => {
    e.preventDefault();
    setLocalError(null);
    if (!pipelineId.trim() || !name.trim()) {
      setLocalError("Pipeline ID and name are required.");
      return;
    }
    mutation.mutate(
      {
        pipeline_id: pipelineId.trim(),
        name: name.trim(),
        description: description.trim(),
      },
      {
        onSuccess: (res) => {
          onCreated(res.data.pipeline_id);
          onClose();
        },
        onError: (err) => {
          setLocalError(formatError(err));
        },
      },
    );
  };

  return (
    <ModalShell
      title="Create Pipeline"
      subtitle="Creates a reusable pipeline container. Draft versions are added separately."
      onClose={onClose}
    >
      <form onSubmit={handleSubmit} className="space-y-4">
        <label className="block space-y-1">
          <span className="text-[12px] font-medium text-[var(--text-secondary)]">Pipeline ID</span>
          <input
            type="text"
            value={pipelineId}
            onChange={(e) => {
              setPipelineId(e.target.value);
            }}
            className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-3 py-2 font-mono text-[13px] text-[var(--text-primary)]"
            required
          />
        </label>
        <label className="block space-y-1">
          <span className="text-[12px] font-medium text-[var(--text-secondary)]">Name</span>
          <input
            type="text"
            value={name}
            onChange={(e) => {
              setName(e.target.value);
            }}
            placeholder="e.g. Monthly Donations Cleanup"
            className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-3 py-2 text-[13px] text-[var(--text-primary)]"
            required
          />
        </label>
        <label className="block space-y-1">
          <span className="text-[12px] font-medium text-[var(--text-secondary)]">
            Description (optional)
          </span>
          <textarea
            value={description}
            onChange={(e) => {
              setDescription(e.target.value);
            }}
            rows={2}
            className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-3 py-2 text-[13px] text-[var(--text-primary)]"
          />
        </label>

        {localError && (
          <p className="rounded-[6px] border border-[var(--status-error-border)] bg-[var(--status-error-bg)] px-3 py-2 text-[12px] text-[var(--status-error-fg)]">
            {localError}
          </p>
        )}

        <div className="flex justify-end gap-2 pt-2">
          <Button variant="secondary" type="button" onClick={onClose}>
            Cancel
          </Button>
          <Button variant="primary" type="submit" disabled={mutation.isPending}>
            {mutation.isPending ? "Creating..." : "Create Pipeline"}
          </Button>
        </div>
      </form>
    </ModalShell>
  );
}

export function CreateVersionDialog({
  pipelineId,
  onClose,
  onCreated,
}: {
  pipelineId: string;
  onClose: () => void;
  onCreated: (versionId: string) => void;
}) {
  const mutation = useCreatePipelineVersionMutation();
  const [versionId, setVersionId] = useState(() => `pver_${String(Date.now()).slice(-8)}`);
  const [notes, setNotes] = useState("");
  const [columnsInput, setColumnsInput] = useState("id, amount");
  const [steps, setSteps] = useState<DraftStep[]>([defaultDraftStep(0)]);
  const [qcMode, setQcMode] = useState<"none" | "v1" | "v2">("none");
  const [qcTolerance, setQcTolerance] = useState("0");
  const [qcDupKeys, setQcDupKeys] = useState("");
  const [qcDupDisposition, setQcDupDisposition] = useState<"block" | "deduplicate">("block");
  const [qcMissingAction, setQcMissingAction] = useState<"accept" | "quarantine">("quarantine");
  const [qcMissingSeverity, setQcMissingSeverity] = useState<"STANDARD" | "CRITICAL">("STANDARD");
  const [qcRuleCol, setQcRuleCol] = useState("");
  const [qcRuleSeverity, setQcRuleSeverity] = useState<QualityContractSeverity>("CRITICAL");
  const [localError, setLocalError] = useState<string | null>(null);

  const handleSubmit = (e: SyntheticEvent) => {
    e.preventDefault();
    setLocalError(null);

    const colNames = columnsInput
      .split(",")
      .map((c) => c.trim())
      .filter(Boolean);
    if (colNames.length === 0) {
      setLocalError("Provide at least one expected canonical input column.");
      return;
    }
    const schemaCols: TransformationSchemaColumnPayload[] = colNames.map((name, position) => ({
      name,
      position,
      column_type: { logical_type: "String" },
      nullable: true,
    }));

    let builtSteps: PipelineStepPayload[];
    try {
      builtSteps = steps.map((step, idx) => buildStepPayload(step, idx));
    } catch {
      setLocalError("Invalid step configuration.");
      return;
    }

    let qualityContract: QualityContractPayload | undefined;
    if (qcMode !== "none") {
      const rules: QualityContractRule[] = qcRuleCol.trim()
        ? [
            {
              rule_id: `rule_not_null_${qcRuleCol.trim().replace(/[^a-zA-Z0-9_]/g, "_")}`,
              column_name: qcRuleCol.trim(),
              severity: qcRuleSeverity,
              predicate: "not_null",
            },
          ]
        : [];
      if (qcMode === "v2") {
        const dupKeys = qcDupKeys
          .split(",")
          .map((k) => k.trim())
          .filter(Boolean);
        qualityContract = {
          schema_version: "pipeline_quality_contract_v2",
          rules,
          standard_tolerance_percent: qcTolerance.trim() || "0",
          ...(dupKeys.length > 0
            ? {
                duplicate_handling: {
                  key_columns: dupKeys,
                  exact_duplicate_disposition: qcDupDisposition,
                  missing_identifier_policy:
                    qcMissingAction === "accept"
                      ? { action: "accept" }
                      : { action: "quarantine", severity: qcMissingSeverity },
                },
              }
            : {}),
        };
      } else {
        qualityContract = {
          schema_version: "pipeline_quality_contract_v1",
          rules,
          standard_tolerance_percent: qcTolerance.trim() || "0",
        };
      }
    }

    mutation.mutate(
      {
        pipelineId,
        payload: {
          version_id: versionId.trim(),
          expected_input_schema: {
            representation_version: "canonical_v1",
            columns: schemaCols,
          },
          steps: builtSteps,
          ...(qualityContract ? { quality_contract: qualityContract } : {}),
          notes: notes.trim(),
        },
      },
      {
        onSuccess: (res) => {
          onCreated(res.data.version_id);
          onClose();
        },
        onError: (err) => {
          setLocalError(formatError(err));
        },
      },
    );
  };

  return (
    <ModalShell
      title="New Immutable Draft Version"
      subtitle="Pipeline versions cannot be modified after creation. Expected input columns use canonical_v1 String types."
      onClose={onClose}
    >
      <form onSubmit={handleSubmit} className="space-y-4">
        <div className="grid gap-3 sm:grid-cols-2">
          <label className="block space-y-1">
            <span className="text-[12px] font-medium text-[var(--text-secondary)]">Version ID</span>
            <input
              type="text"
              value={versionId}
              onChange={(e) => {
                setVersionId(e.target.value);
              }}
              className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-3 py-2 font-mono text-[13px] text-[var(--text-primary)]"
              required
            />
          </label>
          <label className="block space-y-1">
            <span className="text-[12px] font-medium text-[var(--text-secondary)]">
              Expected Input Columns (comma-separated)
            </span>
            <input
              type="text"
              value={columnsInput}
              onChange={(e) => {
                setColumnsInput(e.target.value);
              }}
              placeholder="id, amount, email"
              className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-3 py-2 font-mono text-[13px] text-[var(--text-primary)]"
              required
            />
          </label>
        </div>

        {/* Steps */}
        <div className="space-y-2">
          <div className="flex items-center justify-between">
            <span className="text-[12px] font-semibold text-[var(--text-primary)]">
              Transformation Steps ({steps.length})
            </span>
            <Button
              variant="secondary"
              size="sm"
              type="button"
              onClick={() => {
                setSteps((prev) => [...prev, defaultDraftStep(prev.length)]);
              }}
            >
              <Plus className="h-3.5 w-3.5" /> Add Step
            </Button>
          </div>
          {steps.map((step, idx) => (
            <div
              key={step.id}
              className="space-y-2 rounded-[8px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] p-3"
            >
              <div className="flex flex-wrap items-center justify-between gap-2">
                <span className="font-mono text-[11px] font-semibold text-[var(--text-secondary)]">
                  Step {idx + 1} · {step.id}
                </span>
                <div className="flex items-center gap-2">
                  <select
                    aria-label={`Step ${String(idx + 1)} operation`}
                    value={step.operation}
                    onChange={(e) => {
                      const op = e.target.value as SupportedStepOperation;
                      setSteps((prev) =>
                        prev.map((s, i) => (i === idx ? { ...s, operation: op } : s)),
                      );
                    }}
                    className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2 py-1 text-[12px] text-[var(--text-primary)]"
                  >
                    <option value="trim_whitespace">trim_whitespace</option>
                    <option value="rename_columns">rename_columns</option>
                    <option value="replace_values">replace_values</option>
                    <option value="normalize_missing_values">normalize_missing_values</option>
                    <option value="cast_column">cast_column</option>
                    <option value="remove_exact_duplicates">remove_exact_duplicates</option>
                  </select>
                  {steps.length > 1 && (
                    <button
                      type="button"
                      aria-label={`Remove step ${String(idx + 1)}`}
                      onClick={() => {
                        setSteps((prev) => prev.filter((_, i) => i !== idx));
                      }}
                      className="rounded p-1 text-[var(--text-secondary)] hover:text-[var(--status-error-fg)]"
                    >
                      <Trash2 className="h-3.5 w-3.5" />
                    </button>
                  )}
                </div>
              </div>

              {step.operation === "trim_whitespace" && (
                <input
                  type="text"
                  placeholder="Columns (comma-separated, e.g. id, amount)"
                  value={step.columnsCsv}
                  onChange={(e) => {
                    const v = e.target.value;
                    setSteps((prev) =>
                      prev.map((s, i) => (i === idx ? { ...s, columnsCsv: v } : s)),
                    );
                  }}
                  className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2.5 py-1.5 font-mono text-[12px] text-[var(--text-primary)]"
                />
              )}
              {step.operation === "normalize_missing_values" && (
                <div className="space-y-2">
                  <input
                    type="text"
                    placeholder="Column (e.g. campaign)"
                    value={step.targetColumn}
                    onChange={(e) => {
                      const v = e.target.value;
                      setSteps((prev) =>
                        prev.map((s, i) => (i === idx ? { ...s, targetColumn: v } : s)),
                      );
                    }}
                    className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2.5 py-1.5 font-mono text-[12px] text-[var(--text-primary)]"
                  />
                  <input
                    type="text"
                    placeholder="Exact markers (comma-separated, e.g. N/A, NA)"
                    value={step.missingTokensCsv}
                    onChange={(e) => {
                      const v = e.target.value;
                      setSteps((prev) =>
                        prev.map((s, i) => (i === idx ? { ...s, missingTokensCsv: v } : s)),
                      );
                    }}
                    className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2.5 py-1.5 font-mono text-[12px] text-[var(--text-primary)]"
                  />
                  <div className="flex flex-wrap gap-4 text-[11px] text-[var(--text-secondary)]">
                    <label className="flex items-center gap-1.5">
                      <input
                        type="checkbox"
                        checked={step.normalizeEmptyString}
                        onChange={(e) => {
                          const v = e.target.checked;
                          setSteps((prev) =>
                            prev.map((s, i) => (i === idx ? { ...s, normalizeEmptyString: v } : s)),
                          );
                        }}
                      />
                      Normalize empty string
                    </label>
                    <label className="flex items-center gap-1.5">
                      <input
                        type="checkbox"
                        checked={step.normalizeWhitespaceOnly}
                        onChange={(e) => {
                          const v = e.target.checked;
                          setSteps((prev) =>
                            prev.map((s, i) =>
                              i === idx ? { ...s, normalizeWhitespaceOnly: v } : s,
                            ),
                          );
                        }}
                      />
                      Normalize whitespace-only
                    </label>
                  </div>
                </div>
              )}
              {step.operation === "rename_columns" && (
                <div className="grid grid-cols-2 gap-2">
                  <input
                    type="text"
                    placeholder="Source column"
                    value={step.renameFrom}
                    onChange={(e) => {
                      const v = e.target.value;
                      setSteps((prev) =>
                        prev.map((s, i) => (i === idx ? { ...s, renameFrom: v } : s)),
                      );
                    }}
                    className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2.5 py-1.5 font-mono text-[12px] text-[var(--text-primary)]"
                  />
                  <input
                    type="text"
                    placeholder="Target column"
                    value={step.renameTo}
                    onChange={(e) => {
                      const v = e.target.value;
                      setSteps((prev) =>
                        prev.map((s, i) => (i === idx ? { ...s, renameTo: v } : s)),
                      );
                    }}
                    className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2.5 py-1.5 font-mono text-[12px] text-[var(--text-primary)]"
                  />
                </div>
              )}
              {step.operation === "replace_values" && (
                <div className="grid grid-cols-3 gap-2">
                  <input
                    type="text"
                    placeholder="Column"
                    value={step.targetColumn}
                    onChange={(e) => {
                      const v = e.target.value;
                      setSteps((prev) =>
                        prev.map((s, i) => (i === idx ? { ...s, targetColumn: v } : s)),
                      );
                    }}
                    className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2.5 py-1.5 font-mono text-[12px] text-[var(--text-primary)]"
                  />
                  <input
                    type="text"
                    placeholder="From value"
                    value={step.replaceFrom}
                    onChange={(e) => {
                      const v = e.target.value;
                      setSteps((prev) =>
                        prev.map((s, i) => (i === idx ? { ...s, replaceFrom: v } : s)),
                      );
                    }}
                    className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2.5 py-1.5 font-mono text-[12px] text-[var(--text-primary)]"
                  />
                  <input
                    type="text"
                    placeholder="To value"
                    value={step.replaceTo}
                    onChange={(e) => {
                      const v = e.target.value;
                      setSteps((prev) =>
                        prev.map((s, i) => (i === idx ? { ...s, replaceTo: v } : s)),
                      );
                    }}
                    className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2.5 py-1.5 font-mono text-[12px] text-[var(--text-primary)]"
                  />
                </div>
              )}
              {step.operation === "cast_column" && (
                <div className="flex flex-wrap gap-2">
                  <input
                    type="text"
                    placeholder="Column"
                    value={step.targetColumn}
                    onChange={(e) => {
                      const v = e.target.value;
                      setSteps((prev) =>
                        prev.map((s, i) => (i === idx ? { ...s, targetColumn: v } : s)),
                      );
                    }}
                    className="flex-1 rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2.5 py-1.5 font-mono text-[12px] text-[var(--text-primary)]"
                  />
                  <select
                    value={step.castType}
                    onChange={(e) => {
                      const v = e.target.value as DraftStep["castType"];
                      setSteps((prev) =>
                        prev.map((s, i) => (i === idx ? { ...s, castType: v } : s)),
                      );
                    }}
                    className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2 py-1.5 text-[12px] text-[var(--text-primary)]"
                  >
                    <option value="Int64">Int64</option>
                    <option value="Decimal">Decimal</option>
                    <option value="Boolean">Boolean</option>
                    <option value="Date">Date</option>
                  </select>
                  {step.castType === "Decimal" && (
                    <>
                      <input
                        type="number"
                        min={1}
                        max={38}
                        value={step.castPrecision}
                        onChange={(e) => {
                          const v = e.target.value;
                          setSteps((prev) =>
                            prev.map((s, i) => (i === idx ? { ...s, castPrecision: v } : s)),
                          );
                        }}
                        aria-label="Decimal precision"
                        className="w-16 rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2 py-1.5 text-[12px]"
                      />
                      <input
                        type="number"
                        min={0}
                        max={38}
                        value={step.castScale}
                        onChange={(e) => {
                          const v = e.target.value;
                          setSteps((prev) =>
                            prev.map((s, i) => (i === idx ? { ...s, castScale: v } : s)),
                          );
                        }}
                        aria-label="Decimal scale"
                        className="w-16 rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2 py-1.5 text-[12px]"
                      />
                    </>
                  )}
                  {step.castType === "Date" && (
                    <select
                      aria-label="Date format"
                      value={step.dateFormat}
                      onChange={(e) => {
                        const v = e.target.value as DraftStep["dateFormat"];
                        setSteps((prev) =>
                          prev.map((s, i) => (i === idx ? { ...s, dateFormat: v } : s)),
                        );
                      }}
                      className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2 py-1.5 text-[12px] text-[var(--text-primary)]"
                    >
                      <option value="YYYY-MM-DD">YYYY-MM-DD</option>
                      <option value="DD/MM/YYYY">DD/MM/YYYY</option>
                      <option value="MM/DD/YYYY">MM/DD/YYYY</option>
                    </select>
                  )}
                </div>
              )}
              {step.operation === "remove_exact_duplicates" && (
                <p className="text-[11px] text-[var(--text-secondary)]">
                  Removes exact full-row duplicates retaining first occurrence with full lineage.
                </p>
              )}
            </div>
          ))}
        </div>

        {/* Optional Quality Contract */}
        <div className="space-y-2 rounded-[8px] border border-[var(--border-subtle)] p-3">
          <div className="flex items-center justify-between">
            <span className="text-[12px] font-semibold text-[var(--text-primary)]">
              Quality Contract (optional)
            </span>
            <select
              aria-label="Quality contract version"
              value={qcMode}
              onChange={(e) => {
                setQcMode(e.target.value as "none" | "v1" | "v2");
              }}
              className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2 py-1 text-[12px] text-[var(--text-primary)]"
            >
              <option value="none">None</option>
              <option value="v1">pipeline_quality_contract_v1</option>
              <option value="v2">pipeline_quality_contract_v2</option>
            </select>
          </div>
          {qcMode !== "none" && (
            <div className="space-y-2 pt-1">
              <div className="grid gap-2 sm:grid-cols-3">
                <input
                  type="text"
                  placeholder="Optional not_null column"
                  value={qcRuleCol}
                  onChange={(e) => {
                    setQcRuleCol(e.target.value);
                  }}
                  className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2.5 py-1.5 font-mono text-[12px]"
                />
                <select
                  value={qcRuleSeverity}
                  onChange={(e) => {
                    setQcRuleSeverity(e.target.value as QualityContractSeverity);
                  }}
                  className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2 py-1.5 text-[12px]"
                >
                  <option value="CRITICAL">CRITICAL</option>
                  <option value="STANDARD">STANDARD</option>
                  <option value="WARNING">WARNING</option>
                </select>
                <input
                  type="text"
                  placeholder="Standard tolerance %"
                  value={qcTolerance}
                  onChange={(e) => {
                    setQcTolerance(e.target.value);
                  }}
                  className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2.5 py-1.5 text-[12px]"
                />
              </div>
              {qcMode === "v2" && (
                <div className="grid gap-2 sm:grid-cols-3">
                  <input
                    type="text"
                    placeholder="Duplicate key columns (comma-sep)"
                    value={qcDupKeys}
                    onChange={(e) => {
                      setQcDupKeys(e.target.value);
                    }}
                    className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2.5 py-1.5 font-mono text-[12px]"
                  />
                  <select
                    value={qcDupDisposition}
                    onChange={(e) => {
                      setQcDupDisposition(e.target.value as "block" | "deduplicate");
                    }}
                    className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2 py-1.5 text-[12px]"
                  >
                    <option value="block">Duplicates: block</option>
                    <option value="deduplicate">Duplicates: deduplicate</option>
                  </select>
                  <select
                    value={`${qcMissingAction}:${qcMissingSeverity}`}
                    onChange={(e) => {
                      const [act, sev] = e.target.value.split(":");
                      setQcMissingAction(act as "accept" | "quarantine");
                      if (sev === "STANDARD" || sev === "CRITICAL") {
                        setQcMissingSeverity(sev);
                      }
                    }}
                    className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2 py-1.5 text-[12px]"
                  >
                    <option value="quarantine:STANDARD">Missing ID: quarantine (STANDARD)</option>
                    <option value="quarantine:CRITICAL">Missing ID: quarantine (CRITICAL)</option>
                    <option value="accept:STANDARD">Missing ID: accept</option>
                  </select>
                </div>
              )}
            </div>
          )}
        </div>

        <label className="block space-y-1">
          <span className="text-[12px] font-medium text-[var(--text-secondary)]">
            Version Notes (optional)
          </span>
          <input
            type="text"
            value={notes}
            onChange={(e) => {
              setNotes(e.target.value);
            }}
            className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-3 py-2 text-[13px] text-[var(--text-primary)]"
          />
        </label>

        {localError && (
          <p className="rounded-[6px] border border-[var(--status-error-border)] bg-[var(--status-error-bg)] px-3 py-2 text-[12px] text-[var(--status-error-fg)]">
            {localError}
          </p>
        )}

        <div className="flex justify-end gap-2 pt-2">
          <Button variant="secondary" type="button" onClick={onClose}>
            Cancel
          </Button>
          <Button variant="primary" type="submit" disabled={mutation.isPending}>
            {mutation.isPending ? "Creating..." : "Create Draft Version"}
          </Button>
        </div>
      </form>
    </ModalShell>
  );
}

export function GovernanceDecisionDialog({
  pipelineId,
  version,
  targetStatus,
  onClose,
}: {
  pipelineId: string;
  version: PipelineVersionSummary;
  targetStatus: "approved" | "rejected" | "retired";
  onClose: () => void;
}) {
  const mutation = usePipelineApprovalMutation();
  const [reasonCode, setReasonCode] = useState(
    targetStatus === "approved"
      ? "reviewed_ready"
      : targetStatus === "rejected"
        ? "definition_rejected"
        : "superseded",
  );
  const [decidedBy, setDecidedBy] = useState("local_operator");
  const [decisionNote, setDecisionNote] = useState("");
  const [confirmed, setConfirmed] = useState(false);
  const [localError, setLocalError] = useState<string | null>(null);

  const handleSubmit = (e: SyntheticEvent) => {
    e.preventDefault();
    setLocalError(null);
    if (!confirmed) {
      setLocalError("Explicit confirmation is required.");
      return;
    }
    mutation.mutate(
      {
        pipelineId,
        versionId: version.version_id,
        payload: {
          target_status: targetStatus,
          explicit_confirmation: true,
          expected_definition_fingerprint: version.definition_fingerprint,
          reason_code: reasonCode.trim(),
          decision_note: decisionNote.trim(),
          decided_by: decidedBy.trim(),
        },
      },
      {
        onSuccess: () => {
          onClose();
        },
        onError: (err) => {
          setLocalError(formatError(err));
        },
      },
    );
  };

  return (
    <ModalShell
      title={`Mark version ${version.version_id} as ${targetStatus}`}
      subtitle="Governance decisions are append-only and bound to the exact definition fingerprint."
      onClose={onClose}
    >
      <form onSubmit={handleSubmit} className="space-y-4">
        <div className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] p-3 text-[12px]">
          <p className="font-medium text-[var(--text-secondary)]">Definition Fingerprint</p>
          <p className="mt-1 break-all font-mono text-[11px] text-[var(--text-primary)]">
            {version.definition_fingerprint}
          </p>
        </div>

        <div className="grid gap-3 sm:grid-cols-2">
          <label className="block space-y-1">
            <span className="text-[12px] font-medium text-[var(--text-secondary)]">
              Reason Code
            </span>
            <input
              type="text"
              value={reasonCode}
              onChange={(e) => {
                setReasonCode(e.target.value);
              }}
              className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-3 py-2 font-mono text-[12px]"
              required
            />
          </label>
          <label className="block space-y-1">
            <span className="text-[12px] font-medium text-[var(--text-secondary)]">Decided By</span>
            <input
              type="text"
              value={decidedBy}
              onChange={(e) => {
                setDecidedBy(e.target.value);
              }}
              className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-3 py-2 text-[12px]"
              required
            />
          </label>
        </div>

        <label className="block space-y-1">
          <span className="text-[12px] font-medium text-[var(--text-secondary)]">
            Decision Note
          </span>
          <textarea
            value={decisionNote}
            onChange={(e) => {
              setDecisionNote(e.target.value);
            }}
            rows={2}
            className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-3 py-2 text-[12px]"
          />
        </label>

        <label className="flex items-start gap-2 rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] p-3 text-[12px] text-[var(--text-primary)]">
          <input
            type="checkbox"
            checked={confirmed}
            onChange={(e) => {
              setConfirmed(e.target.checked);
            }}
            className="mt-0.5"
          />
          <span>
            I explicitly confirm transitioning <strong>{version.version_id}</strong> from{" "}
            <strong>{version.approval_status}</strong> to <strong>{targetStatus}</strong>. Approved
            versions cannot be edited.
          </span>
        </label>

        {localError && (
          <p className="rounded-[6px] border border-[var(--status-error-border)] bg-[var(--status-error-bg)] px-3 py-2 text-[12px] text-[var(--status-error-fg)]">
            {localError}
          </p>
        )}

        <div className="flex justify-end gap-2">
          <Button variant="secondary" type="button" onClick={onClose}>
            Cancel
          </Button>
          <Button
            variant={targetStatus === "approved" ? "primary" : "secondary"}
            className={
              targetStatus === "approved"
                ? undefined
                : "border-[var(--status-error-border)] text-[var(--status-error-fg)]"
            }
            type="submit"
            disabled={!confirmed || mutation.isPending}
          >
            {mutation.isPending ? "Submitting..." : `Confirm ${targetStatus}`}
          </Button>
        </div>
      </form>
    </ModalShell>
  );
}
