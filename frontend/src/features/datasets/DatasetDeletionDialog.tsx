import * as Dialog from "@radix-ui/react-dialog";
import { AlertTriangle, Trash2, X } from "lucide-react";
import { useState } from "react";
import { InlineAlert } from "@/components/states/StatePrimitives";
import { Button } from "@/components/ui/Button";
import { Skeleton, StatusBadge } from "@/components/ui/Primitives";
import { useDeleteDatasetMutation, useDeletionPlan } from "./useDatasets";

interface DatasetDeletionDialogProps {
  datasetId: string | null;
  datasetName: string;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onDeleted: () => void;
}

export function DatasetDeletionDialog({
  datasetId,
  datasetName,
  open,
  onOpenChange,
  onDeleted,
}: DatasetDeletionDialogProps) {
  const [confirmed, setConfirmed] = useState(false);
  const planQuery = useDeletionPlan(datasetId, open);
  const deleteMutation = useDeleteDatasetMutation();

  const handleOpenChange = (next: boolean) => {
    if (!next) {
      setConfirmed(false);
      deleteMutation.reset();
    }
    onOpenChange(next);
  };

  const plan = planQuery.data?.data ?? null;
  const isBlocked = plan?.eligibility === "blocked";

  const handleConfirmDelete = () => {
    if (!datasetId || !plan || isBlocked || !confirmed) {
      return;
    }
    deleteMutation.mutate(
      { datasetId, planFingerprint: plan.plan_fingerprint },
      {
        onSuccess: () => {
          onDeleted();
          handleOpenChange(false);
        },
      },
    );
  };

  return (
    <Dialog.Root open={open} onOpenChange={handleOpenChange}>
      <Dialog.Portal>
        <Dialog.Overlay className="fixed inset-0 z-50 bg-black/45" />
        <Dialog.Content className="fixed top-1/2 left-1/2 z-50 w-[min(92vw,520px)] -translate-x-1/2 -translate-y-1/2 rounded-[8px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] p-5 shadow-lg focus:outline-none">
          <div className="flex items-start justify-between gap-3">
            <div className="flex items-center gap-2">
              <AlertTriangle
                className="h-4 w-4 shrink-0 text-[var(--status-error-fg)]"
                aria-hidden="true"
              />
              <Dialog.Title className="text-[16px] font-semibold text-[var(--text-primary)]">
                Delete Dataset
              </Dialog.Title>
            </div>
            <Dialog.Close asChild>
              <button
                type="button"
                aria-label="Close deletion dialog"
                className="rounded-[4px] p-1 text-[var(--text-secondary)] hover:bg-[var(--bg-surface-subtle)] hover:text-[var(--text-primary)] focus-visible:outline-2 focus-visible:outline-[var(--accent-primary)]"
              >
                <X className="h-4 w-4" aria-hidden="true" />
              </button>
            </Dialog.Close>
          </div>
          <Dialog.Description className="mt-1 text-[13px] text-[var(--text-secondary)]">
            Review the exact deletion plan for{" "}
            <strong className="text-[var(--text-primary)]">{datasetName}</strong>. Deletion is
            permanent and requires explicit confirmation.
          </Dialog.Description>

          <div className="mt-4 space-y-3">
            {planQuery.isLoading && (
              <div className="space-y-2">
                <Skeleton className="h-5 w-1/3" />
                <Skeleton className="h-20 w-full" />
              </div>
            )}

            {planQuery.isError && (
              <InlineAlert tone="error" title="Could not compute deletion plan">
                {planQuery.error.message}
              </InlineAlert>
            )}

            {plan && (
              <>
                <div className="flex items-center gap-2">
                  <span className="text-[12px] text-[var(--text-secondary)]">Eligibility:</span>
                  <StatusBadge
                    tone={
                      plan.eligibility === "blocked"
                        ? "error"
                        : plan.eligibility === "eligible_with_warnings"
                          ? "warning"
                          : "success"
                    }
                    label={plan.eligibility}
                  />
                </div>

                <div className="grid grid-cols-2 gap-2 rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-canvas)] p-3 text-[12px] sm:grid-cols-3">
                  <div>
                    <div className="text-[var(--text-secondary)]">Snapshots</div>
                    <div className="font-mono font-semibold text-[var(--text-primary)]">
                      {plan.impact.source_snapshot_count}
                    </div>
                  </div>
                  <div>
                    <div className="text-[var(--text-secondary)]">Materializations</div>
                    <div className="font-mono font-semibold text-[var(--text-primary)]">
                      {plan.impact.materialization_count}
                    </div>
                  </div>
                  <div>
                    <div className="text-[var(--text-secondary)]">Profiles</div>
                    <div className="font-mono font-semibold text-[var(--text-primary)]">
                      {plan.impact.profile_record_count}
                    </div>
                  </div>
                  <div>
                    <div className="text-[var(--text-secondary)]">Assessments</div>
                    <div className="font-mono font-semibold text-[var(--text-primary)]">
                      {plan.impact.quality_assessment_record_count}
                    </div>
                  </div>
                  <div>
                    <div className="text-[var(--text-secondary)]">Artifacts</div>
                    <div className="font-mono font-semibold text-[var(--text-primary)]">
                      {plan.impact.total_artifact_count}
                    </div>
                  </div>
                  <div>
                    <div className="text-[var(--text-secondary)]">Observed bytes</div>
                    <div className="font-mono font-semibold text-[var(--text-primary)]">
                      {plan.impact.observed_file_bytes.toLocaleString()}
                    </div>
                  </div>
                </div>

                {plan.blockers.length > 0 && (
                  <InlineAlert
                    tone="error"
                    title={`${String(plan.total_blocker_count)} blocker(s) prevent deletion`}
                  >
                    {plan.blockers.map((b) => b.message).join(" ")}
                  </InlineAlert>
                )}

                {plan.warnings.length > 0 && (
                  <InlineAlert tone="warning" title={`${String(plan.total_warning_count)} warning(s)`}>
                    {plan.warnings.map((w) => w.message).join(" ")}
                  </InlineAlert>
                )}

                {!isBlocked && (
                  <label className="flex cursor-pointer items-start gap-2 rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-canvas)] p-3 text-[13px] text-[var(--text-primary)]">
                    <input
                      type="checkbox"
                      checked={confirmed}
                      onChange={(e) => {
                        setConfirmed(e.target.checked);
                      }}
                      className="mt-0.5 h-4 w-4 accent-[var(--status-error-fg)]"
                    />
                    <span>
                      I confirm permanent deletion of this dataset and its registered artifacts.
                    </span>
                  </label>
                )}
              </>
            )}

            {deleteMutation.isError && (
              <InlineAlert tone="error" title="Deletion failed">
                {deleteMutation.error.message}
              </InlineAlert>
            )}
          </div>

          <div className="mt-5 flex items-center justify-end gap-2">
            <Button
              type="button"
              variant="secondary"
              onClick={() => {
                handleOpenChange(false);
              }}
              disabled={deleteMutation.isPending}
            >
              Cancel
            </Button>
            <Button
              type="button"
              variant="secondary"
              onClick={handleConfirmDelete}
              disabled={!plan || isBlocked || !confirmed || deleteMutation.isPending}
              className="border-[var(--status-error-border)] text-[var(--status-error-fg)] hover:bg-[var(--status-error-bg)]"
            >
              <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
              {deleteMutation.isPending ? "Deleting..." : "Confirm Delete"}
            </Button>
          </div>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
