import * as Dialog from "@radix-ui/react-dialog";
import { Upload, X } from "lucide-react";
import { useState, type SyntheticEvent } from "react";
import { InlineAlert } from "@/components/states/StatePrimitives";
import { Button } from "@/components/ui/Button";
import { useIngestDatasetMutation } from "./useDatasets";

interface DatasetUploadDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onUploaded: (datasetId: string, snapshotId: string) => void;
}

export function DatasetUploadDialog({
  open,
  onOpenChange,
  onUploaded,
}: DatasetUploadDialogProps) {
  const [file, setFile] = useState<File | null>(null);
  const [datasetName, setDatasetName] = useState("");
  const [validationError, setValidationError] = useState<string | null>(null);
  const mutation = useIngestDatasetMutation();

  const reset = () => {
    setFile(null);
    setDatasetName("");
    setValidationError(null);
    mutation.reset();
  };

  const handleOpenChange = (next: boolean) => {
    if (!next) {
      reset();
    }
    onOpenChange(next);
  };

  const handleSubmit = (event: SyntheticEvent) => {
    event.preventDefault();
    setValidationError(null);
    if (!file) {
      setValidationError("Select a CSV or XLSX file to upload.");
      return;
    }
    const lower = file.name.toLowerCase();
    if (!lower.endsWith(".csv") && !lower.endsWith(".xlsx")) {
      setValidationError("Only .csv and .xlsx files are supported.");
      return;
    }
    const trimmedName = datasetName.trim();
    if (!trimmedName) {
      setValidationError("Enter a dataset name.");
      return;
    }
    mutation.mutate(
      { file, datasetName: trimmedName },
      {
        onSuccess: (res) => {
          onUploaded(res.data.dataset_id, res.data.snapshot_id);
          handleOpenChange(false);
        },
      },
    );
  };

  return (
    <Dialog.Root open={open} onOpenChange={handleOpenChange}>
      <Dialog.Portal>
        <Dialog.Overlay className="fixed inset-0 z-50 bg-black/45" />
        <Dialog.Content className="fixed top-1/2 left-1/2 z-50 w-[min(92vw,480px)] -translate-x-1/2 -translate-y-1/2 rounded-[8px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] p-5 shadow-lg focus:outline-none">
          <div className="flex items-start justify-between gap-3">
            <div>
              <Dialog.Title className="text-[16px] font-semibold text-[var(--text-primary)]">
                Upload Source Dataset
              </Dialog.Title>
              <Dialog.Description className="mt-1 text-[13px] text-[var(--text-secondary)]">
                Stores an immutable original CSV or XLSX snapshot. Parsing runs separately during
                materialization.
              </Dialog.Description>
            </div>
            <Dialog.Close asChild>
              <button
                type="button"
                aria-label="Close upload dialog"
                className="rounded-[4px] p-1 text-[var(--text-secondary)] hover:bg-[var(--bg-surface-subtle)] hover:text-[var(--text-primary)] focus-visible:outline-2 focus-visible:outline-[var(--accent-primary)]"
              >
                <X className="h-4 w-4" aria-hidden="true" />
              </button>
            </Dialog.Close>
          </div>

          <form onSubmit={handleSubmit} className="mt-4 space-y-4">
            <div>
              <label
                htmlFor="lh-upload-dataset-name"
                className="block text-[13px] font-medium text-[var(--text-primary)]"
              >
                Dataset name
              </label>
              <input
                id="lh-upload-dataset-name"
                type="text"
                value={datasetName}
                onChange={(e) => {
                  setDatasetName(e.target.value);
                }}
                placeholder="e.g. Monthly Donations"
                maxLength={120}
                className="mt-1 w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-canvas)] px-3 py-2 text-[13px] text-[var(--text-primary)] placeholder:text-[var(--text-secondary)] focus-visible:outline-2 focus-visible:outline-[var(--accent-primary)]"
              />
            </div>

            <div>
              <label
                htmlFor="lh-upload-file"
                className="block text-[13px] font-medium text-[var(--text-primary)]"
              >
                Source file (.csv or .xlsx)
              </label>
              <input
                id="lh-upload-file"
                type="file"
                accept=".csv,.xlsx"
                onChange={(e) => {
                  const picked = e.target.files?.[0] ?? null;
                  setFile(picked);
                  if (picked && !datasetName.trim()) {
                    setDatasetName(picked.name.replace(/\.(csv|xlsx)$/i, ""));
                  }
                }}
                className="mt-1 block w-full text-[13px] text-[var(--text-secondary)] file:mr-3 file:rounded-[6px] file:border file:border-[var(--border-subtle)] file:bg-[var(--bg-surface-subtle)] file:px-3 file:py-1.5 file:text-[13px] file:font-medium file:text-[var(--text-primary)] hover:file:bg-[var(--bg-canvas)]"
              />
              {file && (
                <p className="mt-1 text-[12px] text-[var(--text-secondary)]">
                  Selected: <span className="font-mono">{file.name}</span> ({file.size.toLocaleString()}{" "}
                  bytes)
                </p>
              )}
            </div>

            {validationError && (
              <InlineAlert tone="warning" title="Check input">
                {validationError}
              </InlineAlert>
            )}
            {mutation.isError && (
              <InlineAlert tone="error" title="Upload failed">
                {mutation.error.message}
              </InlineAlert>
            )}

            <div className="flex items-center justify-end gap-2 pt-2">
              <Button
                type="button"
                variant="secondary"
                onClick={() => {
                  handleOpenChange(false);
                }}
                disabled={mutation.isPending}
              >
                Cancel
              </Button>
              <Button type="submit" disabled={mutation.isPending}>
                <Upload className="h-3.5 w-3.5" aria-hidden="true" />
                {mutation.isPending ? "Uploading..." : "Upload Snapshot"}
              </Button>
            </div>
          </form>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
