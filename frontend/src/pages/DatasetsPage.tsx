import {
  Database,
  Play,
  RefreshCw,
  Search,
  Table2,
  Trash2,
  Upload,
} from "lucide-react";
import { useMemo, useState } from "react";
import { InlineAlert } from "@/components/states/StatePrimitives";
import { Button } from "@/components/ui/Button";
import { SectionPanel, Skeleton, StatusBadge } from "@/components/ui/Primitives";
import { DatasetDeletionDialog } from "@/features/datasets/DatasetDeletionDialog";
import { DatasetUploadDialog } from "@/features/datasets/DatasetUploadDialog";
import {
  useConnectorInfo,
  useDatasetDetail,
  useDatasetsRegistry,
  useDatasetSnapshots,
  useMaterializationPreview,
  useMaterializationSchema,
  useMaterializeSnapshotMutation,
  useProfileAssessments,
  useProfileDetail,
  useProfilingHistory,
  useRunProfileMutation,
  useRunQualityAssessmentMutation,
} from "@/features/datasets/useDatasets";
import type { CheckTone } from "@/features/system-status/statusModel";
import type {
  IntegrityStatus,
  ProcessingStatus,
  SnapshotHistoryItem,
} from "@/lib/api/datasetsContracts";
import { cn } from "@/lib/utils";

type DetailTab = "snapshots" | "preview" | "schema" | "profiling";

function processingTone(status: ProcessingStatus): CheckTone {
  if (status === "materialized") return "success";
  if (status === "failed" || status === "unavailable") return "error";
  return "warning";
}

function integrityTone(status: IntegrityStatus): CheckTone {
  if (status === "checksum_verified" || status === "presence_verified") return "success";
  if (status === "not_checked") return "muted";
  return "error";
}

function formatBytes(bytes: number | null | undefined): string {
  if (bytes === null || bytes === undefined) return "—";
  if (bytes < 1024) return `${String(bytes)} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MiB`;
}

function MaterializePanel({
  snapshot,
  onMaterialized,
}: {
  snapshot: SnapshotHistoryItem;
  onMaterialized: () => void;
}) {
  const infoQuery = useConnectorInfo(snapshot.snapshot_id);
  const materializeMutation = useMaterializeSnapshotMutation();
  const [hasHeader, setHasHeader] = useState(true);
  const [selectedSheet, setSelectedSheet] = useState<string>("");
  const [delimiter, setDelimiter] = useState<"," | ";" | "\t" | "|" | "auto">("auto");

  const info = infoQuery.data?.data ?? null;
  const effectiveSheet =
    selectedSheet ||
    info?.worksheets.find((w) => w.is_supported_sheet && !w.is_empty)?.name ||
    info?.worksheets.find((w) => w.is_supported_sheet)?.name ||
    "";

  const handleMaterialize = () => {
    materializeMutation.mutate(
      {
        snapshotId: snapshot.snapshot_id,
        payload: {
          source_format: snapshot.source_format,
          has_header: hasHeader,
          header_row_index: 1,
          ...(snapshot.source_format === "csv"
            ? delimiter === "auto"
              ? { csv_delimiter_mode: "auto" as const }
              : { csv_delimiter_mode: "explicit" as const, csv_delimiter: delimiter }
            : effectiveSheet
              ? { xlsx_sheet_name: effectiveSheet }
              : {}),
        },
      },
      { onSuccess: onMaterialized },
    );
  };

  return (
    <div className="mt-3 space-y-3 rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-canvas)] p-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span className="text-[12px] font-medium text-[var(--text-primary)]">
          Materialize snapshot to canonical Parquet
        </span>
        <span className="font-mono text-[11px] text-[var(--text-secondary)]">
          {snapshot.snapshot_id}
        </span>
      </div>

      {(infoQuery.isPending || (infoQuery.isFetching && !info)) && <Skeleton className="h-8 w-full" />}
      {infoQuery.isError && !infoQuery.isFetching && (
        <InlineAlert
          tone="error"
          title="Connector inspection failed"
          action={
            <Button
              type="button"
              variant="secondary"
              size="sm"
              onClick={() => {
                void infoQuery.refetch();
              }}
            >
              <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
              Retry
            </Button>
          }
        >
          {infoQuery.error.message}
        </InlineAlert>
      )}

      {info && !infoQuery.isError && !infoQuery.isFetching && (
        <div className="flex flex-wrap items-end gap-3 text-[12px]">
          <label className="flex cursor-pointer items-center gap-1.5 text-[var(--text-primary)]">
            <input
              type="checkbox"
              checked={hasHeader}
              onChange={(e) => {
                setHasHeader(e.target.checked);
              }}
              className="h-3.5 w-3.5 accent-[var(--accent-primary)]"
            />
            Has header row
          </label>

          {snapshot.source_format === "csv" && (
            <label className="flex flex-col gap-1 text-[var(--text-secondary)]">
              Delimiter
              <select
                value={delimiter}
                onChange={(e) => {
                  setDelimiter(e.target.value as "," | ";" | "\t" | "|" | "auto");
                }}
                className="rounded-[4px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2 py-1 text-[12px] text-[var(--text-primary)]"
              >
                <option value="auto">Auto-detect</option>
                <option value=",">Comma (,)</option>
                <option value=";">Semicolon (;)</option>
                <option value={"\t"}>Tab</option>
                <option value="|">Pipe (|)</option>
              </select>
            </label>
          )}

          {snapshot.source_format === "xlsx" && info.worksheets.length > 0 && (
            <label className="flex flex-col gap-1 text-[var(--text-secondary)]">
              Worksheet
              <select
                value={effectiveSheet}
                onChange={(e) => {
                  setSelectedSheet(e.target.value);
                }}
                className="rounded-[4px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-2 py-1 text-[12px] text-[var(--text-primary)]"
              >
                {info.worksheets
                  .filter((w) => w.is_supported_sheet)
                  .map((w) => (
                    <option key={w.index} value={w.name}>
                      {w.name}
                    </option>
                  ))}
              </select>
            </label>
          )}

          <Button
            type="button"
            onClick={handleMaterialize}
            disabled={materializeMutation.isPending}
          >
            <Play className="h-3.5 w-3.5" aria-hidden="true" />
            {materializeMutation.isPending ? "Materializing..." : "Materialize"}
          </Button>
        </div>
      )}

      {materializeMutation.isError && (
        <InlineAlert tone="error" title="Materialization failed">
          {materializeMutation.error.message}
        </InlineAlert>
      )}
      {materializeMutation.isSuccess && (
        <InlineAlert
          tone="info"
          title={
            materializeMutation.data.data.reused
              ? "Reused existing materialization"
              : "Materialization complete"
          }
        >
          {`${String(materializeMutation.data.data.row_count)} rows × ${String(materializeMutation.data.data.column_count)} columns stored as canonical Parquet.`}
        </InlineAlert>
      )}
    </div>
  );
}

export function DatasetsPage() {
  const [search, setSearch] = useState("");
  const [selectedDatasetId, setSelectedDatasetId] = useState<string | null>(null);
  const [activeTab, setActiveTab] = useState<DetailTab>("snapshots");
  const [uploadOpen, setUploadOpen] = useState(false);
  const [deleteOpen, setDeleteOpen] = useState(false);
  const [materializeTargetId, setMaterializeTargetId] = useState<string | null>(null);
  const [previewOffset, setPreviewOffset] = useState(0);
  const [selectedProfileId, setSelectedProfileId] = useState<string | null>(null);
  const previewLimit = 25;

  const registryQuery = useDatasetsRegistry();
  const datasets = useMemo(
    () => registryQuery.data?.data.items ?? [],
    [registryQuery.data],
  );

  const filteredDatasets = useMemo(() => {
    const q = search.trim().toLowerCase();
    if (!q) return datasets;
    return datasets.filter(
      (ds) =>
        ds.name.toLowerCase().includes(q) ||
        ds.dataset_id.toLowerCase().includes(q) ||
        (ds.latest_source_snapshot?.original_filename.toLowerCase().includes(q) ?? false),
    );
  }, [datasets, search]);

  const activeDatasetId =
    selectedDatasetId && datasets.some((d) => d.dataset_id === selectedDatasetId)
      ? selectedDatasetId
      : (datasets[0]?.dataset_id ?? null);

  const detailQuery = useDatasetDetail(activeDatasetId);
  const snapshotsQuery = useDatasetSnapshots(activeDatasetId);

  const detail = detailQuery.data?.data ?? null;
  const activeMatId = detail?.latest_successful_materialization?.materialization_id ?? null;

  const schemaQuery = useMaterializationSchema(activeTab === "schema" ? activeMatId : null);
  const previewQuery = useMaterializationPreview(
    activeTab === "preview" ? activeMatId : null,
    previewOffset,
    previewLimit,
  );
  const profilesQuery = useProfilingHistory(activeTab === "profiling" ? activeMatId : null);
  const profileItems = profilesQuery.data?.data.items ?? [];
  const activeProfileId =
    selectedProfileId && profileItems.some((p) => p.profile_id === selectedProfileId)
      ? selectedProfileId
      : (profileItems[0]?.profile_id ?? null);
  const profileDetailQuery = useProfileDetail(
    activeTab === "profiling" ? activeProfileId : null,
  );
  const assessmentsQuery = useProfileAssessments(
    activeTab === "profiling" ? activeProfileId : null,
  );
  const runProfileMutation = useRunProfileMutation();
  const runAssessmentMutation = useRunQualityAssessmentMutation();

  const handleSelectDataset = (id: string) => {
    setSelectedDatasetId(id);
    setMaterializeTargetId(null);
    setPreviewOffset(0);
    setSelectedProfileId(null);
    runProfileMutation.reset();
  };

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-[20px] font-semibold tracking-tight text-[var(--text-primary)]">
            Datasets &amp; Profiling
          </h1>
          <p className="mt-0.5 text-[13px] text-[var(--text-secondary)]">
            Provisional workspace (Part 6.1): ingest immutable CSV/XLSX snapshots, materialize
            canonical Parquet, preview rows, inspect schemas, and run data profiles.
          </p>
        </div>
        <div className="flex items-center gap-2">
          <Button
            type="button"
            variant="secondary"
            onClick={() => void registryQuery.refetch()}
            disabled={registryQuery.isFetching}
          >
            <RefreshCw
              className={cn("h-3.5 w-3.5", registryQuery.isFetching && "animate-spin")}
              aria-hidden="true"
            />
            Refresh
          </Button>
          <Button type="button" onClick={() => { setUploadOpen(true); }}>
            <Upload className="h-3.5 w-3.5" aria-hidden="true" />
            Upload Dataset
          </Button>
        </div>
      </div>

      {registryQuery.isError && (
        <InlineAlert tone="error" title="Could not load datasets">
          {registryQuery.error.message}
        </InlineAlert>
      )}

      <div className="grid gap-4 lg:grid-cols-[300px_minmax(0,1fr)]">
        {/* Left Pane: Dataset Registry */}
        <SectionPanel className="flex flex-col overflow-hidden">
          <div className="border-b border-[var(--border-subtle)] p-3">
            <label htmlFor="lh-dataset-search" className="sr-only">
              Filter datasets
            </label>
            <div className="relative">
              <Search
                className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-[var(--text-secondary)]"
                aria-hidden="true"
              />
              <input
                id="lh-dataset-search"
                type="search"
                value={search}
                onChange={(e) => {
                  setSearch(e.target.value);
                }}
                placeholder="Filter datasets..."
                className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-canvas)] py-1.5 pr-2.5 pl-8 text-[13px] text-[var(--text-primary)] placeholder:text-[var(--text-secondary)] focus-visible:outline-2 focus-visible:outline-[var(--accent-primary)]"
              />
            </div>
          </div>

          <div className="max-h-[600px] overflow-y-auto p-2">
            {registryQuery.isLoading && (
              <div className="space-y-2 p-1">
                <Skeleton className="h-14 w-full" />
                <Skeleton className="h-14 w-full" />
                <Skeleton className="h-14 w-full" />
              </div>
            )}

            {!registryQuery.isLoading && filteredDatasets.length === 0 && (
              <div className="px-3 py-8 text-center">
                <Database
                  className="mx-auto h-6 w-6 text-[var(--text-secondary)]"
                  aria-hidden="true"
                />
                <p className="mt-2 text-[13px] font-medium text-[var(--text-primary)]">
                  {datasets.length === 0 ? "No datasets yet" : "No matching datasets"}
                </p>
                <p className="mt-1 text-[12px] text-[var(--text-secondary)]">
                  {datasets.length === 0
                    ? "Upload a CSV or XLSX file to create your first immutable source snapshot."
                    : "Try a different filter term."}
                </p>
              </div>
            )}

            <ul className="space-y-1" aria-label="Dataset registry">
              {filteredDatasets.map((ds) => {
                const isSelected = ds.dataset_id === activeDatasetId;
                return (
                  <li key={ds.dataset_id}>
                    <button
                      type="button"
                      onClick={() => {
                        handleSelectDataset(ds.dataset_id);
                      }}
                      aria-current={isSelected ? "true" : undefined}
                      className={cn(
                        "w-full rounded-[6px] border px-3 py-2.5 text-left transition-colors focus-visible:outline-2 focus-visible:outline-[var(--accent-primary)]",
                        isSelected
                          ? "border-[var(--accent-primary)] bg-[var(--bg-surface-subtle)]"
                          : "border-transparent hover:bg-[var(--bg-canvas)]",
                      )}
                    >
                      <div className="flex items-center justify-between gap-2">
                        <span className="truncate text-[13px] font-medium text-[var(--text-primary)]">
                          {ds.name}
                        </span>
                        {ds.latest_source_snapshot && (
                          <span className="shrink-0 rounded-[4px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] px-1.5 py-0.5 font-mono text-[10px] uppercase text-[var(--text-secondary)]">
                            {ds.latest_source_snapshot.source_format}
                          </span>
                        )}
                      </div>
                      <div className="mt-1.5 flex flex-wrap items-center justify-between gap-1.5">
                        <StatusBadge
                          tone={processingTone(ds.latest_source_processing_status)}
                          label={ds.latest_source_processing_status.replaceAll("_", " ")}
                        />
                        <span className="text-[11px] text-[var(--text-secondary)]">
                          {ds.snapshot_count} snap{ds.snapshot_count === 1 ? "" : "s"}
                        </span>
                      </div>
                    </button>
                  </li>
                );
              })}
            </ul>
          </div>
        </SectionPanel>

        {/* Right Pane: Selected Dataset Detail & Tabs */}
        <SectionPanel className="min-w-0 p-4">
          {!activeDatasetId && (
            <div className="flex min-h-[280px] flex-col items-center justify-center text-center">
              <Table2 className="h-8 w-8 text-[var(--text-secondary)]" aria-hidden="true" />
              <p className="mt-3 text-[14px] font-medium text-[var(--text-primary)]">
                Select or upload a dataset
              </p>
              <p className="mt-1 max-w-sm text-[13px] text-[var(--text-secondary)]">
                Inspect immutable snapshots, materialize canonical Parquet, preview values, and
                review aggregate data profiles.
              </p>
            </div>
          )}

          {activeDatasetId && detailQuery.isLoading && (
            <div className="space-y-3">
              <Skeleton className="h-7 w-1/3" />
              <Skeleton className="h-5 w-1/2" />
              <Skeleton className="h-40 w-full" />
            </div>
          )}

          {activeDatasetId && detailQuery.isError && (
            <InlineAlert tone="error" title="Could not load dataset detail">
              {detailQuery.error.message}
            </InlineAlert>
          )}

          {detail && (
            <div className="space-y-4">
              {/* Header */}
              <div className="flex flex-wrap items-start justify-between gap-3 border-b border-[var(--border-subtle)] pb-3">
                <div className="min-w-0">
                  <h2 className="truncate text-[17px] font-semibold text-[var(--text-primary)]">
                    {detail.name}
                  </h2>
                  <p className="mt-0.5 font-mono text-[11px] text-[var(--text-secondary)]">
                    {detail.dataset_id}
                  </p>
                  <div className="mt-2 flex flex-wrap items-center gap-2">
                    <StatusBadge
                      tone={processingTone(detail.latest_source_processing_status)}
                      label={detail.latest_source_processing_status.replaceAll("_", " ")}
                    />
                    <StatusBadge
                      tone={integrityTone(detail.latest_source_integrity_status)}
                      label={`source: ${detail.latest_source_integrity_status.replaceAll("_", " ")}`}
                    />
                    {detail.latest_successful_materialization && (
                      <span className="text-[12px] text-[var(--text-secondary)]">
                        {detail.latest_successful_materialization.row_count.toLocaleString()} rows ×{" "}
                        {detail.latest_successful_materialization.column_count} cols
                      </span>
                    )}
                  </div>
                </div>
                <Button
                  type="button"
                  variant="secondary"
                  onClick={() => {
                    setDeleteOpen(true);
                  }}
                  className="border-[var(--status-error-border)] text-[var(--status-error-fg)] hover:bg-[var(--status-error-bg)]"
                >
                  <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
                  Delete Dataset
                </Button>
              </div>

              {/* Tabs */}
              <div
                role="tablist"
                aria-label="Dataset workspace sections"
                className="flex flex-wrap gap-1 border-b border-[var(--border-subtle)]"
              >
                {(
                  [
                    ["snapshots", "Snapshots"],
                    ["preview", "Preview"],
                    ["schema", "Schema"],
                    ["profiling", "Profiling"],
                  ] as const
                ).map(([key, label]) => (
                  <button
                    key={key}
                    type="button"
                    role="tab"
                    aria-selected={activeTab === key}
                    onClick={() => {
                      setActiveTab(key);
                    }}
                    className={cn(
                      "border-b-2 px-3 py-2 text-[13px] font-medium transition-colors focus-visible:outline-2 focus-visible:outline-[var(--accent-primary)]",
                      activeTab === key
                        ? "border-[var(--accent-primary)] text-[var(--text-primary)]"
                        : "border-transparent text-[var(--text-secondary)] hover:text-[var(--text-primary)]",
                    )}
                  >
                    {label}
                  </button>
                ))}
              </div>

              {/* Tab: Snapshots & Materialize */}
              {activeTab === "snapshots" && (
                <div role="tabpanel" className="space-y-3">
                  {snapshotsQuery.isLoading && <Skeleton className="h-24 w-full" />}
                  {snapshotsQuery.isError && (
                    <InlineAlert tone="error" title="Could not load snapshots">
                      {snapshotsQuery.error.message}
                    </InlineAlert>
                  )}
                  {snapshotsQuery.data?.data.items.map((snap) => (
                    <div
                      key={snap.snapshot_id}
                      className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] p-3"
                    >
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <div className="min-w-0">
                          <div className="flex items-center gap-2">
                            <span className="truncate font-mono text-[13px] font-medium text-[var(--text-primary)]">
                              {snap.original_filename}
                            </span>
                            <span className="rounded-[4px] border border-[var(--border-subtle)] px-1.5 py-0.5 font-mono text-[10px] uppercase text-[var(--text-secondary)]">
                              {snap.source_format}
                            </span>
                          </div>
                          <p className="mt-0.5 text-[12px] text-[var(--text-secondary)]">
                            {formatBytes(snap.byte_size)} · SHA-256{" "}
                            <span className="font-mono">{snap.sha256_hex.slice(0, 12)}…</span>
                          </p>
                        </div>
                        <div className="flex items-center gap-2">
                          <StatusBadge
                            tone={processingTone(snap.processing_status)}
                            label={snap.processing_status.replaceAll("_", " ")}
                          />
                          <Button
                            type="button"
                            variant="secondary"
                            onClick={() => {
                              setMaterializeTargetId(
                                materializeTargetId === snap.snapshot_id ? null : snap.snapshot_id,
                              );
                            }}
                          >
                            {snap.processing_status === "materialized"
                              ? "Re-materialize"
                              : "Materialize"}
                          </Button>
                        </div>
                      </div>
                      {materializeTargetId === snap.snapshot_id && (
                        <MaterializePanel
                          snapshot={snap}
                          onMaterialized={() => {
                            setMaterializeTargetId(null);
                          }}
                        />
                      )}
                    </div>
                  ))}
                </div>
              )}

              {/* Tab: Bounded Preview */}
              {activeTab === "preview" && (
                <div role="tabpanel" className="space-y-3">
                  {!activeMatId && (
                    <InlineAlert tone="info" title="No materialized data yet">
                      Materialize a source snapshot first to preview canonical rows.
                    </InlineAlert>
                  )}
                  {activeMatId && previewQuery.isLoading && <Skeleton className="h-48 w-full" />}
                  {activeMatId && previewQuery.isError && (
                    <InlineAlert tone="error" title="Preview failed">
                      {previewQuery.error.message}
                    </InlineAlert>
                  )}
                  {previewQuery.data && (
                    <>
                      <div className="flex flex-wrap items-center justify-between gap-2 text-[12px] text-[var(--text-secondary)]">
                        <span>
                          Showing rows {previewQuery.data.data.offset + 1}–
                          {previewQuery.data.data.offset + previewQuery.data.data.returned_rows} of{" "}
                          {previewQuery.data.data.total_rows.toLocaleString()} (Level 2 checksum
                          verified)
                        </span>
                        <div className="flex items-center gap-2">
                          <Button
                            type="button"
                            variant="secondary"
                            disabled={previewOffset === 0 || previewQuery.isFetching}
                            onClick={() => {
                              setPreviewOffset((prev) => Math.max(0, prev - previewLimit));
                            }}
                          >
                            Previous
                          </Button>
                          <Button
                            type="button"
                            variant="secondary"
                            disabled={!previewQuery.data.data.has_more || previewQuery.isFetching}
                            onClick={() => {
                              setPreviewOffset(
                                previewQuery.data.data.next_offset ?? previewOffset + previewLimit,
                              );
                            }}
                          >
                            Next
                          </Button>
                        </div>
                      </div>
                      <div className="overflow-x-auto rounded-[6px] border border-[var(--border-subtle)]">
                        <table className="w-full border-collapse text-left text-[12px]">
                          <thead className="bg-[var(--bg-canvas)] text-[var(--text-secondary)]">
                            <tr>
                              <th className="border-b border-[var(--border-subtle)] px-2.5 py-2 font-mono font-medium">
                                #
                              </th>
                              {previewQuery.data.data.selected_columns.map((col) => (
                                <th
                                  key={col.position}
                                  className="border-b border-[var(--border-subtle)] px-2.5 py-2 font-medium whitespace-nowrap"
                                >
                                  {col.name}
                                </th>
                              ))}
                            </tr>
                          </thead>
                          <tbody className="divide-y divide-[var(--border-subtle)] font-mono">
                            {previewQuery.data.data.rows.map((row) => (
                              <tr key={row.canonical_row_index}>
                                <td className="px-2.5 py-1.5 text-[var(--text-secondary)]">
                                  {row.canonical_row_index + 1}
                                </td>
                                {row.values.map((val, cIdx) => (
                                  <td
                                    key={cIdx}
                                    className="max-w-[260px] truncate px-2.5 py-1.5 text-[var(--text-primary)]"
                                  >
                                    {val === null ? (
                                      <span className="italic text-[var(--text-secondary)]">
                                        null
                                      </span>
                                    ) : val === "" ? (
                                      <span className="rounded-[3px] border border-[var(--border-subtle)] px-1 text-[10px] text-[var(--text-secondary)]">
                                        empty
                                      </span>
                                    ) : (
                                      val
                                    )}
                                  </td>
                                ))}
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                      {previewQuery.data.data.truncated_cells.length > 0 && (
                        <p className="text-[11px] text-[var(--text-secondary)]">
                          {previewQuery.data.data.truncated_cells.length} cell(s) truncated for
                          preview display only; canonical Parquet remains unmodified.
                        </p>
                      )}
                    </>
                  )}
                </div>
              )}

              {/* Tab: Schema */}
              {activeTab === "schema" && (
                <div role="tabpanel" className="space-y-3">
                  {!activeMatId && (
                    <InlineAlert tone="info" title="No materialized schema yet">
                      Materialize a source snapshot first to inspect its canonical schema.
                    </InlineAlert>
                  )}
                  {activeMatId && schemaQuery.isLoading && <Skeleton className="h-36 w-full" />}
                  {activeMatId && schemaQuery.isError && (
                    <InlineAlert tone="error" title="Could not load schema">
                      {schemaQuery.error.message}
                    </InlineAlert>
                  )}
                  {schemaQuery.data && (
                    <>
                      <p className="font-mono text-[11px] text-[var(--text-secondary)]">
                        Fingerprint: {schemaQuery.data.data.schema_fingerprint}
                      </p>
                      <div className="overflow-x-auto rounded-[6px] border border-[var(--border-subtle)]">
                        <table className="w-full border-collapse text-left text-[12px]">
                          <thead className="bg-[var(--bg-canvas)] text-[var(--text-secondary)]">
                            <tr>
                              <th className="border-b border-[var(--border-subtle)] px-2.5 py-2">
                                Pos
                              </th>
                              <th className="border-b border-[var(--border-subtle)] px-2.5 py-2">
                                Column
                              </th>
                              <th className="border-b border-[var(--border-subtle)] px-2.5 py-2">
                                Source Ref
                              </th>
                              <th className="border-b border-[var(--border-subtle)] px-2.5 py-2">
                                Type
                              </th>
                              <th className="border-b border-[var(--border-subtle)] px-2.5 py-2">
                                Nullable
                              </th>
                            </tr>
                          </thead>
                          <tbody className="divide-y divide-[var(--border-subtle)]">
                            {schemaQuery.data.data.columns.map((col) => (
                              <tr key={col.position}>
                                <td className="px-2.5 py-1.5 font-mono text-[var(--text-secondary)]">
                                  {col.position}
                                </td>
                                <td className="px-2.5 py-1.5 font-mono font-medium text-[var(--text-primary)]">
                                  {col.name}
                                </td>
                                <td className="px-2.5 py-1.5 font-mono text-[var(--text-secondary)]">
                                  {col.source_column_ref}
                                </td>
                                <td className="px-2.5 py-1.5 font-mono text-[var(--text-primary)]">
                                  {col.dtype}
                                </td>
                                <td className="px-2.5 py-1.5 text-[var(--text-secondary)]">
                                  {col.nullable ? "Yes" : "No"}
                                </td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    </>
                  )}
                </div>
              )}

              {/* Tab: Profiling */}
              {activeTab === "profiling" && (
                <div role="tabpanel" className="space-y-3">
                  {!activeMatId && (
                    <InlineAlert tone="info" title="No materialized data yet">
                      Materialize a source snapshot first to run data profiling.
                    </InlineAlert>
                  )}
                  {activeMatId && (
                    <>
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <div className="flex items-center gap-2">
                          <span className="text-[13px] font-medium text-[var(--text-primary)]">
                            Profile Runs ({profileItems.length})
                          </span>
                        </div>
                        <Button
                          type="button"
                          onClick={() => {
                            runProfileMutation.mutate(activeMatId, {
                              onSuccess: (res) => {
                                setSelectedProfileId(res.data.profile_id);
                              },
                            });
                          }}
                          disabled={runProfileMutation.isPending}
                        >
                          <Play className="h-3.5 w-3.5" aria-hidden="true" />
                          {runProfileMutation.isPending ? "Profiling..." : "Run Profile"}
                        </Button>
                      </div>

                      {runProfileMutation.isError && (
                        <InlineAlert tone="error" title="Profiling failed">
                          {runProfileMutation.error.message}
                        </InlineAlert>
                      )}

                      {profilesQuery.isLoading && <Skeleton className="h-24 w-full" />}
                      {profileItems.length > 0 && (
                        <div className="flex flex-wrap gap-1.5">
                          {profileItems.map((item) => (
                            <button
                              key={item.profile_id}
                              type="button"
                              onClick={() => {
                                setSelectedProfileId(item.profile_id);
                              }}
                              className={cn(
                                "rounded-[4px] border px-2 py-1 font-mono text-[11px] focus-visible:outline-2 focus-visible:outline-[var(--accent-primary)]",
                                item.profile_id === activeProfileId
                                  ? "border-[var(--accent-primary)] bg-[var(--bg-surface-subtle)] text-[var(--text-primary)]"
                                  : "border-[var(--border-subtle)] text-[var(--text-secondary)] hover:bg-[var(--bg-canvas)]",
                              )}
                            >
                              {item.profile_id} ({item.algorithm_version})
                            </button>
                          ))}
                        </div>
                      )}

                      {profileDetailQuery.isLoading && <Skeleton className="h-36 w-full" />}
                      {profileDetailQuery.data && (
                        <div className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-canvas)] p-3">
                          <div className="mb-2 flex flex-wrap items-center justify-between gap-2 text-[12px]">
                            <span className="font-mono font-medium text-[var(--text-primary)]">
                              {profileDetailQuery.data.data.profile_id}
                            </span>
                            <span className="text-[var(--text-secondary)]">
                              Algorithm: {profileDetailQuery.data.data.algorithm_version} · Schema:{" "}
                              {profileDetailQuery.data.data.result_schema_version}
                            </span>
                          </div>
                          <pre className="max-h-[340px] overflow-auto rounded-[4px] border border-[var(--border-subtle)] bg-[var(--bg-surface)] p-3 font-mono text-[11px] text-[var(--text-primary)]">
                            {JSON.stringify(profileDetailQuery.data.data.profile, null, 2)}
                          </pre>
                        </div>
                      )}

                      {activeProfileId && (
                        <div className="space-y-2 border-t border-[var(--border-subtle)] pt-3">
                          <div className="flex flex-wrap items-center justify-between gap-2">
                            <span className="text-[13px] font-medium text-[var(--text-primary)]">
                              Quality Assessments ({assessmentsQuery.data?.data.items.length ?? 0})
                            </span>
                            <Button
                              type="button"
                              variant="secondary"
                              onClick={() => {
                                runAssessmentMutation.mutate(activeProfileId);
                              }}
                              disabled={runAssessmentMutation.isPending}
                            >
                              <Play className="h-3.5 w-3.5" aria-hidden="true" />
                              {runAssessmentMutation.isPending
                                ? "Assessing..."
                                : "Run Observation Assessment"}
                            </Button>
                          </div>

                          {runAssessmentMutation.isError && (
                            <InlineAlert tone="error" title="Assessment failed">
                              {runAssessmentMutation.error.message}
                            </InlineAlert>
                          )}
                          {assessmentsQuery.isLoading && <Skeleton className="h-14 w-full" />}
                          {assessmentsQuery.isError && (
                            <InlineAlert tone="error" title="Could not load assessments">
                              {assessmentsQuery.error.message}
                            </InlineAlert>
                          )}
                          {!assessmentsQuery.isLoading &&
                            !assessmentsQuery.isError &&
                            (assessmentsQuery.data?.data.items.length ?? 0) === 0 && (
                              <p className="text-[12px] text-[var(--text-secondary)]">
                                No quality assessments recorded for this profile yet.
                              </p>
                            )}
                          {assessmentsQuery.data?.data.items.map((item) => (
                            <div
                              key={item.assessment_id}
                              className="flex flex-wrap items-center justify-between gap-2 rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-canvas)] px-3 py-2 text-[12px]"
                            >
                              <div className="min-w-0">
                                <span className="font-mono font-medium text-[var(--text-primary)]">
                                  {item.assessment_id}
                                </span>
                                <span className="ml-2 text-[var(--text-secondary)]">
                                  {item.observation_count} observation
                                  {item.observation_count === 1 ? "" : "s"} · {item.passed_rules}{" "}
                                  passed · {item.failed_rules} failed
                                </span>
                              </div>
                              <StatusBadge
                                tone={
                                  item.critical_failed_rules > 0
                                    ? "error"
                                    : item.failed_rules > 0
                                      ? "warning"
                                      : item.is_observation_only
                                        ? "muted"
                                        : "success"
                                }
                                label={item.overall_outcome.replaceAll("_", " ")}
                              />
                            </div>
                          ))}
                        </div>
                      )}
                    </>
                  )}
                </div>
              )}
            </div>
          )}
        </SectionPanel>
      </div>

      <DatasetUploadDialog
        open={uploadOpen}
        onOpenChange={setUploadOpen}
        onUploaded={(dsId, snapId) => {
          setSelectedDatasetId(dsId);
          setActiveTab("snapshots");
          setMaterializeTargetId(snapId);
        }}
      />

      <DatasetDeletionDialog
        datasetId={activeDatasetId}
        datasetName={detail?.name ?? "Dataset"}
        open={deleteOpen}
        onOpenChange={setDeleteOpen}
        onDeleted={() => {
          setSelectedDatasetId(null);
          setMaterializeTargetId(null);
          setPreviewOffset(0);
          setSelectedProfileId(null);
        }}
      />
    </div>
  );
}
