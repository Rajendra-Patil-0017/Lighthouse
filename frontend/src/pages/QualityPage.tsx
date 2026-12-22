import { useState } from "react";
import { BarChart3, Download, RefreshCw } from "lucide-react";
import { InlineAlert } from "@/components/states/StatePrimitives";
import { Button } from "@/components/ui/Button";
import { SectionPanel, Skeleton, StatusBadge } from "@/components/ui/Primitives";
import {
  useDatasetsRegistry,
  useDatasetSnapshots,
  useProfileAssessments,
  useProfilingHistory,
  useQualityAssessmentObservations,
  useQualityAssessmentOutcomes,
  useQualityAssessmentSummary,
} from "@/features/datasets/useDatasets";
import { LighthouseApiError } from "@/lib/api/client";
import { buildCsvDocument, triggerBrowserDownload } from "@/lib/exportUtils";

function formatErr(err: unknown): string {
  if (err instanceof LighthouseApiError) {
    return err.errorCode ? `${err.errorCode}: ${err.message}` : err.message;
  }
  return err instanceof Error ? err.message : "Request failed.";
}

export function QualityPage() {
  const datasetsQuery = useDatasetsRegistry();
  const [selectedDatasetId, setSelectedDatasetId] = useState("");
  const snapshotsQuery = useDatasetSnapshots(selectedDatasetId || null);
  const [selectedMatId, setSelectedMatId] = useState("");
  const profilesQuery = useProfilingHistory(selectedMatId || null);
  const [selectedProfileId, setSelectedProfileId] = useState("");
  const assessmentsQuery = useProfileAssessments(selectedProfileId || null);
  const [selectedAssessmentId, setSelectedAssessmentId] = useState("");

  // Observation filters & pagination
  const [obsOffset, setObsOffset] = useState(0);
  const [obsScope, setObsScope] = useState("");
  const [obsAvailability, setObsAvailability] = useState("");
  const [obsColumn, setObsColumn] = useState("");

  // Outcome filters & pagination
  const [outOffset, setOutOffset] = useState(0);
  const [outStatus, setOutStatus] = useState("");
  const [outSeverity, setOutSeverity] = useState("");

  const summaryQuery = useQualityAssessmentSummary(selectedAssessmentId || null);
  const obsQuery = useQualityAssessmentObservations({
    assessmentId: selectedAssessmentId || null,
    limit: 25,
    offset: obsOffset,
    scope: obsScope,
    availability: obsAvailability,
    columnName: obsColumn,
  });
  const outQuery = useQualityAssessmentOutcomes({
    assessmentId: selectedAssessmentId || null,
    limit: 25,
    offset: outOffset,
    status: outStatus,
    severity: outSeverity,
  });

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

  const summary = summaryQuery.data?.data ?? null;
  const obs = obsQuery.data?.data ?? null;
  const out = outQuery.data?.data ?? null;
  const isObsOnly = summary?.outcome_conditions.is_observation_only ?? false;

  const obsIsPartial = Boolean(obs && (obs.has_more || obs.response_budget_limited));
  const outIsPartial = Boolean(out && (out.has_more || out.response_budget_limited));

  const exportSummaryJson = () => {
    if (!summary) return;
    const payload = {
      export_scope: "assessment_summary",
      is_partial: false,
      exported_at_utc: new Date().toISOString(),
      assessment: summary,
    };
    triggerBrowserDownload(
      `lighthouse-assessment-summary-${summary.assessment_id}.json`,
      JSON.stringify(payload, null, 2),
      "application/json;charset=utf-8",
    );
  };

  const exportSummaryCsv = () => {
    if (!summary) return;
    const headers = [
      "assessment_id",
      "profile_id",
      "dataset_id",
      "materialization_id",
      "is_observation_only",
      "overall_outcome",
      "total_configured_rules",
      "passed_rules",
      "failed_rules",
      "unevaluated_rules",
      "critical_failed_rules",
      "critical_unevaluated_rules",
      "observation_count",
      "assessment_result_sha256",
      "created_at_utc",
    ];
    const row = [
      summary.assessment_id,
      summary.profile_id,
      summary.dataset_id,
      summary.materialization_id,
      summary.outcome_conditions.is_observation_only,
      summary.summary.overall_outcome,
      summary.summary.total_configured_rules,
      summary.summary.passed_rules,
      summary.summary.failed_rules,
      summary.summary.unevaluated_rules,
      summary.summary.critical_failed_rules,
      summary.summary.critical_unevaluated_rules,
      summary.observation_count,
      summary.assessment_result_sha256,
      summary.created_at_utc,
    ];
    const csv = buildCsvDocument(headers, [row], [
      `export_scope=assessment_summary`,
      `assessment_id=${summary.assessment_id}`,
      `is_partial=false`,
    ]);
    triggerBrowserDownload(
      `lighthouse-assessment-summary-${summary.assessment_id}.csv`,
      csv,
      "text/csv;charset=utf-8",
    );
  };

  const exportObservationsJson = () => {
    if (!obs || !summary) return;
    const payload = {
      export_scope: "currently_loaded_observations",
      assessment_id: obs.assessment_id,
      profile_id: obs.profile_id,
      is_observation_only: summary.outcome_conditions.is_observation_only,
      overall_outcome: summary.summary.overall_outcome,
      assessment_result_sha256: summary.assessment_result_sha256,
      is_partial: obsIsPartial,
      has_more: obs.has_more,
      response_budget_limited: obs.response_budget_limited,
      returned_count: obs.returned_count,
      total_count: obs.total_count,
      unfiltered_total_count: obs.unfiltered_total_count,
      offset: obs.offset,
      items: obs.items,
    };
    triggerBrowserDownload(
      `lighthouse-observations-${obs.assessment_id}-offset-${String(obs.offset)}.json`,
      JSON.stringify(payload, null, 2),
      "application/json;charset=utf-8",
    );
  };

  const exportObservationsCsv = () => {
    if (!obs || !summary) return;
    const headers = [
      "assessment_id",
      "profile_id",
      "metric_id",
      "scope",
      "column_name",
      "population",
      "unit",
      "availability",
      "count_value",
      "numerator",
      "denominator",
      "explanation_code",
    ];
    const rows = obs.items.map((item) => [
      obs.assessment_id,
      obs.profile_id,
      item.metric_id,
      item.scope,
      item.column_name,
      item.population,
      item.unit,
      item.availability,
      item.count_value,
      item.numerator,
      item.denominator,
      item.explanation_code,
    ]);
    const csv = buildCsvDocument(headers, rows, [
      `export_scope=currently_loaded_observations`,
      `assessment_id=${obs.assessment_id}`,
      `profile_id=${obs.profile_id}`,
      `is_observation_only=${String(summary.outcome_conditions.is_observation_only)}`,
      `assessment_result_sha256=${summary.assessment_result_sha256}`,
      `is_partial=${String(obsIsPartial)}`,
      `returned_count=${String(obs.returned_count)}`,
      `total_count=${String(obs.total_count)}`,
      `has_more=${String(obs.has_more)}`,
      `response_budget_limited=${String(obs.response_budget_limited)}`,
    ]);
    triggerBrowserDownload(
      `lighthouse-observations-${obs.assessment_id}-offset-${String(obs.offset)}.csv`,
      csv,
      "text/csv;charset=utf-8",
    );
  };

  const exportOutcomesJson = () => {
    if (!out || !summary) return;
    const payload = {
      export_scope: "currently_loaded_rule_outcomes",
      assessment_id: out.assessment_id,
      profile_id: out.profile_id,
      is_observation_only: summary.outcome_conditions.is_observation_only,
      overall_outcome: summary.summary.overall_outcome,
      assessment_result_sha256: summary.assessment_result_sha256,
      is_partial: outIsPartial,
      has_more: out.has_more,
      response_budget_limited: out.response_budget_limited,
      returned_count: out.returned_count,
      total_count: out.total_count,
      unfiltered_total_count: out.unfiltered_total_count,
      offset: out.offset,
      items: out.items,
    };
    triggerBrowserDownload(
      `lighthouse-outcomes-${out.assessment_id}-offset-${String(out.offset)}.json`,
      JSON.stringify(payload, null, 2),
      "application/json;charset=utf-8",
    );
  };

  const exportOutcomesCsv = () => {
    if (!out || !summary) return;
    const headers = [
      "assessment_id",
      "profile_id",
      "rule_id",
      "metric_id",
      "scope",
      "column_name",
      "operator",
      "expected_threshold",
      "status",
      "severity",
      "reason_code",
      "explanation",
    ];
    const rows = out.items.map((item) => [
      out.assessment_id,
      out.profile_id,
      item.rule_id,
      item.metric_id,
      item.scope,
      item.column_name,
      item.operator,
      item.expected_threshold,
      item.status,
      item.severity,
      item.reason_code,
      item.explanation,
    ]);
    const csv = buildCsvDocument(headers, rows, [
      `export_scope=currently_loaded_rule_outcomes`,
      `assessment_id=${out.assessment_id}`,
      `profile_id=${out.profile_id}`,
      `is_observation_only=${String(summary.outcome_conditions.is_observation_only)}`,
      `assessment_result_sha256=${summary.assessment_result_sha256}`,
      `is_partial=${String(outIsPartial)}`,
      `returned_count=${String(out.returned_count)}`,
      `total_count=${String(out.total_count)}`,
      `has_more=${String(out.has_more)}`,
      `response_budget_limited=${String(out.response_budget_limited)}`,
    ]);
    triggerBrowserDownload(
      `lighthouse-outcomes-${out.assessment_id}-offset-${String(out.offset)}.csv`,
      csv,
      "text/csv;charset=utf-8",
    );
  };

  const totalRules = summary?.summary.total_configured_rules ?? 0;
  const passedPct = totalRules > 0 ? Math.round(((summary?.summary.passed_rules ?? 0) / totalRules) * 100) : 0;
  const failedPct = totalRules > 0 ? Math.round(((summary?.summary.failed_rules ?? 0) / totalRules) * 100) : 0;
  const unevalPct = totalRules > 0 ? Math.max(0, 100 - passedPct - failedPct) : 0;

  return (
    <div className="space-y-4">
      <div>
        <h1 className="text-[20px] font-semibold tracking-[-0.02em] text-[var(--text-primary)]">
          Quality Dashboard
        </h1>
        <p className="text-[13px] text-[var(--text-secondary)]">
          Provisional workspace · Inspect verified profile quality assessments, observations, rule
          outcomes, and safe client-side exports.
        </p>
      </div>

      {/* Capability Boundary Notice */}
      <InlineAlert tone="info" title="Scope & Capability Boundaries">
        Cross-dataset historical trends, global quality scores, persisted pipeline execution
        history, quarantine browsing, and server-side PDF/XLSX exports are not implemented in the
        backend. Pipeline quality-contract results remain separate inside the Pipelines workspace.
      </InlineAlert>

      {/* Selector Chain */}
      <SectionPanel className="grid gap-3 p-4 sm:grid-cols-2 lg:grid-cols-4">
        <label className="block space-y-1">
          <span className="text-[12px] font-medium text-[var(--text-secondary)]">Dataset</span>
          <select
            aria-label="Select dataset"
            value={selectedDatasetId}
            onChange={(e) => {
              setSelectedDatasetId(e.target.value);
              setSelectedMatId("");
              setSelectedProfileId("");
              setSelectedAssessmentId("");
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
              setSelectedProfileId("");
              setSelectedAssessmentId("");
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

        <label className="block space-y-1">
          <span className="text-[12px] font-medium text-[var(--text-secondary)]">Profile</span>
          <select
            aria-label="Select profile"
            value={selectedProfileId}
            onChange={(e) => {
              setSelectedProfileId(e.target.value);
              setSelectedAssessmentId("");
            }}
            disabled={!selectedMatId}
            className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2.5 py-2 font-mono text-[12px] text-[var(--text-primary)]"
          >
            <option value="">Choose profile...</option>
            {(profilesQuery.data?.data.items ?? []).map((p) => (
              <option key={p.profile_id} value={p.profile_id}>
                {p.profile_id}
              </option>
            ))}
          </select>
        </label>

        <label className="block space-y-1">
          <span className="text-[12px] font-medium text-[var(--text-secondary)]">Assessment</span>
          <select
            aria-label="Select assessment"
            value={selectedAssessmentId}
            onChange={(e) => {
              setSelectedAssessmentId(e.target.value);
              setObsOffset(0);
              setOutOffset(0);
            }}
            disabled={!selectedProfileId}
            className="w-full rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2.5 py-2 font-mono text-[12px] text-[var(--text-primary)]"
          >
            <option value="">Choose assessment...</option>
            {(assessmentsQuery.data?.data.items ?? []).map((a) => (
              <option key={a.assessment_id} value={a.assessment_id}>
                {a.assessment_id} ({a.is_observation_only ? "observation-only" : a.overall_outcome})
              </option>
            ))}
          </select>
        </label>
      </SectionPanel>

      {/* Dataset/Profile Empty or Error States */}
      {datasetsQuery.error && (
        <InlineAlert
          tone="error"
          title="Could not load datasets"
          action={
            <Button
              variant="secondary"
              size="sm"
              type="button"
              onClick={() => {
                void datasetsQuery.refetch();
              }}
            >
              <RefreshCw className="h-3.5 w-3.5" /> Retry
            </Button>
          }
        >
          {formatErr(datasetsQuery.error)}
        </InlineAlert>
      )}
      {!datasetsQuery.isLoading &&
        !datasetsQuery.error &&
        (datasetsQuery.data?.data.items.length ?? 0) === 0 && (
          <SectionPanel className="p-8 text-center">
            <BarChart3 className="mx-auto h-6 w-6 text-[var(--text-secondary)] opacity-60" />
            <p className="mt-2 text-[14px] font-medium text-[var(--text-primary)]">
              No datasets available
            </p>
            <p className="mt-1 text-[12px] text-[var(--text-secondary)]">
              Ingest, materialize, profile, and assess a dataset in the Datasets workspace first.
            </p>
          </SectionPanel>
        )}
      {selectedMatId &&
        !profilesQuery.isLoading &&
        (profilesQuery.data?.data.items.length ?? 0) === 0 && (
          <InlineAlert tone="warning" title="No profiles for this materialization">
            Run a profile in the Datasets workspace before inspecting quality assessments.
          </InlineAlert>
        )}
      {selectedProfileId &&
        !assessmentsQuery.isLoading &&
        (assessmentsQuery.data?.data.items.length ?? 0) === 0 && (
          <InlineAlert tone="warning" title="No assessments for this profile">
            Run a quality assessment in the Datasets workspace first.
          </InlineAlert>
        )}

      {/* Selected Assessment Summary */}
      {selectedAssessmentId && summaryQuery.isLoading && (
        <SectionPanel className="p-4">
          <Skeleton className="h-28 w-full" />
        </SectionPanel>
      )}
      {selectedAssessmentId && summaryQuery.error && (
        <InlineAlert
          tone="error"
          title="Could not load assessment summary"
          action={
            <Button
              variant="secondary"
              size="sm"
              type="button"
              onClick={() => {
                void summaryQuery.refetch();
              }}
            >
              <RefreshCw className="h-3.5 w-3.5" /> Retry
            </Button>
          }
        >
          {formatErr(summaryQuery.error)}
        </InlineAlert>
      )}

      {summary && (
        <>
          <SectionPanel className="space-y-4 p-4">
            <div className="flex flex-wrap items-start justify-between gap-3">
              <div className="space-y-1">
                <div className="flex flex-wrap items-center gap-2">
                  <h2 className="font-mono text-[14px] font-semibold text-[var(--text-primary)]">
                    {summary.assessment_id}
                  </h2>
                  <StatusBadge
                    tone={
                      isObsOnly
                        ? "muted"
                        : summary.outcome_conditions.has_critical_failure
                          ? "error"
                          : summary.outcome_conditions.has_failed_expectations
                            ? "warning"
                            : "success"
                    }
                    label={summary.summary.overall_outcome}
                  />
                </div>
                <p className="text-[12px] text-[var(--text-secondary)]">
                  {isObsOnly
                    ? "Observation-only — no expectations configured."
                    : "Expectation-based quality assessment."}
                </p>
                <p className="break-all font-mono text-[11px] text-[var(--text-secondary)]">
                  Created: {summary.created_at_utc} · SHA-256: {summary.assessment_result_sha256}
                </p>
              </div>
              <div className="flex flex-wrap gap-2">
                <Button variant="secondary" size="sm" type="button" onClick={exportSummaryJson}>
                  <Download className="h-3.5 w-3.5" /> Export Summary JSON
                </Button>
                <Button variant="secondary" size="sm" type="button" onClick={exportSummaryCsv}>
                  <Download className="h-3.5 w-3.5" /> Export Summary CSV
                </Button>
              </div>
            </div>

            {isObsOnly ? (
              <div className="grid gap-3 sm:grid-cols-2">
                <div className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] p-3">
                  <p className="text-[11px] text-[var(--text-secondary)]">Mode</p>
                  <p className="mt-1 text-[13px] font-medium text-[var(--text-primary)]">
                    Observation-only
                  </p>
                </div>
                <div className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] p-3">
                  <p className="text-[11px] text-[var(--text-secondary)]">Observations</p>
                  <p className="mt-1 font-mono text-[16px] font-semibold text-[var(--text-primary)]">
                    {summary.observation_count}
                  </p>
                </div>
              </div>
            ) : (
              <div className="space-y-3">
                <div className="grid gap-2 sm:grid-cols-3 lg:grid-cols-6">
                  {[
                    { label: "Configured", value: summary.summary.total_configured_rules },
                    { label: "Passed", value: summary.summary.passed_rules },
                    { label: "Failed", value: summary.summary.failed_rules },
                    { label: "Unevaluated", value: summary.summary.unevaluated_rules },
                    { label: "Critical Failed", value: summary.summary.critical_failed_rules },
                    {
                      label: "Critical Uneval",
                      value: summary.summary.critical_unevaluated_rules,
                    },
                  ].map((stat) => (
                    <div
                      key={stat.label}
                      className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] p-2.5"
                    >
                      <p className="text-[11px] text-[var(--text-secondary)]">{stat.label}</p>
                      <p className="mt-0.5 font-mono text-[16px] font-semibold text-[var(--text-primary)]">
                        {stat.value}
                      </p>
                    </div>
                  ))}
                </div>
                {totalRules > 0 && (
                  <div className="space-y-1">
                    <div
                      className="flex h-2.5 w-full overflow-hidden rounded-full bg-[var(--bg-surface-subtle)]"
                      aria-label="Rule outcome distribution"
                    >
                      <div
                        className="bg-[var(--status-success-fg)]"
                        style={{ width: `${String(passedPct)}%` }}
                      />
                      <div
                        className="bg-[var(--status-error-fg)]"
                        style={{ width: `${String(failedPct)}%` }}
                      />
                      <div
                        className="bg-[var(--status-warning-fg)]"
                        style={{ width: `${String(unevalPct)}%` }}
                      />
                    </div>
                    <p className="text-[11px] text-[var(--text-secondary)]">
                      Passed: {passedPct}% · Failed: {failedPct}% · Unevaluated: {unevalPct}%
                    </p>
                  </div>
                )}
              </div>
            )}
          </SectionPanel>

          {/* Observations */}
          <SectionPanel className="space-y-3 p-4">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <h3 className="text-[14px] font-semibold text-[var(--text-primary)]">
                Observations {obs ? `(${String(obs.returned_count)} of ${String(obs.total_count)})` : ""}
              </h3>
              <div className="flex flex-wrap gap-2">
                <Button
                  variant="secondary"
                  size="sm"
                  type="button"
                  disabled={!obs}
                  onClick={exportObservationsJson}
                >
                  <Download className="h-3.5 w-3.5" /> Export Loaded Observations JSON
                </Button>
                <Button
                  variant="secondary"
                  size="sm"
                  type="button"
                  disabled={!obs}
                  onClick={exportObservationsCsv}
                >
                  <Download className="h-3.5 w-3.5" /> Export Loaded Observations CSV
                </Button>
              </div>
            </div>

            <div className="flex flex-wrap gap-2">
              <input
                type="text"
                placeholder="Filter scope..."
                aria-label="Filter observation scope"
                value={obsScope}
                onChange={(e) => {
                  setObsScope(e.target.value);
                  setObsOffset(0);
                }}
                className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2.5 py-1.5 text-[12px]"
              />
              <input
                type="text"
                placeholder="Filter availability..."
                aria-label="Filter observation availability"
                value={obsAvailability}
                onChange={(e) => {
                  setObsAvailability(e.target.value);
                  setObsOffset(0);
                }}
                className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2.5 py-1.5 text-[12px]"
              />
              <input
                type="text"
                placeholder="Filter column..."
                aria-label="Filter observation column"
                value={obsColumn}
                onChange={(e) => {
                  setObsColumn(e.target.value);
                  setObsOffset(0);
                }}
                className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2.5 py-1.5 font-mono text-[12px]"
              />
            </div>

            {obsIsPartial && (
              <InlineAlert tone="warning" title="Partial observations page">
                Showing {obs?.returned_count ?? 0} of {obs?.total_count ?? 0} matching observations
                {obs?.response_budget_limited ? " (response byte budget limited)." : "."} Exports
                contain only currently loaded rows and are marked partial.
              </InlineAlert>
            )}

            {obsQuery.isLoading && <Skeleton className="h-24 w-full" />}
            {obsQuery.error && (
              <InlineAlert tone="error" title="Could not load observations">
                {formatErr(obsQuery.error)}
              </InlineAlert>
            )}

            {obs && obs.items.length === 0 && (
              <p className="text-[12px] text-[var(--text-secondary)]">
                No observations match the current filter.
              </p>
            )}

            {obs && obs.items.length > 0 && (
              <div className="overflow-x-auto">
                <table className="w-full text-left text-[12px]">
                  <thead className="border-b border-[var(--border-subtle)] text-[var(--text-secondary)]">
                    <tr>
                      <th className="py-1.5 pr-3">Metric</th>
                      <th className="py-1.5 pr-3">Scope</th>
                      <th className="py-1.5 pr-3">Column</th>
                      <th className="py-1.5 pr-3">Availability</th>
                      <th className="py-1.5 pr-3">Value</th>
                    </tr>
                  </thead>
                  <tbody>
                    {obs.items.map((item, i) => (
                      <tr
                        key={`${item.metric_id}-${item.column_name ?? "ds"}-${String(i)}`}
                        className="border-b border-[var(--border-subtle)] last:border-0"
                      >
                        <td className="py-1.5 pr-3 font-mono">{item.metric_id}</td>
                        <td className="py-1.5 pr-3">{item.scope}</td>
                        <td className="py-1.5 pr-3 font-mono">{item.column_name ?? "—"}</td>
                        <td className="py-1.5 pr-3">{item.availability}</td>
                        <td className="py-1.5 pr-3 font-mono">
                          {item.count_value !== null
                            ? String(item.count_value)
                            : item.numerator !== null && item.denominator !== null
                              ? `${String(item.numerator)}/${String(item.denominator)}`
                              : item.explanation_code}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}

            {obs && (obs.offset > 0 || obs.has_more) && (
              <div className="flex items-center justify-end gap-2">
                <Button
                  variant="secondary"
                  size="sm"
                  type="button"
                  disabled={obs.offset === 0}
                  onClick={() => {
                    setObsOffset((o) => Math.max(0, o - obs.limit));
                  }}
                >
                  Previous
                </Button>
                <Button
                  variant="secondary"
                  size="sm"
                  type="button"
                  disabled={!obs.has_more || obs.next_offset === null}
                  onClick={() => {
                    if (obs.next_offset !== null) setObsOffset(obs.next_offset);
                  }}
                >
                  Next
                </Button>
              </div>
            )}
          </SectionPanel>

          {/* Rule Outcomes */}
          <SectionPanel className="space-y-3 p-4">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <h3 className="text-[14px] font-semibold text-[var(--text-primary)]">
                Rule Outcomes {out ? `(${String(out.returned_count)} of ${String(out.total_count)})` : ""}
              </h3>
              <div className="flex flex-wrap gap-2">
                <Button
                  variant="secondary"
                  size="sm"
                  type="button"
                  disabled={!out}
                  onClick={exportOutcomesJson}
                >
                  <Download className="h-3.5 w-3.5" /> Export Loaded Outcomes JSON
                </Button>
                <Button
                  variant="secondary"
                  size="sm"
                  type="button"
                  disabled={!out}
                  onClick={exportOutcomesCsv}
                >
                  <Download className="h-3.5 w-3.5" /> Export Loaded Outcomes CSV
                </Button>
              </div>
            </div>

            <div className="flex flex-wrap gap-2">
              <input
                type="text"
                placeholder="Filter status..."
                aria-label="Filter outcome status"
                value={outStatus}
                onChange={(e) => {
                  setOutStatus(e.target.value);
                  setOutOffset(0);
                }}
                className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2.5 py-1.5 text-[12px]"
              />
              <input
                type="text"
                placeholder="Filter severity..."
                aria-label="Filter outcome severity"
                value={outSeverity}
                onChange={(e) => {
                  setOutSeverity(e.target.value);
                  setOutOffset(0);
                }}
                className="rounded-[6px] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2.5 py-1.5 text-[12px]"
              />
            </div>

            {outIsPartial && (
              <InlineAlert tone="warning" title="Partial rule outcomes page">
                Showing {out?.returned_count ?? 0} of {out?.total_count ?? 0} matching outcomes
                {out?.response_budget_limited ? " (response byte budget limited)." : "."} Exports
                contain only currently loaded rows and are marked partial.
              </InlineAlert>
            )}

            {outQuery.isLoading && <Skeleton className="h-20 w-full" />}
            {outQuery.error && (
              <InlineAlert tone="error" title="Could not load rule outcomes">
                {formatErr(outQuery.error)}
              </InlineAlert>
            )}

            {out && out.items.length === 0 && (
              <p className="text-[12px] text-[var(--text-secondary)]">
                {isObsOnly
                  ? "No rule outcomes because this assessment is observation-only."
                  : "No rule outcomes match the current filter."}
              </p>
            )}

            {out && out.items.length > 0 && (
              <div className="overflow-x-auto">
                <table className="w-full text-left text-[12px]">
                  <thead className="border-b border-[var(--border-subtle)] text-[var(--text-secondary)]">
                    <tr>
                      <th className="py-1.5 pr-3">Rule</th>
                      <th className="py-1.5 pr-3">Metric</th>
                      <th className="py-1.5 pr-3">Severity</th>
                      <th className="py-1.5 pr-3">Status</th>
                      <th className="py-1.5 pr-3">Expected</th>
                      <th className="py-1.5 pr-3">Explanation</th>
                    </tr>
                  </thead>
                  <tbody>
                    {out.items.map((item, i) => (
                      <tr
                        key={`${item.rule_id ?? item.metric_id}-${String(i)}`}
                        className="border-b border-[var(--border-subtle)] last:border-0"
                      >
                        <td className="py-1.5 pr-3 font-mono">{item.rule_id ?? "—"}</td>
                        <td className="py-1.5 pr-3 font-mono">{item.metric_id}</td>
                        <td className="py-1.5 pr-3">{item.severity}</td>
                        <td className="py-1.5 pr-3 font-medium">{item.status}</td>
                        <td className="py-1.5 pr-3 font-mono">
                          {item.operator} {item.expected_threshold}
                        </td>
                        <td className="py-1.5 pr-3 text-[var(--text-secondary)]">
                          {item.explanation}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}

            {out && (out.offset > 0 || out.has_more) && (
              <div className="flex items-center justify-end gap-2">
                <Button
                  variant="secondary"
                  size="sm"
                  type="button"
                  disabled={out.offset === 0}
                  onClick={() => {
                    setOutOffset((o) => Math.max(0, o - out.limit));
                  }}
                >
                  Previous
                </Button>
                <Button
                  variant="secondary"
                  size="sm"
                  type="button"
                  disabled={!out.has_more || out.next_offset === null}
                  onClick={() => {
                    if (out.next_offset !== null) setOutOffset(out.next_offset);
                  }}
                >
                  Next
                </Button>
              </div>
            )}
          </SectionPanel>
        </>
      )}
    </div>
  );
}
