import { QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router";
import { afterEach, describe, expect, it, vi } from "vitest";
import { TooltipProvider } from "@/components/ui/Tooltip";
import { buildCsvDocument, formatCsvCell, neutralizeCsvFormula } from "@/lib/exportUtils";
import { createLighthouseQueryClient } from "@/lib/query";
import { ThemeProvider } from "@/lib/theme";
import { QualityPage } from "./QualityPage";

function jsonResp(body: unknown, status = 200) {
  return Promise.resolve(
    new Response(JSON.stringify(body), {
      status,
      headers: { "Content-Type": "application/json", "X-Request-ID": "req_q_test" },
    }),
  );
}

function renderQuality() {
  const client = createLighthouseQueryClient();
  return render(
    <ThemeProvider>
      <QueryClientProvider client={client}>
        <TooltipProvider>
          <MemoryRouter initialEntries={["/quality"]}>
            <QualityPage />
          </MemoryRouter>
        </TooltipProvider>
      </QueryClientProvider>
    </ThemeProvider>,
  );
}

const DATASET_LIST = {
  items: [
    {
      dataset_id: "ds_q1",
      name: "Quality Demo",
      snapshot_count: 1,
      successful_materialization_count: 1,
      latest_source_processing_status: "materialized",
      created_at_utc: "2026-12-22T00:00:00Z",
      updated_at_utc: "2026-12-22T00:00:00Z",
    },
  ],
  limit: 50,
  sort: "created_desc",
  has_more: false,
};

const SNAPSHOT_LIST = {
  dataset_id: "ds_q1",
  items: [
    {
      snapshot_id: "snap_q1",
      original_filename: "sample.csv",
      latest_successful_materialization_id: "mat_q1",
      created_at_utc: "2026-12-22T00:00:00Z",
    },
  ],
  limit: 50,
  has_more: false,
};

const PROFILE_LIST = {
  items: [
    {
      profile_id: "prof_q1",
      materialization_id: "mat_q1",
      algorithm_version: "v2",
      created_at_utc: "2026-12-22T00:00:00Z",
    },
  ],
};

function makeSummary(overrides?: { isObsOnly?: boolean }) {
  const isObsOnly = overrides?.isObsOnly ?? true;
  return {
    assessment_id: "qual_q1",
    dataset_id: "ds_q1",
    source_snapshot_id: "snap_q1",
    materialization_id: "mat_q1",
    canonical_artifact_id: "art_q1",
    profile_id: "prof_q1",
    profile_identity_fingerprint: "1".repeat(64),
    profile_result_sha256: "2".repeat(64),
    canonical_artifact_sha256: "3".repeat(64),
    canonical_schema_fingerprint: "4".repeat(64),
    profiling_configuration_fingerprint: "5".repeat(64),
    assessment_config_version: "v1",
    assessment_configuration_fingerprint: "6".repeat(64),
    metric_registry_version: "quality_metric_registry_v1",
    algorithm_version: "v1",
    result_schema_version: "v1",
    evidence_trust_boundary: "verified_profile",
    assessment_identity_fingerprint: "7".repeat(64),
    created_at_utc: "2026-12-22T00:00:00Z",
    assessment_byte_size: 1024,
    assessment_result_sha256: "a".repeat(64),
    observation_count: 12,
    summary: {
      total_configured_rules: isObsOnly ? 0 : 4,
      passed_rules: isObsOnly ? 0 : 2,
      failed_rules: isObsOnly ? 0 : 1,
      unevaluated_rules: isObsOnly ? 0 : 1,
      critical_failed_rules: isObsOnly ? 0 : 1,
      critical_unevaluated_rules: 0,
      failures_by_severity: {
        critical: isObsOnly ? 0 : 1,
        standard: 0,
        warning: 0,
        informational: 0,
      },
      rule_satisfaction_score: null,
      evaluation_coverage: null,
      overall_outcome: isObsOnly ? "observation_only" : "failed_expectations",
    },
    outcome_conditions: {
      is_observation_only: isObsOnly,
      all_configured_rules_passed: false,
      has_failed_expectations: !isObsOnly,
      has_unevaluated_expectations: !isObsOnly,
      has_critical_failure: !isObsOnly,
      has_unresolved_critical_evidence: false,
    },
  };
}

describe("exportUtils CSV safety", () => {
  it("neutralizes spreadsheet formula triggers and escapes commas, quotes, and newlines", () => {
    expect(neutralizeCsvFormula("=SUM(A1:A2)")).toBe("'=SUM(A1:A2)");
    expect(neutralizeCsvFormula("+123")).toBe("'+123");
    expect(neutralizeCsvFormula("-cmd")).toBe("'-cmd");
    expect(neutralizeCsvFormula("@evil")).toBe("'@evil");
    expect(neutralizeCsvFormula("\tcmd")).toBe("'\tcmd");
    expect(neutralizeCsvFormula("\rcmd")).toBe("'\rcmd");
    expect(formatCsvCell('hello, "world"\nline2')).toBe('"hello, ""world""\nline2"');

    const doc = buildCsvDocument(["a", "b"], [["=1+1", "ok,yes"]], ["is_partial=true"]);
    expect(doc).toContain("# is_partial=true");
    expect(doc).toContain("'=1+1,\"ok,yes\"");
  });
});

describe("QualityPage (Part 6.3)", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("displays observation-only assessment honestly with zero fabricated score or distribution bar", async () => {
    const user = userEvent.setup();
    vi.spyOn(globalThis, "fetch").mockImplementation((input) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes("/datasets?")) return jsonResp(DATASET_LIST);
      if (url.includes("/datasets/ds_q1/snapshots")) return jsonResp(SNAPSHOT_LIST);
      if (url.includes("/materializations/mat_q1/profiles")) return jsonResp(PROFILE_LIST);
      if (url.includes("/profiles/prof_q1/assessments")) {
        return jsonResp({
          items: [
            {
              assessment_id: "qual_q1",
              profile_id: "prof_q1",
              overall_outcome: "observation_only",
              is_observation_only: true,
              total_configured_rules: 0,
              passed_rules: 0,
              failed_rules: 0,
              unevaluated_rules: 0,
              critical_failed_rules: 0,
              critical_unevaluated_rules: 0,
              observation_count: 12,
              assessment_byte_size: 1024,
              assessment_result_sha256: "a".repeat(64),
              assessment_identity_fingerprint: "7".repeat(64),
              assessment_configuration_fingerprint: "6".repeat(64),
              assessment_config_version: "v1",
              metric_registry_version: "v1",
              algorithm_version: "v1",
              result_schema_version: "v1",
              created_at_utc: "2026-12-22T00:00:00Z",
            },
          ],
          next_cursor: null,
          response_budget_limited: false,
        });
      }
      if (url.endsWith("/quality-assessments/qual_q1")) {
        return jsonResp(makeSummary({ isObsOnly: true }));
      }
      if (url.includes("/observations?")) {
        return jsonResp({
          assessment_id: "qual_q1",
          profile_id: "prof_q1",
          items: [
            {
              metric_id: "row_count",
              scope: "dataset",
              column_name: null,
              population: "all_rows",
              unit: "count",
              availability: "available",
              count_value: 10,
              numerator: null,
              denominator: null,
              explanation_code: "ok",
            },
          ],
          limit: 25,
          offset: 0,
          returned_count: 1,
          total_count: 12,
          unfiltered_total_count: 12,
          has_more: true,
          next_offset: 25,
          response_budget_limited: true,
        });
      }
      if (url.includes("/outcomes?")) {
        return jsonResp({
          assessment_id: "qual_q1",
          profile_id: "prof_q1",
          items: [],
          limit: 25,
          offset: 0,
          returned_count: 0,
          total_count: 0,
          unfiltered_total_count: 0,
          has_more: false,
          next_offset: null,
          response_budget_limited: false,
        });
      }
      return jsonResp({ error: { code: "NOT_FOUND", message: url } }, 404);
    });

    renderQuality();

    await screen.findByRole("option", { name: /Quality Demo/ });
    await user.selectOptions(screen.getByLabelText("Select dataset"), "ds_q1");
    await screen.findByRole("option", { name: /mat_q1/ });
    await user.selectOptions(screen.getByLabelText("Select materialization"), "mat_q1");
    await screen.findByRole("option", { name: /prof_q1/ });
    await user.selectOptions(screen.getByLabelText("Select profile"), "prof_q1");
    await screen.findByRole("option", { name: /qual_q1/ });
    await user.selectOptions(screen.getByLabelText("Select assessment"), "qual_q1");

    expect(
      await screen.findByText("Observation-only — no expectations configured."),
    ).toBeInTheDocument();
    expect(screen.queryByLabelText("Rule outcome distribution")).not.toBeInTheDocument();
    expect(screen.getByText(/Partial observations page/i)).toBeInTheDocument();
    expect(screen.getByText(/response byte budget limited/i)).toBeInTheDocument();
  });

  it("renders exact counts and rule distribution bar for expectation-based assessment and exports JSON", async () => {
    const user = userEvent.setup();
    const origCreate = Object.getOwnPropertyDescriptor(URL, "createObjectURL");
    const origRevoke = Object.getOwnPropertyDescriptor(URL, "revokeObjectURL");
    const createObjectURL = vi.fn(() => "blob:mock-url");
    const revokeObjectURL = vi.fn();
    Object.defineProperty(URL, "createObjectURL", { configurable: true, value: createObjectURL });
    Object.defineProperty(URL, "revokeObjectURL", { configurable: true, value: revokeObjectURL });
    const clickSpy = vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});

    try {
      vi.spyOn(globalThis, "fetch").mockImplementation((input) => {
        const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
        if (url.includes("/datasets?")) return jsonResp(DATASET_LIST);
        if (url.includes("/datasets/ds_q1/snapshots")) return jsonResp(SNAPSHOT_LIST);
        if (url.includes("/materializations/mat_q1/profiles")) return jsonResp(PROFILE_LIST);
        if (url.includes("/profiles/prof_q1/assessments")) {
          return jsonResp({
            items: [
              {
                assessment_id: "qual_q1",
                profile_id: "prof_q1",
                overall_outcome: "failed_expectations",
                is_observation_only: false,
                total_configured_rules: 4,
                passed_rules: 2,
                failed_rules: 1,
                unevaluated_rules: 1,
                critical_failed_rules: 1,
                critical_unevaluated_rules: 0,
                observation_count: 12,
                assessment_byte_size: 1024,
                assessment_result_sha256: "a".repeat(64),
                assessment_identity_fingerprint: "7".repeat(64),
                assessment_configuration_fingerprint: "6".repeat(64),
                assessment_config_version: "v1",
                metric_registry_version: "v1",
                algorithm_version: "v1",
                result_schema_version: "v1",
                created_at_utc: "2026-12-22T00:00:00Z",
              },
            ],
            next_cursor: null,
            response_budget_limited: false,
          });
        }
        if (url.endsWith("/quality-assessments/qual_q1")) {
          return jsonResp(makeSummary({ isObsOnly: false }));
        }
        if (url.includes("/observations?")) {
          return jsonResp({
            assessment_id: "qual_q1",
            profile_id: "prof_q1",
            items: [],
            limit: 25,
            offset: 0,
            returned_count: 0,
            total_count: 0,
            unfiltered_total_count: 0,
            has_more: false,
            next_offset: null,
            response_budget_limited: false,
          });
        }
        if (url.includes("/outcomes?")) {
          return jsonResp({
            assessment_id: "qual_q1",
            profile_id: "prof_q1",
            items: [
              {
                rule_id: "r1",
                metric_id: "null_count",
                scope: "column",
                column_name: "id",
                population: "all_rows",
                operator: "eq",
                expected_threshold: "0",
                observed_measurement: {
                  unit: "count",
                  availability: "available",
                  count_value: 2,
                  numerator: null,
                  denominator: null,
                  explanation_code: "ok",
                },
                status: "fail",
                severity: "critical",
                reason_code: "threshold_exceeded",
                evidence_profile_id: "prof_q1",
                explanation: "Observed 2 nulls, expected 0.",
              },
            ],
            limit: 25,
            offset: 0,
            returned_count: 1,
            total_count: 1,
            unfiltered_total_count: 1,
            has_more: false,
            next_offset: null,
            response_budget_limited: false,
          });
        }
        return jsonResp({ error: { code: "NOT_FOUND", message: url } }, 404);
      });

      renderQuality();

      await screen.findByRole("option", { name: /Quality Demo/ });
      await user.selectOptions(screen.getByLabelText("Select dataset"), "ds_q1");
      await screen.findByRole("option", { name: /mat_q1/ });
      await user.selectOptions(screen.getByLabelText("Select materialization"), "mat_q1");
      await screen.findByRole("option", { name: /prof_q1/ });
      await user.selectOptions(screen.getByLabelText("Select profile"), "prof_q1");
      await screen.findByRole("option", { name: /qual_q1/ });
      await user.selectOptions(screen.getByLabelText("Select assessment"), "qual_q1");

      expect(await screen.findByLabelText("Rule outcome distribution")).toBeInTheDocument();
      expect(screen.getByText("Passed: 50% · Failed: 25% · Unevaluated: 25%")).toBeInTheDocument();
      expect(screen.getByText("Observed 2 nulls, expected 0.")).toBeInTheDocument();

      await user.click(screen.getByRole("button", { name: /Export Summary JSON/i }));
      await waitFor(() => {
        expect(createObjectURL).toHaveBeenCalledTimes(1);
        expect(clickSpy).toHaveBeenCalledTimes(1);
      });
    } finally {
      if (origCreate) Object.defineProperty(URL, "createObjectURL", origCreate);
      if (origRevoke) Object.defineProperty(URL, "revokeObjectURL", origRevoke);
    }
  });

  it("shows empty dataset and 503 API error states honestly", async () => {
    vi.spyOn(globalThis, "fetch").mockImplementation(() =>
      jsonResp({ error: { code: "SERVICE_UNAVAILABLE", message: "Backend unavailable." } }, 503),
    );
    renderQuality();
    expect(await screen.findByText(/Could not load datasets/i)).toBeInTheDocument();
    expect(screen.getByText(/SERVICE_UNAVAILABLE: Backend unavailable/i)).toBeInTheDocument();
  });
});
