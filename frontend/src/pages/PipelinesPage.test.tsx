import { QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router";
import { afterEach, describe, expect, it, vi } from "vitest";
import { TooltipProvider } from "@/components/ui/Tooltip";
import { buildStepPayload, defaultDraftStep } from "@/features/pipelines/stepPayload";
import { parsePipelineRecoveryRecord } from "@/lib/api/pipelinesContracts";
import { createLighthouseQueryClient } from "@/lib/query";
import { ThemeProvider } from "@/lib/theme";
import { PipelinesPage } from "./PipelinesPage";

function jsonResp(body: unknown, status = 200) {
  return Promise.resolve(
    new Response(JSON.stringify(body), {
      status,
      headers: { "Content-Type": "application/json", "X-Request-ID": "req_pipe_test" },
    }),
  );
}

function renderPipelines() {
  const client = createLighthouseQueryClient();
  return render(
    <ThemeProvider>
      <QueryClientProvider client={client}>
        <TooltipProvider>
          <MemoryRouter initialEntries={["/pipelines"]}>
            <PipelinesPage />
          </MemoryRouter>
        </TooltipProvider>
      </QueryClientProvider>
    </ThemeProvider>,
  );
}

const SAMPLE_PIPELINE = {
  pipeline_id: "pipe_demo_1",
  name: "Ledger Cleanup",
  description: "Monthly CSV pipeline",
  schema_version: "pipeline_v1",
  created_at_utc: "2026-12-22T00:00:00Z",
  updated_at_utc: "2026-12-22T00:00:00Z",
};

const SAMPLE_VERSION = {
  pipeline_id: "pipe_demo_1",
  version_id: "pver_1",
  version_number: 1,
  approval_status: "approved",
  step_count: 1,
  expected_input_schema_fingerprint: "a".repeat(64),
  predicted_output_schema_fingerprint: "b".repeat(64),
  definition_fingerprint: "c".repeat(64),
  notes: "Initial",
  approval_decision_id: "pad_1",
  approved_at_utc: "2026-12-22T00:01:00Z",
  rejected_at_utc: null,
  retired_at_utc: null,
  created_at_utc: "2026-12-22T00:00:00Z",
};

describe("PipelinesPage (Part 6.2)", () => {
  afterEach(() => {
    vi.restoreAllMocks();
    window.localStorage.clear();
  });

  it("displays empty-rule v2 quality contract and executes two-step matched run without persisting tokens", async () => {
    const user = userEvent.setup();
    vi.spyOn(globalThis, "fetch").mockImplementation((input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = init?.method ?? "GET";

      if (url.endsWith("/security/mutation-token")) {
        return jsonResp({
          token: "mut_tok_1",
          header_name: "X-Lighthouse-Mutation-Token",
          required_header_name: "X-Lighthouse-Request",
          required_header_value: "1",
        });
      }
      if (url.includes("/pipelines?")) {
        return jsonResp({ items: [SAMPLE_PIPELINE], next_cursor: null });
      }
      if (url.includes("/pipelines/pipe_demo_1?")) {
        return jsonResp({ ...SAMPLE_PIPELINE, versions: [SAMPLE_VERSION], total_versions: 1 });
      }
      if (url.endsWith("/pipelines/pipe_demo_1/versions/pver_1")) {
        return jsonResp({
          pipeline: SAMPLE_PIPELINE,
          version: SAMPLE_VERSION,
          quality_contract: {
            schema_version: "pipeline_quality_contract_v2",
            rules: [],
            standard_tolerance_percent: "0",
            duplicate_handling: {
              key_columns: ["id"],
              exact_duplicate_disposition: "deduplicate",
            },
          },
          approval_history: [],
        });
      }
      if (url.includes("/datasets?")) {
        return jsonResp({
          items: [
            {
              dataset_id: "ds_1",
              name: "Donations",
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
        });
      }
      if (url.includes("/datasets/ds_1/snapshots")) {
        return jsonResp({
          dataset_id: "ds_1",
          items: [
            {
              snapshot_id: "snap_1",
              original_filename: "jan.csv",
              latest_successful_materialization_id: "mat_1",
              created_at_utc: "2026-12-22T00:00:00Z",
            },
          ],
          limit: 50,
          has_more: false,
        });
      }
      if (url.endsWith("/materializations/mat_1/schema")) {
        return jsonResp({
          materialization_id: "mat_1",
          schema_fingerprint: "a".repeat(64),
          row_count: 10,
          column_count: 2,
          columns: [
            { name: "id", position: 0, logical_type: "String", nullable: true },
            { name: "amount", position: 1, logical_type: "String", nullable: true },
          ],
        });
      }
      if (url.includes("/schema-drift?materialization_id=mat_1")) {
        return jsonResp({
          status: "matched",
          is_compatible: true,
          requires_approval: false,
          auto_applied: false,
          expected_schema_fingerprint: "a".repeat(64),
          actual_schema_fingerprint: "a".repeat(64),
          missing_columns: [],
          unexpected_columns: [],
          reordered_columns: [],
          type_mismatches: [],
          nullability_mismatches: [],
          representation_mismatch: false,
          rename_candidate: null,
          issues: [],
        });
      }
      if (url.endsWith("/authorize") && method === "POST") {
        return jsonResp({
          confirmation_token: "lh_pipauth_secret_token",
          token_version: 1,
          purpose: "pipeline_execution",
          pipeline_id: "pipe_demo_1",
          version_id: "pver_1",
          version_number: 1,
          definition_fingerprint: "c".repeat(64),
          dataset_id: "ds_1",
          source_snapshot_id: "snap_1",
          materialization_id: "mat_1",
          input_artifact_id: "art_in_1",
          input_artifact_sha256: "d".repeat(64),
          input_schema_fingerprint: "a".repeat(64),
          output_schema_fingerprint: "b".repeat(64),
          explicit_confirmation: true,
          issued_at_utc: "2026-12-22T00:00:00Z",
          expires_at_utc: "2026-12-23T00:00:00Z",
          ttl_seconds: 86400,
        });
      }
      if (url.endsWith("/execute") && method === "POST") {
        return jsonResp({
          execution_id: "pexec_1",
          pipeline_id: "pipe_demo_1",
          version_id: "pver_1",
          version_number: 1,
          definition_fingerprint: "c".repeat(64),
          dataset_id: "ds_1",
          source_snapshot_id: "snap_1",
          materialization_id: "mat_1",
          output_artifact_id: "art_out_1",
          output_relative_path: "processed/out.parquet",
          output_sha256_hex: "e".repeat(64),
          output_byte_size: 1024,
          output_representation_version: "transformed_tabular_v1",
          output_schema_fingerprint: "b".repeat(64),
          integrity_verified: true,
          completed_at_utc: "2026-12-22T00:02:00Z",
          quality_contract_result: {
            total_source_records: 10,
            affected_source_records: 0,
            critical_source_records: 0,
            standard_source_records: 0,
            warning_source_records: 0,
            publishable: true,
            rule_outcomes: [],
          },
        });
      }
      return jsonResp({ error: { code: "NOT_FOUND", message: url } }, 404);
    });

    renderPipelines();

    await user.click(await screen.findByText("Ledger Cleanup"));
    await user.click(await screen.findByText(/v1 \(pver_1\)/));

    expect(await screen.findByText("pipeline_quality_contract_v2")).toBeInTheDocument();
    expect(screen.getByText(/Duplicate keys: id/)).toBeInTheDocument();

    await user.selectOptions(screen.getByLabelText("Select dataset"), "ds_1");
    await user.selectOptions(await screen.findByLabelText("Select materialization"), "mat_1");
    await user.click(screen.getByRole("button", { name: /Check Schema Drift/i }));

    expect(await screen.findByText("matched")).toBeInTheDocument();
    const authBtn = screen.getByRole("button", { name: /Request Authorization/i });
    expect(authBtn).toBeDisabled();

    await user.click(screen.getByRole("checkbox", { name: /Step 1:/i }));
    await user.click(authBtn);

    expect(await screen.findByText(/Authorization issued/i)).toBeInTheDocument();
    expect(window.localStorage.getItem("lh_pipauth_secret_token")).toBeNull();
    expect(window.localStorage.length).toBe(0);

    const execBtn = screen.getByRole("button", { name: /Confirm & Execute/i });
    expect(execBtn).toBeDisabled();
    await user.click(screen.getByRole("checkbox", { name: /Step 2:/i }));
    await user.click(execBtn);

    expect(await screen.findByText("pexec_1")).toBeInTheDocument();
    await waitFor(() => {
      expect(screen.queryByText(/Authorization issued/i)).not.toBeInTheDocument();
    });
  });

  it("handles schema drift recovery approval and surfaces 409 conflict on replay cleanly", async () => {
    const user = userEvent.setup();
    vi.spyOn(globalThis, "fetch").mockImplementation((input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = init?.method ?? "GET";

      if (url.endsWith("/security/mutation-token")) {
        return jsonResp({
          token: "mut_tok_2",
          header_name: "X-Lighthouse-Mutation-Token",
          required_header_name: "X-Lighthouse-Request",
          required_header_value: "1",
        });
      }
      if (url.includes("/pipelines?")) {
        return jsonResp({ items: [SAMPLE_PIPELINE], next_cursor: null });
      }
      if (url.includes("/pipelines/pipe_demo_1?")) {
        return jsonResp({ ...SAMPLE_PIPELINE, versions: [SAMPLE_VERSION], total_versions: 1 });
      }
      if (url.endsWith("/pipelines/pipe_demo_1/versions/pver_1")) {
        return jsonResp({
          pipeline: SAMPLE_PIPELINE,
          version: SAMPLE_VERSION,
          quality_contract: null,
          approval_history: [],
        });
      }
      if (url.includes("/datasets?")) {
        return jsonResp({
          items: [
            {
              dataset_id: "ds_2",
              name: "Drifted",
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
        });
      }
      if (url.includes("/datasets/ds_2/snapshots")) {
        return jsonResp({
          dataset_id: "ds_2",
          items: [
            {
              snapshot_id: "snap_2",
              original_filename: "drift.csv",
              latest_successful_materialization_id: "mat_2",
              created_at_utc: "2026-12-22T00:00:00Z",
            },
          ],
          limit: 50,
          has_more: false,
        });
      }
      if (url.endsWith("/materializations/mat_2/schema")) {
        return jsonResp({
          materialization_id: "mat_2",
          schema_fingerprint: "f".repeat(64),
          row_count: 5,
          column_count: 1,
          columns: [
            { name: "donor_id", position: 0, logical_type: "String", nullable: true },
          ],
        });
      }
      if (url.includes("/schema-drift?materialization_id=mat_2")) {
        return jsonResp({
          status: "compatible_rename_candidate",
          is_compatible: false,
          requires_approval: true,
          auto_applied: false,
          expected_schema_fingerprint: "a".repeat(64),
          actual_schema_fingerprint: "f".repeat(64),
          missing_columns: ["id"],
          unexpected_columns: ["donor_id"],
          reordered_columns: [],
          type_mismatches: [],
          nullability_mismatches: [],
          representation_mismatch: false,
          rename_candidate: {
            expected_column_name: "id",
            incoming_column_name: "donor_id",
            expected_position: 0,
            incoming_position: 0,
            expected_logical_type: "String",
            incoming_logical_type: "String",
            nullable_compatible: true,
            confidence_note: "Single compatible rename candidate.",
            requires_approval: true,
            auto_applied: false,
          },
          issues: [],
        });
      }
      if (url.endsWith("/recovery-decision") && method === "POST") {
        return jsonResp({
          recovery_id: "prec_1",
          pipeline_id: "pipe_demo_1",
          version_id: "pver_1",
          materialization_id: "mat_2",
          dataset_id: "ds_2",
          status: "approved",
          proposed_mapping: { donor_id: "id" },
          mapping_fingerprint: "1".repeat(64),
          expected_schema_fingerprint: "a".repeat(64),
          actual_schema_fingerprint: "f".repeat(64),
          drift_status: "compatible_rename_candidate",
          decided_by: "local_operator",
          decision_note: "Confirmed rename",
          explicit_confirmation: true,
          decided_at_utc: "2026-12-22T00:00:00Z",
          expires_at_utc: "2026-12-23T00:00:00Z",
          consumed_at_utc: null,
          recovery_token: "lh_piprec_v1.secret",
          mapped_schema_fingerprint: "a".repeat(64),
        });
      }
      if (url.endsWith("/execute-recovery") && method === "POST") {
        return jsonResp(
          {
            error: {
              code: "STATE_CONFLICT",
              message: "Recovery approval token was already consumed.",
              request_id: "req_replay_1",
            },
          },
          409,
        );
      }
      return jsonResp({ error: { code: "NOT_FOUND", message: url } }, 404);
    });

    renderPipelines();

    await user.click(await screen.findByText("Ledger Cleanup"));
    await user.click(await screen.findByText(/v1 \(pver_1\)/));
    await user.selectOptions(screen.getByLabelText("Select dataset"), "ds_2");
    await user.selectOptions(await screen.findByLabelText("Select materialization"), "mat_2");
    await user.click(screen.getByRole("button", { name: /Check Schema Drift/i }));

    expect(await screen.findByText("compatible_rename_candidate")).toBeInTheDocument();
    expect(screen.getByText(/Not auto-applied/i)).toBeInTheDocument();

    const targetInput = screen.getByLabelText("Target column for donor_id");
    await user.clear(targetInput);
    await user.type(targetInput, "id");
    await user.click(screen.getByRole("checkbox", { name: /explicitly confirm this human recovery/i }));
    await user.click(screen.getByRole("button", { name: /Approve Recovery Mapping/i }));

    expect(await screen.findByText("prec_1")).toBeInTheDocument();
    await user.click(screen.getByRole("checkbox", { name: /separately confirm executing/i }));
    await user.click(screen.getByRole("button", { name: /Execute Approved Recovery/i }));

    expect(
      await screen.findByText(/STATE_CONFLICT: Recovery approval token was already consumed/i),
    ).toBeInTheDocument();
    expect(window.localStorage.length).toBe(0);
  });

  it("validates decided_at_utc strictly in parsePipelineRecoveryRecord", () => {
    const validPayload = {
      recovery_id: "prec_1",
      pipeline_id: "pipe_1",
      version_id: "pver_1",
      materialization_id: "mat_1",
      dataset_id: "ds_1",
      status: "approved",
      proposed_mapping: { donor_id: "id" },
      mapping_fingerprint: "1".repeat(64),
      expected_schema_fingerprint: "a".repeat(64),
      actual_schema_fingerprint: "b".repeat(64),
      drift_status: "compatible_rename_candidate",
      decided_by: "operator",
      decision_note: "ok",
      explicit_confirmation: true,
      decided_at_utc: "2026-12-23T00:00:00Z",
      expires_at_utc: "2026-12-24T00:00:00Z",
      consumed_at_utc: null,
    };
    expect(parsePipelineRecoveryRecord(validPayload)?.decided_at_utc).toBe("2026-12-23T00:00:00Z");

    const withoutDecidedAt: Record<string, unknown> = { ...validPayload };
    delete withoutDecidedAt.decided_at_utc;
    expect(parsePipelineRecoveryRecord(withoutDecidedAt)).toBeNull();
    expect(
      parsePipelineRecoveryRecord({ ...withoutDecidedAt, created_at_utc: "2026-12-23T00:00:00Z" }),
    ).toBeNull();
  });

  it("builds exact backend-compatible step payloads for all six operations", () => {
    const rename = buildStepPayload(
      { ...defaultDraftStep(0), operation: "rename_columns", renameFrom: "donor_id", renameTo: "id" },
      0,
    );
    expect(rename.configuration.parameters).toEqual({
      renames: [{ source: "donor_id", target: "id" }],
    });

    const trim = buildStepPayload(
      { ...defaultDraftStep(1), operation: "trim_whitespace", columnsCsv: " id, campaign , " },
      1,
    );
    expect(trim.configuration.parameters).toEqual({ columns: ["id", "campaign"] });

    const replace = buildStepPayload(
      {
        ...defaultDraftStep(2),
        operation: "replace_values",
        targetColumn: "status",
        replaceFrom: "completed",
        replaceTo: "Completed",
      },
      2,
    );
    expect(replace.configuration.parameters).toEqual({
      column: "status",
      replacements: [{ from: "completed", to: "Completed" }],
    });

    const missing = buildStepPayload(
      {
        ...defaultDraftStep(3),
        operation: "normalize_missing_values",
        targetColumn: "campaign",
        missingTokensCsv: "N/A, NA, ",
        normalizeEmptyString: true,
        normalizeWhitespaceOnly: false,
      },
      3,
    );
    expect(missing.configuration.parameters).toEqual({
      column: "campaign",
      exact_markers: ["N/A", "NA"],
      normalize_empty_string: true,
      normalize_whitespace_only: false,
    });

    const castInt = buildStepPayload(
      { ...defaultDraftStep(4), operation: "cast_column", targetColumn: "qty", castType: "Int64" },
      4,
    );
    expect(castInt.configuration.parameters).toEqual({ column: "qty", target_type: "Int64" });

    const castDec = buildStepPayload(
      {
        ...defaultDraftStep(4),
        operation: "cast_column",
        targetColumn: "amount",
        castType: "Decimal",
        castPrecision: "12",
        castScale: "2",
      },
      4,
    );
    expect(castDec.configuration.parameters).toEqual({
      column: "amount",
      target_type: "Decimal",
      precision: 12,
      scale: 2,
    });

    const castBool = buildStepPayload(
      { ...defaultDraftStep(4), operation: "cast_column", targetColumn: "active", castType: "Boolean" },
      4,
    );
    expect(castBool.configuration.parameters).toEqual({ column: "active", target_type: "Boolean" });

    const castDate = buildStepPayload(
      {
        ...defaultDraftStep(4),
        operation: "cast_column",
        targetColumn: "donation_date",
        castType: "Date",
        dateFormat: "DD/MM/YYYY",
      },
      4,
    );
    expect(castDate.configuration.parameters).toEqual({
      column: "donation_date",
      target_type: "Date",
      date_format: "DD/MM/YYYY",
    });

    const dedup = buildStepPayload(
      { ...defaultDraftStep(5), operation: "remove_exact_duplicates" },
      5,
    );
    expect(dedup.configuration.parameters).toEqual({
      comparison: "full_row_exact",
      retention: "first_input_occurrence",
    });
  });
});
