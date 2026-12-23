import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import { DatasetsPage } from "./DatasetsPage";

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json", "X-Request-ID": "req_test_0001" },
  });
}

function renderDatasets() {
  const qc = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
  return render(
    <QueryClientProvider client={qc}>
      <DatasetsPage />
    </QueryClientProvider>,
  );
}

describe("DatasetsPage (Part 6.1)", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("renders empty state when no datasets exist", async () => {
    vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(
      jsonResponse({ items: [], limit: 50, sort: "created_desc", has_more: false, next_cursor: null }),
    );
    renderDatasets();
    await waitFor(() => {
      expect(screen.getByText("No datasets yet")).toBeInTheDocument();
    });
    expect(screen.getByRole("button", { name: /upload dataset/i })).toBeInTheDocument();
  });

  it("renders dataset preview distinguishing null from empty string and gates deletion behind explicit confirmation", async () => {
    const user = userEvent.setup();
    vi.spyOn(globalThis, "fetch").mockImplementation((input) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes("/api/v1/datasets?")) {
        return Promise.resolve(
          jsonResponse({
            items: [
              {
                dataset_id: "ds_1",
                name: "Monthly Donations",
                created_at_utc: "2026-06-15T12:00:00Z",
                updated_at_utc: "2026-06-15T12:00:00Z",
                snapshot_count: 1,
                successful_materialization_count: 1,
                latest_source_snapshot: {
                  snapshot_id: "snap_1",
                  source_artifact_id: "art_1",
                  original_filename: "donations.csv",
                  source_format: "csv",
                  byte_size: 120,
                  sha256_hex: "a".repeat(64),
                  created_at_utc: "2026-06-15T12:00:00Z",
                },
                latest_source_processing_status: "materialized",
                latest_source_attempt: null,
                latest_successful_materialization: {
                  materialization_id: "mat_1",
                  source_snapshot_id: "snap_1",
                  derived_artifact_id: "art_2",
                  row_count: 1,
                  column_count: 2,
                  derived_byte_size: 200,
                  derived_sha256_hex: "b".repeat(64),
                  connector_version: "1.0.0",
                  canonical_version: "canonical_v1",
                  config_fingerprint: "c".repeat(64),
                  schema_fingerprint: "d".repeat(64),
                  created_at_utc: "2026-06-15T12:00:00Z",
                  matches_latest_source: true,
                  selection_basis: "most_recent_successful_by_created_at_desc",
                },
                integrity_status: "presence_verified",
                integrity_check_level: "level_1_presence",
                active_deletion_status: null,
              },
            ],
            limit: 50,
            sort: "created_desc",
            has_more: false,
            next_cursor: null,
          }),
        );
      }
      if (url.endsWith("/api/v1/datasets/ds_1")) {
        return Promise.resolve(
          jsonResponse({
            dataset_id: "ds_1",
            name: "Monthly Donations",
            created_at_utc: "2026-06-15T12:00:00Z",
            updated_at_utc: "2026-06-15T12:00:00Z",
            snapshot_count: 1,
            successful_materialization_count: 1,
            latest_source_snapshot: null,
            latest_source_processing_status: "materialized",
            latest_source_integrity_status: "presence_verified",
            latest_source_integrity_level: "level_1_presence",
            latest_source_attempt: null,
            latest_successful_materialization: {
              materialization_id: "mat_1",
              source_snapshot_id: "snap_1",
              derived_artifact_id: "art_2",
              row_count: 1,
              column_count: 2,
              derived_byte_size: 200,
              derived_sha256_hex: "b".repeat(64),
              connector_version: "1.0.0",
              canonical_version: "canonical_v1",
              config_fingerprint: "c".repeat(64),
              schema_fingerprint: "d".repeat(64),
              created_at_utc: "2026-06-15T12:00:00Z",
              matches_latest_source: true,
              selection_basis: "most_recent_successful_by_created_at_desc",
            },
            latest_successful_integrity_status: "presence_verified",
            latest_successful_integrity_level: "level_1_presence",
            active_deletion_status: null,
          }),
        );
      }
      if (url.includes("/api/v1/datasets/ds_1/snapshots")) {
        return Promise.resolve(
          jsonResponse({
            dataset_id: "ds_1",
            items: [],
            limit: 50,
            sort: "created_desc",
            has_more: false,
            next_cursor: null,
          }),
        );
      }
      if (url.includes("/api/v1/materializations/mat_1/preview")) {
        return Promise.resolve(
          jsonResponse({
            dataset_id: "ds_1",
            source_snapshot_id: "snap_1",
            materialization_id: "mat_1",
            derived_artifact_id: "art_2",
            schema_fingerprint: "d".repeat(64),
            canonical_version: "canonical_v1",
            connector_version: "1.0.0",
            source_format: "csv",
            integrity_check_level: "level_2_checksum",
            integrity_status: "checksum_verified",
            provenance_granularity: "csv_logical_record",
            total_rows: 1,
            total_columns: 2,
            selected_columns: [
              { name: "note", position: 0, source_column_ref: "note", dtype: "String", nullable: true },
              { name: "amount", position: 1, source_column_ref: "amount", dtype: "String", nullable: true },
            ],
            default_columns_applied: true,
            omitted_default_columns: 0,
            offset: 0,
            requested_limit: 25,
            returned_rows: 1,
            rows: [
              {
                canonical_row_index: 0,
                source_position: {
                  source_format: "csv",
                  logical_record_number: 1,
                  physical_line_number: 2,
                  physical_line_known: true,
                  worksheet_name: null,
                  worksheet_row_number: null,
                  header_row_index: 1,
                  has_header: true,
                },
                values: [null, ""],
              },
            ],
            truncated_cells: [],
            has_more: false,
            next_offset: null,
            response_budget_limited: false,
            serialized_bytes: 512,
          }),
        );
      }
      if (url.includes("/api/v1/datasets/ds_1/deletion-plan")) {
        return Promise.resolve(
          jsonResponse({
            plan_version: "1",
            dataset_id: "ds_1",
            dataset_name: "Monthly Donations",
            eligibility: "eligible",
            plan_fingerprint: "f".repeat(64),
            verification_level: "level_1_presence_and_ownership",
            generated_at_utc: "2026-06-15T12:00:00Z",
            impact: {
              dataset_count: 1,
              source_snapshot_count: 1,
              ingestion_record_count: 1,
              materialization_count: 1,
              succeeded_materialization_count: 1,
              failed_materialization_count: 0,
              profile_record_count: 0,
              quality_assessment_record_count: 0,
              transformation_execution_count: 0,
              transformation_auth_count: 0,
              pipeline_auth_count: 0,
              recommendation_set_count: 0,
              total_artifact_count: 2,
              artifact_counts_by_category: {},
              present_artifact_count: 2,
              missing_artifact_count: 0,
              size_mismatch_artifact_count: 0,
              blocked_artifact_count: 0,
              same_content_other_dataset_artifact_count: 0,
              registered_artifact_bytes: 320,
              observed_file_bytes: 320,
              reclaimable_storage_guarantee: "not_guaranteed",
            },
            warnings: [],
            blockers: [],
            total_warning_count: 0,
            total_blocker_count: 0,
            warnings_truncated: false,
            blockers_truncated: false,
            execution_available: true,
            deletion_supported: true,
          }),
        );
      }
      return Promise.reject(new Error(`Unexpected fetch: ${url}`));
    });

    renderDatasets();
    await waitFor(() => {
      expect(screen.getByRole("heading", { name: "Monthly Donations" })).toBeInTheDocument();
    });

    // Switch to Preview tab and verify null vs empty string rendering.
    await user.click(screen.getByRole("tab", { name: "Preview" }));
    await waitFor(() => {
      expect(screen.getByText("null")).toBeInTheDocument();
      expect(screen.getByText("empty")).toBeInTheDocument();
    });

    // Open Delete dialog and verify explicit confirmation checkbox gates Confirm Delete.
    await user.click(screen.getByRole("button", { name: /delete dataset/i }));
    const confirmBtn = await screen.findByRole("button", { name: /confirm delete/i });
    expect(confirmBtn).toBeDisabled();
    await user.click(screen.getByRole("checkbox"));
    expect(confirmBtn).toBeEnabled();
  });

  it("retries narrowly on transient 409 CONNECTOR_BUSY and recovers connector inspection", async () => {
    const user = userEvent.setup();
    let connectorAttempts = 0;
    const baseDataset = {
      dataset_id: "ds_cb",
      name: "Busy Test",
      created_at_utc: "2026-06-15T12:00:00Z",
      updated_at_utc: "2026-06-15T12:00:00Z",
      snapshot_count: 1,
      successful_materialization_count: 0,
      latest_source_snapshot: {
        snapshot_id: "snap_cb",
        source_artifact_id: "art_cb",
        original_filename: "busy.csv",
        source_format: "csv",
        byte_size: 40,
        sha256_hex: "a".repeat(64),
        created_at_utc: "2026-06-15T12:00:00Z",
      },
      latest_source_processing_status: "not_materialized",
      latest_source_attempt: null,
      latest_successful_materialization: null,
      integrity_status: "presence_verified",
      integrity_check_level: "level_1_presence",
      active_deletion_status: null,
    };
    vi.spyOn(globalThis, "fetch").mockImplementation((input) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes("/api/v1/datasets?")) {
        return Promise.resolve(jsonResponse({ items: [baseDataset], limit: 50, sort: "created_desc", has_more: false, next_cursor: null }));
      }
      if (url.endsWith("/api/v1/datasets/ds_cb")) {
        return Promise.resolve(jsonResponse({ ...baseDataset, latest_source_integrity_status: "presence_verified", latest_source_integrity_level: "level_1_presence", latest_successful_integrity_status: "not_checked", latest_successful_integrity_level: "none" }));
      }
      if (url.includes("/api/v1/datasets/ds_cb/snapshots")) {
        return Promise.resolve(jsonResponse({
          dataset_id: "ds_cb",
          items: [{
            snapshot_id: "snap_cb",
            dataset_id: "ds_cb",
            source_artifact_id: "art_cb",
            original_filename: "busy.csv",
            source_format: "csv",
            byte_size: 40,
            sha256_hex: "a".repeat(64),
            created_at_utc: "2026-06-15T12:00:00Z",
            processing_status: "not_materialized",
            attempt_count: 0,
            latest_attempt: null,
            latest_successful_materialization_id: null,
            integrity_status: "presence_verified",
            integrity_check_level: "level_1_presence",
          }],
          limit: 50,
          sort: "created_desc",
          has_more: false,
          next_cursor: null,
        }));
      }
      if (url.endsWith("/connector-info")) {
        connectorAttempts += 1;
        if (connectorAttempts === 1) {
          return Promise.resolve(jsonResponse({ error: { code: "CONNECTOR_BUSY", message: "Busy right now." } }, 409));
        }
        return Promise.resolve(jsonResponse({
          snapshot_id: "snap_cb",
          dataset_id: "ds_cb",
          original_filename: "busy.csv",
          source_format: "csv",
          connector_version: "1.0.0",
          selection_required: false,
          date_system: null,
          worksheets: [],
          default_config: {},
          diagnostics: [],
        }));
      }
      return Promise.reject(new Error(`Unexpected fetch: ${url}`));
    });

    renderDatasets();
    await user.click(await screen.findByRole("button", { name: /^Materialize$/i }));
    await waitFor(() => {
      expect(screen.getByText("Has header row")).toBeInTheDocument();
    }, { timeout: 3000 });
    expect(connectorAttempts).toBe(2);
  });

  it("shows explicit Retry after persistent CONNECTOR_BUSY and does not auto-retry other 409 errors", async () => {
    const user = userEvent.setup();
    let mode: "busy" | "other" | "ok" = "other";
    let connectorAttempts = 0;
    const baseDataset = {
      dataset_id: "ds_err",
      name: "Error Test",
      created_at_utc: "2026-06-15T12:00:00Z",
      updated_at_utc: "2026-06-15T12:00:00Z",
      snapshot_count: 1,
      successful_materialization_count: 0,
      latest_source_snapshot: {
        snapshot_id: "snap_err",
        source_artifact_id: "art_err",
        original_filename: "err.csv",
        source_format: "csv",
        byte_size: 40,
        sha256_hex: "a".repeat(64),
        created_at_utc: "2026-06-15T12:00:00Z",
      },
      latest_source_processing_status: "not_materialized",
      latest_source_attempt: null,
      latest_successful_materialization: null,
      integrity_status: "presence_verified",
      integrity_check_level: "level_1_presence",
      active_deletion_status: null,
    };
    vi.spyOn(globalThis, "fetch").mockImplementation((input) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes("/api/v1/datasets?")) {
        return Promise.resolve(jsonResponse({ items: [baseDataset], limit: 50, sort: "created_desc", has_more: false, next_cursor: null }));
      }
      if (url.endsWith("/api/v1/datasets/ds_err")) {
        return Promise.resolve(jsonResponse({ ...baseDataset, latest_source_integrity_status: "presence_verified", latest_source_integrity_level: "level_1_presence", latest_successful_integrity_status: "not_checked", latest_successful_integrity_level: "none" }));
      }
      if (url.includes("/api/v1/datasets/ds_err/snapshots")) {
        return Promise.resolve(jsonResponse({
          dataset_id: "ds_err",
          items: [{
            snapshot_id: "snap_err",
            dataset_id: "ds_err",
            source_artifact_id: "art_err",
            original_filename: "err.csv",
            source_format: "csv",
            byte_size: 40,
            sha256_hex: "a".repeat(64),
            created_at_utc: "2026-06-15T12:00:00Z",
            processing_status: "not_materialized",
            attempt_count: 0,
            latest_attempt: null,
            latest_successful_materialization_id: null,
            integrity_status: "presence_verified",
            integrity_check_level: "level_1_presence",
          }],
          limit: 50,
          sort: "created_desc",
          has_more: false,
          next_cursor: null,
        }));
      }
      if (url.endsWith("/connector-info")) {
        connectorAttempts += 1;
        if (mode === "other") {
          return Promise.resolve(jsonResponse({ error: { code: "DELETION_BLOCKED", message: "Dataset locked for deletion." } }, 409));
        }
        if (mode === "busy") {
          return Promise.resolve(jsonResponse({ error: { code: "CONNECTOR_BUSY", message: "Still busy." } }, 409));
        }
        return Promise.resolve(jsonResponse({
          snapshot_id: "snap_err",
          dataset_id: "ds_err",
          original_filename: "err.csv",
          source_format: "csv",
          connector_version: "1.0.0",
          selection_required: false,
          date_system: null,
          worksheets: [],
          default_config: {},
          diagnostics: [],
        }));
      }
      return Promise.reject(new Error(`Unexpected fetch: ${url}`));
    });

    renderDatasets();
    await user.click(await screen.findByRole("button", { name: /^Materialize$/i }));
    expect(await screen.findByText("Connector inspection failed")).toBeInTheDocument();
    expect(screen.queryByText("Has header row")).not.toBeInTheDocument();
    // Non-CONNECTOR_BUSY 409 must NOT auto-retry
    expect(connectorAttempts).toBe(1);

    // Explicit Retry recovers when backend becomes available
    mode = "ok";
    await user.click(screen.getByRole("button", { name: /Retry/i }));
    await waitFor(() => {
      expect(screen.getByText("Has header row")).toBeInTheDocument();
    });
    expect(connectorAttempts).toBe(2);
  });
});
