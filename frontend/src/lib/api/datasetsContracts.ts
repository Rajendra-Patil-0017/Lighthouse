/** Runtime-validated TypeScript contracts matching backend Part 2–3 API schemas. */

export type ProcessingStatus = "not_materialized" | "materialized" | "failed" | "unavailable";
export type IntegrityLevel = "none" | "level_1_presence" | "level_2_checksum";
export type IntegrityStatus =
  | "not_checked"
  | "presence_verified"
  | "checksum_verified"
  | "missing"
  | "size_mismatch"
  | "checksum_mismatch"
  | "invalid_metadata"
  | "unavailable";

export interface MutationTokenResponse {
  token: string;
  header_name: "X-Lighthouse-Mutation-Token";
  required_header_name: "X-Lighthouse-Request";
  required_header_value: "1";
}

export interface IngestionReceiptResponse {
  dataset_id: string;
  snapshot_id: string;
  artifact_id: string;
  dataset_name: string;
  original_filename: string;
  source_format: "csv" | "xlsx";
  byte_size: number;
  sha256_hex: string;
  created_at_utc: string;
  ingestion_status: "accepted";
  parsing_status: "not_parsed";
  idempotent_replay: boolean;
}

export interface ConnectorDiagnostic {
  code: string;
  severity: "error" | "warning";
  message: string;
  row: number | null;
  column: string | null;
  cell_ref: string | null;
}

export interface WorksheetDescriptor {
  index: number;
  name: string;
  state: "visible" | "hidden" | "veryHidden";
  is_supported_sheet: boolean;
  is_empty: boolean | null;
}

export interface ConnectorInfoResponse {
  snapshot_id: string;
  dataset_id: string;
  original_filename: string;
  source_format: "csv" | "xlsx";
  connector_version: string;
  selection_required: boolean;
  date_system: "1900" | "1904" | null;
  worksheets: WorksheetDescriptor[];
  default_config: Record<string, unknown>;
  diagnostics: ConnectorDiagnostic[];
}

export interface MaterializeSnapshotRequest {
  source_format: "csv" | "xlsx";
  encoding?: "utf-8";
  csv_delimiter_mode?: "auto" | "explicit";
  csv_delimiter?: "," | ";" | "\t" | "|" | null;
  has_header?: boolean;
  header_row_index?: number;
  blank_row_policy?: "preserve" | "reject";
  xlsx_sheet_name?: string | null;
  xlsx_table_range?: string | null;
  xlsx_formula_policy?: "reject_formulas" | "cached_value";
}

export interface MaterializationReceiptResponse {
  dataset_id: string;
  source_snapshot_id: string;
  materialization_id: string;
  derived_artifact_id: string;
  connector_version: string;
  canonical_version: string;
  config_fingerprint: string;
  schema_fingerprint: string;
  row_count: number;
  column_count: number;
  canonical_data_format: "parquet";
  artifact_sha256_hex: string;
  byte_size: number;
  warning_summary: Record<string, unknown>;
  reused: boolean;
  created_at_utc: string;
}

export interface SnapshotBrief {
  snapshot_id: string;
  source_artifact_id: string;
  original_filename: string;
  source_format: "csv" | "xlsx";
  byte_size: number;
  sha256_hex: string;
  created_at_utc: string;
}

export interface LatestSuccessfulMaterializationRef {
  materialization_id: string;
  source_snapshot_id: string;
  derived_artifact_id: string;
  row_count: number;
  column_count: number;
  derived_byte_size: number;
  derived_sha256_hex: string;
  connector_version: string;
  canonical_version: string;
  config_fingerprint: string;
  schema_fingerprint: string;
  created_at_utc: string;
  matches_latest_source: boolean;
  selection_basis: string;
}

export interface DiagnosticsSummary {
  items: ConnectorDiagnostic[];
  omitted_count: number;
}

export interface MaterializationSummary {
  materialization_id: string;
  source_snapshot_id: string;
  dataset_id: string;
  status: "succeeded" | "failed";
  processing_status: ProcessingStatus;
  connector_version: string;
  canonical_version: string;
  source_format: "csv" | "xlsx";
  config_fingerprint: string;
  schema_fingerprint: string | null;
  derived_artifact_id: string | null;
  derived_byte_size: number | null;
  derived_sha256_hex: string | null;
  row_count: number | null;
  column_count: number | null;
  error_code: string | null;
  diagnostics: DiagnosticsSummary;
  created_at_utc: string;
  completed_at_utc: string;
  integrity_status: IntegrityStatus;
  integrity_check_level: IntegrityLevel;
}

export interface DatasetSummary {
  dataset_id: string;
  name: string;
  created_at_utc: string;
  updated_at_utc: string;
  snapshot_count: number;
  successful_materialization_count: number;
  latest_source_snapshot: SnapshotBrief | null;
  latest_source_processing_status: ProcessingStatus;
  latest_source_attempt: MaterializationSummary | null;
  latest_successful_materialization: LatestSuccessfulMaterializationRef | null;
  integrity_status: IntegrityStatus;
  integrity_check_level: IntegrityLevel;
  active_deletion_status: string | null;
}

export interface DatasetRegistryResponse {
  items: DatasetSummary[];
  limit: number;
  sort: "created_desc";
  has_more: boolean;
  next_cursor: string | null;
}

export interface DatasetDetailResponse {
  dataset_id: string;
  name: string;
  created_at_utc: string;
  updated_at_utc: string;
  snapshot_count: number;
  successful_materialization_count: number;
  latest_source_snapshot: SnapshotBrief | null;
  latest_source_processing_status: ProcessingStatus;
  latest_source_integrity_status: IntegrityStatus;
  latest_source_integrity_level: IntegrityLevel;
  latest_source_attempt: MaterializationSummary | null;
  latest_successful_materialization: LatestSuccessfulMaterializationRef | null;
  latest_successful_integrity_status: IntegrityStatus;
  latest_successful_integrity_level: IntegrityLevel;
  active_deletion_status: string | null;
}

export interface SnapshotHistoryItem {
  snapshot_id: string;
  dataset_id: string;
  source_artifact_id: string;
  original_filename: string;
  source_format: "csv" | "xlsx";
  byte_size: number;
  sha256_hex: string;
  created_at_utc: string;
  processing_status: ProcessingStatus;
  attempt_count: number;
  latest_attempt: MaterializationSummary | null;
  latest_successful_materialization_id: string | null;
  integrity_status: IntegrityStatus;
  integrity_check_level: IntegrityLevel;
}

export interface SnapshotHistoryResponse {
  dataset_id: string;
  items: SnapshotHistoryItem[];
  limit: number;
  sort: "created_desc";
  has_more: boolean;
  next_cursor: string | null;
}

export interface SchemaColumn {
  name: string;
  position: number;
  source_column_ref: string;
  dtype: "String";
  nullable: boolean;
}

export interface RegisteredSchemaResponse {
  materialization_id: string;
  dataset_id: string;
  source_snapshot_id: string;
  schema_fingerprint: string;
  canonical_version: string;
  connector_version: string;
  source_format: "csv" | "xlsx";
  nullability_policy: "all_nullable_string";
  has_header: boolean;
  header_row_index: number;
  date_system: "1900" | "1904" | null;
  resolved_delimiter: string | null;
  selected_sheet_name: string | null;
  column_count: number;
  row_count: number;
  columns: SchemaColumn[];
  provenance_summary: Record<string, unknown> | null;
  schema_source: "registered_metadata";
}

export interface PreviewSourcePosition {
  source_format: "csv" | "xlsx";
  logical_record_number: number | null;
  physical_line_number: number | null;
  physical_line_known: boolean;
  worksheet_name: string | null;
  worksheet_row_number: number | null;
  header_row_index: number;
  has_header: boolean;
}

export interface PreviewRow {
  canonical_row_index: number;
  source_position: PreviewSourcePosition;
  values: (string | null)[];
}

export interface TruncatedCellDescriptor {
  canonical_row_index: number;
  projected_column_index: number;
  original_utf8_bytes: number;
  returned_utf8_bytes: number;
  truncated: true;
}

export interface CanonicalPreviewResponse {
  dataset_id: string;
  source_snapshot_id: string;
  materialization_id: string;
  derived_artifact_id: string;
  schema_fingerprint: string;
  canonical_version: string;
  connector_version: string;
  source_format: "csv" | "xlsx";
  integrity_check_level: "level_2_checksum";
  integrity_status: "checksum_verified";
  provenance_granularity: string;
  total_rows: number;
  total_columns: number;
  selected_columns: SchemaColumn[];
  default_columns_applied: boolean;
  omitted_default_columns: number;
  offset: number;
  requested_limit: number;
  returned_rows: number;
  rows: PreviewRow[];
  truncated_cells: TruncatedCellDescriptor[];
  has_more: boolean;
  next_offset: number | null;
  response_budget_limited: boolean;
  serialized_bytes: number;
}

export interface ProfilingHistoryItem {
  profile_id: string;
  profile_identity_fingerprint: string;
  configuration_fingerprint: string;
  algorithm_version: string;
  result_schema_version: string;
  profile_byte_size: number;
  profile_result_sha256: string;
  created_at_utc: string;
}

export interface ProfilingHistoryResponse {
  items: ProfilingHistoryItem[];
  next_cursor: string | null;
}

export interface ProfilingExecutionResponse {
  profile_id: string;
  dataset_id: string;
  source_snapshot_id: string;
  materialization_id: string;
  profile_identity_fingerprint: string;
  configuration_fingerprint: string;
  algorithm_version: string;
  result_schema_version: string;
  created_at_utc: string;
  reused: boolean;
  profile_byte_size: number;
  profile_result_sha256: string;
  summary: Record<string, unknown>;
}

export interface ProfilingDetailResponse {
  profile_id: string;
  dataset_id: string;
  source_snapshot_id: string;
  materialization_id: string;
  profile_identity_fingerprint: string;
  configuration_fingerprint: string;
  algorithm_version: string;
  result_schema_version: string;
  created_at_utc: string;
  profile_byte_size: number;
  profile_result_sha256: string;
  profile: Record<string, unknown>;
}

export interface DeletionPlanIssue {
  code: string;
  severity: "warning" | "blocker";
  message: string;
  entity_type: string;
  artifact_category: string | null;
}

export interface DeletionImpactSummary {
  dataset_count: number;
  source_snapshot_count: number;
  ingestion_record_count: number;
  materialization_count: number;
  succeeded_materialization_count: number;
  failed_materialization_count: number;
  profile_record_count: number;
  quality_assessment_record_count: number;
  transformation_execution_count: number;
  transformation_auth_count: number;
  pipeline_auth_count: number;
  recommendation_set_count: number;
  total_artifact_count: number;
  artifact_counts_by_category: Record<string, number>;
  present_artifact_count: number;
  missing_artifact_count: number;
  size_mismatch_artifact_count: number;
  blocked_artifact_count: number;
  same_content_other_dataset_artifact_count: number;
  registered_artifact_bytes: number;
  observed_file_bytes: number;
  reclaimable_storage_guarantee: "not_guaranteed";
}

export interface DatasetDeletionPlanResponse {
  plan_version: string;
  dataset_id: string;
  dataset_name: string;
  eligibility: "eligible" | "eligible_with_warnings" | "blocked";
  plan_fingerprint: string;
  verification_level: "level_1_presence_and_ownership";
  generated_at_utc: string;
  impact: DeletionImpactSummary;
  warnings: DeletionPlanIssue[];
  blockers: DeletionPlanIssue[];
  total_warning_count: number;
  total_blocker_count: number;
  warnings_truncated: boolean;
  blockers_truncated: boolean;
  execution_available: boolean;
  deletion_supported: boolean;
}

export interface DeletionAuthorizationResponse {
  dataset_id: string;
  plan_fingerprint: string;
  confirmation_token: string;
  token_version: number;
  purpose: "dataset_deletion";
  eligibility: "eligible" | "eligible_with_warnings";
  issued_at_utc: string;
  expires_at_utc: string;
  ttl_seconds: number;
  execution_available: boolean;
  deletion_supported: boolean;
}

export interface DeletionOperationStatusResponse {
  operation_id: string;
  dataset_id: string;
  status: string;
  metadata_deleted: boolean;
  cleanup_complete: boolean;
  recovery_required: boolean;
  replayed: boolean;
  expected_snapshot_count: number;
  expected_ingestion_count: number;
  expected_materialization_count: number;
  expected_artifact_count: number;
  deleted_snapshot_count: number;
  deleted_ingestion_count: number;
  deleted_materialization_count: number;
  deleted_artifact_count: number;
  purged_file_count: number;
  missing_file_count: number;
  restored_file_count: number;
  error_code: string | null;
  created_at_utc: string;
  updated_at_utc: string;
  completed_at_utc: string | null;
}

export interface QualityAssessmentHistoryItem {
  assessment_id: string;
  profile_id: string;
  assessment_identity_fingerprint: string;
  assessment_configuration_fingerprint: string;
  assessment_config_version: string;
  metric_registry_version: string;
  algorithm_version: string;
  result_schema_version: string;
  overall_outcome: string;
  is_observation_only: boolean;
  total_configured_rules: number;
  passed_rules: number;
  failed_rules: number;
  unevaluated_rules: number;
  critical_failed_rules: number;
  critical_unevaluated_rules: number;
  observation_count: number;
  assessment_byte_size: number;
  assessment_result_sha256: string;
  created_at_utc: string;
}

export interface QualityAssessmentHistoryResponse {
  items: QualityAssessmentHistoryItem[];
  next_cursor: string | null;
  response_budget_limited: boolean;
}

export interface QualityAssessmentExecutionResponse {
  assessment_id: string;
  profile_id: string;
  materialization_id: string;
  observation_count: number;
  reused: boolean;
  summary: {
    total_configured_rules: number;
    passed_rules: number;
    failed_rules: number;
    unevaluated_rules: number;
    critical_failed_rules: number;
    overall_outcome: string;
  };
}

export interface QualityOutcomeConditions {
  is_observation_only: boolean;
  all_configured_rules_passed: boolean;
  has_failed_expectations: boolean;
  has_unevaluated_expectations: boolean;
  has_critical_failure: boolean;
  has_unresolved_critical_evidence: boolean;
}

export interface QualityAssessmentSummaryMetrics {
  total_configured_rules: number;
  passed_rules: number;
  failed_rules: number;
  unevaluated_rules: number;
  critical_failed_rules: number;
  critical_unevaluated_rules: number;
  failures_by_severity: {
    critical: number;
    standard: number;
    warning: number;
    informational: number;
  };
  rule_satisfaction_score: unknown;
  evaluation_coverage: unknown;
  overall_outcome: string;
}

export interface QualityAssessmentSummaryResponse {
  assessment_id: string;
  dataset_id: string;
  source_snapshot_id: string;
  materialization_id: string;
  canonical_artifact_id: string;
  profile_id: string;
  profile_identity_fingerprint: string;
  profile_result_sha256: string;
  canonical_artifact_sha256: string;
  canonical_schema_fingerprint: string;
  profiling_configuration_fingerprint: string;
  assessment_config_version: string;
  assessment_configuration_fingerprint: string;
  metric_registry_version: string;
  algorithm_version: string;
  result_schema_version: string;
  evidence_trust_boundary: string;
  assessment_identity_fingerprint: string;
  created_at_utc: string;
  assessment_byte_size: number;
  assessment_result_sha256: string;
  observation_count: number;
  summary: QualityAssessmentSummaryMetrics;
  outcome_conditions: QualityOutcomeConditions;
}

export interface QualityObservationItem {
  metric_id: string;
  scope: string;
  column_name: string | null;
  population: string;
  unit: string;
  availability: string;
  count_value: number | null;
  numerator: number | null;
  denominator: number | null;
  explanation_code: string;
}

export interface QualityObservationsResponse {
  assessment_id: string;
  profile_id: string;
  items: QualityObservationItem[];
  limit: number;
  offset: number;
  returned_count: number;
  total_count: number;
  unfiltered_total_count: number;
  has_more: boolean;
  next_offset: number | null;
  response_budget_limited: boolean;
}

export interface QualityObservedMeasurement {
  unit: string;
  availability: string;
  count_value: number | null;
  numerator: number | null;
  denominator: number | null;
  explanation_code: string;
}

export interface QualityRuleOutcomeItem {
  rule_id: string | null;
  metric_id: string;
  scope: string;
  column_name: string | null;
  population: string;
  operator: string;
  expected_threshold: string;
  observed_measurement: QualityObservedMeasurement;
  status: string;
  severity: string;
  reason_code: string | null;
  evidence_profile_id: string;
  explanation: string;
}

export interface QualityOutcomesResponse {
  assessment_id: string;
  profile_id: string;
  items: QualityRuleOutcomeItem[];
  limit: number;
  offset: number;
  returned_count: number;
  total_count: number;
  unfiltered_total_count: number;
  has_more: boolean;
  next_offset: number | null;
  response_budget_limited: boolean;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** Narrow runtime guard confirming an API envelope is a JSON object with required keys. */
// eslint-disable-next-line @typescript-eslint/no-unnecessary-type-parameters
export function expectObjectWithKeys<T>(data: unknown, requiredKeys: readonly string[]): T | null {
  if (!isRecord(data)) {
    return null;
  }
  for (const key of requiredKeys) {
    if (!Object.hasOwn(data, key)) {
      return null;
    }
  }
  return data as unknown as T;
}
