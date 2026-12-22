/** Runtime-validated TypeScript contracts matching backend Part 4–5 pipeline APIs. */

export type PipelineApprovalStatus = "draft" | "approved" | "rejected" | "retired";
export type QualityContractSeverity = "CRITICAL" | "STANDARD" | "WARNING";
export type QualityContractPredicate = "not_null" | "numeric_comparison" | "allowed_values";
export type QualityContractOperator = "eq" | "ne" | "gt" | "gte" | "lt" | "lte";
export type SchemaDriftStatus =
  | "matched"
  | "reordered_only"
  | "compatible_rename_candidate"
  | "ambiguous_drift"
  | "incompatible_drift";
export type RecoveryDecisionStatus = "approved" | "rejected" | "expired" | "consumed";

export interface PipelineSummary {
  pipeline_id: string;
  name: string;
  description: string;
  schema_version: string;
  created_at_utc: string;
  updated_at_utc: string;
}

export interface PipelineListResponse {
  items: PipelineSummary[];
  next_cursor: string | null;
}

export interface PipelineVersionSummary {
  pipeline_id: string;
  version_id: string;
  version_number: number;
  approval_status: PipelineApprovalStatus;
  step_count: number;
  expected_input_schema_fingerprint: string;
  predicted_output_schema_fingerprint: string;
  definition_fingerprint: string;
  notes: string;
  approval_decision_id: string | null;
  approved_at_utc: string | null;
  rejected_at_utc: string | null;
  retired_at_utc: string | null;
  created_at_utc: string;
}

export interface PipelineDetailResponse extends PipelineSummary {
  versions: PipelineVersionSummary[];
  total_versions: number;
}

export interface PipelineApprovalDecision {
  decision_id: string;
  pipeline_id: string;
  version_id: string;
  version_number: number;
  definition_fingerprint: string;
  previous_status: string;
  new_status: string;
  explicit_confirmation: boolean;
  reason_code: string;
  decision_note: string;
  decided_by: string;
  decided_at_utc: string;
}

export interface QualityContractRule {
  rule_id: string;
  column_name: string;
  severity: QualityContractSeverity;
  predicate: QualityContractPredicate;
  operator?: QualityContractOperator;
  threshold?: string | number;
  values?: (string | number | boolean)[];
}

export interface DuplicateHandlingConfig {
  key_columns: string[];
  exact_duplicate_disposition: "block" | "deduplicate";
  missing_identifier_policy?: {
    action: "accept" | "quarantine";
    severity?: "STANDARD" | "CRITICAL";
  };
  timestamp_canonicalization?: {
    naive_timestamp_policy: "reject" | "explicit_zone";
    explicit_timezone?: string;
    aware_timestamps?: "normalize_utc";
  };
}

export interface QualityContractPayload {
  schema_version: "pipeline_quality_contract_v1" | "pipeline_quality_contract_v2";
  rules: QualityContractRule[];
  standard_tolerance_percent: string;
  duplicate_handling?: DuplicateHandlingConfig | null;
}

export interface PipelineVersionDetailResponse {
  pipeline: PipelineSummary;
  version: PipelineVersionSummary;
  quality_contract: QualityContractPayload | null;
  approval_history: PipelineApprovalDecision[];
}

export interface TransformationSchemaColumnPayload {
  name: string;
  position: number;
  column_type: {
    logical_type: "String" | "Int64" | "Decimal" | "Boolean" | "Date";
    precision?: number;
    scale?: number;
  };
  nullable: boolean;
}

export interface TransformationSchemaPayload {
  representation_version: "canonical_v1";
  columns: TransformationSchemaColumnPayload[];
}

export interface PipelineStepPayload {
  step_index: number;
  step_id: string;
  label?: string;
  configuration: {
    config_version: "transformation_configuration_v1";
    operation:
      | "rename_columns"
      | "trim_whitespace"
      | "replace_values"
      | "normalize_missing_values"
      | "cast_column"
      | "remove_exact_duplicates";
    parameters: Record<string, unknown>;
  };
}

export interface PipelineCreateRequest {
  pipeline_id: string;
  name: string;
  description?: string;
}

export interface PipelineVersionCreateRequest {
  version_id: string;
  expected_input_schema: TransformationSchemaPayload;
  steps: PipelineStepPayload[];
  quality_contract?: QualityContractPayload;
  notes?: string;
}

export interface PipelineApprovalDecisionRequest {
  target_status: "approved" | "rejected" | "retired";
  explicit_confirmation: boolean;
  expected_definition_fingerprint: string;
  reason_code: string;
  decision_note: string;
  decided_by: string;
}

export interface PipelineAuthorizationResponse {
  confirmation_token: string;
  token_version: number;
  purpose: string;
  pipeline_id: string;
  version_id: string;
  version_number: number;
  definition_fingerprint: string;
  dataset_id: string;
  source_snapshot_id: string;
  materialization_id: string;
  input_artifact_id: string;
  input_artifact_sha256: string;
  input_schema_fingerprint: string;
  output_schema_fingerprint: string;
  explicit_confirmation: true;
  issued_at_utc: string;
  expires_at_utc: string;
  ttl_seconds: number;
}

export interface QualityContractRuleOutcome {
  rule_id: string;
  severity: QualityContractSeverity;
  violating_source_records: number;
}

export interface QualityContractResult {
  total_source_records: number;
  affected_source_records: number;
  critical_source_records: number;
  standard_source_records: number;
  warning_source_records: number;
  publishable: boolean;
  rule_outcomes: QualityContractRuleOutcome[];
  duplicate_source_records?: number;
  removed_duplicate_source_records?: number;
}

export interface PipelineExecutionReceipt {
  execution_id: string;
  pipeline_id: string;
  version_id: string;
  version_number: number;
  definition_fingerprint: string;
  dataset_id: string;
  source_snapshot_id: string;
  materialization_id: string;
  output_artifact_id: string;
  output_relative_path: string;
  output_sha256_hex: string;
  output_byte_size: number;
  output_representation_version: string;
  output_schema_fingerprint: string;
  integrity_verified: boolean;
  completed_at_utc: string;
  quality_contract_result: QualityContractResult | null;
}

export interface SchemaRenameCandidate {
  expected_column_name: string;
  incoming_column_name: string;
  expected_position: number;
  incoming_position: number;
  expected_logical_type: string;
  incoming_logical_type: string;
  nullable_compatible: boolean;
  confidence_note: string;
  requires_approval: boolean;
  auto_applied: boolean;
}

export interface SchemaDriftIssue {
  reason: string;
  column_name: string | null;
  expected_position: number | null;
  actual_position: number | null;
  detail: string;
}

export interface SchemaDriftReport {
  status: SchemaDriftStatus;
  is_compatible: boolean;
  requires_approval: boolean;
  auto_applied: boolean;
  expected_schema_fingerprint: string;
  actual_schema_fingerprint: string;
  missing_columns: string[];
  unexpected_columns: string[];
  reordered_columns: string[];
  type_mismatches: string[];
  nullability_mismatches: string[];
  representation_mismatch: boolean;
  rename_candidate: SchemaRenameCandidate | null;
  issues: SchemaDriftIssue[];
}

export interface PipelineRecoveryRecord {
  recovery_id: string;
  pipeline_id: string;
  version_id: string;
  materialization_id: string;
  dataset_id: string;
  status: RecoveryDecisionStatus;
  proposed_mapping: Record<string, string>;
  mapping_fingerprint: string;
  expected_schema_fingerprint: string;
  actual_schema_fingerprint: string;
  drift_status: string;
  decided_by: string;
  decision_note: string;
  explicit_confirmation: boolean;
  created_at_utc: string;
  expires_at_utc: string;
  consumed_at_utc: string | null;
}

export interface PipelineRecoveryDecisionResponse extends PipelineRecoveryRecord {
  recovery_token?: string | undefined;
  mapped_schema_fingerprint?: string | undefined;
}

// --- Runtime validators for untyped dict endpoints ---

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isString(value: unknown): value is string {
  return typeof value === "string";
}

function isNumber(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value);
}

function isBoolean(value: unknown): value is boolean {
  return typeof value === "boolean";
}

function isStringArray(value: unknown): value is string[] {
  return Array.isArray(value) && value.every(isString);
}

function isApprovalStatus(value: unknown): value is PipelineApprovalStatus {
  return value === "draft" || value === "approved" || value === "rejected" || value === "retired";
}

function isDriftStatus(value: unknown): value is SchemaDriftStatus {
  return (
    value === "matched" ||
    value === "reordered_only" ||
    value === "compatible_rename_candidate" ||
    value === "ambiguous_drift" ||
    value === "incompatible_drift"
  );
}

function isRecoveryStatus(value: unknown): value is RecoveryDecisionStatus {
  return value === "approved" || value === "rejected" || value === "expired" || value === "consumed";
}

export function parsePipelineSummary(raw: unknown): PipelineSummary | null {
  if (!isRecord(raw)) return null;
  if (
    !isString(raw.pipeline_id) ||
    !isString(raw.name) ||
    !isString(raw.description) ||
    !isString(raw.schema_version) ||
    !isString(raw.created_at_utc) ||
    !isString(raw.updated_at_utc)
  ) {
    return null;
  }
  return raw as unknown as PipelineSummary;
}

export function parsePipelineListResponse(raw: unknown): PipelineListResponse | null {
  if (!isRecord(raw) || !Array.isArray(raw.items)) return null;
  const items: PipelineSummary[] = [];
  for (const item of raw.items) {
    const parsed = parsePipelineSummary(item);
    if (!parsed) return null;
    items.push(parsed);
  }
  if (raw.next_cursor !== null && raw.next_cursor !== undefined && !isString(raw.next_cursor)) {
    return null;
  }
  return { items, next_cursor: raw.next_cursor ?? null };
}

export function parsePipelineVersionSummary(raw: unknown): PipelineVersionSummary | null {
  if (!isRecord(raw)) return null;
  if (
    !isString(raw.pipeline_id) ||
    !isString(raw.version_id) ||
    !isNumber(raw.version_number) ||
    !isApprovalStatus(raw.approval_status) ||
    !isNumber(raw.step_count) ||
    !isString(raw.expected_input_schema_fingerprint) ||
    !isString(raw.predicted_output_schema_fingerprint) ||
    !isString(raw.definition_fingerprint) ||
    !isString(raw.notes) ||
    !isString(raw.created_at_utc)
  ) {
    return null;
  }
  return raw as unknown as PipelineVersionSummary;
}

export function parsePipelineDetailResponse(raw: unknown): PipelineDetailResponse | null {
  const base = parsePipelineSummary(raw);
  if (!base || !isRecord(raw) || !Array.isArray(raw.versions) || !isNumber(raw.total_versions)) {
    return null;
  }
  const versions: PipelineVersionSummary[] = [];
  for (const v of raw.versions) {
    const parsed = parsePipelineVersionSummary(v);
    if (!parsed) return null;
    versions.push(parsed);
  }
  return { ...base, versions, total_versions: raw.total_versions };
}

export function parseQualityContractPayload(raw: unknown): QualityContractPayload | null {
  if (raw === null || raw === undefined) return null;
  if (!isRecord(raw)) return null;
  if (
    raw.schema_version !== "pipeline_quality_contract_v1" &&
    raw.schema_version !== "pipeline_quality_contract_v2"
  ) {
    return null;
  }
  if (!Array.isArray(raw.rules)) return null;
  if (!isString(raw.standard_tolerance_percent)) return null;
  return raw as unknown as QualityContractPayload;
}

export function parsePipelineVersionDetailResponse(
  raw: unknown,
): PipelineVersionDetailResponse | null {
  if (!isRecord(raw)) return null;
  const pipeline = parsePipelineSummary(raw.pipeline);
  const version = parsePipelineVersionSummary(raw.version);
  if (!pipeline || !version || !Array.isArray(raw.approval_history)) return null;
  let quality_contract: QualityContractPayload | null = null;
  if (raw.quality_contract !== null && raw.quality_contract !== undefined) {
    const parsedQc = parseQualityContractPayload(raw.quality_contract);
    if (!parsedQc) return null;
    quality_contract = parsedQc;
  }
  return {
    pipeline,
    version,
    quality_contract,
    approval_history: raw.approval_history as PipelineApprovalDecision[],
  };
}

export function parsePipelineApprovalDecision(raw: unknown): PipelineApprovalDecision | null {
  if (!isRecord(raw)) return null;
  if (
    !isString(raw.decision_id) ||
    !isString(raw.pipeline_id) ||
    !isString(raw.version_id) ||
    !isNumber(raw.version_number) ||
    !isString(raw.definition_fingerprint) ||
    !isString(raw.previous_status) ||
    !isString(raw.new_status) ||
    !isBoolean(raw.explicit_confirmation) ||
    !isString(raw.reason_code) ||
    !isString(raw.decision_note) ||
    !isString(raw.decided_by) ||
    !isString(raw.decided_at_utc)
  ) {
    return null;
  }
  return raw as unknown as PipelineApprovalDecision;
}

export function parsePipelineAuthorizationResponse(
  raw: unknown,
): PipelineAuthorizationResponse | null {
  if (!isRecord(raw)) return null;
  if (
    !isString(raw.confirmation_token) ||
    !isString(raw.pipeline_id) ||
    !isString(raw.version_id) ||
    !isNumber(raw.version_number) ||
    !isString(raw.definition_fingerprint) ||
    !isString(raw.dataset_id) ||
    !isString(raw.materialization_id) ||
    !isString(raw.input_artifact_sha256) ||
    !isString(raw.expires_at_utc) ||
    raw.explicit_confirmation !== true
  ) {
    return null;
  }
  return raw as unknown as PipelineAuthorizationResponse;
}

export function parsePipelineExecutionReceipt(raw: unknown): PipelineExecutionReceipt | null {
  if (!isRecord(raw)) return null;
  if (
    !isString(raw.execution_id) ||
    !isString(raw.pipeline_id) ||
    !isString(raw.version_id) ||
    !isNumber(raw.version_number) ||
    !isString(raw.definition_fingerprint) ||
    !isString(raw.dataset_id) ||
    !isString(raw.source_snapshot_id) ||
    !isString(raw.materialization_id) ||
    !isString(raw.output_artifact_id) ||
    !isString(raw.output_relative_path) ||
    !isString(raw.output_sha256_hex) ||
    !isNumber(raw.output_byte_size) ||
    !isString(raw.output_representation_version) ||
    !isString(raw.output_schema_fingerprint) ||
    !isBoolean(raw.integrity_verified) ||
    !isString(raw.completed_at_utc)
  ) {
    return null;
  }
  if (
    raw.quality_contract_result !== null &&
    raw.quality_contract_result !== undefined &&
    !isRecord(raw.quality_contract_result)
  ) {
    return null;
  }
  return raw as unknown as PipelineExecutionReceipt;
}

export function parseSchemaDriftReport(raw: unknown): SchemaDriftReport | null {
  if (!isRecord(raw)) return null;
  if (
    !isDriftStatus(raw.status) ||
    !isBoolean(raw.is_compatible) ||
    !isBoolean(raw.requires_approval) ||
    !isBoolean(raw.auto_applied) ||
    !isString(raw.expected_schema_fingerprint) ||
    !isString(raw.actual_schema_fingerprint) ||
    !isStringArray(raw.missing_columns) ||
    !isStringArray(raw.unexpected_columns) ||
    !isStringArray(raw.reordered_columns) ||
    !isStringArray(raw.type_mismatches) ||
    !isStringArray(raw.nullability_mismatches) ||
    !isBoolean(raw.representation_mismatch) ||
    !Array.isArray(raw.issues)
  ) {
    return null;
  }
  return raw as unknown as SchemaDriftReport;
}

export function parsePipelineRecoveryRecord(raw: unknown): PipelineRecoveryRecord | null {
  if (!isRecord(raw)) return null;
  if (
    !isString(raw.recovery_id) ||
    !isString(raw.pipeline_id) ||
    !isString(raw.version_id) ||
    !isString(raw.materialization_id) ||
    !isString(raw.dataset_id) ||
    !isRecoveryStatus(raw.status) ||
    !isRecord(raw.proposed_mapping) ||
    !isString(raw.mapping_fingerprint) ||
    !isString(raw.expected_schema_fingerprint) ||
    !isString(raw.actual_schema_fingerprint) ||
    !isString(raw.drift_status) ||
    !isString(raw.decided_by) ||
    !isString(raw.decision_note) ||
    !isBoolean(raw.explicit_confirmation) ||
    !isString(raw.created_at_utc) ||
    !isString(raw.expires_at_utc)
  ) {
    return null;
  }
  for (const val of Object.values(raw.proposed_mapping)) {
    if (!isString(val)) return null;
  }
  return raw as unknown as PipelineRecoveryRecord;
}

export function parsePipelineRecoveryDecisionResponse(
  raw: unknown,
): PipelineRecoveryDecisionResponse | null {
  const base = parsePipelineRecoveryRecord(raw);
  if (!base || !isRecord(raw)) return null;
  if (raw.recovery_token !== undefined && raw.recovery_token !== null && !isString(raw.recovery_token)) {
    return null;
  }
  if (
    raw.mapped_schema_fingerprint !== undefined &&
    raw.mapped_schema_fingerprint !== null &&
    !isString(raw.mapped_schema_fingerprint)
  ) {
    return null;
  }
  return raw as unknown as PipelineRecoveryDecisionResponse;
}
