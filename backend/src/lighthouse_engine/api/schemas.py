"""Pydantic v2 HTTP transport schemas for Lighthouse API v1."""

from __future__ import annotations

import datetime as dt
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class ConnectorDiagnosticSchema(BaseModel):
    """Public diagnostic warning or error returned by connector inspection/materialization."""

    model_config = ConfigDict(extra="forbid")

    code: str = Field(min_length=1)
    severity: Literal["error", "warning"]
    message: str = Field(min_length=1)
    row: int | None = None
    column: str | None = None
    cell_ref: str | None = None


class WorksheetDescriptorSchema(BaseModel):
    """Safe worksheet discovery entry without exposing internal ZIP paths."""

    model_config = ConfigDict(extra="forbid")

    index: int = Field(ge=0)
    name: str
    state: Literal["visible", "hidden", "veryHidden"]
    is_supported_sheet: bool
    is_empty: bool | None = None


class ConnectorInfoResponse(BaseModel):
    """Read-only connector discovery response for a verified source snapshot."""

    model_config = ConfigDict(extra="forbid")

    snapshot_id: str = Field(min_length=1)
    dataset_id: str = Field(min_length=1)
    original_filename: str = Field(min_length=1)
    source_format: Literal["csv", "xlsx"]
    connector_version: str = Field(min_length=1)
    selection_required: bool
    date_system: Literal["1900", "1904"] | None = None
    worksheets: list[WorksheetDescriptorSchema]
    default_config: dict[str, Any]
    diagnostics: list[ConnectorDiagnosticSchema]


class MaterializeSnapshotRequest(BaseModel):
    """Explicit validated connector configuration for canonical Parquet materialization."""

    model_config = ConfigDict(extra="forbid")

    source_format: Literal["csv", "xlsx"]
    encoding: Literal["utf-8"] = "utf-8"
    csv_delimiter_mode: Literal["auto", "explicit"] = "auto"
    csv_delimiter: Literal[",", ";", "\t", "|"] | None = None
    has_header: bool = True
    header_row_index: int = Field(default=1, ge=1)
    blank_row_policy: Literal["preserve", "reject"] = "preserve"
    xlsx_sheet_name: str | None = None
    xlsx_table_range: str | None = None
    xlsx_formula_policy: Literal["reject_formulas", "cached_value"] = "reject_formulas"


class MaterializationReceiptResponse(BaseModel):
    """Structured receipt for committed or reused derived Parquet materialization."""

    model_config = ConfigDict(extra="forbid")

    dataset_id: str = Field(min_length=1)
    source_snapshot_id: str = Field(min_length=1)
    materialization_id: str = Field(min_length=1)
    derived_artifact_id: str = Field(min_length=1)
    connector_version: str = Field(min_length=1)
    canonical_version: str = Field(min_length=1)
    config_fingerprint: str = Field(min_length=64, max_length=64)
    schema_fingerprint: str = Field(min_length=64, max_length=64)
    row_count: int = Field(ge=0)
    column_count: int = Field(ge=0)
    canonical_data_format: Literal["parquet"]
    artifact_sha256_hex: str = Field(min_length=64, max_length=64)
    byte_size: int = Field(ge=1)
    warning_summary: dict[str, Any]
    reused: bool
    created_at_utc: dt.datetime


class ProfilingRequest(BaseModel):
    """Strict manual profiling configuration request."""

    model_config = ConfigDict(extra="forbid")

    potential_missing_markers: tuple[str, ...] | None = None
    max_scientific_exponent_analysis: int = Field(default=10_000, ge=1, le=1_000_000)


class ProfilingExecutionResponse(BaseModel):
    """Compact newly-created or reused production profile receipt."""

    model_config = ConfigDict(extra="forbid")

    profile_id: str
    dataset_id: str
    source_snapshot_id: str
    materialization_id: str
    profile_identity_fingerprint: str
    configuration_fingerprint: str
    algorithm_version: str
    result_schema_version: str
    created_at_utc: dt.datetime
    reused: bool
    profile_byte_size: int = Field(ge=0)
    profile_result_sha256: str
    summary: dict[str, Any]


class ProfilingHistoryItemSchema(BaseModel):
    """Compact profile history summary omitting profile_json."""

    model_config = ConfigDict(extra="forbid")

    profile_id: str
    profile_identity_fingerprint: str
    configuration_fingerprint: str
    algorithm_version: str
    result_schema_version: str
    profile_byte_size: int = Field(ge=0)
    profile_result_sha256: str
    created_at_utc: dt.datetime


class ProfilingHistoryResponse(BaseModel):
    """Bounded profile history page."""

    model_config = ConfigDict(extra="forbid")

    items: list[ProfilingHistoryItemSchema]
    next_cursor: str | None = None


class ProfilingDetailResponse(BaseModel):
    """Complete validated aggregate profile detail."""

    model_config = ConfigDict(extra="forbid")

    profile_id: str
    dataset_id: str
    source_snapshot_id: str
    materialization_id: str
    profile_identity_fingerprint: str
    configuration_fingerprint: str
    algorithm_version: str
    result_schema_version: str
    created_at_utc: dt.datetime
    profile_byte_size: int = Field(ge=0)
    profile_result_sha256: str
    profile: dict[str, Any]


class MutationTokenResponse(BaseModel):
    """Short-lived process-scoped local mutation token returned over verified same-origin API."""

    model_config = ConfigDict(extra="forbid")

    token: str = Field(min_length=16)
    header_name: Literal["X-Lighthouse-Mutation-Token"]
    required_header_name: Literal["X-Lighthouse-Request"]
    required_header_value: Literal["1"]


class IngestionReceiptResponse(BaseModel):
    """Structured receipt for an accepted immutable original source snapshot."""

    model_config = ConfigDict(extra="forbid")

    dataset_id: str = Field(min_length=1)
    snapshot_id: str = Field(min_length=1)
    artifact_id: str = Field(min_length=1)
    dataset_name: str = Field(min_length=1)
    original_filename: str = Field(min_length=1)
    source_format: Literal["csv", "xlsx"]
    byte_size: int = Field(ge=1)
    sha256_hex: str = Field(min_length=64, max_length=64)
    created_at_utc: dt.datetime
    ingestion_status: Literal["accepted"]
    parsing_status: Literal["not_parsed"]
    idempotent_replay: bool


class HealthResponse(BaseModel):
    """Liveness probe response."""

    model_config = ConfigDict(extra="forbid")

    status: Literal["ok"]
    service: Literal["lighthouse"]


class ReadinessChecks(BaseModel):
    """Individual foundation readiness checks actually performed."""

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    configuration: Literal["ok", "error"]
    workspace: Literal["ok", "not_initialized", "error"]
    database: Literal["ok", "not_initialized", "error"]
    schema_status: Literal["ok", "not_initialized", "incompatible_schema", "error"] = Field(
        alias="schema"
    )


class ReadinessResponse(BaseModel):
    """Readiness probe response distinguishing liveness from workspace readiness."""

    model_config = ConfigDict(extra="forbid")

    status: Literal["ready", "not_ready"]
    checks: ReadinessChecks


class SystemInfoResponse(BaseModel):
    """Non-sensitive application metadata for local UI/client bootstrap."""

    model_config = ConfigDict(extra="forbid")

    name: Literal["Lighthouse"]
    version: str = Field(min_length=1)
    api_version: Literal["v1"]
    deployment_mode: Literal["local", "test"]
    development_stage: Literal["foundation"]


class ErrorDetail(BaseModel):
    """Safe public error payload returned by all API error responses."""

    model_config = ConfigDict(extra="forbid")

    code: str = Field(min_length=1)
    message: str = Field(min_length=1)
    request_id: str = Field(min_length=1)
    context: dict[str, str | int | bool] | None = None


class ErrorResponse(BaseModel):
    """Consistent HTTP error envelope."""

    model_config = ConfigDict(extra="forbid")

    error: ErrorDetail


class DiagnosticsSummarySchema(BaseModel):
    """Bounded diagnostics collection paired with omitted warning/error count."""

    model_config = ConfigDict(extra="forbid")

    items: list[ConnectorDiagnosticSchema]
    omitted_count: int = Field(ge=0)


ProcessingStatusLiteral = Literal["not_materialized", "materialized", "failed", "unavailable"]
IntegrityLevelLiteral = Literal["none", "level_1_presence", "level_2_checksum"]
IntegrityStatusLiteral = Literal[
    "not_checked",
    "presence_verified",
    "checksum_verified",
    "missing",
    "size_mismatch",
    "checksum_mismatch",
    "invalid_metadata",
    "unavailable",
]


class MaterializationSummarySchema(BaseModel):
    """Compact materialization summary omitting large schema and provenance JSON payloads."""

    model_config = ConfigDict(extra="forbid")

    materialization_id: str = Field(min_length=1)
    source_snapshot_id: str = Field(min_length=1)
    dataset_id: str = Field(min_length=1)
    status: Literal["succeeded", "failed"]
    processing_status: ProcessingStatusLiteral
    connector_version: str = Field(min_length=1)
    canonical_version: str = Field(min_length=1)
    source_format: Literal["csv", "xlsx"]
    config_fingerprint: str = Field(min_length=64, max_length=64)
    schema_fingerprint: str | None = None
    derived_artifact_id: str | None = None
    derived_byte_size: int | None = None
    derived_sha256_hex: str | None = None
    row_count: int | None = None
    column_count: int | None = None
    error_code: str | None = None
    diagnostics: DiagnosticsSummarySchema
    created_at_utc: dt.datetime
    completed_at_utc: dt.datetime
    integrity_status: IntegrityStatusLiteral
    integrity_check_level: IntegrityLevelLiteral


class SnapshotBriefSchema(BaseModel):
    """Compact source snapshot descriptor embedded in dataset registry and detail responses."""

    model_config = ConfigDict(extra="forbid")

    snapshot_id: str = Field(min_length=1)
    source_artifact_id: str = Field(min_length=1)
    original_filename: str = Field(min_length=1)
    source_format: Literal["csv", "xlsx"]
    byte_size: int = Field(ge=0)
    sha256_hex: str = Field(min_length=64, max_length=64)
    created_at_utc: dt.datetime


class LatestSuccessfulMaterializationRefSchema(BaseModel):
    """Explicit newest successful materialization reference (never implied as user-approved)."""

    model_config = ConfigDict(extra="forbid")

    materialization_id: str = Field(min_length=1)
    source_snapshot_id: str = Field(min_length=1)
    derived_artifact_id: str = Field(min_length=1)
    row_count: int = Field(ge=0)
    column_count: int = Field(ge=0)
    derived_byte_size: int = Field(ge=0)
    derived_sha256_hex: str = Field(min_length=64, max_length=64)
    connector_version: str = Field(min_length=1)
    canonical_version: str = Field(min_length=1)
    config_fingerprint: str = Field(min_length=64, max_length=64)
    schema_fingerprint: str = Field(min_length=64, max_length=64)
    created_at_utc: dt.datetime
    matches_latest_source: bool
    selection_basis: Literal["most_recent_successful_by_created_at_desc"]


class DatasetSummarySchema(BaseModel):
    """Paginated dataset registry entry distinguishing latest source from latest success."""

    model_config = ConfigDict(extra="forbid")

    dataset_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    created_at_utc: dt.datetime
    updated_at_utc: dt.datetime
    snapshot_count: int = Field(ge=0)
    successful_materialization_count: int = Field(ge=0)
    latest_source_snapshot: SnapshotBriefSchema | None = None
    latest_source_processing_status: ProcessingStatusLiteral
    latest_source_attempt: MaterializationSummarySchema | None = None
    latest_successful_materialization: LatestSuccessfulMaterializationRefSchema | None = None
    integrity_status: IntegrityStatusLiteral
    integrity_check_level: IntegrityLevelLiteral
    active_deletion_status: str | None = None


class DatasetRegistryResponse(BaseModel):
    """Keyset-paginated dataset registry envelope."""

    model_config = ConfigDict(extra="forbid")

    items: list[DatasetSummarySchema]
    limit: int = Field(ge=1, le=100)
    sort: Literal["created_desc"]
    has_more: bool
    next_cursor: str | None = None


class DatasetDetailResponse(BaseModel):
    """Detailed dataset overview with bounded Level 1 presence verification."""

    model_config = ConfigDict(extra="forbid")

    dataset_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    created_at_utc: dt.datetime
    updated_at_utc: dt.datetime
    snapshot_count: int = Field(ge=0)
    successful_materialization_count: int = Field(ge=0)
    latest_source_snapshot: SnapshotBriefSchema | None = None
    latest_source_processing_status: ProcessingStatusLiteral
    latest_source_integrity_status: IntegrityStatusLiteral
    latest_source_integrity_level: IntegrityLevelLiteral
    latest_source_attempt: MaterializationSummarySchema | None = None
    latest_successful_materialization: LatestSuccessfulMaterializationRefSchema | None = None
    latest_successful_integrity_status: IntegrityStatusLiteral
    latest_successful_integrity_level: IntegrityLevelLiteral
    active_deletion_status: str | None = None


class SnapshotHistoryItemSchema(BaseModel):
    """Source snapshot item in dataset snapshot history."""

    model_config = ConfigDict(extra="forbid")

    snapshot_id: str = Field(min_length=1)
    dataset_id: str = Field(min_length=1)
    source_artifact_id: str = Field(min_length=1)
    original_filename: str = Field(min_length=1)
    source_format: Literal["csv", "xlsx"]
    byte_size: int = Field(ge=0)
    sha256_hex: str = Field(min_length=64, max_length=64)
    created_at_utc: dt.datetime
    processing_status: ProcessingStatusLiteral
    attempt_count: int = Field(ge=0)
    latest_attempt: MaterializationSummarySchema | None = None
    latest_successful_materialization_id: str | None = None
    integrity_status: IntegrityStatusLiteral
    integrity_check_level: IntegrityLevelLiteral


class SnapshotHistoryResponse(BaseModel):
    """Paginated source snapshot history for one dataset."""

    model_config = ConfigDict(extra="forbid")

    dataset_id: str = Field(min_length=1)
    items: list[SnapshotHistoryItemSchema]
    limit: int = Field(ge=1, le=100)
    sort: Literal["created_desc"]
    has_more: bool
    next_cursor: str | None = None


class SnapshotDetailResponse(BaseModel):
    """Detailed single source snapshot metadata and Level 1 availability."""

    model_config = ConfigDict(extra="forbid")

    snapshot_id: str = Field(min_length=1)
    dataset_id: str = Field(min_length=1)
    dataset_name: str = Field(min_length=1)
    source_artifact_id: str = Field(min_length=1)
    original_filename: str = Field(min_length=1)
    source_format: Literal["csv", "xlsx"]
    byte_size: int = Field(ge=0)
    sha256_hex: str = Field(min_length=64, max_length=64)
    created_at_utc: dt.datetime
    processing_status: ProcessingStatusLiteral
    attempt_count: int = Field(ge=0)
    succeeded_count: int = Field(ge=0)
    failed_count: int = Field(ge=0)
    source_integrity_status: IntegrityStatusLiteral
    source_integrity_level: IntegrityLevelLiteral
    latest_attempt: MaterializationSummarySchema | None = None
    latest_successful_materialization: MaterializationSummarySchema | None = None


class MaterializationHistoryResponse(BaseModel):
    """Paginated connector materialization history for a source snapshot."""

    model_config = ConfigDict(extra="forbid")

    snapshot_id: str = Field(min_length=1)
    dataset_id: str = Field(min_length=1)
    status_filter: Literal["succeeded", "failed"] | None = None
    items: list[MaterializationSummarySchema]
    limit: int = Field(ge=1, le=100)
    sort: Literal["created_desc"]
    has_more: bool
    next_cursor: str | None = None


class MaterializationDetailResponse(BaseModel):
    """Complete validated materialization details with Level 1 artifact checks."""

    model_config = ConfigDict(extra="forbid")

    materialization_id: str = Field(min_length=1)
    source_snapshot_id: str = Field(min_length=1)
    dataset_id: str = Field(min_length=1)
    source_artifact_id: str = Field(min_length=1)
    source_sha256_hex: str = Field(min_length=64, max_length=64)
    status: Literal["succeeded", "failed"]
    processing_status: ProcessingStatusLiteral
    connector_version: str = Field(min_length=1)
    canonical_version: str = Field(min_length=1)
    source_format: Literal["csv", "xlsx"]
    config_fingerprint: str = Field(min_length=64, max_length=64)
    connector_config: dict[str, Any]
    schema_fingerprint: str | None = None
    derived_artifact_id: str | None = None
    derived_byte_size: int | None = None
    derived_sha256_hex: str | None = None
    row_count: int | None = None
    column_count: int | None = None
    error_code: str | None = None
    diagnostics: DiagnosticsSummarySchema
    provenance: dict[str, Any] | None = None
    created_at_utc: dt.datetime
    completed_at_utc: dt.datetime
    source_integrity_status: IntegrityStatusLiteral
    source_integrity_level: IntegrityLevelLiteral
    derived_integrity_status: IntegrityStatusLiteral
    derived_integrity_level: IntegrityLevelLiteral


class SchemaColumnSchema(BaseModel):
    """Ordered canonical String column metadata entry."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    position: int = Field(ge=0)
    source_column_ref: str = Field(min_length=1)
    dtype: Literal["String"]
    nullable: bool


class RegisteredSchemaResponse(BaseModel):
    """Validated persisted canonical schema metadata (not freshly hashed/read from Parquet)."""

    model_config = ConfigDict(extra="forbid")

    materialization_id: str = Field(min_length=1)
    dataset_id: str = Field(min_length=1)
    source_snapshot_id: str = Field(min_length=1)
    schema_fingerprint: str = Field(min_length=64, max_length=64)
    canonical_version: str = Field(min_length=1)
    connector_version: str = Field(min_length=1)
    source_format: Literal["csv", "xlsx"]
    nullability_policy: Literal["all_nullable_string"]
    has_header: bool
    header_row_index: int = Field(ge=1)
    date_system: Literal["1900", "1904"] | None = None
    resolved_delimiter: str | None = None
    selected_sheet_name: str | None = None
    column_count: int = Field(ge=1)
    row_count: int = Field(ge=0)
    columns: list[SchemaColumnSchema]
    provenance_summary: dict[str, Any] | None = None
    schema_source: Literal["registered_metadata"]


class PreviewSourcePositionSchema(BaseModel):
    """Authoritative source-row coordinate mapping for one canonical preview row."""

    model_config = ConfigDict(extra="forbid")

    source_format: Literal["csv", "xlsx"]
    logical_record_number: int | None = None
    physical_line_number: int | None = None
    physical_line_known: bool
    worksheet_name: str | None = None
    worksheet_row_number: int | None = None
    header_row_index: int = Field(ge=1)
    has_header: bool


class PreviewRowSchema(BaseModel):
    """Single canonical preview row preserving null vs empty-string cells."""

    model_config = ConfigDict(extra="forbid")

    canonical_row_index: int = Field(ge=0)
    source_position: PreviewSourcePositionSchema
    values: list[str | None]


class TruncatedCellDescriptorSchema(BaseModel):
    """Explicit preview-only UTF-8 shortening metadata without mutating canonical data."""

    model_config = ConfigDict(extra="forbid")

    canonical_row_index: int = Field(ge=0)
    projected_column_index: int = Field(ge=0)
    original_utf8_bytes: int = Field(ge=1)
    returned_utf8_bytes: int = Field(ge=0)
    truncated: Literal[True]


class CanonicalPreviewResponse(BaseModel):
    """Verified, size-bounded canonical Parquet preview payload."""

    model_config = ConfigDict(extra="forbid")

    dataset_id: str = Field(min_length=1)
    source_snapshot_id: str = Field(min_length=1)
    materialization_id: str = Field(min_length=1)
    derived_artifact_id: str = Field(min_length=1)
    schema_fingerprint: str = Field(min_length=64, max_length=64)
    canonical_version: str = Field(min_length=1)
    connector_version: str = Field(min_length=1)
    source_format: Literal["csv", "xlsx"]
    integrity_check_level: Literal["level_2_checksum"]
    integrity_status: Literal["checksum_verified"]
    provenance_granularity: Literal[
        "csv_logical_record", "xlsx_worksheet_row_with_column_summary_only"
    ]
    total_rows: int = Field(ge=0)
    total_columns: int = Field(ge=1)
    selected_columns: list[SchemaColumnSchema]
    default_columns_applied: bool
    omitted_default_columns: int = Field(ge=0)
    offset: int = Field(ge=0)
    requested_limit: int = Field(ge=1)
    returned_rows: int = Field(ge=0)
    rows: list[PreviewRowSchema]
    truncated_cells: list[TruncatedCellDescriptorSchema]
    has_more: bool
    next_offset: int | None = None
    response_budget_limited: bool
    serialized_bytes: int = Field(ge=1)


class DeletionPlanIssueSchema(BaseModel):
    """Sanitized, path-free warning or blocker item in a dataset deletion plan."""

    model_config = ConfigDict(extra="forbid")

    code: str = Field(min_length=1)
    severity: Literal["warning", "blocker"]
    message: str = Field(min_length=1)
    entity_type: str = Field(min_length=1)
    artifact_category: str | None = None


class DeletionImpactSummarySchema(BaseModel):
    """Bounded dependency and Level 1 byte-observation summary without reclaimed guarantees."""

    model_config = ConfigDict(extra="forbid")

    dataset_count: Literal[1] = 1
    source_snapshot_count: int = Field(ge=0)
    ingestion_record_count: int = Field(ge=0)
    materialization_count: int = Field(ge=0)
    succeeded_materialization_count: int = Field(ge=0)
    failed_materialization_count: int = Field(ge=0)
    profile_record_count: int = Field(default=0, ge=0)
    quality_assessment_record_count: int = Field(default=0, ge=0)
    transformation_execution_count: int = Field(default=0, ge=0)
    transformation_auth_count: int = Field(default=0, ge=0)
    pipeline_auth_count: int = Field(default=0, ge=0)
    recommendation_set_count: int = Field(default=0, ge=0)
    total_artifact_count: int = Field(ge=0)
    artifact_counts_by_category: dict[str, int]
    present_artifact_count: int = Field(ge=0)
    missing_artifact_count: int = Field(ge=0)
    size_mismatch_artifact_count: int = Field(ge=0)
    blocked_artifact_count: int = Field(ge=0)
    same_content_other_dataset_artifact_count: int = Field(ge=0)
    registered_artifact_bytes: int = Field(ge=0)
    observed_file_bytes: int = Field(ge=0)
    reclaimable_storage_guarantee: Literal["not_guaranteed"] = "not_guaranteed"


class DatasetDeletionPlanResponse(BaseModel):
    """Non-destructive read-only dataset deletion plan and deterministic fingerprint."""

    model_config = ConfigDict(extra="forbid")

    plan_version: str = Field(min_length=1)
    dataset_id: str = Field(min_length=1)
    dataset_name: str = Field(min_length=1)
    eligibility: Literal["eligible", "eligible_with_warnings", "blocked"]
    plan_fingerprint: str = Field(min_length=64, max_length=64)
    verification_level: Literal["level_1_presence_and_ownership"]
    generated_at_utc: dt.datetime
    impact: DeletionImpactSummarySchema
    warnings: list[DeletionPlanIssueSchema]
    blockers: list[DeletionPlanIssueSchema]
    total_warning_count: int = Field(ge=0)
    total_blocker_count: int = Field(ge=0)
    warnings_truncated: bool
    blockers_truncated: bool
    execution_available: Literal[True] = True
    deletion_supported: Literal[True] = True


class DeletionAuthorizationRequest(BaseModel):
    """Explicit human confirmation request bound to a computed deletion plan fingerprint."""

    model_config = ConfigDict(extra="forbid")

    expected_plan_fingerprint: str = Field(min_length=64, max_length=64)
    explicit_confirmation: bool


class DeletionAuthorizationResponse(BaseModel):
    """Expiring server-issued deletion confirmation token contract prior to Part 2.4.2."""

    model_config = ConfigDict(extra="forbid")

    dataset_id: str = Field(min_length=1)
    plan_fingerprint: str = Field(min_length=64, max_length=64)
    confirmation_token: str = Field(min_length=1)
    token_version: int = Field(ge=1)
    purpose: Literal["dataset_deletion"]
    eligibility: Literal["eligible", "eligible_with_warnings"]
    issued_at_utc: dt.datetime
    expires_at_utc: dt.datetime
    ttl_seconds: int = Field(ge=1)
    execution_available: Literal[True] = True
    deletion_supported: Literal[True] = True


class DeletionExecutionRequest(BaseModel):
    """Explicit authorized dataset deletion execution request bound to a signed token."""

    model_config = ConfigDict(extra="forbid")

    expected_plan_fingerprint: str = Field(min_length=64, max_length=64)
    confirmation_token: str = Field(min_length=16, max_length=2048)
    explicit_confirmation: bool


class DeletionOperationStatusResponse(BaseModel):
    """Safe, path-free status and completion receipt for durable deletion operations."""

    model_config = ConfigDict(extra="forbid")

    operation_id: str = Field(min_length=1)
    dataset_id: str = Field(min_length=1)
    status: Literal[
        "authorized",
        "staging",
        "staged",
        "metadata_committed",
        "purging",
        "completed",
        "rollback_pending",
        "rolled_back",
        "recovery_blocked",
    ]
    metadata_deleted: bool
    cleanup_complete: bool
    recovery_required: bool
    replayed: bool
    expected_snapshot_count: int = Field(ge=0)
    expected_ingestion_count: int = Field(ge=0)
    expected_materialization_count: int = Field(ge=0)
    expected_artifact_count: int = Field(ge=0)
    deleted_snapshot_count: int = Field(ge=0)
    deleted_ingestion_count: int = Field(ge=0)
    deleted_materialization_count: int = Field(ge=0)
    deleted_artifact_count: int = Field(ge=0)
    purged_file_count: int = Field(ge=0)
    missing_file_count: int = Field(ge=0)
    restored_file_count: int = Field(ge=0)
    error_code: str | None = None
    created_at_utc: dt.datetime
    updated_at_utc: dt.datetime
    completed_at_utc: dt.datetime | None = None


class QualityExpectationRequestItem(BaseModel):
    """OpenAPI schema representation of one quality assessment expectation rule."""

    model_config = ConfigDict(extra="forbid")

    rule_id: str | None = None
    metric_id: str
    scope: Literal["dataset", "column"]
    column_name: str | None = None
    operator: Literal["eq", "ne", "gt", "gte", "lt", "lte"]
    threshold: int | str
    severity: Literal["critical", "standard", "warning", "informational"]
    label: str | None = None


class QualityAssessmentCreateRequest(BaseModel):
    """OpenAPI schema representation of manual quality assessment execution request."""

    model_config = ConfigDict(extra="forbid")

    config_version: str = "quality_assessment_config_v1"
    metric_registry_version: str = "quality_metric_registry_v1"
    expectations: list[QualityExpectationRequestItem] = Field(default_factory=list)


class QualityExactRatioSchema(BaseModel):
    """Exact rational quantity serialized without float rounding drift."""

    model_config = ConfigDict(extra="forbid")

    numerator: int = Field(ge=0)
    denominator: int = Field(ge=1)


class QualityFailureCountsSchema(BaseModel):
    """Failed rule counts broken down by severity tier."""

    model_config = ConfigDict(extra="forbid")

    critical: int = Field(ge=0)
    standard: int = Field(ge=0)
    warning: int = Field(ge=0)
    informational: int = Field(ge=0)


class QualityOutcomeConditionsSchema(BaseModel):
    """Deterministic boolean condition flags derived from quality rule outcomes."""

    model_config = ConfigDict(extra="forbid")

    is_observation_only: bool
    all_configured_rules_passed: bool
    has_failed_expectations: bool
    has_unevaluated_expectations: bool
    has_critical_failure: bool
    has_unresolved_critical_evidence: bool


class QualityAssessmentSummaryMetricsSchema(BaseModel):
    """Aggregate quality summary metrics omitting multi-MB observation/outcome lists."""

    model_config = ConfigDict(extra="forbid")

    total_configured_rules: int = Field(ge=0)
    passed_rules: int = Field(ge=0)
    failed_rules: int = Field(ge=0)
    unevaluated_rules: int = Field(ge=0)
    critical_failed_rules: int = Field(ge=0)
    critical_unevaluated_rules: int = Field(ge=0)
    failures_by_severity: QualityFailureCountsSchema
    rule_satisfaction_score: QualityExactRatioSchema | None = None
    evaluation_coverage: QualityExactRatioSchema | None = None
    overall_outcome: Literal[
        "observation_only",
        "critical_failed_and_incomplete",
        "critical_failed",
        "failed_and_incomplete",
        "failed",
        "incomplete_critical_evidence",
        "incomplete",
        "all_passed",
    ]


class QualityAssessmentExecutionResponse(BaseModel):
    """Compact newly-created or reused quality assessment execution receipt."""

    model_config = ConfigDict(extra="forbid")

    assessment_id: str
    dataset_id: str
    source_snapshot_id: str
    materialization_id: str
    canonical_artifact_id: str
    profile_id: str
    profile_identity_fingerprint: str
    profile_result_sha256: str
    canonical_artifact_sha256: str
    canonical_schema_fingerprint: str
    profiling_configuration_fingerprint: str
    assessment_config_version: str
    assessment_configuration_fingerprint: str
    metric_registry_version: str
    algorithm_version: str
    result_schema_version: str
    evidence_trust_boundary: str
    assessment_identity_fingerprint: str
    created_at_utc: dt.datetime
    reused: bool
    assessment_byte_size: int = Field(ge=0)
    assessment_result_sha256: str
    observation_count: int = Field(ge=0)
    summary: QualityAssessmentSummaryMetricsSchema
    outcome_conditions: QualityOutcomeConditionsSchema


class QualityAssessmentSummaryResponse(BaseModel):
    """Bounded summary retrieval for one verified quality assessment."""

    model_config = ConfigDict(extra="forbid")

    assessment_id: str
    dataset_id: str
    source_snapshot_id: str
    materialization_id: str
    canonical_artifact_id: str
    profile_id: str
    profile_identity_fingerprint: str
    profile_result_sha256: str
    canonical_artifact_sha256: str
    canonical_schema_fingerprint: str
    profiling_configuration_fingerprint: str
    assessment_config_version: str
    assessment_configuration_fingerprint: str
    metric_registry_version: str
    algorithm_version: str
    result_schema_version: str
    evidence_trust_boundary: str
    assessment_identity_fingerprint: str
    created_at_utc: dt.datetime
    assessment_byte_size: int = Field(ge=0)
    assessment_result_sha256: str
    observation_count: int = Field(ge=0)
    summary: QualityAssessmentSummaryMetricsSchema
    outcome_conditions: QualityOutcomeConditionsSchema


class QualityAssessmentHistoryItemSchema(BaseModel):
    """Compact assessment history item omitting assessment_json."""

    model_config = ConfigDict(extra="forbid")

    assessment_id: str
    profile_id: str
    assessment_identity_fingerprint: str
    assessment_configuration_fingerprint: str
    assessment_config_version: str
    metric_registry_version: str
    algorithm_version: str
    result_schema_version: str
    overall_outcome: str
    is_observation_only: bool
    total_configured_rules: int = Field(ge=0)
    passed_rules: int = Field(ge=0)
    failed_rules: int = Field(ge=0)
    unevaluated_rules: int = Field(ge=0)
    critical_failed_rules: int = Field(ge=0)
    critical_unevaluated_rules: int = Field(ge=0)
    observation_count: int = Field(ge=0)
    assessment_byte_size: int = Field(ge=0)
    assessment_result_sha256: str
    created_at_utc: dt.datetime


class QualityAssessmentHistoryResponse(BaseModel):
    """Bounded quality assessment history page."""

    model_config = ConfigDict(extra="forbid")

    items: list[QualityAssessmentHistoryItemSchema]
    next_cursor: str | None = None
    response_budget_limited: bool = False


class QualityObservationItemSchema(BaseModel):
    """One verified objective dataset- or column-level quality observation."""

    model_config = ConfigDict(extra="forbid")

    metric_id: str
    scope: str
    column_name: str | None = None
    population: str
    unit: str
    availability: str
    count_value: int | None = None
    numerator: int | None = None
    denominator: int | None = None
    explanation_code: str


class QualityObservationsResponse(BaseModel):
    """Bounded paginated quality observations response."""

    model_config = ConfigDict(extra="forbid")

    assessment_id: str
    profile_id: str
    items: list[QualityObservationItemSchema]
    limit: int = Field(ge=1)
    offset: int = Field(ge=0)
    returned_count: int = Field(ge=0)
    total_count: int = Field(ge=0)
    unfiltered_total_count: int = Field(ge=0)
    has_more: bool
    next_offset: int | None = None
    response_budget_limited: bool


class QualityObservedMeasurementSchema(BaseModel):
    """Measured value associated with one evaluated expectation rule."""

    model_config = ConfigDict(extra="forbid")

    unit: str
    availability: str
    count_value: int | None = None
    numerator: int | None = None
    denominator: int | None = None
    explanation_code: str


class QualityRuleOutcomeItemSchema(BaseModel):
    """One verified deterministic rule evaluation outcome."""

    model_config = ConfigDict(extra="forbid")

    rule_id: str | None = None
    metric_id: str
    scope: str
    column_name: str | None = None
    population: str
    operator: str
    expected_threshold: str
    observed_measurement: QualityObservedMeasurementSchema
    status: str
    severity: str
    reason_code: str | None = None
    evidence_profile_id: str
    explanation: str


class QualityOutcomesResponse(BaseModel):
    """Bounded paginated quality rule outcomes response."""

    model_config = ConfigDict(extra="forbid")

    assessment_id: str
    profile_id: str
    items: list[QualityRuleOutcomeItemSchema]
    limit: int = Field(ge=1)
    offset: int = Field(ge=0)
    returned_count: int = Field(ge=0)
    total_count: int = Field(ge=0)
    unfiltered_total_count: int = Field(ge=0)
    has_more: bool
    next_offset: int | None = None
    response_budget_limited: bool


class TransformationPlanRequest(BaseModel):
    """Non-mutating transformation compatibility and predicted-schema plan request."""

    model_config = ConfigDict(extra="forbid")

    configuration: dict[str, Any]


class TransformationAuthorizationRequest(BaseModel):
    """Operation-specific manual confirmation token issuance request."""

    model_config = ConfigDict(extra="forbid")

    configuration: dict[str, Any]
    explicit_confirmation: bool


class TransformationExecutionRequest(BaseModel):
    """Authorized safe transformation execution request."""

    model_config = ConfigDict(extra="forbid")

    configuration: dict[str, Any]
    confirmation_token: str = Field(min_length=1, max_length=2_048)
    explicit_confirmation: bool


class TransformationPlanResponse(BaseModel):
    """Non-mutating transformation compatibility and predicted output schema plan."""

    model_config = ConfigDict(extra="forbid")

    dataset_id: str
    source_snapshot_id: str
    materialization_id: str
    input_artifact_id: str
    input_artifact_sha256: str
    input_representation_version: str
    input_schema_fingerprint: str
    input_schema: dict[str, Any]
    output_representation_version: str
    output_schema_fingerprint: str
    output_schema: dict[str, Any]
    operation: str
    operation_version: str
    registry_version: str
    algorithm_version: str
    configuration_fingerprint: str
    logical_execution_id: str
    row_count: int = Field(ge=0)
    input_column_count: int = Field(ge=1)
    output_column_count: int = Field(ge=1)
    preserves_rows: bool
    preserves_column_values: bool
    reusable_execution_id: str | None = None
    reusable_output_artifact_id: str | None = None
    planned_at_utc: dt.datetime


class TransformationAuthorizationResponse(BaseModel):
    """Server-issued signed confirmation token bound to input state & config."""

    model_config = ConfigDict(extra="forbid")

    plan: TransformationPlanResponse
    confirmation_token: str
    token_version: int = Field(ge=1)
    purpose: str
    dataset_id: str
    materialization_id: str
    input_artifact_id: str
    input_artifact_sha256: str
    input_schema_fingerprint: str
    configuration_fingerprint: str
    execution_identity_fingerprint: str
    operation: str
    operation_version: str
    registry_version: str
    algorithm_version: str
    explicit_confirmation: Literal[True] = True
    issued_at_utc: dt.datetime
    expires_at_utc: dt.datetime
    ttl_seconds: int = Field(ge=1)


class TransformationAccountingSchema(BaseModel):
    """Exact record and cell disposition accounting for one transformation."""

    model_config = ConfigDict(extra="forbid")

    input_row_count: int | None = None
    output_row_count: int | None = None
    retained_row_count: int | None = None
    removed_row_count: int | None = None
    quarantined_row_count: int | None = None
    affected_row_count: int | None = None
    changed_cell_count: int | None = None
    changed_column_count: int | None = None


class TransformationExecutionDetailResponse(BaseModel):
    """Detailed persisted transformation execution state, outputs, and integrity flags."""

    model_config = ConfigDict(extra="forbid")

    execution_id: str
    logical_execution_id: str
    dataset_id: str
    source_snapshot_id: str
    materialization_id: str
    input_artifact_id: str
    input_artifact_sha256: str
    input_representation_version: str
    input_schema_fingerprint: str
    operation: str
    operation_version: str
    registry_version: str
    algorithm_version: str
    configuration_fingerprint: str
    status: str
    reused: bool
    integrity_verified: bool
    output_artifact_id: str | None = None
    output_artifact_sha256: str | None = None
    output_byte_size: int = Field(ge=0)
    output_representation_version: str | None = None
    output_schema_fingerprint: str | None = None
    output_schema: dict[str, Any] | None = None
    lineage_artifact_id: str | None = None
    lineage_artifact_sha256: str | None = None
    lineage_byte_size: int = Field(ge=0)
    lineage_strategy: str | None = None
    accounting: TransformationAccountingSchema
    error_code: str | None = None
    error_detail: dict[str, Any] | None = None
    created_at_utc: dt.datetime
    completed_at_utc: dt.datetime | None = None


class TransformationHistoryItemSchema(BaseModel):
    """Compact transformation execution summary item for paginated history."""

    model_config = ConfigDict(extra="forbid")

    execution_id: str
    logical_execution_id: str
    materialization_id: str
    operation: str
    operation_version: str
    registry_version: str
    algorithm_version: str
    configuration_fingerprint: str
    status: str
    output_artifact_id: str | None = None
    output_byte_size: int = Field(ge=0)
    output_schema_fingerprint: str | None = None
    lineage_strategy: str | None = None
    input_row_count: int | None = None
    output_row_count: int | None = None
    retained_row_count: int | None = None
    removed_row_count: int | None = None
    error_code: str | None = None
    created_at_utc: dt.datetime
    completed_at_utc: dt.datetime | None = None


class TransformationHistoryResponse(BaseModel):
    """Bounded keyset-paginated transformation execution history."""

    model_config = ConfigDict(extra="forbid")

    items: list[TransformationHistoryItemSchema]
    next_cursor: str | None = None


class TransformationLineageItemSchema(BaseModel):
    """One verified row mapping entry showing retained or removed-with-survivor ordinal."""

    model_config = ConfigDict(extra="forbid")

    input_ordinal: int = Field(ge=0)
    role: Literal["retained", "removed"]
    survivor_input_ordinal: int = Field(ge=0)


class TransformationLineageResponse(BaseModel):
    """Bounded paginated row lineage for one succeeded transformation execution."""

    model_config = ConfigDict(extra="forbid")

    execution_id: str
    lineage_strategy: str
    parent_row_count: int = Field(ge=0)
    retained_row_count: int = Field(ge=0)
    removed_row_count: int = Field(ge=0)
    items: list[TransformationLineageItemSchema]
    limit: int = Field(ge=1)
    offset: int = Field(ge=0)
    returned_count: int = Field(ge=0)
    total_count: int = Field(ge=0)
    unfiltered_total_count: int = Field(ge=0)
    has_more: bool
    next_offset: int | None = None
    response_budget_limited: bool


class RecommendationGenerateRequest(BaseModel):
    """Explicit manual recommendation generation request bound to a verified profile."""

    model_config = ConfigDict(extra="forbid")

    assessment_id: str | None = None
    config_version: str = "recommendation_config_v1"
    include_advisories: bool = True
    max_recommendations: int = Field(default=200, ge=1, le=1_000)


class SupportingMetricEvidenceSchema(BaseModel):
    """Aggregate metric evidence backing one deterministic recommendation."""

    model_config = ConfigDict(extra="forbid")

    metric_id: str
    scope: str
    column_name: str | None = None
    population: str
    count_value: int | None = None
    numerator: int | None = None
    denominator: int | None = None


class RecommendationItemSchema(BaseModel):
    """One explainable recommendation or non-executable safety advisory."""

    model_config = ConfigDict(extra="forbid")

    recommendation_id: str
    rule_code: str
    classification: str
    readiness: str
    operation: str | None = None
    scope: str
    column_name: str | None = None
    column_ordinal: int | None = None
    supporting_metrics: list[SupportingMetricEvidenceSchema]
    related_failed_rule_ids: list[str]
    explanation: str
    safety_limitations: str
    configuration: dict[str, Any] | None = None


class RecommendationSummaryCountsSchema(BaseModel):
    """Deterministic aggregate recommendation counts."""

    model_config = ConfigDict(extra="forbid")

    total_recommendations: int = Field(ge=0)
    executable_count: int = Field(ge=0)
    advisory_count: int = Field(ge=0)
    safety_warning_count: int = Field(ge=0)
    prerequisite_required_count: int = Field(ge=0)
    insufficient_evidence_count: int = Field(ge=0)
    linked_failed_rule_count: int = Field(ge=0)
    truncated_by_limit: bool


class RecommendationSetSummaryResponse(BaseModel):
    """Persisted recommendation set metadata and aggregate summary."""

    model_config = ConfigDict(extra="forbid")

    recommendation_set_id: str
    dataset_id: str
    source_snapshot_id: str
    materialization_id: str
    canonical_artifact_id: str
    canonical_artifact_sha256: str
    canonical_schema_fingerprint: str
    profile_id: str
    profile_identity_fingerprint: str
    profile_result_sha256: str
    profiling_configuration_fingerprint: str
    profiling_algorithm_version: str
    profiling_result_schema_version: str
    assessment_id: str | None = None
    assessment_identity_fingerprint: str | None = None
    assessment_result_sha256: str | None = None
    config_version: str
    configuration_fingerprint: str
    registry_version: str
    engine_version: str
    result_schema_version: str
    evidence_trust_boundary: str
    set_identity_fingerprint: str
    recommendation_result_sha256: str
    recommendation_byte_size: int = Field(ge=0)
    summary: RecommendationSummaryCountsSchema
    created_at_utc: dt.datetime
    reused: bool | None = None


class RecommendationSetHistoryItemSchema(BaseModel):
    """Bounded recommendation-set summary item returned by history listing endpoints."""

    model_config = ConfigDict(extra="forbid")

    recommendation_set_id: str
    dataset_id: str
    materialization_id: str
    profile_id: str
    assessment_id: str | None = None
    canonical_schema_fingerprint: str
    set_identity_fingerprint: str
    configuration_fingerprint: str
    config_version: str
    registry_version: str
    engine_version: str
    result_schema_version: str
    total_recommendations: int = Field(ge=0)
    executable_count: int = Field(ge=0)
    advisory_count: int = Field(ge=0)
    linked_failed_rule_count: int = Field(ge=0)
    recommendation_byte_size: int = Field(ge=0)
    recommendation_result_sha256: str
    created_at_utc: dt.datetime


class RecommendationSetHistoryResponse(BaseModel):
    """Bounded keyset-paginated recommendation-set history."""

    model_config = ConfigDict(extra="forbid")

    items: list[RecommendationSetHistoryItemSchema]
    next_cursor: str | None = None
    response_budget_limited: bool


class RecommendationItemsResponse(BaseModel):
    """Bounded paginated items from one verified persisted recommendation set."""

    model_config = ConfigDict(extra="forbid")

    recommendation_set_id: str
    profile_id: str
    materialization_id: str
    items: list[RecommendationItemSchema]
    limit: int = Field(ge=1)
    offset: int = Field(ge=0)
    returned_count: int = Field(ge=0)
    total_count: int = Field(ge=0)
    unfiltered_total_count: int = Field(ge=0)
    has_more: bool
    next_offset: int | None = None
    response_budget_limited: bool


class TransformationImpactSummarySchema(BaseModel):
    """Exact aggregate simulation counts without raw cell exposure."""

    model_config = ConfigDict(extra="forbid")

    status: Literal["executable_verified", "blocked_conversion_failure"]
    operation: str
    will_succeed_execution: bool
    preview_completed: Literal[True] = True
    input_row_count: int = Field(ge=0)
    expected_output_row_count: int | None = None
    removed_row_count: int = Field(ge=0)
    affected_row_count: int = Field(ge=0)
    changed_row_count: int = Field(ge=0)
    unchanged_row_count: int = Field(ge=0)
    rejected_row_count: int = Field(ge=0)
    convertible_row_count: int = Field(ge=0)
    null_row_count: int | None = None
    changed_cell_count: int | None = None
    changed_column_count: int | None = None
    failure_reason_counts: dict[str, int]


class TransformationImpactPreviewResponse(BaseModel):
    """Read-only transformation impact preview bounded to canonical input & config."""

    model_config = ConfigDict(extra="forbid")

    preview_version: str
    recommendation_set_id: str | None = None
    recommendation_id: str | None = None
    recommendation_rule_code: str | None = None
    dataset_id: str
    materialization_id: str
    input_artifact_id: str
    input_artifact_sha256: str
    configuration_fingerprint: str
    execution_identity_fingerprint: str
    summary: TransformationImpactSummarySchema
    input_schema: dict[str, Any]
    predicted_output_schema: dict[str, Any]
    warnings: list[str]
    limitations: list[str]
    duration_ms: float
    sampled_peak_rss_bytes: int | None = None
    authorization_required: Literal[True] = True
    authorization_issued: Literal[False] = False
    transformation_executed: Literal[False] = False


class PipelineCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pipeline_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    description: str = ""


class PipelineCreateResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pipeline_id: str
    name: str
    description: str
    schema_version: str
    created_at_utc: dt.datetime
    updated_at_utc: dt.datetime


class PipelineVersionCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version_id: str = Field(min_length=1)
    expected_input_schema: dict[str, Any]
    steps: list[dict[str, Any]] = Field(min_length=1, max_length=32)
    quality_contract: PipelineQualityContractRequest | None = None
    notes: str = ""


class PipelineQualityContractRuleRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    rule_id: str
    column_name: str
    severity: Literal["CRITICAL", "STANDARD", "WARNING"]
    predicate: Literal["not_null", "numeric_comparison", "allowed_values"]
    operator: Literal["eq", "ne", "gt", "gte", "lt", "lte"] | None = None
    threshold: str | int | None = None
    values: list[str | int | bool] | None = None


class PipelineQualityContractRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: str = "pipeline_quality_contract_v1"
    rules: list[PipelineQualityContractRuleRequest] = Field(default_factory=list, max_length=128)
    standard_tolerance_percent: str = "0"
    duplicate_handling: dict[str, Any] | None = None


class PipelineApprovalDecisionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    target_status: Literal["approved", "rejected", "retired"]
    explicit_confirmation: bool
    expected_definition_fingerprint: str | None = Field(
        default=None,
        min_length=64,
        max_length=64,
    )
    reason_code: str = Field(min_length=1, max_length=64)
    decision_note: str = ""
    decided_by: str = Field(min_length=1, max_length=64)


class PipelineAuthorizationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    materialization_id: str = Field(min_length=1)
    explicit_confirmation: bool


class PipelineExecutionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    materialization_id: str = Field(min_length=1)
    confirmation_token: str = Field(min_length=1)
    explicit_confirmation: bool


class PipelineVersionResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pipeline_id: str
    version_id: str
    version_number: int
    approval_status: str
    step_count: int
    expected_input_schema_fingerprint: str
    predicted_output_schema_fingerprint: str
    definition_fingerprint: str
    notes: str
    approval_decision_id: str | None = None
    approved_at_utc: dt.datetime | None = None
    rejected_at_utc: dt.datetime | None = None
    retired_at_utc: dt.datetime | None = None
    created_at_utc: dt.datetime


class PipelineDetailResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pipeline_id: str
    name: str
    description: str
    schema_version: str
    created_at_utc: dt.datetime
    updated_at_utc: dt.datetime
    versions: list[PipelineVersionResponse]
    total_versions: int


class PipelineListResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[PipelineCreateResponse]
    next_cursor: str | None = None


class PipelineApprovalDecisionResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    decision_id: str
    pipeline_id: str
    version_id: str
    version_number: int
    definition_fingerprint: str
    previous_status: str
    new_status: str
    explicit_confirmation: bool
    reason_code: str
    decision_note: str
    decided_by: str
    decided_at_utc: dt.datetime


class PipelineAuthorizationResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    confirmation_token: str
    token_version: int
    purpose: str
    pipeline_id: str
    version_id: str
    version_number: int
    definition_fingerprint: str
    dataset_id: str
    source_snapshot_id: str
    materialization_id: str
    input_artifact_id: str
    input_artifact_sha256: str
    input_schema_fingerprint: str
    output_schema_fingerprint: str
    explicit_confirmation: Literal[True]
    issued_at_utc: dt.datetime
    expires_at_utc: dt.datetime
    ttl_seconds: int


class PipelineExecutionResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    execution_id: str
    pipeline_id: str
    version_id: str
    version_number: int
    definition_fingerprint: str
    dataset_id: str
    source_snapshot_id: str
    materialization_id: str
    output_artifact_id: str
    output_relative_path: str
    output_sha256_hex: str
    output_byte_size: int
    output_representation_version: str
    output_schema_fingerprint: str
    integrity_verified: bool
    completed_at_utc: dt.datetime
    quality_contract_result: QualityContractResultResponse | None = None


class QualityContractRuleOutcomeResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    rule_id: str
    severity: Literal["CRITICAL", "STANDARD", "WARNING"]
    violating_source_records: int = Field(ge=0)


class QualityContractResultResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    total_source_records: int = Field(ge=0)
    affected_source_records: int = Field(ge=0)
    critical_source_records: int = Field(ge=0)
    standard_source_records: int = Field(ge=0)
    warning_source_records: int = Field(ge=0)
    publishable: bool
    rule_outcomes: list[QualityContractRuleOutcomeResponse]
