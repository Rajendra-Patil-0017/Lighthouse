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
