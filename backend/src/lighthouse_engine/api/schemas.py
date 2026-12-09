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
