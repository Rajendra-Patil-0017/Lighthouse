"""Pydantic v2 HTTP transport schemas for Lighthouse API v1."""

from __future__ import annotations

import datetime as dt
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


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
