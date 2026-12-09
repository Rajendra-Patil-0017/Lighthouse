"""Versioned REST API v1 foundation and Part 2.1 secure ingestion routes."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from typing import Literal, cast

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from starlette.requests import ClientDisconnect

from lighthouse_engine.api.error_handlers import resolve_request_id
from lighthouse_engine.api.schemas import (
    ConnectorDiagnosticSchema,
    ConnectorInfoResponse,
    ErrorResponse,
    HealthResponse,
    IngestionReceiptResponse,
    MaterializationReceiptResponse,
    MaterializeSnapshotRequest,
    MutationTokenResponse,
    ReadinessChecks,
    ReadinessResponse,
    SystemInfoResponse,
    WorksheetDescriptorSchema,
)
from lighthouse_engine.api.security import (
    CUSTOM_REQUEST_HEADER,
    CUSTOM_REQUEST_VALUE,
    MUTATION_TOKEN_HEADER,
    verify_mutation_request,
    verify_token_bootstrap_request,
)
from lighthouse_engine.application import describe_foundation
from lighthouse_engine.application.connectors import (
    discover_snapshot_connector_info,
    execute_materialization_async,
)
from lighthouse_engine.application.ingestion import (
    IngestionRequestSpec,
    execute_ingestion_from_async_stream,
)
from lighthouse_engine.config import OWNED_SUBDIRECTORIES, AppConfig
from lighthouse_engine.domain.connectors import ConnectorConfig
from lighthouse_engine.domain.identifiers import DatasetId, SnapshotId
from lighthouse_engine.domain.ingestion import (
    parse_and_validate_filename_header,
    parse_optional_dataset_name_header,
    validate_idempotency_key,
)
from lighthouse_engine.errors import (
    InvalidInputError,
    ServiceUnavailableError,
    UnsupportedFormatError,
)
from lighthouse_engine.infrastructure.database import (
    DbSessionFactory,
    inspect_database_readiness,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    inspect_committed_snapshot_presence,
)

router = APIRouter(prefix="/api/v1", tags=["foundation"])


@router.get(
    "/health",
    response_model=HealthResponse,
    summary="Process liveness check",
    responses={400: {"model": ErrorResponse}},
)
async def get_health() -> HealthResponse:
    """Confirm the HTTP transport process can handle requests."""
    return HealthResponse(status="ok", service="lighthouse")


@router.get(
    "/health/ready",
    response_model=ReadinessResponse,
    summary="Foundation, database, and snapshot storage readiness check",
    responses={503: {"model": ReadinessResponse}},
)
async def get_readiness(request: Request) -> ReadinessResponse | JSONResponse:
    """Verify configured workspace directories, migrated SQLite DB, and snapshot presence."""
    config: AppConfig | None = getattr(request.app.state, "config", None)
    if config is None:
        payload = ReadinessResponse(
            status="not_ready",
            checks=ReadinessChecks(
                configuration="error",
                workspace="error",
                database="error",
                schema="error",
            ),
        )
        return JSONResponse(status_code=503, content=payload.model_dump(by_alias=True))

    ws_root = config.workspace_root
    ws_ok = ws_root.is_dir() and all((ws_root / sub).is_dir() for sub in OWNED_SUBDIRECTORIES)
    ws_status: Literal["ok", "not_initialized", "error"] = "ok" if ws_ok else "not_initialized"

    db_engine = getattr(request.app.state, "db_engine", None)
    db_state = inspect_database_readiness(config, db_engine)
    db_status = cast(
        Literal["ok", "not_initialized", "error"],
        db_state.database_status,
    )
    schema_status = cast(
        Literal["ok", "not_initialized", "incompatible_schema", "error"],
        db_state.schema_status,
    )

    storage_integrity_ok = bool(getattr(request.app.state, "storage_integrity_ok", True))
    session_factory = cast(
        DbSessionFactory | None,
        getattr(request.app.state, "session_factory", None),
    )
    if ws_status == "ok" and db_status == "ok" and schema_status == "ok":
        if not storage_integrity_ok or not inspect_committed_snapshot_presence(
            config, session_factory
        ):
            ws_status = "error"

    checks = ReadinessChecks(
        configuration="ok",
        workspace=ws_status,
        database=db_status,
        schema=schema_status,
    )
    if ws_status == "ok" and db_status == "ok" and schema_status == "ok":
        return JSONResponse(
            status_code=200,
            content=ReadinessResponse(status="ready", checks=checks).model_dump(by_alias=True),
        )
    return JSONResponse(
        status_code=503,
        content=ReadinessResponse(status="not_ready", checks=checks).model_dump(by_alias=True),
    )


@router.get(
    "/system/info",
    response_model=SystemInfoResponse,
    summary="Safe system metadata",
    responses={503: {"model": ErrorResponse}},
)
async def get_system_info(request: Request) -> SystemInfoResponse:
    """Return non-sensitive package and deployment metadata."""
    config: AppConfig = request.app.state.config
    info = describe_foundation(config)
    mode: Literal["local", "test"] = "test" if info["environment"] == "test" else "local"
    return SystemInfoResponse(
        name="Lighthouse",
        version=str(info["engine_version"]),
        api_version="v1",
        deployment_mode=mode,
        development_stage="foundation",
    )


@router.get(
    "/security/mutation-token",
    response_model=MutationTokenResponse,
    summary="Obtain process-scoped local mutation token",
    responses={400: {"model": ErrorResponse}, 403: {"model": ErrorResponse}},
)
async def get_mutation_token(request: Request) -> JSONResponse:
    """Issue the in-memory process-scoped mutation token only to trusted local callers."""
    config: AppConfig = request.app.state.config
    verify_token_bootstrap_request(request, config)
    token: str = request.app.state.mutation_token
    payload = MutationTokenResponse(
        token=token,
        header_name=MUTATION_TOKEN_HEADER,
        required_header_name=CUSTOM_REQUEST_HEADER,
        required_header_value=CUSTOM_REQUEST_VALUE,
    )
    return JSONResponse(
        status_code=200,
        content=payload.model_dump(mode="json"),
        headers={
            "Cache-Control": "no-store, no-cache, must-revalidate, private",
            "Pragma": "no-cache",
            "Vary": "Origin, Sec-Fetch-Site",
        },
    )


def _parse_declared_content_length(raw_len: str | None) -> int | None:
    if raw_len is None:
        return None
    stripped = raw_len.strip()
    if not stripped or not stripped.isdigit():
        raise InvalidInputError(
            "Invalid Content-Length header.",
            context={"field": "Content-Length"},
        )
    return int(stripped)


@router.post(
    "/datasets/ingest",
    response_model=IngestionReceiptResponse,
    status_code=201,
    summary="Securely ingest a raw CSV or XLSX source file snapshot",
    responses={
        200: {"model": IngestionReceiptResponse, "description": "Idempotent retry replay"},
        201: {"model": IngestionReceiptResponse, "description": "New snapshot committed"},
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        408: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        413: {"model": ErrorResponse},
        415: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
        507: {"model": ErrorResponse},
    },
)
async def ingest_source_dataset(request: Request) -> JSONResponse:
    """Validate headers, stream source bytes to staging, verify envelope, and commit metadata."""
    if request.url.query:
        raise InvalidInputError("URL query parameters are not permitted on ingestion requests.")

    config: AppConfig = request.app.state.config
    expected_token: str = request.app.state.mutation_token
    verify_mutation_request(request, config, expected_token=expected_token)

    content_type = (request.headers.get("Content-Type") or "").strip().lower()
    if content_type != "application/octet-stream":
        raise UnsupportedFormatError(
            "Content-Type must be strictly application/octet-stream for source ingestion."
        )

    content_encoding = request.headers.get("Content-Encoding")
    if content_encoding is not None and content_encoding.strip().lower() != "identity":
        raise UnsupportedFormatError("Compressed Content-Encoding is not supported on ingestion.")

    policy = config.ingestion_policy
    validated_file = parse_and_validate_filename_header(
        request.headers.get("X-Lighthouse-Filename"),
        allowed_extensions=policy.allowed_extensions,
        max_metadata_header_bytes=policy.max_metadata_header_bytes,
        max_filename_utf8_bytes=policy.max_filename_utf8_bytes,
    )
    idempotency_key = validate_idempotency_key(
        request.headers.get("Idempotency-Key"),
        max_metadata_header_bytes=policy.max_metadata_header_bytes,
    )

    raw_ds_id = request.headers.get("X-Lighthouse-Dataset-Id")
    target_dataset_id: DatasetId | None = None
    if raw_ds_id is not None:
        if len(raw_ds_id.encode("utf-8", errors="replace")) > policy.max_metadata_header_bytes:
            raise InvalidInputError(
                "X-Lighthouse-Dataset-Id header exceeds maximum length.",
                context={"field": "X-Lighthouse-Dataset-Id"},
            )
        target_dataset_id = DatasetId(raw_ds_id.strip())

    dataset_name = parse_optional_dataset_name_header(
        request.headers.get("X-Lighthouse-Dataset-Name"),
        fallback_filename=validated_file.original_filename,
        max_metadata_header_bytes=policy.max_metadata_header_bytes,
    )
    declared_len = _parse_declared_content_length(request.headers.get("Content-Length"))

    req_id = resolve_request_id(request)
    session_factory = cast(
        DbSessionFactory | None,
        getattr(request.app.state, "session_factory", None),
    )
    app_logger: logging.Logger | None = getattr(request.app.state, "logger", None)

    spec = IngestionRequestSpec(
        validated_file=validated_file,
        dataset_name=dataset_name,
        idempotency_key=idempotency_key,
        target_dataset_id=target_dataset_id,
        declared_content_length=declared_len,
        request_id=req_id,
    )

    async def _iter_body_chunks() -> AsyncIterator[bytes]:
        try:
            async for chunk in request.stream():
                yield chunk
        except ClientDisconnect as exc:
            raise ServiceUnavailableError(
                "Upload connection closed by client before completion."
            ) from exc

    receipt = await execute_ingestion_from_async_stream(
        config,
        session_factory,
        spec=spec,
        chunk_stream=_iter_body_chunks(),
        logger=app_logger,
    )
    body = IngestionReceiptResponse(
        dataset_id=receipt.dataset_id,
        snapshot_id=receipt.snapshot_id,
        artifact_id=receipt.artifact_id,
        dataset_name=receipt.dataset_name,
        original_filename=receipt.original_filename,
        source_format=receipt.source_format,
        byte_size=receipt.byte_size,
        sha256_hex=receipt.sha256_hex,
        created_at_utc=receipt.created_at_utc,
        ingestion_status=receipt.ingestion_status,
        parsing_status=receipt.parsing_status,
        idempotent_replay=receipt.idempotent_replay,
    ).model_dump(mode="json")

    return JSONResponse(
        status_code=200 if receipt.idempotent_replay else 201,
        content=body,
        headers={"X-Request-ID": req_id},
    )


@router.get(
    "/source-snapshots/{snapshot_id}/connector-info",
    response_model=ConnectorInfoResponse,
    summary="Inspect safe CSV/XLSX discovery metadata for a verified source snapshot",
    responses={
        400: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
    },
)
async def get_snapshot_connector_info(request: Request, snapshot_id: str) -> JSONResponse:
    """Perform read-only verification and format discovery for an ingested snapshot."""
    req_id = resolve_request_id(request)
    config: AppConfig = request.app.state.config
    session_factory = cast(
        DbSessionFactory | None,
        getattr(request.app.state, "session_factory", None),
    )
    snap_id = SnapshotId(snapshot_id)
    discovery = await asyncio.to_thread(
        discover_snapshot_connector_info,
        config,
        session_factory,
        snapshot_id=snap_id,
    )
    payload = ConnectorInfoResponse(
        snapshot_id=discovery.snapshot_id,
        dataset_id=discovery.dataset_id,
        original_filename=discovery.original_filename,
        source_format=discovery.source_format,
        connector_version=discovery.connector_version,
        selection_required=discovery.selection_required,
        date_system=discovery.date_system,
        worksheets=[
            WorksheetDescriptorSchema(
                index=w.index,
                name=w.name,
                state=w.state,
                is_supported_sheet=w.is_supported_sheet,
                is_empty=w.is_empty,
            )
            for w in discovery.worksheets
        ],
        default_config=discovery.default_config,
        diagnostics=[
            ConnectorDiagnosticSchema(
                code=d.code,
                severity=d.severity,
                message=d.message,
                row=d.row,
                column=d.column,
                cell_ref=d.cell_ref,
            )
            for d in discovery.diagnostics
        ],
    ).model_dump(mode="json")
    return JSONResponse(status_code=200, content=payload, headers={"X-Request-ID": req_id})


@router.post(
    "/source-snapshots/{snapshot_id}/materialize",
    response_model=MaterializationReceiptResponse,
    status_code=201,
    summary="Extract and materialize a verified source snapshot into canonical Parquet",
    responses={
        200: {"model": MaterializationReceiptResponse, "description": "Reused healthy result"},
        201: {"model": MaterializationReceiptResponse, "description": "Newly materialized"},
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        408: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        415: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def materialize_source_snapshot(
    request: Request,
    snapshot_id: str,
    payload: MaterializeSnapshotRequest,
) -> JSONResponse:
    """Verify mutation credentials, execute isolated connector worker, and publish Parquet."""
    config: AppConfig = request.app.state.config
    expected_token: str = request.app.state.mutation_token
    verify_mutation_request(request, config, expected_token=expected_token)

    req_id = resolve_request_id(request)
    snap_id = SnapshotId(snapshot_id)
    connector_config = ConnectorConfig(
        source_format=payload.source_format,
        encoding=payload.encoding,
        csv_delimiter_mode=payload.csv_delimiter_mode,
        csv_delimiter=payload.csv_delimiter,
        has_header=payload.has_header,
        header_row_index=payload.header_row_index,
        blank_row_policy=payload.blank_row_policy,
        xlsx_sheet_name=payload.xlsx_sheet_name,
        xlsx_table_range=payload.xlsx_table_range,
        xlsx_formula_policy=payload.xlsx_formula_policy,
    )
    session_factory = cast(
        DbSessionFactory | None,
        getattr(request.app.state, "session_factory", None),
    )
    app_logger: logging.Logger | None = getattr(request.app.state, "logger", None)

    receipt = await execute_materialization_async(
        config,
        session_factory,
        snapshot_id=snap_id,
        connector_config=connector_config,
        request_id=req_id,
        logger=app_logger,
    )
    resp = MaterializationReceiptResponse(
        dataset_id=receipt.dataset_id,
        source_snapshot_id=receipt.source_snapshot_id,
        materialization_id=receipt.materialization_id,
        derived_artifact_id=receipt.derived_artifact_id,
        connector_version=receipt.connector_version,
        canonical_version=receipt.canonical_version,
        config_fingerprint=receipt.config_fingerprint,
        schema_fingerprint=receipt.schema_fingerprint,
        row_count=receipt.row_count,
        column_count=receipt.column_count,
        canonical_data_format=receipt.canonical_data_format,
        artifact_sha256_hex=receipt.artifact_sha256_hex,
        byte_size=receipt.byte_size,
        warning_summary=receipt.warning_summary,
        reused=receipt.reused,
        created_at_utc=receipt.created_at_utc,
    ).model_dump(mode="json")
    return JSONResponse(
        status_code=200 if receipt.reused else 201,
        content=resp,
        headers={"X-Request-ID": req_id},
    )
