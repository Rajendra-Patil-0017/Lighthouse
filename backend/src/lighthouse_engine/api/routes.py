"""Versioned REST API v1 foundation and Part 2.1 secure ingestion routes."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import logging
from collections.abc import AsyncIterator
from typing import Any, Literal, cast

from fastapi import APIRouter, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, ValidationError
from starlette.requests import ClientDisconnect

from lighthouse_engine.api.error_handlers import resolve_request_id
from lighthouse_engine.api.schemas import (
    CanonicalPreviewResponse,
    ConnectorDiagnosticSchema,
    ConnectorInfoResponse,
    DatasetDeletionPlanResponse,
    DatasetDetailResponse,
    DatasetRegistryResponse,
    DatasetSummarySchema,
    DeletionAuthorizationRequest,
    DeletionAuthorizationResponse,
    DeletionExecutionRequest,
    DeletionImpactSummarySchema,
    DeletionOperationStatusResponse,
    DeletionPlanIssueSchema,
    DiagnosticsSummarySchema,
    ErrorResponse,
    HealthResponse,
    IngestionReceiptResponse,
    LatestSuccessfulMaterializationRefSchema,
    MaterializationDetailResponse,
    MaterializationHistoryResponse,
    MaterializationReceiptResponse,
    MaterializationSummarySchema,
    MaterializeSnapshotRequest,
    MutationTokenResponse,
    ProfilingDetailResponse,
    ProfilingExecutionResponse,
    ProfilingHistoryItemSchema,
    ProfilingHistoryResponse,
    ProfilingRequest,
    QualityAssessmentCreateRequest,
    QualityAssessmentExecutionResponse,
    QualityAssessmentHistoryResponse,
    QualityAssessmentSummaryResponse,
    QualityObservationsResponse,
    QualityOutcomesResponse,
    ReadinessChecks,
    ReadinessResponse,
    RegisteredSchemaResponse,
    SchemaColumnSchema,
    SnapshotBriefSchema,
    SnapshotDetailResponse,
    SnapshotHistoryItemSchema,
    SnapshotHistoryResponse,
    SystemInfoResponse,
    TransformationAuthorizationRequest,
    TransformationAuthorizationResponse,
    TransformationExecutionDetailResponse,
    TransformationExecutionRequest,
    TransformationHistoryResponse,
    TransformationLineageResponse,
    TransformationPlanRequest,
    TransformationPlanResponse,
    WorksheetDescriptorSchema,
)
from lighthouse_engine.api.security import (
    CUSTOM_REQUEST_HEADER,
    CUSTOM_REQUEST_VALUE,
    METADATA_READ_SECURITY_HEADERS,
    MUTATION_TOKEN_HEADER,
    verify_metadata_read_request,
    verify_mutation_request,
    verify_token_bootstrap_request,
)
from lighthouse_engine.application import describe_foundation
from lighthouse_engine.application.connectors import (
    discover_snapshot_connector_info,
    execute_materialization_async,
)
from lighthouse_engine.application.datasets import (
    DatasetDetailView,
    LatestSuccessfulMaterializationRefView,
    MaterializationSummaryView,
    SnapshotBriefView,
    get_dataset_detail,
    get_materialization_detail,
    get_materialization_schema,
    get_snapshot_detail,
    list_dataset_snapshots,
    list_datasets_registry,
    list_snapshot_materializations,
)
from lighthouse_engine.application.deletion import (
    authorize_dataset_deletion,
    execute_dataset_deletion,
    generate_dataset_deletion_plan,
    get_deletion_operation_status,
)
from lighthouse_engine.application.ingestion import (
    IngestionRequestSpec,
    execute_ingestion_from_async_stream,
)
from lighthouse_engine.application.previews import get_materialization_preview_async
from lighthouse_engine.application.profiling import (
    execute_manual_profile_async,
    get_profile_detail_sync,
    list_profile_history_sync,
)
from lighthouse_engine.application.quality_assessment import (
    execute_manual_quality_assessment_async,
    get_quality_assessment_summary_sync,
    list_quality_assessment_history_sync,
    list_quality_assessment_observations_sync,
    list_quality_assessment_outcomes_sync,
)
from lighthouse_engine.application.transformations import (
    TransformationAuthorizationGrant,
    TransformationExecutionReceipt,
    TransformationPlanResult,
    authorize_transformation_sync,
    execute_transformation_async,
    get_transformation_detail_sync,
    list_transformation_history_sync,
    list_transformation_lineage_sync,
    plan_transformation_sync,
)
from lighthouse_engine.config import OWNED_SUBDIRECTORIES, AppConfig
from lighthouse_engine.domain.connectors import ConnectorConfig
from lighthouse_engine.domain.deletion import (
    DeletionOperationStatus,
    DeletionOperationSummary,
)
from lighthouse_engine.domain.identifiers import (
    AssessmentId,
    DatasetId,
    DeletionOperationId,
    ExecutionId,
    MaterializationId,
    ProfileId,
    SnapshotId,
)
from lighthouse_engine.domain.ingestion import (
    parse_and_validate_filename_header,
    parse_optional_dataset_name_header,
    validate_idempotency_key,
)
from lighthouse_engine.domain.profiling import SemanticProfilingConfiguration
from lighthouse_engine.domain.quality import QualityAssessmentConfiguration
from lighthouse_engine.domain.quality_evaluation import derive_outcome_conditions
from lighthouse_engine.errors import (
    InvalidInputError,
    PayloadTooLargeError,
    QualityAssessmentResourceLimitError,
    ServiceUnavailableError,
    UnsupportedFormatError,
)
from lighthouse_engine.infrastructure.database import (
    DbSessionFactory,
    has_recovery_blocked_deletion_tx,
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
        if (
            not storage_integrity_ok
            or not inspect_committed_snapshot_presence(config, session_factory)
            or (session_factory is not None and has_recovery_blocked_deletion_tx(session_factory))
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


def _reject_unknown_query_params(request: Request, allowed: frozenset[str]) -> None:
    for key in request.query_params:
        if key not in allowed:
            raise InvalidInputError(
                "Unsupported query parameter submitted.",
                context={"field": key},
            )


def _metadata_json_response(
    payload: dict[str, object],
    *,
    request_id: str,
    status_code: int = 200,
) -> JSONResponse:
    headers = dict(METADATA_READ_SECURITY_HEADERS)
    headers["X-Request-ID"] = request_id
    return JSONResponse(status_code=status_code, content=payload, headers=headers)


def _serialize_diag_summary(
    diag: object,
) -> DiagnosticsSummarySchema:
    from lighthouse_engine.application.datasets import DiagnosticsSummaryView

    assert isinstance(diag, DiagnosticsSummaryView)
    return DiagnosticsSummarySchema(
        items=[
            ConnectorDiagnosticSchema(
                code=item.code,
                severity=item.severity,
                message=item.message,
                row=item.row,
                column=item.column,
                cell_ref=item.cell_ref,
            )
            for item in diag.items
        ],
        omitted_count=diag.omitted_count,
    )


def _serialize_mat_summary(
    summary: MaterializationSummaryView,
) -> MaterializationSummarySchema:
    return MaterializationSummarySchema(
        materialization_id=summary.materialization_id,
        source_snapshot_id=summary.source_snapshot_id,
        dataset_id=summary.dataset_id,
        status=summary.status,
        processing_status=summary.processing_status.value,
        connector_version=summary.connector_version,
        canonical_version=summary.canonical_version,
        source_format=summary.source_format,  # type: ignore[arg-type]
        config_fingerprint=summary.config_fingerprint,
        schema_fingerprint=summary.schema_fingerprint,
        derived_artifact_id=summary.derived_artifact_id,
        derived_byte_size=summary.derived_byte_size,
        derived_sha256_hex=summary.derived_sha256_hex,
        row_count=summary.row_count,
        column_count=summary.column_count,
        error_code=summary.error_code,
        diagnostics=_serialize_diag_summary(summary.diagnostics),
        created_at_utc=summary.created_at_utc,
        completed_at_utc=summary.completed_at_utc,
        integrity_status=summary.integrity_status.value,
        integrity_check_level=summary.integrity_check_level.value,
    )


def _serialize_snap_brief(snap: SnapshotBriefView | None) -> SnapshotBriefSchema | None:
    if snap is None:
        return None
    return SnapshotBriefSchema(
        snapshot_id=snap.snapshot_id,
        source_artifact_id=snap.source_artifact_id,
        original_filename=snap.original_filename,
        source_format=snap.source_format,  # type: ignore[arg-type]
        byte_size=snap.byte_size,
        sha256_hex=snap.sha256_hex,
        created_at_utc=snap.created_at_utc,
    )


def _serialize_latest_succ(
    ref: LatestSuccessfulMaterializationRefView | None,
) -> LatestSuccessfulMaterializationRefSchema | None:
    if ref is None:
        return None
    return LatestSuccessfulMaterializationRefSchema(
        materialization_id=ref.materialization_id,
        source_snapshot_id=ref.source_snapshot_id,
        derived_artifact_id=ref.derived_artifact_id,
        row_count=ref.row_count,
        column_count=ref.column_count,
        derived_byte_size=ref.derived_byte_size,
        derived_sha256_hex=ref.derived_sha256_hex,
        connector_version=ref.connector_version,
        canonical_version=ref.canonical_version,
        config_fingerprint=ref.config_fingerprint,
        schema_fingerprint=ref.schema_fingerprint,
        created_at_utc=ref.created_at_utc,
        matches_latest_source=ref.matches_latest_source,
        selection_basis=ref.selection_basis,
    )


@router.get(
    "/datasets",
    response_model=DatasetRegistryResponse,
    summary="List registered datasets with keyset pagination",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def list_datasets(
    request: Request,
    limit: int | None = None,
    cursor: str | None = None,
    sort: str | None = None,
) -> JSONResponse:
    """Return bounded, paginated dataset summaries without performing disk hashes."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset({"limit", "cursor", "sort"}))
    req_id = resolve_request_id(request)
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))

    page = list_datasets_registry(sf, limit=limit, cursor=cursor, sort=sort)
    payload = DatasetRegistryResponse(
        items=[
            DatasetSummarySchema(
                dataset_id=item.dataset_id,
                name=item.name,
                created_at_utc=item.created_at_utc,
                updated_at_utc=item.updated_at_utc,
                snapshot_count=item.snapshot_count,
                successful_materialization_count=item.successful_materialization_count,
                latest_source_snapshot=_serialize_snap_brief(item.latest_source_snapshot),
                latest_source_processing_status=item.latest_source_processing_status.value,
                latest_source_attempt=(
                    _serialize_mat_summary(item.latest_source_attempt)
                    if item.latest_source_attempt is not None
                    else None
                ),
                latest_successful_materialization=_serialize_latest_succ(
                    item.latest_successful_materialization
                ),
                integrity_status=item.integrity_status.value,
                integrity_check_level=item.integrity_check_level.value,
                active_deletion_status=item.active_deletion_status,
            )
            for item in page.items
        ],
        limit=page.limit,
        sort=page.sort,
        has_more=page.has_more,
        next_cursor=page.next_cursor,
    ).model_dump(mode="json")
    return _metadata_json_response(payload, request_id=req_id)


@router.get(
    "/datasets/{dataset_id}",
    response_model=DatasetDetailResponse,
    summary="Inspect detailed dataset metadata and Level 1 artifact availability",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def get_dataset_overview(request: Request, dataset_id: str) -> JSONResponse:
    """Return single-dataset version identities and bounded Level 1 presence checks."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset())
    req_id = resolve_request_id(request)
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    detail: DatasetDetailView = get_dataset_detail(config, sf, dataset_id=DatasetId(dataset_id))
    payload = DatasetDetailResponse(
        dataset_id=detail.dataset_id,
        name=detail.name,
        created_at_utc=detail.created_at_utc,
        updated_at_utc=detail.updated_at_utc,
        snapshot_count=detail.snapshot_count,
        successful_materialization_count=detail.successful_materialization_count,
        latest_source_snapshot=_serialize_snap_brief(detail.latest_source_snapshot),
        latest_source_processing_status=detail.latest_source_processing_status.value,
        latest_source_integrity_status=detail.latest_source_integrity_status.value,
        latest_source_integrity_level=detail.latest_source_integrity_level.value,
        latest_source_attempt=(
            _serialize_mat_summary(detail.latest_source_attempt)
            if detail.latest_source_attempt is not None
            else None
        ),
        latest_successful_materialization=_serialize_latest_succ(
            detail.latest_successful_materialization
        ),
        latest_successful_integrity_status=detail.latest_successful_integrity_status.value,
        latest_successful_integrity_level=detail.latest_successful_integrity_level.value,
        active_deletion_status=detail.active_deletion_status,
    ).model_dump(mode="json")
    return _metadata_json_response(payload, request_id=req_id)


@router.get(
    "/datasets/{dataset_id}/snapshots",
    response_model=SnapshotHistoryResponse,
    summary="List paginated source snapshots for a dataset",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def list_dataset_snapshot_history(
    request: Request,
    dataset_id: str,
    limit: int | None = None,
    cursor: str | None = None,
    sort: str | None = None,
) -> JSONResponse:
    """Return keyset-paginated immutable source snapshot history for dataset_id."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset({"limit", "cursor", "sort"}))
    req_id = resolve_request_id(request)
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    page = list_dataset_snapshots(
        sf,
        dataset_id=DatasetId(dataset_id),
        limit=limit,
        cursor=cursor,
        sort=sort,
    )
    payload = SnapshotHistoryResponse(
        dataset_id=page.dataset_id,
        items=[
            SnapshotHistoryItemSchema(
                snapshot_id=item.snapshot_id,
                dataset_id=item.dataset_id,
                source_artifact_id=item.source_artifact_id,
                original_filename=item.original_filename,
                source_format=item.source_format,  # type: ignore[arg-type]
                byte_size=item.byte_size,
                sha256_hex=item.sha256_hex,
                created_at_utc=item.created_at_utc,
                processing_status=item.processing_status.value,
                attempt_count=item.attempt_count,
                latest_attempt=(
                    _serialize_mat_summary(item.latest_attempt)
                    if item.latest_attempt is not None
                    else None
                ),
                latest_successful_materialization_id=item.latest_successful_materialization_id,
                integrity_status=item.integrity_status.value,
                integrity_check_level=item.integrity_check_level.value,
            )
            for item in page.items
        ],
        limit=page.limit,
        sort=page.sort,
        has_more=page.has_more,
        next_cursor=page.next_cursor,
    ).model_dump(mode="json")
    return _metadata_json_response(payload, request_id=req_id)


@router.get(
    "/source-snapshots/{snapshot_id}",
    response_model=SnapshotDetailResponse,
    summary="Retrieve single source snapshot metadata and availability",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def get_source_snapshot_detail(request: Request, snapshot_id: str) -> JSONResponse:
    """Return source snapshot details and Level 1 presence status without reading data rows."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset())
    req_id = resolve_request_id(request)
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    detail = get_snapshot_detail(config, sf, snapshot_id=SnapshotId(snapshot_id))
    payload = SnapshotDetailResponse(
        snapshot_id=detail.snapshot_id,
        dataset_id=detail.dataset_id,
        dataset_name=detail.dataset_name,
        source_artifact_id=detail.source_artifact_id,
        original_filename=detail.original_filename,
        source_format=detail.source_format,  # type: ignore[arg-type]
        byte_size=detail.byte_size,
        sha256_hex=detail.sha256_hex,
        created_at_utc=detail.created_at_utc,
        processing_status=detail.processing_status.value,
        attempt_count=detail.attempt_count,
        succeeded_count=detail.succeeded_count,
        failed_count=detail.failed_count,
        source_integrity_status=detail.source_integrity_status.value,
        source_integrity_level=detail.source_integrity_level.value,
        latest_attempt=(
            _serialize_mat_summary(detail.latest_attempt)
            if detail.latest_attempt is not None
            else None
        ),
        latest_successful_materialization=(
            _serialize_mat_summary(detail.latest_successful_materialization)
            if detail.latest_successful_materialization is not None
            else None
        ),
    ).model_dump(mode="json")
    return _metadata_json_response(payload, request_id=req_id)


@router.get(
    "/source-snapshots/{snapshot_id}/materializations",
    response_model=MaterializationHistoryResponse,
    summary="List paginated connector materializations for a source snapshot",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def list_source_snapshot_materializations(
    request: Request,
    snapshot_id: str,
    limit: int | None = None,
    cursor: str | None = None,
    sort: str | None = None,
    status: str | None = None,
) -> JSONResponse:
    """Return bounded materialization attempt history for a committed source snapshot."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset({"limit", "cursor", "sort", "status"}))
    req_id = resolve_request_id(request)
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    page = list_snapshot_materializations(
        sf,
        snapshot_id=SnapshotId(snapshot_id),
        limit=limit,
        cursor=cursor,
        sort=sort,
        status_filter=status,
    )
    payload = MaterializationHistoryResponse(
        snapshot_id=page.snapshot_id,
        dataset_id=page.dataset_id,
        status_filter=page.status_filter,
        items=[_serialize_mat_summary(item) for item in page.items],
        limit=page.limit,
        sort=page.sort,
        has_more=page.has_more,
        next_cursor=page.next_cursor,
    ).model_dump(mode="json")
    return _metadata_json_response(payload, request_id=req_id)


@router.get(
    "/materializations/{materialization_id}",
    response_model=MaterializationDetailResponse,
    summary="Inspect validated materialization configuration, provenance, and artifacts",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def get_materialization_overview(
    request: Request,
    materialization_id: str,
) -> JSONResponse:
    """Return validated persisted materialization details and Level 1 presence checks."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset())
    req_id = resolve_request_id(request)
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    detail = get_materialization_detail(
        config,
        sf,
        materialization_id=MaterializationId(materialization_id),
    )
    payload = MaterializationDetailResponse(
        materialization_id=detail.materialization_id,
        source_snapshot_id=detail.source_snapshot_id,
        dataset_id=detail.dataset_id,
        source_artifact_id=detail.source_artifact_id,
        source_sha256_hex=detail.source_sha256_hex,
        status=detail.status,
        processing_status=detail.processing_status.value,
        connector_version=detail.connector_version,
        canonical_version=detail.canonical_version,
        source_format=detail.source_format,  # type: ignore[arg-type]
        config_fingerprint=detail.config_fingerprint,
        connector_config=detail.connector_config,
        schema_fingerprint=detail.schema_fingerprint,
        derived_artifact_id=detail.derived_artifact_id,
        derived_byte_size=detail.derived_byte_size,
        derived_sha256_hex=detail.derived_sha256_hex,
        row_count=detail.row_count,
        column_count=detail.column_count,
        error_code=detail.error_code,
        diagnostics=_serialize_diag_summary(detail.diagnostics),
        provenance=detail.provenance,
        created_at_utc=detail.created_at_utc,
        completed_at_utc=detail.completed_at_utc,
        source_integrity_status=detail.source_integrity_status.value,
        source_integrity_level=detail.source_integrity_level.value,
        derived_integrity_status=detail.derived_integrity_status.value,
        derived_integrity_level=detail.derived_integrity_level.value,
    ).model_dump(mode="json")
    return _metadata_json_response(payload, request_id=req_id)


@router.get(
    "/materializations/{materialization_id}/schema",
    response_model=RegisteredSchemaResponse,
    summary="Retrieve registered ordered canonical schema metadata",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def get_materialization_registered_schema(
    request: Request,
    materialization_id: str,
) -> JSONResponse:
    """Return validated persisted ordered canonical schema without reading Parquet artifacts."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset())
    req_id = resolve_request_id(request)
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    schema_view = get_materialization_schema(
        sf,
        materialization_id=MaterializationId(materialization_id),
    )
    payload = RegisteredSchemaResponse(
        materialization_id=schema_view.materialization_id,
        dataset_id=schema_view.dataset_id,
        source_snapshot_id=schema_view.source_snapshot_id,
        schema_fingerprint=schema_view.schema_fingerprint,
        canonical_version=schema_view.canonical_version,
        connector_version=schema_view.connector_version,
        source_format=schema_view.source_format,
        nullability_policy=schema_view.nullability_policy,
        has_header=schema_view.has_header,
        header_row_index=schema_view.header_row_index,
        date_system=schema_view.date_system,
        resolved_delimiter=schema_view.resolved_delimiter,
        selected_sheet_name=schema_view.selected_sheet_name,
        column_count=schema_view.column_count,
        row_count=schema_view.row_count,
        columns=[
            SchemaColumnSchema(
                name=col.name,
                position=col.position,
                source_column_ref=col.source_column_ref,
                dtype=col.dtype,
                nullable=col.nullable,
            )
            for col in schema_view.columns
        ],
        provenance_summary=schema_view.provenance_summary,
        schema_source=schema_view.schema_source,
    ).model_dump(mode="json")
    return _metadata_json_response(payload, request_id=req_id)


@router.get(
    "/materializations/{materialization_id}/preview",
    response_model=CanonicalPreviewResponse,
    summary="Read a verified, bounded canonical Parquet preview with source-row provenance",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        408: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        413: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def get_materialization_preview(
    request: Request,
    materialization_id: str,
) -> Response:
    """Verify canonical Parquet integrity and return a bounded ordered preview page."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset({"offset", "limit", "columns"}))
    if len(request.query_params.multi_items()) > config.preview_policy.max_query_params_total:
        raise InvalidInputError(
            "Too many query parameters supplied to preview endpoint.",
            context={"field": "columns"},
        )

    req_id = resolve_request_id(request)
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    app_logger: logging.Logger | None = getattr(request.app.state, "logger", None)

    has_columns = "columns" in request.query_params
    requested_columns: list[str] | None = (
        request.query_params.getlist("columns") if has_columns else None
    )
    raw_offset = request.query_params.get("offset")
    raw_limit = request.query_params.get("limit")

    result = await get_materialization_preview_async(
        config,
        sf,
        materialization_id=MaterializationId(materialization_id),
        raw_offset=raw_offset,
        raw_limit=raw_limit,
        requested_columns=requested_columns,
        request_id=req_id,
        logger=app_logger,
    )
    headers = dict(METADATA_READ_SECURITY_HEADERS)
    headers["X-Request-ID"] = req_id
    return Response(
        content=result.serialized_json_bytes,
        status_code=200,
        media_type="application/json",
        headers=headers,
    )


@router.post(
    "/materializations/{materialization_id}/profiles",
    response_model=ProfilingExecutionResponse,
    summary="Explicitly execute or reuse a verified aggregate profile",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        408: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        413: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def post_materialization_profile(
    request: Request,
    materialization_id: str,
) -> JSONResponse:
    """Create or reuse one exact aggregate profile for a succeeded materialization."""
    request.state.apply_metadata_read_headers = True
    config: AppConfig = request.app.state.config
    expected_token = cast(str, getattr(request.app.state, "mutation_token", ""))
    verify_mutation_request(request, config, expected_token=expected_token)
    _reject_unknown_query_params(request, frozenset())
    body = await _parse_bounded_json_body(request, ProfilingRequest, max_bytes=16_384)
    semantic_config = SemanticProfilingConfiguration(
        potential_missing_markers=(
            body.potential_missing_markers
            if body.potential_missing_markers is not None
            else SemanticProfilingConfiguration().potential_missing_markers
        ),
        max_scientific_exponent_analysis=body.max_scientific_exponent_analysis,
    )
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    result = await execute_manual_profile_async(
        config,
        sf,
        materialization_id=MaterializationId(materialization_id),
        configuration=semantic_config,
    )
    record = result.record
    dataset = result.payload.get("structural_profile", {}).get("dataset", {})
    summary = {
        "total_rows": dataset.get("total_rows"),
        "total_columns": dataset.get("total_columns"),
        "total_cells": dataset.get("total_cells"),
        "profile_schema_version": result.payload.get("profile_schema_version"),
    }
    payload = ProfilingExecutionResponse(
        profile_id=str(record.id),
        dataset_id=str(record.dataset_id),
        source_snapshot_id=str(record.source_snapshot_id),
        materialization_id=str(record.materialization_id),
        profile_identity_fingerprint=record.profile_identity_fingerprint,
        configuration_fingerprint=record.configuration_fingerprint,
        algorithm_version=record.algorithm_version,
        result_schema_version=record.result_schema_version,
        created_at_utc=record.created_at_utc,
        reused=result.reused,
        profile_byte_size=record.profile_byte_size,
        profile_result_sha256=record.profile_result_sha256,
        summary=summary,
    ).model_dump(mode="json")
    return _metadata_json_response(
        payload,
        request_id=resolve_request_id(request),
        status_code=200 if result.reused else 201,
    )


@router.get(
    "/materializations/{materialization_id}/profiles",
    response_model=ProfilingHistoryResponse,
    summary="List bounded profile history for one materialization",
)
async def get_materialization_profiles(
    request: Request,
    materialization_id: str,
    limit: int | None = None,
    cursor: str | None = None,
) -> JSONResponse:
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset({"limit", "cursor"}))
    if limit is None:
        limit = config.production_profiling_policy.default_history_limit
    if (
        isinstance(limit, bool)
        or not 1 <= limit <= config.production_profiling_policy.max_history_limit
    ):
        raise InvalidInputError(
            "Profile history limit is outside the configured range.",
            context={"field": "limit"},
        )
    cursor_created: dt.datetime | None = None
    cursor_id: str | None = None
    if cursor is not None:
        parts = cursor.split("|", 1)
        if len(parts) != 2:
            raise InvalidInputError("Invalid profile history cursor.")
        try:
            cursor_created = dt.datetime.fromisoformat(parts[0])
        except ValueError as exc:
            raise InvalidInputError("Invalid profile history cursor timestamp.") from exc
        cursor_id = parts[1]
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    page = await asyncio.to_thread(
        list_profile_history_sync,
        sf,
        materialization_id=MaterializationId(materialization_id),
        limit=limit,
        cursor_created_at=cursor_created,
        cursor_id=cursor_id,
    )
    payload = ProfilingHistoryResponse(
        items=[
            ProfilingHistoryItemSchema(
                profile_id=str(record.id),
                profile_identity_fingerprint=record.profile_identity_fingerprint,
                configuration_fingerprint=record.configuration_fingerprint,
                algorithm_version=record.algorithm_version,
                result_schema_version=record.result_schema_version,
                profile_byte_size=record.profile_byte_size,
                profile_result_sha256=record.profile_result_sha256,
                created_at_utc=record.created_at_utc,
            )
            for record in page.items
        ],
        next_cursor=page.next_cursor,
    ).model_dump(mode="json")
    return _metadata_json_response(
        payload,
        request_id=resolve_request_id(request),
    )


@router.get(
    "/profiles/{profile_id}",
    response_model=ProfilingDetailResponse,
    summary="Retrieve one complete validated aggregate profile",
)
async def get_profile_detail(
    request: Request,
    profile_id: str,
) -> JSONResponse:
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset())
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    record, payload = await asyncio.to_thread(
        get_profile_detail_sync,
        config,
        sf,
        profile_id=ProfileId(profile_id),
    )
    detail = ProfilingDetailResponse(
        profile_id=str(record.id),
        dataset_id=str(record.dataset_id),
        source_snapshot_id=str(record.source_snapshot_id),
        materialization_id=str(record.materialization_id),
        profile_identity_fingerprint=record.profile_identity_fingerprint,
        configuration_fingerprint=record.configuration_fingerprint,
        algorithm_version=record.algorithm_version,
        result_schema_version=record.result_schema_version,
        created_at_utc=record.created_at_utc,
        profile_byte_size=record.profile_byte_size,
        profile_result_sha256=record.profile_result_sha256,
        profile=payload,
    ).model_dump(mode="json")
    return _metadata_json_response(
        detail,
        request_id=resolve_request_id(request),
    )


@router.get(
    "/datasets/{dataset_id}/deletion-plan",
    response_model=DatasetDeletionPlanResponse,
    summary="Compute a non-destructive dataset deletion dependency and safety plan",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def get_dataset_deletion_plan(
    request: Request,
    dataset_id: str,
) -> JSONResponse:
    """Discover dependencies and Level 1 artifact safety without altering any state."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset())
    req_id = resolve_request_id(request)
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    app_logger: logging.Logger | None = getattr(request.app.state, "logger", None)
    validated_dataset_id = DatasetId(dataset_id)

    plan = await asyncio.to_thread(
        generate_dataset_deletion_plan,
        config,
        sf,
        dataset_id=validated_dataset_id,
        request_id=req_id,
        logger=app_logger,
    )
    inv = plan.inventory
    payload = DatasetDeletionPlanResponse(
        plan_version=plan.plan_version,
        dataset_id=plan.dataset_id,
        dataset_name=plan.dataset_name,
        eligibility=plan.eligibility.value,
        plan_fingerprint=plan.plan_fingerprint,
        verification_level=plan.verification_level,  # type: ignore[arg-type]
        generated_at_utc=plan.generated_at_utc,
        impact=DeletionImpactSummarySchema(
            dataset_count=1,
            source_snapshot_count=len(inv.source_snapshot_ids),
            ingestion_record_count=len(inv.ingestion_record_ids),
            materialization_count=(
                len(inv.succeeded_materialization_ids) + len(inv.failed_materialization_ids)
            ),
            succeeded_materialization_count=len(inv.succeeded_materialization_ids),
            failed_materialization_count=len(inv.failed_materialization_ids),
            profile_record_count=inv.profile_record_count,
            quality_assessment_record_count=inv.quality_assessment_record_count,
            transformation_execution_count=inv.transformation_execution_count,
            transformation_auth_count=inv.transformation_auth_count,
            total_artifact_count=len(inv.artifacts),
            artifact_counts_by_category=dict(inv.artifact_counts_by_category),
            present_artifact_count=inv.present_artifact_count,
            missing_artifact_count=inv.missing_artifact_count,
            size_mismatch_artifact_count=inv.size_mismatch_artifact_count,
            blocked_artifact_count=inv.blocked_artifact_count,
            same_content_other_dataset_artifact_count=(
                inv.same_content_other_dataset_artifact_count
            ),
            registered_artifact_bytes=inv.registered_artifact_bytes,
            observed_file_bytes=inv.observed_file_bytes,
            reclaimable_storage_guarantee="not_guaranteed",
        ),
        warnings=[
            DeletionPlanIssueSchema(
                code=item.code,
                severity=item.severity.value,
                message=item.message,
                entity_type=item.entity_type,
                artifact_category=item.artifact_category,
            )
            for item in plan.warnings
        ],
        blockers=[
            DeletionPlanIssueSchema(
                code=item.code,
                severity=item.severity.value,
                message=item.message,
                entity_type=item.entity_type,
                artifact_category=item.artifact_category,
            )
            for item in plan.blockers
        ],
        total_warning_count=plan.total_warning_count,
        total_blocker_count=plan.total_blocker_count,
        warnings_truncated=plan.total_warning_count > len(plan.warnings),
        blockers_truncated=plan.total_blocker_count > len(plan.blockers),
        execution_available=True,
        deletion_supported=True,
    ).model_dump(mode="json")
    return _metadata_json_response(payload, request_id=req_id)


MAX_DELETION_REQUEST_JSON_BYTES = 8_192


async def _parse_bounded_json_body[JsonModelT: BaseModel](
    request: Request,
    model_cls: type[JsonModelT],
    *,
    max_bytes: int = MAX_DELETION_REQUEST_JSON_BYTES,
) -> JsonModelT:
    content_type = (request.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
    if content_type != "application/json":
        raise InvalidInputError(
            "Request requires an application/json Content-Type.",
            context={"header": "Content-Type"},
        )
    declared_len = request.headers.get("Content-Length")
    if declared_len is not None:
        try:
            if int(declared_len) > max_bytes:
                raise PayloadTooLargeError(
                    "JSON request body exceeds maximum permitted size.",
                    context={"max_bytes": max_bytes},
                )
        except ValueError:
            pass
    raw_body = await request.body()
    if len(raw_body) > max_bytes:
        raise PayloadTooLargeError(
            "JSON request body exceeds maximum permitted size.",
            context={"max_bytes": max_bytes},
        )
    try:
        return model_cls.model_validate_json(raw_body)
    except ValidationError as exc:
        raise RequestValidationError(exc.errors()) from exc


@router.post(
    "/datasets/{dataset_id}/deletion-authorization",
    response_model=DeletionAuthorizationResponse,
    summary="Revalidate deletion plan and issue a short-lived signed confirmation token",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        413: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {
                    "schema": DeletionAuthorizationRequest.model_json_schema(),
                }
            },
        }
    },
)
async def post_dataset_deletion_authorization(
    request: Request,
    dataset_id: str,
) -> JSONResponse:
    """Authorize future deletion for a verified, non-stale plan without deleting any data."""
    request.state.apply_metadata_read_headers = True
    config: AppConfig = request.app.state.config
    expected_token = cast(str, getattr(request.app.state, "mutation_token", ""))
    verify_mutation_request(request, config, expected_token=expected_token)
    _reject_unknown_query_params(request, frozenset())
    body = await _parse_bounded_json_body(request, DeletionAuthorizationRequest)

    req_id = resolve_request_id(request)
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    app_logger: logging.Logger | None = getattr(request.app.state, "logger", None)
    signing_secret = cast(bytes, getattr(request.app.state, "deletion_signing_secret", b""))
    validated_dataset_id = DatasetId(dataset_id)

    _, grant = await asyncio.to_thread(
        authorize_dataset_deletion,
        config,
        sf,
        dataset_id=validated_dataset_id,
        expected_plan_fingerprint=body.expected_plan_fingerprint,
        explicit_confirmation=body.explicit_confirmation,
        signing_secret=signing_secret,
        request_id=req_id,
        logger=app_logger,
    )
    payload = DeletionAuthorizationResponse(
        dataset_id=grant.dataset_id,
        plan_fingerprint=grant.plan_fingerprint,
        confirmation_token=grant.confirmation_token,
        token_version=grant.token_version,
        purpose=grant.purpose,  # type: ignore[arg-type]
        eligibility=(
            "eligible" if grant.eligibility.value == "eligible" else "eligible_with_warnings"
        ),
        issued_at_utc=grant.issued_at_utc,
        expires_at_utc=grant.expires_at_utc,
        ttl_seconds=grant.ttl_seconds,
        execution_available=True,
        deletion_supported=True,
    ).model_dump(mode="json")
    return _metadata_json_response(payload, request_id=req_id)


def _serialize_deletion_operation_summary(
    summary: DeletionOperationSummary,
) -> dict[str, object]:
    return DeletionOperationStatusResponse(
        operation_id=summary.operation_id,
        dataset_id=summary.dataset_id,
        status=summary.status.value,
        metadata_deleted=summary.metadata_deleted,
        cleanup_complete=summary.cleanup_complete,
        recovery_required=summary.recovery_required,
        replayed=summary.replayed,
        expected_snapshot_count=summary.expected_snapshot_count,
        expected_ingestion_count=summary.expected_ingestion_count,
        expected_materialization_count=summary.expected_materialization_count,
        expected_artifact_count=summary.expected_artifact_count,
        deleted_snapshot_count=summary.deleted_snapshot_count,
        deleted_ingestion_count=summary.deleted_ingestion_count,
        deleted_materialization_count=summary.deleted_materialization_count,
        deleted_artifact_count=summary.deleted_artifact_count,
        purged_file_count=summary.purged_file_count,
        missing_file_count=summary.missing_file_count,
        restored_file_count=summary.restored_file_count,
        error_code=summary.error_code,
        created_at_utc=summary.created_at_utc,
        updated_at_utc=summary.updated_at_utc,
        completed_at_utc=summary.completed_at_utc,
    ).model_dump(mode="json")


@router.post(
    "/datasets/{dataset_id}/deletion-execution",
    response_model=DeletionOperationStatusResponse,
    summary="Execute crash-safe, authorized dataset deletion with durable journal recovery",
    responses={
        200: {"model": DeletionOperationStatusResponse},
        202: {"model": DeletionOperationStatusResponse},
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        413: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {
                    "schema": DeletionExecutionRequest.model_json_schema(),
                }
            },
        }
    },
)
async def post_dataset_deletion_execution(
    request: Request,
    dataset_id: str,
) -> JSONResponse:
    """Execute crash-safe deletion for an authorized non-stale plan."""
    request.state.apply_metadata_read_headers = True
    config: AppConfig = request.app.state.config
    expected_token = cast(str, getattr(request.app.state, "mutation_token", ""))
    verify_mutation_request(request, config, expected_token=expected_token)
    _reject_unknown_query_params(request, frozenset())
    body = await _parse_bounded_json_body(request, DeletionExecutionRequest)

    req_id = resolve_request_id(request)
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    app_logger: logging.Logger | None = getattr(request.app.state, "logger", None)
    signing_secret = cast(bytes, getattr(request.app.state, "deletion_signing_secret", b""))
    validated_dataset_id = DatasetId(dataset_id)

    summary = await asyncio.to_thread(
        execute_dataset_deletion,
        config,
        sf,
        dataset_id=validated_dataset_id,
        expected_plan_fingerprint=body.expected_plan_fingerprint,
        confirmation_token=body.confirmation_token,
        explicit_confirmation=body.explicit_confirmation,
        signing_secret=signing_secret,
        request_id=req_id,
        logger=app_logger,
    )
    payload = _serialize_deletion_operation_summary(summary)
    http_status = 200 if summary.status == DeletionOperationStatus.COMPLETED else 202
    return _metadata_json_response(payload, request_id=req_id, status_code=http_status)


@router.get(
    "/deletion-operations/{operation_id}",
    response_model=DeletionOperationStatusResponse,
    summary="Retrieve non-sensitive status and receipt for a deletion operation",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def get_deletion_operation(
    request: Request,
    operation_id: str,
) -> JSONResponse:
    """Return durable deletion journal progress or minimized completion receipt."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset())
    req_id = resolve_request_id(request)
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    validated_op_id = DeletionOperationId(operation_id)
    summary = await asyncio.to_thread(
        get_deletion_operation_status,
        sf,
        operation_id=validated_op_id,
    )
    return _metadata_json_response(
        _serialize_deletion_operation_summary(summary),
        request_id=req_id,
    )


def _strict_request_json_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in pairs:
        if key in out:
            raise ValueError("Duplicate JSON object key.")
        out[key] = value
    return out


def _reject_non_finite_request_constant(token: str) -> Any:
    raise ValueError(f"Non-finite JSON constant: {token}")


async def _parse_strict_bounded_json_mapping(
    request: Request,
    *,
    max_bytes: int,
) -> dict[str, Any]:
    content_type = (request.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
    if content_type != "application/json":
        raise InvalidInputError(
            "Request requires an application/json Content-Type.",
            context={"header": "Content-Type"},
        )
    declared_len = request.headers.get("Content-Length")
    if declared_len is not None:
        try:
            if int(declared_len) > max_bytes:
                raise PayloadTooLargeError(
                    "JSON request body exceeds maximum permitted size.",
                    context={"max_bytes": max_bytes},
                )
        except ValueError:
            pass
    raw_body = await request.body()
    if len(raw_body) > max_bytes:
        raise PayloadTooLargeError(
            "JSON request body exceeds maximum permitted size.",
            context={"max_bytes": max_bytes},
        )
    try:
        decoded = raw_body.decode("utf-8")
        parsed = json.loads(
            decoded,
            object_pairs_hook=_strict_request_json_pairs,
            parse_constant=_reject_non_finite_request_constant,
        )
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise InvalidInputError("Invalid or non-strict JSON request body.") from exc
    if not isinstance(parsed, dict):
        raise InvalidInputError("Request JSON body must be a JSON object.")
    return parsed


def _serialize_exact_ratio(ratio: Any) -> dict[str, int] | None:
    if ratio is None:
        return None
    return {
        "numerator": int(ratio.numerator),
        "denominator": int(ratio.denominator),
    }


def _build_assessment_summary_and_conditions(result: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    cond = derive_outcome_conditions(result)
    summary_dict = {
        "total_configured_rules": result.total_configured_rules,
        "passed_rules": result.passed_rules,
        "failed_rules": result.failed_rules,
        "unevaluated_rules": result.unevaluated_rules,
        "critical_failed_rules": result.critical_failed_rules,
        "critical_unevaluated_rules": result.critical_unevaluated_rules,
        "failures_by_severity": {
            "critical": result.failures_by_severity.critical,
            "standard": result.failures_by_severity.standard,
            "warning": result.failures_by_severity.warning,
            "informational": result.failures_by_severity.informational,
        },
        "rule_satisfaction_score": _serialize_exact_ratio(result.rule_satisfaction_score),
        "evaluation_coverage": _serialize_exact_ratio(result.evaluation_coverage),
        "overall_outcome": result.overall_outcome,
    }
    cond_dict = {
        "is_observation_only": cond.is_observation_only,
        "all_configured_rules_passed": cond.all_configured_rules_passed,
        "has_failed_expectations": cond.has_failed_expectations,
        "has_unevaluated_expectations": cond.has_unevaluated_expectations,
        "has_critical_failure": cond.has_critical_failure,
        "has_unresolved_critical_evidence": cond.has_unresolved_critical_evidence,
    }
    return summary_dict, cond_dict


def _serialize_assessment_summary_payload(
    rec: Any,
    result: Any,
    *,
    reused: bool | None = None,
) -> dict[str, Any]:
    summary_dict, cond_dict = _build_assessment_summary_and_conditions(result)
    payload: dict[str, Any] = {
        "assessment_id": str(rec.id),
        "dataset_id": str(rec.dataset_id),
        "source_snapshot_id": str(rec.source_snapshot_id),
        "materialization_id": str(rec.materialization_id),
        "canonical_artifact_id": str(rec.canonical_artifact_id),
        "profile_id": str(rec.profile_id),
        "profile_identity_fingerprint": rec.profile_identity_fingerprint,
        "profile_result_sha256": rec.profile_result_sha256,
        "canonical_artifact_sha256": rec.canonical_artifact_sha256,
        "canonical_schema_fingerprint": rec.canonical_schema_fingerprint,
        "profiling_configuration_fingerprint": rec.profiling_configuration_fingerprint,
        "assessment_config_version": rec.assessment_config_version,
        "assessment_configuration_fingerprint": rec.assessment_configuration_fingerprint,
        "metric_registry_version": rec.metric_registry_version,
        "algorithm_version": rec.algorithm_version,
        "result_schema_version": rec.result_schema_version,
        "evidence_trust_boundary": rec.evidence_trust_boundary,
        "assessment_identity_fingerprint": rec.assessment_identity_fingerprint,
        "created_at_utc": rec.created_at_utc.astimezone(dt.UTC).isoformat(),
        "assessment_byte_size": rec.assessment_byte_size,
        "assessment_result_sha256": rec.assessment_result_sha256,
        "observation_count": rec.observation_count,
        "summary": summary_dict,
        "outcome_conditions": cond_dict,
    }
    if reused is not None:
        payload["reused"] = reused
    return payload


@router.post(
    "/profiles/{profile_id}/assessments",
    response_model=QualityAssessmentExecutionResponse,
    summary="Explicitly execute or reuse a deterministic quality assessment for a verified profile",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        413: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {
                    "schema": QualityAssessmentCreateRequest.model_json_schema(),
                }
            },
        }
    },
)
async def post_profile_quality_assessment(
    request: Request,
    profile_id: str,
) -> JSONResponse:
    """Create or exactly reuse a persisted quality assessment bound to a verified profile."""
    request.state.apply_metadata_read_headers = True
    config: AppConfig = request.app.state.config
    expected_token = cast(str, getattr(request.app.state, "mutation_token", ""))
    verify_mutation_request(request, config, expected_token=expected_token)
    _reject_unknown_query_params(request, frozenset())
    raw_mapping = await _parse_strict_bounded_json_mapping(
        request,
        max_bytes=config.quality_assessment_policy.max_request_body_bytes,
    )
    assessment_config = QualityAssessmentConfiguration.from_mapping(raw_mapping)
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    exec_result = await execute_manual_quality_assessment_async(
        config,
        sf,
        profile_id=ProfileId(profile_id),
        configuration=assessment_config,
    )
    payload = _serialize_assessment_summary_payload(
        exec_result.record,
        exec_result.result,
        reused=exec_result.reused,
    )
    payload_bytes = len(json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8"))
    if payload_bytes > config.quality_assessment_policy.max_response_bytes:
        raise QualityAssessmentResourceLimitError(
            "Assessment creation summary exceeds the configured serialized byte budget.",
            context={"max_response_bytes": config.quality_assessment_policy.max_response_bytes},
        )
    return _metadata_json_response(
        payload,
        request_id=resolve_request_id(request),
        status_code=200 if exec_result.reused else 201,
    )


@router.get(
    "/profiles/{profile_id}/assessments",
    response_model=QualityAssessmentHistoryResponse,
    summary="List bounded quality assessment history for one profile",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        413: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def get_profile_quality_assessments(
    request: Request,
    profile_id: str,
    limit: int | None = None,
    cursor: str | None = None,
) -> JSONResponse:
    """List lightweight metadata history for quality assessments of a single profile."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset({"limit", "cursor"}))
    policy = config.quality_assessment_policy
    effective_limit = policy.default_history_limit if limit is None else limit
    if isinstance(effective_limit, bool) or not 1 <= effective_limit <= policy.max_history_limit:
        raise InvalidInputError(
            "Quality assessment history limit is outside the configured range.",
            context={"field": "limit"},
        )
    cursor_created: dt.datetime | None = None
    cursor_id: str | None = None
    if cursor is not None:
        parts = cursor.split("|", 1)
        if len(parts) != 2 or not parts[0].endswith("Z"):
            raise InvalidInputError("Invalid quality assessment history cursor.")
        try:
            cursor_created = dt.datetime.fromisoformat(parts[0])
        except ValueError as exc:
            raise InvalidInputError("Invalid quality assessment history cursor timestamp.") from exc
        cursor_id = str(AssessmentId(parts[1]))

    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    page = await asyncio.to_thread(
        list_quality_assessment_history_sync,
        config,
        sf,
        profile_id=ProfileId(profile_id),
        limit=effective_limit,
        cursor_created_at=cursor_created,
        cursor_id=cursor_id,
    )
    items_list = [
        {
            "assessment_id": str(item.id),
            "profile_id": str(item.profile_id),
            "assessment_identity_fingerprint": item.assessment_identity_fingerprint,
            "assessment_configuration_fingerprint": item.assessment_configuration_fingerprint,
            "assessment_config_version": item.assessment_config_version,
            "metric_registry_version": item.metric_registry_version,
            "algorithm_version": item.algorithm_version,
            "result_schema_version": item.result_schema_version,
            "overall_outcome": item.overall_outcome,
            "is_observation_only": item.is_observation_only,
            "total_configured_rules": item.total_configured_rules,
            "passed_rules": item.passed_rules,
            "failed_rules": item.failed_rules,
            "unevaluated_rules": item.unevaluated_rules,
            "critical_failed_rules": item.critical_failed_rules,
            "critical_unevaluated_rules": item.critical_unevaluated_rules,
            "observation_count": item.observation_count,
            "assessment_byte_size": item.assessment_byte_size,
            "assessment_result_sha256": item.assessment_result_sha256,
            "created_at_utc": item.created_at_utc.astimezone(dt.UTC).isoformat(),
        }
        for item in page.items
    ]
    next_cursor = page.next_cursor
    budget_limited = False
    payload: dict[str, object] = {
        "items": items_list,
        "next_cursor": next_cursor,
        "response_budget_limited": budget_limited,
    }
    encoded_len = len(json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8"))
    if encoded_len > policy.max_response_bytes:
        while items_list and encoded_len > policy.max_response_bytes:
            items_list.pop()
            budget_limited = True
            if items_list:
                last_raw = page.items[len(items_list) - 1]
                ts_utc = last_raw.created_at_utc.astimezone(dt.UTC).strftime(
                    "%Y-%m-%dT%H:%M:%S.%fZ"
                )
                next_cursor = f"{ts_utc}|{str(last_raw.id)}"
            else:
                next_cursor = None
            payload = {
                "items": items_list,
                "next_cursor": next_cursor,
                "response_budget_limited": budget_limited,
            }
            encoded_len = len(
                json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8")
            )
        if encoded_len > policy.max_response_bytes:
            raise QualityAssessmentResourceLimitError(
                "History response envelope exceeds configured byte budget.",
                context={"max_response_bytes": policy.max_response_bytes},
            )
    return _metadata_json_response(payload, request_id=resolve_request_id(request))


@router.get(
    "/quality-assessments/{assessment_id}",
    response_model=QualityAssessmentSummaryResponse,
    summary="Retrieve one verified quality assessment summary",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def get_quality_assessment_summary(
    request: Request,
    assessment_id: str,
) -> JSONResponse:
    """Return verified bounded summary metadata and outcome flags for one assessment."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset())
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    rec, result = await asyncio.to_thread(
        get_quality_assessment_summary_sync,
        config,
        sf,
        assessment_id=AssessmentId(assessment_id),
    )
    payload = _serialize_assessment_summary_payload(rec, result)
    payload_bytes = len(json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8"))
    if payload_bytes > config.quality_assessment_policy.max_response_bytes:
        raise QualityAssessmentResourceLimitError(
            "Assessment summary exceeds the configured serialized byte budget.",
            context={"max_response_bytes": config.quality_assessment_policy.max_response_bytes},
        )
    return _metadata_json_response(
        payload,
        request_id=resolve_request_id(request),
    )


@router.get(
    "/quality-assessments/{assessment_id}/observations",
    response_model=QualityObservationsResponse,
    summary="Retrieve bounded paginated observations for one verified quality assessment",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        413: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def get_quality_assessment_observations(
    request: Request,
    assessment_id: str,
    limit: int | None = None,
    offset: int = 0,
    scope: str | None = None,
    column_name: str | None = None,
    availability: str | None = None,
    metric_id: str | None = None,
) -> JSONResponse:
    """Return bounded, byte-budgeted quality observations for one assessment."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(
        request,
        frozenset({"limit", "offset", "scope", "column_name", "availability", "metric_id"}),
    )
    policy = config.quality_assessment_policy
    effective_limit = policy.default_observation_limit if limit is None else limit
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    page = await asyncio.to_thread(
        list_quality_assessment_observations_sync,
        config,
        sf,
        assessment_id=AssessmentId(assessment_id),
        limit=effective_limit,
        offset=offset,
        scope=scope,
        column_name=column_name,
        availability=availability,
        metric_id=metric_id,
    )
    payload: dict[str, object] = {
        "assessment_id": str(page.record.id),
        "profile_id": str(page.record.profile_id),
        "items": [item.to_dict() for item in page.items],
        "limit": page.limit,
        "offset": page.offset,
        "returned_count": len(page.items),
        "total_count": page.total_count,
        "unfiltered_total_count": page.unfiltered_total_count,
        "has_more": page.has_more,
        "next_offset": page.next_offset,
        "response_budget_limited": page.response_budget_limited,
    }
    return _metadata_json_response(payload, request_id=resolve_request_id(request))


@router.get(
    "/quality-assessments/{assessment_id}/outcomes",
    response_model=QualityOutcomesResponse,
    summary="Retrieve bounded paginated rule outcomes for one verified quality assessment",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        413: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def get_quality_assessment_outcomes(
    request: Request,
    assessment_id: str,
    limit: int | None = None,
    offset: int = 0,
    status: str | None = None,
    severity: str | None = None,
    metric_id: str | None = None,
) -> JSONResponse:
    """Return bounded, byte-budgeted expectation rule outcomes for one assessment."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(
        request,
        frozenset({"limit", "offset", "status", "severity", "metric_id"}),
    )
    policy = config.quality_assessment_policy
    effective_limit = policy.default_outcome_limit if limit is None else limit
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    page = await asyncio.to_thread(
        list_quality_assessment_outcomes_sync,
        config,
        sf,
        assessment_id=AssessmentId(assessment_id),
        limit=effective_limit,
        offset=offset,
        status=status,
        severity=severity,
        metric_id=metric_id,
    )
    payload: dict[str, object] = {
        "assessment_id": str(page.record.id),
        "profile_id": str(page.record.profile_id),
        "items": [item.to_dict() for item in page.items],
        "limit": page.limit,
        "offset": page.offset,
        "returned_count": len(page.items),
        "total_count": page.total_count,
        "unfiltered_total_count": page.unfiltered_total_count,
        "has_more": page.has_more,
        "next_offset": page.next_offset,
        "response_budget_limited": page.response_budget_limited,
    }
    return _metadata_json_response(payload, request_id=resolve_request_id(request))


def _serialize_transformation_plan_payload(plan: TransformationPlanResult) -> dict[str, Any]:
    return {
        "dataset_id": plan.dataset_id,
        "source_snapshot_id": plan.source_snapshot_id,
        "materialization_id": plan.materialization_id,
        "input_artifact_id": plan.input_artifact_id,
        "input_artifact_sha256": plan.input_artifact_sha256,
        "input_representation_version": plan.input_representation_version,
        "input_schema_fingerprint": plan.input_schema_fingerprint,
        "input_schema": plan.input_schema,
        "output_representation_version": plan.output_representation_version,
        "output_schema_fingerprint": plan.output_schema_fingerprint,
        "output_schema": plan.output_schema,
        "operation": plan.operation,
        "operation_version": plan.operation_version,
        "registry_version": plan.registry_version,
        "algorithm_version": plan.algorithm_version,
        "configuration_fingerprint": plan.configuration_fingerprint,
        "logical_execution_id": plan.logical_execution_id,
        "row_count": plan.row_count,
        "input_column_count": plan.input_column_count,
        "output_column_count": plan.output_column_count,
        "preserves_rows": plan.preserves_rows,
        "preserves_column_values": plan.preserves_column_values,
        "reusable_execution_id": plan.reusable_execution_id,
        "reusable_output_artifact_id": plan.reusable_output_artifact_id,
        "planned_at_utc": plan.planned_at_utc.astimezone(dt.UTC).isoformat(),
    }


def _serialize_transformation_detail_payload(
    receipt: TransformationExecutionReceipt,
) -> dict[str, Any]:
    rec = receipt.record
    out_schema = json.loads(rec.output_schema_json) if rec.output_schema_json else None
    err_detail = json.loads(rec.error_detail_json) if rec.error_detail_json else None
    return {
        "execution_id": str(rec.id),
        "logical_execution_id": rec.logical_execution_id,
        "dataset_id": str(rec.dataset_id),
        "source_snapshot_id": str(rec.source_snapshot_id),
        "materialization_id": str(rec.materialization_id),
        "input_artifact_id": str(rec.input_artifact_id),
        "input_artifact_sha256": rec.input_artifact_sha256,
        "input_representation_version": rec.input_representation_version,
        "input_schema_fingerprint": rec.input_schema_fingerprint,
        "operation": rec.operation,
        "operation_version": rec.operation_version,
        "registry_version": rec.registry_version,
        "algorithm_version": rec.algorithm_version,
        "configuration_fingerprint": rec.configuration_fingerprint,
        "status": rec.status,
        "reused": receipt.reused,
        "integrity_verified": receipt.integrity_verified,
        "output_artifact_id": (
            str(rec.output_artifact_id) if rec.output_artifact_id is not None else None
        ),
        "output_artifact_sha256": rec.output_artifact_sha256,
        "output_byte_size": rec.output_byte_size,
        "output_representation_version": rec.output_representation_version,
        "output_schema_fingerprint": rec.output_schema_fingerprint,
        "output_schema": out_schema,
        "lineage_artifact_id": (
            str(rec.lineage_artifact_id) if rec.lineage_artifact_id is not None else None
        ),
        "lineage_artifact_sha256": rec.lineage_artifact_sha256,
        "lineage_byte_size": rec.lineage_byte_size,
        "lineage_strategy": rec.lineage_strategy,
        "accounting": {
            "input_row_count": rec.input_row_count,
            "output_row_count": rec.output_row_count,
            "retained_row_count": rec.retained_row_count,
            "removed_row_count": rec.removed_row_count,
            "quarantined_row_count": rec.quarantined_row_count,
            "affected_row_count": rec.affected_row_count,
            "changed_cell_count": rec.changed_cell_count,
            "changed_column_count": rec.changed_column_count,
        },
        "error_code": rec.error_code,
        "error_detail": err_detail,
        "created_at_utc": rec.created_at_utc.astimezone(dt.UTC).isoformat(),
        "completed_at_utc": (
            rec.completed_at_utc.astimezone(dt.UTC).isoformat()
            if rec.completed_at_utc is not None
            else None
        ),
    }


def _enforce_transformation_response_budget(
    payload: dict[str, Any],
    *,
    max_bytes: int,
) -> dict[str, Any]:
    encoded = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(encoded) > max_bytes:
        raise PayloadTooLargeError(
            "Transformation API response exceeds configured byte budget.",
            context={"max_response_bytes": max_bytes},
        )
    return payload


@router.post(
    "/materializations/{materialization_id}/transformations/plan",
    response_model=TransformationPlanResponse,
    summary="Validate transformation configuration, compatibility, and predicted output schema",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        413: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {
                    "schema": TransformationPlanRequest.model_json_schema(),
                }
            },
        }
    },
)
async def post_plan_transformation(
    request: Request,
    materialization_id: str,
) -> JSONResponse:
    """Validate configuration and Level 2 canonical input without mutating workspace state."""
    request.state.apply_metadata_read_headers = True
    config: AppConfig = request.app.state.config
    verify_mutation_request(
        request,
        config,
        expected_token=cast(str, getattr(request.app.state, "mutation_token", "")),
    )
    _reject_unknown_query_params(request, frozenset())
    raw_mapping = await _parse_strict_bounded_json_mapping(
        request,
        max_bytes=config.transformation_policy.max_request_body_bytes,
    )
    extra_keys = set(raw_mapping.keys()) - {"configuration"}
    if extra_keys or not isinstance(raw_mapping.get("configuration"), dict):
        raise InvalidInputError("Transformation plan body requires only a 'configuration' object.")

    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    plan = await asyncio.to_thread(
        plan_transformation_sync,
        config,
        sf,
        materialization_id=MaterializationId(materialization_id),
        raw_config=raw_mapping["configuration"],
    )
    payload = _enforce_transformation_response_budget(
        _serialize_transformation_plan_payload(plan),
        max_bytes=config.transformation_policy.max_response_bytes,
    )
    return _metadata_json_response(payload, request_id=resolve_request_id(request))


@router.post(
    "/materializations/{materialization_id}/transformations/authorize",
    response_model=TransformationAuthorizationResponse,
    summary="Issue an operation-specific manual confirmation token for a planned transformation",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        413: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {
                    "schema": TransformationAuthorizationRequest.model_json_schema(),
                }
            },
        }
    },
)
async def post_authorize_transformation(
    request: Request,
    materialization_id: str,
) -> JSONResponse:
    """Issue signed confirmation token bound to input SHA-256, schema, & exact configuration."""
    request.state.apply_metadata_read_headers = True
    config: AppConfig = request.app.state.config
    verify_mutation_request(
        request,
        config,
        expected_token=cast(str, getattr(request.app.state, "mutation_token", "")),
    )
    _reject_unknown_query_params(request, frozenset())
    raw_mapping = await _parse_strict_bounded_json_mapping(
        request,
        max_bytes=config.transformation_policy.max_request_body_bytes,
    )
    allowed_keys = {"configuration", "explicit_confirmation"}
    if set(raw_mapping.keys()) != allowed_keys or not isinstance(
        raw_mapping.get("configuration"), dict
    ):
        raise InvalidInputError(
            "Transformation authorization requires 'configuration' and 'explicit_confirmation'."
        )
    explicit_conf = raw_mapping["explicit_confirmation"]
    if not isinstance(explicit_conf, bool):
        raise InvalidInputError("explicit_confirmation must be a boolean.")

    signing_secret = cast(bytes, getattr(request.app.state, "transformation_signing_secret", b""))
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    plan, grant = await asyncio.to_thread(
        authorize_transformation_sync,
        config,
        sf,
        materialization_id=MaterializationId(materialization_id),
        raw_config=raw_mapping["configuration"],
        explicit_confirmation=explicit_conf,
        signing_secret=signing_secret,
    )
    assert isinstance(grant, TransformationAuthorizationGrant)
    payload: dict[str, Any] = {
        "plan": _serialize_transformation_plan_payload(plan),
        "confirmation_token": grant.confirmation_token,
        "token_version": grant.token_version,
        "purpose": grant.purpose,
        "dataset_id": grant.dataset_id,
        "materialization_id": grant.materialization_id,
        "input_artifact_id": grant.input_artifact_id,
        "input_artifact_sha256": grant.input_artifact_sha256,
        "input_schema_fingerprint": grant.input_schema_fingerprint,
        "configuration_fingerprint": grant.configuration_fingerprint,
        "execution_identity_fingerprint": grant.execution_identity_fingerprint,
        "operation": grant.operation,
        "operation_version": grant.operation_version,
        "registry_version": grant.registry_version,
        "algorithm_version": grant.algorithm_version,
        "explicit_confirmation": True,
        "issued_at_utc": grant.issued_at_utc.astimezone(dt.UTC).isoformat(),
        "expires_at_utc": grant.expires_at_utc.astimezone(dt.UTC).isoformat(),
        "ttl_seconds": grant.ttl_seconds,
    }
    _enforce_transformation_response_budget(
        payload,
        max_bytes=config.transformation_policy.max_response_bytes,
    )
    return _metadata_json_response(payload, request_id=resolve_request_id(request))


@router.post(
    "/materializations/{materialization_id}/transformations/execute",
    response_model=TransformationExecutionDetailResponse,
    summary="Execute one authorized safe transformation and persist immutable output artifacts",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        413: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {
                    "schema": TransformationExecutionRequest.model_json_schema(),
                }
            },
        }
    },
)
async def post_execute_transformation(
    request: Request,
    materialization_id: str,
) -> JSONResponse:
    """Validate single-use manual authorization, run isolated worker, & publish output."""
    request.state.apply_metadata_read_headers = True
    config: AppConfig = request.app.state.config
    verify_mutation_request(
        request,
        config,
        expected_token=cast(str, getattr(request.app.state, "mutation_token", "")),
    )
    _reject_unknown_query_params(request, frozenset())
    raw_mapping = await _parse_strict_bounded_json_mapping(
        request,
        max_bytes=config.transformation_policy.max_request_body_bytes,
    )
    allowed_keys = {"configuration", "confirmation_token", "explicit_confirmation"}
    if set(raw_mapping.keys()) != allowed_keys or not isinstance(
        raw_mapping.get("configuration"), dict
    ):
        raise InvalidInputError(
            "Transformation execution requires 'configuration', 'confirmation_token', and "
            "'explicit_confirmation'."
        )
    token = raw_mapping["confirmation_token"]
    explicit_conf = raw_mapping["explicit_confirmation"]
    if not isinstance(token, str) or not isinstance(explicit_conf, bool):
        raise InvalidInputError("Invalid confirmation_token or explicit_confirmation type.")

    signing_secret = cast(bytes, getattr(request.app.state, "transformation_signing_secret", b""))
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    receipt = await execute_transformation_async(
        config,
        sf,
        materialization_id=MaterializationId(materialization_id),
        raw_config=raw_mapping["configuration"],
        confirmation_token=token,
        explicit_confirmation=explicit_conf,
        signing_secret=signing_secret,
    )
    payload = _enforce_transformation_response_budget(
        _serialize_transformation_detail_payload(receipt),
        max_bytes=config.transformation_policy.max_response_bytes,
    )
    return _metadata_json_response(
        payload,
        request_id=resolve_request_id(request),
        status_code=200 if receipt.reused else 201,
    )


@router.get(
    "/materializations/{materialization_id}/transformations",
    response_model=TransformationHistoryResponse,
    summary="List bounded transformation execution history for one canonical materialization",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        413: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def get_materialization_transformations(
    request: Request,
    materialization_id: str,
    limit: int | None = None,
    cursor: str | None = None,
    status: str | None = None,
) -> JSONResponse:
    """List keyset-paginated persisted transformation executions for a materialization."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset({"limit", "cursor", "status"}))
    policy = config.transformation_policy
    effective_limit = policy.default_history_limit if limit is None else limit
    if isinstance(effective_limit, bool) or not 1 <= effective_limit <= policy.max_history_limit:
        raise InvalidInputError(
            "Transformation history limit is outside the configured range.",
            context={"field": "limit"},
        )
    cursor_created: dt.datetime | None = None
    cursor_id: str | None = None
    if cursor is not None:
        parts = cursor.split("|", 1)
        if len(parts) != 2 or not parts[0].endswith("Z"):
            raise InvalidInputError("Invalid transformation history cursor.")
        try:
            cursor_created = dt.datetime.fromisoformat(parts[0])
        except ValueError as exc:
            raise InvalidInputError("Invalid transformation history cursor timestamp.") from exc
        cursor_id = str(ExecutionId(parts[1]))

    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    page = await asyncio.to_thread(
        list_transformation_history_sync,
        config,
        sf,
        materialization_id=MaterializationId(materialization_id),
        limit=effective_limit,
        cursor_created_at=cursor_created,
        cursor_id=cursor_id,
        status_filter=status,
    )
    payload: dict[str, Any] = {
        "items": [
            {
                "execution_id": str(item.id),
                "logical_execution_id": item.logical_execution_id,
                "materialization_id": str(item.materialization_id),
                "operation": item.operation,
                "operation_version": item.operation_version,
                "registry_version": item.registry_version,
                "algorithm_version": item.algorithm_version,
                "configuration_fingerprint": item.configuration_fingerprint,
                "status": item.status,
                "output_artifact_id": (
                    str(item.output_artifact_id) if item.output_artifact_id is not None else None
                ),
                "output_byte_size": item.output_byte_size,
                "output_schema_fingerprint": item.output_schema_fingerprint,
                "lineage_strategy": item.lineage_strategy,
                "input_row_count": item.input_row_count,
                "output_row_count": item.output_row_count,
                "retained_row_count": item.retained_row_count,
                "removed_row_count": item.removed_row_count,
                "error_code": item.error_code,
                "created_at_utc": item.created_at_utc.astimezone(dt.UTC).isoformat(),
                "completed_at_utc": (
                    item.completed_at_utc.astimezone(dt.UTC).isoformat()
                    if item.completed_at_utc is not None
                    else None
                ),
            }
            for item in page.items
        ],
        "next_cursor": page.next_cursor,
    }
    _enforce_transformation_response_budget(
        payload,
        max_bytes=policy.max_response_bytes,
    )
    return _metadata_json_response(payload, request_id=resolve_request_id(request))


@router.get(
    "/transformations/{execution_id}",
    response_model=TransformationExecutionDetailResponse,
    summary="Retrieve verified execution detail and integrity status for one transformation",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        413: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def get_transformation_detail(
    request: Request,
    execution_id: str,
) -> JSONResponse:
    """Return persisted transformation details after Level 2 artifact verification."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset())
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    receipt = await asyncio.to_thread(
        get_transformation_detail_sync,
        config,
        sf,
        execution_id=ExecutionId(execution_id),
    )
    payload = _enforce_transformation_response_budget(
        _serialize_transformation_detail_payload(receipt),
        max_bytes=config.transformation_policy.max_response_bytes,
    )
    return _metadata_json_response(payload, request_id=resolve_request_id(request))


@router.get(
    "/transformations/{execution_id}/lineage",
    response_model=TransformationLineageResponse,
    summary="Retrieve bounded paginated row lineage for one succeeded transformation execution",
    responses={
        400: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        413: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def get_transformation_lineage(
    request: Request,
    execution_id: str,
    limit: int | None = None,
    offset: int = 0,
    role: str | None = None,
) -> JSONResponse:
    """Return bounded, byte-budgeted row lineage slice from inline JSON or verified sidecar."""
    config: AppConfig = request.app.state.config
    verify_metadata_read_request(request, config)
    _reject_unknown_query_params(request, frozenset({"limit", "offset", "role"}))
    policy = config.transformation_policy
    effective_limit = policy.default_lineage_limit if limit is None else limit
    sf = cast(DbSessionFactory | None, getattr(request.app.state, "session_factory", None))
    page = await asyncio.to_thread(
        list_transformation_lineage_sync,
        config,
        sf,
        execution_id=ExecutionId(execution_id),
        limit=effective_limit,
        offset=offset,
        role=role,
    )
    items = list(page.items)
    budget_limited = False
    while items:
        candidate: dict[str, object] = {
            "execution_id": str(page.record.id),
            "lineage_strategy": page.lineage_strategy,
            "parent_row_count": page.parent_row_count,
            "retained_row_count": page.retained_row_count,
            "removed_row_count": page.removed_row_count,
            "items": items,
            "limit": page.limit,
            "offset": page.offset,
            "returned_count": len(items),
            "total_count": page.total_count,
            "unfiltered_total_count": page.unfiltered_total_count,
            "has_more": page.offset + len(items) < page.total_count,
            "next_offset": (
                page.offset + len(items) if page.offset + len(items) < page.total_count else None
            ),
            "response_budget_limited": budget_limited,
        }
        raw_bytes = len(
            json.dumps(candidate, separators=(",", ":"), allow_nan=False).encode("utf-8")
        )
        if raw_bytes <= policy.max_response_bytes:
            return _metadata_json_response(candidate, request_id=resolve_request_id(request))
        budget_limited = True
        items.pop()

    empty_payload: dict[str, object] = {
        "execution_id": str(page.record.id),
        "lineage_strategy": page.lineage_strategy,
        "parent_row_count": page.parent_row_count,
        "retained_row_count": page.retained_row_count,
        "removed_row_count": page.removed_row_count,
        "items": [],
        "limit": page.limit,
        "offset": page.offset,
        "returned_count": 0,
        "total_count": page.total_count,
        "unfiltered_total_count": page.unfiltered_total_count,
        "has_more": page.has_more,
        "next_offset": page.next_offset,
        "response_budget_limited": budget_limited,
    }
    _enforce_transformation_response_budget(
        empty_payload,
        max_bytes=policy.max_response_bytes,
    )
    return _metadata_json_response(empty_payload, request_id=resolve_request_id(request))
