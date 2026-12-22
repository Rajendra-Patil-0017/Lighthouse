"""FastAPI error translation preserving privacy and correlation IDs."""

from __future__ import annotations

import logging
from typing import Any
from uuid import uuid4

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from lighthouse_engine.api.schemas import ErrorDetail, ErrorResponse
from lighthouse_engine.api.security import METADATA_READ_SECURITY_HEADERS
from lighthouse_engine.errors import ErrorCode, LighthouseError
from lighthouse_engine.infrastructure.logging import log_event

ERROR_CODE_HTTP_STATUS: dict[ErrorCode, int] = {
    ErrorCode.INVALID_INPUT: 400,
    ErrorCode.INVALID_IDENTIFIER: 400,
    ErrorCode.UNSAFE_PATH: 400,
    ErrorCode.UNSUPPORTED_OPERATION: 400,
    ErrorCode.RESOURCE_NOT_FOUND: 404,
    ErrorCode.STATE_CONFLICT: 409,
    ErrorCode.DATA_INTEGRITY: 422,
    ErrorCode.INVALID_CONFIGURATION: 503,
    ErrorCode.SERVICE_UNAVAILABLE: 503,
    ErrorCode.INTERNAL_ERROR: 500,
    ErrorCode.UNAUTHORIZED_MUTATION: 403,
    ErrorCode.INVALID_FILENAME: 400,
    ErrorCode.EMPTY_UPLOAD: 400,
    ErrorCode.PAYLOAD_TOO_LARGE: 413,
    ErrorCode.UNSUPPORTED_FORMAT: 415,
    ErrorCode.UNSAFE_ARCHIVE: 422,
    ErrorCode.REQUEST_TIMEOUT: 408,
    ErrorCode.INSUFFICIENT_STORAGE: 507,
    ErrorCode.INGESTION_BUSY: 409,
    ErrorCode.IDEMPOTENCY_CONFLICT: 409,
    ErrorCode.STORAGE_WRITE_FAILED: 503,
    ErrorCode.CONNECTOR_VALIDATION_FAILED: 422,
    ErrorCode.CONNECTOR_SELECTION_REQUIRED: 409,
    ErrorCode.CONNECTOR_BUSY: 409,
    ErrorCode.WORKER_TIMEOUT: 408,
    ErrorCode.WORKER_FAILED: 503,
    ErrorCode.PREVIEW_BUSY: 409,
    ErrorCode.DELETION_BUSY: 409,
    ErrorCode.DELETION_BLOCKED: 409,
    ErrorCode.STALE_DELETION_PLAN: 409,
    ErrorCode.INVALID_DELETION_AUTHORIZATION: 403,
    ErrorCode.DELETION_RECOVERY_BLOCKED: 409,
    ErrorCode.DELETION_IN_PROGRESS: 409,
    ErrorCode.DELETION_AUTHORIZATION_CONSUMED: 409,
    ErrorCode.PROFILING_RESOURCE_LIMIT_EXCEEDED: 413,
    ErrorCode.PROFILING_BUSY: 409,
    ErrorCode.PROFILING_TIMEOUT: 408,
    ErrorCode.PROFILING_CANCELLED: 499,
    ErrorCode.PROFILING_WORKER_FAILED: 503,
    ErrorCode.PROFILING_INVALID_RESULT: 422,
    ErrorCode.PROFILE_INTEGRITY_FAILED: 422,
    ErrorCode.QUALITY_ASSESSMENT_RESOURCE_LIMIT_EXCEEDED: 413,
    ErrorCode.QUALITY_ASSESSMENT_BUSY: 409,
    ErrorCode.QUALITY_ASSESSMENT_CANCELLED: 499,
    ErrorCode.QUALITY_ASSESSMENT_INTEGRITY_FAILED: 422,
    ErrorCode.TRANSFORMATION_BUSY: 409,
    ErrorCode.TRANSFORMATION_CANCELLED: 499,
    ErrorCode.INVALID_TRANSFORMATION_AUTHORIZATION: 403,
    ErrorCode.TRANSFORMATION_AUTHORIZATION_CONSUMED: 409,
    ErrorCode.STALE_TRANSFORMATION_PLAN: 409,
    ErrorCode.TRANSFORMATION_INTEGRITY_FAILED: 422,
    ErrorCode.PIPELINE_BUSY: 409,
    ErrorCode.PIPELINE_CANCELLED: 499,
    ErrorCode.PIPELINE_INTEGRITY_FAILED: 422,
    ErrorCode.PIPELINE_QUALITY_CONTRACT_FAILED: 422,
    ErrorCode.INVALID_PIPELINE_AUTHORIZATION: 403,
    ErrorCode.PIPELINE_AUTHORIZATION_CONSUMED: 409,
    ErrorCode.PIPELINE_VERSION_NOT_APPROVED: 409,
}

HTTP_STATUS_MESSAGES: dict[int, str] = {
    400: "Bad request.",
    403: "Forbidden.",
    404: "Requested resource was not found.",
    405: "HTTP method not allowed for this endpoint.",
    408: "Request timed out.",
    409: "Conflict.",
    413: "Payload too large.",
    415: "Unsupported media type.",
    422: "Request validation failed.",
    503: "Service is not ready.",
    507: "Insufficient storage.",
}


def resolve_request_id(request: Request) -> str:
    """Return strictly server-generated correlation ID (ignores client headers)."""
    existing = getattr(request.state, "request_id", None)
    if isinstance(existing, str) and existing:
        return existing

    resolved = f"req_{uuid4().hex[:16]}"
    request.state.request_id = resolved
    return resolved


def _error_json_response(
    *,
    request: Request | None = None,
    status_code: int,
    code: str,
    message: str,
    request_id: str,
    context: dict[str, str | int | bool] | None = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    body = ErrorResponse(
        error=ErrorDetail(
            code=code,
            message=message,
            request_id=request_id,
            context=context if context else None,
        )
    ).model_dump(exclude_none=True)
    merged_headers = dict(headers or {})
    if request is not None and getattr(request.state, "apply_metadata_read_headers", False):
        for k, v in METADATA_READ_SECURITY_HEADERS.items():
            merged_headers.setdefault(k, v)
    merged_headers["X-Request-ID"] = request_id
    return JSONResponse(status_code=status_code, content=body, headers=merged_headers)


def register_exception_handlers(app: FastAPI) -> None:
    """Register structured handlers for Lighthouse, HTTP, validation, and unexpected errors."""

    @app.exception_handler(LighthouseError)
    async def handle_lighthouse_error(request: Request, exc: LighthouseError) -> JSONResponse:
        req_id = resolve_request_id(request)
        status_code = ERROR_CODE_HTTP_STATUS.get(exc.code, 500)
        return _error_json_response(
            request=request,
            status_code=status_code,
            code=str(exc.code),
            message=exc.public_message,
            request_id=req_id,
            context=exc.context,
        )

    @app.exception_handler(StarletteHTTPException)
    async def handle_http_exception(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        req_id = resolve_request_id(request)
        safe_msg = HTTP_STATUS_MESSAGES.get(exc.status_code, "Request could not be processed.")
        return _error_json_response(
            request=request,
            status_code=exc.status_code,
            code=f"HTTP_{exc.status_code}",
            message=safe_msg,
            request_id=req_id,
            headers=dict(exc.headers) if exc.headers else None,
        )

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        req_id = resolve_request_id(request)
        # Expose only controlled Pydantic error types and count; never echo keys or values
        error_types = sorted({str(item.get("type", "invalid")) for item in exc.errors()})
        context: dict[str, str | int | bool] = {
            "error_count": len(exc.errors()),
            "error_types": ", ".join(error_types[:10]),
        }
        return _error_json_response(
            request=request,
            status_code=422,
            code="VALIDATION_ERROR",
            message="Request validation failed.",
            request_id=req_id,
            context=context,
        )

    @app.exception_handler(Exception)
    async def handle_unexpected_exception(request: Request, _exc: Exception) -> JSONResponse:
        req_id = resolve_request_id(request)
        logger: Any = getattr(request.app.state, "logger", None)
        if isinstance(logger, logging.Logger):
            route = request.scope.get("route")
            route_tmpl = getattr(route, "path", "/unmatched")
            log_event(
                logger,
                logging.ERROR,
                "UNHANDLED_HTTP_EXCEPTION",
                request_id=req_id,
                metadata={
                    "stage": "http_request",
                    "error_code": "INTERNAL_ERROR",
                    "http_method": request.method,
                    "route_template": route_tmpl,
                    "http_status": 500,
                    "event_outcome": "failure",
                },
            )
        return _error_json_response(
            request=request,
            status_code=500,
            code=str(ErrorCode.INTERNAL_ERROR),
            message="An unexpected internal error occurred.",
            request_id=req_id,
        )
