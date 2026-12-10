"""Explicit, privacy-conscious standard-library diagnostic logging."""

from __future__ import annotations

import datetime as dt
import json
import logging
import math
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from lighthouse_engine.domain.identifiers import OPAQUE_ID_RE, WINDOWS_RESERVED_DEVICE_NAMES
from lighthouse_engine.errors import ErrorCode, InvalidInputError

EVENT_ID_RE = re.compile(r"^[A-Z][A-Z0-9_]{1,63}$")
ROUTE_TEMPLATE_RE = re.compile(r"^/[A-Za-z0-9_./{}-]{0,127}$")

ALLOWED_LOG_METADATA_KEYS: frozenset[str] = frozenset(
    {
        "stage",
        "status",
        "error_code",
        "row_count",
        "column_count",
        "duration_ms",
        "format",
        "event_outcome",
        "http_method",
        "http_status",
        "route_template",
        "byte_size",
    }
)

CONTROLLED_STAGES: frozenset[str] = frozenset(
    {
        "startup",
        "shutdown",
        "config",
        "validation",
        "http_request",
        "health",
        "readiness",
        "system_info",
        "ingestion",
        "mutation_security",
        "recovery",
        "connector",
        "materialization",
        "preview",
        "worker",
        "deletion_planning",
        "deletion_authorization",
        "deletion_execution",
        "deletion_recovery",
        "deletion_status",
    }
)
CONTROLLED_STATUSES: frozenset[str] = frozenset(
    {
        "ok",
        "ready",
        "not_ready",
        "error",
        "failed",
        "started",
        "stopped",
        "accepted",
        "replayed",
        "reconciled",
        "busy",
        "discovered",
        "materialized",
        "reused",
        "timed_out",
        "planned",
        "blocked",
        "authorized",
        "staging",
        "staged",
        "metadata_committed",
        "purging",
        "completed",
        "rollback_pending",
        "rolled_back",
        "recovery_blocked",
        "pending",
    }
)
CONTROLLED_FORMATS: frozenset[str] = frozenset({"csv", "xlsx", "parquet", "json"})
CONTROLLED_OUTCOMES: frozenset[str] = frozenset({"success", "failure", "rejected", "replayed"})
CONTROLLED_METHODS: frozenset[str] = frozenset(
    {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}
)
CONTROLLED_ERROR_CODES: frozenset[str] = frozenset(
    {str(code) for code in ErrorCode}
    | {
        "VALIDATION_ERROR",
        "HTTP_ERROR",
        "HTTP_400",
        "HTTP_403",
        "HTTP_404",
        "HTTP_405",
        "HTTP_408",
        "HTTP_409",
        "HTTP_413",
        "HTTP_415",
        "HTTP_422",
        "HTTP_503",
        "HTTP_507",
        "HTTP_500",
    }
)

ScalarLogValue = str | int | float | bool | None


def _is_valid_correlation_id(value: str | None) -> bool:
    return (
        isinstance(value, str)
        and bool(OPAQUE_ID_RE.fullmatch(value))
        and value.upper() not in WINDOWS_RESERVED_DEVICE_NAMES
    )


def _validate_metadata_value(key: str, value: Any) -> ScalarLogValue | None:
    """Validate allowlisted metadata values against strict types and vocabularies."""
    if key not in ALLOWED_LOG_METADATA_KEYS:
        return None
    if key in {"row_count", "column_count", "byte_size"}:
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            return value
        return None
    if key == "duration_ms":
        if (
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and math.isfinite(value)
            and value >= 0
        ):
            return round(float(value), 3)
        return None
    if key == "http_status":
        if isinstance(value, int) and not isinstance(value, bool) and 100 <= value <= 599:
            return value
        return None
    if not isinstance(value, str):
        return None
    if key == "stage":
        return value if value in CONTROLLED_STAGES else None
    if key == "status":
        return value if value in CONTROLLED_STATUSES else None
    if key == "format":
        return value if value in CONTROLLED_FORMATS else None
    if key == "event_outcome":
        return value if value in CONTROLLED_OUTCOMES else None
    if key == "http_method":
        return value if value in CONTROLLED_METHODS else None
    if key == "error_code":
        return value if value in CONTROLLED_ERROR_CODES else None
    if key == "route_template":
        return value if ROUTE_TEMPLATE_RE.fullmatch(value) and ".." not in value else None
    return None


def build_safe_log_payload(
    event_id: str,
    *,
    execution_id: str | None = None,
    dataset_id: str | None = None,
    request_id: str | None = None,
    metadata: Mapping[str, ScalarLogValue] | None = None,
) -> dict[str, Any]:
    """Build an allowlisted diagnostic payload excluding raw source data or secrets."""
    if not isinstance(event_id, str) or not EVENT_ID_RE.fullmatch(event_id):
        raise InvalidInputError("Invalid log event_id.", context={"field": "event_id"})

    safe_meta: dict[str, ScalarLogValue] = {}
    if metadata:
        for key, value in metadata.items():
            validated = _validate_metadata_value(key, value)
            if validated is not None:
                safe_meta[key] = validated

    payload: dict[str, Any] = {
        "timestamp_utc": dt.datetime.now(dt.UTC).isoformat(),
        "event_id": event_id,
    }
    if execution_id is not None and _is_valid_correlation_id(execution_id):
        payload["execution_id"] = execution_id
    if dataset_id is not None and _is_valid_correlation_id(dataset_id):
        payload["dataset_id"] = dataset_id
    if request_id is not None and _is_valid_correlation_id(request_id):
        payload["request_id"] = request_id
    if safe_meta:
        payload["metadata"] = safe_meta
    return payload


def configure_logging(
    *,
    logger_name: str = "lighthouse_engine",
    level: int = logging.INFO,
    log_file: Path | None = None,
    stream: Any | None = None,
) -> logging.Logger:
    """Explicitly configure a named logger without touching global root handlers on import."""
    logger = logging.getLogger(logger_name)
    logger.setLevel(level)
    logger.propagate = False

    for existing in list(logger.handlers):
        logger.removeHandler(existing)
        existing.close()

    formatter = logging.Formatter("%(message)s")
    if stream is not None or log_file is None:
        stream_handler = logging.StreamHandler(stream)
        stream_handler.setFormatter(formatter)
        logger.addHandler(stream_handler)

    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

    return logger


def log_event(
    logger: logging.Logger,
    level: int,
    event_id: str,
    *,
    execution_id: str | None = None,
    dataset_id: str | None = None,
    request_id: str | None = None,
    metadata: Mapping[str, ScalarLogValue] | None = None,
) -> dict[str, Any]:
    """Emit one allowlisted structured JSON diagnostic event and return the logged dict."""
    payload = build_safe_log_payload(
        event_id,
        execution_id=execution_id,
        dataset_id=dataset_id,
        request_id=request_id,
        metadata=metadata,
    )
    payload["level"] = logging.getLevelName(level)
    logger.log(level, json.dumps(payload, ensure_ascii=False, sort_keys=True))
    return payload
