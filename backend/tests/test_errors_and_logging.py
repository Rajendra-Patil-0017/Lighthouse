"""Tests for structured errors, privacy-conscious logging, and application boundary."""

from __future__ import annotations

import io
import json
import logging
from pathlib import Path

from lighthouse_engine.application import describe_foundation
from lighthouse_engine.config import AppConfig
from lighthouse_engine.errors import DataIntegrityError, ErrorCode
from lighthouse_engine.infrastructure.logging import configure_logging, log_event


def test_error_public_payload_separates_internal_diagnostics() -> None:
    """Verify public error dictionaries expose stable codes without internal trace/secrets."""
    err = DataIntegrityError(
        "Checksum mismatch for retained artifact.",
        context={"entity_type": "artifact", "artifact_id": "art_01"},
        internal_detail="raw_donor_name=Meera Krishnan; path=D:\\Private\\file.csv",
    )
    assert err.code == ErrorCode.DATA_INTEGRITY
    payload = err.to_public_dict()
    assert payload == {
        "error_code": "DATA_INTEGRITY",
        "message": "Checksum mismatch for retained artifact.",
        "context": {"entity_type": "artifact", "artifact_id": "art_01"},
    }
    serialized = json.dumps(payload)
    assert "Meera Krishnan" not in serialized
    assert "D:\\Private" not in serialized


def test_allowlisted_logging_blocks_synthetic_sensitive_fields() -> None:
    """Verify sensitive source fields and secrets are stripped from emitted diagnostic logs."""
    stream = io.StringIO()
    logger = configure_logging(
        logger_name="lighthouse_engine.test_privacy",
        level=logging.INFO,
        stream=stream,
    )

    emitted = log_event(
        logger,
        logging.INFO,
        "INGESTION_VALIDATED",
        execution_id="run_01",
        dataset_id="ds_01",
        metadata={
            "stage": "validation",
            "row_count": 5,
            "donor_name": "SYNTHETIC_SECRET_DONOR",
            "amount": "99999.99",
            "raw_row": "000001,SECRET_ADDR",
            "secret": "token_xyz",
        },
    )

    raw_line = stream.getvalue().strip()
    assert emitted["event_id"] == "INGESTION_VALIDATED"
    assert emitted["metadata"] == {"stage": "validation", "row_count": 5}
    for sensitive in ("SYNTHETIC_SECRET_DONOR", "99999.99", "SECRET_ADDR", "token_xyz"):
        assert sensitive not in raw_line


def test_allowlisted_logging_rejects_sensitive_values_in_allowed_keys() -> None:
    """Verify invalid or sensitive strings passed inside allowed keys are dropped."""
    stream = io.StringIO()
    logger = configure_logging(
        logger_name="lighthouse_engine.test_privacy_values",
        level=logging.INFO,
        stream=stream,
    )

    emitted = log_event(
        logger,
        logging.INFO,
        "HTTP_REQUEST_COMPLETED",
        execution_id="bad\nINJECTED_LINE",
        request_id="CON",
        metadata={
            "stage": "SYNTHETIC_DONOR_LEAK",
            "status": "SECRET_STATUS",
            "error_code": "LEAK_CODE",
            "row_count": -10,
            "duration_ms": float("nan"),
            "route_template": "/api/v1/health?secret=123",
            "http_method": "GET",
            "http_status": 200,
        },
    )

    raw_line = stream.getvalue().strip()
    assert "execution_id" not in emitted
    assert "request_id" not in emitted
    assert emitted["metadata"] == {"http_method": "GET", "http_status": 200}
    for leaked in (
        "SYNTHETIC_DONOR_LEAK",
        "SECRET_STATUS",
        "LEAK_CODE",
        "INJECTED_LINE",
        "secret=123",
    ):
        assert leaked not in raw_line


def test_application_describe_foundation_is_read_only(tmp_path: Path) -> None:
    """Verify application layer returns foundation info without creating workspace dirs."""
    ws = tmp_path / "uninitialized_ws"
    cfg = AppConfig.from_env(workspace_override=ws, environment="test")
    info = describe_foundation(cfg)
    assert info["engine_version"] == "0.1.0.dev0"
    assert info["workspace_initialized"] is False
    assert "SUCCEEDED" in info["execution_states"]
    assert "CRITICAL" in info["contract_severities"]
    assert not ws.exists()
