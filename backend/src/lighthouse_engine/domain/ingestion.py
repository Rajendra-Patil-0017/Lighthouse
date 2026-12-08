"""Untrusted source filename, dataset name, and idempotency key domain validation."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from typing import Literal
from urllib.parse import unquote

from lighthouse_engine.domain.identifiers import WINDOWS_RESERVED_DEVICE_NAMES
from lighthouse_engine.errors import (
    InvalidFilenameError,
    InvalidInputError,
    UnsupportedFormatError,
)

DEFAULT_ALLOWED_EXTENSIONS: tuple[str, ...] = ("csv", "xlsx")
DEFAULT_MAX_METADATA_HEADER_BYTES = 2_048
DEFAULT_MAX_FILENAME_UTF8_BYTES = 255

IDEMPOTENCY_KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{7,127}$")
INVALID_PERCENT_ESCAPE_RE = re.compile(r"%(?![0-9A-Fa-f]{2})")
WINDOWS_DRIVE_RE = re.compile(r"^[A-Za-z]:")
FORBIDDEN_FILENAME_CHARS: frozenset[str] = frozenset({"/", "\\", ":", "*", "?", '"', "<", ">", "|"})
BIDI_CONTROL_CHARS: frozenset[str] = frozenset(
    {
        "\u202a",
        "\u202b",
        "\u202c",
        "\u202d",
        "\u202e",
        "\u2066",
        "\u2067",
        "\u2068",
        "\u2069",
    }
)


@dataclass(frozen=True, slots=True)
class ValidatedSourceFilename:
    """Validated display-only source filename and normalized format."""

    original_filename: str
    source_format: Literal["csv", "xlsx"]


def _decode_strict_utf8_header(raw_header: str, *, field: str, max_header_bytes: int) -> str:
    if not isinstance(raw_header, str) or not raw_header:
        raise InvalidInputError(f"Missing {field} header.", context={"field": field})
    if len(raw_header.encode("utf-8", errors="replace")) > max_header_bytes:
        raise InvalidInputError(
            f"{field} header exceeds maximum allowed size.",
            context={"field": field},
        )
    if not raw_header.isascii() or any(ord(ch) < 32 or ord(ch) == 127 for ch in raw_header):
        raise InvalidInputError(
            f"{field} header contains unsafe non-ASCII or control characters.",
            context={"field": field},
        )
    if INVALID_PERCENT_ESCAPE_RE.search(raw_header):
        raise InvalidInputError(
            f"{field} header contains malformed percent-encoding.",
            context={"field": field},
        )
    try:
        return unquote(raw_header, encoding="utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise InvalidInputError(
            f"{field} header is not valid UTF-8 percent-encoded text.",
            context={"field": field},
        ) from exc


def validate_source_filename(
    filename: str,
    *,
    allowed_extensions: tuple[str, ...] = DEFAULT_ALLOWED_EXTENSIONS,
    max_filename_utf8_bytes: int = DEFAULT_MAX_FILENAME_UTF8_BYTES,
) -> ValidatedSourceFilename:
    """Validate an untrusted display filename cleanly without restricting valid Unicode names."""
    if not isinstance(filename, str) or not filename:
        raise InvalidFilenameError("Filename must be non-empty.")

    if filename != filename.strip() or filename.endswith("."):
        raise InvalidFilenameError(
            "Filename must not contain leading/trailing whitespace or trailing dots."
        )

    if any(ord(ch) < 32 or ord(ch) == 127 or ch in BIDI_CONTROL_CHARS for ch in filename):
        raise InvalidFilenameError("Filename contains prohibited control characters.")

    if any(ch in FORBIDDEN_FILENAME_CHARS for ch in filename) or WINDOWS_DRIVE_RE.match(filename):
        raise InvalidFilenameError("Filename contains prohibited path or filesystem characters.")

    if ".." in filename or filename in {".", ".."}:
        raise InvalidFilenameError("Filename must not contain parent traversal segments.")

    if len(filename) > 255 or len(filename.encode("utf-8")) > max_filename_utf8_bytes:
        raise InvalidFilenameError("Filename exceeds maximum allowed byte length.")

    if "." not in filename:
        raise UnsupportedFormatError(
            "Source filename must include a supported extension (.csv or .xlsx)."
        )

    stem, ext = filename.rsplit(".", 1)
    if not stem or stem != stem.rstrip(". "):
        raise InvalidFilenameError("Filename must include a valid non-empty base name.")

    base_token = stem.split(".", 1)[0].upper()
    if base_token in WINDOWS_RESERVED_DEVICE_NAMES:
        raise InvalidFilenameError("Filename uses a reserved operating-system device name.")

    ext_lower = ext.lower()
    if ext_lower not in allowed_extensions:
        raise UnsupportedFormatError(
            "Unsupported source file format. Only .csv and .xlsx files are accepted."
        )

    fmt: Literal["csv", "xlsx"] = "csv" if ext_lower == "csv" else "xlsx"
    return ValidatedSourceFilename(original_filename=filename, source_format=fmt)


def parse_and_validate_filename_header(
    raw_header: str | None,
    *,
    allowed_extensions: tuple[str, ...] = DEFAULT_ALLOWED_EXTENSIONS,
    max_metadata_header_bytes: int = DEFAULT_MAX_METADATA_HEADER_BYTES,
    max_filename_utf8_bytes: int = DEFAULT_MAX_FILENAME_UTF8_BYTES,
) -> ValidatedSourceFilename:
    """Decode and validate X-Lighthouse-Filename header strictly using single-pass UTF-8."""
    if raw_header is None:
        raise InvalidFilenameError("Missing X-Lighthouse-Filename header.")
    try:
        decoded = _decode_strict_utf8_header(
            raw_header,
            field="X-Lighthouse-Filename",
            max_header_bytes=max_metadata_header_bytes,
        )
    except InvalidInputError as exc:
        raise InvalidFilenameError(exc.public_message, context=exc.context) from exc
    return validate_source_filename(
        decoded,
        allowed_extensions=allowed_extensions,
        max_filename_utf8_bytes=max_filename_utf8_bytes,
    )


def validate_idempotency_key(
    raw_key: str | None,
    *,
    max_metadata_header_bytes: int = DEFAULT_MAX_METADATA_HEADER_BYTES,
) -> str:
    """Validate explicit ASCII opaque Idempotency-Key header."""
    if raw_key is None:
        raise InvalidInputError(
            "Missing Idempotency-Key header.",
            context={"field": "Idempotency-Key"},
        )
    if len(raw_key.encode("utf-8", errors="replace")) > max_metadata_header_bytes:
        raise InvalidInputError(
            "Idempotency-Key header exceeds maximum allowed size.",
            context={"field": "Idempotency-Key"},
        )
    if not IDEMPOTENCY_KEY_RE.fullmatch(raw_key):
        raise InvalidInputError(
            "Invalid Idempotency-Key format (expected 8-128 safe ASCII characters).",
            context={"field": "Idempotency-Key"},
        )
    return raw_key


def parse_optional_dataset_name_header(
    raw_header: str | None,
    *,
    fallback_filename: str,
    max_metadata_header_bytes: int = DEFAULT_MAX_METADATA_HEADER_BYTES,
) -> str:
    """Decode optional X-Lighthouse-Dataset-Name or derive a safe display name from filename."""
    if raw_header is None:
        derived = fallback_filename.rsplit(".", 1)[0].strip()
        if not derived:
            return "Untitled Dataset"
        return derived[:255]

    decoded = _decode_strict_utf8_header(
        raw_header,
        field="X-Lighthouse-Dataset-Name",
        max_header_bytes=max_metadata_header_bytes,
    ).strip()
    if not decoded:
        raise InvalidInputError(
            "Dataset display name must not be blank.",
            context={"field": "X-Lighthouse-Dataset-Name"},
        )
    if any(ord(ch) < 32 or ord(ch) == 127 or ch in BIDI_CONTROL_CHARS for ch in decoded):
        raise InvalidInputError(
            "Dataset display name contains prohibited control characters.",
            context={"field": "X-Lighthouse-Dataset-Name"},
        )
    if len(decoded) > 255:
        raise InvalidInputError(
            "Dataset display name must not exceed 255 characters.",
            context={"field": "X-Lighthouse-Dataset-Name"},
        )
    return decoded


def compute_ingestion_fingerprint(
    *,
    operation_scope: str,
    target_dataset_id: str | None,
    dataset_name: str | None,
    original_filename: str,
    source_format: str,
    sha256_hex: str,
    byte_size: int,
) -> str:
    """Compute canonical SHA-256 fingerprint for idempotent retry matching."""
    payload = {
        "operation_scope": operation_scope,
        "target_dataset_id": target_dataset_id,
        "dataset_name": dataset_name if operation_scope == "create_dataset" else None,
        "original_filename": original_filename,
        "source_format": source_format,
        "sha256_hex": sha256_hex,
        "byte_size": byte_size,
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode(
        "utf-8"
    )
    return hashlib.sha256(encoded).hexdigest()
