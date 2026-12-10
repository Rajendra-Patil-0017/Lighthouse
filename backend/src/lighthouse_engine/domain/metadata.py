"""Pure domain read-model contracts, status semantics, and opaque cursor pagination."""

from __future__ import annotations

import base64
import binascii
import datetime as dt
import json
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Literal

from lighthouse_engine.domain.identifiers import DatasetId, MaterializationId, SnapshotId
from lighthouse_engine.domain.models import ensure_utc_datetime
from lighthouse_engine.errors import InvalidInputError

DEFAULT_PAGE_LIMIT = 25
MAX_PAGE_LIMIT = 100
MAX_CURSOR_LENGTH = 1024
DEFAULT_SORT_ORDER: Literal["created_desc"] = "created_desc"
CURSOR_VERSION = 1

CursorCollection = Literal[
    "datasets",
    "dataset_snapshots",
    "snapshot_materializations",
]


class ProcessingStatus(StrEnum):
    """Persisted connector processing outcome independent of on-disk artifact integrity."""

    NOT_MATERIALIZED = "not_materialized"
    MATERIALIZED = "materialized"
    FAILED = "failed"
    UNAVAILABLE = "unavailable"


class IntegrityVerificationLevel(StrEnum):
    """Granularity of artifact storage verification actually performed for a response."""

    NONE = "none"
    LEVEL_1_PRESENCE = "level_1_presence"
    LEVEL_2_CHECKSUM = "level_2_checksum"


class ArtifactIntegrityStatus(StrEnum):
    """Observed filesystem parity state, kept explicit rather than generic 'healthy'."""

    NOT_CHECKED = "not_checked"
    PRESENCE_VERIFIED = "presence_verified"
    CHECKSUM_VERIFIED = "checksum_verified"
    MISSING = "missing"
    SIZE_MISMATCH = "size_mismatch"
    CHECKSUM_MISMATCH = "checksum_mismatch"
    INVALID_METADATA = "invalid_metadata"
    UNAVAILABLE = "unavailable"


@dataclass(frozen=True, slots=True)
class PaginationCursor:
    """Validated keyset pagination cursor bound to collection, parent ID, and sort order."""

    collection: CursorCollection
    parent_id: str | None
    sort: Literal["created_desc"]
    created_at_utc: dt.datetime
    record_id: str
    status_filter: str | None = None


def validate_page_limit(limit: int | None) -> int:
    """Validate bounded page size against Part 2.3.1 defaults and hard caps."""
    if limit is None:
        return DEFAULT_PAGE_LIMIT
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > MAX_PAGE_LIMIT:
        raise InvalidInputError(
            f"Page limit must be an integer between 1 and {MAX_PAGE_LIMIT}.",
            context={"field": "limit", "max_limit": MAX_PAGE_LIMIT},
        )
    return limit


def validate_sort_order(sort: str | None) -> Literal["created_desc"]:
    """Validate supported deterministic ordering option."""
    if sort is None:
        return DEFAULT_SORT_ORDER
    if sort != DEFAULT_SORT_ORDER:
        raise InvalidInputError(
            "Unsupported sort option requested.",
            context={"field": "sort"},
        )
    return DEFAULT_SORT_ORDER


def encode_pagination_cursor(
    *,
    collection: CursorCollection,
    parent_id: str | None,
    created_at_utc: dt.datetime,
    record_id: str,
    sort: Literal["created_desc"] = DEFAULT_SORT_ORDER,
    status_filter: str | None = None,
) -> str:
    """Encode an opaque keyset pagination token (integrity via validation, not secrecy)."""
    norm_ts = ensure_utc_datetime(created_at_utc, field_name="created_at_utc").isoformat()
    payload: dict[str, Any] = {
        "v": CURSOR_VERSION,
        "c": collection,
        "p": parent_id,
        "s": sort,
        "ts": norm_ts,
        "id": record_id,
    }
    if status_filter is not None:
        payload["f"] = status_filter
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    token = base64.urlsafe_b64encode(raw).decode("ascii")
    if len(token) > MAX_CURSOR_LENGTH:
        raise InvalidInputError("Encoded cursor exceeds maximum length.")
    return token


def decode_pagination_cursor(
    cursor: str,
    *,
    expected_collection: CursorCollection,
    expected_parent_id: str | None,
    expected_sort: Literal["created_desc"] = DEFAULT_SORT_ORDER,
    expected_status_filter: str | None = None,
) -> PaginationCursor:
    """Decode and strictly verify cursor binding to collection, parent ID, sort, and filter."""
    if not cursor or len(cursor) > MAX_CURSOR_LENGTH:
        raise InvalidInputError(
            "Invalid or oversized pagination cursor.", context={"field": "cursor"}
        )
    if any(ch.isspace() for ch in cursor):
        raise InvalidInputError("Malformed pagination cursor.", context={"field": "cursor"})
    # Pad only if caller/proxy trimmed trailing '=', while rejecting broken lengths
    pad_len = (-len(cursor)) % 4
    if pad_len == 3:
        raise InvalidInputError("Malformed pagination cursor.", context={"field": "cursor"})
    padded = cursor + ("=" * pad_len)
    try:
        decoded_bytes = base64.urlsafe_b64decode(padded.encode("ascii"))
        parsed = json.loads(decoded_bytes.decode("utf-8"))
    except (binascii.Error, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InvalidInputError(
            "Malformed pagination cursor.", context={"field": "cursor"}
        ) from exc

    if not isinstance(parsed, dict):
        raise InvalidInputError("Malformed pagination cursor.", context={"field": "cursor"})
    allowed_keys = {"v", "c", "p", "s", "ts", "id", "f"}
    if not set(parsed.keys()).issubset(allowed_keys):
        raise InvalidInputError("Invalid cursor structure.", context={"field": "cursor"})
    if parsed.get("v") != CURSOR_VERSION:
        raise InvalidInputError(
            "Unsupported pagination cursor version.", context={"field": "cursor"}
        )
    if parsed.get("c") != expected_collection:
        raise InvalidInputError(
            "Pagination cursor does not match target collection.",
            context={"field": "cursor"},
        )
    if parsed.get("p") != expected_parent_id:
        raise InvalidInputError(
            "Pagination cursor does not match target parent resource.",
            context={"field": "cursor"},
        )
    if parsed.get("s") != expected_sort:
        raise InvalidInputError(
            "Pagination cursor does not match requested sort order.",
            context={"field": "cursor"},
        )
    if parsed.get("f") != expected_status_filter:
        raise InvalidInputError(
            "Pagination cursor does not match requested filter.",
            context={"field": "cursor"},
        )

    raw_ts = parsed.get("ts")
    raw_id = parsed.get("id")
    if not isinstance(raw_ts, str) or not isinstance(raw_id, str) or not raw_id:
        raise InvalidInputError("Malformed pagination cursor fields.", context={"field": "cursor"})
    try:
        parsed_ts = ensure_utc_datetime(dt.datetime.fromisoformat(raw_ts), field_name="cursor.ts")
    except (ValueError, InvalidInputError) as exc:
        raise InvalidInputError(
            "Invalid timestamp in pagination cursor.", context={"field": "cursor"}
        ) from exc

    # Re-validate opaque record ID using domain identifier rules matching the target collection.
    if expected_collection == "datasets":
        DatasetId(raw_id)
    elif expected_collection == "dataset_snapshots":
        SnapshotId(raw_id)
    else:
        MaterializationId(raw_id)

    return PaginationCursor(
        collection=expected_collection,
        parent_id=expected_parent_id,
        sort=expected_sort,
        created_at_utc=parsed_ts,
        record_id=raw_id,
        status_filter=expected_status_filter,
    )
