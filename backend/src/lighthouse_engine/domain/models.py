"""Minimal core domain enums, transition invariants, and immutable references."""

from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass
from enum import StrEnum

from lighthouse_engine.domain.identifiers import (
    DatasetId,
    PipelineId,
    PipelineVersionId,
    SnapshotId,
)
from lighthouse_engine.errors import InvalidInputError, StateConflictError

SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")


class ExecutionStatus(StrEnum):
    """Execution lifecycle statuses validated in Phase 0.5."""

    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    REVALIDATING = "REVALIDATING"
    PUBLISHING = "PUBLISHING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"
    CANCELLED = "CANCELLED"


TERMINAL_EXECUTION_STATUSES: frozenset[ExecutionStatus] = frozenset(
    {
        ExecutionStatus.SUCCEEDED,
        ExecutionStatus.FAILED,
        ExecutionStatus.REJECTED,
        ExecutionStatus.EXPIRED,
        ExecutionStatus.CANCELLED,
    }
)

ALLOWED_EXECUTION_TRANSITIONS: dict[ExecutionStatus, frozenset[ExecutionStatus]] = {
    ExecutionStatus.QUEUED: frozenset(
        {ExecutionStatus.RUNNING, ExecutionStatus.CANCELLED, ExecutionStatus.FAILED}
    ),
    ExecutionStatus.RUNNING: frozenset(
        {
            ExecutionStatus.AWAITING_APPROVAL,
            ExecutionStatus.PUBLISHING,
            ExecutionStatus.FAILED,
            ExecutionStatus.CANCELLED,
        }
    ),
    ExecutionStatus.AWAITING_APPROVAL: frozenset(
        {
            ExecutionStatus.REVALIDATING,
            ExecutionStatus.REJECTED,
            ExecutionStatus.EXPIRED,
            ExecutionStatus.CANCELLED,
        }
    ),
    ExecutionStatus.REVALIDATING: frozenset(
        {
            ExecutionStatus.RUNNING,
            ExecutionStatus.FAILED,
            ExecutionStatus.REJECTED,
            ExecutionStatus.EXPIRED,
            ExecutionStatus.CANCELLED,
        }
    ),
    # Cancellation is disallowed once PUBLISHING starts to prevent terminal races
    ExecutionStatus.PUBLISHING: frozenset({ExecutionStatus.SUCCEEDED, ExecutionStatus.FAILED}),
    ExecutionStatus.SUCCEEDED: frozenset(),
    ExecutionStatus.FAILED: frozenset(),
    ExecutionStatus.REJECTED: frozenset(),
    ExecutionStatus.EXPIRED: frozenset(),
    ExecutionStatus.CANCELLED: frozenset(),
}


class ContractSeverity(StrEnum):
    """Quality contract rule severity levels."""

    CRITICAL = "CRITICAL"
    STANDARD = "STANDARD"
    WARNING = "WARNING"


class ApprovalStatus(StrEnum):
    """Recovery approval decision states."""

    PENDING = "PENDING"
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"


def is_terminal_status(status: ExecutionStatus) -> bool:
    """Return True if an execution status is terminal and cannot transition further."""
    return status in TERMINAL_EXECUTION_STATUSES


def can_transition(
    current: ExecutionStatus,
    target: ExecutionStatus,
    *,
    validated: bool = False,
) -> bool:
    """Check whether transitioning from current to target satisfies lifecycle invariants."""
    if is_terminal_status(current) or current == target:
        return False
    if target not in ALLOWED_EXECUTION_TRANSITIONS[current]:
        return False
    if target == ExecutionStatus.PUBLISHING and not validated:
        return False
    return True


def require_valid_transition(
    current: ExecutionStatus,
    target: ExecutionStatus,
    *,
    validated: bool = False,
) -> ExecutionStatus:
    """Validate transition or raise StateConflictError with safe context."""
    if not can_transition(current, target, validated=validated):
        raise StateConflictError(
            f"Execution transition {current} -> {target} is not allowed.",
            context={"current_status": str(current), "target_status": str(target)},
        )
    return target


def ensure_utc_datetime(value: dt.datetime, *, field_name: str = "timestamp") -> dt.datetime:
    """Require a timezone-aware datetime and normalize it to UTC."""
    if not isinstance(value, dt.datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise InvalidInputError(
            f"{field_name} must be a timezone-aware UTC datetime.",
            context={"field": field_name},
        )
    return value.astimezone(dt.UTC)


@dataclass(frozen=True, slots=True)
class SourceSnapshotRef:
    """Immutable metadata reference to a retained source dataset snapshot."""

    snapshot_id: SnapshotId
    dataset_id: DatasetId
    sha256_hex: str
    created_at_utc: dt.datetime
    immutable: bool = True

    def __post_init__(self) -> None:
        if not SHA256_HEX_RE.fullmatch(self.sha256_hex):
            raise InvalidInputError(
                "sha256_hex must be a 64-character lowercase hex digest.",
                context={"field": "sha256_hex"},
            )
        normalized = ensure_utc_datetime(self.created_at_utc, field_name="created_at_utc")
        object.__setattr__(self, "created_at_utc", normalized)
        if not self.immutable:
            raise InvalidInputError(
                "Source snapshots must remain immutable during retention.",
                context={"field": "immutable"},
            )


@dataclass(frozen=True, slots=True)
class PipelineVersionRef:
    """Immutable reference to an approved or draft linear pipeline version."""

    pipeline_id: PipelineId
    version_id: PipelineVersionId
    version_number: int
    approved_at_utc: dt.datetime | None = None

    def __post_init__(self) -> None:
        if self.version_number < 1:
            raise InvalidInputError(
                "version_number must be >= 1.",
                context={"field": "version_number"},
            )
        if self.approved_at_utc is not None:
            normalized = ensure_utc_datetime(self.approved_at_utc, field_name="approved_at_utc")
            object.__setattr__(self, "approved_at_utc", normalized)
