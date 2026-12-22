"""Pure domain models, deterministic plan fingerprinting, and confirmation tokens for Part 2.4.1."""

from __future__ import annotations

import base64
import datetime as dt
import hashlib
import hmac
import json
import secrets
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum

from lighthouse_engine.domain.models import SHA256_HEX_RE, ensure_utc_datetime
from lighthouse_engine.errors import (
    InvalidDeletionAuthorizationError,
    InvalidInputError,
    StateConflictError,
)

DELETION_TOKEN_PURPOSE = "dataset_deletion"
DELETION_TOKEN_PREFIX = "lhdel"


class ArtifactSafetyStatus(StrEnum):
    """Per-artifact Level 1 safety and ownership classification for deletion planning."""

    PRESENT = "present"
    MISSING = "missing"
    SIZE_MISMATCH = "size_mismatch"
    INACCESSIBLE = "inaccessible"
    UNSAFE_OWNERSHIP = "unsafe_ownership"
    UNSAFE_PATH = "unsafe_path"
    UNSUPPORTED_OBJECT = "unsupported_object"
    DUPLICATE_LOCATION = "duplicate_location"
    UNSUPPORTED_CATEGORY = "unsupported_category"


BLOCKING_SAFETY_STATUSES: frozenset[ArtifactSafetyStatus] = frozenset(
    {
        ArtifactSafetyStatus.INACCESSIBLE,
        ArtifactSafetyStatus.UNSAFE_OWNERSHIP,
        ArtifactSafetyStatus.UNSAFE_PATH,
        ArtifactSafetyStatus.UNSUPPORTED_OBJECT,
        ArtifactSafetyStatus.DUPLICATE_LOCATION,
        ArtifactSafetyStatus.UNSUPPORTED_CATEGORY,
    }
)

WARNING_SAFETY_STATUSES: frozenset[ArtifactSafetyStatus] = frozenset(
    {
        ArtifactSafetyStatus.MISSING,
        ArtifactSafetyStatus.SIZE_MISMATCH,
    }
)


class DeletionEligibility(StrEnum):
    """Overall eligibility outcome computed from dependency and artifact safety checks."""

    ELIGIBLE = "eligible"
    ELIGIBLE_WITH_WARNINGS = "eligible_with_warnings"
    BLOCKED = "blocked"


class DeletionIssueSeverity(StrEnum):
    """Public diagnostic severity for deletion plan warnings and blockers."""

    WARNING = "warning"
    BLOCKER = "blocker"


@dataclass(frozen=True, slots=True)
class DeletionPlanIssue:
    """Safe, path-free warning or blocker item surfaced in deletion plans."""

    code: str
    severity: DeletionIssueSeverity
    message: str
    entity_type: str
    artifact_category: str | None = None


@dataclass(frozen=True, slots=True)
class ArtifactOwnershipCheck:
    """Complete per-artifact dependency and Level 1 filesystem safety evaluation."""

    artifact_id: str
    dataset_id: str
    category: str
    relative_path: str
    sha256_hex: str
    registered_byte_size: int
    observed_byte_size: int | None
    safety_status: ArtifactSafetyStatus
    detail_code: str
    reserved_future_category: bool = False


@dataclass(frozen=True, slots=True)
class DeletionDependencyInventory:
    """Authoritative SQLite dependency and artifact safety inventory for one dataset."""

    dataset_id: str
    dataset_name: str
    dataset_created_at_utc: dt.datetime
    dataset_updated_at_utc: dt.datetime
    source_snapshot_ids: tuple[str, ...]
    ingestion_record_ids: tuple[str, ...]
    succeeded_materialization_ids: tuple[str, ...]
    failed_materialization_ids: tuple[str, ...]
    artifacts: tuple[ArtifactOwnershipCheck, ...]
    artifact_counts_by_category: Mapping[str, int]
    registered_artifact_bytes: int
    observed_file_bytes: int
    present_artifact_count: int
    missing_artifact_count: int
    size_mismatch_artifact_count: int
    blocked_artifact_count: int
    same_content_other_dataset_artifact_count: int
    profile_ids: tuple[str, ...] = ()
    profile_record_count: int = 0
    quality_assessment_ids: tuple[str, ...] = ()
    quality_assessment_record_count: int = 0
    transformation_execution_ids: tuple[str, ...] = ()
    transformation_execution_count: int = 0
    transformation_auth_count: int = 0
    pipeline_auth_count: int = 0
    pipeline_auth_ids: tuple[str, ...] = ()
    recommendation_set_ids: tuple[str, ...] = ()
    recommendation_set_count: int = 0


@dataclass(frozen=True, slots=True)
class DatasetDeletionPlan:
    """Complete non-destructive dataset deletion plan and deterministic fingerprint."""

    plan_version: str
    dataset_id: str
    dataset_name: str
    eligibility: DeletionEligibility
    plan_fingerprint: str
    inventory: DeletionDependencyInventory
    warnings: tuple[DeletionPlanIssue, ...]
    blockers: tuple[DeletionPlanIssue, ...]
    total_warning_count: int
    total_blocker_count: int
    generated_at_utc: dt.datetime
    verification_level: str = "level_1_presence_and_ownership"


@dataclass(frozen=True, slots=True)
class DeletionConfirmationTokenPayload:
    """Verified server-issued deletion confirmation token claims."""

    token_version: int
    purpose: str
    dataset_id: str
    plan_fingerprint: str
    issued_at_epoch: int
    expires_at_epoch: int
    nonce: str


@dataclass(frozen=True, slots=True)
class DeletionAuthorizationGrant:
    """Public response contract returned by deletion authorization endpoints."""

    dataset_id: str
    plan_fingerprint: str
    confirmation_token: str
    token_version: int
    purpose: str
    issued_at_utc: dt.datetime
    expires_at_utc: dt.datetime
    ttl_seconds: int
    eligibility: DeletionEligibility
    execution_available: bool = True
    deletion_supported: bool = True


@dataclass(frozen=True, slots=True)
class ValidatedDeletionRevalidation:
    """Authoritative pre-execution revalidation bundle for Part 2.4.2 handoff."""

    plan: DatasetDeletionPlan
    token_payload: DeletionConfirmationTokenPayload
    revalidated_at_utc: dt.datetime


def is_valid_plan_fingerprint(value: str) -> bool:
    """Validate that a submitted plan fingerprint is lowercase 64-char SHA-256 hex."""
    return isinstance(value, str) and bool(SHA256_HEX_RE.fullmatch(value))


def compute_deletion_plan_fingerprint(
    *,
    plan_version: str,
    inventory: DeletionDependencyInventory,
    eligibility: DeletionEligibility,
    warnings: tuple[DeletionPlanIssue, ...],
    blockers: tuple[DeletionPlanIssue, ...],
) -> str:
    """Compute a deterministic SHA-256 fingerprint over dependency and safety state."""
    canonical_payload = {
        "plan_version": plan_version,
        "dataset_id": inventory.dataset_id,
        "dataset_name": inventory.dataset_name,
        "dataset_created_at_utc": ensure_utc_datetime(inventory.dataset_created_at_utc).isoformat(),
        "dataset_updated_at_utc": ensure_utc_datetime(inventory.dataset_updated_at_utc).isoformat(),
        "source_snapshot_ids": sorted(inventory.source_snapshot_ids),
        "ingestion_record_ids": sorted(inventory.ingestion_record_ids),
        "succeeded_materialization_ids": sorted(inventory.succeeded_materialization_ids),
        "failed_materialization_ids": sorted(inventory.failed_materialization_ids),
        "profile_ids": sorted(inventory.profile_ids),
        "profile_record_count": inventory.profile_record_count,
        "quality_assessment_ids": sorted(inventory.quality_assessment_ids),
        "quality_assessment_record_count": inventory.quality_assessment_record_count,
        "transformation_execution_ids": sorted(inventory.transformation_execution_ids),
        "transformation_execution_count": inventory.transformation_execution_count,
        "transformation_auth_count": inventory.transformation_auth_count,
        "pipeline_auth_count": inventory.pipeline_auth_count,
        "pipeline_auth_ids": sorted(inventory.pipeline_auth_ids),
        "recommendation_set_ids": sorted(inventory.recommendation_set_ids),
        "recommendation_set_count": inventory.recommendation_set_count,
        "artifact_counts_by_category": dict(sorted(inventory.artifact_counts_by_category.items())),
        "registered_artifact_bytes": inventory.registered_artifact_bytes,
        "observed_file_bytes": inventory.observed_file_bytes,
        "present_artifact_count": inventory.present_artifact_count,
        "missing_artifact_count": inventory.missing_artifact_count,
        "size_mismatch_artifact_count": inventory.size_mismatch_artifact_count,
        "blocked_artifact_count": inventory.blocked_artifact_count,
        "eligibility": str(eligibility),
        "artifacts": [
            {
                "artifact_id": item.artifact_id,
                "dataset_id": item.dataset_id,
                "category": item.category,
                "relative_path": item.relative_path,
                "sha256_hex": item.sha256_hex,
                "registered_byte_size": item.registered_byte_size,
                "observed_byte_size": item.observed_byte_size,
                "safety_status": str(item.safety_status),
                "detail_code": item.detail_code,
            }
            for item in sorted(
                inventory.artifacts,
                key=lambda entry: (entry.artifact_id, entry.category, entry.relative_path),
            )
        ],
        "warnings": sorted(
            (w.code, w.entity_type, w.artifact_category or "", w.message) for w in warnings
        ),
        "blockers": sorted(
            (b.code, b.entity_type, b.artifact_category or "", b.message) for b in blockers
        ),
    }
    encoded = json.dumps(
        canonical_payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(segment: str) -> bytes:
    if not segment or not isinstance(segment, str):
        raise ValueError("empty segment")
    if any(ch in segment for ch in ("\r", "\n", " ", "\t", "=")):
        raise ValueError("invalid base64url characters")
    padded = segment + ("=" * ((4 - len(segment) % 4) % 4))
    decoded = base64.urlsafe_b64decode(padded.encode("ascii"))
    # Reject non-canonical trailing padding bits (RFC 4648 Section 3.5 malleability)
    if _b64url_encode(decoded) != segment:
        raise ValueError("non-canonical base64url encoding")
    return decoded


def issue_deletion_confirmation_token(
    *,
    signing_secret: bytes,
    dataset_id: str,
    plan_fingerprint: str,
    ttl_seconds: int = 600,
    token_version: int = 1,
    clock: Callable[[], float] | None = None,
    nonce_factory: Callable[[], str] | None = None,
) -> tuple[str, DeletionConfirmationTokenPayload]:
    """Issue a signed, expiring HMAC-SHA256 confirmation token bound to one plan."""
    if not isinstance(signing_secret, bytes) or len(signing_secret) < 32:
        raise ValueError("signing_secret must be at least 32 bytes.")
    if not is_valid_plan_fingerprint(plan_fingerprint):
        raise InvalidInputError(
            "Invalid deletion plan fingerprint.",
            context={"field": "plan_fingerprint"},
        )
    if isinstance(ttl_seconds, bool) or ttl_seconds < 1:
        raise InvalidInputError("ttl_seconds must be positive.", context={"field": "ttl_seconds"})
    if isinstance(token_version, bool) or token_version < 1:
        raise InvalidInputError(
            "token_version must be >= 1.",
            context={"field": "token_version"},
        )

    now_epoch = int((clock or time.time)())
    expires_at = now_epoch + ttl_seconds
    nonce = (nonce_factory or (lambda: secrets.token_urlsafe(16)))()
    claims = {
        "v": token_version,
        "purpose": DELETION_TOKEN_PURPOSE,
        "dataset_id": dataset_id,
        "plan_fingerprint": plan_fingerprint,
        "iat": now_epoch,
        "exp": expires_at,
        "jti": nonce,
    }
    payload_bytes = json.dumps(
        claims,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("utf-8")
    payload_b64 = _b64url_encode(payload_bytes)
    prefix = f"{DELETION_TOKEN_PREFIX}{token_version}"
    signing_input = f"{prefix}.{payload_b64}".encode("ascii")
    sig_bytes = hmac.new(signing_secret, signing_input, hashlib.sha256).digest()
    token = f"{prefix}.{payload_b64}.{_b64url_encode(sig_bytes)}"
    return token, DeletionConfirmationTokenPayload(
        token_version=token_version,
        purpose=DELETION_TOKEN_PURPOSE,
        dataset_id=dataset_id,
        plan_fingerprint=plan_fingerprint,
        issued_at_epoch=now_epoch,
        expires_at_epoch=expires_at,
        nonce=nonce,
    )


def _verify_token_structure_and_claims(
    token: str,
    *,
    signing_secret: bytes,
    expected_dataset_id: str,
    expected_plan_fingerprint: str,
    expected_token_version: int = 1,
    max_token_length: int = 512,
) -> DeletionConfirmationTokenPayload:
    if not isinstance(signing_secret, bytes) or len(signing_secret) < 32:
        raise ValueError("signing_secret must be at least 32 bytes.")
    if not isinstance(token, str) or not token or len(token) > max_token_length:
        raise InvalidDeletionAuthorizationError("Invalid deletion confirmation token.")
    if any(ch.isspace() for ch in token):
        raise InvalidDeletionAuthorizationError("Invalid deletion confirmation token.")

    parts = token.split(".")
    expected_prefix = f"{DELETION_TOKEN_PREFIX}{expected_token_version}"
    if len(parts) != 3 or parts[0] != expected_prefix:
        raise InvalidDeletionAuthorizationError("Invalid deletion confirmation token.")

    prefix, payload_b64, sig_b64 = parts
    try:
        submitted_sig = _b64url_decode(sig_b64)
        payload_raw = _b64url_decode(payload_b64)
    except (ValueError, UnicodeEncodeError) as exc:
        raise InvalidDeletionAuthorizationError("Malformed deletion confirmation token.") from exc

    signing_input = f"{prefix}.{payload_b64}".encode("ascii")
    expected_sig = hmac.new(signing_secret, signing_input, hashlib.sha256).digest()
    if len(submitted_sig) != len(expected_sig) or not hmac.compare_digest(
        submitted_sig, expected_sig
    ):
        raise InvalidDeletionAuthorizationError("Deletion confirmation token signature is invalid.")

    try:
        claims = json.loads(payload_raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        raise InvalidDeletionAuthorizationError("Malformed deletion confirmation token.") from exc

    if not isinstance(claims, dict):
        raise InvalidDeletionAuthorizationError("Malformed deletion confirmation token.")

    version = claims.get("v")
    purpose = claims.get("purpose")
    dataset_id = claims.get("dataset_id")
    plan_fingerprint = claims.get("plan_fingerprint")
    iat = claims.get("iat")
    exp = claims.get("exp")
    nonce = claims.get("jti")

    if (
        isinstance(version, bool)
        or version != expected_token_version
        or purpose != DELETION_TOKEN_PURPOSE
        or not isinstance(dataset_id, str)
        or not isinstance(plan_fingerprint, str)
        or not is_valid_plan_fingerprint(plan_fingerprint)
        or isinstance(iat, bool)
        or not isinstance(iat, int)
        or isinstance(exp, bool)
        or not isinstance(exp, int)
        or exp <= iat
        or not isinstance(nonce, str)
        or not nonce
    ):
        raise InvalidDeletionAuthorizationError("Invalid deletion confirmation token claims.")

    if not hmac.compare_digest(dataset_id.encode("utf-8"), expected_dataset_id.encode("utf-8")):
        raise InvalidDeletionAuthorizationError(
            "Deletion confirmation token is not valid for this dataset.",
            context={"reason": "dataset_mismatch"},
        )
    if not hmac.compare_digest(
        plan_fingerprint.encode("ascii"), expected_plan_fingerprint.encode("ascii")
    ):
        raise InvalidDeletionAuthorizationError(
            "Deletion confirmation token is bound to a stale deletion plan.",
            context={"reason": "plan_fingerprint_mismatch"},
        )

    return DeletionConfirmationTokenPayload(
        token_version=version,
        purpose=purpose,
        dataset_id=dataset_id,
        plan_fingerprint=plan_fingerprint,
        issued_at_epoch=iat,
        expires_at_epoch=exp,
        nonce=nonce,
    )


def verify_deletion_token_signature_only(
    token: str,
    *,
    signing_secret: bytes,
    expected_dataset_id: str,
    expected_plan_fingerprint: str,
    expected_token_version: int = 1,
    max_token_length: int = 512,
) -> DeletionConfirmationTokenPayload:
    """Verify HMAC signature and bindings for replay detection even after token expiry."""
    return _verify_token_structure_and_claims(
        token,
        signing_secret=signing_secret,
        expected_dataset_id=expected_dataset_id,
        expected_plan_fingerprint=expected_plan_fingerprint,
        expected_token_version=expected_token_version,
        max_token_length=max_token_length,
    )


def verify_deletion_confirmation_token(
    token: str,
    *,
    signing_secret: bytes,
    expected_dataset_id: str,
    expected_plan_fingerprint: str,
    expected_token_version: int = 1,
    max_token_length: int = 512,
    clock: Callable[[], float] | None = None,
) -> DeletionConfirmationTokenPayload:
    """Verify HMAC signature, binding, purpose, version, and TTL bounds without leaking secrets."""
    payload = _verify_token_structure_and_claims(
        token,
        signing_secret=signing_secret,
        expected_dataset_id=expected_dataset_id,
        expected_plan_fingerprint=expected_plan_fingerprint,
        expected_token_version=expected_token_version,
        max_token_length=max_token_length,
    )

    now_epoch = int((clock or time.time)())
    if now_epoch < payload.issued_at_epoch or now_epoch >= payload.expires_at_epoch:
        raise InvalidDeletionAuthorizationError(
            "Deletion confirmation token has expired.",
            context={"reason": "token_expired"},
        )

    return payload


class DeletionOperationStatus(StrEnum):
    """Durable deletion execution lifecycle states distinguishing commit outcome."""

    AUTHORIZED = "authorized"
    STAGING = "staging"
    STAGED = "staged"
    METADATA_COMMITTED = "metadata_committed"
    PURGING = "purging"
    COMPLETED = "completed"
    ROLLBACK_PENDING = "rollback_pending"
    ROLLED_BACK = "rolled_back"
    RECOVERY_BLOCKED = "recovery_blocked"


ACTIVE_DELETION_STATUSES: frozenset[DeletionOperationStatus] = frozenset(
    {
        DeletionOperationStatus.AUTHORIZED,
        DeletionOperationStatus.STAGING,
        DeletionOperationStatus.STAGED,
        DeletionOperationStatus.METADATA_COMMITTED,
        DeletionOperationStatus.PURGING,
        DeletionOperationStatus.ROLLBACK_PENDING,
        DeletionOperationStatus.RECOVERY_BLOCKED,
    }
)

POST_COMMIT_DELETION_STATUSES: frozenset[DeletionOperationStatus] = frozenset(
    {
        DeletionOperationStatus.METADATA_COMMITTED,
        DeletionOperationStatus.PURGING,
        DeletionOperationStatus.COMPLETED,
    }
)

TERMINAL_DELETION_STATUSES: frozenset[DeletionOperationStatus] = frozenset(
    {
        DeletionOperationStatus.COMPLETED,
        DeletionOperationStatus.ROLLED_BACK,
    }
)

ALLOWED_DELETION_TRANSITIONS: dict[DeletionOperationStatus, frozenset[DeletionOperationStatus]] = {
    DeletionOperationStatus.AUTHORIZED: frozenset(
        {
            DeletionOperationStatus.STAGING,
            DeletionOperationStatus.ROLLBACK_PENDING,
            DeletionOperationStatus.RECOVERY_BLOCKED,
        }
    ),
    DeletionOperationStatus.STAGING: frozenset(
        {
            DeletionOperationStatus.STAGED,
            DeletionOperationStatus.ROLLBACK_PENDING,
            DeletionOperationStatus.RECOVERY_BLOCKED,
        }
    ),
    DeletionOperationStatus.STAGED: frozenset(
        {
            DeletionOperationStatus.METADATA_COMMITTED,
            DeletionOperationStatus.ROLLBACK_PENDING,
            DeletionOperationStatus.RECOVERY_BLOCKED,
        }
    ),
    DeletionOperationStatus.METADATA_COMMITTED: frozenset(
        {
            DeletionOperationStatus.PURGING,
            DeletionOperationStatus.COMPLETED,
            DeletionOperationStatus.RECOVERY_BLOCKED,
        }
    ),
    DeletionOperationStatus.PURGING: frozenset(
        {
            DeletionOperationStatus.COMPLETED,
            DeletionOperationStatus.RECOVERY_BLOCKED,
        }
    ),
    DeletionOperationStatus.ROLLBACK_PENDING: frozenset(
        {
            DeletionOperationStatus.ROLLED_BACK,
            DeletionOperationStatus.RECOVERY_BLOCKED,
        }
    ),
    DeletionOperationStatus.COMPLETED: frozenset(),
    DeletionOperationStatus.ROLLED_BACK: frozenset(),
    DeletionOperationStatus.RECOVERY_BLOCKED: frozenset(),
}


class ArtifactTransferState(StrEnum):
    """Per-artifact relocation/cleanup checkpoint states within one deletion operation."""

    PENDING = "pending"
    MISSING_AT_PLAN = "missing_at_plan"
    STAGING_INITIATED = "staging_initiated"
    STAGED = "staged"
    RESTORED = "restored"
    PURGED = "purged"
    MISSING_AT_PURGE = "missing_at_purge"
    BLOCKED = "blocked"


def validate_deletion_transition(
    current: DeletionOperationStatus,
    target: DeletionOperationStatus,
) -> None:
    """Enforce valid deletion journal state transitions."""
    allowed = ALLOWED_DELETION_TRANSITIONS.get(current, frozenset())
    if target not in allowed:
        raise StateConflictError(
            "Invalid deletion operation state transition.",
            context={"current_status": str(current), "target_status": str(target)},
        )


def compute_nonce_sha256(nonce: str) -> str:
    """Hash opaque authorization nonce with SHA-256 for private durable replay protection."""
    return hashlib.sha256(nonce.encode("utf-8")).hexdigest()


def compute_authorization_token_sha256(token: str) -> str:
    """Hash the complete authenticated confirmation token for exact replay recognition."""
    return hashlib.sha256(token.encode("ascii")).hexdigest()


@dataclass(frozen=True, slots=True)
class DeletionOperationSummary:
    """Safe, path-free public summary of a deletion execution or status lookup."""

    operation_id: str
    dataset_id: str
    status: DeletionOperationStatus
    metadata_deleted: bool
    cleanup_complete: bool
    recovery_required: bool
    replayed: bool
    expected_snapshot_count: int
    expected_ingestion_count: int
    expected_materialization_count: int
    expected_artifact_count: int
    deleted_snapshot_count: int
    deleted_ingestion_count: int
    deleted_materialization_count: int
    deleted_artifact_count: int
    purged_file_count: int
    missing_file_count: int
    restored_file_count: int
    error_code: str | None
    created_at_utc: dt.datetime
    updated_at_utc: dt.datetime
    completed_at_utc: dt.datetime | None
