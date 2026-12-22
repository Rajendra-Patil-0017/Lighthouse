"""Human-approved schema-drift recovery contracts and bound HMAC tokens (Part 5.4 / EXP-04C)."""

from __future__ import annotations

import base64
import datetime as dt
import hashlib
import hmac
import json
import time
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from lighthouse_engine.domain.connectors import CANONICAL_REPRESENTATION_VERSION
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    MaterializationId,
    PipelineId,
    PipelineVersionId,
    SnapshotId,
    validate_opaque_id,
)
from lighthouse_engine.domain.models import SHA256_HEX_RE, ensure_utc_datetime
from lighthouse_engine.domain.transformations import (
    TransformationSchema,
    TransformationSchemaColumn,
)
from lighthouse_engine.errors import (
    InvalidInputError,
    InvalidPipelineAuthorizationError,
    StateConflictError,
)

RECOVERY_TOKEN_PREFIX = "lh_piprec_v"
RECOVERY_TOKEN_VERSION = 1
RECOVERY_TOKEN_PURPOSE = "pipeline_drift_recovery"
RECOVERY_DEFAULT_TTL_SECONDS = 86_400
MAX_RECOVERY_TOKEN_LENGTH = 2048
MAX_PROPOSED_MAPPING_COLUMNS = 512


class RecoveryDecisionStatus(StrEnum):
    """Durable lifecycle state of one human-approved schema-drift recovery record."""

    APPROVED = "approved"
    REJECTED = "rejected"
    EXPIRED = "expired"
    CONSUMED = "consumed"


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(encoded: str) -> bytes:
    pad = "=" * ((4 - (len(encoded) % 4)) % 4)
    try:
        return base64.urlsafe_b64decode((encoded + pad).encode("ascii"))
    except ValueError as exc:
        raise InvalidPipelineAuthorizationError("Invalid recovery token encoding.") from exc


def _canonical_json_bytes(payload: Mapping[str, Any]) -> bytes:
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


@dataclass(frozen=True, slots=True)
class ProposedColumnMapping:
    """Explicit 1-to-1 incoming-to-expected column mapping (never inferred)."""

    incoming_to_expected: tuple[tuple[str, str], ...]

    def __post_init__(self) -> None:
        if not self.incoming_to_expected or len(self.incoming_to_expected) > (
            MAX_PROPOSED_MAPPING_COLUMNS
        ):
            raise InvalidInputError(
                f"proposed_mapping must contain 1 to {MAX_PROPOSED_MAPPING_COLUMNS} entries."
            )
        seen_in: set[str] = set()
        seen_exp: set[str] = set()
        cleaned: list[tuple[str, str]] = []
        for incoming, expected in self.incoming_to_expected:
            if (
                not isinstance(incoming, str)
                or not isinstance(expected, str)
                or not incoming
                or not expected
                or "\x00" in incoming
                or "\x00" in expected
            ):
                raise InvalidInputError(
                    "proposed_mapping column names must be non-empty strings without NUL."
                )
            if incoming in seen_in:
                raise InvalidInputError("proposed_mapping contains duplicate incoming column.")
            if expected in seen_exp:
                raise InvalidInputError("proposed_mapping contains duplicate target column.")
            seen_in.add(incoming)
            seen_exp.add(expected)
            cleaned.append((incoming, expected))
        object.__setattr__(self, "incoming_to_expected", tuple(sorted(cleaned)))

    @classmethod
    def from_mapping(cls, raw: Any) -> ProposedColumnMapping:
        if not isinstance(raw, Mapping):
            raise InvalidInputError("proposed_mapping must be a JSON object.")
        items: list[tuple[str, str]] = []
        for key, value in raw.items():
            if not isinstance(key, str) or not isinstance(value, str):
                raise InvalidInputError("proposed_mapping keys and values must be strings.")
            items.append((key, value))
        return cls(incoming_to_expected=tuple(items))

    def as_dict(self) -> dict[str, str]:
        return dict(self.incoming_to_expected)

    def canonical_json(self) -> str:
        return _canonical_json_bytes(self.as_dict()).decode("utf-8")

    def fingerprint(self) -> str:
        return hashlib.sha256(_canonical_json_bytes(self.as_dict())).hexdigest()


def apply_column_mapping_to_schema(
    expected_schema: TransformationSchema,
    incoming_schema: TransformationSchema,
    proposed_mapping: ProposedColumnMapping,
) -> TransformationSchema:
    """Apply an explicitly approved 1-to-1 column mapping without discarding or guessing columns."""
    if expected_schema.representation_version != CANONICAL_REPRESENTATION_VERSION:
        raise StateConflictError("Expected pipeline schema must use canonical_v1 representation.")
    if incoming_schema.representation_version != CANONICAL_REPRESENTATION_VERSION:
        raise StateConflictError(
            "Recovery mapping can only be applied to canonical_v1 incoming schemas."
        )

    mapping_dict = proposed_mapping.as_dict()
    incoming_by_name = {col.name: col for col in incoming_schema.columns}
    expected_by_name = {col.name: col for col in expected_schema.columns}

    if set(mapping_dict) != set(incoming_by_name):
        raise StateConflictError("proposed_mapping must cover every incoming column exactly once.")
    if set(mapping_dict.values()) != set(expected_by_name):
        raise StateConflictError(
            "proposed_mapping must target every expected schema column exactly once."
        )

    inverse = {exp_name: inc_name for inc_name, exp_name in mapping_dict.items()}
    mapped_cols: list[TransformationSchemaColumn] = []
    for pos, exp_col in enumerate(expected_schema.columns):
        inc_col = incoming_by_name[inverse[exp_col.name]]
        if inc_col.column_type != exp_col.column_type or inc_col.nullable != exp_col.nullable:
            raise StateConflictError(
                "proposed_mapping links columns with incompatible type or nullability."
            )
        mapped_cols.append(
            TransformationSchemaColumn(
                name=exp_col.name,
                position=pos,
                column_type=exp_col.column_type,
                nullable=exp_col.nullable,
                source_column_ref=inc_col.name,
            )
        )
    return TransformationSchema(
        columns=tuple(mapped_cols),
        representation_version=CANONICAL_REPRESENTATION_VERSION,
    )


@dataclass(frozen=True, slots=True)
class RecoveryApprovalBinding:
    """Immutable binding of a human-approved drift recovery token."""

    recovery_id: str
    pipeline_id: PipelineId
    version_id: PipelineVersionId
    version_number: int
    definition_fingerprint: str
    dataset_id: DatasetId
    source_snapshot_id: SnapshotId
    materialization_id: MaterializationId
    input_artifact_id: ArtifactId
    input_artifact_sha256: str
    expected_schema_fingerprint: str
    actual_schema_fingerprint: str
    drift_status: str
    mapping_fingerprint: str
    issued_at_utc: dt.datetime
    expires_at_utc: dt.datetime
    nonce: str

    def is_expired(self, now_utc: dt.datetime) -> bool:
        """Exact EXP-04C expiry boundary: expired when ``now >= expires_at``."""
        return ensure_utc_datetime(now_utc) >= ensure_utc_datetime(self.expires_at_utc)


def compute_recovery_nonce_sha256(nonce: str) -> str:
    return hashlib.sha256(f"lh_rec_nonce_v1:{nonce}".encode()).hexdigest()


def issue_recovery_approval_token(
    *,
    signing_secret: bytes,
    recovery_id: str,
    pipeline_id: PipelineId,
    version_id: PipelineVersionId,
    version_number: int,
    definition_fingerprint: str,
    dataset_id: DatasetId,
    source_snapshot_id: SnapshotId,
    materialization_id: MaterializationId,
    input_artifact_id: ArtifactId,
    input_artifact_sha256: str,
    expected_schema_fingerprint: str,
    actual_schema_fingerprint: str,
    drift_status: str,
    mapping_fingerprint: str,
    nonce: str,
    issued_at_utc: dt.datetime,
    ttl_seconds: int = RECOVERY_DEFAULT_TTL_SECONDS,
) -> tuple[str, RecoveryApprovalBinding]:
    """Issue an expiring HMAC-SHA256 token bound to exact drift and mapping context."""
    validate_opaque_id(recovery_id, kind="recovery_approval")
    if len(signing_secret) < 16:
        raise InvalidInputError("Recovery signing secret is too short.")
    if ttl_seconds <= 0:
        raise InvalidInputError("Recovery approval TTL must be positive.")
    issued = ensure_utc_datetime(issued_at_utc)
    expires = issued + dt.timedelta(seconds=ttl_seconds)
    payload: dict[str, Any] = {
        "purpose": RECOVERY_TOKEN_PURPOSE,
        "v": RECOVERY_TOKEN_VERSION,
        "recovery_id": recovery_id,
        "pipeline_id": str(pipeline_id),
        "version_id": str(version_id),
        "version_number": version_number,
        "definition_fingerprint": definition_fingerprint,
        "dataset_id": str(dataset_id),
        "source_snapshot_id": str(source_snapshot_id),
        "materialization_id": str(materialization_id),
        "input_artifact_id": str(input_artifact_id),
        "input_artifact_sha256": input_artifact_sha256,
        "expected_schema_fingerprint": expected_schema_fingerprint,
        "actual_schema_fingerprint": actual_schema_fingerprint,
        "drift_status": drift_status,
        "mapping_fingerprint": mapping_fingerprint,
        "nonce": nonce,
        "iat": issued.isoformat(),
        "exp": expires.isoformat(),
    }
    prefix = f"{RECOVERY_TOKEN_PREFIX}{RECOVERY_TOKEN_VERSION}"
    payload_b64 = _b64url_encode(_canonical_json_bytes(payload))
    sig_input = f"{prefix}.{payload_b64}".encode("ascii")
    sig_b64 = _b64url_encode(hmac.new(signing_secret, sig_input, hashlib.sha256).digest())
    token = f"{prefix}.{payload_b64}.{sig_b64}"
    if len(token) > MAX_RECOVERY_TOKEN_LENGTH:
        raise InvalidInputError("Recovery token exceeds maximum allowed length.")
    return token, RecoveryApprovalBinding(
        recovery_id=recovery_id,
        pipeline_id=pipeline_id,
        version_id=version_id,
        version_number=version_number,
        definition_fingerprint=definition_fingerprint,
        dataset_id=dataset_id,
        source_snapshot_id=source_snapshot_id,
        materialization_id=materialization_id,
        input_artifact_id=input_artifact_id,
        input_artifact_sha256=input_artifact_sha256,
        expected_schema_fingerprint=expected_schema_fingerprint,
        actual_schema_fingerprint=actual_schema_fingerprint,
        drift_status=drift_status,
        mapping_fingerprint=mapping_fingerprint,
        issued_at_utc=issued,
        expires_at_utc=expires,
        nonce=nonce,
    )


def verify_recovery_approval_token(
    token: str,
    *,
    signing_secret: bytes,
    expected_recovery_id: str,
    expected_pipeline_id: PipelineId,
    expected_version_id: PipelineVersionId,
    expected_definition_fingerprint: str,
    expected_dataset_id: DatasetId,
    expected_materialization_id: MaterializationId,
    expected_input_artifact_sha256: str,
    expected_actual_schema_fingerprint: str,
    expected_mapping_fingerprint: str,
    now_utc: dt.datetime | None = None,
) -> RecoveryApprovalBinding:
    """Verify signature, exact binding, and strict expiry (``now >= expires_at``)."""
    if not isinstance(token, str) or not token or len(token) > MAX_RECOVERY_TOKEN_LENGTH:
        raise InvalidPipelineAuthorizationError("Invalid recovery approval token.")
    parts = token.split(".")
    expected_prefix = f"{RECOVERY_TOKEN_PREFIX}{RECOVERY_TOKEN_VERSION}"
    if len(parts) != 3 or parts[0] != expected_prefix:
        raise InvalidPipelineAuthorizationError("Invalid recovery approval token format.")
    sig_input = f"{parts[0]}.{parts[1]}".encode("ascii")
    expected_sig = _b64url_encode(hmac.new(signing_secret, sig_input, hashlib.sha256).digest())
    if not hmac.compare_digest(parts[2], expected_sig):
        raise InvalidPipelineAuthorizationError("Recovery approval token signature is invalid.")
    try:
        raw = json.loads(_b64url_decode(parts[1]).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InvalidPipelineAuthorizationError("Invalid recovery approval payload.") from exc
    if (
        not isinstance(raw, dict)
        or raw.get("purpose") != RECOVERY_TOKEN_PURPOSE
        or raw.get("v") != RECOVERY_TOKEN_VERSION
    ):
        raise InvalidPipelineAuthorizationError("Recovery token purpose or version mismatch.")

    if (
        raw.get("recovery_id") != expected_recovery_id
        or raw.get("pipeline_id") != str(expected_pipeline_id)
        or raw.get("version_id") != str(expected_version_id)
        or raw.get("definition_fingerprint") != expected_definition_fingerprint
        or raw.get("dataset_id") != str(expected_dataset_id)
        or raw.get("materialization_id") != str(expected_materialization_id)
        or raw.get("input_artifact_sha256") != expected_input_artifact_sha256
        or raw.get("actual_schema_fingerprint") != expected_actual_schema_fingerprint
        or raw.get("mapping_fingerprint") != expected_mapping_fingerprint
    ):
        raise InvalidPipelineAuthorizationError(
            "Recovery approval token does not match the execution context."
        )

    issued = ensure_utc_datetime(dt.datetime.fromisoformat(str(raw["iat"])))
    expires = ensure_utc_datetime(dt.datetime.fromisoformat(str(raw["exp"])))
    current = (
        ensure_utc_datetime(now_utc)
        if now_utc is not None
        else dt.datetime.fromtimestamp(time.time(), tz=dt.UTC)
    )
    if current >= expires:
        raise StateConflictError(
            "Recovery approval token has expired.",
            context={"recovery_id": expected_recovery_id, "status": "expired"},
        )
    nonce = str(raw["nonce"])
    if not nonce or not SHA256_HEX_RE.fullmatch(str(raw["input_artifact_sha256"])):
        raise InvalidPipelineAuthorizationError("Recovery token is missing nonce or checksum.")

    return RecoveryApprovalBinding(
        recovery_id=expected_recovery_id,
        pipeline_id=expected_pipeline_id,
        version_id=expected_version_id,
        version_number=int(raw["version_number"]),
        definition_fingerprint=expected_definition_fingerprint,
        dataset_id=expected_dataset_id,
        source_snapshot_id=SnapshotId(str(raw["source_snapshot_id"])),
        materialization_id=expected_materialization_id,
        input_artifact_id=ArtifactId(str(raw["input_artifact_id"])),
        input_artifact_sha256=expected_input_artifact_sha256,
        expected_schema_fingerprint=str(raw["expected_schema_fingerprint"]),
        actual_schema_fingerprint=expected_actual_schema_fingerprint,
        drift_status=str(raw["drift_status"]),
        mapping_fingerprint=expected_mapping_fingerprint,
        issued_at_utc=issued,
        expires_at_utc=expires,
        nonce=nonce,
    )
