"""SQLite persistence and exact identity reuse for validated aggregate profiles."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from dataclasses import dataclass
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    MaterializationId,
    ProfileId,
    SnapshotId,
)
from lighthouse_engine.domain.models import ensure_utc_datetime
from lighthouse_engine.errors import (
    DataIntegrityError,
    ProfileIntegrityFailedError,
    ServiceUnavailableError,
    StateConflictError,
)
from lighthouse_engine.infrastructure.database.engine import DbSessionFactory, session_scope
from lighthouse_engine.infrastructure.database.models import (
    ConnectorMaterializationORM,
    ProfilingRecordORM,
)


@dataclass(frozen=True, slots=True)
class ProfilingRecord:
    id: ProfileId
    dataset_id: DatasetId
    source_snapshot_id: SnapshotId
    materialization_id: MaterializationId
    canonical_artifact_id: ArtifactId
    canonical_artifact_sha256: str
    canonical_schema_fingerprint: str
    configuration_fingerprint: str
    algorithm_version: str
    result_schema_version: str
    profile_identity_fingerprint: str
    profile_json: str
    profile_result_sha256: str
    profile_byte_size: int
    created_at_utc: dt.datetime


def canonical_profile_payload_bytes(payload: dict[str, Any]) -> bytes:
    """Serialize a complete aggregate profile as stable finite UTF-8 JSON."""
    try:
        return json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise DataIntegrityError("Aggregate profile serialization is invalid.") from exc


def compute_profile_identity_fingerprint(
    *,
    dataset_id: str,
    source_snapshot_id: str,
    materialization_id: str,
    canonical_artifact_id: str,
    canonical_artifact_sha256: str,
    canonical_schema_fingerprint: str,
    configuration_fingerprint: str,
    algorithm_version: str,
    result_schema_version: str,
) -> str:
    payload = {
        "dataset_id": dataset_id,
        "source_snapshot_id": source_snapshot_id,
        "materialization_id": materialization_id,
        "canonical_artifact_id": canonical_artifact_id,
        "canonical_artifact_sha256": canonical_artifact_sha256,
        "canonical_schema_fingerprint": canonical_schema_fingerprint,
        "configuration_fingerprint": configuration_fingerprint,
        "algorithm_version": algorithm_version,
        "result_schema_version": result_schema_version,
    }
    encoded = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _to_profile_record(row: ProfilingRecordORM) -> ProfilingRecord:
    return ProfilingRecord(
        id=ProfileId(row.id),
        dataset_id=DatasetId(row.dataset_id),
        source_snapshot_id=SnapshotId(row.source_snapshot_id),
        materialization_id=MaterializationId(row.materialization_id),
        canonical_artifact_id=ArtifactId(row.canonical_artifact_id),
        canonical_artifact_sha256=row.canonical_artifact_sha256,
        canonical_schema_fingerprint=row.canonical_schema_fingerprint,
        configuration_fingerprint=row.configuration_fingerprint,
        algorithm_version=row.algorithm_version,
        result_schema_version=row.result_schema_version,
        profile_identity_fingerprint=row.profile_identity_fingerprint,
        profile_json=row.profile_json,
        profile_result_sha256=row.profile_result_sha256,
        profile_byte_size=int(row.profile_byte_size),
        created_at_utc=ensure_utc_datetime(row.created_at_utc),
    )


def lookup_profile_by_identity_tx(
    session_factory: DbSessionFactory,
    *,
    identity_fingerprint: str,
) -> ProfilingRecord | None:
    try:
        with session_factory() as session:
            row = session.scalar(
                select(ProfilingRecordORM).where(
                    ProfilingRecordORM.profile_identity_fingerprint == identity_fingerprint
                )
            )
            return _to_profile_record(row) if row is not None else None
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Profiling metadata database is unavailable.",
            internal_detail=type(exc).__name__,
        ) from exc


def insert_profile_record_tx(
    session_factory: DbSessionFactory,
    *,
    record: ProfilingRecord,
) -> tuple[ProfilingRecord, bool]:
    try:
        with session_scope(session_factory) as session:
            mat_row = session.get(ConnectorMaterializationORM, str(record.materialization_id))
            if (
                mat_row is None
                or mat_row.status != "succeeded"
                or mat_row.dataset_id != str(record.dataset_id)
                or mat_row.source_snapshot_id != str(record.source_snapshot_id)
                or mat_row.derived_artifact_id != str(record.canonical_artifact_id)
            ):
                raise DataIntegrityError(
                    "Profile record ownership disagrees with committed materialization."
                )

            existing = session.scalar(
                select(ProfilingRecordORM).where(
                    ProfilingRecordORM.profile_identity_fingerprint
                    == record.profile_identity_fingerprint
                )
            )
            if existing is not None:
                return _to_profile_record(existing), False

            row = ProfilingRecordORM(
                id=str(record.id),
                dataset_id=str(record.dataset_id),
                source_snapshot_id=str(record.source_snapshot_id),
                materialization_id=str(record.materialization_id),
                canonical_artifact_id=str(record.canonical_artifact_id),
                canonical_artifact_sha256=record.canonical_artifact_sha256,
                canonical_schema_fingerprint=record.canonical_schema_fingerprint,
                configuration_fingerprint=record.configuration_fingerprint,
                algorithm_version=record.algorithm_version,
                result_schema_version=record.result_schema_version,
                profile_identity_fingerprint=record.profile_identity_fingerprint,
                profile_json=record.profile_json,
                profile_result_sha256=record.profile_result_sha256,
                profile_byte_size=record.profile_byte_size,
                created_at_utc=ensure_utc_datetime(record.created_at_utc),
            )
            session.add(row)
            session.flush()
            return _to_profile_record(row), True
    except DataIntegrityError:
        raise
    except IntegrityError as exc:
        raise StateConflictError(
            "Profile identity or ownership conflicts with persisted metadata.",
            internal_detail=type(exc).__name__,
        ) from exc
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Profile record could not be persisted.",
            internal_detail=type(exc).__name__,
        ) from exc


def get_profile_record_tx(
    session_factory: DbSessionFactory,
    *,
    profile_id: ProfileId,
) -> ProfilingRecord | None:
    try:
        with session_factory() as session:
            row = session.get(ProfilingRecordORM, str(profile_id))
            return _to_profile_record(row) if row is not None else None
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Profiling metadata database is unavailable.",
            internal_detail=type(exc).__name__,
        ) from exc


def list_profile_summaries_tx(
    session_factory: DbSessionFactory,
    *,
    materialization_id: MaterializationId,
    limit: int,
    cursor_created_at: dt.datetime | None = None,
    cursor_id: str | None = None,
) -> tuple[ProfilingRecord, ...]:
    try:
        with session_factory() as session:
            stmt = select(ProfilingRecordORM).where(
                ProfilingRecordORM.materialization_id == str(materialization_id)
            )
            if cursor_created_at is not None and cursor_id is not None:
                stmt = stmt.where(
                    (ProfilingRecordORM.created_at_utc < ensure_utc_datetime(cursor_created_at))
                    | (
                        (
                            ProfilingRecordORM.created_at_utc
                            == ensure_utc_datetime(cursor_created_at)
                        )
                        & (ProfilingRecordORM.id < cursor_id)
                    )
                )
            stmt = stmt.order_by(
                ProfilingRecordORM.created_at_utc.desc(),
                ProfilingRecordORM.id.desc(),
            ).limit(limit)
            return tuple(_to_profile_record(row) for row in session.scalars(stmt).all())
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Profiling metadata database is unavailable.",
            internal_detail=type(exc).__name__,
        ) from exc


def _strict_persisted_json_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in pairs:
        if key in out:
            raise ValueError("Duplicate JSON object key.")
        out[key] = value
    return out


def _reject_non_finite_constant(token: str) -> Any:
    raise ValueError(f"Non-finite JSON constant: {token}")


def validate_persisted_profile_integrity(record: ProfilingRecord) -> dict[str, Any]:
    raw = record.profile_json.encode("utf-8")
    if len(raw) != record.profile_byte_size:
        raise ProfileIntegrityFailedError(
            "Persisted profile byte size is inconsistent.",
            context={"profile_id": str(record.id)},
        )
    digest = hashlib.sha256(raw).hexdigest()
    if digest != record.profile_result_sha256:
        raise ProfileIntegrityFailedError(
            "Persisted profile digest is inconsistent.",
            context={"profile_id": str(record.id)},
        )
    try:
        payload = json.loads(
            record.profile_json,
            object_pairs_hook=_strict_persisted_json_pairs,
            parse_constant=_reject_non_finite_constant,
        )
    except (json.JSONDecodeError, ValueError) as exc:
        raise ProfileIntegrityFailedError(
            "Persisted profile JSON is invalid.",
            context={"profile_id": str(record.id)},
        ) from exc
    if not isinstance(payload, dict):
        raise ProfileIntegrityFailedError(
            "Persisted profile JSON has an invalid structure.",
            context={"profile_id": str(record.id)},
        )
    return payload
