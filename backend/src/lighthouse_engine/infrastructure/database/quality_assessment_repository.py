"""SQLite persistence and integrity verification for immutable quality assessments."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    AssessmentId,
    DatasetId,
    MaterializationId,
    ProfileId,
    SnapshotId,
)
from lighthouse_engine.domain.models import ensure_utc_datetime
from lighthouse_engine.domain.quality import (
    QualityAssessmentConfiguration,
    QualityAssessmentResult,
    QualityEvidenceBundle,
    QualityMetricUnit,
    get_metric_definition,
)
from lighthouse_engine.domain.quality_evaluation import (
    compute_assessment_result_digest,
    deserialize_and_validate_assessment_result,
    validate_quality_assessment_result,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    QualityAssessmentIntegrityFailedError,
    ServiceUnavailableError,
    StateConflictError,
)
from lighthouse_engine.infrastructure.database.engine import DbSessionFactory, session_scope
from lighthouse_engine.infrastructure.database.models import (
    ConnectorMaterializationORM,
    DeletionOperationORM,
    ProfilingRecordORM,
    QualityAssessmentRecordORM,
)

TERMINAL_DELETION_STATUSES: tuple[str, ...] = ("completed", "rolled_back")


@dataclass(frozen=True, slots=True)
class QualityAssessmentSummaryRecord:
    """Lightweight persisted assessment metadata omitting multi-MB JSON payload columns."""

    id: AssessmentId
    dataset_id: DatasetId
    source_snapshot_id: SnapshotId
    materialization_id: MaterializationId
    canonical_artifact_id: ArtifactId
    profile_id: ProfileId
    profile_identity_fingerprint: str
    profile_result_sha256: str
    canonical_artifact_sha256: str
    canonical_schema_fingerprint: str
    profiling_configuration_fingerprint: str
    assessment_config_version: str
    assessment_configuration_fingerprint: str
    metric_registry_version: str
    algorithm_version: str
    result_schema_version: str
    evidence_trust_boundary: str
    assessment_identity_fingerprint: str
    overall_outcome: str
    is_observation_only: bool
    total_configured_rules: int
    passed_rules: int
    failed_rules: int
    unevaluated_rules: int
    critical_failed_rules: int
    critical_unevaluated_rules: int
    observation_count: int
    assessment_result_sha256: str
    assessment_byte_size: int
    created_at_utc: dt.datetime


@dataclass(frozen=True, slots=True)
class QualityAssessmentRecord:
    """Complete immutable persisted quality assessment record."""

    id: AssessmentId
    dataset_id: DatasetId
    source_snapshot_id: SnapshotId
    materialization_id: MaterializationId
    canonical_artifact_id: ArtifactId
    profile_id: ProfileId
    profile_identity_fingerprint: str
    profile_result_sha256: str
    canonical_artifact_sha256: str
    canonical_schema_fingerprint: str
    profiling_configuration_fingerprint: str
    assessment_config_version: str
    assessment_configuration_fingerprint: str
    metric_registry_version: str
    algorithm_version: str
    result_schema_version: str
    evidence_trust_boundary: str
    assessment_identity_fingerprint: str
    configuration_json: str
    overall_outcome: str
    is_observation_only: bool
    total_configured_rules: int
    passed_rules: int
    failed_rules: int
    unevaluated_rules: int
    critical_failed_rules: int
    critical_unevaluated_rules: int
    observation_count: int
    assessment_json: str
    assessment_result_sha256: str
    assessment_byte_size: int
    created_at_utc: dt.datetime

    def to_summary(self) -> QualityAssessmentSummaryRecord:
        """Project this complete record to its bounded summary metadata view."""
        return QualityAssessmentSummaryRecord(
            id=self.id,
            dataset_id=self.dataset_id,
            source_snapshot_id=self.source_snapshot_id,
            materialization_id=self.materialization_id,
            canonical_artifact_id=self.canonical_artifact_id,
            profile_id=self.profile_id,
            profile_identity_fingerprint=self.profile_identity_fingerprint,
            profile_result_sha256=self.profile_result_sha256,
            canonical_artifact_sha256=self.canonical_artifact_sha256,
            canonical_schema_fingerprint=self.canonical_schema_fingerprint,
            profiling_configuration_fingerprint=self.profiling_configuration_fingerprint,
            assessment_config_version=self.assessment_config_version,
            assessment_configuration_fingerprint=self.assessment_configuration_fingerprint,
            metric_registry_version=self.metric_registry_version,
            algorithm_version=self.algorithm_version,
            result_schema_version=self.result_schema_version,
            evidence_trust_boundary=self.evidence_trust_boundary,
            assessment_identity_fingerprint=self.assessment_identity_fingerprint,
            overall_outcome=self.overall_outcome,
            is_observation_only=self.is_observation_only,
            total_configured_rules=self.total_configured_rules,
            passed_rules=self.passed_rules,
            failed_rules=self.failed_rules,
            unevaluated_rules=self.unevaluated_rules,
            critical_failed_rules=self.critical_failed_rules,
            critical_unevaluated_rules=self.critical_unevaluated_rules,
            observation_count=self.observation_count,
            assessment_result_sha256=self.assessment_result_sha256,
            assessment_byte_size=self.assessment_byte_size,
            created_at_utc=self.created_at_utc,
        )


def canonical_assessment_config_bytes(config: QualityAssessmentConfiguration) -> bytes:
    """Serialize QualityAssessmentConfiguration deterministically as compact UTF-8 JSON."""
    encoded = json.dumps(
        config.to_canonical_dict(),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    )
    return encoded.encode("utf-8")


def _to_assessment_record(row: QualityAssessmentRecordORM) -> QualityAssessmentRecord:
    return QualityAssessmentRecord(
        id=AssessmentId(row.id),
        dataset_id=DatasetId(row.dataset_id),
        source_snapshot_id=SnapshotId(row.source_snapshot_id),
        materialization_id=MaterializationId(row.materialization_id),
        canonical_artifact_id=ArtifactId(row.canonical_artifact_id),
        profile_id=ProfileId(row.profile_id),
        profile_identity_fingerprint=row.profile_identity_fingerprint,
        profile_result_sha256=row.profile_result_sha256,
        canonical_artifact_sha256=row.canonical_artifact_sha256,
        canonical_schema_fingerprint=row.canonical_schema_fingerprint,
        profiling_configuration_fingerprint=row.profiling_configuration_fingerprint,
        assessment_config_version=row.assessment_config_version,
        assessment_configuration_fingerprint=row.assessment_configuration_fingerprint,
        metric_registry_version=row.metric_registry_version,
        algorithm_version=row.algorithm_version,
        result_schema_version=row.result_schema_version,
        evidence_trust_boundary=row.evidence_trust_boundary,
        assessment_identity_fingerprint=row.assessment_identity_fingerprint,
        configuration_json=row.configuration_json,
        overall_outcome=row.overall_outcome,
        is_observation_only=bool(row.is_observation_only),
        total_configured_rules=int(row.total_configured_rules),
        passed_rules=int(row.passed_rules),
        failed_rules=int(row.failed_rules),
        unevaluated_rules=int(row.unevaluated_rules),
        critical_failed_rules=int(row.critical_failed_rules),
        critical_unevaluated_rules=int(row.critical_unevaluated_rules),
        observation_count=int(row.observation_count),
        assessment_json=row.assessment_json,
        assessment_result_sha256=row.assessment_result_sha256,
        assessment_byte_size=int(row.assessment_byte_size),
        created_at_utc=ensure_utc_datetime(row.created_at_utc),
    )


def _row_to_summary(row: Any) -> QualityAssessmentSummaryRecord:
    return QualityAssessmentSummaryRecord(
        id=AssessmentId(str(row.id)),
        dataset_id=DatasetId(str(row.dataset_id)),
        source_snapshot_id=SnapshotId(str(row.source_snapshot_id)),
        materialization_id=MaterializationId(str(row.materialization_id)),
        canonical_artifact_id=ArtifactId(str(row.canonical_artifact_id)),
        profile_id=ProfileId(str(row.profile_id)),
        profile_identity_fingerprint=str(row.profile_identity_fingerprint),
        profile_result_sha256=str(row.profile_result_sha256),
        canonical_artifact_sha256=str(row.canonical_artifact_sha256),
        canonical_schema_fingerprint=str(row.canonical_schema_fingerprint),
        profiling_configuration_fingerprint=str(row.profiling_configuration_fingerprint),
        assessment_config_version=str(row.assessment_config_version),
        assessment_configuration_fingerprint=str(row.assessment_configuration_fingerprint),
        metric_registry_version=str(row.metric_registry_version),
        algorithm_version=str(row.algorithm_version),
        result_schema_version=str(row.result_schema_version),
        evidence_trust_boundary=str(row.evidence_trust_boundary),
        assessment_identity_fingerprint=str(row.assessment_identity_fingerprint),
        overall_outcome=str(row.overall_outcome),
        is_observation_only=bool(row.is_observation_only),
        total_configured_rules=int(row.total_configured_rules),
        passed_rules=int(row.passed_rules),
        failed_rules=int(row.failed_rules),
        unevaluated_rules=int(row.unevaluated_rules),
        critical_failed_rules=int(row.critical_failed_rules),
        critical_unevaluated_rules=int(row.critical_unevaluated_rules),
        observation_count=int(row.observation_count),
        assessment_result_sha256=str(row.assessment_result_sha256),
        assessment_byte_size=int(row.assessment_byte_size),
        created_at_utc=ensure_utc_datetime(row.created_at_utc),
    )


def lookup_quality_assessment_by_identity_tx(
    session_factory: DbSessionFactory,
    *,
    identity_fingerprint: str,
) -> QualityAssessmentRecord | None:
    """Look up an exact persisted quality assessment by identity fingerprint."""
    try:
        with session_factory() as session:
            row = session.scalar(
                select(QualityAssessmentRecordORM).where(
                    QualityAssessmentRecordORM.assessment_identity_fingerprint
                    == identity_fingerprint
                )
            )
            return _to_assessment_record(row) if row is not None else None
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Quality assessment metadata database is unavailable.",
            internal_detail=type(exc).__name__,
        ) from exc


def get_quality_assessment_record_tx(
    session_factory: DbSessionFactory,
    *,
    assessment_id: AssessmentId,
) -> QualityAssessmentRecord | None:
    """Retrieve one persisted quality assessment record by primary identifier."""
    try:
        with session_factory() as session:
            row = session.get(QualityAssessmentRecordORM, str(assessment_id))
            return _to_assessment_record(row) if row is not None else None
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Quality assessment metadata database is unavailable.",
            internal_detail=type(exc).__name__,
        ) from exc


def list_quality_assessment_summaries_tx(
    session_factory: DbSessionFactory,
    *,
    profile_id: ProfileId,
    limit: int,
    cursor_created_at: dt.datetime | None = None,
    cursor_id: str | None = None,
) -> tuple[QualityAssessmentSummaryRecord, ...]:
    """List bounded lightweight assessment summaries for one profile without reading JSON blobs."""
    try:
        with session_factory() as session:
            cols = (
                QualityAssessmentRecordORM.id,
                QualityAssessmentRecordORM.dataset_id,
                QualityAssessmentRecordORM.source_snapshot_id,
                QualityAssessmentRecordORM.materialization_id,
                QualityAssessmentRecordORM.canonical_artifact_id,
                QualityAssessmentRecordORM.profile_id,
                QualityAssessmentRecordORM.profile_identity_fingerprint,
                QualityAssessmentRecordORM.profile_result_sha256,
                QualityAssessmentRecordORM.canonical_artifact_sha256,
                QualityAssessmentRecordORM.canonical_schema_fingerprint,
                QualityAssessmentRecordORM.profiling_configuration_fingerprint,
                QualityAssessmentRecordORM.assessment_config_version,
                QualityAssessmentRecordORM.assessment_configuration_fingerprint,
                QualityAssessmentRecordORM.metric_registry_version,
                QualityAssessmentRecordORM.algorithm_version,
                QualityAssessmentRecordORM.result_schema_version,
                QualityAssessmentRecordORM.evidence_trust_boundary,
                QualityAssessmentRecordORM.assessment_identity_fingerprint,
                QualityAssessmentRecordORM.overall_outcome,
                QualityAssessmentRecordORM.is_observation_only,
                QualityAssessmentRecordORM.total_configured_rules,
                QualityAssessmentRecordORM.passed_rules,
                QualityAssessmentRecordORM.failed_rules,
                QualityAssessmentRecordORM.unevaluated_rules,
                QualityAssessmentRecordORM.critical_failed_rules,
                QualityAssessmentRecordORM.critical_unevaluated_rules,
                QualityAssessmentRecordORM.observation_count,
                QualityAssessmentRecordORM.assessment_result_sha256,
                QualityAssessmentRecordORM.assessment_byte_size,
                QualityAssessmentRecordORM.created_at_utc,
            )
            stmt = select(*cols).where(QualityAssessmentRecordORM.profile_id == str(profile_id))
            if cursor_created_at is not None and cursor_id is not None:
                ts_utc = ensure_utc_datetime(cursor_created_at)
                stmt = stmt.where(
                    (QualityAssessmentRecordORM.created_at_utc < ts_utc)
                    | (
                        (QualityAssessmentRecordORM.created_at_utc == ts_utc)
                        & (QualityAssessmentRecordORM.id < cursor_id)
                    )
                )
            stmt = stmt.order_by(
                QualityAssessmentRecordORM.created_at_utc.desc(),
                QualityAssessmentRecordORM.id.desc(),
            ).limit(limit)
            return tuple(_row_to_summary(row) for row in session.execute(stmt).all())
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Quality assessment metadata database is unavailable.",
            internal_detail=type(exc).__name__,
        ) from exc


def insert_quality_assessment_record_tx(
    session_factory: DbSessionFactory,
    *,
    record: QualityAssessmentRecord,
    before_commit_hook: Callable[[str], None] | None = None,
) -> tuple[QualityAssessmentRecord, bool]:
    """Insert an immutable quality assessment atomically with ownership/deletion checks."""
    try:
        with session_scope(session_factory) as session:
            fk_enabled = session.execute(text("PRAGMA foreign_keys")).scalar_one()
            if int(fk_enabled) != 1:
                raise DataIntegrityError("SQLite foreign_keys enforcement is disabled.")

            active_del = session.scalar(
                select(DeletionOperationORM).where(
                    DeletionOperationORM.dataset_id == str(record.dataset_id),
                    DeletionOperationORM.status.not_in(TERMINAL_DELETION_STATUSES),
                )
            )
            if active_del is not None:
                raise StateConflictError(
                    "Dataset has an active deletion operation.",
                    context={"status": str(active_del.status)},
                )

            prof_row = session.get(ProfilingRecordORM, str(record.profile_id))
            if (
                prof_row is None
                or prof_row.dataset_id != str(record.dataset_id)
                or prof_row.source_snapshot_id != str(record.source_snapshot_id)
                or prof_row.materialization_id != str(record.materialization_id)
                or prof_row.canonical_artifact_id != str(record.canonical_artifact_id)
                or prof_row.profile_identity_fingerprint != record.profile_identity_fingerprint
                or prof_row.profile_result_sha256 != record.profile_result_sha256
                or prof_row.canonical_artifact_sha256 != record.canonical_artifact_sha256
                or prof_row.canonical_schema_fingerprint != record.canonical_schema_fingerprint
                or prof_row.configuration_fingerprint != record.profiling_configuration_fingerprint
            ):
                raise DataIntegrityError(
                    "Quality assessment ownership disagrees with persisted profile metadata."
                )

            mat_row = session.get(ConnectorMaterializationORM, str(record.materialization_id))
            if (
                mat_row is None
                or mat_row.status != "succeeded"
                or mat_row.dataset_id != str(record.dataset_id)
                or mat_row.source_snapshot_id != str(record.source_snapshot_id)
                or mat_row.derived_artifact_id != str(record.canonical_artifact_id)
                or mat_row.derived_sha256_hex != record.canonical_artifact_sha256
            ):
                raise DataIntegrityError(
                    "Quality assessment ownership disagrees with committed materialization."
                )

            existing = session.scalar(
                select(QualityAssessmentRecordORM).where(
                    QualityAssessmentRecordORM.assessment_identity_fingerprint
                    == record.assessment_identity_fingerprint
                )
            )
            if existing is not None:
                return _to_assessment_record(existing), False

            row = QualityAssessmentRecordORM(
                id=str(record.id),
                dataset_id=str(record.dataset_id),
                source_snapshot_id=str(record.source_snapshot_id),
                materialization_id=str(record.materialization_id),
                canonical_artifact_id=str(record.canonical_artifact_id),
                profile_id=str(record.profile_id),
                profile_identity_fingerprint=record.profile_identity_fingerprint,
                profile_result_sha256=record.profile_result_sha256,
                canonical_artifact_sha256=record.canonical_artifact_sha256,
                canonical_schema_fingerprint=record.canonical_schema_fingerprint,
                profiling_configuration_fingerprint=record.profiling_configuration_fingerprint,
                assessment_config_version=record.assessment_config_version,
                assessment_configuration_fingerprint=record.assessment_configuration_fingerprint,
                metric_registry_version=record.metric_registry_version,
                algorithm_version=record.algorithm_version,
                result_schema_version=record.result_schema_version,
                evidence_trust_boundary=record.evidence_trust_boundary,
                assessment_identity_fingerprint=record.assessment_identity_fingerprint,
                configuration_json=record.configuration_json,
                overall_outcome=record.overall_outcome,
                is_observation_only=record.is_observation_only,
                total_configured_rules=record.total_configured_rules,
                passed_rules=record.passed_rules,
                failed_rules=record.failed_rules,
                unevaluated_rules=record.unevaluated_rules,
                critical_failed_rules=record.critical_failed_rules,
                critical_unevaluated_rules=record.critical_unevaluated_rules,
                observation_count=record.observation_count,
                assessment_json=record.assessment_json,
                assessment_result_sha256=record.assessment_result_sha256,
                assessment_byte_size=record.assessment_byte_size,
                created_at_utc=ensure_utc_datetime(record.created_at_utc),
            )
            session.add(row)
            session.flush()
            persisted = _to_assessment_record(row)
            if callable(before_commit_hook):
                before_commit_hook("before_assessment_commit")
            return persisted, True
    except (DataIntegrityError, StateConflictError):
        raise
    except IntegrityError as exc:
        raise StateConflictError(
            "Quality assessment identity or ownership conflicts with persisted metadata.",
            internal_detail=type(exc).__name__,
        ) from exc
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Quality assessment record could not be persisted.",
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


def validate_persisted_assessment_integrity(
    record: QualityAssessmentRecord,
    *,
    evidence: QualityEvidenceBundle | None = None,
) -> QualityAssessmentResult:
    """Verify byte-size, SHA-256 digest, config consistency, and mathematical invariants."""
    raw = record.assessment_json.encode("utf-8")
    if record.assessment_byte_size < 0 or len(raw) != record.assessment_byte_size:
        raise QualityAssessmentIntegrityFailedError(
            "Persisted quality assessment byte size is inconsistent.",
            context={"assessment_id": str(record.id)},
        )
    digest = hashlib.sha256(raw).hexdigest()
    if digest != record.assessment_result_sha256:
        raise QualityAssessmentIntegrityFailedError(
            "Persisted quality assessment digest is inconsistent.",
            context={"assessment_id": str(record.id)},
        )
    try:
        result = deserialize_and_validate_assessment_result(raw)
    except (DataIntegrityError, ValueError, TypeError, KeyError) as exc:
        raise QualityAssessmentIntegrityFailedError(
            "Persisted quality assessment JSON failed strict domain validation.",
            context={"assessment_id": str(record.id)},
        ) from exc

    try:
        cfg_raw = json.loads(
            record.configuration_json,
            object_pairs_hook=_strict_persisted_json_pairs,
            parse_constant=_reject_non_finite_constant,
        )
        if not isinstance(cfg_raw, dict) or not isinstance(cfg_raw.get("expectations"), list):
            raise ValueError("Invalid configuration structure.")
        normalized_exps: list[dict[str, Any]] = []
        for entry in cfg_raw["expectations"]:
            if not isinstance(entry, dict):
                raise ValueError("Invalid expectation entry.")
            item = dict(entry)
            metric_id = item.get("metric_id")
            thresh = item.get("threshold")
            if (
                isinstance(metric_id, str)
                and get_metric_definition(metric_id).unit == QualityMetricUnit.COUNT
                and isinstance(thresh, str)
                and thresh.isascii()
                and thresh.isdigit()
            ):
                item["threshold"] = int(thresh)
            normalized_exps.append(item)
        cfg_norm = {**cfg_raw, "expectations": normalized_exps}
        parsed_config = QualityAssessmentConfiguration.from_mapping(cfg_norm)
        if (
            canonical_assessment_config_bytes(parsed_config).decode("utf-8")
            != record.configuration_json
        ):
            raise ValueError("Persisted configuration JSON is not canonical.")
    except Exception as exc:
        raise QualityAssessmentIntegrityFailedError(
            "Persisted quality assessment configuration JSON is invalid.",
            context={"assessment_id": str(record.id)},
        ) from exc

    recomputed_digest = compute_assessment_result_digest(
        result,
        evidence_trust_boundary=record.evidence_trust_boundary,
    )
    if (
        recomputed_digest != record.assessment_result_sha256
        or record.evidence_trust_boundary != "full_storage_and_artifact_verified"
        or parsed_config.config_version != record.assessment_config_version
        or parsed_config.fingerprint() != record.assessment_configuration_fingerprint
        or result.identity.dataset_id != record.dataset_id
        or result.identity.materialization_id != record.materialization_id
        or result.identity.profile_id != record.profile_id
        or result.identity.profile_identity_fingerprint != record.profile_identity_fingerprint
        or result.identity.profile_result_sha256 != record.profile_result_sha256
        or (
            result.observations.identity.canonical_schema_fingerprint
            != record.canonical_schema_fingerprint
        )
        or (
            result.observations.identity.profiling_configuration_fingerprint
            != record.profiling_configuration_fingerprint
        )
        or (
            result.identity.assessment_configuration_fingerprint
            != record.assessment_configuration_fingerprint
        )
        or result.identity.metric_registry_version != record.metric_registry_version
        or result.identity.algorithm_version != record.algorithm_version
        or result.identity.result_schema_version != record.result_schema_version
        or result.assessment_identity_fingerprint != record.assessment_identity_fingerprint
        or result.overall_outcome != record.overall_outcome
        or (result.total_configured_rules == 0) != record.is_observation_only
        or result.total_configured_rules != record.total_configured_rules
        or result.passed_rules != record.passed_rules
        or result.failed_rules != record.failed_rules
        or result.unevaluated_rules != record.unevaluated_rules
        or result.critical_failed_rules != record.critical_failed_rules
        or result.critical_unevaluated_rules != record.critical_unevaluated_rules
        or len(result.observations.observations) != record.observation_count
        or len(parsed_config.expectations) != len(result.rule_outcomes)
    ):
        raise QualityAssessmentIntegrityFailedError(
            "Persisted quality assessment metadata disagrees with validated payload.",
            context={"assessment_id": str(record.id)},
        )

    for exp, outcome in zip(parsed_config.expectations, result.rule_outcomes, strict=True):
        if (
            exp.rule_id != outcome.rule_id
            or exp.metric_id != outcome.metric_id
            or exp.scope != outcome.scope
            or exp.column_name != outcome.column_name
            or exp.operator != outcome.operator
            or exp.threshold != outcome.expected_threshold
            or exp.severity != outcome.severity
        ):
            raise QualityAssessmentIntegrityFailedError(
                "Persisted quality assessment configuration disagrees with rule outcomes.",
                context={"assessment_id": str(record.id)},
            )

    try:
        validate_quality_assessment_result(
            result,
            evidence=evidence,
            configuration=parsed_config,
        )
    except (DataIntegrityError, ValueError, TypeError, KeyError) as exc:
        raise QualityAssessmentIntegrityFailedError(
            "Persisted quality assessment failed authoritative semantic verification.",
            context={"assessment_id": str(record.id)},
        ) from exc

    return result
