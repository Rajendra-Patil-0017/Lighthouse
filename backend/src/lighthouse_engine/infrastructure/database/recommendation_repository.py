"""SQLite persistence and integrity verification for immutable recommendation sets."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from collections.abc import Callable, Mapping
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
    RecommendationSetId,
    SnapshotId,
)
from lighthouse_engine.domain.models import ensure_utc_datetime
from lighthouse_engine.domain.quality import QualityMetricScope, QualityPopulation
from lighthouse_engine.domain.recommendations import (
    RECOMMENDATION_ENGINE_VERSION,
    RECOMMENDATION_REGISTRY_VERSION,
    RECOMMENDATION_RESULT_SCHEMA_VERSION,
    RecommendationClassification,
    RecommendationConfiguration,
    RecommendationIdentity,
    RecommendationItem,
    RecommendationReadiness,
    RecommendationRuleCode,
    RecommendationScope,
    RecommendationSetResult,
    RecommendationSummary,
    SupportingMetricEvidence,
    _scan_no_forbidden_keys,
)
from lighthouse_engine.domain.transformations import (
    TransformationConfiguration,
    TransformationOperationId,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    ServiceUnavailableError,
    StateConflictError,
)
from lighthouse_engine.infrastructure.database.engine import DbSessionFactory, session_scope
from lighthouse_engine.infrastructure.database.models import (
    ConnectorMaterializationORM,
    DeletionOperationORM,
    ProfilingRecordORM,
    QualityAssessmentRecordORM,
    RecommendationSetRecordORM,
)

TERMINAL_DELETION_STATUSES: tuple[str, ...] = ("completed", "rolled_back")


@dataclass(frozen=True, slots=True)
class RecommendationSetSummaryRecord:
    """Lightweight persisted recommendation-set metadata omitting payload JSON."""

    id: RecommendationSetId
    dataset_id: DatasetId
    source_snapshot_id: SnapshotId
    materialization_id: MaterializationId
    canonical_artifact_id: ArtifactId
    profile_id: ProfileId
    assessment_id: AssessmentId | None
    canonical_artifact_sha256: str
    canonical_schema_fingerprint: str
    profile_identity_fingerprint: str
    profile_result_sha256: str
    profiling_configuration_fingerprint: str
    profiling_algorithm_version: str
    profiling_result_schema_version: str
    assessment_identity_fingerprint: str | None
    assessment_result_sha256: str | None
    config_version: str
    configuration_fingerprint: str
    registry_version: str
    engine_version: str
    result_schema_version: str
    evidence_trust_boundary: str
    set_identity_fingerprint: str
    total_recommendations: int
    executable_count: int
    advisory_count: int
    safety_warning_count: int
    prerequisite_required_count: int
    insufficient_evidence_count: int
    linked_failed_rule_count: int
    truncated_by_limit: bool
    recommendation_result_sha256: str
    recommendation_byte_size: int
    created_at_utc: dt.datetime


@dataclass(frozen=True, slots=True)
class RecommendationSetRecord:
    """Complete immutable persisted recommendation-set record."""

    id: RecommendationSetId
    dataset_id: DatasetId
    source_snapshot_id: SnapshotId
    materialization_id: MaterializationId
    canonical_artifact_id: ArtifactId
    profile_id: ProfileId
    assessment_id: AssessmentId | None
    canonical_artifact_sha256: str
    canonical_schema_fingerprint: str
    profile_identity_fingerprint: str
    profile_result_sha256: str
    profiling_configuration_fingerprint: str
    profiling_algorithm_version: str
    profiling_result_schema_version: str
    assessment_identity_fingerprint: str | None
    assessment_result_sha256: str | None
    config_version: str
    configuration_fingerprint: str
    configuration_json: str
    registry_version: str
    engine_version: str
    result_schema_version: str
    evidence_trust_boundary: str
    set_identity_fingerprint: str
    total_recommendations: int
    executable_count: int
    advisory_count: int
    safety_warning_count: int
    prerequisite_required_count: int
    insufficient_evidence_count: int
    linked_failed_rule_count: int
    truncated_by_limit: bool
    recommendation_json: str
    recommendation_result_sha256: str
    recommendation_byte_size: int
    created_at_utc: dt.datetime

    def to_summary(self) -> RecommendationSetSummaryRecord:
        """Project this complete record to its bounded summary metadata view."""
        return RecommendationSetSummaryRecord(
            id=self.id,
            dataset_id=self.dataset_id,
            source_snapshot_id=self.source_snapshot_id,
            materialization_id=self.materialization_id,
            canonical_artifact_id=self.canonical_artifact_id,
            profile_id=self.profile_id,
            assessment_id=self.assessment_id,
            canonical_artifact_sha256=self.canonical_artifact_sha256,
            canonical_schema_fingerprint=self.canonical_schema_fingerprint,
            profile_identity_fingerprint=self.profile_identity_fingerprint,
            profile_result_sha256=self.profile_result_sha256,
            profiling_configuration_fingerprint=self.profiling_configuration_fingerprint,
            profiling_algorithm_version=self.profiling_algorithm_version,
            profiling_result_schema_version=self.profiling_result_schema_version,
            assessment_identity_fingerprint=self.assessment_identity_fingerprint,
            assessment_result_sha256=self.assessment_result_sha256,
            config_version=self.config_version,
            configuration_fingerprint=self.configuration_fingerprint,
            registry_version=self.registry_version,
            engine_version=self.engine_version,
            result_schema_version=self.result_schema_version,
            evidence_trust_boundary=self.evidence_trust_boundary,
            set_identity_fingerprint=self.set_identity_fingerprint,
            total_recommendations=self.total_recommendations,
            executable_count=self.executable_count,
            advisory_count=self.advisory_count,
            safety_warning_count=self.safety_warning_count,
            prerequisite_required_count=self.prerequisite_required_count,
            insufficient_evidence_count=self.insufficient_evidence_count,
            linked_failed_rule_count=self.linked_failed_rule_count,
            truncated_by_limit=self.truncated_by_limit,
            recommendation_result_sha256=self.recommendation_result_sha256,
            recommendation_byte_size=self.recommendation_byte_size,
            created_at_utc=self.created_at_utc,
        )


def canonical_recommendation_config_bytes(config: RecommendationConfiguration) -> bytes:
    """Serialize RecommendationConfiguration deterministically as compact UTF-8 JSON."""
    encoded = json.dumps(
        config.to_canonical_dict(),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    )
    return encoded.encode("utf-8")


def _to_recommendation_record(row: RecommendationSetRecordORM) -> RecommendationSetRecord:
    return RecommendationSetRecord(
        id=RecommendationSetId(row.id),
        dataset_id=DatasetId(row.dataset_id),
        source_snapshot_id=SnapshotId(row.source_snapshot_id),
        materialization_id=MaterializationId(row.materialization_id),
        canonical_artifact_id=ArtifactId(row.canonical_artifact_id),
        profile_id=ProfileId(row.profile_id),
        assessment_id=AssessmentId(row.assessment_id) if row.assessment_id is not None else None,
        canonical_artifact_sha256=row.canonical_artifact_sha256,
        canonical_schema_fingerprint=row.canonical_schema_fingerprint,
        profile_identity_fingerprint=row.profile_identity_fingerprint,
        profile_result_sha256=row.profile_result_sha256,
        profiling_configuration_fingerprint=row.profiling_configuration_fingerprint,
        profiling_algorithm_version=row.profiling_algorithm_version,
        profiling_result_schema_version=row.profiling_result_schema_version,
        assessment_identity_fingerprint=row.assessment_identity_fingerprint,
        assessment_result_sha256=row.assessment_result_sha256,
        config_version=row.config_version,
        configuration_fingerprint=row.configuration_fingerprint,
        configuration_json=row.configuration_json,
        registry_version=row.registry_version,
        engine_version=row.engine_version,
        result_schema_version=row.result_schema_version,
        evidence_trust_boundary=row.evidence_trust_boundary,
        set_identity_fingerprint=row.set_identity_fingerprint,
        total_recommendations=int(row.total_recommendations),
        executable_count=int(row.executable_count),
        advisory_count=int(row.advisory_count),
        safety_warning_count=int(row.safety_warning_count),
        prerequisite_required_count=int(row.prerequisite_required_count),
        insufficient_evidence_count=int(row.insufficient_evidence_count),
        linked_failed_rule_count=int(row.linked_failed_rule_count),
        truncated_by_limit=bool(row.truncated_by_limit),
        recommendation_json=row.recommendation_json,
        recommendation_result_sha256=row.recommendation_result_sha256,
        recommendation_byte_size=int(row.recommendation_byte_size),
        created_at_utc=ensure_utc_datetime(row.created_at_utc),
    )


def _row_to_summary(row: Any) -> RecommendationSetSummaryRecord:
    raw_aid = row.assessment_id
    return RecommendationSetSummaryRecord(
        id=RecommendationSetId(str(row.id)),
        dataset_id=DatasetId(str(row.dataset_id)),
        source_snapshot_id=SnapshotId(str(row.source_snapshot_id)),
        materialization_id=MaterializationId(str(row.materialization_id)),
        canonical_artifact_id=ArtifactId(str(row.canonical_artifact_id)),
        profile_id=ProfileId(str(row.profile_id)),
        assessment_id=AssessmentId(str(raw_aid)) if raw_aid is not None else None,
        canonical_artifact_sha256=str(row.canonical_artifact_sha256),
        canonical_schema_fingerprint=str(row.canonical_schema_fingerprint),
        profile_identity_fingerprint=str(row.profile_identity_fingerprint),
        profile_result_sha256=str(row.profile_result_sha256),
        profiling_configuration_fingerprint=str(row.profiling_configuration_fingerprint),
        profiling_algorithm_version=str(row.profiling_algorithm_version),
        profiling_result_schema_version=str(row.profiling_result_schema_version),
        assessment_identity_fingerprint=(
            str(row.assessment_identity_fingerprint)
            if row.assessment_identity_fingerprint is not None
            else None
        ),
        assessment_result_sha256=(
            str(row.assessment_result_sha256) if row.assessment_result_sha256 is not None else None
        ),
        config_version=str(row.config_version),
        configuration_fingerprint=str(row.configuration_fingerprint),
        registry_version=str(row.registry_version),
        engine_version=str(row.engine_version),
        result_schema_version=str(row.result_schema_version),
        evidence_trust_boundary=str(row.evidence_trust_boundary),
        set_identity_fingerprint=str(row.set_identity_fingerprint),
        total_recommendations=int(row.total_recommendations),
        executable_count=int(row.executable_count),
        advisory_count=int(row.advisory_count),
        safety_warning_count=int(row.safety_warning_count),
        prerequisite_required_count=int(row.prerequisite_required_count),
        insufficient_evidence_count=int(row.insufficient_evidence_count),
        linked_failed_rule_count=int(row.linked_failed_rule_count),
        truncated_by_limit=bool(row.truncated_by_limit),
        recommendation_result_sha256=str(row.recommendation_result_sha256),
        recommendation_byte_size=int(row.recommendation_byte_size),
        created_at_utc=ensure_utc_datetime(row.created_at_utc),
    )


def lookup_recommendation_set_by_identity_tx(
    session_factory: DbSessionFactory,
    *,
    set_identity_fingerprint: str,
) -> RecommendationSetRecord | None:
    """Look up an exact persisted recommendation set by deterministic identity fingerprint."""
    try:
        with session_factory() as session:
            row = session.scalar(
                select(RecommendationSetRecordORM).where(
                    RecommendationSetRecordORM.set_identity_fingerprint == set_identity_fingerprint
                )
            )
            return _to_recommendation_record(row) if row is not None else None
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Recommendation metadata database is unavailable.",
            internal_detail=type(exc).__name__,
        ) from exc


def get_recommendation_set_record_tx(
    session_factory: DbSessionFactory,
    *,
    recommendation_set_id: RecommendationSetId,
) -> RecommendationSetRecord | None:
    """Retrieve one persisted recommendation set by primary identifier."""
    try:
        with session_factory() as session:
            row = session.get(RecommendationSetRecordORM, str(recommendation_set_id))
            return _to_recommendation_record(row) if row is not None else None
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Recommendation metadata database is unavailable.",
            internal_detail=type(exc).__name__,
        ) from exc


def list_recommendation_set_summaries_tx(
    session_factory: DbSessionFactory,
    *,
    profile_id: ProfileId | None = None,
    materialization_id: MaterializationId | None = None,
    limit: int,
    cursor_created_at: dt.datetime | None = None,
    cursor_id: str | None = None,
) -> tuple[RecommendationSetSummaryRecord, ...]:
    """List keyset-paginated recommendation summaries without reading JSON blobs."""
    if (profile_id is None) == (materialization_id is None):
        raise ValueError("Provide exactly one of profile_id or materialization_id.")
    try:
        with session_factory() as session:
            cols = (
                RecommendationSetRecordORM.id,
                RecommendationSetRecordORM.dataset_id,
                RecommendationSetRecordORM.source_snapshot_id,
                RecommendationSetRecordORM.materialization_id,
                RecommendationSetRecordORM.canonical_artifact_id,
                RecommendationSetRecordORM.profile_id,
                RecommendationSetRecordORM.assessment_id,
                RecommendationSetRecordORM.canonical_artifact_sha256,
                RecommendationSetRecordORM.canonical_schema_fingerprint,
                RecommendationSetRecordORM.profile_identity_fingerprint,
                RecommendationSetRecordORM.profile_result_sha256,
                RecommendationSetRecordORM.profiling_configuration_fingerprint,
                RecommendationSetRecordORM.profiling_algorithm_version,
                RecommendationSetRecordORM.profiling_result_schema_version,
                RecommendationSetRecordORM.assessment_identity_fingerprint,
                RecommendationSetRecordORM.assessment_result_sha256,
                RecommendationSetRecordORM.config_version,
                RecommendationSetRecordORM.configuration_fingerprint,
                RecommendationSetRecordORM.registry_version,
                RecommendationSetRecordORM.engine_version,
                RecommendationSetRecordORM.result_schema_version,
                RecommendationSetRecordORM.evidence_trust_boundary,
                RecommendationSetRecordORM.set_identity_fingerprint,
                RecommendationSetRecordORM.total_recommendations,
                RecommendationSetRecordORM.executable_count,
                RecommendationSetRecordORM.advisory_count,
                RecommendationSetRecordORM.safety_warning_count,
                RecommendationSetRecordORM.prerequisite_required_count,
                RecommendationSetRecordORM.insufficient_evidence_count,
                RecommendationSetRecordORM.linked_failed_rule_count,
                RecommendationSetRecordORM.truncated_by_limit,
                RecommendationSetRecordORM.recommendation_result_sha256,
                RecommendationSetRecordORM.recommendation_byte_size,
                RecommendationSetRecordORM.created_at_utc,
            )
            stmt = select(*cols)
            if profile_id is not None:
                stmt = stmt.where(RecommendationSetRecordORM.profile_id == str(profile_id))
            else:
                stmt = stmt.where(
                    RecommendationSetRecordORM.materialization_id == str(materialization_id)
                )
            if cursor_created_at is not None and cursor_id is not None:
                ts_utc = ensure_utc_datetime(cursor_created_at)
                stmt = stmt.where(
                    (RecommendationSetRecordORM.created_at_utc < ts_utc)
                    | (
                        (RecommendationSetRecordORM.created_at_utc == ts_utc)
                        & (RecommendationSetRecordORM.id < cursor_id)
                    )
                )
            stmt = stmt.order_by(
                RecommendationSetRecordORM.created_at_utc.desc(),
                RecommendationSetRecordORM.id.desc(),
            ).limit(limit)
            return tuple(_row_to_summary(row) for row in session.execute(stmt).all())
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Recommendation metadata database is unavailable.",
            internal_detail=type(exc).__name__,
        ) from exc


def insert_recommendation_set_record_tx(
    session_factory: DbSessionFactory,
    *,
    record: RecommendationSetRecord,
    before_commit_hook: Callable[[str], None] | None = None,
) -> tuple[RecommendationSetRecord, bool]:
    """Insert an immutable recommendation set atomically with strict ownership/deletion checks."""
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
                or prof_row.algorithm_version != record.profiling_algorithm_version
                or prof_row.result_schema_version != record.profiling_result_schema_version
            ):
                raise DataIntegrityError(
                    "Recommendation set ownership disagrees with persisted profile metadata."
                )

            mat_row = session.get(ConnectorMaterializationORM, str(record.materialization_id))
            if (
                mat_row is None
                or mat_row.status != "succeeded"
                or mat_row.dataset_id != str(record.dataset_id)
                or mat_row.source_snapshot_id != str(record.source_snapshot_id)
                or mat_row.derived_artifact_id != str(record.canonical_artifact_id)
                or mat_row.derived_sha256_hex != record.canonical_artifact_sha256
                or mat_row.schema_fingerprint != record.canonical_schema_fingerprint
            ):
                raise DataIntegrityError(
                    "Recommendation set ownership disagrees with committed materialization."
                )

            if record.assessment_id is not None:
                qa_row = session.get(QualityAssessmentRecordORM, str(record.assessment_id))
                if (
                    qa_row is None
                    or qa_row.dataset_id != str(record.dataset_id)
                    or qa_row.source_snapshot_id != str(record.source_snapshot_id)
                    or qa_row.materialization_id != str(record.materialization_id)
                    or qa_row.canonical_artifact_id != str(record.canonical_artifact_id)
                    or qa_row.profile_id != str(record.profile_id)
                    or qa_row.assessment_identity_fingerprint
                    != record.assessment_identity_fingerprint
                    or qa_row.assessment_result_sha256 != record.assessment_result_sha256
                ):
                    raise DataIntegrityError(
                        "Recommendation set ownership disagrees with persisted quality assessment."
                    )

            existing = session.scalar(
                select(RecommendationSetRecordORM).where(
                    RecommendationSetRecordORM.set_identity_fingerprint
                    == record.set_identity_fingerprint
                )
            )
            if existing is not None:
                return _to_recommendation_record(existing), False

            row = RecommendationSetRecordORM(
                id=str(record.id),
                dataset_id=str(record.dataset_id),
                source_snapshot_id=str(record.source_snapshot_id),
                materialization_id=str(record.materialization_id),
                canonical_artifact_id=str(record.canonical_artifact_id),
                profile_id=str(record.profile_id),
                assessment_id=str(record.assessment_id) if record.assessment_id else None,
                canonical_artifact_sha256=record.canonical_artifact_sha256,
                canonical_schema_fingerprint=record.canonical_schema_fingerprint,
                profile_identity_fingerprint=record.profile_identity_fingerprint,
                profile_result_sha256=record.profile_result_sha256,
                profiling_configuration_fingerprint=record.profiling_configuration_fingerprint,
                profiling_algorithm_version=record.profiling_algorithm_version,
                profiling_result_schema_version=record.profiling_result_schema_version,
                assessment_identity_fingerprint=record.assessment_identity_fingerprint,
                assessment_result_sha256=record.assessment_result_sha256,
                config_version=record.config_version,
                configuration_fingerprint=record.configuration_fingerprint,
                configuration_json=record.configuration_json,
                registry_version=record.registry_version,
                engine_version=record.engine_version,
                result_schema_version=record.result_schema_version,
                evidence_trust_boundary=record.evidence_trust_boundary,
                set_identity_fingerprint=record.set_identity_fingerprint,
                total_recommendations=record.total_recommendations,
                executable_count=record.executable_count,
                advisory_count=record.advisory_count,
                safety_warning_count=record.safety_warning_count,
                prerequisite_required_count=record.prerequisite_required_count,
                insufficient_evidence_count=record.insufficient_evidence_count,
                linked_failed_rule_count=record.linked_failed_rule_count,
                truncated_by_limit=record.truncated_by_limit,
                recommendation_json=record.recommendation_json,
                recommendation_result_sha256=record.recommendation_result_sha256,
                recommendation_byte_size=record.recommendation_byte_size,
                created_at_utc=ensure_utc_datetime(record.created_at_utc),
            )
            session.add(row)
            session.flush()
            persisted = _to_recommendation_record(row)
            if callable(before_commit_hook):
                before_commit_hook("before_recommendation_commit")
            return persisted, True
    except (DataIntegrityError, StateConflictError):
        raise
    except IntegrityError as exc:
        raise StateConflictError(
            "Recommendation set identity or ownership conflicts with persisted metadata.",
            internal_detail=type(exc).__name__,
        ) from exc
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Recommendation set record could not be persisted.",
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


def _deserialize_recommendation_item(raw: Mapping[str, Any]) -> RecommendationItem:
    raw_metrics = raw.get("supporting_metrics")
    if not isinstance(raw_metrics, list) or not raw_metrics:
        raise ValueError("supporting_metrics must be a non-empty list.")
    metrics: list[SupportingMetricEvidence] = []
    for entry in raw_metrics:
        if not isinstance(entry, Mapping):
            raise ValueError("SupportingMetricEvidence entry must be a JSON object.")
        metrics.append(
            SupportingMetricEvidence(
                metric_id=str(entry["metric_id"]),
                scope=QualityMetricScope(str(entry["scope"])),
                column_name=(
                    str(entry["column_name"]) if entry.get("column_name") is not None else None
                ),
                population=QualityPopulation(str(entry["population"])),
                count_value=entry.get("count_value"),
                numerator=entry.get("numerator"),
                denominator=entry.get("denominator"),
            )
        )
    raw_failed = raw.get("related_failed_rule_ids")
    if not isinstance(raw_failed, list) or any(not isinstance(x, str) for x in raw_failed):
        raise ValueError("related_failed_rule_ids must be a list of strings.")

    raw_op = raw.get("operation")
    op_enum = TransformationOperationId(str(raw_op)) if raw_op is not None else None
    raw_cfg = raw.get("configuration")
    tx_cfg = (
        TransformationConfiguration.from_mapping(raw_cfg) if isinstance(raw_cfg, Mapping) else None
    )
    if raw_cfg is not None and not isinstance(raw_cfg, Mapping):
        raise ValueError("Recommendation configuration must be an object or null.")

    col_name_raw = raw.get("column_name")
    col_ord_raw = raw.get("column_ordinal")
    return RecommendationItem(
        recommendation_id=str(raw["recommendation_id"]),
        rule_code=RecommendationRuleCode(str(raw["rule_code"])),
        classification=RecommendationClassification(str(raw["classification"])),
        readiness=RecommendationReadiness(str(raw["readiness"])),
        operation=op_enum,
        scope=RecommendationScope(str(raw["scope"])),
        column_name=str(col_name_raw) if col_name_raw is not None else None,
        column_ordinal=col_ord_raw if col_ord_raw is not None else None,
        supporting_metrics=tuple(metrics),
        related_failed_rule_ids=tuple(raw_failed),
        explanation=str(raw["explanation"]),
        safety_limitations=str(raw["safety_limitations"]),
        configuration=tx_cfg,
    )


def validate_persisted_recommendation_integrity(
    record: RecommendationSetRecord,
) -> RecommendationSetResult:
    """Verify byte size, SHA-256 digest, configuration consistency, and domain invariants."""
    raw = record.recommendation_json.encode("utf-8")
    if record.recommendation_byte_size < 0 or len(raw) != record.recommendation_byte_size:
        raise DataIntegrityError(
            "Persisted recommendation set byte size is inconsistent.",
            context={"recommendation_set_id": str(record.id)},
        )
    digest = hashlib.sha256(raw).hexdigest()
    if digest != record.recommendation_result_sha256:
        raise DataIntegrityError(
            "Persisted recommendation set digest is inconsistent.",
            context={"recommendation_set_id": str(record.id)},
        )
    try:
        cfg_raw = json.loads(
            record.configuration_json,
            object_pairs_hook=_strict_persisted_json_pairs,
            parse_constant=_reject_non_finite_constant,
        )
        parsed_cfg = RecommendationConfiguration.from_mapping(cfg_raw)
        if canonical_recommendation_config_bytes(parsed_cfg).decode("utf-8") != (
            record.configuration_json
        ):
            raise ValueError("Persisted configuration JSON is not canonical.")

        payload = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_strict_persisted_json_pairs,
            parse_constant=_reject_non_finite_constant,
        )
        if not isinstance(payload, dict):
            raise ValueError("Persisted recommendation payload must be an object.")
        _scan_no_forbidden_keys(payload)

        raw_id = payload["identity"]
        if not isinstance(raw_id, dict):
            raise ValueError("Recommendation identity block is missing.")
        identity = RecommendationIdentity(
            dataset_id=DatasetId(str(raw_id["dataset_id"])),
            materialization_id=MaterializationId(str(raw_id["materialization_id"])),
            canonical_schema_fingerprint=str(raw_id["canonical_schema_fingerprint"]),
            profile_id=ProfileId(str(raw_id["profile_id"])),
            profile_identity_fingerprint=str(raw_id["profile_identity_fingerprint"]),
            profile_result_sha256=str(raw_id["profile_result_sha256"]),
            profiling_algorithm_version=str(raw_id["profiling_algorithm_version"]),
            profiling_result_schema_version=str(raw_id["profiling_result_schema_version"]),
            profiling_configuration_fingerprint=str(raw_id["profiling_configuration_fingerprint"]),
            assessment_id=(
                AssessmentId(str(raw_id["assessment_id"]))
                if raw_id.get("assessment_id") is not None
                else None
            ),
            assessment_identity_fingerprint=(
                str(raw_id["assessment_identity_fingerprint"])
                if raw_id.get("assessment_identity_fingerprint") is not None
                else None
            ),
            assessment_result_sha256=(
                str(raw_id["assessment_result_sha256"])
                if raw_id.get("assessment_result_sha256") is not None
                else None
            ),
            recommendation_configuration_fingerprint=str(
                raw_id["recommendation_configuration_fingerprint"]
            ),
            registry_version=str(raw_id["registry_version"]),
            engine_version=str(raw_id["engine_version"]),
            result_schema_version=str(raw_id["result_schema_version"]),
        )
        raw_sum = payload["summary"]
        if not isinstance(raw_sum, dict):
            raise ValueError("Recommendation summary block is missing.")
        summary = RecommendationSummary(
            total_recommendations=int(raw_sum["total_recommendations"]),
            executable_count=int(raw_sum["executable_count"]),
            advisory_count=int(raw_sum["advisory_count"]),
            safety_warning_count=int(raw_sum["safety_warning_count"]),
            prerequisite_required_count=int(raw_sum["prerequisite_required_count"]),
            insufficient_evidence_count=int(raw_sum["insufficient_evidence_count"]),
            linked_failed_rule_count=int(raw_sum["linked_failed_rule_count"]),
            truncated_by_limit=bool(raw_sum["truncated_by_limit"]),
        )
        raw_items = payload["recommendations"]
        if not isinstance(raw_items, list):
            raise ValueError("recommendations must be a list.")
        items = tuple(_deserialize_recommendation_item(entry) for entry in raw_items)
        reconstructed = RecommendationSetResult(
            result_schema_version=str(payload["result_schema_version"]),
            registry_version=str(payload["registry_version"]),
            engine_version=str(payload["engine_version"]),
            config_version=str(payload["config_version"]),
            identity=identity,
            set_identity_fingerprint=str(payload["set_identity_fingerprint"]),
            evidence_trust_boundary=str(payload["evidence_trust_boundary"]),
            summary=summary,
            recommendations=items,
        )
    except Exception as exc:
        raise DataIntegrityError(
            "Persisted recommendation set payload failed strict domain verification.",
            context={"recommendation_set_id": str(record.id)},
        ) from exc

    if (
        reconstructed.result_sha256() != record.recommendation_result_sha256
        or reconstructed.set_identity_fingerprint != record.set_identity_fingerprint
        or identity.fingerprint() != record.set_identity_fingerprint
        or reconstructed.evidence_trust_boundary != "full_storage_and_artifact_verified"
        or reconstructed.registry_version != RECOMMENDATION_REGISTRY_VERSION
        or reconstructed.engine_version != RECOMMENDATION_ENGINE_VERSION
        or reconstructed.result_schema_version != RECOMMENDATION_RESULT_SCHEMA_VERSION
        or parsed_cfg.config_version != record.config_version
        or parsed_cfg.fingerprint() != record.configuration_fingerprint
        or identity.dataset_id != record.dataset_id
        or identity.materialization_id != record.materialization_id
        or identity.canonical_schema_fingerprint != record.canonical_schema_fingerprint
        or identity.profile_id != record.profile_id
        or identity.profile_identity_fingerprint != record.profile_identity_fingerprint
        or identity.profile_result_sha256 != record.profile_result_sha256
        or identity.profiling_algorithm_version != record.profiling_algorithm_version
        or identity.profiling_result_schema_version != record.profiling_result_schema_version
        or identity.profiling_configuration_fingerprint
        != record.profiling_configuration_fingerprint
        or identity.assessment_id != record.assessment_id
        or identity.assessment_identity_fingerprint != record.assessment_identity_fingerprint
        or identity.assessment_result_sha256 != record.assessment_result_sha256
        or summary.total_recommendations != record.total_recommendations
        or summary.executable_count != record.executable_count
        or summary.advisory_count != record.advisory_count
        or summary.safety_warning_count != record.safety_warning_count
        or summary.prerequisite_required_count != record.prerequisite_required_count
        or summary.insufficient_evidence_count != record.insufficient_evidence_count
        or summary.linked_failed_rule_count != record.linked_failed_rule_count
        or summary.truncated_by_limit != record.truncated_by_limit
        or len(items) != record.total_recommendations
    ):
        raise DataIntegrityError(
            "Persisted recommendation set metadata disagrees with verified payload.",
            context={"recommendation_set_id": str(record.id)},
        )

    return reconstructed
