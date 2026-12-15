"""Production quality assessment creation, verified reuse, and bounded retrieval."""

from __future__ import annotations

import asyncio
import datetime as dt
import hashlib
import json
import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from lighthouse_engine.application.datasets import parse_registered_schema_metadata
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.deletion import DeletionOperationStatus
from lighthouse_engine.domain.identifiers import AssessmentId, DatasetId, ProfileId
from lighthouse_engine.domain.profiling import validate_extended_profile_payload_contract
from lighthouse_engine.domain.quality import (
    MeasurementAvailability,
    QualityAssessmentConfiguration,
    QualityAssessmentIdentity,
    QualityAssessmentResult,
    QualityEvidenceIdentity,
    QualityMetricScope,
    QualityObservation,
    QualityRuleOutcome,
    QualitySeverity,
    RuleOutcomeStatus,
    adapt_validated_profile_evidence,
    validate_configuration_against_evidence,
)
from lighthouse_engine.domain.quality_evaluation import (
    canonical_assessment_result_bytes,
    evaluate_quality_assessment,
    format_rule_explanation,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    DeletionInProgressError,
    DeletionRecoveryBlockedError,
    InvalidInputError,
    ProfileIntegrityFailedError,
    QualityAssessmentBusyError,
    QualityAssessmentCancelledError,
    QualityAssessmentIntegrityFailedError,
    QualityAssessmentResourceLimitError,
    ResourceNotFoundError,
    ServiceUnavailableError,
    StateConflictError,
)
from lighthouse_engine.infrastructure.database import (
    DbSessionFactory,
    ProfilingRecord,
    QualityAssessmentRecord,
    QualityAssessmentSummaryRecord,
    canonical_assessment_config_bytes,
    get_active_deletion_for_dataset_tx,
    get_profile_record_tx,
    get_quality_assessment_record_tx,
    has_recovery_blocked_deletion_tx,
    insert_quality_assessment_record_tx,
    list_quality_assessment_summaries_tx,
    lookup_committed_materialization_by_id_tx,
    lookup_quality_assessment_by_identity_tx,
    validate_persisted_assessment_integrity,
    validate_persisted_profile_integrity,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    WorkspaceIngestionLock,
    open_verified_canonical_artifact,
)


@dataclass(frozen=True, slots=True)
class QualityAssessmentExecutionResult:
    """Result returned by manual quality assessment creation or exact reuse."""

    record: QualityAssessmentRecord
    result: QualityAssessmentResult
    reused: bool


@dataclass(frozen=True, slots=True)
class QualityAssessmentHistoryPage:
    """Bounded keyset-paginated quality assessment history page."""

    items: tuple[QualityAssessmentSummaryRecord, ...]
    next_cursor: str | None
    response_budget_limited: bool = False


@dataclass(frozen=True, slots=True)
class QualityAssessmentObservationItem:
    """One serialized observation item returned by paginated observation retrieval."""

    metric_id: str
    scope: str
    column_name: str | None
    population: str
    unit: str
    availability: str
    count_value: int | None
    numerator: int | None
    denominator: int | None
    explanation_code: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize observation item as JSON-safe dictionary."""
        return {
            "metric_id": self.metric_id,
            "scope": self.scope,
            "column_name": self.column_name,
            "population": self.population,
            "unit": self.unit,
            "availability": self.availability,
            "count_value": self.count_value,
            "numerator": self.numerator,
            "denominator": self.denominator,
            "explanation_code": self.explanation_code,
        }


@dataclass(frozen=True, slots=True)
class QualityAssessmentObservationsPage:
    """Bounded paginated observation response backed by verified persisted evidence."""

    record: QualityAssessmentSummaryRecord
    items: tuple[QualityAssessmentObservationItem, ...]
    limit: int
    offset: int
    total_count: int
    unfiltered_total_count: int
    has_more: bool
    next_offset: int | None
    response_budget_limited: bool


@dataclass(frozen=True, slots=True)
class QualityAssessmentRuleOutcomeItem:
    """One serialized rule outcome item returned by paginated outcome retrieval."""

    rule_id: str | None
    metric_id: str
    scope: str
    column_name: str | None
    population: str
    operator: str
    expected_threshold: str
    observed_unit: str
    observed_availability: str
    observed_count_value: int | None
    observed_numerator: int | None
    observed_denominator: int | None
    observed_explanation_code: str
    status: str
    severity: str
    reason_code: str | None
    evidence_profile_id: str
    explanation: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize rule outcome item as JSON-safe dictionary."""
        return {
            "rule_id": self.rule_id,
            "metric_id": self.metric_id,
            "scope": self.scope,
            "column_name": self.column_name,
            "population": self.population,
            "operator": self.operator,
            "expected_threshold": self.expected_threshold,
            "observed_measurement": {
                "unit": self.observed_unit,
                "availability": self.observed_availability,
                "count_value": self.observed_count_value,
                "numerator": self.observed_numerator,
                "denominator": self.observed_denominator,
                "explanation_code": self.observed_explanation_code,
            },
            "status": self.status,
            "severity": self.severity,
            "reason_code": self.reason_code,
            "evidence_profile_id": self.evidence_profile_id,
            "explanation": self.explanation,
        }


@dataclass(frozen=True, slots=True)
class QualityAssessmentOutcomesPage:
    """Bounded paginated rule-outcome response backed by verified persisted evidence."""

    record: QualityAssessmentSummaryRecord
    items: tuple[QualityAssessmentRuleOutcomeItem, ...]
    limit: int
    offset: int
    total_count: int
    unfiltered_total_count: int
    has_more: bool
    next_offset: int | None
    response_budget_limited: bool


def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _assert_dataset_not_deleting(session_factory: DbSessionFactory, dataset_id: DatasetId) -> None:
    active_del = get_active_deletion_for_dataset_tx(session_factory, dataset_id)
    if active_del is not None:
        if active_del.status == DeletionOperationStatus.RECOVERY_BLOCKED:
            raise DeletionRecoveryBlockedError(
                "Dataset has an unresolved deletion recovery operation."
            )
        raise DeletionInProgressError(
            "Dataset quality assessment is unavailable while deletion is active.",
            context={"status": str(active_del.status)},
        )


def _load_and_verify_parent_profile(
    config: AppConfig,
    session_factory: DbSessionFactory,
    *,
    profile_id: ProfileId,
) -> tuple[ProfilingRecord, dict[str, Any], int, tuple[str, ...]]:
    profile_record = get_profile_record_tx(session_factory, profile_id=profile_id)
    if profile_record is None:
        raise ResourceNotFoundError(
            "Requested profile was not found.",
            context={"entity_type": "profile"},
        )
    _assert_dataset_not_deleting(session_factory, profile_record.dataset_id)

    mat = lookup_committed_materialization_by_id_tx(
        session_factory,
        profile_record.materialization_id,
    )
    if mat is None:
        raise StateConflictError(
            "Parent materialization for the requested profile is unavailable.",
            context={"entity_type": "materialization"},
        )
    if mat.status != "succeeded":
        raise StateConflictError(
            "Quality assessments require a succeeded materialization.",
            context={"entity_type": "materialization", "status": mat.status},
        )
    if (
        mat.dataset_id != profile_record.dataset_id
        or mat.source_snapshot_id != profile_record.source_snapshot_id
        or mat.derived_artifact_id != profile_record.canonical_artifact_id
        or mat.derived_sha256_hex != profile_record.canonical_artifact_sha256
        or mat.schema_fingerprint != profile_record.canonical_schema_fingerprint
    ):
        raise ProfileIntegrityFailedError(
            "Persisted profile ownership disagrees with parent materialization.",
            context={"profile_id": str(profile_record.id)},
        )

    profile_payload = validate_persisted_profile_integrity(profile_record)
    parsed_schema = parse_registered_schema_metadata(
        mat,
        max_columns=config.profiling_policy.max_columns,
    )
    column_names = tuple(column.name for column in parsed_schema.columns)
    try:
        validate_extended_profile_payload_contract(
            profile_payload,
            expected_rows=mat.row_count,
            expected_columns=column_names,
            configuration_fingerprint=profile_record.configuration_fingerprint,
        )
    except (DataIntegrityError, KeyError, TypeError, ValueError) as exc:
        raise ProfileIntegrityFailedError(
            "Persisted profile failed closed schema contract verification.",
            context={"profile_id": str(profile_record.id)},
        ) from exc

    return profile_record, profile_payload, mat.row_count, column_names


def _load_verified_assessment_and_result(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    assessment_id: AssessmentId,
) -> tuple[QualityAssessmentRecord, QualityAssessmentResult]:
    if session_factory is None:
        raise ServiceUnavailableError("Metadata database is unavailable.")
    record = get_quality_assessment_record_tx(session_factory, assessment_id=assessment_id)
    if record is None:
        raise ResourceNotFoundError(
            "Requested quality assessment was not found.",
            context={"entity_type": "quality_assessment"},
        )
    _assert_dataset_not_deleting(session_factory, record.dataset_id)

    prof = get_profile_record_tx(session_factory, profile_id=record.profile_id)
    if (
        prof is None
        or prof.dataset_id != record.dataset_id
        or prof.source_snapshot_id != record.source_snapshot_id
        or prof.materialization_id != record.materialization_id
        or prof.canonical_artifact_id != record.canonical_artifact_id
        or prof.profile_identity_fingerprint != record.profile_identity_fingerprint
        or prof.profile_result_sha256 != record.profile_result_sha256
        or prof.canonical_artifact_sha256 != record.canonical_artifact_sha256
        or prof.canonical_schema_fingerprint != record.canonical_schema_fingerprint
        or prof.configuration_fingerprint != record.profiling_configuration_fingerprint
    ):
        raise QualityAssessmentIntegrityFailedError(
            "Persisted quality assessment ownership disagrees with parent profile.",
            context={"assessment_id": str(record.id)},
        )

    mat = lookup_committed_materialization_by_id_tx(session_factory, record.materialization_id)
    if (
        mat is None
        or mat.status != "succeeded"
        or mat.dataset_id != record.dataset_id
        or mat.source_snapshot_id != record.source_snapshot_id
        or mat.derived_artifact_id != record.canonical_artifact_id
        or mat.derived_sha256_hex != record.canonical_artifact_sha256
        or mat.schema_fingerprint != record.canonical_schema_fingerprint
    ):
        raise StateConflictError(
            "Quality assessment parent materialization is unavailable.",
            context={"entity_type": "materialization"},
        )

    prof_payload = validate_persisted_profile_integrity(prof)
    parsed_schema = parse_registered_schema_metadata(
        mat,
        max_columns=config.profiling_policy.max_columns,
    )
    column_names = tuple(column.name for column in parsed_schema.columns)
    hist_identity = QualityEvidenceIdentity(
        dataset_id=prof.dataset_id,
        materialization_id=prof.materialization_id,
        profile_id=prof.id,
        profile_identity_fingerprint=prof.profile_identity_fingerprint,
        profile_result_sha256=prof.profile_result_sha256,
        canonical_schema_fingerprint=prof.canonical_schema_fingerprint,
        profiling_configuration_fingerprint=prof.configuration_fingerprint,
        profiling_algorithm_version=prof.algorithm_version,
        profiling_result_schema_version=prof.result_schema_version,
        profile_result_digest_verified=True,
        storage_ownership_verified=True,
        canonical_artifact_integrity_verified=False,
    )
    try:
        hist_evidence = adapt_validated_profile_evidence(
            prof_payload,
            identity=hist_identity,
            expected_rows=mat.row_count,
            expected_columns=column_names,
        )
    except (DataIntegrityError, KeyError, TypeError, ValueError) as exc:
        raise QualityAssessmentIntegrityFailedError(
            "Parent profile failed authoritative evidence reconstruction.",
            context={"assessment_id": str(record.id)},
        ) from exc

    validated = validate_persisted_assessment_integrity(record, evidence=hist_evidence)
    if len(validated.observations.observations) == 0:
        raise QualityAssessmentIntegrityFailedError(
            "Persisted quality assessment lacks verified observations.",
            context={"assessment_id": str(record.id)},
        )
    return record, validated


def execute_manual_quality_assessment_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    profile_id: ProfileId,
    configuration: QualityAssessmentConfiguration,
    before_commit_hook: Callable[[str], None] | None = None,
    cancel_event: threading.Event | None = None,
) -> QualityAssessmentExecutionResult:
    """Create or exactly reuse an immutable persisted quality assessment for one profile."""
    if session_factory is None:
        raise ServiceUnavailableError("Metadata database is unavailable.")

    policy = config.quality_assessment_policy
    if len(configuration.expectations) > policy.max_expectations:
        raise QualityAssessmentResourceLimitError(
            "Quality assessment configuration exceeds configured expectation count limit.",
            context={"max_expectations": policy.max_expectations},
        )
    cfg_bytes = canonical_assessment_config_bytes(configuration)
    if len(cfg_bytes) > policy.max_canonical_config_bytes:
        raise QualityAssessmentResourceLimitError(
            "Canonical quality assessment configuration exceeds configured byte limit.",
            context={"max_bytes": policy.max_canonical_config_bytes},
        )

    op_id = f"qa_{uuid4().hex[:16]}"
    lock = WorkspaceIngestionLock(
        config.layout,
        operation_id=op_id,
        idempotency_key=None,
        conflict_on_same_key=False,
    )
    try:
        lock.acquire()
    except Exception as exc:
        raise QualityAssessmentBusyError(
            "Another ingestion, materialization, preview, profiling, quality assessment, "
            "or deletion operation is active."
        ) from exc

    try:
        if has_recovery_blocked_deletion_tx(session_factory):
            raise DeletionRecoveryBlockedError(
                "Workspace has an unresolved deletion recovery operation."
            )

        profile_record, profile_payload, expected_rows, expected_columns = (
            _load_and_verify_parent_profile(
                config,
                session_factory,
                profile_id=profile_id,
            )
        )

        # Level 2 canonical Parquet SHA-256 verification required for BOTH creation and reuse.
        with open_verified_canonical_artifact(
            config,
            session_factory,
            materialization_id=profile_record.materialization_id,
        ) as verified:
            if (
                verified.dataset.id != profile_record.dataset_id
                or verified.source_snapshot.id != profile_record.source_snapshot_id
                or verified.derived_artifact.id != profile_record.canonical_artifact_id
                or verified.derived_artifact.sha256_hex != profile_record.canonical_artifact_sha256
            ):
                raise ProfileIntegrityFailedError(
                    "Verified canonical artifact disagrees with persisted profile metadata.",
                    context={"profile_id": str(profile_record.id)},
                )
            verified_artifact_sha256 = verified.derived_artifact.sha256_hex

        evidence_identity = QualityEvidenceIdentity(
            dataset_id=profile_record.dataset_id,
            materialization_id=profile_record.materialization_id,
            profile_id=profile_record.id,
            profile_identity_fingerprint=profile_record.profile_identity_fingerprint,
            profile_result_sha256=profile_record.profile_result_sha256,
            canonical_schema_fingerprint=profile_record.canonical_schema_fingerprint,
            profiling_configuration_fingerprint=profile_record.configuration_fingerprint,
            profiling_algorithm_version=profile_record.algorithm_version,
            profiling_result_schema_version=profile_record.result_schema_version,
            profile_result_digest_verified=True,
            storage_ownership_verified=True,
            canonical_artifact_integrity_verified=True,
        )
        evidence = adapt_validated_profile_evidence(
            profile_payload,
            identity=evidence_identity,
            expected_rows=expected_rows,
            expected_columns=expected_columns,
        )
        validate_configuration_against_evidence(configuration, evidence)

        assessment_identity = QualityAssessmentIdentity.for_assessment(
            evidence=evidence,
            configuration=configuration,
        )
        identity_fingerprint = assessment_identity.fingerprint()

        existing = lookup_quality_assessment_by_identity_tx(
            session_factory,
            identity_fingerprint=identity_fingerprint,
        )
        if existing is not None:
            validated_existing = validate_persisted_assessment_integrity(
                existing,
                evidence=evidence,
            )
            if existing.assessment_byte_size > policy.max_result_json_bytes:
                raise QualityAssessmentResourceLimitError(
                    "Persisted quality assessment exceeds configured result byte limit.",
                    context={"max_bytes": policy.max_result_json_bytes},
                )
            return QualityAssessmentExecutionResult(
                record=existing,
                result=validated_existing,
                reused=True,
            )

        if cancel_event is not None and cancel_event.is_set():
            raise QualityAssessmentCancelledError(
                "Quality assessment execution was cancelled before evaluation."
            )

        evaluated = evaluate_quality_assessment(evidence, configuration)
        result_bytes = canonical_assessment_result_bytes(
            evaluated,
            evidence_trust_boundary=evidence_identity.trust_boundary_level,
        )
        if len(result_bytes) > policy.max_result_json_bytes:
            raise QualityAssessmentResourceLimitError(
                "Canonical quality assessment result exceeds configured maximum byte limit.",
                context={"max_bytes": policy.max_result_json_bytes},
            )
        result_sha256 = hashlib.sha256(result_bytes).hexdigest()

        candidate = QualityAssessmentRecord(
            id=AssessmentId(f"qual_{uuid4().hex[:24]}"),
            dataset_id=profile_record.dataset_id,
            source_snapshot_id=profile_record.source_snapshot_id,
            materialization_id=profile_record.materialization_id,
            canonical_artifact_id=profile_record.canonical_artifact_id,
            profile_id=profile_record.id,
            profile_identity_fingerprint=profile_record.profile_identity_fingerprint,
            profile_result_sha256=profile_record.profile_result_sha256,
            canonical_artifact_sha256=verified_artifact_sha256,
            canonical_schema_fingerprint=profile_record.canonical_schema_fingerprint,
            profiling_configuration_fingerprint=profile_record.configuration_fingerprint,
            assessment_config_version=configuration.config_version,
            assessment_configuration_fingerprint=(
                assessment_identity.assessment_configuration_fingerprint
            ),
            metric_registry_version=assessment_identity.metric_registry_version,
            algorithm_version=assessment_identity.algorithm_version,
            result_schema_version=assessment_identity.result_schema_version,
            evidence_trust_boundary=evidence_identity.trust_boundary_level,
            assessment_identity_fingerprint=identity_fingerprint,
            configuration_json=cfg_bytes.decode("utf-8"),
            overall_outcome=evaluated.overall_outcome,
            is_observation_only=evaluated.total_configured_rules == 0,
            total_configured_rules=evaluated.total_configured_rules,
            passed_rules=evaluated.passed_rules,
            failed_rules=evaluated.failed_rules,
            unevaluated_rules=evaluated.unevaluated_rules,
            critical_failed_rules=evaluated.critical_failed_rules,
            critical_unevaluated_rules=evaluated.critical_unevaluated_rules,
            observation_count=len(evaluated.observations.observations),
            assessment_json=result_bytes.decode("utf-8"),
            assessment_result_sha256=result_sha256,
            assessment_byte_size=len(result_bytes),
            created_at_utc=_utc_now(),
        )

        if cancel_event is not None and cancel_event.is_set():
            raise QualityAssessmentCancelledError(
                "Quality assessment execution was cancelled before metadata persistence."
            )

        try:
            persisted, created = insert_quality_assessment_record_tx(
                session_factory,
                record=candidate,
                before_commit_hook=before_commit_hook,
            )
        except Exception as exc:
            committed = lookup_quality_assessment_by_identity_tx(
                session_factory,
                identity_fingerprint=identity_fingerprint,
            )
            if (
                committed is not None
                and committed.assessment_result_sha256 == candidate.assessment_result_sha256
                and committed.profile_id == candidate.profile_id
                and (
                    committed.assessment_configuration_fingerprint
                    == candidate.assessment_configuration_fingerprint
                )
            ):
                validated_committed = validate_persisted_assessment_integrity(
                    committed,
                    evidence=evidence,
                )
                return QualityAssessmentExecutionResult(
                    record=committed,
                    result=validated_committed,
                    reused=False,
                )
            raise exc

        return QualityAssessmentExecutionResult(
            record=persisted,
            result=validate_persisted_assessment_integrity(persisted, evidence=evidence),
            reused=not created,
        )
    finally:
        lock.release()


async def execute_manual_quality_assessment_async(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    profile_id: ProfileId,
    configuration: QualityAssessmentConfiguration,
    before_commit_hook: Callable[[str], None] | None = None,
) -> QualityAssessmentExecutionResult:
    """Run quality assessment in a worker thread without leaking lock ownership on cancel."""
    cancel_event = threading.Event()
    worker_done = threading.Event()

    def _run() -> QualityAssessmentExecutionResult:
        try:
            return execute_manual_quality_assessment_sync(
                config,
                session_factory,
                profile_id=profile_id,
                configuration=configuration,
                before_commit_hook=before_commit_hook,
                cancel_event=cancel_event,
            )
        finally:
            worker_done.set()

    try:
        return await asyncio.to_thread(_run)
    except BaseException:
        cancel_event.set()
        while not worker_done.is_set():
            try:
                await asyncio.to_thread(worker_done.wait, 0.25)
            except BaseException:
                worker_done.wait()
        raise


def get_quality_assessment_summary_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    assessment_id: AssessmentId,
) -> tuple[QualityAssessmentRecord, QualityAssessmentResult]:
    """Retrieve and cryptographically validate one persisted quality assessment summary."""
    return _load_verified_assessment_and_result(
        config,
        session_factory,
        assessment_id=assessment_id,
    )


def list_quality_assessment_history_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    profile_id: ProfileId,
    limit: int,
    cursor_created_at: dt.datetime | None = None,
    cursor_id: str | None = None,
) -> QualityAssessmentHistoryPage:
    """List keyset-paginated assessment summaries for a profile without multi-MB JSON."""
    if session_factory is None:
        raise ServiceUnavailableError("Metadata database is unavailable.")
    profile_record = get_profile_record_tx(session_factory, profile_id=profile_id)
    if profile_record is None:
        raise ResourceNotFoundError(
            "Requested profile was not found.",
            context={"entity_type": "profile"},
        )
    _assert_dataset_not_deleting(session_factory, profile_record.dataset_id)

    if isinstance(limit, bool) or not (
        1 <= limit <= config.quality_assessment_policy.max_history_limit
    ):
        raise InvalidInputError(
            "Quality assessment history limit is outside the configured range.",
            context={"field": "limit"},
        )

    rows = list_quality_assessment_summaries_tx(
        session_factory,
        profile_id=profile_id,
        limit=limit + 1,
        cursor_created_at=cursor_created_at,
        cursor_id=cursor_id,
    )
    has_more = len(rows) > limit
    items = rows[:limit]
    next_cursor: str | None = None
    if has_more and items:
        last = items[-1]
        ts_utc = last.created_at_utc.astimezone(dt.UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        next_cursor = f"{ts_utc}|{str(last.id)}"
    return QualityAssessmentHistoryPage(items=items, next_cursor=next_cursor)


def _trim_items_to_byte_budget[ItemT](
    items: Sequence[ItemT],
    *,
    offset: int,
    total_count: int,
    max_response_bytes: int,
    measure_payload: Callable[[Sequence[ItemT], bool, int | None, bool], bytes],
) -> tuple[tuple[ItemT, ...], bool, int | None, bool]:
    """Return the longest complete item prefix fitting strictly within max_response_bytes."""
    count = len(items)
    natural_has_more = (offset + count) < total_count
    natural_next = (offset + count) if natural_has_more else None
    full_bytes = measure_payload(items, natural_has_more, natural_next, False)
    if len(full_bytes) <= max_response_bytes:
        return tuple(items), natural_has_more, natural_next, False

    if count == 0:
        raise QualityAssessmentResourceLimitError(
            "Response envelope exceeds the configured maximum serialized byte budget.",
            context={"max_response_bytes": max_response_bytes},
        )

    first_bytes = measure_payload(items[:1], total_count > (offset + 1), offset + 1, True)
    if len(first_bytes) > max_response_bytes:
        raise QualityAssessmentResourceLimitError(
            "Single item response exceeds the configured maximum serialized byte budget.",
            context={"max_response_bytes": max_response_bytes},
        )

    lo = 1
    hi = count - 1
    best_k = 1
    while lo <= hi:
        mid = (lo + hi) // 2
        cand_has_more = (offset + mid) < total_count
        cand_next = (offset + mid) if cand_has_more else None
        cand_bytes = measure_payload(items[:mid], cand_has_more, cand_next, True)
        if len(cand_bytes) <= max_response_bytes:
            best_k = mid
            lo = mid + 1
        else:
            hi = mid - 1

    final_has_more = (offset + best_k) < total_count
    final_next = (offset + best_k) if final_has_more else None
    return tuple(items[:best_k]), final_has_more, final_next, True


def _obs_to_item(obs: QualityObservation) -> QualityAssessmentObservationItem:
    meas = obs.measurement
    return QualityAssessmentObservationItem(
        metric_id=obs.metric_id,
        scope=obs.scope.value,
        column_name=obs.column_name,
        population=obs.population.value,
        unit=obs.unit.value,
        availability=meas.availability.value,
        count_value=meas.count_value,
        numerator=meas.numerator,
        denominator=meas.denominator,
        explanation_code=obs.explanation_code,
    )


def _outcome_to_item(outcome: QualityRuleOutcome) -> QualityAssessmentRuleOutcomeItem:
    meas = outcome.observed_measurement
    return QualityAssessmentRuleOutcomeItem(
        rule_id=outcome.rule_id,
        metric_id=outcome.metric_id,
        scope=outcome.scope.value,
        column_name=outcome.column_name,
        population=outcome.population.value,
        operator=outcome.operator.value,
        expected_threshold=outcome.expected_threshold.canonical_value,
        observed_unit=meas.unit.value,
        observed_availability=meas.availability.value,
        observed_count_value=meas.count_value,
        observed_numerator=meas.numerator,
        observed_denominator=meas.denominator,
        observed_explanation_code=meas.explanation_code,
        status=outcome.status.value,
        severity=outcome.severity.value,
        reason_code=outcome.reason_code,
        evidence_profile_id=str(outcome.evidence_profile_id),
        explanation=format_rule_explanation(outcome),
    )


def list_quality_assessment_observations_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    assessment_id: AssessmentId,
    limit: int,
    offset: int,
    scope: str | None = None,
    column_name: str | None = None,
    availability: str | None = None,
    metric_id: str | None = None,
) -> QualityAssessmentObservationsPage:
    """List verified, filtered, byte-budgeted observations for one quality assessment."""
    policy = config.quality_assessment_policy
    if isinstance(limit, bool) or not (1 <= limit <= policy.max_observation_limit):
        raise InvalidInputError(
            "Observation limit is outside the configured range.",
            context={"field": "limit"},
        )
    if isinstance(offset, bool) or offset < 0:
        raise InvalidInputError(
            "Observation offset must be a non-negative integer.",
            context={"field": "offset"},
        )
    scope_enum: QualityMetricScope | None = None
    if scope is not None:
        try:
            scope_enum = QualityMetricScope(scope)
        except ValueError as exc:
            raise InvalidInputError(
                "Unsupported observation scope filter.",
                context={"field": "scope"},
            ) from exc
    avail_enum: MeasurementAvailability | None = None
    if availability is not None:
        try:
            avail_enum = MeasurementAvailability(availability)
        except ValueError as exc:
            raise InvalidInputError(
                "Unsupported observation availability filter.",
                context={"field": "availability"},
            ) from exc

    record, result = _load_verified_assessment_and_result(
        config,
        session_factory,
        assessment_id=assessment_id,
    )
    all_obs = result.observations.observations
    filtered = [
        obs
        for obs in all_obs
        if (scope_enum is None or obs.scope == scope_enum)
        and (column_name is None or obs.column_name == column_name)
        and (avail_enum is None or obs.measurement.availability == avail_enum)
        and (metric_id is None or obs.metric_id == metric_id)
    ]
    total_count = len(filtered)
    sliced_items = tuple(_obs_to_item(obs) for obs in filtered[offset : offset + limit])

    def _measure(
        prefix: Sequence[QualityAssessmentObservationItem],
        has_more_flag: bool,
        next_off: int | None,
        budget_flag: bool,
    ) -> bytes:
        envelope = {
            "assessment_id": str(record.id),
            "profile_id": str(record.profile_id),
            "items": [item.to_dict() for item in prefix],
            "limit": limit,
            "offset": offset,
            "returned_count": len(prefix),
            "total_count": total_count,
            "unfiltered_total_count": len(all_obs),
            "has_more": has_more_flag,
            "next_offset": next_off,
            "response_budget_limited": budget_flag,
        }
        return json.dumps(envelope, separators=(",", ":"), allow_nan=False).encode("utf-8")

    bounded, has_more, next_offset, budget_limited = _trim_items_to_byte_budget(
        sliced_items,
        offset=offset,
        total_count=total_count,
        max_response_bytes=policy.max_response_bytes,
        measure_payload=_measure,
    )
    return QualityAssessmentObservationsPage(
        record=record.to_summary(),
        items=bounded,
        limit=limit,
        offset=offset,
        total_count=total_count,
        unfiltered_total_count=len(all_obs),
        has_more=has_more,
        next_offset=next_offset,
        response_budget_limited=budget_limited,
    )


def list_quality_assessment_outcomes_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    assessment_id: AssessmentId,
    limit: int,
    offset: int,
    status: str | None = None,
    severity: str | None = None,
    metric_id: str | None = None,
) -> QualityAssessmentOutcomesPage:
    """List verified, filtered, byte-budgeted rule outcomes for one quality assessment."""
    policy = config.quality_assessment_policy
    if isinstance(limit, bool) or not (1 <= limit <= policy.max_outcome_limit):
        raise InvalidInputError(
            "Rule outcome limit is outside the configured range.",
            context={"field": "limit"},
        )
    if isinstance(offset, bool) or offset < 0:
        raise InvalidInputError(
            "Rule outcome offset must be a non-negative integer.",
            context={"field": "offset"},
        )
    status_enum: RuleOutcomeStatus | None = None
    if status is not None:
        try:
            status_enum = RuleOutcomeStatus(status)
        except ValueError as exc:
            raise InvalidInputError(
                "Unsupported rule outcome status filter.",
                context={"field": "status"},
            ) from exc
    severity_enum: QualitySeverity | None = None
    if severity is not None:
        try:
            severity_enum = QualitySeverity(severity)
        except ValueError as exc:
            raise InvalidInputError(
                "Unsupported rule outcome severity filter.",
                context={"field": "severity"},
            ) from exc

    record, result = _load_verified_assessment_and_result(
        config,
        session_factory,
        assessment_id=assessment_id,
    )
    all_outcomes = result.rule_outcomes
    filtered = [
        item
        for item in all_outcomes
        if (status_enum is None or item.status == status_enum)
        and (severity_enum is None or item.severity == severity_enum)
        and (metric_id is None or item.metric_id == metric_id)
    ]
    total_count = len(filtered)
    sliced_items = tuple(_outcome_to_item(item) for item in filtered[offset : offset + limit])

    def _measure(
        prefix: Sequence[QualityAssessmentRuleOutcomeItem],
        has_more_flag: bool,
        next_off: int | None,
        budget_flag: bool,
    ) -> bytes:
        envelope = {
            "assessment_id": str(record.id),
            "profile_id": str(record.profile_id),
            "items": [item.to_dict() for item in prefix],
            "limit": limit,
            "offset": offset,
            "returned_count": len(prefix),
            "total_count": total_count,
            "unfiltered_total_count": len(all_outcomes),
            "has_more": has_more_flag,
            "next_offset": next_off,
            "response_budget_limited": budget_flag,
        }
        return json.dumps(envelope, separators=(",", ":"), allow_nan=False).encode("utf-8")

    bounded, has_more, next_offset, budget_limited = _trim_items_to_byte_budget(
        sliced_items,
        offset=offset,
        total_count=total_count,
        max_response_bytes=policy.max_response_bytes,
        measure_payload=_measure,
    )
    return QualityAssessmentOutcomesPage(
        record=record.to_summary(),
        items=bounded,
        limit=limit,
        offset=offset,
        total_count=total_count,
        unfiltered_total_count=len(all_outcomes),
        has_more=has_more,
        next_offset=next_offset,
        response_budget_limited=budget_limited,
    )
