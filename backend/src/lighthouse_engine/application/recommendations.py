"""Production recommendation generation, persistence, retrieval, and impact preview service."""

from __future__ import annotations

import asyncio
import datetime as dt
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any
from uuid import uuid4

from lighthouse_engine.application.datasets import parse_registered_schema_metadata
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.deletion import DeletionOperationStatus
from lighthouse_engine.domain.identifiers import (
    AssessmentId,
    DatasetId,
    MaterializationId,
    ProfileId,
    RecommendationSetId,
    validate_opaque_id,
)
from lighthouse_engine.domain.profiling import (
    EXTENDED_PROFILING_PROFILE_VERSION,
    SEMANTIC_PROFILING_ALGORITHM_VERSION,
    validate_extended_profile_payload_contract,
)
from lighthouse_engine.domain.quality import (
    QualityAssessmentResult,
    QualityEvidenceIdentity,
    adapt_validated_profile_evidence,
)
from lighthouse_engine.domain.recommendations import (
    IMPACT_PREVIEW_PROTOCOL_VERSION,
    RecommendationClassification,
    RecommendationConfiguration,
    RecommendationItem,
    RecommendationReadiness,
    RecommendationScope,
    RecommendationSetResult,
    TransformationImpactPreviewResult,
    TransformationImpactStatus,
    TransformationImpactSummary,
    generate_recommendations,
    validate_and_adapt_recommendation_evidence,
)
from lighthouse_engine.domain.transformations import (
    CANONICAL_REPRESENTATION_VERSION,
    TRANSFORMATION_CONFIGURATION_VERSION,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationInputIdentity,
    TransformationLogicalType,
    TransformationOperationId,
    TransformationSchema,
    TransformationSchemaColumn,
    validate_and_predict_output_schema,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    DeletionInProgressError,
    DeletionRecoveryBlockedError,
    IngestionBusyError,
    InvalidInputError,
    PayloadTooLargeError,
    ProfileIntegrityFailedError,
    QualityAssessmentIntegrityFailedError,
    ResourceNotFoundError,
    ServiceUnavailableError,
    StateConflictError,
    TransformationBusyError,
    TransformationCancelledError,
)
from lighthouse_engine.infrastructure.connectors import run_isolated_impact_preview_worker
from lighthouse_engine.infrastructure.database import (
    ConnectorMaterializationRecord,
    DbSessionFactory,
    ProfilingRecord,
    QualityAssessmentRecord,
    RecommendationSetRecord,
    RecommendationSetSummaryRecord,
    canonical_recommendation_config_bytes,
    get_active_deletion_for_dataset_tx,
    get_profile_record_tx,
    get_quality_assessment_record_tx,
    get_recommendation_set_record_tx,
    has_recovery_blocked_deletion_tx,
    insert_recommendation_set_record_tx,
    list_recommendation_set_summaries_tx,
    lookup_committed_materialization_by_id_tx,
    lookup_recommendation_set_by_identity_tx,
    validate_persisted_assessment_integrity,
    validate_persisted_profile_integrity,
    validate_persisted_recommendation_integrity,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    WorkspaceIngestionLock,
    _resolve_verified_canonical_metadata,
    open_verified_canonical_artifact,
    stage_verified_canonical_artifact,
)


def _require_session_factory(session_factory: DbSessionFactory | None) -> DbSessionFactory:
    if session_factory is None:
        raise ServiceUnavailableError(
            "Metadata database is unavailable.",
            context={"component": "database"},
        )
    return session_factory


def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


@dataclass(frozen=True, slots=True)
class TransformationImpactPreviewReceipt:
    """Validated read-only simulation result plus non-sensitive worker resource telemetry."""

    result: TransformationImpactPreviewResult
    sampled_peak_rss_bytes: int | None
    duration_ms: float


@dataclass(frozen=True, slots=True)
class RecommendationImpactPreviewReceipt:
    """Read-only simulation receipt explicitly bound to a verified persisted recommendation."""

    recommendation_set_id: RecommendationSetId
    recommendation_id: str
    recommendation_rule_code: str
    result: TransformationImpactPreviewResult
    sampled_peak_rss_bytes: int | None
    duration_ms: float


@dataclass(frozen=True, slots=True)
class RecommendationGenerationResult:
    """Result returned by persisted recommendation generation or exact identity reuse."""

    record: RecommendationSetRecord
    result: RecommendationSetResult
    reused: bool


@dataclass(frozen=True, slots=True)
class RecommendationSetHistoryPage:
    """Bounded keyset-paginated recommendation-set history page."""

    items: tuple[RecommendationSetSummaryRecord, ...]
    next_cursor: str | None


@dataclass(frozen=True, slots=True)
class RecommendationItemPage:
    """Bounded filtered offset-paginated recommendation items backed by verified persistence."""

    record: RecommendationSetRecord
    result: RecommendationSetResult
    items: tuple[RecommendationItem, ...]
    limit: int
    offset: int
    total_count: int
    unfiltered_total_count: int
    has_more: bool
    next_offset: int | None


def _assert_not_blocked_by_deletion(
    sf: DbSessionFactory,
    dataset_id: DatasetId,
    *,
    action: str = "recommendation operation",
) -> None:
    if has_recovery_blocked_deletion_tx(sf):
        raise DeletionRecoveryBlockedError(
            f"An unresolved deletion recovery operation blocks {action}."
        )
    active_del = get_active_deletion_for_dataset_tx(sf, dataset_id)
    if active_del is not None:
        if active_del.status == DeletionOperationStatus.RECOVERY_BLOCKED:
            raise DeletionRecoveryBlockedError(
                f"An unresolved deletion recovery operation blocks {action}."
            )
        raise DeletionInProgressError(
            f"Dataset is currently undergoing deletion; {action} is unavailable.",
            context={"status": str(active_del.status)},
        )


def _preview_worker_policy_dict(config: AppConfig) -> dict[str, Any]:
    tp = config.transformation_policy
    return {
        "max_rows": tp.max_rows,
        "max_columns": tp.max_columns,
        "max_cells": tp.max_cells,
        "max_decoded_utf8_bytes": tp.max_decoded_utf8_bytes,
        "max_inline_lineage_rows": tp.max_inline_lineage_rows,
        "max_lineage_bytes": tp.max_lineage_bytes,
        "polars_max_threads": tp.polars_max_threads,
        "worker_deadline_seconds": tp.worker_deadline_seconds,
        "worker_kill_grace_seconds": tp.worker_kill_grace_seconds,
        "max_worker_output_bytes": tp.max_worker_output_bytes,
        "windows_process_memory_limit_bytes": tp.windows_process_memory_limit_bytes,
    }


def _reconstruct_impact_summary(raw: Mapping[str, Any]) -> TransformationImpactSummary:
    try:
        return TransformationImpactSummary(
            status=TransformationImpactStatus(str(raw["status"])),
            operation=TransformationOperationId(str(raw["operation"])),
            will_succeed_execution=bool(raw["will_succeed_execution"]),
            preview_completed=bool(raw["preview_completed"]),
            input_row_count=int(raw["input_row_count"]),
            expected_output_row_count=(
                int(raw["expected_output_row_count"])
                if raw.get("expected_output_row_count") is not None
                else None
            ),
            removed_row_count=int(raw["removed_row_count"]),
            affected_row_count=int(raw["affected_row_count"]),
            changed_row_count=int(raw["changed_row_count"]),
            unchanged_row_count=int(raw["unchanged_row_count"]),
            rejected_row_count=int(raw["rejected_row_count"]),
            convertible_row_count=int(raw["convertible_row_count"]),
            null_row_count=(
                int(raw["null_row_count"]) if raw.get("null_row_count") is not None else None
            ),
            changed_cell_count=(
                int(raw["changed_cell_count"])
                if raw.get("changed_cell_count") is not None
                else None
            ),
            changed_column_count=(
                int(raw["changed_column_count"])
                if raw.get("changed_column_count") is not None
                else None
            ),
            failure_reason_counts={
                str(k): int(v) for k, v in dict(raw.get("failure_reason_counts", {})).items()
            },
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise DataIntegrityError("Impact preview worker summary is invalid.") from exc


def _load_and_verify_profile_and_materialization(
    config: AppConfig,
    sf: DbSessionFactory,
    *,
    profile_id: ProfileId,
    action: str,
) -> tuple[
    ProfilingRecord,
    ConnectorMaterializationRecord,
    dict[str, Any],
    int,
    tuple[str, ...],
]:
    profile_record = get_profile_record_tx(sf, profile_id=profile_id)
    if profile_record is None:
        raise ResourceNotFoundError(
            "Requested profile was not found.",
            context={"entity_type": "profile"},
        )
    _assert_not_blocked_by_deletion(sf, profile_record.dataset_id, action=action)

    mat = lookup_committed_materialization_by_id_tx(sf, profile_record.materialization_id)
    if mat is None:
        raise StateConflictError(
            "Parent materialization for the requested profile is unavailable.",
            context={"entity_type": "materialization"},
        )
    if mat.status != "succeeded" or mat.canonical_version != CANONICAL_REPRESENTATION_VERSION:
        raise StateConflictError(
            "Recommendations require a succeeded canonical_v1 materialization.",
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

    if (
        profile_record.result_schema_version != EXTENDED_PROFILING_PROFILE_VERSION
        or profile_record.algorithm_version != SEMANTIC_PROFILING_ALGORITHM_VERSION
    ):
        raise ProfileIntegrityFailedError(
            "Recommendations require a validated ExtendedProfileResult v2 profile.",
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

    return profile_record, mat, profile_payload, mat.row_count, column_names


def _load_and_verify_optional_assessment(
    config: AppConfig,
    sf: DbSessionFactory,
    *,
    assessment_id: AssessmentId,
    profile_record: ProfilingRecord,
    profile_payload: dict[str, Any],
    expected_rows: int,
    expected_columns: tuple[str, ...],
    canonical_artifact_integrity_verified: bool,
) -> tuple[QualityAssessmentRecord, QualityAssessmentResult]:
    qa_record = get_quality_assessment_record_tx(sf, assessment_id=assessment_id)
    if qa_record is None:
        raise ResourceNotFoundError(
            "Requested quality assessment was not found.",
            context={"entity_type": "quality_assessment"},
        )
    if qa_record.dataset_id != profile_record.dataset_id:
        raise StateConflictError(
            "Quality assessment belongs to a different dataset than the target profile.",
            context={"entity_type": "quality_assessment"},
        )
    if (
        qa_record.materialization_id != profile_record.materialization_id
        or qa_record.source_snapshot_id != profile_record.source_snapshot_id
        or qa_record.canonical_artifact_id != profile_record.canonical_artifact_id
        or qa_record.profile_id != profile_record.id
        or qa_record.profile_identity_fingerprint != profile_record.profile_identity_fingerprint
        or qa_record.profile_result_sha256 != profile_record.profile_result_sha256
        or qa_record.canonical_artifact_sha256 != profile_record.canonical_artifact_sha256
        or qa_record.canonical_schema_fingerprint != profile_record.canonical_schema_fingerprint
        or qa_record.profiling_configuration_fingerprint != profile_record.configuration_fingerprint
    ):
        raise StateConflictError(
            "Quality assessment is stale or belongs to a different profile or materialization.",
            context={"entity_type": "quality_assessment"},
        )

    qa_identity = QualityEvidenceIdentity(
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
        canonical_artifact_integrity_verified=canonical_artifact_integrity_verified,
    )
    qa_evidence = adapt_validated_profile_evidence(
        profile_payload,
        identity=qa_identity,
        expected_rows=expected_rows,
        expected_columns=expected_columns,
    )
    try:
        qa_result = validate_persisted_assessment_integrity(qa_record, evidence=qa_evidence)
    except QualityAssessmentIntegrityFailedError:
        raise
    except (DataIntegrityError, ValueError, TypeError, KeyError) as exc:
        raise QualityAssessmentIntegrityFailedError(
            "Persisted quality assessment failed integrity verification.",
            context={"assessment_id": str(qa_record.id)},
        ) from exc
    _ = config
    return qa_record, qa_result


def _load_verified_persisted_recommendation_set(
    config: AppConfig,
    sf: DbSessionFactory,
    *,
    recommendation_set_id: RecommendationSetId,
    action: str = "recommendation retrieval",
) -> tuple[
    RecommendationSetRecord,
    RecommendationSetResult,
    ProfilingRecord,
    ConnectorMaterializationRecord,
]:
    rec_record = get_recommendation_set_record_tx(
        sf,
        recommendation_set_id=recommendation_set_id,
    )
    if rec_record is None:
        raise ResourceNotFoundError(
            "Requested recommendation set was not found.",
            context={"entity_type": "recommendation_set"},
        )
    _assert_not_blocked_by_deletion(sf, rec_record.dataset_id, action=action)

    profile_record, mat, profile_payload, expected_rows, expected_columns = (
        _load_and_verify_profile_and_materialization(
            config,
            sf,
            profile_id=rec_record.profile_id,
            action=action,
        )
    )
    if (
        profile_record.dataset_id != rec_record.dataset_id
        or profile_record.source_snapshot_id != rec_record.source_snapshot_id
        or profile_record.materialization_id != rec_record.materialization_id
        or profile_record.canonical_artifact_id != rec_record.canonical_artifact_id
        or profile_record.profile_identity_fingerprint != rec_record.profile_identity_fingerprint
        or profile_record.profile_result_sha256 != rec_record.profile_result_sha256
        or profile_record.canonical_artifact_sha256 != rec_record.canonical_artifact_sha256
        or profile_record.canonical_schema_fingerprint != rec_record.canonical_schema_fingerprint
        or profile_record.configuration_fingerprint
        != rec_record.profiling_configuration_fingerprint
        or profile_record.algorithm_version != rec_record.profiling_algorithm_version
        or profile_record.result_schema_version != rec_record.profiling_result_schema_version
    ):
        raise DataIntegrityError(
            "Persisted recommendation set ownership disagrees with parent profile or "
            "materialization.",
            context={"recommendation_set_id": str(rec_record.id)},
        )

    if rec_record.assessment_id is not None:
        qa_record, _qa_res = _load_and_verify_optional_assessment(
            config,
            sf,
            assessment_id=rec_record.assessment_id,
            profile_record=profile_record,
            profile_payload=profile_payload,
            expected_rows=expected_rows,
            expected_columns=expected_columns,
            canonical_artifact_integrity_verified=False,
        )
        if (
            qa_record.assessment_identity_fingerprint != rec_record.assessment_identity_fingerprint
            or qa_record.assessment_result_sha256 != rec_record.assessment_result_sha256
        ):
            raise DataIntegrityError(
                "Persisted recommendation set disagrees with parent quality assessment.",
                context={"recommendation_set_id": str(rec_record.id)},
            )

    validated = validate_persisted_recommendation_integrity(rec_record)
    return rec_record, validated, profile_record, mat


def generate_and_persist_recommendations_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    profile_id: ProfileId,
    assessment_id: AssessmentId | None = None,
    configuration: RecommendationConfiguration | None = None,
    before_commit_hook: Callable[[str], None] | None = None,
) -> RecommendationGenerationResult:
    """Generate or exactly reuse an immutable recommendation set from verified v2 evidence."""
    sf = _require_session_factory(session_factory)
    rec_config = configuration or RecommendationConfiguration.default()
    rec_policy = config.recommendation_policy
    if rec_config.max_recommendations > rec_policy.max_recommendations:
        raise PayloadTooLargeError(
            "Requested max_recommendations exceeds configured recommendation policy limit.",
            context={"max_recommendations": rec_policy.max_recommendations},
        )

    op_id = f"rec_{uuid4().hex[:16]}"
    try:
        with WorkspaceIngestionLock(
            config.layout,
            operation_id=op_id,
            conflict_on_same_key=False,
        ):
            if has_recovery_blocked_deletion_tx(sf):
                raise DeletionRecoveryBlockedError(
                    "Workspace has an unresolved deletion recovery operation."
                )

            profile_record, _mat, profile_payload, expected_rows, expected_columns = (
                _load_and_verify_profile_and_materialization(
                    config,
                    sf,
                    profile_id=profile_id,
                    action="recommendation generation",
                )
            )

            # Level 2 canonical Parquet verification required for both creation and reuse.
            with open_verified_canonical_artifact(
                config,
                sf,
                materialization_id=profile_record.materialization_id,
            ) as verified:
                if (
                    verified.dataset.id != profile_record.dataset_id
                    or verified.source_snapshot.id != profile_record.source_snapshot_id
                    or verified.derived_artifact.id != profile_record.canonical_artifact_id
                    or verified.derived_artifact.sha256_hex
                    != profile_record.canonical_artifact_sha256
                ):
                    raise ProfileIntegrityFailedError(
                        "Verified canonical artifact disagrees with persisted profile metadata.",
                        context={"profile_id": str(profile_record.id)},
                    )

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

            qa_record: QualityAssessmentRecord | None = None
            qa_result: QualityAssessmentResult | None = None
            if assessment_id is not None:
                qa_record, qa_result = _load_and_verify_optional_assessment(
                    config,
                    sf,
                    assessment_id=assessment_id,
                    profile_record=profile_record,
                    profile_payload=profile_payload,
                    expected_rows=expected_rows,
                    expected_columns=expected_columns,
                    canonical_artifact_integrity_verified=True,
                )

            bundle = validate_and_adapt_recommendation_evidence(
                profile_payload,
                identity=evidence_identity,
                expected_rows=expected_rows,
                expected_columns=expected_columns,
                assessment_id=qa_record.id if qa_record is not None else None,
                assessment_result=qa_result,
                assessment_result_sha256=(
                    qa_record.assessment_result_sha256 if qa_record is not None else None
                ),
            )

            generated = generate_recommendations(bundle, configuration=rec_config)
            existing = lookup_recommendation_set_by_identity_tx(
                sf,
                set_identity_fingerprint=generated.set_identity_fingerprint,
            )
            if existing is not None:
                validated_existing = validate_persisted_recommendation_integrity(existing)
                if existing.recommendation_byte_size > rec_policy.max_result_json_bytes:
                    raise PayloadTooLargeError(
                        "Persisted recommendation set exceeds configured byte limit.",
                        context={"max_bytes": rec_policy.max_result_json_bytes},
                    )
                return RecommendationGenerationResult(
                    record=existing,
                    result=validated_existing,
                    reused=True,
                )

            result_bytes = generated.canonical_bytes()
            if len(result_bytes) > rec_policy.max_result_json_bytes:
                raise PayloadTooLargeError(
                    "Generated recommendation set exceeds configured result byte limit.",
                    context={"max_bytes": rec_policy.max_result_json_bytes},
                )

            cfg_json = canonical_recommendation_config_bytes(rec_config).decode("utf-8")
            rec_id = RecommendationSetId(f"recset_{uuid4().hex[:16]}")
            to_insert = RecommendationSetRecord(
                id=rec_id,
                dataset_id=profile_record.dataset_id,
                source_snapshot_id=profile_record.source_snapshot_id,
                materialization_id=profile_record.materialization_id,
                canonical_artifact_id=profile_record.canonical_artifact_id,
                profile_id=profile_record.id,
                assessment_id=qa_record.id if qa_record is not None else None,
                canonical_artifact_sha256=profile_record.canonical_artifact_sha256,
                canonical_schema_fingerprint=profile_record.canonical_schema_fingerprint,
                profile_identity_fingerprint=profile_record.profile_identity_fingerprint,
                profile_result_sha256=profile_record.profile_result_sha256,
                profiling_configuration_fingerprint=profile_record.configuration_fingerprint,
                profiling_algorithm_version=profile_record.algorithm_version,
                profiling_result_schema_version=profile_record.result_schema_version,
                assessment_identity_fingerprint=(
                    qa_record.assessment_identity_fingerprint if qa_record is not None else None
                ),
                assessment_result_sha256=(
                    qa_record.assessment_result_sha256 if qa_record is not None else None
                ),
                config_version=generated.config_version,
                configuration_fingerprint=generated.identity.recommendation_configuration_fingerprint,
                configuration_json=cfg_json,
                registry_version=generated.registry_version,
                engine_version=generated.engine_version,
                result_schema_version=generated.result_schema_version,
                evidence_trust_boundary=generated.evidence_trust_boundary,
                set_identity_fingerprint=generated.set_identity_fingerprint,
                total_recommendations=generated.summary.total_recommendations,
                executable_count=generated.summary.executable_count,
                advisory_count=generated.summary.advisory_count,
                safety_warning_count=generated.summary.safety_warning_count,
                prerequisite_required_count=generated.summary.prerequisite_required_count,
                insufficient_evidence_count=generated.summary.insufficient_evidence_count,
                linked_failed_rule_count=generated.summary.linked_failed_rule_count,
                truncated_by_limit=generated.summary.truncated_by_limit,
                recommendation_json=result_bytes.decode("utf-8"),
                recommendation_result_sha256=generated.result_sha256(),
                recommendation_byte_size=len(result_bytes),
                created_at_utc=_utc_now(),
            )
            persisted, created = insert_recommendation_set_record_tx(
                sf,
                record=to_insert,
                before_commit_hook=before_commit_hook,
            )
            validated_persisted = validate_persisted_recommendation_integrity(persisted)
            return RecommendationGenerationResult(
                record=persisted,
                result=validated_persisted,
                reused=not created,
            )
    except IngestionBusyError as exc:
        raise TransformationBusyError(
            "Another workspace operation is active; retry recommendation generation shortly.",
            context={"stage": "recommendation_generation"},
        ) from exc


async def generate_and_persist_recommendations_async(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    profile_id: ProfileId,
    assessment_id: AssessmentId | None = None,
    configuration: RecommendationConfiguration | None = None,
) -> RecommendationGenerationResult:
    """Async wrapper running persisted recommendation generation cleanly in a thread."""
    return await asyncio.to_thread(
        generate_and_persist_recommendations_sync,
        config,
        session_factory,
        profile_id=profile_id,
        assessment_id=assessment_id,
        configuration=configuration,
    )


def list_recommendation_sets_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    profile_id: ProfileId | None = None,
    materialization_id: MaterializationId | None = None,
    limit: int,
    cursor_created_at: dt.datetime | None = None,
    cursor_id: str | None = None,
) -> RecommendationSetHistoryPage:
    """List bounded keyset-paginated recommendation history for a profile or materialization."""
    sf = _require_session_factory(session_factory)
    if (profile_id is None) == (materialization_id is None):
        raise ValueError("Provide exactly one of profile_id or materialization_id.")

    if has_recovery_blocked_deletion_tx(sf):
        raise DeletionRecoveryBlockedError(
            "Workspace has an unresolved deletion recovery operation."
        )

    if profile_id is not None:
        prof = get_profile_record_tx(sf, profile_id=profile_id)
        if prof is None:
            raise ResourceNotFoundError(
                "Requested profile was not found.",
                context={"entity_type": "profile"},
            )
        _assert_not_blocked_by_deletion(sf, prof.dataset_id, action="recommendation history")
    else:
        assert materialization_id is not None
        mat = lookup_committed_materialization_by_id_tx(sf, materialization_id)
        if mat is None:
            raise ResourceNotFoundError(
                "Requested materialization was not found.",
                context={"entity_type": "materialization"},
            )
        _assert_not_blocked_by_deletion(sf, mat.dataset_id, action="recommendation history")

    policy = config.recommendation_policy
    if isinstance(limit, bool) or not 1 <= limit <= policy.max_history_limit:
        raise InvalidInputError(
            "Recommendation history limit is outside the configured range.",
            context={"field": "limit"},
        )
    rows = list_recommendation_set_summaries_tx(
        sf,
        profile_id=profile_id,
        materialization_id=materialization_id,
        limit=limit + 1,
        cursor_created_at=cursor_created_at,
        cursor_id=cursor_id,
    )
    has_more = len(rows) > limit
    page_items = rows[:limit]
    next_cursor: str | None = None
    if has_more and page_items:
        last = page_items[-1]
        ts = last.created_at_utc.astimezone(dt.UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        next_cursor = f"{ts}|{last.id}"
    return RecommendationSetHistoryPage(items=page_items, next_cursor=next_cursor)


def get_recommendation_set_summary_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    recommendation_set_id: RecommendationSetId,
) -> tuple[RecommendationSetRecord, RecommendationSetResult]:
    """Retrieve and integrity-verify one persisted recommendation set summary."""
    sf = _require_session_factory(session_factory)
    if has_recovery_blocked_deletion_tx(sf):
        raise DeletionRecoveryBlockedError(
            "Workspace has an unresolved deletion recovery operation."
        )
    rec_record, validated, _prof, _mat = _load_verified_persisted_recommendation_set(
        config,
        sf,
        recommendation_set_id=recommendation_set_id,
        action="recommendation retrieval",
    )
    return rec_record, validated


def _parse_filter_enum[EnumT: StrEnum](
    enum_cls: type[EnumT],
    raw: str | None,
    *,
    field_name: str,
) -> EnumT | None:
    if raw is None:
        return None
    try:
        return enum_cls(raw)
    except ValueError as exc:
        raise InvalidInputError(
            f"Unsupported recommendation {field_name} filter.",
            context={"field": field_name},
        ) from exc


def list_recommendation_set_items_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    recommendation_set_id: RecommendationSetId,
    limit: int,
    offset: int = 0,
    readiness: str | None = None,
    classification: str | None = None,
    scope: str | None = None,
    column_name: str | None = None,
    operation: str | None = None,
) -> RecommendationItemPage:
    """Filter and offset-paginate verified recommendation items without raw cell exposure."""
    policy = config.recommendation_policy
    if isinstance(limit, bool) or not 1 <= limit <= policy.max_item_limit:
        raise InvalidInputError(
            "Recommendation item limit is outside the configured range.",
            context={"field": "limit"},
        )
    if isinstance(offset, bool) or offset < 0:
        raise InvalidInputError(
            "Recommendation item offset must be non-negative.",
            context={"field": "offset"},
        )

    readiness_filter = _parse_filter_enum(
        RecommendationReadiness, readiness, field_name="readiness"
    )
    classification_filter = _parse_filter_enum(
        RecommendationClassification, classification, field_name="classification"
    )
    scope_filter = _parse_filter_enum(RecommendationScope, scope, field_name="scope")
    op_filter = _parse_filter_enum(TransformationOperationId, operation, field_name="operation")
    if column_name is not None and not column_name:
        raise InvalidInputError("column_name filter cannot be blank.", context={"field": "column"})

    sf = _require_session_factory(session_factory)
    if has_recovery_blocked_deletion_tx(sf):
        raise DeletionRecoveryBlockedError(
            "Workspace has an unresolved deletion recovery operation."
        )
    rec_record, validated, _prof, _mat = _load_verified_persisted_recommendation_set(
        config,
        sf,
        recommendation_set_id=recommendation_set_id,
        action="recommendation item retrieval",
    )

    all_items = validated.recommendations
    filtered: list[RecommendationItem] = []
    for item in all_items:
        if readiness_filter is not None and item.readiness != readiness_filter:
            continue
        if classification_filter is not None and item.classification != classification_filter:
            continue
        if scope_filter is not None and item.scope != scope_filter:
            continue
        if column_name is not None and item.column_name != column_name:
            continue
        if op_filter is not None and item.operation != op_filter:
            continue
        filtered.append(item)

    total_count = len(filtered)
    window = tuple(filtered[offset : offset + limit])
    has_more = (offset + len(window)) < total_count
    next_offset = (offset + len(window)) if has_more else None
    return RecommendationItemPage(
        record=rec_record,
        result=validated,
        items=window,
        limit=limit,
        offset=offset,
        total_count=total_count,
        unfiltered_total_count=len(all_items),
        has_more=has_more,
        next_offset=next_offset,
    )


def _run_impact_preview_under_lock(
    config: AppConfig,
    sf: DbSessionFactory,
    *,
    preview_op_id: str,
    materialization_id: MaterializationId,
    configuration: TransformationConfiguration,
    cancel_event: threading.Event | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Callable[[str], None] | None = None,
) -> TransformationImpactPreviewReceipt:
    tx_policy = config.transformation_policy
    mat, ds, snap, canonical_art = _resolve_verified_canonical_metadata(
        sf,
        materialization_id=materialization_id,
    )
    _assert_not_blocked_by_deletion(sf, ds.id, action="transformation impact preview")

    if mat.canonical_version != CANONICAL_REPRESENTATION_VERSION:
        raise StateConflictError(
            "Transformation impact preview requires a succeeded canonical_v1 materialization.",
            context={"entity_type": "materialization"},
        )

    if (
        mat.row_count > tx_policy.max_rows
        or mat.column_count > tx_policy.max_columns
        or mat.row_count * mat.column_count > tx_policy.max_cells
    ):
        raise PayloadTooLargeError(
            "Canonical dataset exceeds configured transformation row, column, or cell limits.",
            context={"max_rows": tx_policy.max_rows, "max_columns": tx_policy.max_columns},
        )

    reg_schema = parse_registered_schema_metadata(mat, max_columns=tx_policy.max_columns)
    input_schema = TransformationSchema(
        columns=tuple(
            TransformationSchemaColumn(
                name=col.name,
                position=col.position,
                column_type=TransformationColumnType(TransformationLogicalType.STRING),
                nullable=True,
                source_column_ref=col.source_column_ref,
            )
            for col in reg_schema.columns
        ),
        representation_version=CANONICAL_REPRESENTATION_VERSION,
    )
    predicted_schema = validate_and_predict_output_schema(configuration, input_schema)
    input_identity = TransformationInputIdentity(
        dataset_id=ds.id,
        input_artifact_id=canonical_art.id,
        input_artifact_sha256=canonical_art.sha256_hex,
        input_representation_version=CANONICAL_REPRESENTATION_VERSION,
        input_schema_fingerprint=input_schema.schema_fingerprint(),
        source_snapshot_id=snap.id,
        source_materialization_id=mat.id,
    )

    with stage_verified_canonical_artifact(
        config,
        sf,
        materialization_id=materialization_id,
        preview_operation_id=preview_op_id,
    ) as staged:
        worker_out = run_isolated_impact_preview_worker(
            parquet_path=staged.verified_parquet_abs,
            staging_dir=staged.staging_dir_abs,
            input_schema=input_schema.to_canonical_dict(),
            configuration={
                "config_version": configuration.config_version,
                "operation": str(configuration.operation),
                "parameters": configuration.parameters.to_canonical_dict(),
            },
            input_identity={
                "dataset_id": str(input_identity.dataset_id),
                "input_artifact_id": str(input_identity.input_artifact_id),
                "input_artifact_sha256": input_identity.input_artifact_sha256,
                "input_representation_version": input_identity.input_representation_version,
                "input_schema_fingerprint": input_identity.input_schema_fingerprint,
                "source_snapshot_id": str(input_identity.source_snapshot_id),
                "source_materialization_id": str(input_identity.source_materialization_id),
            },
            transformation_policy=_preview_worker_policy_dict(config),
            cancel_event=cancel_event,
            worker_module=worker_module,
            fault_hook=fault_hook,
        )
        if cancel_event is not None and cancel_event.is_set():
            raise TransformationCancelledError("Transformation impact preview was cancelled.")

    if (
        worker_out.predicted_output_schema.get("schema_fingerprint") is not None
        and worker_out.predicted_output_schema.get("schema_fingerprint")
        != predicted_schema.schema_fingerprint()
    ):
        raise DataIntegrityError(
            "Impact preview worker output schema fingerprint disagreed with domain model."
        )

    summary = _reconstruct_impact_summary(worker_out.summary)
    result = TransformationImpactPreviewResult(
        preview_version=IMPACT_PREVIEW_PROTOCOL_VERSION,
        dataset_id=ds.id,
        materialization_id=mat.id,
        input_artifact_id=canonical_art.id,
        input_artifact_sha256=canonical_art.sha256_hex,
        configuration_fingerprint=configuration.config_fingerprint(),
        execution_identity_fingerprint=worker_out.execution_identity_fingerprint,
        summary=summary,
        input_schema=input_schema,
        predicted_output_schema=predicted_schema,
        warnings=worker_out.warnings,
        limitations=worker_out.limitations,
    )
    return TransformationImpactPreviewReceipt(
        result=result,
        sampled_peak_rss_bytes=worker_out.sampled_peak_rss_bytes,
        duration_ms=worker_out.duration_ms,
    )


def preview_transformation_impact_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
    raw_config: Mapping[str, Any] | TransformationConfiguration,
    cancel_event: threading.Event | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Callable[[str], None] | None = None,
) -> TransformationImpactPreviewReceipt:
    """Simulate a proposed Part 3.3 transformation read-only in an isolated supervised worker."""
    sf = _require_session_factory(session_factory)
    if isinstance(raw_config, TransformationConfiguration):
        configuration = TransformationConfiguration.from_mapping(
            {
                "config_version": TRANSFORMATION_CONFIGURATION_VERSION,
                "operation": str(raw_config.operation),
                "parameters": raw_config.parameters.to_canonical_dict(),
            }
        )
    else:
        configuration = TransformationConfiguration.from_mapping(raw_config)

    preview_op_id = f"prv_{uuid4().hex[:16]}"
    try:
        with WorkspaceIngestionLock(
            config.layout,
            operation_id=preview_op_id,
            conflict_on_same_key=False,
        ):
            return _run_impact_preview_under_lock(
                config,
                sf,
                preview_op_id=preview_op_id,
                materialization_id=materialization_id,
                configuration=configuration,
                cancel_event=cancel_event,
                worker_module=worker_module,
                fault_hook=fault_hook,
            )
    except IngestionBusyError as exc:
        raise TransformationBusyError(
            "Another workspace operation is in progress; retry impact preview shortly.",
            context={"stage": "transformation_impact_preview"},
        ) from exc


async def _run_cancellable_async[T](
    runner: Callable[[threading.Event], T],
) -> T:
    cancel_event = threading.Event()
    worker_done = threading.Event()

    def _run() -> T:
        try:
            return runner(cancel_event)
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


async def preview_transformation_impact_async(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
    raw_config: Mapping[str, Any] | TransformationConfiguration,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Callable[[str], None] | None = None,
) -> TransformationImpactPreviewReceipt:
    """Run isolated impact preview on a background thread and cancel cleanly on abort."""
    return await _run_cancellable_async(
        lambda cancel_event: preview_transformation_impact_sync(
            config,
            session_factory,
            materialization_id=materialization_id,
            raw_config=raw_config,
            cancel_event=cancel_event,
            worker_module=worker_module,
            fault_hook=fault_hook,
        )
    )


def preview_recommendation_item_impact_sync(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    recommendation_set_id: RecommendationSetId,
    recommendation_id: str,
    cancel_event: threading.Event | None = None,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Callable[[str], None] | None = None,
) -> RecommendationImpactPreviewReceipt:
    """Validate persisted recommendation item and simulate its transformation read-only."""
    sf = _require_session_factory(session_factory)
    validate_opaque_id(recommendation_id, kind="recommendation")

    preview_op_id = f"prv_{uuid4().hex[:16]}"
    try:
        with WorkspaceIngestionLock(
            config.layout,
            operation_id=preview_op_id,
            conflict_on_same_key=False,
        ):
            if has_recovery_blocked_deletion_tx(sf):
                raise DeletionRecoveryBlockedError(
                    "Workspace has an unresolved deletion recovery operation."
                )
            rec_record, validated, _prof, mat = _load_verified_persisted_recommendation_set(
                config,
                sf,
                recommendation_set_id=recommendation_set_id,
                action="recommendation impact preview",
            )
            matching_item: RecommendationItem | None = None
            for item in validated.recommendations:
                if item.recommendation_id == recommendation_id:
                    matching_item = item
                    break
            if matching_item is None:
                raise ResourceNotFoundError(
                    "Requested recommendation item was not found in the recommendation set.",
                    context={"entity_type": "recommendation_item"},
                )
            if (
                matching_item.readiness != RecommendationReadiness.EXECUTABLE_SINGLE_STEP
                or matching_item.configuration is None
            ):
                raise StateConflictError(
                    "Non-executable advisory recommendations cannot be previewed as "
                    "transformations.",
                    context={
                        "readiness": str(matching_item.readiness),
                        "classification": str(matching_item.classification),
                    },
                )

            receipt = _run_impact_preview_under_lock(
                config,
                sf,
                preview_op_id=preview_op_id,
                materialization_id=mat.id,
                configuration=matching_item.configuration,
                cancel_event=cancel_event,
                worker_module=worker_module,
                fault_hook=fault_hook,
            )
            return RecommendationImpactPreviewReceipt(
                recommendation_set_id=rec_record.id,
                recommendation_id=matching_item.recommendation_id,
                recommendation_rule_code=str(matching_item.rule_code),
                result=receipt.result,
                sampled_peak_rss_bytes=receipt.sampled_peak_rss_bytes,
                duration_ms=receipt.duration_ms,
            )
    except IngestionBusyError as exc:
        raise TransformationBusyError(
            "Another workspace operation is in progress; retry recommendation preview shortly.",
            context={"stage": "recommendation_impact_preview"},
        ) from exc


async def preview_recommendation_item_impact_async(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    recommendation_set_id: RecommendationSetId,
    recommendation_id: str,
    worker_module: str = "lighthouse_engine.infrastructure.connectors.worker_runner",
    fault_hook: Callable[[str], None] | None = None,
) -> RecommendationImpactPreviewReceipt:
    """Async wrapper running recommendation-item preview and cancelling cleanly on abort."""
    return await _run_cancellable_async(
        lambda cancel_event: preview_recommendation_item_impact_sync(
            config,
            session_factory,
            recommendation_set_id=recommendation_set_id,
            recommendation_id=recommendation_id,
            cancel_event=cancel_event,
            worker_module=worker_module,
            fault_hook=fault_hook,
        )
    )
