"""Dataset deletion planning, durable authorization, crash-safe execution, and recovery."""

from __future__ import annotations

import datetime as dt
import logging
from collections.abc import Callable
from uuid import uuid4

from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.deletion import (
    BLOCKING_SAFETY_STATUSES,
    ArtifactOwnershipCheck,
    ArtifactSafetyStatus,
    ArtifactTransferState,
    DatasetDeletionPlan,
    DeletionAuthorizationGrant,
    DeletionDependencyInventory,
    DeletionEligibility,
    DeletionIssueSeverity,
    DeletionOperationStatus,
    DeletionOperationSummary,
    DeletionPlanIssue,
    ValidatedDeletionRevalidation,
    compute_authorization_token_sha256,
    compute_deletion_plan_fingerprint,
    compute_nonce_sha256,
    is_valid_plan_fingerprint,
    issue_deletion_confirmation_token,
    verify_deletion_confirmation_token,
    verify_deletion_token_signature_only,
)
from lighthouse_engine.domain.identifiers import DatasetId, DeletionOperationId
from lighthouse_engine.errors import (
    DeletionAuthorizationConsumedError,
    DeletionBlockedError,
    DeletionBusyError,
    DeletionInProgressError,
    DeletionRecoveryBlockedError,
    ErrorCode,
    IngestionBusyError,
    InvalidInputError,
    LighthouseError,
    ResourceNotFoundError,
    ServiceUnavailableError,
    StaleDeletionPlanError,
    StorageWriteFailedError,
)
from lighthouse_engine.infrastructure.database import (
    DbSessionFactory,
    DeletionOperationRecord,
    PlannedDeletionArtifactInput,
    commit_dataset_metadata_deletion_tx,
    create_authorized_deletion_operation_tx,
    discover_dataset_deletion_dependencies_tx,
    get_active_deletion_for_dataset_tx,
    get_deletion_operation_tx,
    has_recovery_blocked_deletion_tx,
    inspect_ambiguous_deletion_commit_tx,
    list_deletion_operation_artifacts_tx,
    lookup_deletion_operation_by_nonce_sha256_tx,
    lookup_deletion_operation_by_token_sha256_tx,
    transition_deletion_operation_tx,
)
from lighthouse_engine.infrastructure.logging import log_event
from lighthouse_engine.infrastructure.storage.deletion_store import (
    DELETION_ARTIFACTS_SUBDIR,
    DELETION_STAGING_PREFIX,
    purge_deletion_staging,
    rollback_deletion_staging,
    stage_deletion_artifacts,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    WorkspaceIngestionLock,
    _is_worker_lock_active,
    inspect_deletion_artifacts_safety,
)

_SAFETY_BLOCKER_MESSAGES: dict[ArtifactSafetyStatus, tuple[str, str]] = {
    ArtifactSafetyStatus.INACCESSIBLE: (
        "ARTIFACT_INACCESSIBLE",
        "One or more registered dataset artifacts could not be accessed on disk.",
    ),
    ArtifactSafetyStatus.UNSAFE_OWNERSHIP: (
        "ARTIFACT_UNSAFE_OWNERSHIP",
        "One or more registered artifacts failed strict dataset ownership or link checks.",
    ),
    ArtifactSafetyStatus.UNSAFE_PATH: (
        "ARTIFACT_UNSAFE_PATH",
        "One or more registered artifacts contain unsafe paths, symbolic links, or junctions.",
    ),
    ArtifactSafetyStatus.UNSUPPORTED_OBJECT: (
        "ARTIFACT_UNSUPPORTED_OBJECT",
        "One or more registered artifact locations contain an unexpected filesystem object type.",
    ),
    ArtifactSafetyStatus.DUPLICATE_LOCATION: (
        "ARTIFACT_DUPLICATE_LOCATION",
        "Multiple artifact registrations point to the same canonical workspace location.",
    ),
    ArtifactSafetyStatus.UNSUPPORTED_CATEGORY: (
        "ARTIFACT_UNSUPPORTED_CATEGORY",
        "One or more registered artifacts use an unrecognized or unsupported category.",
    ),
}


def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _summary_from_record(
    record: DeletionOperationRecord,
    *,
    replayed: bool,
) -> DeletionOperationSummary:
    metadata_deleted = bool(record.metadata_committed)
    cleanup_complete = record.status == DeletionOperationStatus.COMPLETED
    recovery_required = record.status not in {
        DeletionOperationStatus.COMPLETED,
        DeletionOperationStatus.ROLLED_BACK,
    }
    return DeletionOperationSummary(
        operation_id=record.id.value,
        dataset_id=record.dataset_id,
        status=record.status,
        metadata_deleted=metadata_deleted,
        cleanup_complete=cleanup_complete,
        recovery_required=recovery_required,
        replayed=replayed,
        expected_snapshot_count=record.expected_snapshot_count,
        expected_ingestion_count=record.expected_ingestion_count,
        expected_materialization_count=record.expected_materialization_count,
        expected_artifact_count=record.expected_artifact_count,
        deleted_snapshot_count=record.deleted_snapshot_count,
        deleted_ingestion_count=record.deleted_ingestion_count,
        deleted_materialization_count=record.deleted_materialization_count,
        deleted_artifact_count=record.deleted_artifact_count,
        purged_file_count=record.purged_file_count,
        missing_file_count=record.missing_file_count,
        restored_file_count=record.restored_file_count,
        error_code=record.error_code,
        created_at_utc=record.created_at_utc,
        updated_at_utc=record.updated_at_utc,
        completed_at_utc=record.completed_at_utc,
    )


def _assert_no_workspace_recovery_or_dataset_conflict(
    config: AppConfig,
    session_factory: DbSessionFactory,
    *,
    dataset_id: DatasetId,
) -> None:
    if has_recovery_blocked_deletion_tx(session_factory):
        raise DeletionRecoveryBlockedError(
            "An unresolved deletion recovery operation blocks new dataset deletion actions."
        )
    active_op = get_active_deletion_for_dataset_tx(session_factory, dataset_id)
    if active_op is not None:
        raise DeletionInProgressError(
            "An active deletion operation already exists for this dataset.",
            context={"operation_id": active_op.id.value, "status": str(active_op.status)},
        )
    if config.layout.staging_dir.is_dir():
        for entry in config.layout.staging_dir.iterdir():
            if (
                entry.is_dir()
                and entry.name.startswith(("ingest_", "mat_", "prv_", "prof_", "tx_"))
                and _is_worker_lock_active(entry / ".worker.lock")
            ):
                raise DeletionBusyError(
                    "An active background worker prevents deletion planning or execution."
                )


def _evaluate_plan_from_state(
    config: AppConfig,
    session_factory: DbSessionFactory,
    *,
    dataset_id: DatasetId,
    now_utc: dt.datetime,
) -> DatasetDeletionPlan:
    bundle = discover_dataset_deletion_dependencies_tx(
        session_factory,
        dataset_id,
        max_dependency_records=config.deletion_policy.max_dependency_records,
    )
    if bundle is None:
        raise ResourceNotFoundError(
            "Requested dataset was not found.",
            context={"entity_type": "dataset"},
        )

    ds_str = str(bundle.dataset.id)
    checks: tuple[ArtifactOwnershipCheck, ...] = inspect_deletion_artifacts_safety(
        config.layout,
        dataset_id=ds_str,
        artifacts=bundle.artifacts,
    )

    counts_by_category: dict[str, int] = {}
    registered_bytes = 0
    observed_bytes = 0
    present_count = 0
    missing_count = 0
    mismatch_count = 0
    blocked_count = 0

    all_warnings: list[DeletionPlanIssue] = []
    all_blockers: list[DeletionPlanIssue] = list(bundle.db_blockers)

    for check in checks:
        counts_by_category[check.category] = counts_by_category.get(check.category, 0) + 1
        if check.dataset_id == ds_str:
            registered_bytes += check.registered_byte_size
            if check.observed_byte_size is not None:
                observed_bytes += check.observed_byte_size

        if check.safety_status == ArtifactSafetyStatus.PRESENT:
            present_count += 1
        elif check.safety_status == ArtifactSafetyStatus.MISSING:
            missing_count += 1
            all_warnings.append(
                DeletionPlanIssue(
                    code="ARTIFACT_MISSING",
                    severity=DeletionIssueSeverity.WARNING,
                    message="Registered artifact file is missing from workspace storage.",
                    entity_type="artifact",
                    artifact_category=check.category,
                )
            )
        elif check.safety_status == ArtifactSafetyStatus.SIZE_MISMATCH:
            mismatch_count += 1
            all_warnings.append(
                DeletionPlanIssue(
                    code="ARTIFACT_SIZE_MISMATCH",
                    severity=DeletionIssueSeverity.WARNING,
                    message=(
                        "Observed artifact file size differs from registered metadata byte size."
                    ),
                    entity_type="artifact",
                    artifact_category=check.category,
                )
            )
        elif check.safety_status in BLOCKING_SAFETY_STATUSES:
            blocked_count += 1
            issue_code, issue_msg = _SAFETY_BLOCKER_MESSAGES[check.safety_status]
            all_blockers.append(
                DeletionPlanIssue(
                    code=issue_code,
                    severity=DeletionIssueSeverity.BLOCKER,
                    message=issue_msg,
                    entity_type="artifact",
                    artifact_category=check.category,
                )
            )

        if check.reserved_future_category:
            all_warnings.append(
                DeletionPlanIssue(
                    code="RESERVED_CATEGORY_ARTIFACT",
                    severity=DeletionIssueSeverity.WARNING,
                    message=(
                        "Dataset includes an artifact in a category reserved for future phases."
                    ),
                    entity_type="artifact",
                    artifact_category=check.category,
                )
            )

    succeeded_ids = tuple(m.id for m in bundle.materializations if m.status == "succeeded")
    failed_ids = tuple(m.id for m in bundle.materializations if m.status == "failed")
    inventory = DeletionDependencyInventory(
        dataset_id=ds_str,
        dataset_name=bundle.dataset.name,
        dataset_created_at_utc=bundle.dataset.created_at_utc,
        dataset_updated_at_utc=bundle.dataset.updated_at_utc,
        source_snapshot_ids=tuple(str(s.id) for s in bundle.source_snapshots),
        ingestion_record_ids=tuple(ing.id for ing in bundle.ingestion_records),
        succeeded_materialization_ids=succeeded_ids,
        failed_materialization_ids=failed_ids,
        artifacts=checks,
        artifact_counts_by_category=dict(sorted(counts_by_category.items())),
        registered_artifact_bytes=registered_bytes,
        observed_file_bytes=observed_bytes,
        present_artifact_count=present_count,
        missing_artifact_count=missing_count,
        size_mismatch_artifact_count=mismatch_count,
        blocked_artifact_count=blocked_count,
        same_content_other_dataset_artifact_count=bundle.same_content_other_dataset_artifact_count,
        profile_ids=bundle.profile_ids,
        profile_record_count=len(bundle.profile_ids),
        quality_assessment_ids=bundle.quality_assessment_ids,
        quality_assessment_record_count=len(bundle.quality_assessment_ids),
        transformation_execution_ids=bundle.transformation_execution_ids,
        transformation_execution_count=len(bundle.transformation_execution_ids),
        transformation_auth_count=bundle.transformation_auth_count,
        pipeline_auth_count=bundle.pipeline_auth_count,
        pipeline_auth_ids=bundle.pipeline_auth_ids,
        recommendation_set_ids=bundle.recommendation_set_ids,
        recommendation_set_count=len(bundle.recommendation_set_ids),
    )

    if all_blockers:
        eligibility = DeletionEligibility.BLOCKED
    elif all_warnings:
        eligibility = DeletionEligibility.ELIGIBLE_WITH_WARNINGS
    else:
        eligibility = DeletionEligibility.ELIGIBLE

    sorted_warnings = tuple(
        sorted(
            all_warnings,
            key=lambda i: (i.code, i.entity_type, i.artifact_category or "", i.message),
        )
    )
    sorted_blockers = tuple(
        sorted(
            all_blockers,
            key=lambda i: (i.code, i.entity_type, i.artifact_category or "", i.message),
        )
    )

    fingerprint = compute_deletion_plan_fingerprint(
        plan_version=config.deletion_policy.plan_version,
        inventory=inventory,
        eligibility=eligibility,
        warnings=sorted_warnings,
        blockers=sorted_blockers,
    )

    return DatasetDeletionPlan(
        plan_version=config.deletion_policy.plan_version,
        dataset_id=ds_str,
        dataset_name=bundle.dataset.name,
        eligibility=eligibility,
        plan_fingerprint=fingerprint,
        inventory=inventory,
        warnings=sorted_warnings[: config.deletion_policy.max_public_warnings],
        blockers=sorted_blockers[: config.deletion_policy.max_public_blockers],
        total_warning_count=len(sorted_warnings),
        total_blocker_count=len(sorted_blockers),
        generated_at_utc=now_utc,
    )


def generate_dataset_deletion_plan(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    dataset_id: DatasetId,
    request_id: str | None = None,
    logger: logging.Logger | None = None,
    now_utc_fn: Callable[[], dt.datetime] | None = None,
) -> DatasetDeletionPlan:
    """Inspect dataset dependencies and ownership non-destructively under workspace coordination."""
    if session_factory is None:
        raise ServiceUnavailableError(
            "Metadata database is unavailable for deletion planning.",
            context={"stage": "deletion_planning"},
        )

    op_id = f"delp_{uuid4().hex[:12]}"
    try:
        with WorkspaceIngestionLock(
            config.layout,
            operation_id=op_id,
            conflict_on_same_key=False,
        ):
            _assert_no_workspace_recovery_or_dataset_conflict(
                config,
                session_factory,
                dataset_id=dataset_id,
            )
            plan = _evaluate_plan_from_state(
                config,
                session_factory,
                dataset_id=dataset_id,
                now_utc=(now_utc_fn or _utc_now)(),
            )
    except IngestionBusyError as exc:
        if logger is not None:
            log_event(
                logger,
                logging.INFO,
                "DELETION_PLAN_BUSY",
                request_id=request_id,
                metadata={
                    "stage": "deletion_planning",
                    "status": "busy",
                    "error_code": str(ErrorCode.DELETION_BUSY),
                    "event_outcome": "rejected",
                },
            )
        raise DeletionBusyError(
            "Another workspace operation is in progress; retry deletion planning shortly.",
            context={"stage": "deletion_planning"},
        ) from exc

    if logger is not None:
        log_event(
            logger,
            logging.INFO,
            "DELETION_PLAN_GENERATED",
            request_id=request_id,
            metadata={
                "stage": "deletion_planning",
                "status": "blocked"
                if plan.eligibility == DeletionEligibility.BLOCKED
                else "planned",
                "event_outcome": "success",
                "byte_size": plan.inventory.registered_artifact_bytes,
            },
        )
    return plan


def authorize_dataset_deletion(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    dataset_id: DatasetId,
    expected_plan_fingerprint: str,
    explicit_confirmation: bool,
    signing_secret: bytes,
    request_id: str | None = None,
    logger: logging.Logger | None = None,
    wall_clock: Callable[[], float] | None = None,
    now_utc_fn: Callable[[], dt.datetime] | None = None,
) -> tuple[DatasetDeletionPlan, DeletionAuthorizationGrant]:
    """Revalidate current workspace state under lock and issue a plan-bound confirmation token."""
    if session_factory is None:
        raise ServiceUnavailableError(
            "Metadata database is unavailable for deletion authorization.",
            context={"stage": "deletion_authorization"},
        )
    if explicit_confirmation is not True:
        raise InvalidInputError(
            "Explicit human confirmation is required before issuing deletion authorization.",
            context={"field": "explicit_confirmation"},
        )
    if not is_valid_plan_fingerprint(expected_plan_fingerprint):
        raise InvalidInputError(
            "Invalid deletion plan fingerprint format.",
            context={"field": "expected_plan_fingerprint"},
        )

    op_id = f"dela_{uuid4().hex[:12]}"
    try:
        with WorkspaceIngestionLock(
            config.layout,
            operation_id=op_id,
            conflict_on_same_key=False,
        ):
            _assert_no_workspace_recovery_or_dataset_conflict(
                config,
                session_factory,
                dataset_id=dataset_id,
            )
            plan = _evaluate_plan_from_state(
                config,
                session_factory,
                dataset_id=dataset_id,
                now_utc=(now_utc_fn or _utc_now)(),
            )
            if plan.plan_fingerprint != expected_plan_fingerprint:
                if logger is not None:
                    log_event(
                        logger,
                        logging.WARNING,
                        "DELETION_AUTHORIZATION_STALE_PLAN",
                        request_id=request_id,
                        metadata={
                            "stage": "deletion_authorization",
                            "status": "rejected",
                            "error_code": str(ErrorCode.STALE_DELETION_PLAN),
                            "event_outcome": "rejected",
                        },
                    )
                raise StaleDeletionPlanError(
                    "Dataset state changed since the presented deletion plan was created.",
                    context={"stage": "deletion_authorization"},
                )

            if plan.eligibility == DeletionEligibility.BLOCKED:
                if logger is not None:
                    log_event(
                        logger,
                        logging.WARNING,
                        "DELETION_AUTHORIZATION_BLOCKED",
                        request_id=request_id,
                        metadata={
                            "stage": "deletion_authorization",
                            "status": "blocked",
                            "error_code": str(ErrorCode.DELETION_BLOCKED),
                            "event_outcome": "rejected",
                        },
                    )
                raise DeletionBlockedError(
                    "Dataset deletion is blocked by ownership, safety, or integrity checks.",
                    context={"blocker_count": plan.total_blocker_count},
                )

            token, claims = issue_deletion_confirmation_token(
                signing_secret=signing_secret,
                dataset_id=plan.dataset_id,
                plan_fingerprint=plan.plan_fingerprint,
                ttl_seconds=config.deletion_policy.confirmation_token_ttl_seconds,
                token_version=config.deletion_policy.token_version,
                clock=wall_clock,
            )
    except IngestionBusyError as exc:
        if logger is not None:
            log_event(
                logger,
                logging.INFO,
                "DELETION_AUTHORIZATION_BUSY",
                request_id=request_id,
                metadata={
                    "stage": "deletion_authorization",
                    "status": "busy",
                    "error_code": str(ErrorCode.DELETION_BUSY),
                    "event_outcome": "rejected",
                },
            )
        raise DeletionBusyError(
            "Another workspace operation is in progress; retry deletion authorization shortly.",
            context={"stage": "deletion_authorization"},
        ) from exc

    if logger is not None:
        log_event(
            logger,
            logging.INFO,
            "DELETION_AUTHORIZED",
            request_id=request_id,
            metadata={
                "stage": "deletion_authorization",
                "status": "authorized",
                "event_outcome": "success",
                "byte_size": plan.inventory.registered_artifact_bytes,
            },
        )

    grant = DeletionAuthorizationGrant(
        dataset_id=plan.dataset_id,
        plan_fingerprint=plan.plan_fingerprint,
        confirmation_token=token,
        token_version=claims.token_version,
        purpose=claims.purpose,
        issued_at_utc=dt.datetime.fromtimestamp(claims.issued_at_epoch, tz=dt.UTC),
        expires_at_utc=dt.datetime.fromtimestamp(claims.expires_at_epoch, tz=dt.UTC),
        ttl_seconds=config.deletion_policy.confirmation_token_ttl_seconds,
        eligibility=plan.eligibility,
        execution_available=True,
        deletion_supported=True,
    )
    return plan, grant


def revalidate_deletion_authorization(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    dataset_id: DatasetId,
    confirmation_token: str,
    signing_secret: bytes,
    wall_clock: Callable[[], float] | None = None,
    now_utc_fn: Callable[[], dt.datetime] | None = None,
) -> ValidatedDeletionRevalidation:
    """Recompute live plan under workspace lock and validate token before execution."""
    if session_factory is None:
        raise ServiceUnavailableError(
            "Metadata database is unavailable for deletion revalidation.",
            context={"stage": "deletion_authorization"},
        )

    revalidated_at = (now_utc_fn or _utc_now)()
    op_id = f"delr_{uuid4().hex[:12]}"
    try:
        with WorkspaceIngestionLock(
            config.layout,
            operation_id=op_id,
            conflict_on_same_key=False,
        ):
            _assert_no_workspace_recovery_or_dataset_conflict(
                config,
                session_factory,
                dataset_id=dataset_id,
            )
            plan = _evaluate_plan_from_state(
                config,
                session_factory,
                dataset_id=dataset_id,
                now_utc=revalidated_at,
            )
            token_payload = verify_deletion_confirmation_token(
                confirmation_token,
                signing_secret=signing_secret,
                expected_dataset_id=plan.dataset_id,
                expected_plan_fingerprint=plan.plan_fingerprint,
                expected_token_version=config.deletion_policy.token_version,
                max_token_length=config.deletion_policy.max_confirmation_token_length,
                clock=wall_clock,
            )
            if plan.eligibility == DeletionEligibility.BLOCKED:
                raise DeletionBlockedError(
                    "Dataset deletion is blocked by ownership, safety, or integrity checks.",
                    context={"blocker_count": plan.total_blocker_count},
                )
    except IngestionBusyError as exc:
        raise DeletionBusyError(
            "Another workspace operation is in progress; retry deletion revalidation shortly.",
            context={"stage": "deletion_authorization"},
        ) from exc

    return ValidatedDeletionRevalidation(
        plan=plan,
        token_payload=token_payload,
        revalidated_at_utc=revalidated_at,
    )


def execute_dataset_deletion(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    dataset_id: DatasetId,
    expected_plan_fingerprint: str,
    confirmation_token: str,
    explicit_confirmation: bool,
    signing_secret: bytes,
    request_id: str | None = None,
    logger: logging.Logger | None = None,
    wall_clock: Callable[[], float] | None = None,
    now_utc_fn: Callable[[], dt.datetime] | None = None,
    failure_hook: Callable[[str, str | None], None] | None = None,
) -> DeletionOperationSummary:
    """Execute crash-safe, durably authorized dataset deletion under exclusive workspace lock."""
    if session_factory is None:
        raise ServiceUnavailableError(
            "Metadata database is unavailable for deletion execution.",
            context={"stage": "deletion_execution"},
        )
    if explicit_confirmation is not True:
        raise InvalidInputError(
            "Explicit confirmation is required before deleting a dataset.",
            context={"field": "explicit_confirmation"},
        )
    if not is_valid_plan_fingerprint(expected_plan_fingerprint):
        raise InvalidInputError(
            "Invalid deletion plan fingerprint format.",
            context={"field": "expected_plan_fingerprint"},
        )

    clock = now_utc_fn or _utc_now
    op_id = DeletionOperationId(f"del_{uuid4().hex[:16]}")
    ds_str = dataset_id.value

    try:
        with WorkspaceIngestionLock(
            config.layout,
            operation_id=op_id.value,
            conflict_on_same_key=False,
        ):
            exact_token_hash: str | None = None
            try:
                exact_token_hash = compute_authorization_token_sha256(confirmation_token)
            except UnicodeEncodeError:
                exact_token_hash = None
            if exact_token_hash is not None:
                exact_existing = lookup_deletion_operation_by_token_sha256_tx(
                    session_factory,
                    exact_token_hash,
                )
                if exact_existing is not None:
                    if (
                        exact_existing.dataset_id != ds_str
                        or exact_existing.plan_fingerprint != expected_plan_fingerprint
                    ):
                        raise DeletionAuthorizationConsumedError(
                            "Deletion authorization has already been consumed."
                        )
                    if exact_existing.status == DeletionOperationStatus.RECOVERY_BLOCKED:
                        raise DeletionRecoveryBlockedError(
                            "Deletion operation requires recovery resolution.",
                            context={"operation_id": exact_existing.id.value},
                        )
                    if exact_existing.status == DeletionOperationStatus.ROLLED_BACK:
                        raise DeletionAuthorizationConsumedError(
                            "Prior deletion attempt rolled back; request a new deletion plan.",
                            context={
                                "operation_id": exact_existing.id.value,
                                "status": "rolled_back",
                            },
                        )
                    return _summary_from_record(exact_existing, replayed=True)

            if has_recovery_blocked_deletion_tx(session_factory):
                raise DeletionRecoveryBlockedError(
                    "An unresolved deletion recovery operation blocks deletion execution."
                )

            # Verify token HMAC/binding first so replay works cleanly even after token expiry
            claims = verify_deletion_token_signature_only(
                confirmation_token,
                signing_secret=signing_secret,
                expected_dataset_id=ds_str,
                expected_plan_fingerprint=expected_plan_fingerprint,
                expected_token_version=config.deletion_policy.token_version,
                max_token_length=config.deletion_policy.max_confirmation_token_length,
            )
            nonce_hash = compute_nonce_sha256(claims.nonce)
            existing = lookup_deletion_operation_by_nonce_sha256_tx(session_factory, nonce_hash)
            if existing is not None:
                if (
                    existing.dataset_id != ds_str
                    or existing.plan_fingerprint != expected_plan_fingerprint
                ):
                    raise DeletionAuthorizationConsumedError(
                        "Deletion authorization has already been consumed."
                    )
                if existing.status == DeletionOperationStatus.RECOVERY_BLOCKED:
                    raise DeletionRecoveryBlockedError(
                        "Deletion operation requires recovery resolution.",
                        context={"operation_id": existing.id.value},
                    )
                if existing.status == DeletionOperationStatus.ROLLED_BACK:
                    raise DeletionAuthorizationConsumedError(
                        "Prior deletion attempt rolled back; request a new deletion plan.",
                        context={"operation_id": existing.id.value, "status": "rolled_back"},
                    )
                return _summary_from_record(existing, replayed=True)

            # Not yet consumed -> enforce full expiry + lock-protected workspace revalidation
            verify_deletion_confirmation_token(
                confirmation_token,
                signing_secret=signing_secret,
                expected_dataset_id=ds_str,
                expected_plan_fingerprint=expected_plan_fingerprint,
                expected_token_version=config.deletion_policy.token_version,
                max_token_length=config.deletion_policy.max_confirmation_token_length,
                clock=wall_clock,
            )
            _assert_no_workspace_recovery_or_dataset_conflict(
                config,
                session_factory,
                dataset_id=dataset_id,
            )

            plan = _evaluate_plan_from_state(
                config,
                session_factory,
                dataset_id=dataset_id,
                now_utc=clock(),
            )
            if plan.plan_fingerprint != expected_plan_fingerprint:
                raise StaleDeletionPlanError(
                    "Dataset state changed since deletion plan was computed.",
                    context={"stage": "deletion_execution"},
                )
            if plan.eligibility == DeletionEligibility.BLOCKED:
                raise DeletionBlockedError(
                    "Dataset deletion is blocked by ownership, safety, or integrity checks.",
                    context={"blocker_count": plan.total_blocker_count},
                )

            inv = plan.inventory
            staging_root_rel = f"staging/{DELETION_STAGING_PREFIX}{op_id.value}"
            planned_artifacts = tuple(
                PlannedDeletionArtifactInput(
                    record_id=f"doa_{uuid4().hex[:16]}",
                    artifact_id=art.artifact_id,
                    dataset_id=art.dataset_id,
                    category=art.category,
                    original_relpath=art.relative_path,
                    staging_relpath=(
                        f"{staging_root_rel}/{DELETION_ARTIFACTS_SUBDIR}/{art.artifact_id}.art"
                    ),
                    expected_byte_size=art.registered_byte_size,
                    initial_safety_status=str(art.safety_status),
                    transfer_state=(
                        ArtifactTransferState.MISSING_AT_PLAN
                        if art.safety_status == ArtifactSafetyStatus.MISSING
                        else ArtifactTransferState.PENDING
                    ),
                )
                for art in inv.artifacts
            )

            op_rec, created = create_authorized_deletion_operation_tx(
                session_factory,
                operation_id=op_id,
                dataset_id=dataset_id,
                plan_fingerprint=plan.plan_fingerprint,
                auth_nonce_sha256=nonce_hash,
                auth_token_sha256=compute_authorization_token_sha256(confirmation_token),
                eligibility=plan.eligibility,
                staging_relpath=staging_root_rel,
                expected_snapshot_count=len(inv.source_snapshot_ids),
                expected_ingestion_count=len(inv.ingestion_record_ids),
                expected_materialization_count=(
                    len(inv.succeeded_materialization_ids) + len(inv.failed_materialization_ids)
                ),
                expected_artifact_count=len(inv.artifacts),
                artifacts=planned_artifacts,
                now_utc=clock(),
            )
            if not created:
                return _summary_from_record(op_rec, replayed=True)

            artifact_rows = list_deletion_operation_artifacts_tx(session_factory, op_rec.id)
            try:
                if callable(failure_hook):
                    failure_hook("after_durable_intent", None)
                op_rec = stage_deletion_artifacts(
                    config.layout,
                    session_factory,
                    operation=op_rec,
                    artifacts=artifact_rows,
                    stage_hook=failure_hook,
                    now_utc_fn=clock,
                )
            except Exception as exc:
                err_code = str(exc.code) if isinstance(exc, LighthouseError) else "STAGE_FAILED"
                rolled = rollback_deletion_staging(
                    config.layout,
                    session_factory,
                    operation=op_rec,
                    error_code=err_code,
                    rollback_hook=failure_hook,
                    now_utc_fn=clock,
                )
                if rolled.status == DeletionOperationStatus.RECOVERY_BLOCKED:
                    raise DeletionRecoveryBlockedError(
                        "Pre-commit staging failed and rollback requires recovery.",
                        context={"operation_id": rolled.id.value},
                    ) from exc
                if isinstance(exc, LighthouseError):
                    raise
                raise StorageWriteFailedError(
                    "Dataset deletion staging failed cleanly; original dataset preserved.",
                    context={"operation_id": rolled.id.value},
                    internal_detail=type(exc).__name__,
                ) from exc

            all_mat_ids = inv.succeeded_materialization_ids + inv.failed_materialization_ids
            all_art_ids = tuple(art.artifact_id for art in inv.artifacts)
            try:
                if callable(failure_hook):
                    failure_hook("before_metadata_commit", None)
                op_rec = commit_dataset_metadata_deletion_tx(
                    session_factory,
                    operation_id=op_rec.id,
                    dataset_id=dataset_id,
                    expected_plan_fingerprint=plan.plan_fingerprint,
                    materialization_ids=all_mat_ids,
                    ingestion_ids=inv.ingestion_record_ids,
                    snapshot_ids=inv.source_snapshot_ids,
                    artifact_ids=all_art_ids,
                    profile_ids=inv.profile_ids,
                    quality_assessment_ids=inv.quality_assessment_ids,
                    transformation_execution_ids=inv.transformation_execution_ids,
                    expected_transformation_auth_count=inv.transformation_auth_count,
                    expected_pipeline_auth_count=inv.pipeline_auth_count,
                    pipeline_auth_ids=inv.pipeline_auth_ids,
                    recommendation_set_ids=inv.recommendation_set_ids,
                    now_utc=clock(),
                    before_commit_hook=(
                        (lambda stage_name: failure_hook(stage_name, None))
                        if callable(failure_hook)
                        else None
                    ),
                )
            except Exception as exc:
                assessment = inspect_ambiguous_deletion_commit_tx(
                    session_factory,
                    operation_id=op_rec.id,
                    dataset_id=dataset_id,
                )
                if assessment.outcome == "committed" and assessment.operation is not None:
                    op_rec = assessment.operation
                elif assessment.outcome == "rolled_back":
                    rolled = rollback_deletion_staging(
                        config.layout,
                        session_factory,
                        operation=assessment.operation or op_rec,
                        error_code="METADATA_TX_FAILED",
                        rollback_hook=failure_hook,
                        now_utc_fn=clock,
                    )
                    if rolled.status == DeletionOperationStatus.RECOVERY_BLOCKED:
                        raise DeletionRecoveryBlockedError(
                            "Database deletion failed and rollback requires recovery.",
                            context={"operation_id": rolled.id.value},
                        ) from exc
                    if isinstance(exc, LighthouseError):
                        raise
                    raise ServiceUnavailableError(
                        "Dataset metadata deletion rolled back; original dataset preserved.",
                        context={"operation_id": rolled.id.value},
                        internal_detail=type(exc).__name__,
                    ) from exc
                else:
                    try:
                        transition_deletion_operation_tx(
                            session_factory,
                            op_rec.id,
                            target_status=DeletionOperationStatus.RECOVERY_BLOCKED,
                            error_code="AMBIGUOUS_COMMIT_OUTCOME",
                            now_utc=clock(),
                        )
                    except Exception:  # noqa: BLE001
                        pass
                    raise DeletionRecoveryBlockedError(
                        "Deletion commit outcome was ambiguous; "
                        "staged files preserved for recovery.",
                        context={"operation_id": op_rec.id.value},
                    ) from exc

            if callable(failure_hook):
                failure_hook("after_metadata_commit_before_purge", None)

            final_rec = purge_deletion_staging(
                config.layout,
                session_factory,
                operation=op_rec,
                purge_hook=failure_hook,
                now_utc_fn=clock,
            )
            if logger is not None:
                log_event(
                    logger,
                    logging.INFO
                    if final_rec.status == DeletionOperationStatus.COMPLETED
                    else logging.WARNING,
                    "DELETION_EXECUTION_FINISHED",
                    request_id=request_id,
                    metadata={
                        "stage": "deletion_execution",
                        "status": str(final_rec.status),
                        "event_outcome": (
                            "success"
                            if final_rec.status == DeletionOperationStatus.COMPLETED
                            else "failure"
                        ),
                    },
                )
            if final_rec.status == DeletionOperationStatus.RECOVERY_BLOCKED:
                raise DeletionRecoveryBlockedError(
                    "Post-commit file purge encountered an unsafe state; recovery is blocked.",
                    context={"operation_id": final_rec.id.value},
                )
            return _summary_from_record(final_rec, replayed=False)
    except IngestionBusyError as exc:
        if logger is not None:
            log_event(
                logger,
                logging.INFO,
                "DELETION_EXECUTION_BUSY",
                request_id=request_id,
                metadata={
                    "stage": "deletion_execution",
                    "status": "busy",
                    "error_code": str(ErrorCode.DELETION_BUSY),
                    "event_outcome": "rejected",
                },
            )
        raise DeletionBusyError(
            "Another workspace operation is in progress; retry deletion shortly.",
            context={"stage": "deletion_execution"},
        ) from exc


def get_deletion_operation_status(
    session_factory: DbSessionFactory | None,
    *,
    operation_id: DeletionOperationId,
) -> DeletionOperationSummary:
    """Retrieve non-sensitive durable status for a deletion operation."""
    if session_factory is None:
        raise ServiceUnavailableError(
            "Metadata database is unavailable for deletion status checks.",
            context={"stage": "deletion_status"},
        )
    rec = get_deletion_operation_tx(session_factory, operation_id)
    if rec is None:
        raise ResourceNotFoundError(
            "Requested deletion operation was not found.",
            context={"entity_type": "deletion_operation"},
        )
    return _summary_from_record(rec, replayed=False)
