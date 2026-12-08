"""Tests for minimal Lighthouse domain identifiers, enums, and invariants."""

from __future__ import annotations

import datetime as dt

import pytest

from lighthouse_engine.domain import (
    ApprovalStatus,
    ArtifactId,
    ContractSeverity,
    DatasetId,
    ExecutionId,
    ExecutionStatus,
    PipelineId,
    PipelineVersionId,
    PipelineVersionRef,
    SnapshotId,
    SourceSnapshotRef,
    can_transition,
    ensure_utc_datetime,
    is_terminal_status,
    require_valid_transition,
)
from lighthouse_engine.errors import InvalidIdentifierError, InvalidInputError, StateConflictError


def test_opaque_identifiers_accept_valid_and_reject_unsafe() -> None:
    """Verify opaque IDs accept ASCII tokens and reject traversal/malformed strings."""
    assert str(DatasetId("ds_ngo-01")) == "ds_ngo-01"
    assert str(SnapshotId("snap_01")) == "snap_01"
    assert str(PipelineId("pipe_01")) == "pipe_01"
    assert str(PipelineVersionId("pv_01")) == "pv_01"
    assert str(ExecutionId("run_01")) == "run_01"
    assert str(ArtifactId("art_01")) == "art_01"

    for bad in (
        "",
        " ",
        "../escape",
        "ds/1",
        "ds\\1",
        "C:ds",
        "ds\x001",
        "-leading",
        "CON",
        "prn",
        "AUX",
        "nul",
        "COM1",
        "lpt9",
    ):
        with pytest.raises(InvalidIdentifierError):
            DatasetId(bad)


def test_execution_status_transitions_and_terminal_guards() -> None:
    """Verify lifecycle state table, terminal classification, and validation guard."""
    assert len(list(ExecutionStatus)) == 10
    for term in (
        ExecutionStatus.SUCCEEDED,
        ExecutionStatus.FAILED,
        ExecutionStatus.REJECTED,
        ExecutionStatus.EXPIRED,
        ExecutionStatus.CANCELLED,
    ):
        assert is_terminal_status(term) is True
        assert can_transition(term, ExecutionStatus.RUNNING) is False

    assert can_transition(ExecutionStatus.QUEUED, ExecutionStatus.RUNNING) is True
    assert (
        can_transition(ExecutionStatus.RUNNING, ExecutionStatus.PUBLISHING, validated=False)
        is False
    )
    assert (
        can_transition(ExecutionStatus.RUNNING, ExecutionStatus.PUBLISHING, validated=True) is True
    )
    assert can_transition(ExecutionStatus.PUBLISHING, ExecutionStatus.CANCELLED) is False

    with pytest.raises(StateConflictError):
        require_valid_transition(ExecutionStatus.SUCCEEDED, ExecutionStatus.RUNNING)

    assert list(ContractSeverity) == [
        ContractSeverity.CRITICAL,
        ContractSeverity.STANDARD,
        ContractSeverity.WARNING,
    ]
    assert list(ApprovalStatus) == [
        ApprovalStatus.PENDING,
        ApprovalStatus.APPROVED,
        ApprovalStatus.REJECTED,
        ApprovalStatus.EXPIRED,
    ]


def test_utc_timestamp_and_immutable_domain_refs() -> None:
    """Verify timezone-aware UTC enforcement and snapshot/pipeline reference invariants."""
    with pytest.raises(InvalidInputError):
        ensure_utc_datetime(dt.datetime(2026, 1, 5, 12, 0))

    ist = dt.timezone(dt.timedelta(hours=5, minutes=30))
    normalized = ensure_utc_datetime(dt.datetime(2026, 1, 5, 12, 0, tzinfo=ist))
    assert normalized.tzinfo == dt.UTC
    assert normalized.hour == 6

    snap = SourceSnapshotRef(
        snapshot_id=SnapshotId("snap_01"),
        dataset_id=DatasetId("ds_01"),
        sha256_hex="a" * 64,
        created_at_utc=normalized,
    )
    assert snap.immutable is True

    with pytest.raises(InvalidInputError):
        SourceSnapshotRef(
            snapshot_id=SnapshotId("snap_01"),
            dataset_id=DatasetId("ds_01"),
            sha256_hex="not-sha256",
            created_at_utc=normalized,
        )

    pv = PipelineVersionRef(
        pipeline_id=PipelineId("pipe_01"),
        version_id=PipelineVersionId("pv_01"),
        version_number=1,
        approved_at_utc=normalized,
    )
    assert pv.version_number == 1

    with pytest.raises(InvalidInputError):
        PipelineVersionRef(
            pipeline_id=PipelineId("pipe_01"),
            version_id=PipelineVersionId("pv_01"),
            version_number=0,
        )
