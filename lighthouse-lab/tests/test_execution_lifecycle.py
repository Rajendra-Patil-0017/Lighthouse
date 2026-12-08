"""Automated tests for EXP-04A execution lifecycle state machine."""

from __future__ import annotations

import pytest

from experiments.reliability import (
    TERMINAL_STATES,
    ExecutionLifecycle,
    ExecutionState,
    InvalidTransitionError,
)


def test_normal_and_approval_execution_lifecycles() -> None:
    """Verify valid happy-path and approval-path state transitions."""
    happy = ExecutionLifecycle("run_1")
    assert happy.transition(ExecutionState.RUNNING, "start") == ExecutionState.RUNNING
    happy.validated = True
    assert happy.transition(ExecutionState.PUBLISHING, "validated") == ExecutionState.PUBLISHING
    assert happy.transition(ExecutionState.SUCCEEDED, "committed") == ExecutionState.SUCCEEDED

    approval = ExecutionLifecycle("run_2")
    approval.transition(ExecutionState.RUNNING, "start")
    approval.transition(ExecutionState.AWAITING_APPROVAL, "rename_detected")
    approval.transition(ExecutionState.REVALIDATING, "human_approved")
    approval.transition(ExecutionState.RUNNING, "revalidated")
    approval.validated = True
    approval.transition(ExecutionState.PUBLISHING, "validated")
    approval.transition(ExecutionState.SUCCEEDED, "committed")
    assert len(approval.history) == 6


@pytest.mark.parametrize(
    "terminal_state",
    [
        ExecutionState.SUCCEEDED,
        ExecutionState.FAILED,
        ExecutionState.REJECTED,
        ExecutionState.EXPIRED,
        ExecutionState.CANCELLED,
    ],
)
def test_terminal_states_cannot_restart(terminal_state: ExecutionState) -> None:
    """Verify all terminal states reject subsequent transitions."""
    assert terminal_state in TERMINAL_STATES
    lc = ExecutionLifecycle("run_term")
    if terminal_state == ExecutionState.SUCCEEDED:
        lc.transition(ExecutionState.RUNNING, "start")
        lc.validated = True
        lc.transition(ExecutionState.PUBLISHING, "publish")
    elif terminal_state in {ExecutionState.REJECTED, ExecutionState.EXPIRED}:
        lc.transition(ExecutionState.RUNNING, "start")
        lc.transition(ExecutionState.AWAITING_APPROVAL, "drift")
    lc.transition(terminal_state, "finish")

    with pytest.raises(InvalidTransitionError):
        lc.transition(ExecutionState.RUNNING, "restart")


def test_lifecycle_guards_unvalidated_publish_duplicates_and_cancel_during_publish() -> None:
    """Verify duplicate hops, unvalidated publishing, and cancel-in-publish are blocked."""
    unval = ExecutionLifecycle("run_unval")
    unval.transition(ExecutionState.RUNNING, "start")
    with pytest.raises(InvalidTransitionError, match="before validation"):
        unval.transition(ExecutionState.PUBLISHING, "skip")

    with pytest.raises(InvalidTransitionError, match="Duplicate"):
        unval.transition(ExecutionState.RUNNING, "dup")

    pub = ExecutionLifecycle("run_pub")
    pub.transition(ExecutionState.RUNNING, "start")
    pub.validated = True
    pub.transition(ExecutionState.PUBLISHING, "publish")
    with pytest.raises(InvalidTransitionError, match="Disallowed"):
        pub.transition(ExecutionState.CANCELLED, "cancel_too_late")
    assert pub.state == ExecutionState.PUBLISHING
