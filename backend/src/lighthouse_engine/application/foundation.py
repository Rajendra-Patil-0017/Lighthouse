"""Minimal application-layer boundary inspecting configuration and domain invariants."""

from __future__ import annotations

from typing import Any

from lighthouse_engine import __version__
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain import ContractSeverity, ExecutionStatus


def describe_foundation(config: AppConfig) -> dict[str, Any]:
    """Return read-only summary of configured foundation without creating directories."""
    return {
        "engine_version": __version__,
        "environment": config.environment,
        "workspace_initialized": config.workspace_root.is_dir(),
        "execution_states": [str(s) for s in ExecutionStatus],
        "contract_severities": [str(s) for s in ContractSeverity],
    }
