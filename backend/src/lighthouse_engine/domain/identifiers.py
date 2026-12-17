"""Validated opaque identifiers for Lighthouse core entities."""

from __future__ import annotations

import re
from dataclasses import dataclass

from lighthouse_engine.errors import InvalidIdentifierError

OPAQUE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
WINDOWS_RESERVED_DEVICE_NAMES: frozenset[str] = frozenset(
    {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        *(f"COM{i}" for i in range(1, 10)),
        *(f"LPT{i}" for i in range(1, 10)),
    }
)


def validate_opaque_id(value: str, *, kind: str) -> str:
    """Validate that an opaque identifier is ASCII-safe and cannot form a path traversal."""
    if (
        not isinstance(value, str)
        or not OPAQUE_ID_RE.fullmatch(value)
        or value.upper() in WINDOWS_RESERVED_DEVICE_NAMES
    ):
        raise InvalidIdentifierError(
            f"Invalid {kind} identifier format.",
            context={"entity_type": kind},
        )
    return value


@dataclass(frozen=True, slots=True)
class _OpaqueId:
    """Base immutable validated identifier."""

    value: str
    _kind: str = "entity"

    def __post_init__(self) -> None:
        validate_opaque_id(self.value, kind=self._kind)

    def __str__(self) -> str:
        return self.value


@dataclass(frozen=True, slots=True)
class DatasetId(_OpaqueId):
    """Opaque validated dataset identifier."""

    _kind: str = "dataset"


@dataclass(frozen=True, slots=True)
class SnapshotId(_OpaqueId):
    """Opaque validated source snapshot identifier."""

    _kind: str = "snapshot"


@dataclass(frozen=True, slots=True)
class PipelineId(_OpaqueId):
    """Opaque validated pipeline identifier."""

    _kind: str = "pipeline"


@dataclass(frozen=True, slots=True)
class PipelineVersionId(_OpaqueId):
    """Opaque validated pipeline version identifier."""

    _kind: str = "pipeline_version"


@dataclass(frozen=True, slots=True)
class ExecutionId(_OpaqueId):
    """Opaque validated execution identifier."""

    _kind: str = "execution"


@dataclass(frozen=True, slots=True)
class ArtifactId(_OpaqueId):
    """Opaque validated output/quarantine artifact identifier."""

    _kind: str = "artifact"


@dataclass(frozen=True, slots=True)
class IngestionId(_OpaqueId):
    """Opaque validated source ingestion operation identifier."""

    _kind: str = "ingestion"


@dataclass(frozen=True, slots=True)
class MaterializationId(_OpaqueId):
    """Opaque validated connector materialization identifier."""

    _kind: str = "materialization"


@dataclass(frozen=True, slots=True)
class DeletionOperationId(_OpaqueId):
    """Opaque validated dataset deletion operation identifier."""

    _kind: str = "deletion_operation"


@dataclass(frozen=True, slots=True)
class ProfileId(_OpaqueId):
    """Opaque validated aggregate profiling record identifier."""

    _kind: str = "profile"


@dataclass(frozen=True, slots=True)
class AssessmentId(_OpaqueId):
    """Opaque validated deterministic quality assessment record identifier."""

    _kind: str = "assessment"


@dataclass(frozen=True, slots=True)
class RecommendationSetId(_OpaqueId):
    """Opaque validated deterministic recommendation set record identifier."""

    _kind: str = "recommendation_set"
