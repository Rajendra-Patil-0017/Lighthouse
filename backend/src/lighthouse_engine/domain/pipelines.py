"""Pure domain contracts for Lighthouse reusable linear pipelines (Part 4.1)."""

from __future__ import annotations

import base64
import datetime as dt
import hashlib
import hmac
import json
import secrets
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from enum import StrEnum
from types import MappingProxyType
from typing import Any

from lighthouse_engine.domain.connectors import CANONICAL_REPRESENTATION_VERSION
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    MaterializationId,
    PipelineId,
    PipelineVersionId,
    SnapshotId,
    validate_opaque_id,
)
from lighthouse_engine.domain.models import (
    SHA256_HEX_RE,
    PipelineVersionRef,
    ensure_utc_datetime,
)
from lighthouse_engine.domain.quality_contracts import QualityContractConfiguration
from lighthouse_engine.domain.transformations import (
    SAFE_TRANSFORMATION_ENGINE_VERSION,
    TRANSFORMATION_OPERATION_REGISTRY_VERSION,
    TRANSFORMED_REPRESENTATION_VERSION,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationDispositionSummary,
    TransformationInputIdentity,
    TransformationLineageContract,
    TransformationLogicalType,
    TransformationOperationId,
    TransformationSchema,
    TransformationSchemaColumn,
    validate_and_predict_output_schema,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    InvalidInputError,
    InvalidPipelineAuthorizationError,
    PipelineVersionNotApprovedError,
    StateConflictError,
)

PIPELINE_DEFINITION_SCHEMA_VERSION = "pipeline_definition_v1"
PIPELINE_VERSION_SCHEMA_VERSION = "pipeline_version_v1"
PIPELINE_EXECUTION_ENGINE_VERSION = "pipeline_execution_engine_v1"
PIPELINE_EXECUTION_RESULT_VERSION = "pipeline_execution_result_v1"

MAX_PIPELINE_STEPS = 32
MAX_PIPELINE_NAME_UTF8_BYTES = 128
MAX_PIPELINE_DESCRIPTION_UTF8_BYTES = 1_024
MAX_STEP_LABEL_UTF8_BYTES = 128
MAX_CANONICAL_PIPELINE_VERSION_BYTES = 262_144

PipelineStepId = str

_PIPELINE_DEFINITION_KEYS = frozenset(
    {
        "schema_version",
        "pipeline_id",
        "name",
        "description",
        "created_at_utc",
    }
)
_PIPELINE_STEP_KEYS = frozenset(
    {
        "step_index",
        "step_id",
        "label",
        "configuration",
    }
)
_TRANSFORMATION_CONFIG_ALL_KEYS = frozenset(
    {
        "config_version",
        "operation",
        "parameters",
        "registry_version",
        "engine_version",
        "operation_version",
    }
)
_PIPELINE_VERSION_KEYS = frozenset(
    {
        "schema_version",
        "pipeline_id",
        "version_id",
        "version_number",
        "state",
        "created_at_utc",
        "notes",
        "expected_input_schema",
        "predicted_output_schema",
        "definition_fingerprint",
        "steps",
        "quality_contract",
    }
)
_SCHEMA_KEYS = frozenset({"representation_version", "columns"})
_SCHEMA_COLUMN_KEYS = frozenset(
    {"name", "position", "column_type", "nullable", "source_column_ref"}
)
_COLUMN_TYPE_KEYS = frozenset({"logical_type", "precision", "scale"})


class PipelineDefinitionState(StrEnum):
    """Definition-layer lifecycle state distinct from approval and execution states."""

    DRAFT = "draft"
    READY_FOR_APPROVAL = "ready_for_approval"
    RETIRED = "retired"


ALLOWED_PIPELINE_DEFINITION_TRANSITIONS: Mapping[
    PipelineDefinitionState, frozenset[PipelineDefinitionState]
] = MappingProxyType(
    {
        PipelineDefinitionState.DRAFT: frozenset(
            {PipelineDefinitionState.READY_FOR_APPROVAL, PipelineDefinitionState.RETIRED}
        ),
        PipelineDefinitionState.READY_FOR_APPROVAL: frozenset(
            {PipelineDefinitionState.DRAFT, PipelineDefinitionState.RETIRED}
        ),
        PipelineDefinitionState.RETIRED: frozenset(),
    }
)


def can_transition_pipeline_definition_state(
    current: PipelineDefinitionState, target: PipelineDefinitionState
) -> bool:
    """Return whether a pipeline version definition state transition is valid."""
    return target in ALLOWED_PIPELINE_DEFINITION_TRANSITIONS.get(current, frozenset())


def require_valid_pipeline_definition_transition(
    current: PipelineDefinitionState, target: PipelineDefinitionState
) -> None:
    """Raise StateConflictError if the requested definition state transition is invalid."""
    if not can_transition_pipeline_definition_state(current, target):
        raise StateConflictError(
            "Pipeline definition transition is not permitted.",
            context={"current_state": str(current), "target_state": str(target)},
        )


class PipelineSchemaMismatchReason(StrEnum):
    """Structured mismatch classifications for incoming canonical schema checks."""

    REPRESENTATION_MISMATCH = "representation_mismatch"
    COLUMN_COUNT_MISMATCH = "column_count_mismatch"
    MISSING_EXPECTED_COLUMN = "missing_expected_column"
    UNEXPECTED_EXTRA_COLUMN = "unexpected_extra_column"
    COLUMN_ORDER_MISMATCH = "column_order_mismatch"
    COLUMN_TYPE_MISMATCH = "column_type_mismatch"
    NULLABILITY_MISMATCH = "nullability_mismatch"


def _canonical_json_bytes(payload: Mapping[str, Any]) -> bytes:
    try:
        rendered = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise InvalidInputError(
            "Pipeline definition contains non-canonical or non-finite JSON values."
        ) from exc
    return rendered.encode("utf-8")


def _require_non_bool_int(value: Any, *, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidInputError(
            f"{field_name} must be an integer.",
            context={"field": field_name},
        )
    return value


def _require_closed_mapping(
    raw: Any,
    *,
    allowed_keys: frozenset[str],
    name: str,
) -> Mapping[str, Any]:
    if not isinstance(raw, Mapping):
        raise InvalidInputError(f"{name} must be an object mapping.")
    for key in raw:
        if not isinstance(key, str):
            raise InvalidInputError(f"{name} keys must be strings.")
    extra = sorted(set(raw.keys()) - allowed_keys)
    if extra:
        raise InvalidInputError(
            f"{name} contains unsupported keys.",
            context={"field": extra[0]},
        )
    return raw


def _validate_required_text(value: Any, *, field_name: str, max_bytes: int) -> str:
    if not isinstance(value, str) or not value or not value.strip():
        raise InvalidInputError(
            f"{field_name} must be a non-empty string.",
            context={"field": field_name},
        )
    if len(value.encode("utf-8")) > max_bytes:
        raise InvalidInputError(
            f"{field_name} exceeds maximum UTF-8 byte length.",
            context={"field": field_name},
        )
    return value


def _validate_optional_text(value: Any, *, field_name: str, max_bytes: int) -> str:
    if not isinstance(value, str):
        raise InvalidInputError(
            f"{field_name} must be a string.",
            context={"field": field_name},
        )
    if len(value.encode("utf-8")) > max_bytes:
        raise InvalidInputError(
            f"{field_name} exceeds maximum UTF-8 byte length.",
            context={"field": field_name},
        )
    return value


def _parse_iso_datetime(value: Any, *, field_name: str) -> dt.datetime:
    if isinstance(value, dt.datetime):
        return ensure_utc_datetime(value, field_name=field_name)
    if not isinstance(value, str) or not value.strip():
        raise InvalidInputError(
            f"{field_name} must be an ISO-8601 datetime string.",
            context={"field": field_name},
        )
    try:
        parsed = dt.datetime.fromisoformat(value)
    except ValueError as exc:
        raise InvalidInputError(
            f"{field_name} is not a valid ISO-8601 datetime string.",
            context={"field": field_name},
        ) from exc
    return ensure_utc_datetime(parsed, field_name=field_name)


def transformation_schema_from_mapping(raw: Any) -> TransformationSchema:
    """Parse and strictly validate a canonical or transformed schema mapping."""
    checked = _require_closed_mapping(
        raw,
        allowed_keys=_SCHEMA_KEYS,
        name="transformation_schema",
    )
    rep_version = checked.get("representation_version")
    if not isinstance(rep_version, str):
        raise InvalidInputError(
            "representation_version must be a string.",
            context={"field": "representation_version"},
        )
    raw_cols = checked.get("columns")
    if not isinstance(raw_cols, Sequence) or isinstance(raw_cols, (str, bytes, bytearray)):
        raise InvalidInputError(
            "columns must be a list of column definitions.",
            context={"field": "columns"},
        )

    columns: list[TransformationSchemaColumn] = []
    for raw_col in raw_cols:
        col_map = _require_closed_mapping(
            raw_col,
            allowed_keys=_SCHEMA_COLUMN_KEYS,
            name="schema_column",
        )
        raw_type = _require_closed_mapping(
            col_map.get("column_type"),
            allowed_keys=_COLUMN_TYPE_KEYS,
            name="column_type",
        )
        raw_logical = raw_type.get("logical_type")
        if not isinstance(raw_logical, str):
            raise InvalidInputError(
                "logical_type must be a string.",
                context={"field": "logical_type"},
            )
        try:
            logical_type = TransformationLogicalType(raw_logical)
        except ValueError as exc:
            raise InvalidInputError(
                "Unsupported column logical_type.",
                context={"field": "logical_type"},
            ) from exc

        col_type = TransformationColumnType(
            logical_type=logical_type,
            precision=raw_type.get("precision"),
            scale=raw_type.get("scale"),
        )
        columns.append(
            TransformationSchemaColumn(
                name=col_map.get("name"),  # type: ignore[arg-type]
                position=col_map.get("position"),  # type: ignore[arg-type]
                column_type=col_type,
                nullable=col_map.get("nullable", True),
                source_column_ref=col_map.get("source_column_ref"),
            )
        )

    return TransformationSchema(columns=tuple(columns), representation_version=rep_version)


@dataclass(frozen=True, slots=True)
class PipelineStepSchemaTransition:
    """Predicted input-to-output schema contract for one ordered pipeline step."""

    step_index: int
    step_id: PipelineStepId
    operation: TransformationOperationId
    input_schema: TransformationSchema
    output_schema: TransformationSchema


@dataclass(frozen=True, slots=True)
class PipelineSchemaIssue:
    """Single deterministic schema incompatibility entry."""

    reason: PipelineSchemaMismatchReason
    column_name: str | None = None
    expected_position: int | None = None
    actual_position: int | None = None
    detail: str = ""


@dataclass(frozen=True, slots=True)
class PipelineSchemaCompatibilityResult:
    """Result of comparing an incoming canonical schema against expected input schema."""

    is_compatible: bool
    expected_schema_fingerprint: str
    actual_schema_fingerprint: str
    issues: tuple[PipelineSchemaIssue, ...] = ()


def compare_expected_canonical_schema(
    expected: TransformationSchema,
    actual: TransformationSchema,
) -> PipelineSchemaCompatibilityResult:
    """Compare incoming schema against expected canonical_v1 contract without auto-mapping."""
    if not isinstance(expected, TransformationSchema):
        raise InvalidInputError("expected must be a TransformationSchema.")
    if not isinstance(actual, TransformationSchema):
        raise InvalidInputError("actual must be a TransformationSchema.")
    if expected.representation_version != CANONICAL_REPRESENTATION_VERSION:
        raise InvalidInputError(
            "Pipeline expected_input_schema must use canonical_v1 representation.",
            context={"field": "expected_input_schema"},
        )

    issues: list[PipelineSchemaIssue] = []
    if actual.representation_version != CANONICAL_REPRESENTATION_VERSION:
        issues.append(
            PipelineSchemaIssue(
                reason=PipelineSchemaMismatchReason.REPRESENTATION_MISMATCH,
                detail="Incoming schema must use canonical_v1 representation.",
            )
        )

    if len(actual.columns) != len(expected.columns):
        issues.append(
            PipelineSchemaIssue(
                reason=PipelineSchemaMismatchReason.COLUMN_COUNT_MISMATCH,
                detail=(
                    f"Expected {len(expected.columns)} columns, received {len(actual.columns)}."
                ),
            )
        )

    actual_by_name = {col.name: col for col in actual.columns}
    expected_by_name = {col.name: col for col in expected.columns}

    for exp_col in expected.columns:
        act_col = actual_by_name.get(exp_col.name)
        if act_col is None:
            issues.append(
                PipelineSchemaIssue(
                    reason=PipelineSchemaMismatchReason.MISSING_EXPECTED_COLUMN,
                    column_name=exp_col.name,
                    expected_position=exp_col.position,
                    detail="Expected column is missing from incoming schema.",
                )
            )
            continue
        if act_col.position != exp_col.position:
            issues.append(
                PipelineSchemaIssue(
                    reason=PipelineSchemaMismatchReason.COLUMN_ORDER_MISMATCH,
                    column_name=exp_col.name,
                    expected_position=exp_col.position,
                    actual_position=act_col.position,
                    detail="Column position does not match expected order.",
                )
            )
        if act_col.column_type != exp_col.column_type:
            issues.append(
                PipelineSchemaIssue(
                    reason=PipelineSchemaMismatchReason.COLUMN_TYPE_MISMATCH,
                    column_name=exp_col.name,
                    expected_position=exp_col.position,
                    actual_position=act_col.position,
                    detail="Column type does not match expected type.",
                )
            )
        if act_col.nullable != exp_col.nullable:
            issues.append(
                PipelineSchemaIssue(
                    reason=PipelineSchemaMismatchReason.NULLABILITY_MISMATCH,
                    column_name=exp_col.name,
                    expected_position=exp_col.position,
                    actual_position=act_col.position,
                    detail="Column nullability does not match expected contract.",
                )
            )

    for act_col in actual.columns:
        if act_col.name not in expected_by_name:
            issues.append(
                PipelineSchemaIssue(
                    reason=PipelineSchemaMismatchReason.UNEXPECTED_EXTRA_COLUMN,
                    column_name=act_col.name,
                    actual_position=act_col.position,
                    detail="Incoming schema contains unexpected column.",
                )
            )

    return PipelineSchemaCompatibilityResult(
        is_compatible=len(issues) == 0,
        expected_schema_fingerprint=expected.schema_fingerprint(),
        actual_schema_fingerprint=actual.schema_fingerprint(),
        issues=tuple(issues),
    )


@dataclass(frozen=True, slots=True)
class PipelineStepDefinition:
    """Single ordered linear step wrapping one validated Part 3.3 transformation."""

    step_index: int
    step_id: PipelineStepId
    configuration: TransformationConfiguration
    label: str | None = None

    def __post_init__(self) -> None:
        idx = _require_non_bool_int(self.step_index, field_name="step_index")
        if idx < 0:
            raise InvalidInputError(
                "step_index must be non-negative.",
                context={"field": "step_index"},
            )
        validate_opaque_id(self.step_id, kind="pipeline_step")
        if not isinstance(self.configuration, TransformationConfiguration):
            raise InvalidInputError(
                "configuration must be a TransformationConfiguration.",
                context={"field": "configuration"},
            )
        if self.label is not None:
            _validate_required_text(
                self.label,
                field_name="label",
                max_bytes=MAX_STEP_LABEL_UTF8_BYTES,
            )

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> PipelineStepDefinition:
        checked = _require_closed_mapping(
            raw,
            allowed_keys=_PIPELINE_STEP_KEYS,
            name="pipeline_step",
        )
        raw_cfg = _require_closed_mapping(
            checked.get("configuration"),
            allowed_keys=_TRANSFORMATION_CONFIG_ALL_KEYS,
            name="pipeline_step.configuration",
        )
        if "registry_version" in raw_cfg and (
            raw_cfg["registry_version"] != TRANSFORMATION_OPERATION_REGISTRY_VERSION
        ):
            raise InvalidInputError(
                "Unsupported transformation registry_version in pipeline step.",
                context={"field": "registry_version"},
            )
        if "engine_version" in raw_cfg and (
            raw_cfg["engine_version"] != SAFE_TRANSFORMATION_ENGINE_VERSION
        ):
            raise InvalidInputError(
                "Unsupported transformation engine_version in pipeline step.",
                context={"field": "engine_version"},
            )

        input_cfg: dict[str, Any] = {
            key: raw_cfg[key]
            for key in ("config_version", "operation", "parameters")
            if key in raw_cfg
        }
        parsed_cfg = TransformationConfiguration.from_mapping(input_cfg)
        if "operation_version" in raw_cfg and (
            raw_cfg["operation_version"] != parsed_cfg.operation_version
        ):
            raise InvalidInputError(
                "operation_version does not match transformation operation.",
                context={"field": "operation_version"},
            )

        return cls(
            step_index=checked.get("step_index"),  # type: ignore[arg-type]
            step_id=checked.get("step_id"),  # type: ignore[arg-type]
            configuration=parsed_cfg,
            label=checked.get("label"),
        )

    def to_canonical_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "step_index": self.step_index,
            "step_id": self.step_id,
            "configuration": self.configuration.to_canonical_dict(),
        }
        if self.label is not None:
            payload["label"] = self.label
        return payload

    def step_fingerprint(self) -> str:
        return hashlib.sha256(_canonical_json_bytes(self.to_canonical_dict())).hexdigest()


def validate_linear_pipeline_schema_chain(
    expected_input_schema: TransformationSchema,
    steps: tuple[PipelineStepDefinition, ...],
) -> tuple[PipelineStepSchemaTransition, ...]:
    """Validate ordered steps sequentially against predicted step-by-step schemas."""
    if not isinstance(expected_input_schema, TransformationSchema):
        raise InvalidInputError("expected_input_schema must be a TransformationSchema.")
    if expected_input_schema.representation_version != CANONICAL_REPRESENTATION_VERSION:
        raise InvalidInputError(
            "Pipeline expected_input_schema must use canonical_v1 representation.",
            context={"field": "expected_input_schema"},
        )
    if not isinstance(steps, tuple) or not (1 <= len(steps) <= MAX_PIPELINE_STEPS):
        raise InvalidInputError(
            f"Pipeline must contain between 1 and {MAX_PIPELINE_STEPS} ordered steps.",
            context={"field": "steps"},
        )

    seen_step_ids: set[str] = set()
    transitions: list[PipelineStepSchemaTransition] = []
    current_schema = expected_input_schema

    for expected_idx, step in enumerate(steps):
        if not isinstance(step, PipelineStepDefinition):
            raise InvalidInputError(
                "steps must contain PipelineStepDefinition instances.",
                context={"field": "steps"},
            )
        if step.step_index != expected_idx:
            raise InvalidInputError(
                "Pipeline steps must have contiguous zero-based step_index ordering.",
                context={"field": "steps", "expected_index": expected_idx},
            )
        if step.step_id in seen_step_ids:
            raise InvalidInputError(
                "Duplicate step_id within pipeline version.",
                context={"field": "step_id"},
            )
        seen_step_ids.add(step.step_id)

        next_schema = validate_and_predict_output_schema(step.configuration, current_schema)
        transitions.append(
            PipelineStepSchemaTransition(
                step_index=step.step_index,
                step_id=step.step_id,
                operation=step.configuration.operation,
                input_schema=current_schema,
                output_schema=next_schema,
            )
        )
        current_schema = next_schema

    return tuple(transitions)


@dataclass(frozen=True, slots=True)
class PipelineDefinition:
    """Reusable, dataset-agnostic logical pipeline container."""

    pipeline_id: PipelineId
    name: str
    created_at_utc: dt.datetime
    description: str = ""
    schema_version: str = PIPELINE_DEFINITION_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if self.schema_version != PIPELINE_DEFINITION_SCHEMA_VERSION:
            raise InvalidInputError(
                "Unsupported pipeline definition schema_version.",
                context={"field": "schema_version"},
            )
        if not isinstance(self.pipeline_id, PipelineId):
            raise InvalidInputError(
                "pipeline_id must be a PipelineId.",
                context={"field": "pipeline_id"},
            )
        _validate_required_text(
            self.name,
            field_name="name",
            max_bytes=MAX_PIPELINE_NAME_UTF8_BYTES,
        )
        _validate_optional_text(
            self.description,
            field_name="description",
            max_bytes=MAX_PIPELINE_DESCRIPTION_UTF8_BYTES,
        )
        normalized_created = ensure_utc_datetime(self.created_at_utc, field_name="created_at_utc")
        object.__setattr__(self, "created_at_utc", normalized_created)

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> PipelineDefinition:
        checked = _require_closed_mapping(
            raw,
            allowed_keys=_PIPELINE_DEFINITION_KEYS,
            name="pipeline_definition",
        )
        schema_version = checked.get("schema_version", PIPELINE_DEFINITION_SCHEMA_VERSION)
        if not isinstance(schema_version, str):
            raise InvalidInputError("schema_version must be a string.")
        raw_pipeline_id = checked.get("pipeline_id")
        if not isinstance(raw_pipeline_id, str):
            raise InvalidInputError(
                "pipeline_id must be a string.",
                context={"field": "pipeline_id"},
            )
        return cls(
            pipeline_id=PipelineId(validate_opaque_id(raw_pipeline_id, kind="pipeline")),
            name=checked.get("name"),  # type: ignore[arg-type]
            description=checked.get("description", ""),
            created_at_utc=_parse_iso_datetime(
                checked.get("created_at_utc"), field_name="created_at_utc"
            ),
            schema_version=schema_version,
        )

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "pipeline_id": str(self.pipeline_id),
            "name": self.name,
            "description": self.description,
            "created_at_utc": self.created_at_utc.isoformat(),
        }


@dataclass(frozen=True, slots=True)
class PipelineVersionDefinition:
    """Immutable, version-specific linear pipeline definition with predicted output schema."""

    pipeline_id: PipelineId
    version_id: PipelineVersionId
    version_number: int
    expected_input_schema: TransformationSchema
    steps: tuple[PipelineStepDefinition, ...]
    created_at_utc: dt.datetime
    state: PipelineDefinitionState = PipelineDefinitionState.DRAFT
    notes: str = ""
    schema_version: str = PIPELINE_VERSION_SCHEMA_VERSION
    quality_contract: QualityContractConfiguration = field(
        default_factory=QualityContractConfiguration
    )

    def __post_init__(self) -> None:
        if self.schema_version != PIPELINE_VERSION_SCHEMA_VERSION:
            raise InvalidInputError(
                "Unsupported pipeline version schema_version.",
                context={"field": "schema_version"},
            )
        if not isinstance(self.pipeline_id, PipelineId):
            raise InvalidInputError(
                "pipeline_id must be a PipelineId.",
                context={"field": "pipeline_id"},
            )
        if not isinstance(self.version_id, PipelineVersionId):
            raise InvalidInputError(
                "version_id must be a PipelineVersionId.",
                context={"field": "version_id"},
            )
        ver_num = _require_non_bool_int(self.version_number, field_name="version_number")
        if ver_num < 1:
            raise InvalidInputError(
                "version_number must be at least 1.",
                context={"field": "version_number"},
            )
        if not isinstance(self.state, PipelineDefinitionState):
            raise InvalidInputError(
                "Unsupported pipeline definition state.",
                context={"field": "state"},
            )
        _validate_optional_text(
            self.notes,
            field_name="notes",
            max_bytes=MAX_PIPELINE_DESCRIPTION_UTF8_BYTES,
        )
        normalized_created = ensure_utc_datetime(self.created_at_utc, field_name="created_at_utc")
        object.__setattr__(self, "created_at_utc", normalized_created)

        # Enforce end-to-end linear step schema compatibility at construction time.
        validate_linear_pipeline_schema_chain(self.expected_input_schema, self.steps)
        if not isinstance(self.quality_contract, QualityContractConfiguration):
            raise InvalidInputError(
                "quality_contract must be a validated QualityContractConfiguration."
            )
        object.__setattr__(
            self,
            "quality_contract",
            self.quality_contract.for_schema(self.predicted_output_schema()),
        )

        encoded = _canonical_json_bytes(self.to_canonical_dict())
        if len(encoded) > MAX_CANONICAL_PIPELINE_VERSION_BYTES:
            raise InvalidInputError(
                "Canonical pipeline version exceeds maximum allowed UTF-8 bytes.",
                context={"field": "pipeline_version"},
            )

    def step_transitions(self) -> tuple[PipelineStepSchemaTransition, ...]:
        """Return ordered step-by-step schema transitions from expected_input_schema."""
        return validate_linear_pipeline_schema_chain(self.expected_input_schema, self.steps)

    def predicted_output_schema(self) -> TransformationSchema:
        """Return the final predicted transformed_tabular_v1 output schema."""
        return self.step_transitions()[-1].output_schema

    def definition_fingerprint(self) -> str:
        """Deterministic SHA-256 of immutable semantic definition excluding lifecycle state."""
        predicted = self.predicted_output_schema()
        semantic_payload = {
            "schema_version": self.schema_version,
            "pipeline_id": str(self.pipeline_id),
            "version_id": str(self.version_id),
            "version_number": self.version_number,
            "expected_input_schema": self.expected_input_schema.to_canonical_dict(),
            "expected_input_schema_fingerprint": self.expected_input_schema.schema_fingerprint(),
            "predicted_output_schema": predicted.to_canonical_dict(),
            "predicted_output_schema_fingerprint": predicted.schema_fingerprint(),
            "steps": [step.to_canonical_dict() for step in self.steps],
        }
        if (
            self.quality_contract.rules
            or self.quality_contract.is_v2
            or self.quality_contract.duplicate_handling is not None
        ):
            semantic_payload["quality_contract"] = self.quality_contract.to_canonical_dict()
        return hashlib.sha256(_canonical_json_bytes(semantic_payload)).hexdigest()

    def with_state(self, target_state: PipelineDefinitionState) -> PipelineVersionDefinition:
        """Return a copy transitioned to target_state if allowed by definition lifecycle rules."""
        if not isinstance(target_state, PipelineDefinitionState):
            raise InvalidInputError(
                "Unsupported pipeline definition state.",
                context={"field": "state"},
            )
        require_valid_pipeline_definition_transition(self.state, target_state)
        return replace(self, state=target_state)

    def to_version_ref(self, *, approved_at_utc: dt.datetime | None = None) -> PipelineVersionRef:
        """Build an immutable PipelineVersionRef without inventing approval state."""
        return PipelineVersionRef(
            pipeline_id=self.pipeline_id,
            version_id=self.version_id,
            version_number=self.version_number,
            approved_at_utc=approved_at_utc,
        )

    def validate_incoming_canonical_schema(
        self, incoming_schema: TransformationSchema
    ) -> PipelineSchemaCompatibilityResult:
        """Check whether an incoming canonical_v1 schema satisfies expected_input_schema."""
        return compare_expected_canonical_schema(self.expected_input_schema, incoming_schema)

    def to_canonical_dict(self) -> dict[str, Any]:
        payload = {
            "schema_version": self.schema_version,
            "pipeline_id": str(self.pipeline_id),
            "version_id": str(self.version_id),
            "version_number": self.version_number,
            "state": str(self.state),
            "created_at_utc": self.created_at_utc.isoformat(),
            "notes": self.notes,
            "expected_input_schema": self.expected_input_schema.to_canonical_dict(),
            "predicted_output_schema": self.predicted_output_schema().to_canonical_dict(),
            "definition_fingerprint": self.definition_fingerprint(),
            "steps": [step.to_canonical_dict() for step in self.steps],
        }
        if (
            self.quality_contract.rules
            or self.quality_contract.is_v2
            or self.quality_contract.duplicate_handling is not None
        ):
            payload["quality_contract"] = self.quality_contract.to_canonical_dict()
        return payload

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> PipelineVersionDefinition:
        checked = _require_closed_mapping(
            raw,
            allowed_keys=_PIPELINE_VERSION_KEYS,
            name="pipeline_version",
        )
        schema_version = checked.get("schema_version", PIPELINE_VERSION_SCHEMA_VERSION)
        if not isinstance(schema_version, str):
            raise InvalidInputError("schema_version must be a string.")

        raw_state = checked.get("state", PipelineDefinitionState.DRAFT.value)
        if not isinstance(raw_state, str):
            raise InvalidInputError("state must be a string.", context={"field": "state"})
        try:
            state = PipelineDefinitionState(raw_state)
        except ValueError as exc:
            raise InvalidInputError(
                "Unsupported pipeline definition state.",
                context={"field": "state"},
            ) from exc

        expected_schema = transformation_schema_from_mapping(checked.get("expected_input_schema"))
        raw_quality_contract = checked.get("quality_contract")
        quality_contract = (
            QualityContractConfiguration()
            if raw_quality_contract is None
            else QualityContractConfiguration.from_mapping(raw_quality_contract)
        )

        raw_steps = checked.get("steps")
        if not isinstance(raw_steps, Sequence) or isinstance(raw_steps, (str, bytes, bytearray)):
            raise InvalidInputError(
                "steps must be a list of pipeline steps.",
                context={"field": "steps"},
            )
        steps = tuple(
            PipelineStepDefinition.from_mapping(
                _require_closed_mapping(s, allowed_keys=_PIPELINE_STEP_KEYS, name="pipeline_step")
            )
            for s in raw_steps
        )

        raw_pipeline_id = checked.get("pipeline_id")
        if not isinstance(raw_pipeline_id, str):
            raise InvalidInputError(
                "pipeline_id must be a string.",
                context={"field": "pipeline_id"},
            )
        raw_version_id = checked.get("version_id")
        if not isinstance(raw_version_id, str):
            raise InvalidInputError(
                "version_id must be a string.",
                context={"field": "version_id"},
            )

        instance = cls(
            pipeline_id=PipelineId(validate_opaque_id(raw_pipeline_id, kind="pipeline")),
            version_id=PipelineVersionId(
                validate_opaque_id(raw_version_id, kind="pipeline_version")
            ),
            version_number=checked.get("version_number"),  # type: ignore[arg-type]
            expected_input_schema=expected_schema,
            steps=steps,
            created_at_utc=_parse_iso_datetime(
                checked.get("created_at_utc"), field_name="created_at_utc"
            ),
            state=state,
            notes=checked.get("notes", ""),
            schema_version=schema_version,
            quality_contract=quality_contract,
        )

        if "predicted_output_schema" in checked:
            declared_out = transformation_schema_from_mapping(checked["predicted_output_schema"])
            if (
                declared_out.schema_fingerprint()
                != instance.predicted_output_schema().schema_fingerprint()
            ):
                raise InvalidInputError(
                    "predicted_output_schema does not match linear step schema prediction.",
                    context={"field": "predicted_output_schema"},
                )

        if "definition_fingerprint" in checked:
            declared_fp = checked["definition_fingerprint"]
            if not isinstance(declared_fp, str) or not SHA256_HEX_RE.fullmatch(declared_fp):
                raise InvalidInputError(
                    "definition_fingerprint must be a lowercase 64-character SHA-256 hex digest.",
                    context={"field": "definition_fingerprint"},
                )
            if declared_fp != instance.definition_fingerprint():
                raise InvalidInputError(
                    "definition_fingerprint does not match canonical pipeline version.",
                    context={"field": "definition_fingerprint"},
                )

        return instance


def _require_sha256_hex(value: Any, *, field_name: str) -> str:
    if not isinstance(value, str) or not SHA256_HEX_RE.fullmatch(value):
        raise InvalidInputError(
            f"{field_name} must be a lowercase 64-character SHA-256 hex digest.",
            context={"field": field_name},
        )
    return value


@dataclass(frozen=True, slots=True)
class PipelineStepExecutionOutcome:
    """Immutable verified execution outcome for one ordered linear pipeline step."""

    step_index: int
    step_id: PipelineStepId
    operation: TransformationOperationId
    configuration_fingerprint: str
    execution_identity_fingerprint: str
    input_representation_version: str
    input_schema_fingerprint: str
    output_representation_version: str
    output_schema_fingerprint: str
    disposition: TransformationDispositionSummary
    lineage: TransformationLineageContract
    sidecar_lineage_relpath: str | None = None

    def __post_init__(self) -> None:
        idx = _require_non_bool_int(self.step_index, field_name="step_index")
        if idx < 0:
            raise InvalidInputError("step_index must be non-negative.")
        validate_opaque_id(self.step_id, kind="pipeline_step")
        if not isinstance(self.operation, TransformationOperationId):
            raise InvalidInputError("Unsupported step operation.")
        _require_sha256_hex(self.configuration_fingerprint, field_name="configuration_fingerprint")
        _require_sha256_hex(
            self.execution_identity_fingerprint,
            field_name="execution_identity_fingerprint",
        )
        if self.input_representation_version not in {
            CANONICAL_REPRESENTATION_VERSION,
            TRANSFORMED_REPRESENTATION_VERSION,
        }:
            raise InvalidInputError("Unsupported step input_representation_version.")
        if self.output_representation_version != TRANSFORMED_REPRESENTATION_VERSION:
            raise DataIntegrityError(
                "Pipeline step output must use transformed_tabular_v1 representation."
            )
        _require_sha256_hex(self.input_schema_fingerprint, field_name="input_schema_fingerprint")
        _require_sha256_hex(self.output_schema_fingerprint, field_name="output_schema_fingerprint")
        if not isinstance(self.disposition, TransformationDispositionSummary):
            raise InvalidInputError("disposition must be a TransformationDispositionSummary.")
        if self.disposition.operation != self.operation:
            raise DataIntegrityError("Step disposition operation disagrees with step operation.")
        if not isinstance(self.lineage, TransformationLineageContract):
            raise InvalidInputError("lineage must be a TransformationLineageContract.")
        if self.lineage.parent_row_count != self.disposition.input_row_count:
            raise DataIntegrityError("Step lineage parent_row_count disagrees with disposition.")
        if self.lineage.retained_row_count != self.disposition.output_row_count:
            raise DataIntegrityError("Step lineage retained_row_count disagrees with disposition.")
        if self.sidecar_lineage_relpath is not None:
            _validate_required_text(
                self.sidecar_lineage_relpath,
                field_name="sidecar_lineage_relpath",
                max_bytes=512,
            )

    def to_canonical_dict(self) -> dict[str, Any]:
        lineage_payload: dict[str, Any] = {
            "parent_artifact_id": str(self.lineage.parent_artifact_id),
            "parent_row_count": self.lineage.parent_row_count,
            "retained_row_count": self.lineage.retained_row_count,
            "removed_row_count": self.lineage.removed_row_count,
            "lineage_strategy": self.lineage.lineage_strategy,
        }
        if self.lineage.lineage_strategy == "explicit_survivor_map":
            lineage_payload["retained_input_ordinals"] = list(
                self.lineage.retained_input_ordinals or ()
            )
            lineage_payload["sample_or_bounded_mappings"] = [
                [mapping.removed_input_ordinal, mapping.survivor_input_ordinal]
                for mapping in self.lineage.sample_or_bounded_mappings
            ]
        payload: dict[str, Any] = {
            "step_index": self.step_index,
            "step_id": self.step_id,
            "operation": str(self.operation),
            "configuration_fingerprint": self.configuration_fingerprint,
            "execution_identity_fingerprint": self.execution_identity_fingerprint,
            "input_representation_version": self.input_representation_version,
            "input_schema_fingerprint": self.input_schema_fingerprint,
            "output_representation_version": self.output_representation_version,
            "output_schema_fingerprint": self.output_schema_fingerprint,
            "disposition": {
                "input_row_count": self.disposition.input_row_count,
                "output_row_count": self.disposition.output_row_count,
                "retained_row_count": self.disposition.retained_row_count,
                "removed_row_count": self.disposition.removed_row_count,
                "quarantined_row_count": self.disposition.quarantined_row_count,
                "affected_row_count": self.disposition.affected_row_count,
                "changed_cell_count": self.disposition.changed_cell_count,
                "changed_column_count": self.disposition.changed_column_count,
            },
            "lineage": lineage_payload,
        }
        if self.sidecar_lineage_relpath is not None:
            payload["sidecar_lineage_relpath"] = self.sidecar_lineage_relpath
        return payload


@dataclass(frozen=True, slots=True)
class PipelineExecutionProvenance:
    """Complete verified provenance record for one completed linear pipeline execution."""

    pipeline_id: PipelineId
    version_id: PipelineVersionId
    version_number: int
    definition_fingerprint: str
    dataset_id: DatasetId
    source_snapshot_id: SnapshotId
    source_materialization_id: MaterializationId
    input_artifact_id: ArtifactId
    input_artifact_sha256: str
    input_representation_version: str
    input_schema_fingerprint: str
    output_representation_version: str
    output_schema: TransformationSchema
    output_schema_fingerprint: str
    completed_step_count: int
    step_outcomes: tuple[PipelineStepExecutionOutcome, ...]
    engine_version: str = PIPELINE_EXECUTION_ENGINE_VERSION
    execution_result_version: str = PIPELINE_EXECUTION_RESULT_VERSION

    def __post_init__(self) -> None:
        if self.engine_version != PIPELINE_EXECUTION_ENGINE_VERSION:
            raise InvalidInputError("Unsupported pipeline engine_version.")
        if self.execution_result_version != PIPELINE_EXECUTION_RESULT_VERSION:
            raise InvalidInputError("Unsupported execution_result_version.")
        if not isinstance(self.pipeline_id, PipelineId):
            raise InvalidInputError("pipeline_id must be a PipelineId.")
        if not isinstance(self.version_id, PipelineVersionId):
            raise InvalidInputError("version_id must be a PipelineVersionId.")
        ver = _require_non_bool_int(self.version_number, field_name="version_number")
        if ver < 1:
            raise InvalidInputError("version_number must be at least 1.")
        _require_sha256_hex(self.definition_fingerprint, field_name="definition_fingerprint")
        if not isinstance(self.dataset_id, DatasetId):
            raise InvalidInputError("dataset_id must be a DatasetId.")
        if not isinstance(self.source_snapshot_id, SnapshotId):
            raise InvalidInputError("source_snapshot_id must be a SnapshotId.")
        if not isinstance(self.source_materialization_id, MaterializationId):
            raise InvalidInputError("source_materialization_id must be a MaterializationId.")
        if not isinstance(self.input_artifact_id, ArtifactId):
            raise InvalidInputError("input_artifact_id must be an ArtifactId.")
        _require_sha256_hex(self.input_artifact_sha256, field_name="input_artifact_sha256")
        if self.input_representation_version != CANONICAL_REPRESENTATION_VERSION:
            raise DataIntegrityError(
                "Pipeline execution requires canonical_v1 as its input representation."
            )
        _require_sha256_hex(self.input_schema_fingerprint, field_name="input_schema_fingerprint")
        if self.output_representation_version != TRANSFORMED_REPRESENTATION_VERSION:
            raise DataIntegrityError(
                "Pipeline output representation must be transformed_tabular_v1."
            )
        if not isinstance(self.output_schema, TransformationSchema):
            raise InvalidInputError("output_schema must be a TransformationSchema.")
        if self.output_schema.representation_version != TRANSFORMED_REPRESENTATION_VERSION:
            raise DataIntegrityError("Pipeline output_schema must use transformed_tabular_v1.")
        _require_sha256_hex(self.output_schema_fingerprint, field_name="output_schema_fingerprint")
        if self.output_schema.schema_fingerprint() != self.output_schema_fingerprint:
            raise DataIntegrityError("output_schema_fingerprint disagrees with output_schema.")

        if not isinstance(self.step_outcomes, tuple) or not self.step_outcomes:
            raise DataIntegrityError("Completed pipeline provenance must contain executed steps.")
        comp_cnt = _require_non_bool_int(
            self.completed_step_count, field_name="completed_step_count"
        )
        if comp_cnt != len(self.step_outcomes):
            raise DataIntegrityError(
                "Partially completed pipeline cannot form completed execution provenance."
            )

        expected_in_rep = self.input_representation_version
        expected_in_fp = self.input_schema_fingerprint
        expected_in_rows: int | None = None
        for expected_idx, outcome in enumerate(self.step_outcomes):
            if not isinstance(outcome, PipelineStepExecutionOutcome):
                raise InvalidInputError("step_outcomes must contain PipelineStepExecutionOutcome.")
            if outcome.step_index != expected_idx:
                raise DataIntegrityError("Executed step outcomes must follow contiguous order.")
            if outcome.input_representation_version != expected_in_rep:
                raise DataIntegrityError("Step input representation mismatch in pipeline chain.")
            if outcome.input_schema_fingerprint != expected_in_fp:
                raise DataIntegrityError("Step input schema continuity mismatch in pipeline chain.")
            if (
                expected_in_rows is not None
                and outcome.disposition.input_row_count != expected_in_rows
            ):
                raise DataIntegrityError("Step row count continuity mismatch in pipeline chain.")
            expected_in_rep = outcome.output_representation_version
            expected_in_fp = outcome.output_schema_fingerprint
            expected_in_rows = outcome.disposition.output_row_count

        if expected_in_fp != self.output_schema_fingerprint:
            raise DataIntegrityError("Final step output schema disagrees with pipeline output.")

    @property
    def input_row_count(self) -> int:
        return self.step_outcomes[0].disposition.input_row_count

    @property
    def output_row_count(self) -> int:
        return self.step_outcomes[-1].disposition.output_row_count

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "execution_result_version": self.execution_result_version,
            "engine_version": self.engine_version,
            "pipeline_id": str(self.pipeline_id),
            "version_id": str(self.version_id),
            "version_number": self.version_number,
            "definition_fingerprint": self.definition_fingerprint,
            "dataset_id": str(self.dataset_id),
            "source_snapshot_id": str(self.source_snapshot_id),
            "source_materialization_id": str(self.source_materialization_id),
            "input_artifact_id": str(self.input_artifact_id),
            "input_artifact_sha256": self.input_artifact_sha256,
            "input_representation_version": self.input_representation_version,
            "input_schema_fingerprint": self.input_schema_fingerprint,
            "output_representation_version": self.output_representation_version,
            "output_schema": self.output_schema.to_canonical_dict(),
            "output_schema_fingerprint": self.output_schema_fingerprint,
            "completed_step_count": self.completed_step_count,
            "input_row_count": self.input_row_count,
            "output_row_count": self.output_row_count,
            "step_outcomes": [s.to_canonical_dict() for s in self.step_outcomes],
        }


# ---------------------------------------------------------------------------
# Approval Governance & Signed Single-Use Authorization Tokens (Part 4.3)
# ---------------------------------------------------------------------------

PIPELINE_TOKEN_PREFIX = "lh_pipauth_v"
PIPELINE_TOKEN_PURPOSE = "pipeline_execution"


class PipelineVersionApprovalStatus(StrEnum):
    """Explicit governance approval states for immutable pipeline versions (Part 4.3)."""

    DRAFT = "draft"
    APPROVED = "approved"
    REJECTED = "rejected"
    RETIRED = "retired"


ALLOWED_PIPELINE_APPROVAL_TRANSITIONS: Mapping[
    PipelineVersionApprovalStatus, frozenset[PipelineVersionApprovalStatus]
] = MappingProxyType(
    {
        PipelineVersionApprovalStatus.DRAFT: frozenset(
            {
                PipelineVersionApprovalStatus.APPROVED,
                PipelineVersionApprovalStatus.REJECTED,
                PipelineVersionApprovalStatus.RETIRED,
            }
        ),
        PipelineVersionApprovalStatus.APPROVED: frozenset({PipelineVersionApprovalStatus.RETIRED}),
        PipelineVersionApprovalStatus.REJECTED: frozenset({PipelineVersionApprovalStatus.RETIRED}),
        PipelineVersionApprovalStatus.RETIRED: frozenset(),
    }
)


def can_transition_pipeline_approval_status(
    current: PipelineVersionApprovalStatus,
    target: PipelineVersionApprovalStatus,
) -> bool:
    """Return whether a pipeline version approval-state transition is permitted."""
    return target in ALLOWED_PIPELINE_APPROVAL_TRANSITIONS.get(current, frozenset())


def require_valid_pipeline_approval_transition(
    current: PipelineVersionApprovalStatus,
    target: PipelineVersionApprovalStatus,
) -> None:
    """Raise StateConflictError if an approval-state transition is disallowed."""
    if not can_transition_pipeline_approval_status(current, target):
        raise StateConflictError(
            "Pipeline version approval transition is not permitted.",
            context={"current_status": str(current), "target_status": str(target)},
        )


@dataclass(frozen=True, slots=True)
class PipelineAuthorizationTokenPayload:
    """Verified server-issued authorization token claims bound to version and dataset state."""

    token_version: int
    purpose: str
    pipeline_id: str
    version_id: str
    version_number: int
    definition_fingerprint: str
    engine_version: str
    dataset_id: str
    source_snapshot_id: str
    materialization_id: str
    input_artifact_id: str
    input_artifact_sha256: str
    input_schema_fingerprint: str
    output_schema_fingerprint: str
    explicit_confirmation: bool
    issued_at_epoch: int
    expires_at_epoch: int
    nonce: str


def _pip_b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _pip_b64url_decode(segment: str) -> bytes:
    if not segment or not isinstance(segment, str):
        raise ValueError("empty segment")
    if any(ch in segment for ch in ("\r", "\n", " ", "\t", "=")):
        raise ValueError("invalid base64url characters")
    padded = segment + ("=" * ((4 - len(segment) % 4) % 4))
    decoded = base64.urlsafe_b64decode(padded.encode("ascii"))
    if _pip_b64url_encode(decoded) != segment:
        raise ValueError("non-canonical base64url encoding")
    return decoded


def compute_pipeline_nonce_sha256(nonce: str) -> str:
    """Hash authorization nonce without persisting raw token secrets."""
    return hashlib.sha256(nonce.encode("utf-8")).hexdigest()


def compute_pipeline_token_sha256(token: str) -> str:
    """Hash full signed pipeline authorization token for safe replay detection."""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def issue_pipeline_authorization_token(
    *,
    signing_secret: bytes,
    pipeline_version: PipelineVersionDefinition,
    approval_status: PipelineVersionApprovalStatus,
    materialization_id: MaterializationId,
    input_identity: TransformationInputIdentity,
    output_schema_fingerprint: str,
    explicit_confirmation: bool,
    ttl_seconds: int = 600,
    token_version: int = 1,
    clock: Callable[[], float] | None = None,
    nonce_factory: Callable[[], str] | None = None,
) -> tuple[str, PipelineAuthorizationTokenPayload]:
    """Issue HMAC-SHA256 authorization bound to exact approved version & canonical dataset."""
    if not isinstance(signing_secret, bytes) or len(signing_secret) < 32:
        raise ValueError("signing_secret must be at least 32 bytes.")
    if not isinstance(explicit_confirmation, bool) or not explicit_confirmation:
        raise InvalidPipelineAuthorizationError(
            "Explicit manual confirmation is required to authorize pipeline execution."
        )
    if approval_status != PipelineVersionApprovalStatus.APPROVED:
        raise PipelineVersionNotApprovedError(
            "Only explicitly approved pipeline versions can be authorized for execution.",
            context={"approval_status": str(approval_status)},
        )
    _require_sha256_hex(output_schema_fingerprint, field_name="output_schema_fingerprint")
    if input_identity.input_representation_version != CANONICAL_REPRESENTATION_VERSION:
        raise DataIntegrityError(
            "Pipeline authorization requires canonical_v1 input representation."
        )
    if input_identity.source_snapshot_id is None:
        raise DataIntegrityError(
            "Pipeline authorization requires an exact source snapshot identity."
        )
    if isinstance(ttl_seconds, bool) or ttl_seconds < 1:
        raise InvalidInputError("ttl_seconds must be positive.", context={"field": "ttl_seconds"})
    if isinstance(token_version, bool) or token_version < 1:
        raise InvalidInputError("token_version must be >= 1.", context={"field": "token_version"})

    def_fp = pipeline_version.definition_fingerprint()
    now_epoch = int((clock or time.time)())
    expires_at = now_epoch + ttl_seconds
    nonce = (nonce_factory or (lambda: secrets.token_urlsafe(16)))()
    claims = {
        "v": token_version,
        "purpose": PIPELINE_TOKEN_PURPOSE,
        "pipeline_id": str(pipeline_version.pipeline_id),
        "version_id": str(pipeline_version.version_id),
        "version_number": pipeline_version.version_number,
        "definition_fingerprint": def_fp,
        "engine_version": PIPELINE_EXECUTION_ENGINE_VERSION,
        "dataset_id": str(input_identity.dataset_id),
        "source_snapshot_id": str(input_identity.source_snapshot_id),
        "materialization_id": str(materialization_id),
        "input_artifact_id": str(input_identity.input_artifact_id),
        "input_artifact_sha256": input_identity.input_artifact_sha256,
        "input_schema_fingerprint": input_identity.input_schema_fingerprint,
        "output_schema_fingerprint": output_schema_fingerprint,
        "explicit_confirmation": True,
        "iat": now_epoch,
        "exp": expires_at,
        "jti": nonce,
    }
    payload_b64 = _pip_b64url_encode(_canonical_json_bytes(claims))
    prefix = f"{PIPELINE_TOKEN_PREFIX}{token_version}"
    signing_input = f"{prefix}.{payload_b64}".encode("ascii")
    sig_bytes = hmac.new(signing_secret, signing_input, hashlib.sha256).digest()
    token = f"{prefix}.{payload_b64}.{_pip_b64url_encode(sig_bytes)}"
    return token, PipelineAuthorizationTokenPayload(
        token_version=token_version,
        purpose=PIPELINE_TOKEN_PURPOSE,
        pipeline_id=str(pipeline_version.pipeline_id),
        version_id=str(pipeline_version.version_id),
        version_number=pipeline_version.version_number,
        definition_fingerprint=def_fp,
        engine_version=PIPELINE_EXECUTION_ENGINE_VERSION,
        dataset_id=str(input_identity.dataset_id),
        source_snapshot_id=str(input_identity.source_snapshot_id),
        materialization_id=str(materialization_id),
        input_artifact_id=str(input_identity.input_artifact_id),
        input_artifact_sha256=input_identity.input_artifact_sha256,
        input_schema_fingerprint=input_identity.input_schema_fingerprint,
        output_schema_fingerprint=output_schema_fingerprint,
        explicit_confirmation=True,
        issued_at_epoch=now_epoch,
        expires_at_epoch=expires_at,
        nonce=nonce,
    )


def verify_pipeline_authorization_token(
    token: str,
    *,
    signing_secret: bytes,
    expected_pipeline_version: PipelineVersionDefinition,
    expected_materialization_id: MaterializationId,
    expected_input_identity: TransformationInputIdentity,
    expected_output_schema_fingerprint: str,
    expected_token_version: int = 1,
    max_token_length: int = 2_048,
    clock: Callable[[], float] | None = None,
) -> PipelineAuthorizationTokenPayload:
    """Verify signature, expiry, canonical encoding, and exact version/dataset binding."""
    if not isinstance(signing_secret, bytes) or len(signing_secret) < 32:
        raise ValueError("signing_secret must be at least 32 bytes.")
    if not isinstance(token, str) or not token or len(token) > max_token_length:
        raise InvalidPipelineAuthorizationError("Invalid pipeline authorization token.")
    if any(ch.isspace() for ch in token):
        raise InvalidPipelineAuthorizationError("Invalid pipeline authorization token.")

    parts = token.split(".")
    expected_prefix = f"{PIPELINE_TOKEN_PREFIX}{expected_token_version}"
    if len(parts) != 3 or parts[0] != expected_prefix:
        raise InvalidPipelineAuthorizationError("Invalid pipeline authorization token.")

    prefix, payload_b64, sig_b64 = parts
    try:
        submitted_sig = _pip_b64url_decode(sig_b64)
        payload_raw = _pip_b64url_decode(payload_b64)
    except (ValueError, UnicodeEncodeError) as exc:
        raise InvalidPipelineAuthorizationError("Malformed pipeline authorization token.") from exc

    signing_input = f"{prefix}.{payload_b64}".encode("ascii")
    expected_sig = hmac.new(signing_secret, signing_input, hashlib.sha256).digest()
    if len(submitted_sig) != len(expected_sig) or not hmac.compare_digest(
        submitted_sig, expected_sig
    ):
        raise InvalidPipelineAuthorizationError(
            "Pipeline authorization token signature is invalid."
        )

    try:
        claims = json.loads(payload_raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        raise InvalidPipelineAuthorizationError("Malformed pipeline authorization token.") from exc
    if not isinstance(claims, dict):
        raise InvalidPipelineAuthorizationError("Malformed pipeline authorization token.")

    version = claims.get("v")
    purpose = claims.get("purpose")
    pip_id = claims.get("pipeline_id")
    ver_id = claims.get("version_id")
    ver_num = claims.get("version_number")
    def_fp = claims.get("definition_fingerprint")
    eng_ver = claims.get("engine_version")
    ds_id = claims.get("dataset_id")
    snapshot_id = claims.get("source_snapshot_id")
    mat_id = claims.get("materialization_id")
    art_id = claims.get("input_artifact_id")
    art_sha = claims.get("input_artifact_sha256")
    in_schema_fp = claims.get("input_schema_fingerprint")
    out_schema_fp = claims.get("output_schema_fingerprint")
    explicit_conf = claims.get("explicit_confirmation")
    iat = claims.get("iat")
    exp = claims.get("exp")
    nonce = claims.get("jti")

    if (
        isinstance(version, bool)
        or not isinstance(version, int)
        or version != expected_token_version
        or purpose != PIPELINE_TOKEN_PURPOSE
        or not isinstance(pip_id, str)
        or not isinstance(ver_id, str)
        or isinstance(ver_num, bool)
        or not isinstance(ver_num, int)
        or ver_num < 1
        or not isinstance(def_fp, str)
        or not SHA256_HEX_RE.fullmatch(def_fp)
        or not isinstance(eng_ver, str)
        or not isinstance(ds_id, str)
        or not isinstance(snapshot_id, str)
        or not isinstance(mat_id, str)
        or not isinstance(art_id, str)
        or not isinstance(art_sha, str)
        or not SHA256_HEX_RE.fullmatch(art_sha)
        or not isinstance(in_schema_fp, str)
        or not SHA256_HEX_RE.fullmatch(in_schema_fp)
        or not isinstance(out_schema_fp, str)
        or not SHA256_HEX_RE.fullmatch(out_schema_fp)
        or explicit_conf is not True
        or isinstance(iat, bool)
        or not isinstance(iat, int)
        or isinstance(exp, bool)
        or not isinstance(exp, int)
        or exp <= iat
        or not isinstance(nonce, str)
        or not nonce
    ):
        raise InvalidPipelineAuthorizationError("Invalid pipeline authorization token claims.")

    now_epoch = int((clock or time.time)())
    if now_epoch >= exp:
        raise InvalidPipelineAuthorizationError(
            "Pipeline authorization token has expired.",
            context={"reason": "expired"},
        )

    checks = (
        ("pipeline_mismatch", pip_id, str(expected_pipeline_version.pipeline_id)),
        ("version_mismatch", ver_id, str(expected_pipeline_version.version_id)),
        ("version_number_mismatch", str(ver_num), str(expected_pipeline_version.version_number)),
        (
            "definition_fingerprint_mismatch",
            def_fp,
            expected_pipeline_version.definition_fingerprint(),
        ),
        ("engine_version_mismatch", eng_ver, PIPELINE_EXECUTION_ENGINE_VERSION),
        ("dataset_mismatch", ds_id, str(expected_input_identity.dataset_id)),
        (
            "source_snapshot_mismatch",
            snapshot_id,
            str(expected_input_identity.source_snapshot_id),
        ),
        ("materialization_mismatch", mat_id, str(expected_materialization_id)),
        ("artifact_mismatch", art_id, str(expected_input_identity.input_artifact_id)),
        ("artifact_sha256_mismatch", art_sha, expected_input_identity.input_artifact_sha256),
        ("input_schema_mismatch", in_schema_fp, expected_input_identity.input_schema_fingerprint),
        ("output_schema_mismatch", out_schema_fp, expected_output_schema_fingerprint),
    )
    for reason_code, got_val, exp_val in checks:
        if not hmac.compare_digest(got_val.encode("utf-8"), exp_val.encode("utf-8")):
            raise InvalidPipelineAuthorizationError(
                "Pipeline authorization token does not match target version, dataset, or schema.",
                context={"reason": reason_code},
            )

    return PipelineAuthorizationTokenPayload(
        token_version=version,
        purpose=purpose,
        pipeline_id=pip_id,
        version_id=ver_id,
        version_number=ver_num,
        definition_fingerprint=def_fp,
        engine_version=eng_ver,
        dataset_id=ds_id,
        source_snapshot_id=snapshot_id,
        materialization_id=mat_id,
        input_artifact_id=art_id,
        input_artifact_sha256=art_sha,
        input_schema_fingerprint=in_schema_fp,
        output_schema_fingerprint=out_schema_fp,
        explicit_confirmation=True,
        issued_at_epoch=iat,
        expires_at_epoch=exp,
        nonce=nonce,
    )
