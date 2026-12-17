"""Pure domain contracts, registry, policies, and identity for Part 3.3.1."""

from __future__ import annotations

import base64
import datetime as dt
import hashlib
import hmac
import json
import math
import re
import secrets
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Any

from lighthouse_engine.domain.connectors import (
    CANONICAL_REPRESENTATION_VERSION,
    RESERVED_PROVENANCE_PREFIX,
)
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    ExecutionId,
    MaterializationId,
    SnapshotId,
)
from lighthouse_engine.domain.models import SHA256_HEX_RE
from lighthouse_engine.domain.profiling import (
    DEFAULT_WHITESPACE_POLICY,
    FIXED_WHITESPACE_CHARACTERS,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    InvalidInputError,
    InvalidTransformationAuthorizationError,
    StateConflictError,
    UnsupportedOperationError,
)

# ---------------------------------------------------------------------------
# Version & policy constants (Part 3.3.1)
# ---------------------------------------------------------------------------

TRANSFORMATION_OPERATION_REGISTRY_VERSION = "transformation_operation_registry_v1"
TRANSFORMATION_CONFIGURATION_VERSION = "transformation_configuration_v1"
SAFE_TRANSFORMATION_ENGINE_VERSION = "safe_transformation_engine_v1"
TRANSFORMATION_RESULT_EVIDENCE_VERSION = "transformation_result_evidence_v1"
TRANSFORMED_REPRESENTATION_VERSION = "transformed_tabular_v1"
TRANSFORMATION_AUTHORIZATION_BINDING_VERSION = "transformation_authorization_binding_v1"

SUPPORTED_WHITESPACE_POLICY = DEFAULT_WHITESPACE_POLICY
SUPPORTED_INT64_MIN = -(2**63)
SUPPORTED_INT64_MAX = (2**63) - 1
SUPPORTED_DECIMAL_MAX_PRECISION = 38
SUPPORTED_DATE_MIN_YEAR = 1
SUPPORTED_DATE_MAX_YEAR = 9999

# Bounds aligned with ConnectorResourcePolicy, StructuralProfilingPolicy, and
# QualityAssessmentPolicy.
MAX_TRANSFORMATION_COLUMNS = 256
MAX_COLUMN_NAME_UTF8_BYTES = 1_024
MAX_RENAME_MAPPINGS = 256
MAX_VALUE_REPLACEMENT_MAPPINGS = 128
MAX_MISSING_MARKERS = 32
MAX_BOOLEAN_TOKENS_PER_SIDE = 32
MAX_SCALAR_VALUE_UTF8_BYTES = 262_144
MAX_CANONICAL_TRANSFORMATION_CONFIG_BYTES = 262_144

_INT64_ASCII_RE = re.compile(r"^[+-]?[0-9]+\Z", re.ASCII)
_DECIMAL_ASCII_RE = re.compile(r"^[+-]?([0-9]+)(?:\.([0-9]+))?\Z", re.ASCII)
_ISO_DATE_ASCII_RE = re.compile(r"^([0-9]{4})-([0-9]{2})-([0-9]{2})\Z", re.ASCII)
_SLASH_DATE_ASCII_RE = re.compile(r"^([0-9]{2})/([0-9]{2})/([0-9]{4})\Z", re.ASCII)

_INT64_MAX_ABS_STR = str(SUPPORTED_INT64_MAX)
_INT64_MIN_ABS_STR = str(-SUPPORTED_INT64_MIN)

_CONFIG_TOP_KEYS = frozenset({"config_version", "operation", "parameters"})
_RENAME_PARAM_KEYS = frozenset({"renames"})
_RENAME_ITEM_KEYS = frozenset({"source", "target"})
_TRIM_PARAM_KEYS = frozenset({"columns", "mode", "whitespace_policy"})
_REPLACE_PARAM_KEYS = frozenset({"column", "replacements"})
_REPLACE_ITEM_KEYS = frozenset({"from", "to"})
_MISSING_PARAM_KEYS = frozenset(
    {"column", "exact_markers", "normalize_empty_string", "normalize_whitespace_only"}
)
_CAST_PARAM_KEYS = frozenset(
    {
        "column",
        "target_type",
        "allow_plus_sign",
        "allow_negative_zero",
        "precision",
        "scale",
        "true_tokens",
        "false_tokens",
        "date_format",
    }
)
_DEDUP_PARAM_KEYS = frozenset({"comparison", "retention"})


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------


class TransformationOperationId(StrEnum):
    """Exact six core transformation operation families authorized for Part 3.3."""

    RENAME_COLUMNS = "rename_columns"
    TRIM_WHITESPACE = "trim_whitespace"
    REPLACE_VALUES = "replace_values"
    NORMALIZE_MISSING_VALUES = "normalize_missing_values"
    CAST_COLUMN = "cast_column"
    REMOVE_EXACT_DUPLICATES = "remove_exact_duplicates"


class TransformationLogicalType(StrEnum):
    """Supported logical column types across canonical_v1 and transformed_tabular_v1."""

    STRING = "String"
    INT64 = "Int64"
    DECIMAL = "Decimal"
    BOOLEAN = "Boolean"
    DATE = "Date"


class CastTargetType(StrEnum):
    """Supported Part 3.3 strict conversion target logical types."""

    INT64 = "Int64"
    DECIMAL = "Decimal"
    BOOLEAN = "Boolean"
    DATE = "Date"


class TrimWhitespaceMode(StrEnum):
    """Supported boundary whitespace trimming modes."""

    LEADING = "leading"
    TRAILING = "trailing"
    BOTH = "both"


class ExplicitDateFormat(StrEnum):
    """Allowlisted explicit four-digit-year Gregorian date formats."""

    ISO_YYYY_MM_DD = "YYYY-MM-DD"
    DMY_SLASH = "DD/MM/YYYY"
    MDY_SLASH = "MM/DD/YYYY"


class DuplicateComparisonMode(StrEnum):
    """Supported exact full-row duplicate comparison semantics."""

    FULL_ROW_EXACT = "full_row_exact"


class DuplicateRetentionPolicy(StrEnum):
    """Supported exact duplicate survivor retention policy."""

    FIRST_INPUT_OCCURRENCE = "first_input_occurrence"


class TransformationFailureReason(StrEnum):
    """Stable diagnostic categories for transformation failures without leaking data."""

    INVALID_CONFIGURATION = "INVALID_CONFIGURATION"
    UNSUPPORTED_OPERATION = "UNSUPPORTED_OPERATION"
    UNKNOWN_COLUMN = "UNKNOWN_COLUMN"
    UNSUPPORTED_INPUT_TYPE = "UNSUPPORTED_INPUT_TYPE"
    SCHEMA_COLLISION = "SCHEMA_COLLISION"
    INVALID_INTEGER_REPRESENTATION = "INVALID_INTEGER_REPRESENTATION"
    INTEGER_OVERFLOW = "INTEGER_OVERFLOW"
    LEADING_ZERO_INTEGER_PROTECTED = "LEADING_ZERO_INTEGER_PROTECTED"
    INVALID_DECIMAL_REPRESENTATION = "INVALID_DECIMAL_REPRESENTATION"
    DECIMAL_PRECISION_EXCEEDED = "DECIMAL_PRECISION_EXCEEDED"
    DECIMAL_SCALE_EXCEEDED = "DECIMAL_SCALE_EXCEEDED"
    INVALID_BOOLEAN_TOKEN = "INVALID_BOOLEAN_TOKEN"
    INVALID_DATE_REPRESENTATION = "INVALID_DATE_REPRESENTATION"
    RESOURCE_LIMIT_EXCEEDED = "RESOURCE_LIMIT_EXCEEDED"
    ARTIFACT_INTEGRITY_FAILED = "ARTIFACT_INTEGRITY_FAILED"


# ---------------------------------------------------------------------------
# Validation helpers
# ---------------------------------------------------------------------------


def _require_non_bool_int(value: Any, *, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidInputError(
            f"{field_name} must be an integer.",
            context={"field": field_name},
        )
    return value


def _require_bool(value: Any, *, field_name: str) -> bool:
    if not isinstance(value, bool):
        raise InvalidInputError(
            f"{field_name} must be a boolean.",
            context={"field": field_name},
        )
    return value


def _require_sha256_hex(value: Any, *, field_name: str) -> str:
    if not isinstance(value, str) or not SHA256_HEX_RE.fullmatch(value):
        raise InvalidInputError(
            f"{field_name} must be a lowercase 64-character SHA-256 hex digest.",
            context={"field": field_name},
        )
    return value


def _validate_exact_column_name(name: Any, *, field_name: str) -> str:
    """Enforce existing exact column name rules without trimming or normalizing."""
    if not isinstance(name, str) or not name or not name.strip():
        raise InvalidInputError(
            f"{field_name} must be a non-empty, non-whitespace-only column name.",
            context={"field": field_name},
        )
    if len(name.encode("utf-8")) > MAX_COLUMN_NAME_UTF8_BYTES:
        raise InvalidInputError(
            f"{field_name} exceeds maximum allowed column name UTF-8 byte length.",
            context={"field": field_name},
        )
    if name.startswith(RESERVED_PROVENANCE_PREFIX):
        raise InvalidInputError(
            f"{field_name} cannot start with the reserved internal provenance prefix (__lh_).",
            context={"field": field_name},
        )
    return name


def _validate_bounded_str(value: Any, *, field_name: str) -> str:
    if not isinstance(value, str):
        raise InvalidInputError(
            f"{field_name} must be a string.",
            context={"field": field_name},
        )
    if len(value.encode("utf-8")) > MAX_SCALAR_VALUE_UTF8_BYTES:
        raise InvalidInputError(
            f"{field_name} exceeds maximum UTF-8 scalar byte limit.",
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


def _canonical_json_bytes(payload: Mapping[str, Any]) -> bytes:
    """Serialize deterministically without floats-NaN, whitespace, or volatile fields."""
    _assert_json_safe_value(payload)
    return json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        allow_nan=False,
        separators=(",", ":"),
    ).encode("utf-8")


def _assert_json_safe_value(value: Any) -> None:
    if isinstance(value, float) and not math.isfinite(value):
        raise InvalidInputError("Non-finite float values are prohibited.")
    if isinstance(value, Mapping):
        for k, v in value.items():
            if not isinstance(k, str):
                raise InvalidInputError("Canonical JSON mapping keys must be strings.")
            _assert_json_safe_value(v)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _assert_json_safe_value(item)


# ---------------------------------------------------------------------------
# Pure-domain pre-cast literal validators (shared contract for Part 3.3.3)
# ---------------------------------------------------------------------------


def validate_int64_literal(
    raw_value: str | None,
    *,
    allow_plus_sign: bool = True,
    allow_negative_zero: bool = False,
) -> TransformationFailureReason | None:
    """Validate raw string against strict Int64 policy before any engine cast."""
    if raw_value is None:
        return None
    if not isinstance(raw_value, str):
        return TransformationFailureReason.INVALID_INTEGER_REPRESENTATION
    if not _INT64_ASCII_RE.fullmatch(raw_value):
        return TransformationFailureReason.INVALID_INTEGER_REPRESENTATION
    sign = ""
    digits = raw_value
    if raw_value[0] in {"+", "-"}:
        sign = raw_value[0]
        digits = raw_value[1:]
        if sign == "+" and not allow_plus_sign:
            return TransformationFailureReason.INVALID_INTEGER_REPRESENTATION
    if len(digits) > 1 and digits[0] == "0":
        return TransformationFailureReason.LEADING_ZERO_INTEGER_PROTECTED
    if sign == "-" and digits == "0" and not allow_negative_zero:
        return TransformationFailureReason.INVALID_INTEGER_REPRESENTATION

    max_abs = _INT64_MIN_ABS_STR if sign == "-" else _INT64_MAX_ABS_STR
    if len(digits) > len(max_abs) or (len(digits) == len(max_abs) and digits > max_abs):
        return TransformationFailureReason.INTEGER_OVERFLOW
    return None


def validate_decimal_literal(
    raw_value: str | None,
    *,
    precision: int,
    scale: int,
) -> TransformationFailureReason | None:
    """Validate strict ASCII Decimal grammar, fractional scale, and precision bounds."""
    if isinstance(precision, bool) or not isinstance(precision, int):
        raise InvalidInputError("precision must be an integer.")
    if isinstance(scale, bool) or not isinstance(scale, int):
        raise InvalidInputError("scale must be an integer.")
    if not (1 <= precision <= SUPPORTED_DECIMAL_MAX_PRECISION):
        raise InvalidInputError("Decimal precision is outside supported bounds.")
    if not (0 <= scale <= precision):
        raise InvalidInputError("Decimal scale must satisfy 0 <= scale <= precision.")

    if raw_value is None:
        return None
    if not isinstance(raw_value, str):
        return TransformationFailureReason.INVALID_DECIMAL_REPRESENTATION
    match = _DECIMAL_ASCII_RE.fullmatch(raw_value)
    if match is None:
        return TransformationFailureReason.INVALID_DECIMAL_REPRESENTATION
    int_digits = match.group(1)
    frac_digits = match.group(2) or ""
    if len(int_digits) > 1 and int_digits[0] == "0":
        return TransformationFailureReason.LEADING_ZERO_INTEGER_PROTECTED
    if len(frac_digits) > scale:
        return TransformationFailureReason.DECIMAL_SCALE_EXCEEDED
    sig_int_digits = int_digits.lstrip("0")
    max_int_digits = precision - scale
    if len(sig_int_digits) > max_int_digits:
        return TransformationFailureReason.DECIMAL_PRECISION_EXCEEDED
    return None


def validate_boolean_literal(
    raw_value: str | None,
    *,
    true_tokens: frozenset[str],
    false_tokens: frozenset[str],
) -> TransformationFailureReason | None:
    """Validate exact case-sensitive Boolean token membership."""
    if raw_value is None:
        return None
    if not isinstance(raw_value, str):
        return TransformationFailureReason.INVALID_BOOLEAN_TOKEN
    if raw_value in true_tokens or raw_value in false_tokens:
        return None
    return TransformationFailureReason.INVALID_BOOLEAN_TOKEN


def validate_date_literal(
    raw_value: str | None,
    *,
    date_format: ExplicitDateFormat,
) -> TransformationFailureReason | None:
    """Validate exact ASCII date shape and Gregorian calendar validity without whitespace."""
    if raw_value is None:
        return None
    if not isinstance(raw_value, str):
        return TransformationFailureReason.INVALID_DATE_REPRESENTATION

    if date_format == ExplicitDateFormat.ISO_YYYY_MM_DD:
        match = _ISO_DATE_ASCII_RE.fullmatch(raw_value)
        if match is None:
            return TransformationFailureReason.INVALID_DATE_REPRESENTATION
        year, month, day = int(match.group(1)), int(match.group(2)), int(match.group(3))
    else:
        match = _SLASH_DATE_ASCII_RE.fullmatch(raw_value)
        if match is None:
            return TransformationFailureReason.INVALID_DATE_REPRESENTATION
        p1, p2, p3 = int(match.group(1)), int(match.group(2)), int(match.group(3))
        year = p3
        if date_format == ExplicitDateFormat.DMY_SLASH:
            day, month = p1, p2
        else:
            month, day = p1, p2

    if not (SUPPORTED_DATE_MIN_YEAR <= year <= SUPPORTED_DATE_MAX_YEAR):
        return TransformationFailureReason.INVALID_DATE_REPRESENTATION
    try:
        dt.date(year, month, day)
    except ValueError:
        return TransformationFailureReason.INVALID_DATE_REPRESENTATION
    return None


def is_unicode_whitespace_only(value: str) -> bool:
    """Match Part 3.1 unicode_white_space_v1 whitespace-only classification."""
    if not value:
        return False
    return all(ch in FIXED_WHITESPACE_CHARACTERS for ch in value)


# ---------------------------------------------------------------------------
# Schema & Input Identity Contracts (Task 5 & Task 6)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TransformationColumnType:
    """Exact logical column type with explicit Decimal precision and scale."""

    logical_type: TransformationLogicalType
    precision: int | None = None
    scale: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.logical_type, TransformationLogicalType):
            raise InvalidInputError("Unsupported column logical type.")
        if self.logical_type == TransformationLogicalType.DECIMAL:
            p = _require_non_bool_int(self.precision, field_name="precision")
            s = _require_non_bool_int(self.scale, field_name="scale")
            if not (1 <= p <= SUPPORTED_DECIMAL_MAX_PRECISION):
                raise InvalidInputError(
                    "Decimal precision must be between 1 and 38.",
                    context={"field": "precision"},
                )
            if not (0 <= s <= p):
                raise InvalidInputError(
                    "Decimal scale must satisfy 0 <= scale <= precision.",
                    context={"field": "scale"},
                )
        else:
            if self.precision is not None or self.scale is not None:
                raise InvalidInputError(
                    "precision and scale are valid only for Decimal columns.",
                    context={"field": "logical_type"},
                )

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"logical_type": str(self.logical_type)}
        if self.logical_type == TransformationLogicalType.DECIMAL:
            payload["precision"] = self.precision
            payload["scale"] = self.scale
        return payload


@dataclass(frozen=True, slots=True)
class TransformationSchemaColumn:
    """Ordered schema column entry with exact name, position, type, and lineage ref."""

    name: str
    position: int
    column_type: TransformationColumnType
    nullable: bool = True
    source_column_ref: str | None = None

    def __post_init__(self) -> None:
        _validate_exact_column_name(self.name, field_name="column.name")
        pos = _require_non_bool_int(self.position, field_name="column.position")
        if pos < 0:
            raise InvalidInputError("column.position must be non-negative.")
        if not isinstance(self.column_type, TransformationColumnType):
            raise InvalidInputError("column.column_type must be TransformationColumnType.")
        _require_bool(self.nullable, field_name="column.nullable")
        if self.source_column_ref is not None:
            _validate_bounded_str(self.source_column_ref, field_name="column.source_column_ref")

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "name": self.name,
            "position": self.position,
            "column_type": self.column_type.to_dict(),
            "nullable": self.nullable,
        }
        if self.source_column_ref is not None:
            payload["source_column_ref"] = self.source_column_ref
        return payload


@dataclass(frozen=True, slots=True)
class TransformationSchema:
    """Validated tabular schema contract separating canonical_v1 from transformed_tabular_v1."""

    columns: tuple[TransformationSchemaColumn, ...]
    representation_version: str = CANONICAL_REPRESENTATION_VERSION

    def __post_init__(self) -> None:
        if self.representation_version not in {
            CANONICAL_REPRESENTATION_VERSION,
            TRANSFORMED_REPRESENTATION_VERSION,
        }:
            raise InvalidInputError(
                "Unsupported schema representation_version.",
                context={"field": "representation_version"},
            )
        if not isinstance(self.columns, tuple) or not (
            1 <= len(self.columns) <= MAX_TRANSFORMATION_COLUMNS
        ):
            raise InvalidInputError(
                f"Schema must contain between 1 and {MAX_TRANSFORMATION_COLUMNS} columns.",
                context={"field": "columns"},
            )
        seen_names: set[str] = set()
        for expected_pos, col in enumerate(self.columns):
            if not isinstance(col, TransformationSchemaColumn):
                raise InvalidInputError("Schema columns must be TransformationSchemaColumn.")
            if col.position != expected_pos:
                raise InvalidInputError("Schema column positions must be contiguous starting at 0.")
            if col.name in seen_names:
                raise InvalidInputError(
                    "Duplicate exact column name in schema.",
                    context={"field": "columns"},
                )
            seen_names.add(col.name)
            if self.representation_version == CANONICAL_REPRESENTATION_VERSION:
                if col.column_type.logical_type != TransformationLogicalType.STRING:
                    raise DataIntegrityError(
                        "canonical_v1 requires every column to have String logical type.",
                        context={"field": "representation_version"},
                    )
                if not col.nullable:
                    raise DataIntegrityError(
                        "canonical_v1 requires all columns to be nullable.",
                        context={"field": "representation_version"},
                    )

    def column_by_name(self, exact_name: str) -> TransformationSchemaColumn | None:
        """Exact byte/codepoint match without case folding or normalization."""
        for col in self.columns:
            if col.name == exact_name:
                return col
        return None

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "representation_version": self.representation_version,
            "columns": [c.to_dict() for c in self.columns],
        }

    def schema_fingerprint(self) -> str:
        return hashlib.sha256(_canonical_json_bytes(self.to_canonical_dict())).hexdigest()


@dataclass(frozen=True, slots=True)
class TransformationInputIdentity:
    """Exact immutable input artifact and lineage binding for a standalone transformation."""

    dataset_id: DatasetId
    input_artifact_id: ArtifactId
    input_artifact_sha256: str
    input_representation_version: str
    input_schema_fingerprint: str
    source_snapshot_id: SnapshotId | None = None
    source_materialization_id: MaterializationId | None = None
    parent_transformation_execution_id: ExecutionId | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.dataset_id, DatasetId):
            raise InvalidInputError("dataset_id must be a DatasetId.")
        if not isinstance(self.input_artifact_id, ArtifactId):
            raise InvalidInputError("input_artifact_id must be an ArtifactId.")
        _require_sha256_hex(self.input_artifact_sha256, field_name="input_artifact_sha256")
        _require_sha256_hex(self.input_schema_fingerprint, field_name="input_schema_fingerprint")
        if self.input_representation_version not in {
            CANONICAL_REPRESENTATION_VERSION,
            TRANSFORMED_REPRESENTATION_VERSION,
        }:
            raise InvalidInputError("Unsupported input_representation_version.")
        if self.source_snapshot_id is not None and not isinstance(
            self.source_snapshot_id, SnapshotId
        ):
            raise InvalidInputError("source_snapshot_id must be a SnapshotId.")
        if self.source_materialization_id is not None and not isinstance(
            self.source_materialization_id, MaterializationId
        ):
            raise InvalidInputError("source_materialization_id must be a MaterializationId.")
        if self.parent_transformation_execution_id is not None and not isinstance(
            self.parent_transformation_execution_id, ExecutionId
        ):
            raise InvalidInputError("parent_transformation_execution_id must be an ExecutionId.")

        if self.input_representation_version == CANONICAL_REPRESENTATION_VERSION:
            if self.source_materialization_id is None or self.source_snapshot_id is None:
                raise InvalidInputError(
                    "canonical_v1 input requires source_snapshot_id and source_materialization_id."
                )
            if self.parent_transformation_execution_id is not None:
                raise InvalidInputError(
                    "canonical_v1 input cannot bind parent_transformation_execution_id."
                )
        elif self.parent_transformation_execution_id is None:
            raise InvalidInputError(
                "transformed_tabular_v1 input requires parent_transformation_execution_id."
            )

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "dataset_id": str(self.dataset_id),
            "input_artifact_id": str(self.input_artifact_id),
            "input_artifact_sha256": self.input_artifact_sha256,
            "input_representation_version": self.input_representation_version,
            "input_schema_fingerprint": self.input_schema_fingerprint,
            "source_snapshot_id": (
                str(self.source_snapshot_id) if self.source_snapshot_id is not None else None
            ),
            "source_materialization_id": (
                str(self.source_materialization_id)
                if self.source_materialization_id is not None
                else None
            ),
            "parent_transformation_execution_id": (
                str(self.parent_transformation_execution_id)
                if self.parent_transformation_execution_id is not None
                else None
            ),
        }


# ---------------------------------------------------------------------------
# Operation Definitions & Deterministic Registry (Task 4)
# ---------------------------------------------------------------------------

ALL_SUPPORTED_LOGICAL_TYPES: frozenset[TransformationLogicalType] = frozenset(
    TransformationLogicalType
)


@dataclass(frozen=True, slots=True)
class TransformationOperationDefinition:
    """Immutable metadata contract for one approved transformation operation family."""

    operation_id: TransformationOperationId
    operation_version: str
    allowed_input_types: frozenset[TransformationLogicalType]
    changes_schema_names: bool
    changes_values: bool
    changes_logical_types: bool
    changes_row_count: bool
    requires_explicit_authorization: bool
    preservation_guarantees: tuple[str, ...]


def _build_operation_registry() -> Mapping[
    TransformationOperationId, TransformationOperationDefinition
]:
    entries = (
        TransformationOperationDefinition(
            operation_id=TransformationOperationId.RENAME_COLUMNS,
            operation_version="1.0.0",
            allowed_input_types=ALL_SUPPORTED_LOGICAL_TYPES,
            changes_schema_names=True,
            changes_values=False,
            changes_logical_types=False,
            changes_row_count=False,
            requires_explicit_authorization=True,
            preservation_guarantees=(
                "exact_column_positions_preserved",
                "logical_types_preserved",
                "cell_values_unchanged",
                "row_count_and_order_preserved",
            ),
        ),
        TransformationOperationDefinition(
            operation_id=TransformationOperationId.TRIM_WHITESPACE,
            operation_version="1.0.0",
            allowed_input_types=frozenset({TransformationLogicalType.STRING}),
            changes_schema_names=False,
            changes_values=True,
            changes_logical_types=False,
            changes_row_count=False,
            requires_explicit_authorization=True,
            preservation_guarantees=(
                "null_remains_null",
                "empty_string_not_converted_to_null",
                "interior_whitespace_preserved",
                "row_count_and_order_preserved",
            ),
        ),
        TransformationOperationDefinition(
            operation_id=TransformationOperationId.REPLACE_VALUES,
            operation_version="1.0.0",
            allowed_input_types=frozenset({TransformationLogicalType.STRING}),
            changes_schema_names=False,
            changes_values=True,
            changes_logical_types=False,
            changes_row_count=False,
            requires_explicit_authorization=True,
            preservation_guarantees=(
                "exact_case_sensitive_whole_value_match",
                "simultaneous_non_chained_application",
                "null_preserved_and_untargeted_values_unchanged",
                "row_count_and_order_preserved",
            ),
        ),
        TransformationOperationDefinition(
            operation_id=TransformationOperationId.NORMALIZE_MISSING_VALUES,
            operation_version="1.0.0",
            allowed_input_types=frozenset({TransformationLogicalType.STRING}),
            changes_schema_names=False,
            changes_values=True,
            changes_logical_types=False,
            changes_row_count=False,
            requires_explicit_authorization=True,
            preservation_guarantees=(
                "explicit_markers_only_never_auto_inferred",
                "null_empty_whitespace_explicitly_controlled",
                "row_count_and_order_preserved",
            ),
        ),
        TransformationOperationDefinition(
            operation_id=TransformationOperationId.CAST_COLUMN,
            operation_version="1.0.0",
            allowed_input_types=frozenset({TransformationLogicalType.STRING}),
            changes_schema_names=False,
            changes_values=True,
            changes_logical_types=True,
            changes_row_count=False,
            requires_explicit_authorization=True,
            preservation_guarantees=(
                "all_or_nothing_strict_conversion",
                "no_float64_intermediate_no_decimal_truncation",
                "leading_zero_integer_protection",
                "row_count_and_order_preserved",
            ),
        ),
        TransformationOperationDefinition(
            operation_id=TransformationOperationId.REMOVE_EXACT_DUPLICATES,
            operation_version="1.0.0",
            allowed_input_types=ALL_SUPPORTED_LOGICAL_TYPES,
            changes_schema_names=False,
            changes_values=False,
            changes_logical_types=False,
            changes_row_count=True,
            requires_explicit_authorization=True,
            preservation_guarantees=(
                "null_aware_full_row_exact_equality",
                "first_input_occurrence_retained_in_order",
                "exact_removed_to_survivor_lineage_required",
            ),
        ),
    )
    return MappingProxyType({entry.operation_id: entry for entry in entries})


TRANSFORMATION_OPERATION_REGISTRY = _build_operation_registry()


def get_operation_definition(operation_id: Any) -> TransformationOperationDefinition:
    """Resolve an approved operation definition or reject unknown IDs deterministically."""
    if not isinstance(operation_id, str):
        raise UnsupportedOperationError("Transformation operation must be a string identifier.")
    try:
        op_enum = TransformationOperationId(operation_id)
    except ValueError as exc:
        raise UnsupportedOperationError(
            "Unsupported transformation operation identifier.",
            context={"operation": operation_id[:64]},
        ) from exc
    return TRANSFORMATION_OPERATION_REGISTRY[op_enum]


# ---------------------------------------------------------------------------
# Operation-Specific Parameter Models (Tasks 7–15)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RenameColumnMapping:
    source: str
    target: str

    def __post_init__(self) -> None:
        _validate_exact_column_name(self.source, field_name="renames[].source")
        _validate_exact_column_name(self.target, field_name="renames[].target")

    def to_canonical_dict(self) -> dict[str, str]:
        return {"source": self.source, "target": self.target}


@dataclass(frozen=True, slots=True)
class RenameColumnsParameters:
    renames: tuple[RenameColumnMapping, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.renames, tuple) or not (
            1 <= len(self.renames) <= MAX_RENAME_MAPPINGS
        ):
            raise InvalidInputError(
                f"rename_columns requires 1..{MAX_RENAME_MAPPINGS} mappings.",
                context={"field": "renames"},
            )
        seen_sources: set[str] = set()
        seen_targets: set[str] = set()
        has_effective_change = False
        for mapping in self.renames:
            if not isinstance(mapping, RenameColumnMapping):
                raise InvalidInputError("Invalid rename mapping entry.")
            if mapping.source in seen_sources:
                raise InvalidInputError(
                    "Duplicate source column in rename_columns mappings.",
                    context={"field": "renames"},
                )
            if mapping.target in seen_targets:
                raise InvalidInputError(
                    "Duplicate target column in rename_columns mappings.",
                    context={"field": "renames"},
                )
            seen_sources.add(mapping.source)
            seen_targets.add(mapping.target)
            if mapping.source != mapping.target:
                has_effective_change = True
        if not has_effective_change:
            raise InvalidInputError(
                "rename_columns cannot contain exclusively identity A -> A mappings.",
                context={"field": "renames"},
            )
        canonical_sorted = tuple(sorted(self.renames, key=lambda m: (m.source, m.target)))
        object.__setattr__(self, "renames", canonical_sorted)

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> RenameColumnsParameters:
        checked = _require_closed_mapping(
            raw, allowed_keys=_RENAME_PARAM_KEYS, name="rename_columns.parameters"
        )
        raw_list = checked.get("renames")
        if not isinstance(raw_list, list):
            raise InvalidInputError("rename_columns.parameters.renames must be a list.")
        items: list[RenameColumnMapping] = []
        for entry in raw_list:
            item_map = _require_closed_mapping(
                entry, allowed_keys=_RENAME_ITEM_KEYS, name="rename_columns.parameters.renames[]"
            )
            items.append(
                RenameColumnMapping(
                    source=item_map.get("source"),  # type: ignore[arg-type]
                    target=item_map.get("target"),  # type: ignore[arg-type]
                )
            )
        return cls(renames=tuple(items))

    def to_canonical_dict(self) -> dict[str, Any]:
        return {"renames": [m.to_canonical_dict() for m in self.renames]}


@dataclass(frozen=True, slots=True)
class TrimWhitespaceParameters:
    columns: tuple[str, ...]
    mode: TrimWhitespaceMode = TrimWhitespaceMode.BOTH
    whitespace_policy: str = SUPPORTED_WHITESPACE_POLICY

    def __post_init__(self) -> None:
        if not isinstance(self.columns, tuple) or not (
            1 <= len(self.columns) <= MAX_TRANSFORMATION_COLUMNS
        ):
            raise InvalidInputError(
                f"trim_whitespace requires 1..{MAX_TRANSFORMATION_COLUMNS} columns.",
                context={"field": "columns"},
            )
        seen: set[str] = set()
        for col in self.columns:
            _validate_exact_column_name(col, field_name="trim_whitespace.columns[]")
            if col in seen:
                raise InvalidInputError(
                    "Duplicate column reference in trim_whitespace.",
                    context={"field": "columns"},
                )
            seen.add(col)
        if not isinstance(self.mode, TrimWhitespaceMode):
            raise InvalidInputError("Unsupported trim_whitespace mode.")
        if self.whitespace_policy != SUPPORTED_WHITESPACE_POLICY:
            raise InvalidInputError(
                "Unsupported whitespace_policy.",
                context={"field": "whitespace_policy"},
            )
        object.__setattr__(self, "columns", tuple(sorted(self.columns)))

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> TrimWhitespaceParameters:
        checked = _require_closed_mapping(
            raw, allowed_keys=_TRIM_PARAM_KEYS, name="trim_whitespace.parameters"
        )
        raw_cols = checked.get("columns")
        if not isinstance(raw_cols, list):
            raise InvalidInputError("trim_whitespace.parameters.columns must be a list.")
        raw_mode = checked.get("mode", TrimWhitespaceMode.BOTH.value)
        if not isinstance(raw_mode, str):
            raise InvalidInputError("trim_whitespace.parameters.mode must be a string.")
        try:
            mode = TrimWhitespaceMode(raw_mode)
        except ValueError as exc:
            raise InvalidInputError("Unsupported trim_whitespace.parameters.mode.") from exc
        raw_ws = checked.get("whitespace_policy", SUPPORTED_WHITESPACE_POLICY)
        if not isinstance(raw_ws, str):
            raise InvalidInputError("whitespace_policy must be a string.")
        return cls(columns=tuple(raw_cols), mode=mode, whitespace_policy=raw_ws)

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "columns": list(self.columns),
            "mode": str(self.mode),
            "whitespace_policy": self.whitespace_policy,
        }


@dataclass(frozen=True, slots=True)
class ValueReplacementMapping:
    source: str
    target: str

    def __post_init__(self) -> None:
        _validate_bounded_str(self.source, field_name="replacements[].from")
        _validate_bounded_str(self.target, field_name="replacements[].to")

    def to_canonical_dict(self) -> dict[str, str]:
        return {"from": self.source, "to": self.target}


@dataclass(frozen=True, slots=True)
class ReplaceValuesParameters:
    column: str
    replacements: tuple[ValueReplacementMapping, ...]

    def __post_init__(self) -> None:
        _validate_exact_column_name(self.column, field_name="replace_values.column")
        if not isinstance(self.replacements, tuple) or not (
            1 <= len(self.replacements) <= MAX_VALUE_REPLACEMENT_MAPPINGS
        ):
            raise InvalidInputError(
                f"replace_values requires 1..{MAX_VALUE_REPLACEMENT_MAPPINGS} mappings.",
                context={"field": "replacements"},
            )
        seen_sources: set[str] = set()
        has_effective_change = False
        for item in self.replacements:
            if not isinstance(item, ValueReplacementMapping):
                raise InvalidInputError("Invalid replace_values mapping item.")
            if item.source in seen_sources:
                raise InvalidInputError(
                    "Duplicate or contradictory source mapping in replace_values.",
                    context={"field": "replacements"},
                )
            seen_sources.add(item.source)
            if item.source != item.target:
                has_effective_change = True
        if not has_effective_change:
            raise InvalidInputError(
                "replace_values cannot contain exclusively identity mappings.",
                context={"field": "replacements"},
            )
        canonical_sorted = tuple(sorted(self.replacements, key=lambda m: (m.source, m.target)))
        object.__setattr__(self, "replacements", canonical_sorted)

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> ReplaceValuesParameters:
        checked = _require_closed_mapping(
            raw, allowed_keys=_REPLACE_PARAM_KEYS, name="replace_values.parameters"
        )
        raw_list = checked.get("replacements")
        if not isinstance(raw_list, list):
            raise InvalidInputError("replace_values.parameters.replacements must be a list.")
        items: list[ValueReplacementMapping] = []
        for entry in raw_list:
            item_map = _require_closed_mapping(
                entry,
                allowed_keys=_REPLACE_ITEM_KEYS,
                name="replace_values.parameters.replacements[]",
            )
            if "from" not in item_map or "to" not in item_map:
                raise InvalidInputError("Each replacement mapping requires 'from' and 'to' keys.")
            items.append(
                ValueReplacementMapping(
                    source=item_map["from"],
                    target=item_map["to"],
                )
            )
        return cls(column=checked.get("column"), replacements=tuple(items))  # type: ignore[arg-type]

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "column": self.column,
            "replacements": [m.to_canonical_dict() for m in self.replacements],
        }


@dataclass(frozen=True, slots=True)
class NormalizeMissingValuesParameters:
    column: str
    exact_markers: tuple[str, ...] = ()
    normalize_empty_string: bool = False
    normalize_whitespace_only: bool = False

    def __post_init__(self) -> None:
        _validate_exact_column_name(self.column, field_name="normalize_missing_values.column")
        _require_bool(self.normalize_empty_string, field_name="normalize_empty_string")
        _require_bool(self.normalize_whitespace_only, field_name="normalize_whitespace_only")
        if not isinstance(self.exact_markers, tuple):
            raise InvalidInputError("exact_markers must be a tuple of strings.")
        if len(self.exact_markers) > MAX_MISSING_MARKERS:
            raise InvalidInputError(
                f"exact_markers cannot exceed {MAX_MISSING_MARKERS} entries.",
                context={"field": "exact_markers"},
            )
        seen: set[str] = set()
        for marker in self.exact_markers:
            _validate_bounded_str(marker, field_name="exact_markers[]")
            if marker == "":
                raise InvalidInputError(
                    "Empty string must use normalize_empty_string=True rather than exact_markers.",
                    context={"field": "exact_markers"},
                )
            if self.normalize_whitespace_only and is_unicode_whitespace_only(marker):
                raise InvalidInputError(
                    "Whitespace-only marker overlaps normalize_whitespace_only=True.",
                    context={"field": "exact_markers"},
                )
            if marker in seen:
                raise InvalidInputError(
                    "Duplicate marker in exact_markers.",
                    context={"field": "exact_markers"},
                )
            seen.add(marker)
        if (
            not self.exact_markers
            and not self.normalize_empty_string
            and not self.normalize_whitespace_only
        ):
            raise InvalidInputError(
                "normalize_missing_values requires at least one explicit marker or flag.",
                context={"field": "parameters"},
            )
        object.__setattr__(self, "exact_markers", tuple(sorted(self.exact_markers)))

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> NormalizeMissingValuesParameters:
        checked = _require_closed_mapping(
            raw, allowed_keys=_MISSING_PARAM_KEYS, name="normalize_missing_values.parameters"
        )
        raw_markers = checked.get("exact_markers", [])
        if not isinstance(raw_markers, list):
            raise InvalidInputError("exact_markers must be a list of strings.")
        return cls(
            column=checked.get("column"),  # type: ignore[arg-type]
            exact_markers=tuple(raw_markers),
            normalize_empty_string=checked.get("normalize_empty_string", False),
            normalize_whitespace_only=checked.get("normalize_whitespace_only", False),
        )

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "column": self.column,
            "exact_markers": list(self.exact_markers),
            "normalize_empty_string": self.normalize_empty_string,
            "normalize_whitespace_only": self.normalize_whitespace_only,
        }


@dataclass(frozen=True, slots=True)
class CastColumnParameters:
    column: str
    target_type: CastTargetType
    allow_plus_sign: bool = True
    allow_negative_zero: bool = False
    precision: int | None = None
    scale: int | None = None
    true_tokens: tuple[str, ...] | None = None
    false_tokens: tuple[str, ...] | None = None
    date_format: ExplicitDateFormat | None = None

    def __post_init__(self) -> None:
        _validate_exact_column_name(self.column, field_name="cast_column.column")
        if not isinstance(self.target_type, CastTargetType):
            raise InvalidInputError("Unsupported cast_column.target_type.")

        if self.target_type == CastTargetType.INT64:
            _require_bool(self.allow_plus_sign, field_name="allow_plus_sign")
            _require_bool(self.allow_negative_zero, field_name="allow_negative_zero")
            if any(
                val is not None
                for val in (
                    self.precision,
                    self.scale,
                    self.true_tokens,
                    self.false_tokens,
                    self.date_format,
                )
            ):
                raise InvalidInputError("Int64 cast rejects Decimal, Boolean, or Date parameters.")
        elif self.target_type == CastTargetType.DECIMAL:
            p = _require_non_bool_int(self.precision, field_name="precision")
            s = _require_non_bool_int(self.scale, field_name="scale")
            if not (1 <= p <= SUPPORTED_DECIMAL_MAX_PRECISION):
                raise InvalidInputError("Decimal precision must be between 1 and 38.")
            if not (0 <= s <= p):
                raise InvalidInputError("Decimal scale must satisfy 0 <= scale <= precision.")
            if any(
                val is not None for val in (self.true_tokens, self.false_tokens, self.date_format)
            ):
                raise InvalidInputError("Decimal cast rejects Boolean or Date parameters.")
        elif self.target_type == CastTargetType.BOOLEAN:
            if any(val is not None for val in (self.precision, self.scale, self.date_format)):
                raise InvalidInputError("Boolean cast rejects Decimal or Date parameters.")
            t_tokens = ("true",) if self.true_tokens is None else self.true_tokens
            f_tokens = ("false",) if self.false_tokens is None else self.false_tokens
            t_set = _validate_boolean_token_tuple(t_tokens, field_name="true_tokens")
            f_set = _validate_boolean_token_tuple(f_tokens, field_name="false_tokens")
            if set(t_set) & set(f_set):
                raise InvalidInputError("Boolean true_tokens and false_tokens must not overlap.")
            object.__setattr__(self, "true_tokens", t_set)
            object.__setattr__(self, "false_tokens", f_set)
        elif self.target_type == CastTargetType.DATE:
            if any(
                val is not None
                for val in (self.precision, self.scale, self.true_tokens, self.false_tokens)
            ):
                raise InvalidInputError("Date cast rejects Decimal or Boolean parameters.")
            if not isinstance(self.date_format, ExplicitDateFormat):
                raise InvalidInputError(
                    "Date cast requires an explicit supported date_format.",
                    context={"field": "date_format"},
                )

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> CastColumnParameters:
        checked = _require_closed_mapping(
            raw, allowed_keys=_CAST_PARAM_KEYS, name="cast_column.parameters"
        )
        raw_target = checked.get("target_type")
        if not isinstance(raw_target, str):
            raise InvalidInputError("cast_column.parameters.target_type must be a string.")
        try:
            target_type = CastTargetType(raw_target)
        except ValueError as exc:
            raise InvalidInputError(
                "Unsupported cast_column target_type.",
                context={"field": "target_type"},
            ) from exc

        if target_type != CastTargetType.INT64 and (
            "allow_plus_sign" in checked or "allow_negative_zero" in checked
        ):
            raise InvalidInputError("Int64 lexical options are valid only for target_type='Int64'.")

        raw_true = checked.get("true_tokens")
        raw_false = checked.get("false_tokens")
        if raw_true is not None and not isinstance(raw_true, list):
            raise InvalidInputError("true_tokens must be a list of strings.")
        if raw_false is not None and not isinstance(raw_false, list):
            raise InvalidInputError("false_tokens must be a list of strings.")

        raw_fmt = checked.get("date_format")
        date_fmt: ExplicitDateFormat | None = None
        if raw_fmt is not None:
            if not isinstance(raw_fmt, str):
                raise InvalidInputError("date_format must be a string.")
            try:
                date_fmt = ExplicitDateFormat(raw_fmt)
            except ValueError as exc:
                raise InvalidInputError(
                    "Unsupported date_format.",
                    context={"field": "date_format"},
                ) from exc

        return cls(
            column=checked.get("column"),  # type: ignore[arg-type]
            target_type=target_type,
            allow_plus_sign=checked.get("allow_plus_sign", True),
            allow_negative_zero=checked.get("allow_negative_zero", False),
            precision=checked.get("precision"),
            scale=checked.get("scale"),
            true_tokens=tuple(raw_true) if raw_true is not None else None,
            false_tokens=tuple(raw_false) if raw_false is not None else None,
            date_format=date_fmt,
        )

    def output_column_type(self) -> TransformationColumnType:
        if self.target_type == CastTargetType.INT64:
            return TransformationColumnType(TransformationLogicalType.INT64)
        if self.target_type == CastTargetType.DECIMAL:
            return TransformationColumnType(
                TransformationLogicalType.DECIMAL,
                precision=self.precision,
                scale=self.scale,
            )
        if self.target_type == CastTargetType.BOOLEAN:
            return TransformationColumnType(TransformationLogicalType.BOOLEAN)
        return TransformationColumnType(TransformationLogicalType.DATE)

    def to_canonical_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "column": self.column,
            "target_type": str(self.target_type),
        }
        if self.target_type == CastTargetType.INT64:
            payload["allow_plus_sign"] = self.allow_plus_sign
            payload["allow_negative_zero"] = self.allow_negative_zero
        elif self.target_type == CastTargetType.DECIMAL:
            payload["precision"] = self.precision
            payload["scale"] = self.scale
        elif self.target_type == CastTargetType.BOOLEAN:
            payload["true_tokens"] = list(self.true_tokens or ())
            payload["false_tokens"] = list(self.false_tokens or ())
        elif self.target_type == CastTargetType.DATE:
            payload["date_format"] = str(self.date_format)
        return payload


def _validate_boolean_token_tuple(tokens: tuple[str, ...], *, field_name: str) -> tuple[str, ...]:
    if not isinstance(tokens, tuple) or not (1 <= len(tokens) <= MAX_BOOLEAN_TOKENS_PER_SIDE):
        raise InvalidInputError(
            f"{field_name} must contain 1..{MAX_BOOLEAN_TOKENS_PER_SIDE} tokens.",
            context={"field": field_name},
        )
    seen: set[str] = set()
    for tok in tokens:
        _validate_bounded_str(tok, field_name=f"{field_name}[]")
        if tok in seen:
            raise InvalidInputError(
                f"Duplicate token in {field_name}.",
                context={"field": field_name},
            )
        seen.add(tok)
    return tuple(sorted(tokens))


@dataclass(frozen=True, slots=True)
class RemoveExactDuplicatesParameters:
    comparison: DuplicateComparisonMode = DuplicateComparisonMode.FULL_ROW_EXACT
    retention: DuplicateRetentionPolicy = DuplicateRetentionPolicy.FIRST_INPUT_OCCURRENCE

    def __post_init__(self) -> None:
        if not isinstance(self.comparison, DuplicateComparisonMode):
            raise InvalidInputError("Unsupported duplicate comparison mode.")
        if not isinstance(self.retention, DuplicateRetentionPolicy):
            raise InvalidInputError("Unsupported duplicate retention policy.")

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> RemoveExactDuplicatesParameters:
        checked = _require_closed_mapping(
            raw, allowed_keys=_DEDUP_PARAM_KEYS, name="remove_exact_duplicates.parameters"
        )
        raw_comp = checked.get("comparison", DuplicateComparisonMode.FULL_ROW_EXACT.value)
        raw_ret = checked.get("retention", DuplicateRetentionPolicy.FIRST_INPUT_OCCURRENCE.value)
        if not isinstance(raw_comp, str) or not isinstance(raw_ret, str):
            raise InvalidInputError("comparison and retention must be strings.")
        try:
            comp = DuplicateComparisonMode(raw_comp)
            ret = DuplicateRetentionPolicy(raw_ret)
        except ValueError as exc:
            raise InvalidInputError(
                "Unsupported comparison or retention value for remove_exact_duplicates."
            ) from exc
        return cls(comparison=comp, retention=ret)

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "comparison": str(self.comparison),
            "retention": str(self.retention),
        }


TransformationParameters = (
    RenameColumnsParameters
    | TrimWhitespaceParameters
    | ReplaceValuesParameters
    | NormalizeMissingValuesParameters
    | CastColumnParameters
    | RemoveExactDuplicatesParameters
)


# ---------------------------------------------------------------------------
# Unified Configuration, Schema Validation & Output Schema Prediction
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TransformationConfiguration:
    """Immutable, strictly validated, deterministically canonicalizable operation config."""

    operation: TransformationOperationId
    parameters: TransformationParameters
    config_version: str = TRANSFORMATION_CONFIGURATION_VERSION
    registry_version: str = TRANSFORMATION_OPERATION_REGISTRY_VERSION
    engine_version: str = SAFE_TRANSFORMATION_ENGINE_VERSION

    def __post_init__(self) -> None:
        if self.config_version != TRANSFORMATION_CONFIGURATION_VERSION:
            raise InvalidInputError("Unsupported transformation config_version.")
        if self.registry_version != TRANSFORMATION_OPERATION_REGISTRY_VERSION:
            raise InvalidInputError("Unsupported transformation registry_version.")
        if self.engine_version != SAFE_TRANSFORMATION_ENGINE_VERSION:
            raise InvalidInputError("Unsupported transformation engine_version.")
        if not isinstance(self.operation, TransformationOperationId):
            raise UnsupportedOperationError("Unsupported transformation operation.")

        expected_param_type: dict[TransformationOperationId, type[Any]] = {
            TransformationOperationId.RENAME_COLUMNS: RenameColumnsParameters,
            TransformationOperationId.TRIM_WHITESPACE: TrimWhitespaceParameters,
            TransformationOperationId.REPLACE_VALUES: ReplaceValuesParameters,
            TransformationOperationId.NORMALIZE_MISSING_VALUES: NormalizeMissingValuesParameters,
            TransformationOperationId.CAST_COLUMN: CastColumnParameters,
            TransformationOperationId.REMOVE_EXACT_DUPLICATES: RemoveExactDuplicatesParameters,
        }
        if not isinstance(self.parameters, expected_param_type[self.operation]):
            raise InvalidInputError("Operation parameters do not match operation identifier.")

        encoded = _canonical_json_bytes(self.to_canonical_dict())
        if len(encoded) > MAX_CANONICAL_TRANSFORMATION_CONFIG_BYTES:
            raise InvalidInputError(
                "Canonical transformation configuration exceeds maximum allowed UTF-8 bytes.",
                context={"field": "configuration"},
            )

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> TransformationConfiguration:
        checked = _require_closed_mapping(
            raw, allowed_keys=_CONFIG_TOP_KEYS, name="transformation_configuration"
        )
        cfg_version = checked.get("config_version", TRANSFORMATION_CONFIGURATION_VERSION)
        if not isinstance(cfg_version, str):
            raise InvalidInputError("config_version must be a string.")
        if cfg_version != TRANSFORMATION_CONFIGURATION_VERSION:
            raise InvalidInputError("Unsupported transformation config_version.")

        defn = get_operation_definition(checked.get("operation"))
        raw_params = checked.get("parameters")
        if not isinstance(raw_params, Mapping):
            raise InvalidInputError("parameters must be an object mapping.")

        op = defn.operation_id
        params: TransformationParameters
        if op == TransformationOperationId.RENAME_COLUMNS:
            params = RenameColumnsParameters.from_mapping(raw_params)
        elif op == TransformationOperationId.TRIM_WHITESPACE:
            params = TrimWhitespaceParameters.from_mapping(raw_params)
        elif op == TransformationOperationId.REPLACE_VALUES:
            params = ReplaceValuesParameters.from_mapping(raw_params)
        elif op == TransformationOperationId.NORMALIZE_MISSING_VALUES:
            params = NormalizeMissingValuesParameters.from_mapping(raw_params)
        elif op == TransformationOperationId.CAST_COLUMN:
            params = CastColumnParameters.from_mapping(raw_params)
        else:
            params = RemoveExactDuplicatesParameters.from_mapping(raw_params)

        return cls(
            operation=op,
            parameters=params,
            config_version=cfg_version,
        )

    @property
    def operation_version(self) -> str:
        return TRANSFORMATION_OPERATION_REGISTRY[self.operation].operation_version

    def to_canonical_dict(self) -> dict[str, Any]:
        defn = TRANSFORMATION_OPERATION_REGISTRY[self.operation]
        return {
            "config_version": self.config_version,
            "registry_version": self.registry_version,
            "engine_version": self.engine_version,
            "operation": str(self.operation),
            "operation_version": defn.operation_version,
            "parameters": self.parameters.to_canonical_dict(),
        }

    def canonical_bytes(self) -> bytes:
        return _canonical_json_bytes(self.to_canonical_dict())

    def config_fingerprint(self) -> str:
        return hashlib.sha256(self.canonical_bytes()).hexdigest()


def validate_and_predict_output_schema(
    configuration: TransformationConfiguration,
    input_schema: TransformationSchema,
) -> TransformationSchema:
    """Validate configuration against exact input schema and predict output schema."""
    if not isinstance(configuration, TransformationConfiguration):
        raise InvalidInputError("configuration must be a validated TransformationConfiguration.")
    if not isinstance(input_schema, TransformationSchema):
        raise InvalidInputError("input_schema must be a validated TransformationSchema.")

    defn = TRANSFORMATION_OPERATION_REGISTRY[configuration.operation]
    params = configuration.parameters

    if isinstance(params, RenameColumnsParameters):
        rename_map = {m.source: m.target for m in params.renames}
        for src_name in rename_map:
            if input_schema.column_by_name(src_name) is None:
                raise InvalidInputError(
                    "Unknown source column in rename_columns.",
                    context={"reason": TransformationFailureReason.UNKNOWN_COLUMN.value},
                )
        new_cols: list[TransformationSchemaColumn] = []
        seen_final: set[str] = set()
        for col in input_schema.columns:
            final_name = rename_map.get(col.name, col.name)
            if final_name in seen_final:
                raise InvalidInputError(
                    "Rename configuration creates a duplicate output column name.",
                    context={"reason": TransformationFailureReason.SCHEMA_COLLISION.value},
                )
            seen_final.add(final_name)
            new_cols.append(
                TransformationSchemaColumn(
                    name=final_name,
                    position=col.position,
                    column_type=col.column_type,
                    nullable=col.nullable,
                    source_column_ref=col.source_column_ref or col.name,
                )
            )
        return TransformationSchema(
            columns=tuple(new_cols),
            representation_version=TRANSFORMED_REPRESENTATION_VERSION,
        )

    if isinstance(params, TrimWhitespaceParameters):
        for col_name in params.columns:
            trim_col = input_schema.column_by_name(col_name)
            if trim_col is None:
                raise InvalidInputError(
                    "Unknown column in trim_whitespace.",
                    context={"reason": TransformationFailureReason.UNKNOWN_COLUMN.value},
                )
            if trim_col.column_type.logical_type not in defn.allowed_input_types:
                raise UnsupportedOperationError(
                    "trim_whitespace supports only String columns.",
                    context={"reason": TransformationFailureReason.UNSUPPORTED_INPUT_TYPE.value},
                )
        return TransformationSchema(
            columns=input_schema.columns,
            representation_version=TRANSFORMED_REPRESENTATION_VERSION,
        )

    if isinstance(params, (ReplaceValuesParameters, NormalizeMissingValuesParameters)):
        target_col = input_schema.column_by_name(params.column)
        if target_col is None:
            raise InvalidInputError(
                "Unknown target column.",
                context={"reason": TransformationFailureReason.UNKNOWN_COLUMN.value},
            )
        if target_col.column_type.logical_type not in defn.allowed_input_types:
            raise UnsupportedOperationError(
                "Target column must have String logical type.",
                context={"reason": TransformationFailureReason.UNSUPPORTED_INPUT_TYPE.value},
            )
        return TransformationSchema(
            columns=input_schema.columns,
            representation_version=TRANSFORMED_REPRESENTATION_VERSION,
        )

    if isinstance(params, CastColumnParameters):
        cast_col = input_schema.column_by_name(params.column)
        if cast_col is None:
            raise InvalidInputError(
                "Unknown column in cast_column.",
                context={"reason": TransformationFailureReason.UNKNOWN_COLUMN.value},
            )
        if cast_col.column_type.logical_type not in defn.allowed_input_types:
            raise UnsupportedOperationError(
                "cast_column requires a String input column.",
                context={"reason": TransformationFailureReason.UNSUPPORTED_INPUT_TYPE.value},
            )
        target_col_type = params.output_column_type()
        out_cols = tuple(
            TransformationSchemaColumn(
                name=c.name,
                position=c.position,
                column_type=target_col_type if c.name == params.column else c.column_type,
                nullable=c.nullable,
                source_column_ref=c.source_column_ref or c.name,
            )
            for c in input_schema.columns
        )
        return TransformationSchema(
            columns=out_cols,
            representation_version=TRANSFORMED_REPRESENTATION_VERSION,
        )

    # RemoveExactDuplicatesParameters preserves schema names, order, and logical types.
    return TransformationSchema(
        columns=input_schema.columns,
        representation_version=TRANSFORMED_REPRESENTATION_VERSION,
    )


# ---------------------------------------------------------------------------
# Disposition Accounting, Lineage, Execution Identity & Authorization
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TransformationDispositionSummary:
    """Complete record conservation accounting contract for successful Part 3.3 runs."""

    operation: TransformationOperationId
    input_row_count: int
    output_row_count: int
    retained_row_count: int
    removed_row_count: int
    quarantined_row_count: int = 0
    affected_row_count: int | None = None
    changed_cell_count: int | None = None
    changed_column_count: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.operation, TransformationOperationId):
            raise InvalidInputError("Invalid operation in disposition summary.")
        in_rows = _require_non_bool_int(self.input_row_count, field_name="input_row_count")
        out_rows = _require_non_bool_int(self.output_row_count, field_name="output_row_count")
        ret_rows = _require_non_bool_int(self.retained_row_count, field_name="retained_row_count")
        rem_rows = _require_non_bool_int(self.removed_row_count, field_name="removed_row_count")
        quar_rows = _require_non_bool_int(
            self.quarantined_row_count, field_name="quarantined_row_count"
        )
        if min(in_rows, out_rows, ret_rows, rem_rows, quar_rows) < 0:
            raise DataIntegrityError("Disposition row counts cannot be negative.")
        if quar_rows != 0:
            raise DataIntegrityError(
                "quarantined_row_count must be 0 in Part 3.3 standalone transformations."
            )
        if in_rows != ret_rows + rem_rows + quar_rows:
            raise DataIntegrityError(
                "Record conservation violated: input != retained + removed + quarantined."
            )
        if out_rows != ret_rows:
            raise DataIntegrityError("output_row_count must equal retained_row_count.")

        if self.operation != TransformationOperationId.REMOVE_EXACT_DUPLICATES:
            if rem_rows != 0 or ret_rows != in_rows:
                raise DataIntegrityError("Non-row-removing operations cannot remove rows.")
        elif self.affected_row_count is not None:
            aff = _require_non_bool_int(self.affected_row_count, field_name="affected_row_count")
            if aff != rem_rows:
                raise DataIntegrityError(
                    "For duplicate removal, affected_row_count must match removed_row_count."
                )

        if self.operation == TransformationOperationId.RENAME_COLUMNS:
            if self.changed_cell_count is not None or self.affected_row_count is not None:
                raise DataIntegrityError(
                    "Schema-only rename_columns must not report cell or row changes."
                )

        if self.affected_row_count is not None:
            aff = _require_non_bool_int(self.affected_row_count, field_name="affected_row_count")
            if aff < 0 or aff > in_rows:
                raise DataIntegrityError("affected_row_count cannot exceed input_row_count.")
        if self.changed_cell_count is not None:
            cells = _require_non_bool_int(self.changed_cell_count, field_name="changed_cell_count")
            if cells < 0:
                raise DataIntegrityError("changed_cell_count cannot be negative.")
        if self.changed_column_count is not None:
            cols = _require_non_bool_int(
                self.changed_column_count, field_name="changed_column_count"
            )
            if not (0 <= cols <= MAX_TRANSFORMATION_COLUMNS):
                raise DataIntegrityError("changed_column_count outside valid schema bounds.")


@dataclass(frozen=True, slots=True)
class TransformationFailureEvidence:
    """Explicit failure summary for rejected transformations (never claims row conservation)."""

    operation: TransformationOperationId
    failure_reason: TransformationFailureReason
    conversion_failure_count: int
    affected_column_name: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.operation, TransformationOperationId):
            raise InvalidInputError("Invalid operation in failure evidence.")
        if not isinstance(self.failure_reason, TransformationFailureReason):
            raise InvalidInputError("Invalid failure_reason in failure evidence.")
        cnt = _require_non_bool_int(
            self.conversion_failure_count, field_name="conversion_failure_count"
        )
        if cnt < 1:
            raise DataIntegrityError("conversion_failure_count must be >= 1 for failed runs.")
        if self.affected_column_name is not None:
            _validate_exact_column_name(
                self.affected_column_name, field_name="affected_column_name"
            )


@dataclass(frozen=True, slots=True)
class DuplicateSurvivorMapping:
    """Lineage pair mapping one removed duplicate input row ordinal to its first survivor."""

    removed_input_ordinal: int
    survivor_input_ordinal: int

    def __post_init__(self) -> None:
        rem = _require_non_bool_int(self.removed_input_ordinal, field_name="removed_input_ordinal")
        surv = _require_non_bool_int(
            self.survivor_input_ordinal, field_name="survivor_input_ordinal"
        )
        if surv < 0 or rem <= surv:
            raise DataIntegrityError(
                "Duplicate survivor ordinal must strictly precede removed ordinal (>= 0)."
            )


@dataclass(frozen=True, slots=True)
class TransformationLineageContract:
    """Deterministic row-provenance summary preserving original input ordinal traceability."""

    parent_artifact_id: ArtifactId
    parent_row_count: int
    retained_row_count: int
    removed_row_count: int
    lineage_strategy: str
    sample_or_bounded_mappings: tuple[DuplicateSurvivorMapping, ...] = ()
    retained_input_ordinals: tuple[int, ...] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.parent_artifact_id, ArtifactId):
            raise InvalidInputError("parent_artifact_id must be an ArtifactId.")
        p_rows = _require_non_bool_int(self.parent_row_count, field_name="parent_row_count")
        ret = _require_non_bool_int(self.retained_row_count, field_name="retained_row_count")
        rem = _require_non_bool_int(self.removed_row_count, field_name="removed_row_count")
        if p_rows < 0 or ret < 0 or rem < 0 or ret + rem != p_rows:
            raise DataIntegrityError("Lineage row counts violate conservation.")
        if self.lineage_strategy not in {
            "identity_ordinal_preserving",
            "explicit_survivor_map",
            "bounded_sidecar_artifact",
        }:
            raise InvalidInputError("Unsupported transformation lineage_strategy.")
        if rem == 0 and self.sample_or_bounded_mappings:
            raise DataIntegrityError("Non-removing lineage cannot carry duplicate survivor maps.")
        if (
            self.lineage_strategy == "explicit_survivor_map"
            and len(self.sample_or_bounded_mappings) != rem
        ):
            raise DataIntegrityError(
                "explicit_survivor_map must supply exact mappings for every removed row."
            )

        seen_removed: set[int] = set()
        survivors_used: set[int] = set()
        for pair in self.sample_or_bounded_mappings:
            if not isinstance(pair, DuplicateSurvivorMapping):
                raise InvalidInputError("Invalid DuplicateSurvivorMapping item.")
            if pair.removed_input_ordinal >= p_rows or pair.survivor_input_ordinal >= p_rows:
                raise DataIntegrityError("Lineage ordinal exceeds parent_row_count.")
            if pair.removed_input_ordinal in seen_removed:
                raise DataIntegrityError("Duplicate removed_input_ordinal in lineage map.")
            seen_removed.add(pair.removed_input_ordinal)
            survivors_used.add(pair.survivor_input_ordinal)
        if seen_removed & survivors_used:
            raise DataIntegrityError("A survivor ordinal cannot also appear as removed.")

        if self.retained_input_ordinals is not None:
            if len(self.retained_input_ordinals) != ret:
                raise DataIntegrityError(
                    "retained_input_ordinals length must match retained_row_count."
                )
            prev_ord = -1
            retained_set: set[int] = set()
            for ord_val in self.retained_input_ordinals:
                checked_ord = _require_non_bool_int(ord_val, field_name="retained_input_ordinals[]")
                if checked_ord < 0 or checked_ord >= p_rows:
                    raise DataIntegrityError("Retained ordinal is outside parent row bounds.")
                if checked_ord <= prev_ord:
                    raise DataIntegrityError(
                        "Retained ordinals must be strictly increasing in input order."
                    )
                prev_ord = checked_ord
                retained_set.add(checked_ord)
            if retained_set & seen_removed:
                raise DataIntegrityError("An ordinal cannot be both retained and removed.")
            if not survivors_used.issubset(retained_set):
                raise DataIntegrityError(
                    "Every duplicate survivor ordinal must belong to retained_input_ordinals."
                )
            if self.lineage_strategy == "explicit_survivor_map" and (
                len(retained_set) + len(seen_removed) != p_rows
            ):
                raise DataIntegrityError("Explicit lineage does not partition all parent rows.")


@dataclass(frozen=True, slots=True)
class TransformationExecutionIdentity:
    """Logical execution identity across exact input artifact, schema, config, and versions."""

    dataset_id: DatasetId
    input_artifact_id: ArtifactId
    input_artifact_sha256: str
    input_representation_version: str
    input_schema_fingerprint: str
    configuration_fingerprint: str
    operation_registry_version: str = TRANSFORMATION_OPERATION_REGISTRY_VERSION
    engine_version: str = SAFE_TRANSFORMATION_ENGINE_VERSION
    output_representation_version: str = TRANSFORMED_REPRESENTATION_VERSION
    evidence_schema_version: str = TRANSFORMATION_RESULT_EVIDENCE_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.dataset_id, DatasetId):
            raise InvalidInputError("dataset_id must be a DatasetId.")
        if not isinstance(self.input_artifact_id, ArtifactId):
            raise InvalidInputError("input_artifact_id must be an ArtifactId.")
        _require_sha256_hex(self.input_artifact_sha256, field_name="input_artifact_sha256")
        _require_sha256_hex(self.input_schema_fingerprint, field_name="input_schema_fingerprint")
        _require_sha256_hex(self.configuration_fingerprint, field_name="configuration_fingerprint")
        if self.input_representation_version not in {
            CANONICAL_REPRESENTATION_VERSION,
            TRANSFORMED_REPRESENTATION_VERSION,
        }:
            raise InvalidInputError("Unsupported input_representation_version.")
        if self.operation_registry_version != TRANSFORMATION_OPERATION_REGISTRY_VERSION:
            raise InvalidInputError("Unsupported operation_registry_version.")
        if self.engine_version != SAFE_TRANSFORMATION_ENGINE_VERSION:
            raise InvalidInputError("Unsupported engine_version.")
        if self.output_representation_version != TRANSFORMED_REPRESENTATION_VERSION:
            raise InvalidInputError("Unsupported output_representation_version.")
        if self.evidence_schema_version != TRANSFORMATION_RESULT_EVIDENCE_VERSION:
            raise InvalidInputError("Unsupported evidence_schema_version.")

    @classmethod
    def for_input_and_config(
        cls,
        *,
        input_identity: TransformationInputIdentity,
        configuration: TransformationConfiguration,
    ) -> TransformationExecutionIdentity:
        return cls(
            dataset_id=input_identity.dataset_id,
            input_artifact_id=input_identity.input_artifact_id,
            input_artifact_sha256=input_identity.input_artifact_sha256,
            input_representation_version=input_identity.input_representation_version,
            input_schema_fingerprint=input_identity.input_schema_fingerprint,
            configuration_fingerprint=configuration.config_fingerprint(),
            operation_registry_version=configuration.registry_version,
            engine_version=configuration.engine_version,
        )

    def to_canonical_dict(self) -> dict[str, str]:
        return {
            "dataset_id": str(self.dataset_id),
            "input_artifact_id": str(self.input_artifact_id),
            "input_artifact_sha256": self.input_artifact_sha256,
            "input_representation_version": self.input_representation_version,
            "input_schema_fingerprint": self.input_schema_fingerprint,
            "configuration_fingerprint": self.configuration_fingerprint,
            "operation_registry_version": self.operation_registry_version,
            "engine_version": self.engine_version,
            "output_representation_version": self.output_representation_version,
            "evidence_schema_version": self.evidence_schema_version,
        }

    def fingerprint(self) -> str:
        return hashlib.sha256(_canonical_json_bytes(self.to_canonical_dict())).hexdigest()


@dataclass(frozen=True, slots=True)
class TransformationAuthorizationBinding:
    """Future Part 3.3.4 explicit manual confirmation binding contract."""

    dataset_id: DatasetId
    input_artifact_id: ArtifactId
    input_artifact_sha256: str
    input_schema_fingerprint: str
    operation: TransformationOperationId
    configuration_fingerprint: str
    execution_identity_fingerprint: str
    operation_registry_version: str = TRANSFORMATION_OPERATION_REGISTRY_VERSION
    engine_version: str = SAFE_TRANSFORMATION_ENGINE_VERSION
    binding_version: str = TRANSFORMATION_AUTHORIZATION_BINDING_VERSION
    explicit_confirmation: bool = True

    def __post_init__(self) -> None:
        if not isinstance(self.dataset_id, DatasetId):
            raise InvalidInputError("dataset_id must be a DatasetId.")
        if not isinstance(self.input_artifact_id, ArtifactId):
            raise InvalidInputError("input_artifact_id must be an ArtifactId.")
        _require_sha256_hex(self.input_artifact_sha256, field_name="input_artifact_sha256")
        _require_sha256_hex(self.input_schema_fingerprint, field_name="input_schema_fingerprint")
        _require_sha256_hex(self.configuration_fingerprint, field_name="configuration_fingerprint")
        _require_sha256_hex(
            self.execution_identity_fingerprint,
            field_name="execution_identity_fingerprint",
        )
        if not isinstance(self.operation, TransformationOperationId):
            raise UnsupportedOperationError("Unsupported operation in authorization binding.")
        if self.operation_registry_version != TRANSFORMATION_OPERATION_REGISTRY_VERSION:
            raise InvalidInputError("Unsupported operation_registry_version.")
        if self.engine_version != SAFE_TRANSFORMATION_ENGINE_VERSION:
            raise InvalidInputError("Unsupported engine_version.")
        if self.binding_version != TRANSFORMATION_AUTHORIZATION_BINDING_VERSION:
            raise InvalidInputError("Unsupported binding_version.")
        confirmed = _require_bool(self.explicit_confirmation, field_name="explicit_confirmation")
        if not confirmed:
            raise StateConflictError(
                "Transformation authorization requires explicit_confirmation=True."
            )

    @classmethod
    def create(
        cls,
        *,
        input_identity: TransformationInputIdentity,
        configuration: TransformationConfiguration,
        explicit_confirmation: bool,
    ) -> TransformationAuthorizationBinding:
        exec_id = TransformationExecutionIdentity.for_input_and_config(
            input_identity=input_identity,
            configuration=configuration,
        )
        return cls(
            dataset_id=input_identity.dataset_id,
            input_artifact_id=input_identity.input_artifact_id,
            input_artifact_sha256=input_identity.input_artifact_sha256,
            input_schema_fingerprint=input_identity.input_schema_fingerprint,
            operation=configuration.operation,
            configuration_fingerprint=configuration.config_fingerprint(),
            execution_identity_fingerprint=exec_id.fingerprint(),
            operation_registry_version=configuration.registry_version,
            engine_version=configuration.engine_version,
            explicit_confirmation=explicit_confirmation,
        )

    def assert_matches(
        self,
        *,
        input_identity: TransformationInputIdentity,
        configuration: TransformationConfiguration,
    ) -> None:
        """Fail closed if input artifact, schema, config, or versions drifted after approval."""
        current_exec = TransformationExecutionIdentity.for_input_and_config(
            input_identity=input_identity,
            configuration=configuration,
        )
        if (
            self.dataset_id != input_identity.dataset_id
            or self.input_artifact_id != input_identity.input_artifact_id
            or self.input_artifact_sha256 != input_identity.input_artifact_sha256
            or self.input_schema_fingerprint != input_identity.input_schema_fingerprint
            or self.operation != configuration.operation
            or self.configuration_fingerprint != configuration.config_fingerprint()
            or self.operation_registry_version != configuration.registry_version
            or self.engine_version != configuration.engine_version
            or self.execution_identity_fingerprint != current_exec.fingerprint()
        ):
            raise StateConflictError(
                "Transformation authorization binding is stale for the current input or config.",
                context={"operation": str(configuration.operation)},
            )


# ---------------------------------------------------------------------------
# Signed Operation-Specific Manual Authorization Tokens (Part 3.3.4)
# ---------------------------------------------------------------------------

TRANSFORMATION_TOKEN_PREFIX = "lh_trauth_v"
TRANSFORMATION_TOKEN_PURPOSE = "transformation_execution"


@dataclass(frozen=True, slots=True)
class TransformationConfirmationTokenPayload:
    """Verified server-issued manual transformation confirmation token claims."""

    token_version: int
    purpose: str
    dataset_id: str
    materialization_id: str
    input_artifact_id: str
    input_artifact_sha256: str
    input_schema_fingerprint: str
    configuration_fingerprint: str
    execution_identity_fingerprint: str
    operation: str
    operation_version: str
    registry_version: str
    engine_version: str
    explicit_confirmation: bool
    issued_at_epoch: int
    expires_at_epoch: int
    nonce: str


def _tr_b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _tr_b64url_decode(segment: str) -> bytes:
    if not segment or not isinstance(segment, str):
        raise ValueError("empty segment")
    if any(ch in segment for ch in ("\r", "\n", " ", "\t", "=")):
        raise ValueError("invalid base64url characters")
    padded = segment + ("=" * ((4 - len(segment) % 4) % 4))
    decoded = base64.urlsafe_b64decode(padded.encode("ascii"))
    if _tr_b64url_encode(decoded) != segment:
        raise ValueError("non-canonical base64url encoding")
    return decoded


def compute_transformation_nonce_sha256(nonce: str) -> str:
    """Hash unique confirmation token nonce without persisting raw token secrets."""
    return hashlib.sha256(nonce.encode("utf-8")).hexdigest()


def compute_transformation_token_sha256(token: str) -> str:
    """Hash full signed confirmation token string for safe single-use consumption tracking."""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def issue_transformation_confirmation_token(
    *,
    signing_secret: bytes,
    materialization_id: MaterializationId,
    input_identity: TransformationInputIdentity,
    configuration: TransformationConfiguration,
    explicit_confirmation: bool,
    ttl_seconds: int = 600,
    token_version: int = 1,
    clock: Callable[[], float] | None = None,
    nonce_factory: Callable[[], str] | None = None,
) -> tuple[str, TransformationConfirmationTokenPayload]:
    """Issue signed HMAC-SHA256 operation-specific confirmation token bound to exact state."""
    if not isinstance(signing_secret, bytes) or len(signing_secret) < 32:
        raise ValueError("signing_secret must be at least 32 bytes.")
    if not _require_bool(explicit_confirmation, field_name="explicit_confirmation"):
        raise InvalidTransformationAuthorizationError(
            "Explicit manual confirmation is required to authorize transformation execution."
        )
    if isinstance(ttl_seconds, bool) or ttl_seconds < 1:
        raise InvalidInputError("ttl_seconds must be positive.", context={"field": "ttl_seconds"})
    if isinstance(token_version, bool) or token_version < 1:
        raise InvalidInputError(
            "token_version must be >= 1.",
            context={"field": "token_version"},
        )

    exec_id = TransformationExecutionIdentity.for_input_and_config(
        input_identity=input_identity,
        configuration=configuration,
    )
    exec_fp = exec_id.fingerprint()
    now_epoch = int((clock or time.time)())
    expires_at = now_epoch + ttl_seconds
    nonce = (nonce_factory or (lambda: secrets.token_urlsafe(16)))()
    claims = {
        "v": token_version,
        "purpose": TRANSFORMATION_TOKEN_PURPOSE,
        "dataset_id": str(input_identity.dataset_id),
        "materialization_id": str(materialization_id),
        "input_artifact_id": str(input_identity.input_artifact_id),
        "input_artifact_sha256": input_identity.input_artifact_sha256,
        "input_schema_fingerprint": input_identity.input_schema_fingerprint,
        "configuration_fingerprint": configuration.config_fingerprint(),
        "execution_identity_fingerprint": exec_fp,
        "operation": str(configuration.operation),
        "operation_version": configuration.operation_version,
        "registry_version": configuration.registry_version,
        "engine_version": configuration.engine_version,
        "explicit_confirmation": True,
        "iat": now_epoch,
        "exp": expires_at,
        "jti": nonce,
    }
    payload_bytes = _canonical_json_bytes(claims)
    payload_b64 = _tr_b64url_encode(payload_bytes)
    prefix = f"{TRANSFORMATION_TOKEN_PREFIX}{token_version}"
    signing_input = f"{prefix}.{payload_b64}".encode("ascii")
    sig_bytes = hmac.new(signing_secret, signing_input, hashlib.sha256).digest()
    token = f"{prefix}.{payload_b64}.{_tr_b64url_encode(sig_bytes)}"
    return token, TransformationConfirmationTokenPayload(
        token_version=token_version,
        purpose=TRANSFORMATION_TOKEN_PURPOSE,
        dataset_id=str(input_identity.dataset_id),
        materialization_id=str(materialization_id),
        input_artifact_id=str(input_identity.input_artifact_id),
        input_artifact_sha256=input_identity.input_artifact_sha256,
        input_schema_fingerprint=input_identity.input_schema_fingerprint,
        configuration_fingerprint=configuration.config_fingerprint(),
        execution_identity_fingerprint=exec_fp,
        operation=str(configuration.operation),
        operation_version=configuration.operation_version,
        registry_version=configuration.registry_version,
        engine_version=configuration.engine_version,
        explicit_confirmation=True,
        issued_at_epoch=now_epoch,
        expires_at_epoch=expires_at,
        nonce=nonce,
    )


def verify_transformation_confirmation_token(
    token: str,
    *,
    signing_secret: bytes,
    expected_materialization_id: MaterializationId,
    expected_input_identity: TransformationInputIdentity,
    expected_configuration: TransformationConfiguration,
    expected_token_version: int = 1,
    max_token_length: int = 2_048,
    clock: Callable[[], float] | None = None,
) -> TransformationConfirmationTokenPayload:
    """Verify HMAC signature, canonical encoding, expiry, and exact input/config binding."""
    if not isinstance(signing_secret, bytes) or len(signing_secret) < 32:
        raise ValueError("signing_secret must be at least 32 bytes.")
    if not isinstance(token, str) or not token or len(token) > max_token_length:
        raise InvalidTransformationAuthorizationError("Invalid transformation confirmation token.")
    if any(ch.isspace() for ch in token):
        raise InvalidTransformationAuthorizationError("Invalid transformation confirmation token.")

    parts = token.split(".")
    expected_prefix = f"{TRANSFORMATION_TOKEN_PREFIX}{expected_token_version}"
    if len(parts) != 3 or parts[0] != expected_prefix:
        raise InvalidTransformationAuthorizationError("Invalid transformation confirmation token.")

    prefix, payload_b64, sig_b64 = parts
    try:
        submitted_sig = _tr_b64url_decode(sig_b64)
        payload_raw = _tr_b64url_decode(payload_b64)
    except (ValueError, UnicodeEncodeError) as exc:
        raise InvalidTransformationAuthorizationError(
            "Malformed transformation confirmation token."
        ) from exc

    signing_input = f"{prefix}.{payload_b64}".encode("ascii")
    expected_sig = hmac.new(signing_secret, signing_input, hashlib.sha256).digest()
    if len(submitted_sig) != len(expected_sig) or not hmac.compare_digest(
        submitted_sig, expected_sig
    ):
        raise InvalidTransformationAuthorizationError(
            "Transformation confirmation token signature is invalid."
        )

    try:
        claims = json.loads(payload_raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        raise InvalidTransformationAuthorizationError(
            "Malformed transformation confirmation token."
        ) from exc
    if not isinstance(claims, dict):
        raise InvalidTransformationAuthorizationError(
            "Malformed transformation confirmation token."
        )

    version = claims.get("v")
    purpose = claims.get("purpose")
    ds_id = claims.get("dataset_id")
    mat_id = claims.get("materialization_id")
    art_id = claims.get("input_artifact_id")
    art_sha = claims.get("input_artifact_sha256")
    schema_fp = claims.get("input_schema_fingerprint")
    cfg_fp = claims.get("configuration_fingerprint")
    exec_fp = claims.get("execution_identity_fingerprint")
    op = claims.get("operation")
    op_ver = claims.get("operation_version")
    reg_ver = claims.get("registry_version")
    eng_ver = claims.get("engine_version")
    explicit_conf = claims.get("explicit_confirmation")
    iat = claims.get("iat")
    exp = claims.get("exp")
    nonce = claims.get("jti")

    if (
        isinstance(version, bool)
        or not isinstance(version, int)
        or version != expected_token_version
        or purpose != TRANSFORMATION_TOKEN_PURPOSE
        or not isinstance(ds_id, str)
        or not isinstance(mat_id, str)
        or not isinstance(art_id, str)
        or not isinstance(art_sha, str)
        or not SHA256_HEX_RE.fullmatch(art_sha)
        or not isinstance(schema_fp, str)
        or not SHA256_HEX_RE.fullmatch(schema_fp)
        or not isinstance(cfg_fp, str)
        or not SHA256_HEX_RE.fullmatch(cfg_fp)
        or not isinstance(exec_fp, str)
        or not SHA256_HEX_RE.fullmatch(exec_fp)
        or not isinstance(op, str)
        or not isinstance(op_ver, str)
        or not isinstance(reg_ver, str)
        or not isinstance(eng_ver, str)
        or explicit_conf is not True
        or isinstance(iat, bool)
        or not isinstance(iat, int)
        or isinstance(exp, bool)
        or not isinstance(exp, int)
        or exp <= iat
        or not isinstance(nonce, str)
        or not nonce
    ):
        raise InvalidTransformationAuthorizationError(
            "Invalid transformation confirmation token claims."
        )

    now_epoch = int((clock or time.time)())
    if now_epoch >= exp:
        raise InvalidTransformationAuthorizationError(
            "Transformation confirmation token has expired.",
            context={"reason": "expired"},
        )

    expected_exec_fp = TransformationExecutionIdentity.for_input_and_config(
        input_identity=expected_input_identity,
        configuration=expected_configuration,
    ).fingerprint()

    checks = (
        ("dataset_mismatch", ds_id, str(expected_input_identity.dataset_id)),
        ("materialization_mismatch", mat_id, str(expected_materialization_id)),
        ("artifact_mismatch", art_id, str(expected_input_identity.input_artifact_id)),
        ("artifact_sha256_mismatch", art_sha, expected_input_identity.input_artifact_sha256),
        ("schema_mismatch", schema_fp, expected_input_identity.input_schema_fingerprint),
        ("config_mismatch", cfg_fp, expected_configuration.config_fingerprint()),
        ("operation_mismatch", op, str(expected_configuration.operation)),
        ("operation_version_mismatch", op_ver, expected_configuration.operation_version),
        ("registry_version_mismatch", reg_ver, expected_configuration.registry_version),
        ("engine_version_mismatch", eng_ver, expected_configuration.engine_version),
        ("execution_identity_mismatch", exec_fp, expected_exec_fp),
    )
    for reason_code, got_val, exp_val in checks:
        if not hmac.compare_digest(got_val.encode("utf-8"), exp_val.encode("utf-8")):
            raise InvalidTransformationAuthorizationError(
                "Transformation confirmation token does not match target input or configuration.",
                context={"reason": reason_code},
            )

    return TransformationConfirmationTokenPayload(
        token_version=version,
        purpose=purpose,
        dataset_id=ds_id,
        materialization_id=mat_id,
        input_artifact_id=art_id,
        input_artifact_sha256=art_sha,
        input_schema_fingerprint=schema_fp,
        configuration_fingerprint=cfg_fp,
        execution_identity_fingerprint=exec_fp,
        operation=op,
        operation_version=op_ver,
        registry_version=reg_ver,
        engine_version=eng_ver,
        explicit_confirmation=True,
        issued_at_epoch=iat,
        expires_at_epoch=exp,
        nonce=nonce,
    )
