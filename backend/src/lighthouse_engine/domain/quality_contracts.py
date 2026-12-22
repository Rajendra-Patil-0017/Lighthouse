"""Versioned, closed-schema row quality contracts for reusable pipelines."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import struct
from collections.abc import Mapping
from dataclasses import dataclass, replace
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from lighthouse_engine.domain.identifiers import validate_opaque_id
from lighthouse_engine.domain.models import ContractSeverity
from lighthouse_engine.domain.transformations import (
    TransformationLogicalType,
    TransformationSchema,
)
from lighthouse_engine.errors import DataIntegrityError, InvalidInputError

QUALITY_CONTRACT_SCHEMA_VERSION = "pipeline_quality_contract_v1"
QUALITY_CONTRACT_V2_SCHEMA_VERSION = "pipeline_quality_contract_v2"
CANONICAL_KEY_FRAMING_VERSION = "lh_ck_v1"
MAX_QUALITY_CONTRACT_RULES = 128
MAX_QUALITY_CONTRACT_BYTES = 262_144
MAX_QUALITY_CONTRACT_LITERAL_BYTES = 128
MAX_ALLOWED_VALUES_PER_RULE = 256
MAX_QUALITY_CONTRACT_COLUMN_BYTES = 256

_DECIMAL_LITERAL_RE = re.compile(r"^[+-]?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$")
_RULE_KEYS = frozenset(
    {"rule_id", "column_name", "severity", "predicate", "operator", "threshold", "values"}
)
_CONFIG_KEYS = frozenset(
    {"schema_version", "rules", "standard_tolerance_percent", "duplicate_handling"}
)
_DUP_V1_KEYS = frozenset({"key_columns", "exact_duplicate_disposition"})
_DUP_V2_KEYS = frozenset(
    {
        "key_columns",
        "missing_identifier_policy",
        "exact_duplicate_disposition",
        "timestamp_canonicalization",
    }
)
_MISSING_POLICY_KEYS = frozenset({"action", "severity"})
_TS_POLICY_KEYS = frozenset(
    {
        "naive_timestamp_policy",
        "explicit_zone",
        "ambiguous_local_time",
        "nonexistent_local_time",
        "aware_timestamps",
    }
)
_RESULT_KEYS = frozenset(
    {
        "total_source_records",
        "affected_source_records",
        "critical_source_records",
        "standard_source_records",
        "warning_source_records",
        "publishable",
        "rule_outcomes",
        "standard_tolerance_percent",
        "quarantined_source_records",
        "duplicate_source_records",
        "accepted_source_records",
        "rejected_source_records",
        "removed_duplicate_source_records",
    }
)


class RecordTerminalDisposition(StrEnum):
    """Mutually exclusive terminal disposition assigned to each canonical source record."""

    ACCEPTED = "accepted"
    QUARANTINED = "quarantined"
    REJECTED = "rejected"
    REMOVED_DUPLICATE = "removed_duplicate"


class MissingIdentifierAction(StrEnum):
    """Explicit handling policy when any configured source key column is missing."""

    ACCEPT = "accept"
    QUARANTINE = "quarantine"


class ExactDuplicateDisposition(StrEnum):
    """Explicit handling policy for exact duplicate canonical source rows."""

    PRESERVE = "preserve"
    DEDUPLICATE = "deduplicate"


@dataclass(frozen=True, slots=True)
class MissingIdentifierPolicy:
    """Closed v2 missing-identifier policy with explicit severity when quarantined."""

    action: MissingIdentifierAction
    severity: ContractSeverity | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.action, MissingIdentifierAction):
            raise InvalidInputError("Unsupported missing_identifier_policy action.")
        if self.action == MissingIdentifierAction.ACCEPT:
            if self.severity is not None:
                raise InvalidInputError(
                    "missing_identifier_policy.severity is not allowed when action is 'accept'."
                )
        else:
            if self.severity not in (ContractSeverity.STANDARD, ContractSeverity.CRITICAL):
                raise InvalidInputError(
                    "missing_identifier_policy with action 'quarantine' requires explicit "
                    "severity 'STANDARD' or 'CRITICAL'."
                )

    @classmethod
    def from_mapping(cls, raw: Any) -> MissingIdentifierPolicy:
        checked = _closed_mapping(
            raw, allowed=_MISSING_POLICY_KEYS, name="missing_identifier_policy"
        )
        if "action" not in checked or not isinstance(checked["action"], str):
            raise InvalidInputError("missing_identifier_policy requires a string 'action'.")
        try:
            action = MissingIdentifierAction(checked["action"])
        except ValueError as exc:
            raise InvalidInputError("Unsupported missing_identifier_policy action.") from exc
        raw_sev = checked.get("severity")
        if action == MissingIdentifierAction.ACCEPT:
            if "severity" in checked:
                raise InvalidInputError(
                    "missing_identifier_policy.severity is forbidden when action is 'accept'."
                )
            return cls(action=action, severity=None)
        if not isinstance(raw_sev, str):
            raise InvalidInputError(
                "missing_identifier_policy requires explicit 'severity' for 'quarantine'."
            )
        try:
            severity = ContractSeverity(raw_sev)
        except ValueError as exc:
            raise InvalidInputError("Unsupported missing_identifier_policy severity.") from exc
        return cls(action=action, severity=severity)

    def to_canonical_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"action": self.action.value}
        if self.severity is not None:
            payload["severity"] = self.severity.value
        return payload


@dataclass(frozen=True, slots=True)
class TimestampCanonicalizationPolicy:
    """Explicit version-bound timestamp canonicalization policy (never uses host timezone)."""

    naive_timestamp_policy: str
    explicit_zone: str | None = None
    ambiguous_local_time: str = "reject"
    nonexistent_local_time: str = "reject"
    aware_timestamps: str = "normalize_utc"

    def __post_init__(self) -> None:
        if self.naive_timestamp_policy not in ("reject", "explicit_zone"):
            raise InvalidInputError("naive_timestamp_policy must be 'reject' or 'explicit_zone'.")
        if self.ambiguous_local_time != "reject":
            raise InvalidInputError("ambiguous_local_time only supports 'reject'.")
        if self.nonexistent_local_time != "reject":
            raise InvalidInputError("nonexistent_local_time only supports 'reject'.")
        if self.aware_timestamps != "normalize_utc":
            raise InvalidInputError("aware_timestamps only supports 'normalize_utc'.")
        if self.naive_timestamp_policy == "reject":
            if self.explicit_zone is not None:
                raise InvalidInputError(
                    "explicit_zone must not be set when naive_timestamp_policy is 'reject'."
                )
        else:
            if not isinstance(self.explicit_zone, str) or not self.explicit_zone.strip():
                raise InvalidInputError(
                    "explicit_zone is required when naive_timestamp_policy is 'explicit_zone'."
                )
            try:
                ZoneInfo(self.explicit_zone)
            except (ZoneInfoNotFoundError, ValueError) as exc:
                raise InvalidInputError(
                    "explicit_zone is not an available IANA timezone identifier."
                ) from exc

    @classmethod
    def from_mapping(cls, raw: Any) -> TimestampCanonicalizationPolicy:
        checked = _closed_mapping(raw, allowed=_TS_POLICY_KEYS, name="timestamp_canonicalization")
        if "naive_timestamp_policy" not in checked or not isinstance(
            checked["naive_timestamp_policy"], str
        ):
            raise InvalidInputError("timestamp_canonicalization requires naive_timestamp_policy.")
        return cls(
            naive_timestamp_policy=checked["naive_timestamp_policy"],
            explicit_zone=checked.get("explicit_zone"),
            ambiguous_local_time=str(checked.get("ambiguous_local_time", "reject")),
            nonexistent_local_time=str(checked.get("nonexistent_local_time", "reject")),
            aware_timestamps=str(checked.get("aware_timestamps", "normalize_utc")),
        )

    def to_canonical_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "naive_timestamp_policy": self.naive_timestamp_policy,
            "ambiguous_local_time": self.ambiguous_local_time,
            "nonexistent_local_time": self.nonexistent_local_time,
            "aware_timestamps": self.aware_timestamps,
        }
        if self.explicit_zone is not None:
            payload["explicit_zone"] = self.explicit_zone
        return payload


def _frame_field(tag: bytes, payload: bytes) -> bytes:
    """Encode one length-delimited, domain+version+type-tagged canonical byte frame."""
    prefix = CANONICAL_KEY_FRAMING_VERSION.encode("ascii")
    return (
        struct.pack(">I", len(prefix))
        + prefix
        + struct.pack(">I", len(tag))
        + tag
        + struct.pack(">I", len(payload))
        + payload
    )


def encode_canonical_field(
    value: Any,
    *,
    timestamp_policy: TimestampCanonicalizationPolicy | None = None,
) -> bytes:
    """Encode one source value into collision-resistant canonical bytes; fail closed otherwise."""
    if value is None:
        return _frame_field(b"NUL", b"")
    if isinstance(value, bool):
        return _frame_field(b"BOOL1" if value else b"BOOL0", b"")
    if isinstance(value, int):
        return _frame_field(b"INT", str(value).encode("ascii"))
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise DataIntegrityError("Non-finite Decimal cannot be canonically compared.")
        # Preserve scale strictly so 1.0 and 1.00 remain distinct.
        return _frame_field(b"DEC", format(value, "f").encode("ascii"))
    if isinstance(value, str):
        try:
            encoded = value.encode("utf-8", errors="strict")
        except UnicodeEncodeError as exc:
            raise DataIntegrityError("Invalid UTF-8 string cannot be compared.") from exc
        return _frame_field(b"STR", encoded)
    if isinstance(value, dt.datetime):
        if timestamp_policy is None:
            raise DataIntegrityError(
                "Timestamp comparison requires an explicit timestamp_canonicalization policy."
            )
        if value.tzinfo is None or value.utcoffset() is None:
            if timestamp_policy.naive_timestamp_policy != "explicit_zone":
                raise DataIntegrityError("Naive timestamp rejected by contract policy.")
            assert timestamp_policy.explicit_zone is not None
            try:
                tz = ZoneInfo(timestamp_policy.explicit_zone)
            except (ZoneInfoNotFoundError, ValueError) as exc:
                raise DataIntegrityError("Configured IANA timezone is unavailable.") from exc
            aware0 = value.replace(tzinfo=tz, fold=0)
            aware1 = value.replace(tzinfo=tz, fold=1)
            if aware0.utcoffset() != aware1.utcoffset():
                raise DataIntegrityError("Ambiguous local timestamp rejected by contract policy.")
            roundtrip = aware0.astimezone(dt.UTC).astimezone(tz).replace(tzinfo=None)
            if roundtrip != value:
                raise DataIntegrityError("Nonexistent local timestamp rejected by contract policy.")
            utc_val = aware0.astimezone(dt.UTC)
        else:
            utc_val = value.astimezone(dt.UTC)
        return _frame_field(b"TS", utc_val.isoformat().encode("ascii"))
    if isinstance(value, dt.date):
        return _frame_field(b"DATE", value.isoformat().encode("ascii"))
    raise DataIntegrityError(
        f"Unsupported value type for canonical duplicate comparison: {type(value).__name__}."
    )


def encode_canonical_tuple(
    values: tuple[Any, ...] | list[Any],
    *,
    timestamp_policy: TimestampCanonicalizationPolicy | None = None,
) -> bytes:
    """Encode an ordered composite key or source row with explicit element count framing."""
    parts = [struct.pack(">I", len(values))]
    for value in values:
        parts.append(encode_canonical_field(value, timestamp_policy=timestamp_policy))
    return b"".join(parts)


class QualityContractPredicate(StrEnum):
    """Supported deterministic row predicates; arbitrary expressions are not accepted."""

    NOT_NULL = "not_null"
    NUMERIC_COMPARISON = "numeric_comparison"
    ALLOWED_VALUES = "allowed_values"


class QualityContractOperator(StrEnum):
    """Exact comparison operators for integer and fixed-scale Decimal columns."""

    EQ = "eq"
    NE = "ne"
    GT = "gt"
    GTE = "gte"
    LT = "lt"
    LTE = "lte"


def _closed_mapping(value: Any, *, allowed: frozenset[str], name: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping) or any(not isinstance(key, str) for key in value):
        raise InvalidInputError(f"{name} must be a JSON object.")
    if set(value) - allowed:
        raise InvalidInputError(f"{name} contains unsupported fields.")
    return value


def _canonical_json_bytes(payload: Mapping[str, Any]) -> bytes:
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _canonical_decimal(raw: Any) -> str:
    if isinstance(raw, bool) or isinstance(raw, float):
        raise InvalidInputError("Numeric contract literals must be exact integers or decimals.")
    if len(str(raw).encode("utf-8")) > MAX_QUALITY_CONTRACT_LITERAL_BYTES:
        raise InvalidInputError("Numeric contract literal exceeds supported bounds.")
    if isinstance(raw, int):
        value = Decimal(raw)
    elif isinstance(raw, str) and _DECIMAL_LITERAL_RE.fullmatch(raw):
        try:
            value = Decimal(raw)
        except InvalidOperation as exc:
            raise InvalidInputError("Invalid numeric contract literal.") from exc
    else:
        raise InvalidInputError(
            "Numeric contract literals must use finite, non-scientific decimal syntax."
        )
    if not value.is_finite() or len(value.as_tuple().digits) > MAX_QUALITY_CONTRACT_LITERAL_BYTES:
        raise InvalidInputError("Numeric contract literal exceeds supported bounds.")
    if value == 0:
        return "0"
    canonical = format(value, "f")
    if "." in canonical:
        canonical = canonical.rstrip("0").rstrip(".")
    return canonical


def _canonical_json_value(value: str | int | bool) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode(
        "utf-8"
    )


@dataclass(frozen=True, slots=True)
class QualityContractRule:
    """One typed, immutable predicate bound to a final pipeline output column."""

    rule_id: str
    column_name: str
    severity: ContractSeverity
    predicate: QualityContractPredicate
    operator: QualityContractOperator | None = None
    threshold: str | int | None = None
    values: tuple[str | int | bool, ...] = ()

    def __post_init__(self) -> None:
        validate_opaque_id(self.rule_id, kind="quality_contract_rule")
        if (
            not isinstance(self.column_name, str)
            or not self.column_name
            or "\x00" in self.column_name
            or len(self.column_name.encode("utf-8")) > MAX_QUALITY_CONTRACT_COLUMN_BYTES
        ):
            raise InvalidInputError("Contract column_name is empty or outside supported bounds.")
        if not isinstance(self.severity, ContractSeverity):
            raise InvalidInputError("Unsupported quality contract severity.")
        if not isinstance(self.predicate, QualityContractPredicate):
            raise InvalidInputError("Unsupported quality contract predicate.")

        if self.predicate == QualityContractPredicate.NOT_NULL:
            if self.operator is not None or self.threshold is not None or self.values:
                raise InvalidInputError("not_null rules must not define predicate parameters.")
        elif self.predicate == QualityContractPredicate.NUMERIC_COMPARISON:
            if (
                not isinstance(self.operator, QualityContractOperator)
                or self.threshold is None
                or self.values
            ):
                raise InvalidInputError(
                    "numeric_comparison rules require operator and threshold only."
                )
            _canonical_decimal(self.threshold)
        elif self.predicate == QualityContractPredicate.ALLOWED_VALUES:
            if (
                self.operator is not None
                or self.threshold is not None
                or not isinstance(self.values, tuple)
                or not 1 <= len(self.values) <= MAX_ALLOWED_VALUES_PER_RULE
            ):
                raise InvalidInputError(
                    "allowed_values rules require a bounded non-empty values list only."
                )
            if any(
                not isinstance(value, (str, int, bool))
                or value is None
                or isinstance(value, float)
                or (isinstance(value, str) and len(value.encode("utf-8")) > 4096)
                for value in self.values
            ):
                raise InvalidInputError(
                    "Allowed values must be bounded JSON strings, integers, or booleans."
                )

    @classmethod
    def from_mapping(cls, raw: Any) -> QualityContractRule:
        checked = _closed_mapping(raw, allowed=_RULE_KEYS, name="quality_contract_rule")
        required = {"rule_id", "column_name", "severity", "predicate"}
        if not required.issubset(checked):
            raise InvalidInputError("Quality contract rule is missing required fields.")
        try:
            severity = ContractSeverity(checked["severity"])
            predicate = QualityContractPredicate(checked["predicate"])
        except (TypeError, ValueError) as exc:
            raise InvalidInputError("Unsupported quality contract severity or predicate.") from exc

        raw_rule_id = checked["rule_id"]
        raw_column = checked["column_name"]
        if not isinstance(raw_rule_id, str) or not isinstance(raw_column, str):
            raise InvalidInputError("Contract rule_id and column_name must be strings.")

        if predicate == QualityContractPredicate.NOT_NULL:
            if set(checked) != required:
                raise InvalidInputError("not_null rules must not define predicate parameters.")
            return cls(
                rule_id=raw_rule_id,
                column_name=raw_column,
                severity=severity,
                predicate=predicate,
            )

        if predicate == QualityContractPredicate.NUMERIC_COMPARISON:
            if set(checked) != required | {"operator", "threshold"}:
                raise InvalidInputError(
                    "numeric_comparison rules require exactly operator and threshold."
                )
            if not isinstance(checked["operator"], str):
                raise InvalidInputError("Contract comparison operator must be a string.")
            try:
                operator = QualityContractOperator(checked["operator"])
            except ValueError as exc:
                raise InvalidInputError("Unsupported contract comparison operator.") from exc
            threshold = checked["threshold"]
            if isinstance(threshold, bool) or not isinstance(threshold, (str, int)):
                raise InvalidInputError(
                    "Contract threshold must be an exact decimal string or integer."
                )
            return cls(
                rule_id=raw_rule_id,
                column_name=raw_column,
                severity=severity,
                predicate=predicate,
                operator=operator,
                threshold=threshold,
            )

        if set(checked) != required | {"values"}:
            raise InvalidInputError("allowed_values rules require exactly a values list.")
        raw_values = checked["values"]
        if not isinstance(raw_values, list):
            raise InvalidInputError("Contract allowed values must be a list.")
        return cls(
            rule_id=raw_rule_id,
            column_name=raw_column,
            severity=severity,
            predicate=predicate,
            values=tuple(raw_values),
        )

    def for_column(
        self, logical_type: TransformationLogicalType, *, precision: int | None, scale: int | None
    ) -> QualityContractRule:
        """Validate and canonicalize literals against the predicted output column type."""
        if self.predicate == QualityContractPredicate.NOT_NULL:
            return self
        if self.predicate == QualityContractPredicate.NUMERIC_COMPARISON:
            if logical_type not in (
                TransformationLogicalType.INT64,
                TransformationLogicalType.DECIMAL,
            ):
                raise InvalidInputError("numeric_comparison requires an Int64 or Decimal column.")
            canonical_threshold = _canonical_decimal(self.threshold)
            if logical_type == TransformationLogicalType.INT64:
                threshold = Decimal(canonical_threshold)
                if (
                    threshold != threshold.to_integral_value()
                    or not -(2**63) <= int(threshold) <= 2**63 - 1
                ):
                    raise InvalidInputError(
                        "Int64 contract thresholds must be signed 64-bit integers."
                    )
                return replace(self, threshold=int(threshold))
            assert precision is not None and scale is not None
            threshold = Decimal(canonical_threshold)
            threshold_exponent = threshold.as_tuple().exponent
            if not isinstance(threshold_exponent, int):
                raise InvalidInputError("Decimal contract threshold is not finite.")
            if max(-threshold_exponent, 0) > scale:
                raise InvalidInputError(
                    "Decimal contract threshold scale must not exceed the output column scale."
                )
            return replace(self, threshold=canonical_threshold)

        if logical_type == TransformationLogicalType.STRING:
            if any(not isinstance(value, str) for value in self.values):
                raise InvalidInputError("String allowed_values must contain only strings.")
            canonical_values = tuple(sorted(self.values, key=_canonical_json_value))
        elif logical_type == TransformationLogicalType.INT64:
            if any(
                isinstance(value, bool)
                or not isinstance(value, int)
                or not -(2**63) <= value <= 2**63 - 1
                for value in self.values
            ):
                raise InvalidInputError("Int64 allowed_values must contain signed 64-bit integers.")
            canonical_values = tuple(sorted(self.values))
        elif logical_type == TransformationLogicalType.DECIMAL:
            assert precision is not None and scale is not None
            decimal_values: list[str] = []
            for value in self.values:
                if isinstance(value, bool) or not isinstance(value, (int, str)):
                    raise InvalidInputError(
                        "Decimal allowed_values must be exact decimal literals."
                    )
                canonical = _canonical_decimal(value)
                decimal = Decimal(canonical)
                decimal_exponent = decimal.as_tuple().exponent
                if not isinstance(decimal_exponent, int):
                    raise InvalidInputError("Decimal allowed value is not finite.")
                integer_digits = max(
                    len(decimal.as_tuple().digits) + decimal_exponent,
                    0,
                )
                if max(-decimal_exponent, 0) > scale or integer_digits > precision - scale:
                    raise InvalidInputError(
                        "Decimal allowed value is not representable by the output column."
                    )
                decimal_values.append(canonical)
            canonical_values = tuple(sorted(set(decimal_values), key=Decimal))
        elif logical_type == TransformationLogicalType.BOOLEAN:
            if any(not isinstance(value, bool) for value in self.values):
                raise InvalidInputError("Boolean allowed_values must contain only booleans.")
            canonical_values = tuple(sorted(self.values))
        elif logical_type == TransformationLogicalType.DATE:
            date_values: list[str] = []
            for value in self.values:
                if not isinstance(value, str):
                    raise InvalidInputError("Date allowed_values must use ISO date strings.")
                try:
                    parsed_date = dt.date.fromisoformat(value)
                except ValueError as exc:
                    raise InvalidInputError(
                        "Date allowed value must be an ISO calendar date."
                    ) from exc
                if parsed_date.isoformat() != value:
                    raise InvalidInputError(
                        "Date allowed value must use canonical YYYY-MM-DD form."
                    )
                date_values.append(value)
            canonical_values = tuple(sorted(set(date_values)))
        else:
            raise InvalidInputError("Unsupported output column type for allowed_values.")

        if len(canonical_values) != len(self.values):
            raise InvalidInputError("Allowed values must not contain duplicates.")
        return replace(self, values=canonical_values)

    def to_canonical_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "rule_id": self.rule_id,
            "column_name": self.column_name,
            "severity": self.severity.value,
            "predicate": self.predicate.value,
        }
        if self.predicate == QualityContractPredicate.NUMERIC_COMPARISON:
            payload["operator"] = self.operator.value if self.operator is not None else None
            payload["threshold"] = self.threshold
        elif self.predicate == QualityContractPredicate.ALLOWED_VALUES:
            payload["values"] = list(self.values)
        return payload

    def predicate_key(self) -> bytes:
        payload = self.to_canonical_dict()
        payload.pop("rule_id")
        payload.pop("severity")
        return _canonical_json_bytes(payload)


@dataclass(frozen=True, slots=True)
class QualityContractConfiguration:
    """Bounded, canonically ordered contract rules attached to one immutable pipeline version."""

    rules: tuple[QualityContractRule, ...] = ()
    schema_version: str = QUALITY_CONTRACT_SCHEMA_VERSION
    standard_tolerance_percent: str = "0"
    duplicate_handling: dict[str, Any] | None = None

    def __post_init__(self) -> None:
        if self.schema_version not in (
            QUALITY_CONTRACT_SCHEMA_VERSION,
            QUALITY_CONTRACT_V2_SCHEMA_VERSION,
        ):
            raise InvalidInputError("Unsupported pipeline quality contract schema_version.")
        try:
            tolerance = Decimal(self.standard_tolerance_percent)
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise InvalidInputError("standard_tolerance_percent must be a decimal.") from exc
        if not tolerance.is_finite() or tolerance < 0 or tolerance > 100:
            raise InvalidInputError("standard_tolerance_percent must be between 0 and 100.")
        canonical_tolerance = format(tolerance.normalize(), "f")
        if canonical_tolerance == "-0":
            canonical_tolerance = "0"
        object.__setattr__(self, "standard_tolerance_percent", canonical_tolerance)
        if self.duplicate_handling is not None:
            if not isinstance(self.duplicate_handling, dict):
                raise InvalidInputError("duplicate_handling must be an object.")
            if self.schema_version == QUALITY_CONTRACT_SCHEMA_VERSION:
                if set(self.duplicate_handling) != _DUP_V1_KEYS:
                    raise InvalidInputError("duplicate_handling has unsupported or missing fields.")
                key_columns = self.duplicate_handling["key_columns"]
                disposition = self.duplicate_handling["exact_duplicate_disposition"]
                if (
                    not isinstance(key_columns, list)
                    or not 1 <= len(key_columns) <= 64
                    or any(not isinstance(item, str) or not item for item in key_columns)
                    or len(set(key_columns)) != len(key_columns)
                    or disposition not in ("preserve", "deduplicate")
                ):
                    raise InvalidInputError(
                        "duplicate_handling key_columns/disposition is invalid."
                    )
            else:
                if set(self.duplicate_handling) - _DUP_V2_KEYS:
                    raise InvalidInputError("duplicate_handling contains unsupported fields.")
                required_v2 = {
                    "key_columns",
                    "missing_identifier_policy",
                    "exact_duplicate_disposition",
                }
                if not required_v2.issubset(self.duplicate_handling):
                    raise InvalidInputError(
                        "v2 duplicate_handling requires key_columns, missing_identifier_policy, "
                        "and exact_duplicate_disposition."
                    )
                key_columns = self.duplicate_handling["key_columns"]
                disposition = self.duplicate_handling["exact_duplicate_disposition"]
                if (
                    not isinstance(key_columns, list)
                    or not 1 <= len(key_columns) <= 64
                    or any(
                        not isinstance(item, str) or not item or "\x00" in item
                        for item in key_columns
                    )
                    or len(set(key_columns)) != len(key_columns)
                    or disposition not in ("preserve", "deduplicate")
                ):
                    raise InvalidInputError(
                        "duplicate_handling key_columns/disposition is invalid."
                    )
                missing_pol = MissingIdentifierPolicy.from_mapping(
                    self.duplicate_handling["missing_identifier_policy"]
                )
                normalized_dup: dict[str, Any] = {
                    "key_columns": list(key_columns),
                    "missing_identifier_policy": missing_pol.to_canonical_dict(),
                    "exact_duplicate_disposition": disposition,
                }
                if "timestamp_canonicalization" in self.duplicate_handling:
                    ts_pol = TimestampCanonicalizationPolicy.from_mapping(
                        self.duplicate_handling["timestamp_canonicalization"]
                    )
                    normalized_dup["timestamp_canonicalization"] = ts_pol.to_canonical_dict()
                object.__setattr__(self, "duplicate_handling", normalized_dup)
        if not isinstance(self.rules, tuple) or len(self.rules) > MAX_QUALITY_CONTRACT_RULES:
            raise InvalidInputError(
                f"Quality contract rules must be an immutable tuple of at most "
                f"{MAX_QUALITY_CONTRACT_RULES} items."
            )
        seen_ids: set[str] = set()
        seen_predicates: set[bytes] = set()
        for rule in self.rules:
            if not isinstance(rule, QualityContractRule):
                raise InvalidInputError("Invalid quality contract rule.")
            if rule.rule_id in seen_ids:
                raise InvalidInputError("Duplicate quality contract rule_id.")
            seen_ids.add(rule.rule_id)
            predicate = rule.predicate_key()
            if predicate in seen_predicates:
                raise InvalidInputError("Duplicate quality contract predicate.")
            seen_predicates.add(predicate)
        object.__setattr__(self, "rules", tuple(sorted(self.rules, key=lambda rule: rule.rule_id)))
        if len(self.canonical_json_bytes()) > MAX_QUALITY_CONTRACT_BYTES:
            raise InvalidInputError("Serialized quality contract exceeds 256 KiB.")

    @classmethod
    def from_mapping(cls, raw: Any) -> QualityContractConfiguration:
        checked = _closed_mapping(raw, allowed=_CONFIG_KEYS, name="quality_contract")
        version = checked.get("schema_version", QUALITY_CONTRACT_SCHEMA_VERSION)
        raw_rules = checked.get("rules", [])
        if not isinstance(version, str) or not isinstance(raw_rules, list):
            raise InvalidInputError("Quality contract schema_version and rules are invalid.")
        if version == QUALITY_CONTRACT_V2_SCHEMA_VERSION:
            if "standard_tolerance_percent" not in checked:
                raise InvalidInputError(
                    "pipeline_quality_contract_v2 requires explicit standard_tolerance_percent."
                )
            raw_tol = checked["standard_tolerance_percent"]
            if not isinstance(raw_tol, str) or not _DECIMAL_LITERAL_RE.fullmatch(raw_tol):
                raise InvalidInputError(
                    "v2 standard_tolerance_percent must be an exact non-scientific decimal string."
                )
            tol_str = raw_tol
        else:
            raw_tol = checked.get("standard_tolerance_percent", "0")
            if isinstance(raw_tol, bool) or isinstance(raw_tol, float):
                raise InvalidInputError(
                    "standard_tolerance_percent must be an exact decimal string or integer."
                )
            tol_str = str(raw_tol)
        if len(raw_rules) > MAX_QUALITY_CONTRACT_RULES:
            raise InvalidInputError(
                f"Quality contract rule count exceeds {MAX_QUALITY_CONTRACT_RULES}."
            )
        return cls(
            rules=tuple(QualityContractRule.from_mapping(rule) for rule in raw_rules),
            schema_version=version,
            standard_tolerance_percent=tol_str,
            duplicate_handling=(
                checked["duplicate_handling"] if "duplicate_handling" in checked else None
            ),
        )

    @property
    def is_v2(self) -> bool:
        return self.schema_version == QUALITY_CONTRACT_V2_SCHEMA_VERSION

    def for_schema(self, schema: TransformationSchema) -> QualityContractConfiguration:
        """Validate exact column references/types and canonicalize typed literal values."""
        if not isinstance(schema, TransformationSchema):
            raise InvalidInputError("quality contract validation requires a TransformationSchema.")
        normalized: list[QualityContractRule] = []
        for rule in self.rules:
            column = schema.column_by_name(rule.column_name)
            if column is None:
                raise InvalidInputError(
                    "Quality contract references an unknown exact output column.",
                    context={"rule_id": rule.rule_id},
                )
            normalized.append(
                rule.for_column(
                    column.column_type.logical_type,
                    precision=column.column_type.precision,
                    scale=column.column_type.scale,
                )
            )
        return QualityContractConfiguration(
            tuple(normalized),
            schema_version=self.schema_version,
            standard_tolerance_percent=self.standard_tolerance_percent,
            duplicate_handling=self.duplicate_handling,
        )

    def to_canonical_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "schema_version": self.schema_version,
            "rules": [rule.to_canonical_dict() for rule in self.rules],
        }
        if self.schema_version == QUALITY_CONTRACT_V2_SCHEMA_VERSION:
            payload["standard_tolerance_percent"] = self.standard_tolerance_percent
            if self.duplicate_handling is not None:
                payload["duplicate_handling"] = self.duplicate_handling
        else:
            if self.standard_tolerance_percent != "0":
                payload["standard_tolerance_percent"] = self.standard_tolerance_percent
            if self.duplicate_handling is not None:
                payload["duplicate_handling"] = self.duplicate_handling
        return payload

    def canonical_json_bytes(self) -> bytes:
        return _canonical_json_bytes(self.to_canonical_dict())

    def fingerprint(self) -> str:
        return hashlib.sha256(self.canonical_json_bytes()).hexdigest()


@dataclass(frozen=True, slots=True)
class QualityContractRuleOutcome:
    """Non-sensitive count of records failing one configured rule."""

    rule_id: str
    severity: ContractSeverity
    violating_source_records: int

    def __post_init__(self) -> None:
        validate_opaque_id(self.rule_id, kind="quality_contract_rule")
        if not isinstance(self.severity, ContractSeverity):
            raise DataIntegrityError("Invalid quality contract outcome severity.")
        _require_count(self.violating_source_records, field_name="violating_source_records")

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "rule_id": self.rule_id,
            "severity": self.severity.value,
            "violating_source_records": self.violating_source_records,
        }


def _require_count(value: Any, *, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise DataIntegrityError(f"{field_name} must be a non-negative integer.")
    return value


@dataclass(frozen=True, slots=True)
class QualityContractResult:
    """Validated row-level contract outcome with distinct-record severity accounting."""

    total_source_records: int
    affected_source_records: int
    critical_source_records: int
    standard_source_records: int
    warning_source_records: int
    publishable: bool
    rule_outcomes: tuple[QualityContractRuleOutcome, ...]
    standard_tolerance_percent: str = "0"
    quarantined_source_records: int = 0
    duplicate_source_records: int = 0
    accepted_source_records: int | None = None
    rejected_source_records: int | None = None
    removed_duplicate_source_records: int | None = None

    def __post_init__(self) -> None:
        for name in (
            "total_source_records",
            "affected_source_records",
            "critical_source_records",
            "standard_source_records",
            "warning_source_records",
        ):
            _require_count(getattr(self, name), field_name=name)
        if self.affected_source_records > self.total_source_records:
            raise DataIntegrityError("Affected source record count exceeds total input records.")
        if any(
            count > self.affected_source_records
            for count in (
                self.critical_source_records,
                self.standard_source_records,
                self.warning_source_records,
            )
        ):
            raise DataIntegrityError("Severity source record count exceeds affected records.")
        if not isinstance(self.publishable, bool):
            raise DataIntegrityError("publishable must be a boolean.")
        try:
            tolerance = Decimal(self.standard_tolerance_percent)
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise DataIntegrityError("Invalid standard_tolerance_percent.") from exc
        if not tolerance.is_finite() or tolerance < 0 or tolerance > 100:
            raise DataIntegrityError("Invalid standard_tolerance_percent.")
        standard_ratio = (
            Decimal(self.standard_source_records)
            * Decimal(100)
            / Decimal(self.total_source_records)
            if self.total_source_records
            else Decimal(0)
        )
        expected_publishable = self.critical_source_records == 0 and standard_ratio <= tolerance
        if self.accepted_source_records is not None:
            _require_count(self.accepted_source_records, field_name="accepted_source_records")
            _require_count(
                self.rejected_source_records if self.rejected_source_records is not None else 0,
                field_name="rejected_source_records",
            )
            _require_count(
                self.removed_duplicate_source_records
                if self.removed_duplicate_source_records is not None
                else 0,
                field_name="removed_duplicate_source_records",
            )
            _require_count(
                self.quarantined_source_records,
                field_name="quarantined_source_records",
            )
            total_partition = (
                self.accepted_source_records
                + self.quarantined_source_records
                + (self.rejected_source_records or 0)
                + (self.removed_duplicate_source_records or 0)
            )
            if total_partition != self.total_source_records:
                raise DataIntegrityError(
                    "Terminal source record dispositions do not partition total_source_records."
                )
            # DF-T015: publication requires at least one accepted source record.
            expected_publishable = expected_publishable and self.accepted_source_records >= 1
        if self.publishable != expected_publishable:
            raise DataIntegrityError("Quality contract publishable flag disagrees with outcomes.")
        if not isinstance(self.rule_outcomes, tuple) or any(
            not isinstance(item, QualityContractRuleOutcome) for item in self.rule_outcomes
        ):
            raise DataIntegrityError("rule_outcomes must be an immutable tuple.")
        if any(
            outcome.violating_source_records > self.total_source_records
            or outcome.violating_source_records > self.affected_source_records
            for outcome in self.rule_outcomes
        ):
            raise DataIntegrityError("Rule outcome count exceeds affected source records.")
        if len({outcome.rule_id for outcome in self.rule_outcomes}) != len(self.rule_outcomes):
            raise DataIntegrityError("Duplicate quality contract rule outcome.")
        severity_outcome_counts = {
            severity: sum(
                outcome.violating_source_records
                for outcome in self.rule_outcomes
                if outcome.severity == severity
            )
            for severity in (
                ContractSeverity.CRITICAL,
                ContractSeverity.STANDARD,
                ContractSeverity.WARNING,
            )
        }
        severity_counts = {
            ContractSeverity.CRITICAL: self.critical_source_records,
            ContractSeverity.STANDARD: self.standard_source_records,
            ContractSeverity.WARNING: self.warning_source_records,
        }
        if self.accepted_source_records is None:
            if not self.rule_outcomes:
                if self.duplicate_source_records != self.critical_source_records:
                    raise DataIntegrityError(
                        "Critical duplicate source record counts disagree with duplicate outcomes."
                    )
            elif any(
                not (severity == ContractSeverity.CRITICAL and self.duplicate_source_records > 0)
                and (
                    (severity_outcome_counts[severity] == 0) != (severity_counts[severity] == 0)
                    or severity_counts[severity] > severity_outcome_counts[severity]
                )
                for severity in severity_counts
            ):
                raise DataIntegrityError(
                    "Severity source record counts disagree with rule outcomes."
                )
        else:
            # v2 results may have source-stage missing_identifier (STANDARD/CRITICAL) or
            # conflicting_identifier (CRITICAL) without a corresponding rule_id outcome.
            if self.duplicate_source_records == 0 and (
                not self.rule_outcomes
                and (
                    self.critical_source_records != 0
                    or self.standard_source_records != 0
                    or self.warning_source_records != 0
                )
            ):
                raise DataIntegrityError(
                    "Severity source record counts disagree with empty rule/duplicate outcomes."
                )
            if (
                self.rule_outcomes
                and self.duplicate_source_records == 0
                and any(
                    severity_counts[severity] > severity_outcome_counts[severity]
                    or (
                        severity != ContractSeverity.STANDARD
                        and (severity_outcome_counts[severity] == 0)
                        != (severity_counts[severity] == 0)
                    )
                    for severity in severity_counts
                )
            ):
                raise DataIntegrityError(
                    "Severity source record counts disagree with rule outcomes."
                )

    @classmethod
    def from_mapping(cls, raw: Any) -> QualityContractResult:
        checked = _closed_mapping(raw, allowed=_RESULT_KEYS, name="quality_contract_result")
        required = _RESULT_KEYS - {
            "standard_tolerance_percent",
            "quarantined_source_records",
            "duplicate_source_records",
            "accepted_source_records",
            "rejected_source_records",
            "removed_duplicate_source_records",
        }
        if not required.issubset(checked):
            raise DataIntegrityError("Quality contract result does not match the closed schema.")
        raw_outcomes = checked["rule_outcomes"]
        if not isinstance(raw_outcomes, list):
            raise DataIntegrityError("Quality contract rule_outcomes must be a list.")
        outcomes: list[QualityContractRuleOutcome] = []
        for item in raw_outcomes:
            outcome = _closed_mapping(
                item,
                allowed=frozenset({"rule_id", "severity", "violating_source_records"}),
                name="quality_contract_rule_outcome",
            )
            if set(outcome) != {"rule_id", "severity", "violating_source_records"}:
                raise DataIntegrityError("Quality contract rule outcome is incomplete.")
            try:
                severity = ContractSeverity(outcome["severity"])
            except (TypeError, ValueError) as exc:
                raise DataIntegrityError("Quality contract outcome severity is invalid.") from exc
            outcomes.append(
                QualityContractRuleOutcome(
                    rule_id=outcome["rule_id"],
                    severity=severity,
                    violating_source_records=outcome["violating_source_records"],
                )
            )
        return cls(
            total_source_records=checked["total_source_records"],
            affected_source_records=checked["affected_source_records"],
            critical_source_records=checked["critical_source_records"],
            standard_source_records=checked["standard_source_records"],
            warning_source_records=checked["warning_source_records"],
            publishable=checked["publishable"],
            rule_outcomes=tuple(outcomes),
            standard_tolerance_percent=str(checked.get("standard_tolerance_percent", "0")),
            quarantined_source_records=checked.get("quarantined_source_records", 0),
            duplicate_source_records=checked.get("duplicate_source_records", 0),
            accepted_source_records=checked.get("accepted_source_records"),
            rejected_source_records=checked.get("rejected_source_records"),
            removed_duplicate_source_records=checked.get("removed_duplicate_source_records"),
        )

    def to_canonical_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "total_source_records": self.total_source_records,
            "affected_source_records": self.affected_source_records,
            "critical_source_records": self.critical_source_records,
            "standard_source_records": self.standard_source_records,
            "warning_source_records": self.warning_source_records,
            "publishable": self.publishable,
            "rule_outcomes": [outcome.to_canonical_dict() for outcome in self.rule_outcomes],
            "standard_tolerance_percent": self.standard_tolerance_percent,
            "quarantined_source_records": self.quarantined_source_records,
            "duplicate_source_records": self.duplicate_source_records,
        }
        if self.accepted_source_records is not None:
            payload["accepted_source_records"] = self.accepted_source_records
            payload["rejected_source_records"] = self.rejected_source_records or 0
            payload["removed_duplicate_source_records"] = self.removed_duplicate_source_records or 0
        return payload
