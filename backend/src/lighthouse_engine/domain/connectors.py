"""Versioned connector configuration, diagnostics, canonical schema, and A1 coordinate helpers."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from typing import Any, Literal

from lighthouse_engine.errors import InvalidInputError

CONNECTOR_VERSION = "2.2.0"
CANONICAL_REPRESENTATION_VERSION = "canonical_v1"
RESERVED_PROVENANCE_PREFIX = "__lh_"
ALLOWED_CSV_DELIMITERS: tuple[Literal[",", ";", "\t", "|"], ...] = (",", ";", "\t", "|")

A1_CELL_RE = re.compile(r"^([A-Za-z]{1,3})([1-9][0-9]{0,7})$")


def column_letters_to_index(letters: str) -> int:
    """Convert 1-based Excel column letters ('A' -> 1, 'Z' -> 26, 'AA' -> 27)."""
    if not letters or not letters.isalpha() or not letters.isascii():
        raise InvalidInputError("Invalid Excel column letters.")
    idx = 0
    for ch in letters.upper():
        idx = idx * 26 + (ord(ch) - ord("A") + 1)
    return idx


def column_index_to_letters(index: int) -> str:
    """Convert 1-based integer column index back to Excel uppercase letters."""
    if index < 1:
        raise InvalidInputError("Column index must be >= 1.")
    out: list[str] = []
    cur = index
    while cur > 0:
        cur, rem = divmod(cur - 1, 26)
        out.append(chr(ord("A") + rem))
    return "".join(reversed(out))


def parse_a1_cell_ref(cell_ref: str) -> tuple[int, int]:
    """Parse an A1 cell coordinate into (row_1based, col_1based)."""
    match = A1_CELL_RE.fullmatch(cell_ref.strip())
    if not match:
        raise InvalidInputError("Invalid Excel cell coordinate.")
    col = column_letters_to_index(match.group(1))
    row = int(match.group(2))
    return row, col


def parse_a1_range(range_ref: str) -> tuple[int, int, int, int]:
    """Parse an explicit Excel table range (e.g. 'A1:D20') into (r1, c1, r2, c2)."""
    if not isinstance(range_ref, str) or ":" not in range_ref:
        raise InvalidInputError("Excel table range must be an explicit 'Start:End' reference.")
    parts = [p.strip() for p in range_ref.split(":")]
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise InvalidInputError("Invalid Excel table range format.")
    r1, c1 = parse_a1_cell_ref(parts[0])
    r2, c2 = parse_a1_cell_ref(parts[1])
    if r2 < r1 or c2 < c1:
        raise InvalidInputError("Excel table range end coordinate precedes start coordinate.")
    return r1, c1, r2, c2


@dataclass(frozen=True, slots=True)
class ConnectorDiagnostic:
    """Bounded, privacy-safe connector warning or error without raw cell values or paths."""

    code: str
    severity: Literal["error", "warning"]
    message: str
    row: int | None = None
    column: str | None = None
    cell_ref: str | None = None

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "code": self.code,
            "severity": self.severity,
            "message": self.message,
        }
        if self.row is not None:
            payload["row"] = self.row
        if self.column is not None:
            payload["column"] = self.column
        if self.cell_ref is not None:
            payload["cell_ref"] = self.cell_ref
        return payload


@dataclass(slots=True)
class DiagnosticCollector:
    """Accumulates bounded connector diagnostics while tracking omitted counts."""

    max_items: int = 32
    items: list[ConnectorDiagnostic] = field(default_factory=list)
    omitted_count: int = 0
    _seen_keys: set[tuple[str, str, int | None, str | None, str | None]] = field(
        default_factory=set
    )

    def add(self, diagnostic: ConnectorDiagnostic) -> None:
        key = (
            diagnostic.code,
            diagnostic.severity,
            diagnostic.row,
            diagnostic.column,
            diagnostic.cell_ref,
        )
        if key in self._seen_keys:
            return
        self._seen_keys.add(key)
        if len(self.items) < self.max_items:
            self.items.append(diagnostic)
        else:
            self.omitted_count += 1

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "items": [d.to_dict() for d in self.items],
            "omitted_count": self.omitted_count,
        }


@dataclass(frozen=True, slots=True)
class ConnectorConfig:
    """Explicit, versioned, reproducible connector configuration."""

    source_format: Literal["csv", "xlsx"]
    connector_version: str = CONNECTOR_VERSION
    canonical_version: str = CANONICAL_REPRESENTATION_VERSION
    encoding: Literal["utf-8"] = "utf-8"
    csv_delimiter_mode: Literal["auto", "explicit"] = "auto"
    csv_delimiter: Literal[",", ";", "\t", "|"] | None = None
    has_header: bool = True
    header_row_index: int = 1
    blank_row_policy: Literal["preserve", "reject"] = "preserve"
    xlsx_sheet_name: str | None = None
    xlsx_table_range: str | None = None
    xlsx_formula_policy: Literal["reject_formulas", "cached_value"] = "reject_formulas"

    def __post_init__(self) -> None:
        if self.source_format not in {"csv", "xlsx"}:
            raise InvalidInputError("Unsupported connector source_format.")
        if self.connector_version != CONNECTOR_VERSION:
            raise InvalidInputError("Unsupported connector_version.")
        if self.canonical_version != CANONICAL_REPRESENTATION_VERSION:
            raise InvalidInputError("Unsupported canonical_version.")
        if self.encoding != "utf-8":
            raise InvalidInputError("Only strict utf-8 encoding is supported.")
        if isinstance(self.header_row_index, bool) or self.header_row_index < 1:
            raise InvalidInputError("header_row_index must be >= 1.")
        if not self.has_header and self.header_row_index != 1:
            raise InvalidInputError("header_row_index must be 1 when has_header is false.")
        if self.blank_row_policy not in {"preserve", "reject"}:
            raise InvalidInputError("Unsupported blank_row_policy.")

        if self.source_format == "csv":
            if self.xlsx_sheet_name is not None or self.xlsx_table_range is not None:
                raise InvalidInputError("Excel worksheet options are invalid for CSV sources.")
            if self.csv_delimiter_mode not in {"auto", "explicit"}:
                raise InvalidInputError("Unsupported csv_delimiter_mode.")
            if self.csv_delimiter_mode == "explicit":
                if self.csv_delimiter not in ALLOWED_CSV_DELIMITERS:
                    raise InvalidInputError(
                        "Explicit csv_delimiter must be one of ',', ';', '\\t', or '|'."
                    )
            elif self.csv_delimiter is not None:
                raise InvalidInputError(
                    "csv_delimiter must be omitted when csv_delimiter_mode is 'auto'."
                )
        else:
            if self.csv_delimiter_mode != "auto" or self.csv_delimiter is not None:
                raise InvalidInputError("CSV delimiter options are invalid for XLSX sources.")
            if self.xlsx_formula_policy not in {"reject_formulas", "cached_value"}:
                raise InvalidInputError("Unsupported xlsx_formula_policy.")
            if self.xlsx_sheet_name is not None and not self.xlsx_sheet_name:
                raise InvalidInputError("xlsx_sheet_name cannot be an empty string.")
            if self.xlsx_table_range is not None:
                r1, c1, r2, c2 = parse_a1_range(self.xlsx_table_range)
                normalized_range = (
                    f"{column_index_to_letters(c1)}{r1}:{column_index_to_letters(c2)}{r2}"
                )
                object.__setattr__(self, "xlsx_table_range", normalized_range)
                if self.has_header and not (r1 <= self.header_row_index <= r2):
                    raise InvalidInputError(
                        "header_row_index must lie within xlsx_table_range row bounds."
                    )

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "source_format": self.source_format,
            "connector_version": self.connector_version,
            "canonical_version": self.canonical_version,
            "encoding": self.encoding,
            "csv_delimiter_mode": self.csv_delimiter_mode,
            "csv_delimiter": self.csv_delimiter,
            "has_header": self.has_header,
            "header_row_index": self.header_row_index,
            "blank_row_policy": self.blank_row_policy,
            "xlsx_sheet_name": self.xlsx_sheet_name,
            "xlsx_table_range": self.xlsx_table_range,
            "xlsx_formula_policy": self.xlsx_formula_policy,
        }

    def config_fingerprint(self) -> str:
        encoded = json.dumps(
            self.to_canonical_dict(), sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


@dataclass(frozen=True, slots=True)
class SchemaColumn:
    """Single ordered nullable String column definition with source coordinate provenance."""

    name: str
    position: int
    source_column_ref: str
    dtype: Literal["String"] = "String"
    nullable: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "position": self.position,
            "source_column_ref": self.source_column_ref,
            "dtype": self.dtype,
            "nullable": self.nullable,
        }


@dataclass(frozen=True, slots=True)
class CanonicalSchema:
    """Canonical logical schema and provenance envelope for materialized Parquet."""

    columns: tuple[SchemaColumn, ...]
    source_format: Literal["csv", "xlsx"]
    connector_version: str
    canonical_version: str
    has_header: bool
    header_row_index: int
    nullability_policy: Literal["all_nullable_string"] = "all_nullable_string"
    date_system: Literal["1900", "1904"] | None = None
    resolved_delimiter: str | None = None
    selected_sheet_name: str | None = None

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "columns": [c.to_dict() for c in self.columns],
            "source_format": self.source_format,
            "connector_version": self.connector_version,
            "canonical_version": self.canonical_version,
            "has_header": self.has_header,
            "header_row_index": self.header_row_index,
            "nullability_policy": self.nullability_policy,
            "date_system": self.date_system,
            "resolved_delimiter": self.resolved_delimiter,
            "selected_sheet_name": self.selected_sheet_name,
        }

    def schema_fingerprint(self) -> str:
        encoded = json.dumps(
            self.to_canonical_dict(), sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


@dataclass(frozen=True, slots=True)
class WorksheetDescriptor:
    """Safe discovered metadata for a single XLSX workbook sheet."""

    index: int
    name: str
    state: Literal["visible", "hidden", "veryHidden"]
    is_supported_sheet: bool
    is_empty: bool | None


@dataclass(frozen=True, slots=True)
class WorkbookDiscovery:
    """Read-only XLSX discovery metadata without exposing internal ZIP paths."""

    source_format: Literal["xlsx"]
    date_system: Literal["1900", "1904"]
    worksheets: tuple[WorksheetDescriptor, ...]
    selection_required: bool
    selected_sheet_name: str | None
    diagnostics: tuple[ConnectorDiagnostic, ...] = ()


def validate_header_names(
    raw_headers: list[str],
    *,
    max_columns: int,
    max_header_bytes: int,
    row_index: int,
) -> list[str]:
    """Validate ordered column headers strictly (reject blank, whitespace, duplicate, __lh_)."""
    if not raw_headers or len(raw_headers) > max_columns:
        raise InvalidInputError(
            "Column count is zero or exceeds maximum allowed connector columns.",
            context={"row": row_index},
        )
    seen: set[str] = set()
    validated: list[str] = []
    for idx, hdr in enumerate(raw_headers):
        if len(hdr.encode("utf-8")) > max_header_bytes:
            raise InvalidInputError(
                "Header text exceeds maximum allowed UTF-8 byte length.",
                context={"row": row_index, "column_index": idx + 1},
            )
        if not hdr or not hdr.strip():
            raise InvalidInputError(
                "Blank or whitespace-only column header rejected.",
                context={"row": row_index, "column_index": idx + 1},
            )
        if hdr.startswith(RESERVED_PROVENANCE_PREFIX):
            raise InvalidInputError(
                "Column header uses a reserved internal provenance prefix (__lh_).",
                context={"row": row_index, "column_index": idx + 1},
            )
        if hdr in seen:
            raise InvalidInputError(
                "Duplicate column header rejected without automatic renaming.",
                context={"row": row_index, "column_index": idx + 1},
            )
        seen.add(hdr)
        validated.append(hdr)
    return validated
