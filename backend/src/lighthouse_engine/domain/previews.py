"""Pure domain contracts for bounded canonical previews, truncation, and source provenance."""

from __future__ import annotations

import re
from bisect import bisect_right
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal

from lighthouse_engine.errors import DataIntegrityError, InvalidInputError

INT_QUERY_RE = re.compile(r"^-?[0-9]{1,12}$")


def parse_preview_offset(raw: str | int | None, *, default: int = 0, max_offset: int) -> int:
    """Strictly parse non-negative integer preview offset rejecting overflow and booleans."""
    if raw is None:
        return default
    if isinstance(raw, bool):
        raise InvalidInputError("Invalid offset query parameter.", context={"field": "offset"})
    if isinstance(raw, int):
        val = raw
    else:
        if not INT_QUERY_RE.fullmatch(raw):
            raise InvalidInputError("Invalid offset query parameter.", context={"field": "offset"})
        val = int(raw)
    if val < 0 or val > max_offset:
        raise InvalidInputError(
            f"Preview offset must be between 0 and {max_offset}.",
            context={"field": "offset", "max_offset": max_offset},
        )
    return val


def parse_preview_limit(
    raw: str | int | None,
    *,
    default: int,
    max_limit: int,
) -> int:
    """Strictly parse positive integer preview row limit."""
    if raw is None:
        return default
    if isinstance(raw, bool):
        raise InvalidInputError("Invalid limit query parameter.", context={"field": "limit"})
    if isinstance(raw, int):
        val = raw
    else:
        if not INT_QUERY_RE.fullmatch(raw):
            raise InvalidInputError("Invalid limit query parameter.", context={"field": "limit"})
        val = int(raw)
    if val < 1 or val > max_limit:
        raise InvalidInputError(
            f"Preview limit must be between 1 and {max_limit}.",
            context={"field": "limit", "max_limit": max_limit},
        )
    return val


def select_preview_columns(
    registered_columns: Sequence[str],
    requested_columns: Sequence[str] | None,
    *,
    default_columns: int,
    max_selected_columns: int,
    max_column_param_bytes: int,
) -> tuple[list[int], bool, int]:
    """Resolve ordered column indices preserving literal names and detecting invalid input."""
    if not registered_columns:
        raise DataIntegrityError("Registered schema contains zero columns.")

    if requested_columns is None:
        count = min(default_columns, max_selected_columns, len(registered_columns))
        omitted = max(0, len(registered_columns) - count)
        return list(range(count)), omitted > 0, omitted

    if len(requested_columns) == 0:
        raise InvalidInputError(
            "Explicit columns parameter cannot be empty.",
            context={"field": "columns"},
        )
    if len(requested_columns) > max_selected_columns:
        raise InvalidInputError(
            f"Cannot select more than {max_selected_columns} columns per preview.",
            context={"field": "columns", "max_selected_columns": max_selected_columns},
        )

    pos_by_name = {name: idx for idx, name in enumerate(registered_columns)}
    selected_indices: list[int] = []
    seen: set[str] = set()
    for name in requested_columns:
        if not isinstance(name, str) or name == "":
            raise InvalidInputError(
                "Column selection cannot contain empty names.",
                context={"field": "columns"},
            )
        if len(name.encode("utf-8")) > max_column_param_bytes:
            raise InvalidInputError(
                "Column selection parameter exceeds maximum UTF-8 byte length.",
                context={"field": "columns"},
            )
        if name in seen:
            raise InvalidInputError(
                "Duplicate column selection is not permitted.",
                context={"field": "columns"},
            )
        idx = pos_by_name.get(name)
        if idx is None:
            raise InvalidInputError(
                "Requested column does not exist in registered schema.",
                context={"field": "columns"},
            )
        seen.add(name)
        selected_indices.append(idx)

    return selected_indices, False, 0


def truncate_utf8_preview(value: str, *, max_bytes: int) -> tuple[str, int, int, bool]:
    """Shorten string on valid UTF-8 code-point boundaries without altering canonical source."""
    raw = value.encode("utf-8")
    orig_len = len(raw)
    if orig_len <= max_bytes:
        return value, orig_len, orig_len, False
    cut = max_bytes
    while cut > 0 and (raw[cut] & 0xC0) == 0x80:
        cut -= 1
    truncated_str = raw[:cut].decode("utf-8")
    return truncated_str, orig_len, cut, True


@dataclass(frozen=True, slots=True)
class SourceRowPosition:
    """Verified source coordinate mapping for one canonical preview row."""

    source_format: Literal["csv", "xlsx"]
    logical_record_number: int | None
    physical_line_number: int | None
    physical_line_known: bool
    worksheet_name: str | None
    worksheet_row_number: int | None
    header_row_index: int
    has_header: bool


class SourceRowMapper:
    """Bounded O(log R) range index mapping canonical row indices to source row numbers."""

    def __init__(
        self,
        *,
        source_format: Literal["csv", "xlsx"],
        ranges: list[tuple[int, int]],
        header_row_index: int,
        has_header: bool,
        worksheet_name: str | None,
    ) -> None:
        self.source_format: Literal["csv", "xlsx"] = source_format
        self.header_row_index = header_row_index
        self.has_header = has_header
        self.worksheet_name = worksheet_name
        self._starts_canonical: list[int] = []
        self._ranges: list[tuple[int, int]] = ranges
        cursor = 0
        for _src_start, count in ranges:
            self._starts_canonical.append(cursor)
            cursor += count
        self.total_rows = cursor

    @classmethod
    def from_provenance(
        cls,
        provenance: dict[str, Any],
        *,
        source_format: Literal["csv", "xlsx"],
        expected_row_count: int,
        has_header: bool,
        header_row_index: int,
        selected_sheet_name: str | None,
        max_ranges: int,
    ) -> SourceRowMapper:
        """Strictly validate complete persisted source_row_ranges before mapping any row."""
        if not isinstance(provenance, dict):
            raise DataIntegrityError("Persisted materialization provenance must be an object.")
        raw_ranges = provenance.get("source_row_ranges")
        if not isinstance(raw_ranges, list) or len(raw_ranges) > max_ranges:
            raise DataIntegrityError(
                "Persisted source_row_ranges metadata is missing, invalid, or exceeds bounds."
            )
        if expected_row_count > 0 and len(raw_ranges) == 0:
            raise DataIntegrityError("Persisted source_row_ranges is empty for non-empty rows.")

        parsed_ranges: list[tuple[int, int]] = []
        prev_end = 0
        total_covered = 0
        for item in raw_ranges:
            if (
                not isinstance(item, (list, tuple))
                or len(item) != 2
                or isinstance(item[0], bool)
                or isinstance(item[1], bool)
                or not isinstance(item[0], int)
                or not isinstance(item[1], int)
            ):
                raise DataIntegrityError("Invalid entry format in persisted source_row_ranges.")
            src_start, count = item[0], item[1]
            if src_start < 1 or count < 1:
                raise DataIntegrityError("Persisted source_row_ranges must contain positive ints.")
            if has_header and src_start <= header_row_index:
                raise DataIntegrityError(
                    "Persisted data source row precedes or overlaps configured header_row_index."
                )
            if src_start <= prev_end:
                raise DataIntegrityError(
                    "Persisted source_row_ranges must be strictly increasing without overlap."
                )
            prev_end = src_start + count - 1
            total_covered += count
            parsed_ranges.append((src_start, count))

        if total_covered != expected_row_count:
            raise DataIntegrityError(
                "Persisted source_row_ranges coverage disagrees with registered row_count."
            )

        ws_name: str | None = None
        if source_format == "xlsx":
            raw_ws = provenance.get("selected_sheet_name")
            if not isinstance(raw_ws, str) or not raw_ws:
                raise DataIntegrityError("XLSX provenance is missing selected_sheet_name.")
            if selected_sheet_name is not None and raw_ws != selected_sheet_name:
                raise DataIntegrityError(
                    "XLSX provenance selected_sheet_name disagrees with registered schema."
                )
            ws_name = raw_ws
        else:
            raw_dl = provenance.get("data_line_range")
            if raw_dl is not None:
                if (
                    not isinstance(raw_dl, (list, tuple))
                    or len(raw_dl) != 2
                    or isinstance(raw_dl[0], bool)
                    or isinstance(raw_dl[1], bool)
                    or not isinstance(raw_dl[0], int)
                    or not isinstance(raw_dl[1], int)
                    or raw_dl[0] < 1
                    or raw_dl[1] < raw_dl[0]
                ):
                    raise DataIntegrityError("Invalid data_line_range in CSV provenance.")

        return cls(
            source_format=source_format,
            ranges=parsed_ranges,
            header_row_index=header_row_index,
            has_header=has_header,
            worksheet_name=ws_name,
        )

    def resolve_row(self, canonical_row_index: int) -> SourceRowPosition:
        """Map one 0-based canonical row index in O(log R) time without expanding ranges."""
        if canonical_row_index < 0 or canonical_row_index >= self.total_rows:
            raise DataIntegrityError("Canonical row index is out of provenance coverage bounds.")
        idx = bisect_right(self._starts_canonical, canonical_row_index) - 1
        c_start = self._starts_canonical[idx]
        src_start, count = self._ranges[idx]
        offset_in_run = canonical_row_index - c_start
        if offset_in_run < 0 or offset_in_run >= count:
            raise DataIntegrityError("Canonical row index failed source-range offset check.")
        source_pos = src_start + offset_in_run
        if self.source_format == "csv":
            return SourceRowPosition(
                source_format="csv",
                logical_record_number=source_pos,
                physical_line_number=None,
                physical_line_known=False,
                worksheet_name=None,
                worksheet_row_number=None,
                header_row_index=self.header_row_index,
                has_header=self.has_header,
            )
        return SourceRowPosition(
            source_format="xlsx",
            logical_record_number=None,
            physical_line_number=None,
            physical_line_known=False,
            worksheet_name=self.worksheet_name,
            worksheet_row_number=source_pos,
            header_row_index=self.header_row_index,
            has_header=self.has_header,
        )
