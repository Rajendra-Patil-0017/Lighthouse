"""Strict RFC-4180 CSV delimiter detection and preservation-first Polars String extractor."""

from __future__ import annotations

import codecs
import csv
import io
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from lighthouse_engine.config import ConnectorResourcePolicy
from lighthouse_engine.domain.connectors import (
    ALLOWED_CSV_DELIMITERS,
    CanonicalSchema,
    ConnectorConfig,
    ConnectorDiagnostic,
    DiagnosticCollector,
    SchemaColumn,
    validate_header_names,
)
from lighthouse_engine.errors import (
    ConnectorSelectionRequiredError,
    ConnectorValidationError,
)
from lighthouse_engine.infrastructure.connectors.parquet_writer import BatchedParquetSink

CSV_READ_CHUNK_CHARS = 65_536
DELIMITER_SAMPLE_RECORDS = 64


@dataclass(frozen=True, slots=True)
class CsvExtractionResult:
    """Result summary emitted by strict CSV extraction into a staging Parquet file."""

    schema: CanonicalSchema
    row_count: int
    column_count: int
    resolved_delimiter: Literal[",", ";", "\t", "|"]
    provenance: dict[str, object]
    diagnostics: dict[str, object]
    parquet_bytes: int


def _decode_strict_csv_chunks(file_path: Path) -> Iterator[str]:
    """Stream strict UTF-8 text chunks while stripping one optional leading UTF-8 BOM."""
    decoder = codecs.getincrementaldecoder("utf-8")(errors="strict")
    first = True
    try:
        with file_path.open("rb") as handle:
            while True:
                raw = handle.read(CSV_READ_CHUNK_CHARS)
                if not raw:
                    break
                if b"\x00" in raw:
                    raise ConnectorValidationError(
                        "CSV source contains binary NUL bytes.",
                        context={"diagnostic_code": "UNSUPPORTED_ENCODING"},
                    )
                if first:
                    first = False
                    if raw.startswith(codecs.BOM_UTF8):
                        raw = raw[len(codecs.BOM_UTF8) :]
                text = decoder.decode(raw, final=False)
                if text:
                    yield text
            tail = decoder.decode(b"", final=True)
            if tail:
                yield tail
    except UnicodeDecodeError as exc:
        raise ConnectorValidationError(
            "CSV source contains invalid UTF-8 byte sequences.",
            context={"diagnostic_code": "UNSUPPORTED_ENCODING"},
        ) from exc


def iter_strict_csv_records(
    file_path: Path,
    *,
    delimiter: str,
    max_logical_record_bytes: int,
    max_text_utf8_bytes: int,
) -> Iterator[tuple[int, int, int, list[str]]]:
    """Parse strict RFC-4180 CSV yielding (record_num, line_start, line_end, fields)."""
    # States: 0=START_FIELD, 1=IN_UNQUOTED, 2=IN_QUOTED, 3=AFTER_QUOTE
    state = 0
    fields: list[str] = []
    field_chars: list[str] = []
    record_bytes = 0
    record_num = 1
    line_num = 1
    record_line_start = 1
    pending_cr = False
    saw_any_char = False

    def _finalize_field() -> str:
        val = "".join(field_chars)
        field_chars.clear()
        if len(val.encode("utf-8")) > max_text_utf8_bytes:
            raise ConnectorValidationError(
                "CSV cell text exceeds maximum UTF-8 byte limit.",
                context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED", "row": record_num},
            )
        return val

    def _check_record_budget(added_chars: str) -> None:
        nonlocal record_bytes
        record_bytes += len(added_chars.encode("utf-8"))
        if record_bytes > max_logical_record_bytes:
            raise ConnectorValidationError(
                "CSV logical record exceeds maximum byte size.",
                context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED", "row": record_num},
            )

    for chunk in _decode_strict_csv_chunks(file_path):
        for ch in chunk:
            saw_any_char = True
            if pending_cr:
                pending_cr = False
                if ch == "\n":
                    if state == 2:
                        field_chars.append("\n")
                        _check_record_budget("\n")
                        line_num += 1
                        continue
                    # Completed CRLF record separator
                    line_num += 1
                    continue
                # Standalone CR treated cleanly before current char
                if state != 2:
                    line_num += 1

            _check_record_budget(ch)

            if state == 0:
                if ch == '"':
                    state = 2
                elif ch == delimiter:
                    fields.append(_finalize_field())
                elif ch == "\r":
                    fields.append(_finalize_field())
                    yield record_num, record_line_start, line_num, list(fields)
                    fields.clear()
                    record_num += 1
                    record_bytes = 0
                    pending_cr = True
                    line_num += 1
                    record_line_start = line_num
                elif ch == "\n":
                    fields.append(_finalize_field())
                    yield record_num, record_line_start, line_num, list(fields)
                    fields.clear()
                    record_num += 1
                    record_bytes = 0
                    line_num += 1
                    record_line_start = line_num
                else:
                    field_chars.append(ch)
                    state = 1
            elif state == 1:
                if ch == '"':
                    raise ConnectorValidationError(
                        "Invalid unescaped quote character inside unquoted CSV field.",
                        context={"diagnostic_code": "INVALID_CSV_QUOTING", "row": record_num},
                    )
                if ch == delimiter:
                    fields.append(_finalize_field())
                    state = 0
                elif ch == "\r":
                    fields.append(_finalize_field())
                    yield record_num, record_line_start, line_num, list(fields)
                    fields.clear()
                    record_num += 1
                    record_bytes = 0
                    state = 0
                    pending_cr = True
                    line_num += 1
                    record_line_start = line_num
                elif ch == "\n":
                    fields.append(_finalize_field())
                    yield record_num, record_line_start, line_num, list(fields)
                    fields.clear()
                    record_num += 1
                    record_bytes = 0
                    state = 0
                    line_num += 1
                    record_line_start = line_num
                else:
                    field_chars.append(ch)
            elif state == 2:
                if ch == '"':
                    state = 3
                elif ch == "\r":
                    field_chars.append("\r")
                    pending_cr = True
                elif ch == "\n":
                    field_chars.append("\n")
                    line_num += 1
                else:
                    field_chars.append(ch)
            else:  # state == 3 (AFTER_QUOTE)
                if ch == '"':
                    field_chars.append('"')
                    state = 2
                elif ch == delimiter:
                    fields.append(_finalize_field())
                    state = 0
                elif ch == "\r":
                    fields.append(_finalize_field())
                    yield record_num, record_line_start, line_num, list(fields)
                    fields.clear()
                    record_num += 1
                    record_bytes = 0
                    state = 0
                    pending_cr = True
                    line_num += 1
                    record_line_start = line_num
                elif ch == "\n":
                    fields.append(_finalize_field())
                    yield record_num, record_line_start, line_num, list(fields)
                    fields.clear()
                    record_num += 1
                    record_bytes = 0
                    state = 0
                    line_num += 1
                    record_line_start = line_num
                else:
                    raise ConnectorValidationError(
                        "Unexpected character after closing CSV quote.",
                        context={"diagnostic_code": "INVALID_CSV_QUOTING", "row": record_num},
                    )

    if not saw_any_char:
        raise ConnectorValidationError(
            "CSV source contains no records.",
            context={"diagnostic_code": "EMPTY_SELECTED_TABLE"},
        )
    if state == 2:
        raise ConnectorValidationError(
            "CSV source ends inside an unclosed quoted field.",
            context={"diagnostic_code": "INVALID_CSV_QUOTING", "row": record_num},
        )
    if state in {1, 3} or fields:
        fields.append(_finalize_field())
        yield record_num, record_line_start, line_num, list(fields)


def detect_csv_delimiter(
    file_path: Path,
    *,
    policy: ConnectorResourcePolicy,
) -> Literal[",", ";", "\t", "|"]:
    """Detect unambiguous CSV delimiter across complete bounded logical records."""
    valid_multi_col: list[tuple[Literal[",", ";", "\t", "|"], int, int]] = []
    valid_single_col_records = 0
    candidate_char_seen_unquoted: set[str] = set()

    # Use bounded logical-record sampling per candidate delimiter
    for delim in ALLOWED_CSV_DELIMITERS:
        sample_widths: list[int] = []
        valid_syntax = True
        try:
            for idx, (_rec_num, _l1, _l2, row) in enumerate(
                iter_strict_csv_records(
                    file_path,
                    delimiter=delim,
                    max_logical_record_bytes=policy.max_logical_record_bytes,
                    max_text_utf8_bytes=policy.max_text_utf8_bytes,
                )
            ):
                sample_widths.append(len(row))
                if len(sample_widths) == 1:
                    for cand in ALLOWED_CSV_DELIMITERS:
                        if cand != delim and any(cand in cell for cell in row):
                            candidate_char_seen_unquoted.add(cand)
                if idx + 1 >= DELIMITER_SAMPLE_RECORDS:
                    break
        except ConnectorValidationError:
            valid_syntax = False

        if not valid_syntax or not sample_widths:
            continue
        distinct_widths = set(sample_widths)
        if len(distinct_widths) == 1:
            width = sample_widths[0]
            if width >= 2:
                valid_multi_col.append((delim, width, len(sample_widths)))
            elif delim == ",":
                valid_single_col_records = len(sample_widths)

    if len(valid_multi_col) == 1:
        return valid_multi_col[0][0]
    if len(valid_multi_col) > 1:
        raise ConnectorSelectionRequiredError(
            "Multiple candidate CSV delimiters produce consistent multi-column records; "
            "specify csv_delimiter explicitly.",
            context={"diagnostic_code": "AMBIGUOUS_DELIMITER"},
        )

    # Single-column CSV requires clean >= 2 records or zero competing delimiter symbols
    if valid_single_col_records >= 2 and not candidate_char_seen_unquoted:
        return ","
    if valid_single_col_records == 1 and not candidate_char_seen_unquoted:
        return ","
    raise ConnectorSelectionRequiredError(
        "Could not determine an unambiguous CSV delimiter from the sample; "
        "specify csv_delimiter explicitly.",
        context={"diagnostic_code": "AMBIGUOUS_DELIMITER"},
    )


def extract_csv_to_parquet(
    file_path: Path,
    *,
    config: ConnectorConfig,
    policy: ConnectorResourcePolicy,
    staging_dir: Path,
    target_parquet_path: Path,
) -> CsvExtractionResult:
    """Parse CSV strictly in one pass and write canonical nullable String Zstd Parquet."""
    diagnostics = DiagnosticCollector(max_items=policy.max_diagnostics)
    resolved_delim: Literal[",", ";", "\t", "|"]
    if config.csv_delimiter_mode == "explicit":
        assert config.csv_delimiter is not None
        resolved_delim = config.csv_delimiter
    else:
        resolved_delim = detect_csv_delimiter(file_path, policy=policy)

    # Guard csv.field_size_limit defensively even though our strict scanner handles records directly
    csv.field_size_limit(min(policy.max_text_utf8_bytes, 1_048_576))
    _ = io.StringIO  # keep stdlib reference explicit cleanly if inspected

    headers: list[str] | None = None
    expected_cols = 0
    sink: BatchedParquetSink | None = None
    row_ranges: list[list[int]] = []
    header_line_range: list[int] | None = None
    data_line_start: int | None = None
    data_line_end: int | None = None
    row_count = 0
    cell_count = 0

    for rec_num, l_start, l_end, fields in iter_strict_csv_records(
        file_path,
        delimiter=resolved_delim,
        max_logical_record_bytes=policy.max_logical_record_bytes,
        max_text_utf8_bytes=policy.max_text_utf8_bytes,
    ):
        if config.has_header:
            if rec_num < config.header_row_index:
                if any(f != "" for f in fields):
                    diagnostics.add(
                        ConnectorDiagnostic(
                            code="PRE_HEADER_RECORD_SKIPPED",
                            severity="warning",
                            message="Record preceding configured header_row_index was skipped.",
                            row=rec_num,
                        )
                    )
                continue
            if rec_num == config.header_row_index:
                headers = validate_header_names(
                    fields,
                    max_columns=policy.max_columns,
                    max_header_bytes=policy.max_header_bytes,
                    row_index=rec_num,
                )
                expected_cols = len(headers)
                header_line_range = [l_start, l_end]
                sink = BatchedParquetSink(
                    columns=headers,
                    staging_dir=staging_dir,
                    batch_rows=policy.batch_rows,
                )
                continue
        elif headers is None:
            width = len(fields)
            if width == 0 or width > policy.max_columns:
                raise ConnectorValidationError(
                    "CSV column count exceeds configured bounds.",
                    context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED", "row": rec_num},
                )
            headers = [f"column_{i + 1}" for i in range(width)]
            expected_cols = width
            sink = BatchedParquetSink(
                columns=headers,
                staging_dir=staging_dir,
                batch_rows=policy.batch_rows,
            )

        if len(fields) != expected_cols:
            raise ConnectorValidationError(
                "CSV record field count does not match expected table column count.",
                context={"diagnostic_code": "UNEXPECTED_FIELD_COUNT", "row": rec_num},
            )

        is_blank_record = all(val == "" for val in fields)
        if is_blank_record and config.blank_row_policy == "reject":
            raise ConnectorValidationError(
                "Blank CSV record encountered under blank_row_policy='reject'.",
                context={"diagnostic_code": "EMPTY_RECORD", "row": rec_num},
            )

        row_count += 1
        cell_count += expected_cols
        if row_count > policy.max_rows or cell_count > policy.max_cells:
            raise ConnectorValidationError(
                "CSV table exceeds configured maximum row or cell limits.",
                context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED", "row": rec_num},
            )

        assert sink is not None
        sink.append_row(fields)
        if row_ranges and row_ranges[-1][0] + row_ranges[-1][1] == rec_num:
            row_ranges[-1][1] += 1
        else:
            row_ranges.append([rec_num, 1])
        if data_line_start is None:
            data_line_start = l_start
        data_line_end = l_end

    if headers is None or sink is None:
        raise ConnectorValidationError(
            "Configured header_row_index was not found or CSV source had no header.",
            context={"diagnostic_code": "MISSING_HEADER"},
        )
    if row_count == 0:
        raise ConnectorValidationError(
            "CSV source contains headers but zero data records.",
            context={"diagnostic_code": "EMPTY_SELECTED_TABLE"},
        )

    parquet_bytes = sink.finalize(target_parquet_path, max_parquet_bytes=policy.max_parquet_bytes)
    schema = CanonicalSchema(
        columns=tuple(
            SchemaColumn(name=col, position=idx, source_column_ref=str(idx + 1))
            for idx, col in enumerate(headers)
        ),
        source_format="csv",
        connector_version=config.connector_version,
        canonical_version=config.canonical_version,
        has_header=config.has_header,
        header_row_index=config.header_row_index,
        resolved_delimiter=resolved_delim,
    )
    provenance: dict[str, object] = {
        "source_row_ranges": row_ranges,
        "header_line_range": header_line_range,
        "data_line_range": [data_line_start, data_line_end],
    }
    return CsvExtractionResult(
        schema=schema,
        row_count=row_count,
        column_count=expected_cols,
        resolved_delimiter=resolved_delim,
        provenance=provenance,
        diagnostics=diagnostics.to_summary_dict(),
        parquet_bytes=parquet_bytes,
    )
