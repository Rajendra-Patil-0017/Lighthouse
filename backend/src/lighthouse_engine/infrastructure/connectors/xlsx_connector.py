"""Preservation-first XLSX OOXML workbook discovery and hardened Expat extractor."""

from __future__ import annotations

import re
import xml.parsers.expat as expat
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from lighthouse_engine.config import ConnectorResourcePolicy, IngestionPolicy
from lighthouse_engine.domain.connectors import (
    CanonicalSchema,
    ConnectorConfig,
    ConnectorDiagnostic,
    DiagnosticCollector,
    SchemaColumn,
    WorkbookDiscovery,
    WorksheetDescriptor,
    column_index_to_letters,
    parse_a1_cell_ref,
    parse_a1_range,
    validate_header_names,
)
from lighthouse_engine.errors import (
    ConnectorSelectionRequiredError,
    ConnectorValidationError,
    InvalidInputError,
)
from lighthouse_engine.infrastructure.connectors.parquet_writer import BatchedParquetSink
from lighthouse_engine.infrastructure.storage.envelopes import (
    OFFICE_DOC_REL_TYPES,
    SHEET_REL_ID_ATTRS,
    WORKSHEET_REL_TYPES,
    create_hardened_expat_parser,
    expected_rels_member_for_part,
    parse_safe_xml_bytes,
    resolve_ooxml_rel_target,
    xml_local_name,
)

SHARED_STRINGS_REL_TYPES: frozenset[str] = frozenset(
    {
        "http://schemas.openxmlformats.org/officeDocument/2006/relationships/sharedStrings",
        "http://purl.oclc.org/ooxml/officeDocument/relationships/sharedStrings",
    }
)
STYLES_REL_TYPES: frozenset[str] = frozenset(
    {
        "http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles",
        "http://purl.oclc.org/ooxml/officeDocument/relationships/styles",
    }
)
EXCEL_BUILTIN_DATE_FMT_IDS: frozenset[int] = frozenset(
    {14, 15, 16, 17, 18, 19, 20, 21, 22, 45, 46, 47}
)
ZERO_PAD_FMT_RE = re.compile(r"^0{2,}$")
QUOTED_FMT_RE = re.compile(r'"[^"]*"')
STREAM_READ_BYTES = 65_536


class _StopExpatEarly(Exception):
    """Sentinel raised inside discovery Expat handlers once non-empty status is determined."""


@dataclass(frozen=True, slots=True)
class _CellFormatInfo:
    num_fmt_id: int
    format_code: str | None
    is_zero_padded: bool
    is_date_fmt: bool


@dataclass(frozen=True, slots=True)
class _ResolvedWorkbook:
    date_system: Literal["1900", "1904"]
    sheets: tuple[tuple[WorksheetDescriptor, str | None], ...]
    shared_strings_part: str | None
    styles_part: str | None


@dataclass(frozen=True, slots=True)
class XlsxExtractionResult:
    """Result summary emitted by preservation-first XLSX extraction."""

    schema: CanonicalSchema
    row_count: int
    column_count: int
    selected_sheet_name: str
    date_system: Literal["1900", "1904"]
    provenance: dict[str, object]
    diagnostics: dict[str, object]
    parquet_bytes: int


def _is_date_format_code(num_fmt_id: int, format_code: str | None) -> bool:
    if num_fmt_id in EXCEL_BUILTIN_DATE_FMT_IDS:
        return True
    if not format_code:
        return False
    stripped = QUOTED_FMT_RE.sub("", format_code)
    stripped = re.sub(r"\[[^\]]*\]", "", stripped)
    return any(tok in stripped.lower() for tok in ("yy", "dd", "hh", "mm", "ss"))


def _read_zip_member_bounded(
    zf: zipfile.ZipFile,
    member_name: str,
    *,
    max_bytes: int,
) -> bytes:
    info = zf.getinfo(member_name)
    if info.file_size > max_bytes:
        raise ConnectorValidationError(
            "Workbook XML descriptor exceeds allowed resource bounds.",
            context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
        )
    chunks: list[bytes] = []
    total = 0
    with zf.open(info, "r") as stream:
        while True:
            chunk = stream.read(STREAM_READ_BYTES)
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise ConnectorValidationError(
                    "Workbook XML descriptor exceeded expanded size bound.",
                    context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
                )
            chunks.append(chunk)
    return b"".join(chunks)


def _check_worksheet_non_empty(zf: zipfile.ZipFile, part_path: str) -> bool:
    """Stream sheetData cleanly and stop at the very first populated cell."""
    parser = create_hardened_expat_parser(member_name=part_path)
    in_sheet_data = False
    found_non_empty = False

    def _start(name: str, _attrs: dict[str, str]) -> None:
        nonlocal in_sheet_data, found_non_empty
        local = xml_local_name(name)
        if local == "sheetData":
            in_sheet_data = True
        elif in_sheet_data and local in {"v", "is", "f"}:
            found_non_empty = True
            raise _StopExpatEarly()

    def _end(name: str) -> None:
        nonlocal in_sheet_data
        if xml_local_name(name) == "sheetData":
            in_sheet_data = False

    orig_start: Any = parser.StartElementHandler
    orig_end: Any = parser.EndElementHandler

    def _wrapped_start(name: str, attrs: dict[str, str]) -> None:
        if orig_start is not None:
            orig_start(name, attrs)
        _start(name, attrs)

    def _wrapped_end(name: str) -> None:
        _end(name)
        if orig_end is not None:
            orig_end(name)

    parser.StartElementHandler = _wrapped_start
    parser.EndElementHandler = _wrapped_end

    with zf.open(part_path, "r") as stream:
        try:
            while True:
                chunk = stream.read(STREAM_READ_BYTES)
                if not chunk:
                    break
                parser.Parse(chunk, False)
            parser.Parse(b"", True)
        except _StopExpatEarly:
            return False  # Not empty
        except expat.ExpatError as exc:
            raise ConnectorValidationError(
                "Worksheet XML could not be parsed cleanly during discovery.",
                context={"diagnostic_code": "MALFORMED_WORKSHEET_XML"},
            ) from exc
    return not found_non_empty


def _resolve_workbook_structure(
    zf: zipfile.ZipFile,
    *,
    ingestion_policy: IngestionPolicy,
    connector_policy: ConnectorResourcePolicy,
) -> _ResolvedWorkbook:
    root_rels_bytes = _read_zip_member_bounded(
        zf, "_rels/.rels", max_bytes=ingestion_policy.max_xlsx_xml_bytes
    )
    root_rels_xml = parse_safe_xml_bytes(
        root_rels_bytes,
        member_name="_rels/.rels",
        max_bytes=ingestion_policy.max_xlsx_xml_bytes,
    )
    wb_part: str | None = None
    for elem in root_rels_xml.iter():
        if xml_local_name(elem.tag) != "Relationship":
            continue
        if elem.attrib.get("Type", "").strip() in OFFICE_DOC_REL_TYPES:
            wb_part = resolve_ooxml_rel_target(
                rels_member_path="_rels/.rels",
                target=elem.attrib.get("Target", ""),
            )
            break
    if wb_part is None:
        raise ConnectorValidationError(
            "Workbook relationship target could not be resolved.",
            context={"diagnostic_code": "UNSUPPORTED_WORKBOOK"},
        )

    wb_rels_part = expected_rels_member_for_part(wb_part)
    wb_rels_bytes = _read_zip_member_bounded(
        zf, wb_rels_part, max_bytes=ingestion_policy.max_xlsx_xml_bytes
    )
    wb_rels_xml = parse_safe_xml_bytes(
        wb_rels_bytes,
        member_name=wb_rels_part,
        max_bytes=ingestion_policy.max_xlsx_xml_bytes,
    )
    rel_map: dict[str, tuple[str, str]] = {}
    shared_strings_part: str | None = None
    styles_part: str | None = None
    members = set(zf.namelist())

    for elem in wb_rels_xml.iter():
        if xml_local_name(elem.tag) != "Relationship":
            continue
        rid = elem.attrib.get("Id", "").strip()
        rtype = elem.attrib.get("Type", "").strip()
        target = resolve_ooxml_rel_target(
            rels_member_path=wb_rels_part,
            target=elem.attrib.get("Target", ""),
        )
        if rid:
            rel_map[rid] = (rtype, target)
        if rtype in SHARED_STRINGS_REL_TYPES and target in members:
            shared_strings_part = target
        elif rtype in STYLES_REL_TYPES and target in members:
            styles_part = target

    wb_bytes = _read_zip_member_bounded(zf, wb_part, max_bytes=ingestion_policy.max_xlsx_xml_bytes)
    wb_xml = parse_safe_xml_bytes(
        wb_bytes,
        member_name=wb_part,
        max_bytes=ingestion_policy.max_xlsx_xml_bytes,
    )
    date_system: Literal["1900", "1904"] = "1900"
    sheets: list[tuple[WorksheetDescriptor, str | None]] = []

    for elem in wb_xml.iter():
        local = xml_local_name(elem.tag)
        if local == "workbookPr":
            d1904 = elem.attrib.get("date1904", "").strip().lower()
            if d1904 in {"1", "true"}:
                date_system = "1904"
        elif local == "sheet":
            if len(sheets) >= connector_policy.max_worksheets_inspected:
                raise ConnectorValidationError(
                    "Workbook exceeds maximum inspectable worksheet count.",
                    context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
                )
            sheet_name = elem.attrib.get("name", "")
            raw_state = elem.attrib.get("state", "visible").strip()
            state: Literal["visible", "hidden", "veryHidden"]
            if raw_state in {"hidden", "veryHidden"}:
                state = raw_state  # type: ignore[assignment]
            else:
                state = "visible"

            rid = next(
                (elem.attrib[attr] for attr in SHEET_REL_ID_ATTRS if attr in elem.attrib),
                "",
            )
            rel_entry = rel_map.get(rid)
            is_supported = False
            sheet_part: str | None = None
            is_empty: bool | None = None
            if rel_entry is not None and rel_entry[0] in WORKSHEET_REL_TYPES:
                if rel_entry[1] in members and rel_entry[1].lower().endswith(".xml"):
                    is_supported = True
                    sheet_part = rel_entry[1]
                    is_empty = _check_worksheet_non_empty(zf, sheet_part)

            desc = WorksheetDescriptor(
                index=len(sheets),
                name=sheet_name,
                state=state,
                is_supported_sheet=is_supported,
                is_empty=is_empty,
            )
            sheets.append((desc, sheet_part))

    return _ResolvedWorkbook(
        date_system=date_system,
        sheets=tuple(sheets),
        shared_strings_part=shared_strings_part,
        styles_part=styles_part,
    )


def discover_xlsx_workbook(
    file_path: Path,
    *,
    ingestion_policy: IngestionPolicy,
    connector_policy: ConnectorResourcePolicy,
) -> WorkbookDiscovery:
    """Return bounded, read-only OOXML worksheet choices and workbook metadata."""
    with zipfile.ZipFile(file_path, mode="r", allowZip64=True) as zf:
        resolved = _resolve_workbook_structure(
            zf,
            ingestion_policy=ingestion_policy,
            connector_policy=connector_policy,
        )

    descriptors = tuple(item[0] for item in resolved.sheets)
    visible_supported = [d for d in descriptors if d.state == "visible" and d.is_supported_sheet]
    eligible_nonempty = [d for d in visible_supported if d.is_empty is False]
    diags: list[ConnectorDiagnostic] = []

    if len(eligible_nonempty) == 1:
        selection_required = False
        selected_name: str | None = eligible_nonempty[0].name
    elif len(eligible_nonempty) > 1:
        selection_required = True
        selected_name = None
    elif len(visible_supported) == 1:
        selection_required = False
        selected_name = visible_supported[0].name
    else:
        selection_required = True
        selected_name = None

    if any(not d.is_supported_sheet for d in descriptors):
        diags.append(
            ConnectorDiagnostic(
                code="UNSUPPORTED_WORKSHEET_TYPE_PRESENT",
                severity="warning",
                message=(
                    "Workbook contains non-worksheet tabs (e.g., chart sheets) "
                    "that cannot be materialized."
                ),
            )
        )
    if any(d.state != "visible" for d in descriptors):
        diags.append(
            ConnectorDiagnostic(
                code="HIDDEN_WORKSHEETS_PRESENT",
                severity="warning",
                message="Workbook contains hidden worksheets that require explicit selection.",
            )
        )

    return WorkbookDiscovery(
        source_format="xlsx",
        date_system=resolved.date_system,
        worksheets=descriptors,
        selection_required=selection_required,
        selected_sheet_name=selected_name,
        diagnostics=tuple(diags),
    )


def _parse_shared_strings_stream(
    zf: zipfile.ZipFile,
    part_path: str | None,
    *,
    policy: ConnectorResourcePolicy,
) -> list[str]:
    """Stream sharedStrings.xml preserving outer whitespace and ignoring <rPh>."""
    if part_path is None:
        return []
    info = zf.getinfo(part_path)
    if info.file_size > policy.max_shared_string_table_bytes:
        raise ConnectorValidationError(
            "Shared string table exceeds allowed uncompressed size limit.",
            context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
        )

    parser = create_hardened_expat_parser(member_name=part_path)
    orig_start: Any = parser.StartElementHandler
    orig_end: Any = parser.EndElementHandler

    strings: list[str] = []
    in_si = False
    in_t = False
    rph_depth = 0
    chunks: list[str] = []

    def _start(name: str, attrs: dict[str, str]) -> None:
        nonlocal in_si, in_t, rph_depth
        if orig_start is not None:
            orig_start(name, attrs)
        local = xml_local_name(name)
        if local == "si":
            in_si = True
            chunks.clear()
        elif in_si and local == "rPh":
            rph_depth += 1
        elif in_si and rph_depth == 0 and local == "t":
            in_t = True

    def _end(name: str) -> None:
        nonlocal in_si, in_t, rph_depth
        local = xml_local_name(name)
        if local == "t" and in_t:
            in_t = False
        elif local == "rPh" and rph_depth > 0:
            rph_depth -= 1
        elif local == "si" and in_si:
            in_si = False
            text_val = "".join(chunks)
            chunks.clear()
            if len(strings) >= policy.max_shared_strings:
                raise ConnectorValidationError(
                    "Shared string count exceeds configured limit.",
                    context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
                )
            if len(text_val.encode("utf-8")) > policy.max_text_utf8_bytes:
                raise ConnectorValidationError(
                    "Shared string text exceeds maximum cell text byte limit.",
                    context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
                )
            strings.append(text_val)
        if orig_end is not None:
            orig_end(name)

    def _data(text: str) -> None:
        if in_si and in_t and rph_depth == 0:
            chunks.append(text)

    parser.StartElementHandler = _start
    parser.EndElementHandler = _end
    parser.CharacterDataHandler = _data

    total_read = 0
    with zf.open(part_path, "r") as stream:
        try:
            while True:
                buf = stream.read(STREAM_READ_BYTES)
                if not buf:
                    break
                total_read += len(buf)
                if total_read > policy.max_shared_string_table_bytes:
                    raise ConnectorValidationError(
                        "Shared string table exceeded uncompressed byte limit.",
                        context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
                    )
                parser.Parse(buf, False)
            parser.Parse(b"", True)
        except expat.ExpatError as exc:
            raise ConnectorValidationError(
                "Shared string table XML is malformed.",
                context={"diagnostic_code": "INVALID_SHARED_STRING"},
            ) from exc
    return strings


def _parse_styles_map(
    zf: zipfile.ZipFile,
    part_path: str | None,
    *,
    ingestion_policy: IngestionPolicy,
) -> list[_CellFormatInfo]:
    if part_path is None:
        return []
    raw = _read_zip_member_bounded(zf, part_path, max_bytes=ingestion_policy.max_xlsx_xml_bytes)
    root = parse_safe_xml_bytes(
        raw, member_name=part_path, max_bytes=ingestion_policy.max_xlsx_xml_bytes
    )
    custom_fmts: dict[int, str] = {}
    xfs: list[_CellFormatInfo] = []
    in_cell_xfs = False

    for elem in root.iter():
        local = xml_local_name(elem.tag)
        if local == "numFmt":
            raw_id = elem.attrib.get("numFmtId", "")
            code = elem.attrib.get("formatCode")
            if raw_id.isdigit() and code is not None:
                custom_fmts[int(raw_id)] = code
        elif local == "cellXfs":
            in_cell_xfs = True
        elif local == "cellStyleXfs":
            in_cell_xfs = False
        elif local == "xf" and in_cell_xfs:
            raw_id = elem.attrib.get("numFmtId", "0")
            fmt_id = int(raw_id) if raw_id.isdigit() else 0
            fmt_code = custom_fmts.get(fmt_id)
            xfs.append(
                _CellFormatInfo(
                    num_fmt_id=fmt_id,
                    format_code=fmt_code,
                    is_zero_padded=bool(fmt_code and ZERO_PAD_FMT_RE.fullmatch(fmt_code.strip())),
                    is_date_fmt=_is_date_format_code(fmt_id, fmt_code),
                )
            )
    return xfs


@dataclass(slots=True)
class _ParsedCell:
    col: int
    value: str | None


def _stream_worksheet_rows(
    zf: zipfile.ZipFile,
    sheet_part: str,
    *,
    shared_strings: list[str],
    styles: list[_CellFormatInfo],
    config: ConnectorConfig,
    policy: ConnectorResourcePolicy,
    date_system: Literal["1900", "1904"],
    diagnostics: DiagnosticCollector,
) -> tuple[
    list[tuple[int, dict[int, str | None]]],
    list[tuple[int, int, int, int]],
    dict[int, tuple[str, str | None, bool]],
]:
    """Stream sheet XML boundedly without trusting <dimension> or loading full XML DOM."""
    explicit_bounds: tuple[int, int, int, int] | None = (
        parse_a1_range(config.xlsx_table_range) if config.xlsx_table_range is not None else None
    )

    parser = create_hardened_expat_parser(member_name=sheet_part)
    orig_start: Any = parser.StartElementHandler
    orig_end: Any = parser.EndElementHandler

    rows_out: list[tuple[int, dict[int, str | None]]] = []
    merges: list[tuple[int, int, int, int]] = []
    cell_meta_out: dict[int, tuple[str, str | None, bool]] = {}
    seen_coords: set[tuple[int, int]] = set()
    seen_rows: set[int] = set()

    current_row_num = 0
    current_cells: dict[int, str | None] = {}
    in_row = False
    in_cell = False
    cell_ref = ""
    cell_row = 0
    cell_col = 0
    cell_type = "n"
    cell_style = 0
    has_formula = False
    formula_type = ""
    in_formula = False
    in_v = False
    has_v_tag = False
    in_is = False
    in_is_t = False
    is_rph_depth = 0
    text_buf: list[str] = []

    def _start(name: str, attrs: dict[str, str]) -> None:
        nonlocal in_row, current_row_num, in_cell, cell_ref, cell_row, cell_col
        nonlocal cell_type, cell_style, has_formula, formula_type, in_formula
        nonlocal in_v, has_v_tag, in_is, in_is_t, is_rph_depth
        if orig_start is not None:
            orig_start(name, attrs)
        local = xml_local_name(name)
        if local == "row":
            raw_r = attrs.get("r", "").strip()
            if raw_r:
                if not raw_r.isdigit():
                    raise ConnectorValidationError(
                        "Invalid worksheet row index.",
                        context={"diagnostic_code": "INVALID_COORDINATE"},
                    )
                r_num = int(raw_r)
            else:
                r_num = current_row_num + 1
            if r_num < 1 or r_num > policy.max_sheet_row_index or r_num in seen_rows:
                raise ConnectorValidationError(
                    "Worksheet row index is invalid, duplicate, or exceeds configured bounds.",
                    context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED", "row": r_num},
                )
            seen_rows.add(r_num)
            current_row_num = r_num
            current_cells.clear()
            in_row = True
        elif in_row and local == "c":
            cell_ref = attrs.get("r", "").strip()
            if not cell_ref:
                raise ConnectorValidationError(
                    "Worksheet cell is missing required A1 coordinate.",
                    context={"diagnostic_code": "INVALID_COORDINATE", "row": current_row_num},
                )
            try:
                r_num, c_num = parse_a1_cell_ref(cell_ref)
            except InvalidInputError as exc:
                raise ConnectorValidationError(
                    "Worksheet cell coordinate is invalid.",
                    context={"diagnostic_code": "INVALID_COORDINATE", "cell_ref": cell_ref},
                ) from exc
            if r_num != current_row_num or c_num > policy.max_sheet_col_index:
                raise ConnectorValidationError(
                    "Worksheet cell coordinate violates row parity or column bounds.",
                    context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED", "cell_ref": cell_ref},
                )
            if (r_num, c_num) in seen_coords:
                raise ConnectorValidationError(
                    "Worksheet contains duplicate cell coordinates.",
                    context={"diagnostic_code": "DUPLICATE_COORDINATE", "cell_ref": cell_ref},
                )
            seen_coords.add((r_num, c_num))
            cell_row = r_num
            cell_col = c_num
            cell_type = attrs.get("t", "n").strip() or "n"
            raw_s = attrs.get("s", "0").strip()
            cell_style = int(raw_s) if raw_s.isdigit() else 0
            has_formula = False
            formula_type = ""
            in_formula = False
            in_v = False
            has_v_tag = False
            in_is = False
            in_is_t = False
            is_rph_depth = 0
            text_buf.clear()
            in_cell = True
        elif in_cell and local == "f":
            has_formula = True
            formula_type = attrs.get("t", "normal").strip() or "normal"
            in_formula = True
        elif in_cell and local == "v" and not in_formula:
            in_v = True
            has_v_tag = True
            text_buf.clear()
        elif in_cell and local == "is":
            in_is = True
            text_buf.clear()
        elif in_is and local == "rPh":
            is_rph_depth += 1
        elif in_is and is_rph_depth == 0 and local == "t":
            in_is_t = True
        elif local == "mergeCell":
            ref = attrs.get("ref", "").strip()
            try:
                m_bounds = parse_a1_range(ref)
            except InvalidInputError as exc:
                raise ConnectorValidationError(
                    "Invalid worksheet mergeCell coordinate range.",
                    context={"diagnostic_code": "UNSUPPORTED_MERGED_LAYOUT"},
                ) from exc
            merges.append(m_bounds)

    def _end(name: str) -> None:
        nonlocal in_row, in_cell, in_formula, in_v, in_is, in_is_t, is_rph_depth
        local = xml_local_name(name)
        if local == "f" and in_formula:
            in_formula = False
        elif local == "v" and in_v:
            in_v = False
        elif local == "t" and in_is_t:
            in_is_t = False
        elif local == "rPh" and is_rph_depth > 0:
            is_rph_depth -= 1
        elif local == "is" and in_is:
            in_is = False
        elif local == "c" and in_cell:
            in_cell = False
            within_range = True
            if explicit_bounds is not None:
                r1, c1, r2, c2 = explicit_bounds
                within_range = (r1 <= cell_row <= r2) and (c1 <= cell_col <= c2)

            if within_range:
                val = _resolve_cell_value(
                    cell_ref=cell_ref,
                    cell_row=cell_row,
                    cell_type=cell_type,
                    cell_style=cell_style,
                    has_formula=has_formula,
                    formula_type=formula_type,
                    has_v_tag=has_v_tag,
                    raw_text="".join(text_buf),
                    shared_strings=shared_strings,
                    styles=styles,
                    config=config,
                    policy=policy,
                    date_system=date_system,
                    diagnostics=diagnostics,
                )
                if val is not None:
                    current_cells[cell_col] = val
                    fmt_code: str | None = None
                    if 0 <= cell_style < len(styles):
                        info = styles[cell_style]
                        fmt_code = info.format_code or f"numFmtId:{info.num_fmt_id}"
                    elif cell_type == "n":
                        fmt_code = "numFmtId:0"
                    cell_meta_out[cell_row * 1_000_000 + cell_col] = (
                        cell_type,
                        fmt_code,
                        has_formula,
                    )
            text_buf.clear()
        elif local == "row" and in_row:
            in_row = False
            if len(rows_out) > policy.max_rows:
                raise ConnectorValidationError(
                    "Worksheet populated rows exceed configured maximum row limit.",
                    context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED", "row": current_row_num},
                )
            rows_out.append((current_row_num, dict(current_cells)))
            current_cells.clear()
        if orig_end is not None:
            orig_end(name)

    def _data(text: str) -> None:
        if (in_v and not in_formula) or (in_is and in_is_t and is_rph_depth == 0):
            text_buf.append(text)
            if sum(len(x) for x in text_buf) > policy.max_text_utf8_bytes:
                raise ConnectorValidationError(
                    "Worksheet cell text exceeds maximum byte limit.",
                    context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED", "cell_ref": cell_ref},
                )

    parser.StartElementHandler = _start
    parser.EndElementHandler = _end
    parser.CharacterDataHandler = _data

    with zf.open(sheet_part, "r") as stream:
        try:
            while True:
                buf = stream.read(STREAM_READ_BYTES)
                if not buf:
                    break
                parser.Parse(buf, False)
            parser.Parse(b"", True)
        except expat.ExpatError as exc:
            raise ConnectorValidationError(
                "Worksheet XML is malformed.",
                context={"diagnostic_code": "MALFORMED_WORKSHEET_XML"},
            ) from exc

    return rows_out, merges, cell_meta_out


def _resolve_cell_value(
    *,
    cell_ref: str,
    cell_row: int,
    cell_type: str,
    cell_style: int,
    has_formula: bool,
    formula_type: str,
    has_v_tag: bool,
    raw_text: str,
    shared_strings: list[str],
    styles: list[_CellFormatInfo],
    config: ConnectorConfig,
    policy: ConnectorResourcePolicy,
    date_system: Literal["1900", "1904"],
    diagnostics: DiagnosticCollector,
) -> str | None:
    if cell_type == "e":
        raise ConnectorValidationError(
            "Worksheet contains an Excel error-typed cell.",
            context={"diagnostic_code": "EXCEL_ERROR_CELL", "cell_ref": cell_ref, "row": cell_row},
        )

    if has_formula:
        if config.xlsx_formula_policy == "reject_formulas":
            raise ConnectorValidationError(
                "Worksheet contains formula cells rejected by "
                "xlsx_formula_policy='reject_formulas'.",
                context={
                    "diagnostic_code": "FORMULA_POLICY_VIOLATION",
                    "cell_ref": cell_ref,
                    "row": cell_row,
                },
            )
        if formula_type not in {"normal", "shared", "array"}:
            raise ConnectorValidationError(
                "Unsupported Excel formula subtype encountered.",
                context={
                    "diagnostic_code": "FORMULA_POLICY_VIOLATION",
                    "cell_ref": cell_ref,
                    "row": cell_row,
                },
            )
        if not has_v_tag:
            raise ConnectorValidationError(
                "Formula cell has no stored cached result under cached_value policy.",
                context={
                    "diagnostic_code": "MISSING_FORMULA_CACHED_RESULT",
                    "cell_ref": cell_ref,
                    "row": cell_row,
                },
            )
        diagnostics.add(
            ConnectorDiagnostic(
                code="CACHED_FORMULA_VALUE_USED",
                severity="warning",
                message="Cached formula results were used without evaluation and may be stale.",
                cell_ref=cell_ref,
                row=cell_row,
            )
        )

    if cell_type == "s":
        if not has_v_tag or not raw_text.strip().isdigit():
            raise ConnectorValidationError(
                "Shared string reference is missing or non-numeric.",
                context={"diagnostic_code": "INVALID_SHARED_STRING", "cell_ref": cell_ref},
            )
        idx = int(raw_text.strip())
        if idx < 0 or idx >= len(shared_strings):
            raise ConnectorValidationError(
                "Worksheet cell references an out-of-range shared string index.",
                context={"diagnostic_code": "INVALID_SHARED_STRING", "cell_ref": cell_ref},
            )
        return shared_strings[idx]

    if cell_type == "inlineStr":
        return raw_text

    if cell_type == "str":
        return raw_text if has_v_tag else None

    if cell_type == "b":
        if not has_v_tag:
            return None
        cleaned = raw_text.strip().lower()
        if cleaned in {"1", "true"}:
            return "true"
        if cleaned in {"0", "false"}:
            return "false"
        raise ConnectorValidationError(
            "Invalid boolean cell payload in worksheet.",
            context={"diagnostic_code": "INVALID_CELL_FORMAT", "cell_ref": cell_ref},
        )

    if cell_type == "n":
        if not has_v_tag or raw_text == "":
            return None
        if len(raw_text.encode("utf-8")) > policy.max_text_utf8_bytes:
            raise ConnectorValidationError(
                "Numeric cell representation exceeds maximum text size.",
                context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED", "cell_ref": cell_ref},
            )
        if 0 <= cell_style < len(styles):
            fmt_info = styles[cell_style]
            if fmt_info.is_zero_padded:
                diagnostics.add(
                    ConnectorDiagnostic(
                        code="NUMERIC_ZERO_PADDING_FORMAT_DETECTED",
                        severity="warning",
                        message=(
                            "Numeric cell uses zero-padded display formatting; stored numeric text "
                            "is preserved without inferring literal leading-zero identifiers."
                        ),
                        cell_ref=cell_ref,
                        row=cell_row,
                    )
                )
            elif fmt_info.is_date_fmt:
                diagnostics.add(
                    ConnectorDiagnostic(
                        code="EXCEL_DATE_SERIAL_PRESERVED",
                        severity="warning",
                        message=(
                            f"Excel date-formatted serial stored under {date_system} date system "
                            "was preserved as raw serial text."
                        ),
                        cell_ref=cell_ref,
                        row=cell_row,
                    )
                )
                if date_system == "1900" and raw_text.strip() in {"60", "60.0"}:
                    diagnostics.add(
                        ConnectorDiagnostic(
                            code="EXCEL_1900_LEAP_BUG_SERIAL_60",
                            severity="warning",
                            message=(
                                "Serial 60 detected under 1900 date system "
                                "(Excel 1900 leap-year compatibility serial)."
                            ),
                            cell_ref=cell_ref,
                            row=cell_row,
                        )
                    )
        return raw_text

    raise ConnectorValidationError(
        "Unsupported Excel cell type attribute encountered.",
        context={"diagnostic_code": "INVALID_CELL_FORMAT", "cell_ref": cell_ref},
    )


def extract_xlsx_to_parquet(
    file_path: Path,
    *,
    config: ConnectorConfig,
    ingestion_policy: IngestionPolicy,
    connector_policy: ConnectorResourcePolicy,
    staging_dir: Path,
    target_parquet_path: Path,
) -> XlsxExtractionResult:
    """Discover, validate, and extract bounded XLSX table rows cleanly into Zstd Parquet."""
    diagnostics = DiagnosticCollector(max_items=connector_policy.max_diagnostics)

    with zipfile.ZipFile(file_path, mode="r", allowZip64=True) as zf:
        resolved = _resolve_workbook_structure(
            zf,
            ingestion_policy=ingestion_policy,
            connector_policy=connector_policy,
        )
        selected_desc: WorksheetDescriptor | None = None
        selected_part: str | None = None

        if config.xlsx_sheet_name is not None:
            for desc, part in resolved.sheets:
                if desc.name == config.xlsx_sheet_name:
                    selected_desc = desc
                    selected_part = part
                    break
            if selected_desc is None:
                raise ConnectorValidationError(
                    "Requested worksheet name does not exist in workbook.",
                    context={"diagnostic_code": "UNSUPPORTED_WORKSHEET_TYPE"},
                )
            if not selected_desc.is_supported_sheet or selected_part is None:
                raise ConnectorValidationError(
                    "Requested sheet is not a supported worksheet.",
                    context={"diagnostic_code": "UNSUPPORTED_WORKSHEET_TYPE"},
                )
            if selected_desc.state == "veryHidden":
                raise ConnectorValidationError(
                    "Very-hidden worksheets cannot be extracted.",
                    context={"diagnostic_code": "UNSUPPORTED_WORKSHEET_TYPE"},
                )
            if selected_desc.state == "hidden":
                diagnostics.add(
                    ConnectorDiagnostic(
                        code="HIDDEN_SHEET_EXPLICITLY_SELECTED",
                        severity="warning",
                        message="A hidden worksheet was explicitly selected for extraction.",
                    )
                )
        else:
            visible_supported = [
                (d, p)
                for d, p in resolved.sheets
                if d.state == "visible" and d.is_supported_sheet and p is not None
            ]
            eligible_nonempty = [(d, p) for d, p in visible_supported if d.is_empty is False]
            if len(eligible_nonempty) == 1:
                selected_desc, selected_part = eligible_nonempty[0]
            elif len(eligible_nonempty) > 1 or len(visible_supported) != 1:
                raise ConnectorSelectionRequiredError(
                    "Multiple eligible or ambiguous worksheets present; specify xlsx_sheet_name.",
                    context={"diagnostic_code": "WORKSHEET_SELECTION_REQUIRED"},
                )
            else:
                selected_desc, selected_part = visible_supported[0]

        assert selected_desc is not None and selected_part is not None

        shared_strings = _parse_shared_strings_stream(
            zf, resolved.shared_strings_part, policy=connector_policy
        )
        styles = _parse_styles_map(zf, resolved.styles_part, ingestion_policy=ingestion_policy)

        rows_out, merges, cell_meta = _stream_worksheet_rows(
            zf,
            selected_part,
            shared_strings=shared_strings,
            styles=styles,
            config=config,
            policy=connector_policy,
            date_system=resolved.date_system,
            diagnostics=diagnostics,
        )

    # Frame table boundaries from extracted sparse rows
    non_empty_rows = [(r_num, cells) for r_num, cells in rows_out if cells]
    if not non_empty_rows:
        raise ConnectorValidationError(
            "Selected worksheet table contains no populated cells.",
            context={"diagnostic_code": "EMPTY_SELECTED_TABLE"},
        )

    explicit_bounds = (
        parse_a1_range(config.xlsx_table_range) if config.xlsx_table_range is not None else None
    )
    row_by_num = {r_num: cells for r_num, cells in rows_out}

    if config.has_header:
        hdr_cells = row_by_num.get(config.header_row_index, {})
        if not hdr_cells:
            raise ConnectorValidationError(
                "Configured header_row_index contains no populated header cells.",
                context={"diagnostic_code": "MISSING_HEADER", "row": config.header_row_index},
            )
        if explicit_bounds is not None:
            col_start = explicit_bounds[1]
            col_end = explicit_bounds[3]
        else:
            col_start = min(hdr_cells)
            col_end = max(hdr_cells)
        col_count = (col_end - col_start) + 1
        raw_headers = [hdr_cells.get(c, "") or "" for c in range(col_start, col_end + 1)]
        headers = validate_header_names(
            raw_headers,
            max_columns=connector_policy.max_columns,
            max_header_bytes=connector_policy.max_header_bytes,
            row_index=config.header_row_index,
        )
        first_data_row = config.header_row_index + 1
        table_r1 = config.header_row_index
    else:
        if explicit_bounds is not None:
            col_start = explicit_bounds[1]
            col_end = explicit_bounds[3]
            first_data_row = explicit_bounds[0]
        else:
            all_cols = [c for _r, cells in non_empty_rows for c in cells]
            col_start = min(all_cols)
            col_end = max(all_cols)
            first_data_row = non_empty_rows[0][0]
        col_count = (col_end - col_start) + 1
        if col_count > connector_policy.max_columns:
            raise ConnectorValidationError(
                "Selected worksheet columns exceed maximum column limit.",
                context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
            )
        headers = [f"column_{i + 1}" for i in range(col_count)]
        table_r1 = first_data_row

    last_populated_row = non_empty_rows[-1][0]
    table_r2 = explicit_bounds[2] if explicit_bounds is not None else last_populated_row
    if table_r2 < first_data_row:
        raise ConnectorValidationError(
            "Selected worksheet table contains headers with zero data rows.",
            context={"diagnostic_code": "EMPTY_SELECTED_TABLE"},
        )
    if (table_r2 - first_data_row + 1) > connector_policy.max_rows:
        raise ConnectorValidationError(
            "Selected worksheet table exceeds configured maximum rows.",
            context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED"},
        )

    # Warn or reject pre-header rows / stray out-of-range cells outside table bounds
    for r_num, cells in non_empty_rows:
        if r_num < table_r1 and explicit_bounds is None:
            diagnostics.add(
                ConnectorDiagnostic(
                    code="PRE_HEADER_ROWS_IGNORED",
                    severity="warning",
                    message="Populated cells above header_row_index were excluded.",
                    row=r_num,
                )
            )
        elif table_r1 < r_num <= table_r2 and explicit_bounds is None:
            for c_idx in cells:
                if c_idx < col_start or c_idx > col_end:
                    raise ConnectorValidationError(
                        "Worksheet contains populated columns outside declared header bounds.",
                        context={
                            "diagnostic_code": "UNEXPECTED_POPULATED_COLUMN",
                            "row": r_num,
                            "cell_ref": f"{column_index_to_letters(c_idx)}{r_num}",
                        },
                    )

    # Reject merged cells overlapping the selected table rectangle
    for mr1, mc1, mr2, mc2 in merges:
        if mr1 <= table_r2 and mr2 >= table_r1 and mc1 <= col_end and mc2 >= col_start:
            raise ConnectorValidationError(
                "Worksheet contains merged cells overlapping the selected table.",
                context={
                    "diagnostic_code": "UNSUPPORTED_MERGED_LAYOUT",
                    "row": mr1,
                    "cell_ref": f"{column_index_to_letters(mc1)}{mr1}",
                },
            )

    sink = BatchedParquetSink(
        columns=headers,
        staging_dir=staging_dir,
        batch_rows=connector_policy.batch_rows,
    )
    row_ranges: list[list[int]] = []
    col_cell_types: dict[int, dict[str, int]] = {c: {} for c in range(col_start, col_end + 1)}
    col_num_fmts: dict[int, dict[str, int]] = {c: {} for c in range(col_start, col_end + 1)}
    cached_formula_cell_count = 0
    emitted_rows = 0
    total_cells = 0

    for sheet_row in range(first_data_row, table_r2 + 1):
        row_cells = row_by_num.get(sheet_row)
        is_blank_row = not row_cells or all(
            row_cells.get(c) is None for c in range(col_start, col_end + 1)
        )
        if is_blank_row and config.blank_row_policy == "reject":
            raise ConnectorValidationError(
                "Blank worksheet row encountered under blank_row_policy='reject'.",
                context={"diagnostic_code": "EMPTY_RECORD", "row": sheet_row},
            )
        row_values = [
            row_cells.get(c) if row_cells is not None else None
            for c in range(col_start, col_end + 1)
        ]
        for c in range(col_start, col_end + 1):
            meta = cell_meta.get(sheet_row * 1_000_000 + c)
            if meta is not None:
                c_type, f_code, is_f = meta
                t_map = col_cell_types[c]
                t_map[c_type] = t_map.get(c_type, 0) + 1
                if f_code is not None and (len(col_num_fmts[c]) < 16 or f_code in col_num_fmts[c]):
                    f_map = col_num_fmts[c]
                    f_map[f_code] = f_map.get(f_code, 0) + 1
                if is_f:
                    cached_formula_cell_count += 1
        emitted_rows += 1
        total_cells += col_count
        if emitted_rows > connector_policy.max_rows or total_cells > connector_policy.max_cells:
            raise ConnectorValidationError(
                "Selected worksheet table exceeds configured row or cell limits.",
                context={"diagnostic_code": "RESOURCE_LIMIT_EXCEEDED", "row": sheet_row},
            )
        sink.append_row(row_values)
        if row_ranges and row_ranges[-1][0] + row_ranges[-1][1] == sheet_row:
            row_ranges[-1][1] += 1
        else:
            row_ranges.append([sheet_row, 1])

    parquet_bytes = sink.finalize(
        target_parquet_path, max_parquet_bytes=connector_policy.max_parquet_bytes
    )
    schema = CanonicalSchema(
        columns=tuple(
            SchemaColumn(
                name=col,
                position=idx,
                source_column_ref=column_index_to_letters(col_start + idx),
            )
            for idx, col in enumerate(headers)
        ),
        source_format="xlsx",
        connector_version=config.connector_version,
        canonical_version=config.canonical_version,
        has_header=config.has_header,
        header_row_index=config.header_row_index,
        date_system=resolved.date_system,
        selected_sheet_name=selected_desc.name,
    )
    column_provenance = [
        {
            "column_name": headers[idx],
            "source_column_ref": column_index_to_letters(col_start + idx),
            "cell_types": col_cell_types[col_start + idx],
            "number_formats": col_num_fmts[col_start + idx],
        }
        for idx in range(col_count)
    ]
    provenance: dict[str, object] = {
        "source_row_ranges": row_ranges,
        "selected_sheet_name": selected_desc.name,
        "selected_sheet_index": selected_desc.index,
        "date_system": resolved.date_system,
        "col_start_ref": column_index_to_letters(col_start),
        "col_end_ref": column_index_to_letters(col_end),
        "cached_formula_cell_count": cached_formula_cell_count,
        "column_provenance": column_provenance,
    }
    return XlsxExtractionResult(
        schema=schema,
        row_count=emitted_rows,
        column_count=col_count,
        selected_sheet_name=selected_desc.name,
        date_system=resolved.date_system,
        provenance=provenance,
        diagnostics=diagnostics.to_summary_dict(),
        parquet_bytes=parquet_bytes,
    )
