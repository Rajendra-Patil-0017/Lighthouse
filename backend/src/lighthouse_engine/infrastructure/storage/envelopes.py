"""Conservative CSV and bounded XLSX OOXML archive envelope validators."""

from __future__ import annotations

import codecs
import posixpath
import re
import struct
import threading
import time
import xml.etree.ElementTree as ET
import xml.parsers.expat as expat
import zipfile
import zlib
from pathlib import Path
from typing import NoReturn

from lighthouse_engine.config import IngestionPolicy
from lighthouse_engine.errors import EmptyUploadError, UnsafeArchiveError, UnsupportedFormatError

# Magic signatures rejected as disguised non-CSV / unsupported binary formats
ZIP_LOCAL_HEADER = b"PK\x03\x04"
ZIP_EOCD_SIG = b"PK\x05\x06"
ZIP_SPANNED_SIG = b"PK\x07\x08"
ZIP_EMPTY_ARCHIVE = b"PK\x05\x06"
OLE2_MAGIC = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
BINARY_MAGIC_PREFIXES: tuple[bytes, ...] = (
    ZIP_LOCAL_HEADER,
    b"PK\x05\x06",
    b"PK\x01\x02",
    b"MZ",
    b"\x7fELF",
    b"%PDF-",
    OLE2_MAGIC,
    b"\x1f\x8b\x08",  # gzip
    b"7z\xbc\xaf'\x1c",
    b"Rar!",
)

PROHIBITED_XLSX_MEMBER_SUFFIXES: tuple[str, ...] = (
    ".zip",
    ".xlsx",
    ".xlsm",
    ".xlsb",
    ".xls",
    ".7z",
    ".rar",
    ".tar",
    ".gz",
    ".exe",
    ".dll",
    ".bat",
    ".cmd",
    ".ps1",
    ".vbs",
    ".js",
    ".bin",
)

PROHIBITED_XLSX_PREFIXES: tuple[str, ...] = (
    "xl/activex/",
    "xl/embeddings/",
)

ALLOWED_COMPRESSION_TYPES: frozenset[int] = frozenset({zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED})
ALLOWED_XML_ENCODINGS: frozenset[str] = frozenset(
    {"utf-8", "utf-16", "utf-16le", "utf-16be", "us-ascii", "ascii"}
)
ALLOWED_WORKBOOK_CONTENT_TYPES: frozenset[str] = frozenset(
    {
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.template.main+xml",
    }
)
OFFICE_DOC_REL_TYPES: frozenset[str] = frozenset(
    {
        "http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument",
        "http://purl.oclc.org/ooxml/officeDocument/relationships/officeDocument",
    }
)
WORKSHEET_REL_TYPES: frozenset[str] = frozenset(
    {
        "http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet",
        "http://purl.oclc.org/ooxml/officeDocument/relationships/worksheet",
    }
)
SHEET_REL_ID_ATTRS: tuple[str, ...] = (
    "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id",
    "{http://purl.oclc.org/ooxml/officeDocument/relationships}id",
)
PROHIBITED_CONTENT_TYPE_TOKENS: tuple[str, ...] = (
    "macroenabled",
    "vbaproject",
    "activex",
    "oleobject",
    "olepackage",
    "x-msdownload",
    "x-executable",
)
URI_SCHEME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*:")
MAX_XML_DEPTH = 64
READ_CHUNK_BYTES = 65_536
ZIP64_EOCD_LOCATOR_SIG = b"PK\x06\x07"
ZIP64_EOCD_SIG = b"PK\x06\x06"


def validate_csv_envelope(file_path: Path, *, policy: IngestionPolicy) -> None:
    """Validate that a staged file is a non-empty strict UTF-8 text envelope."""
    del policy  # Reserved for future envelope knobs; validates streamed chunks strictly.
    decoder = codecs.getincrementaldecoder("utf-8")(errors="strict")
    total_bytes = 0
    first_chunk = True

    try:
        with file_path.open("rb") as handle:
            while True:
                chunk = handle.read(READ_CHUNK_BYTES)
                if not chunk:
                    break
                if first_chunk:
                    first_chunk = False
                    if chunk.startswith(OLE2_MAGIC):
                        raise UnsupportedFormatError(
                            "Legacy binary spreadsheet content cannot be accepted as CSV."
                        )
                    for magic in BINARY_MAGIC_PREFIXES:
                        if chunk.startswith(magic):
                            raise UnsafeArchiveError(
                                "Binary or archive content was rejected by CSV envelope checks."
                            )
                total_bytes += len(chunk)
                if b"\x00" in chunk:
                    raise UnsafeArchiveError(
                        "CSV source contains binary NUL bytes and was rejected."
                    )
                try:
                    decoded = decoder.decode(chunk, final=False)
                except UnicodeDecodeError as exc:
                    raise UnsafeArchiveError(
                        "CSV source is not valid UTF-8 text (unsupported encoding)."
                    ) from exc

                for ch in decoded:
                    code = ord(ch)
                    if code < 32 and ch not in {"\t", "\n", "\r"}:
                        raise UnsafeArchiveError(
                            "CSV source contains prohibited binary control characters."
                        )
                    if code == 127:
                        raise UnsafeArchiveError(
                            "CSV source contains prohibited ASCII control characters."
                        )

            try:
                decoder.decode(b"", final=True)
            except UnicodeDecodeError as exc:
                raise UnsafeArchiveError(
                    "CSV source ends with an incomplete or invalid UTF-8 sequence."
                ) from exc
    except FileNotFoundError as exc:
        raise UnsafeArchiveError("Staged CSV file disappeared before validation.") from exc

    if total_bytes == 0:
        raise EmptyUploadError("Uploaded CSV file is empty.")


def _inspect_zip_eocd_bounds(file_path: Path, *, policy: IngestionPolicy) -> None:
    """Inspect ZIP End-Of-Central-Directory bounds BEFORE zipfile parses entry records."""
    file_size = file_path.stat().st_size
    if file_size == 0:
        raise EmptyUploadError("Uploaded XLSX file is empty.")

    with file_path.open("rb") as handle:
        head = handle.read(8)
        if head.startswith(OLE2_MAGIC):
            raise UnsupportedFormatError(
                "Legacy .xls (OLE2) spreadsheets are unsupported; convert to .xlsx or .csv."
            )
        if file_size < 22:
            raise UnsafeArchiveError("XLSX source is truncated or not a valid OOXML package.")
        if not head.startswith(ZIP_LOCAL_HEADER):
            raise UnsafeArchiveError("XLSX source does not start with a valid ZIP header.")

        tail_len = min(file_size, 65_557)
        handle.seek(file_size - tail_len)
        tail = handle.read(tail_len)

    # Locate rightmost EOCD record whose comment length matches exact remaining bytes
    eocd_offset = -1
    pos = len(tail) - 22
    while pos >= 0:
        idx = tail.rfind(ZIP_EOCD_SIG, 0, pos + 4)
        if idx == -1:
            break
        if idx + 22 <= len(tail):
            comment_len = struct.unpack_from("<H", tail, idx + 20)[0]
            if idx + 22 + comment_len == len(tail):
                eocd_offset = idx
                break
        pos = idx - 1

    if eocd_offset == -1:
        raise UnsafeArchiveError("XLSX archive is missing a valid central directory end record.")

    disk_number, cd_start_disk, entries_disk, total_entries, cd_size, cd_offset = (
        struct.unpack_from("<HHHHII", tail, eocd_offset + 4)
    )
    if disk_number != 0 or cd_start_disk != 0 or entries_disk != total_entries:
        raise UnsafeArchiveError("Multi-disk or spanned XLSX archives are not supported.")

    effective_end_of_cd = file_size
    if total_entries == 0xFFFF or cd_size == 0xFFFFFFFF or cd_offset == 0xFFFFFFFF:
        eocd_abs_offset = (file_size - tail_len) + eocd_offset
        if eocd_offset < 20:
            raise UnsafeArchiveError("XLSX ZIP64 locator is missing or truncated.")
        locator_offset = eocd_offset - 20
        if tail[locator_offset : locator_offset + 4] != ZIP64_EOCD_LOCATOR_SIG:
            raise UnsafeArchiveError("XLSX ZIP64 sentinel used without valid ZIP64 locator.")
        loc_disk, z64_eocd_offset, total_disks = struct.unpack_from(
            "<IQI", tail, locator_offset + 4
        )
        if loc_disk != 0 or total_disks != 1 or z64_eocd_offset + 56 > eocd_abs_offset:
            raise UnsafeArchiveError("XLSX ZIP64 record offsets are invalid.")
        with file_path.open("rb") as handle:
            handle.seek(z64_eocd_offset)
            z64_rec = handle.read(56)
        if len(z64_rec) < 56 or z64_rec[:4] != ZIP64_EOCD_SIG:
            raise UnsafeArchiveError("XLSX ZIP64 end-of-central-directory record is invalid.")
        _, _, _, z64_disk, z64_cd_disk, z64_entries_disk, total_entries, cd_size, cd_offset = (
            struct.unpack_from("<QHHIIQQQQ", z64_rec, 4)
        )
        if z64_disk != 0 or z64_cd_disk != 0 or z64_entries_disk != total_entries:
            raise UnsafeArchiveError("Multi-disk ZIP64 archives are not supported.")
        effective_end_of_cd = z64_eocd_offset

    if total_entries == 0 or total_entries > policy.max_xlsx_entries:
        raise UnsafeArchiveError(
            "XLSX archive entry count exceeds safety limit.",
            context={"max_entries": policy.max_xlsx_entries},
        )
    if cd_size > policy.max_xlsx_central_directory_bytes:
        raise UnsafeArchiveError("XLSX central directory size exceeds safety limit.")
    if cd_offset + cd_size > effective_end_of_cd:
        raise UnsafeArchiveError("XLSX central directory offsets exceed archive bounds.")


def _validate_archive_member_name(name: str) -> str:
    if not name or "\x00" in name or "\\" in name:
        raise UnsafeArchiveError("XLSX archive contains unsafe or backslash member paths.")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in name):
        raise UnsafeArchiveError("XLSX archive member name contains control characters.")
    if name.startswith("/"):
        raise UnsafeArchiveError("XLSX archive contains absolute member paths.")
    stripped = name.rstrip("/")
    parts = stripped.split("/") if stripped else []
    if any(part in {".", "..", ""} for part in parts):
        raise UnsafeArchiveError("XLSX archive contains prohibited path traversal segments.")
    lower = name.lower()
    if any(lower.startswith(prefix) for prefix in PROHIBITED_XLSX_PREFIXES):
        raise UnsupportedFormatError(
            "Workbook contains active controls or embedded objects that are not supported."
        )
    if any(lower.endswith(suffix) for suffix in PROHIBITED_XLSX_MEMBER_SUFFIXES):
        if "vbaproject" in lower or lower.endswith(".bin"):
            raise UnsupportedFormatError(
                "Macro-enabled or binary embedded workbook components are not supported."
            )
        raise UnsafeArchiveError(
            "XLSX archive contains prohibited nested archive or executable entries."
        )
    return name


def _xml_local_name(tag: str) -> str:
    if "}" in tag:
        return tag.rsplit("}", 1)[1]
    if " " in tag:
        return tag.rsplit(" ", 1)[1]
    return tag


def _clark_name(qname: str) -> str:
    if " " not in qname:
        return qname
    ns, local = qname.split(" ", 1)
    return f"{{{ns}}}{local}"


def _create_hardened_expat_parser(
    *,
    member_name: str,
    tree_builder: ET.TreeBuilder | None = None,
) -> expat.XMLParserType:
    """Create encoding-aware Expat parser forbidding DTDs, entities, and deep nesting."""
    parser = expat.ParserCreate(encoding=None, namespace_separator=" ")
    parser.buffer_text = True
    depth = 0

    def _forbid_dtd(*_args: object) -> NoReturn:
        raise UnsafeArchiveError(
            f"OOXML XML descriptor {member_name} contains prohibited DTD or entity declarations."
        )

    def _forbid_ext_entity(*_args: object) -> int:
        raise UnsafeArchiveError(
            f"OOXML XML descriptor {member_name} contains prohibited external entity references."
        )

    def _check_xml_decl(_version: str | None, encoding: str | None, _standalone: int) -> None:
        if encoding is not None and encoding.strip().lower() not in ALLOWED_XML_ENCODINGS:
            raise UnsafeArchiveError(
                f"OOXML XML descriptor {member_name} uses an unsupported character encoding."
            )

    def _start_elem(name: str, attrs: dict[str, str]) -> None:
        nonlocal depth
        depth += 1
        if depth > MAX_XML_DEPTH:
            raise UnsafeArchiveError(
                f"OOXML XML member {member_name} exceeds maximum safe element nesting depth."
            )
        if tree_builder is not None:
            formatted_attrs = {_clark_name(k): v for k, v in attrs.items()}
            tree_builder.start(_clark_name(name), formatted_attrs)

    def _end_elem(name: str) -> None:
        nonlocal depth
        depth -= 1
        if tree_builder is not None:
            tree_builder.end(_clark_name(name))

    parser.XmlDeclHandler = _check_xml_decl
    parser.StartDoctypeDeclHandler = _forbid_dtd
    parser.EntityDeclHandler = _forbid_dtd
    parser.UnparsedEntityDeclHandler = _forbid_dtd
    parser.NotationDeclHandler = _forbid_dtd
    parser.ElementDeclHandler = _forbid_dtd
    parser.AttlistDeclHandler = _forbid_dtd
    parser.ExternalEntityRefHandler = _forbid_ext_entity
    parser.StartElementHandler = _start_elem
    parser.EndElementHandler = _end_elem
    if tree_builder is not None:
        parser.CharacterDataHandler = tree_builder.data
    return parser


def _parse_safe_xml_bytes(raw_bytes: bytes, *, member_name: str, max_bytes: int) -> ET.Element:
    if len(raw_bytes) > max_bytes:
        raise UnsafeArchiveError(f"OOXML XML descriptor {member_name} exceeds maximum size.")
    builder = ET.TreeBuilder()
    parser = _create_hardened_expat_parser(member_name=member_name, tree_builder=builder)
    try:
        parser.Parse(raw_bytes, True)
        return builder.close()
    except expat.ExpatError as exc:
        raise UnsafeArchiveError(f"Malformed OOXML XML descriptor: {member_name}.") from exc


def _resolve_ooxml_rel_target(*, rels_member_path: str, target: str) -> str:
    """Resolve an OOXML relationship Target safely inside archive root."""
    cleaned = target.strip()
    if (
        not cleaned
        or "\\" in cleaned
        or cleaned.startswith("//")
        or URI_SCHEME_RE.match(cleaned)
        or any(ord(ch) < 32 or ord(ch) == 127 for ch in cleaned)
    ):
        raise UnsafeArchiveError("XLSX archive contains unsafe or external relationship target.")

    if rels_member_path == "_rels/.rels":
        base_dir = ""
    else:
        rels_dir = posixpath.dirname(rels_member_path)
        if not rels_dir.endswith("_rels"):
            raise UnsafeArchiveError("Unexpected relationship file location in XLSX archive.")
        base_dir = posixpath.dirname(rels_dir)

    if cleaned.startswith("/"):
        joined = cleaned.lstrip("/")
    elif base_dir:
        joined = f"{base_dir}/{cleaned}"
    else:
        joined = cleaned

    normalized = posixpath.normpath(joined)
    if not normalized or normalized == "." or normalized.startswith("../") or normalized == "..":
        raise UnsafeArchiveError("XLSX relationship target escapes OOXML package root.")
    return normalized


def _expected_rels_member_for_part(part_path: str) -> str:
    dirname = posixpath.dirname(part_path)
    basename = posixpath.basename(part_path)
    if dirname:
        return f"{dirname}/_rels/{basename}.rels"
    return f"_rels/{basename}.rels"


def validate_xlsx_envelope(
    file_path: Path,
    *,
    policy: IngestionPolicy,
    cancel_event: threading.Event | None = None,
) -> None:
    """Validate bounded XLSX ZIP archive safety and semantic OOXML package structure."""
    started = time.monotonic()
    _inspect_zip_eocd_bounds(file_path, policy=policy)

    try:
        with zipfile.ZipFile(file_path, mode="r", allowZip64=True) as zf:
            infos = zf.infolist()
            if len(infos) == 0 or len(infos) > policy.max_xlsx_entries:
                raise UnsafeArchiveError(
                    "XLSX archive entry count is outside allowed safety limits."
                )

            seen_exact: set[str] = set()
            seen_lower: set[str] = set()
            archive_members: set[str] = set()
            declared_total = 0
            actual_total = 0
            actual_compressed_total = 0

            xml_to_inspect: dict[str, bytes] = {}
            core_xml_candidates: dict[str, bytes] = {}

            for info in infos:
                if cancel_event is not None and cancel_event.is_set():
                    raise UnsafeArchiveError("XLSX validation aborted due to request cancellation.")
                if time.monotonic() - started > policy.max_xlsx_validation_seconds:
                    raise UnsafeArchiveError("XLSX archive inspection exceeded time budget.")

                unix_mode = (info.external_attr >> 16) & 0o170000
                if unix_mode == 0o120000:
                    raise UnsafeArchiveError("XLSX archive contains prohibited symlink entries.")

                if info.flag_bits & 0x1:
                    raise UnsupportedFormatError(
                        "Encrypted or password-protected XLSX archives are not supported."
                    )

                if info.compress_type not in ALLOWED_COMPRESSION_TYPES:
                    raise UnsafeArchiveError(
                        "XLSX archive uses an unsupported compression algorithm."
                    )

                name = _validate_archive_member_name(info.filename)
                lower_norm = name.lower()
                if name in seen_exact or lower_norm in seen_lower:
                    raise UnsafeArchiveError(
                        "XLSX archive contains duplicate or ambiguous member names."
                    )
                seen_exact.add(name)
                seen_lower.add(lower_norm)

                if info.is_dir():
                    continue
                archive_members.add(name)

                if info.file_size < 0 or info.compress_size < 0:
                    raise UnsafeArchiveError("XLSX archive member declares negative size.")
                if info.file_size > policy.max_xlsx_member_uncompressed_bytes:
                    raise UnsafeArchiveError("XLSX member declared size exceeds safety limit.")
                declared_total += info.file_size
                if declared_total > policy.max_xlsx_uncompressed_bytes:
                    raise UnsafeArchiveError("XLSX cumulative declared size exceeds safety limit.")
                if (
                    info.compress_type == zipfile.ZIP_DEFLATED
                    and info.compress_size == 0
                    and info.file_size > 0
                ):
                    raise UnsafeArchiveError("XLSX archive entry has inconsistent compressed size.")

                should_buffer_meta = name == "[Content_Types].xml" or lower_norm.endswith(".rels")
                is_xml_member = lower_norm.endswith(".xml") or lower_norm.endswith(".rels")
                xml_stream_parser = (
                    _create_hardened_expat_parser(member_name=name) if is_xml_member else None
                )
                meta_chunks: list[bytes] = []
                member_actual = 0
                first_member_chunk = True

                with zf.open(info, "r") as member_stream:
                    while True:
                        if cancel_event is not None and cancel_event.is_set():
                            raise UnsafeArchiveError(
                                "XLSX validation aborted due to request cancellation."
                            )
                        if time.monotonic() - started > policy.max_xlsx_validation_seconds:
                            raise UnsafeArchiveError(
                                "XLSX archive inspection exceeded time budget."
                            )
                        chunk = member_stream.read(READ_CHUNK_BYTES)
                        if not chunk:
                            break
                        if first_member_chunk:
                            first_member_chunk = False
                            if (
                                chunk.startswith(ZIP_LOCAL_HEADER)
                                or chunk.startswith(OLE2_MAGIC)
                                or chunk.startswith(b"MZ\x90\x00")
                                or chunk.startswith(b"\x7fELF")
                            ):
                                raise UnsafeArchiveError(
                                    "XLSX archive contains prohibited embedded binary or archive."
                                )
                        member_actual += len(chunk)
                        actual_total += len(chunk)
                        if member_actual > policy.max_xlsx_member_uncompressed_bytes:
                            raise UnsafeArchiveError(
                                "XLSX member expanded size exceeds safety limit."
                            )
                        if actual_total > policy.max_xlsx_uncompressed_bytes:
                            raise UnsafeArchiveError(
                                "XLSX cumulative expanded size exceeds safety limit."
                            )
                        if (
                            policy.max_xlsx_compression_ratio is not None
                            and member_actual >= policy.min_ratio_check_bytes
                            and info.compress_size > 0
                            and (member_actual / info.compress_size)
                            > policy.max_xlsx_compression_ratio
                        ):
                            raise UnsafeArchiveError(
                                "XLSX member exceeds safe compression-ratio threshold."
                            )
                        if xml_stream_parser is not None:
                            try:
                                xml_stream_parser.Parse(chunk, False)
                            except expat.ExpatError as exc:
                                raise UnsafeArchiveError(
                                    f"Malformed OOXML XML content in {name}."
                                ) from exc
                        if should_buffer_meta:
                            if member_actual > policy.max_xlsx_xml_bytes:
                                raise UnsafeArchiveError(
                                    "OOXML XML descriptor exceeds maximum inspectable size."
                                )
                            meta_chunks.append(chunk)
                        elif (
                            lower_norm.endswith(".xml")
                            and member_actual <= policy.max_xlsx_xml_bytes
                        ):
                            # Buffer bounded XML descriptors to resolve workbook parts.
                            meta_chunks.append(chunk)

                    if xml_stream_parser is not None:
                        try:
                            xml_stream_parser.Parse(b"", True)
                        except expat.ExpatError as exc:
                            raise UnsafeArchiveError(
                                f"Truncated or malformed OOXML XML content in {name}."
                            ) from exc

                actual_compressed_total += info.compress_size
                if (
                    policy.max_xlsx_compression_ratio is not None
                    and actual_total >= policy.min_ratio_check_bytes
                    and (actual_total / max(actual_compressed_total, 1))
                    > policy.max_xlsx_compression_ratio
                ):
                    raise UnsafeArchiveError(
                        "XLSX archive exceeds safe cumulative expansion ratio."
                    )

                if should_buffer_meta:
                    xml_to_inspect[name] = b"".join(meta_chunks)
                elif (
                    lower_norm.endswith(".xml")
                    and member_actual <= policy.max_xlsx_xml_bytes
                    and meta_chunks
                ):
                    core_xml_candidates[name] = b"".join(meta_chunks)

            # 1) Semantic [Content_Types].xml verification
            ct_bytes = xml_to_inspect.get("[Content_Types].xml")
            if ct_bytes is None:
                raise UnsafeArchiveError("XLSX package is missing [Content_Types].xml.")
            ct_root = _parse_safe_xml_bytes(
                ct_bytes, member_name="[Content_Types].xml", max_bytes=policy.max_xlsx_xml_bytes
            )
            if _xml_local_name(ct_root.tag) != "Types":
                raise UnsafeArchiveError("Invalid [Content_Types].xml root element.")

            part_overrides: dict[str, str] = {}
            default_types: dict[str, str] = {}
            for elem in ct_root.iter():
                local = _xml_local_name(elem.tag)
                ctype = elem.attrib.get("ContentType", "").strip().lower()
                if any(tok in ctype for tok in PROHIBITED_CONTENT_TYPE_TOKENS):
                    raise UnsupportedFormatError(
                        "Macro-enabled or active-content spreadsheets are not supported."
                    )
                if local == "Override":
                    part_name = elem.attrib.get("PartName", "").strip().lstrip("/")
                    if part_name:
                        part_overrides[part_name.lower()] = ctype
                elif local == "Default":
                    ext_val = elem.attrib.get("Extension", "").strip().lower()
                    if ext_val:
                        default_types[ext_val] = ctype

            # 2) Validate EVERY .rels descriptor semantically and reject external/escaping targets
            rels_by_part: dict[str, dict[str, tuple[str, str]]] = {}
            for rel_name, rel_bytes in xml_to_inspect.items():
                if not rel_name.lower().endswith(".rels"):
                    continue
                rel_root = _parse_safe_xml_bytes(
                    rel_bytes, member_name=rel_name, max_bytes=policy.max_xlsx_xml_bytes
                )
                if _xml_local_name(rel_root.tag) != "Relationships":
                    raise UnsafeArchiveError(f"Invalid root element in {rel_name}.")
                parsed_rels: dict[str, tuple[str, str]] = {}
                for elem in rel_root.iter():
                    if _xml_local_name(elem.tag) != "Relationship":
                        continue
                    target_mode = elem.attrib.get("TargetMode", "").strip().lower()
                    if target_mode == "external":
                        raise UnsafeArchiveError(
                            "XLSX package contains prohibited external relationship references."
                        )
                    rel_id = elem.attrib.get("Id", "").strip()
                    rel_type = elem.attrib.get("Type", "").strip()
                    raw_target = elem.attrib.get("Target", "")
                    resolved_target = _resolve_ooxml_rel_target(
                        rels_member_path=rel_name,
                        target=raw_target,
                    )
                    if rel_id:
                        parsed_rels[rel_id] = (rel_type, resolved_target)
                rels_by_part[rel_name] = parsed_rels

            # 3) Resolve workbook via _rels/.rels -> officeDocument target
            root_rels = rels_by_part.get("_rels/.rels")
            if not root_rels:
                raise UnsafeArchiveError("XLSX archive is missing root package relationships.")
            workbook_part: str | None = None
            for rel_type, resolved_target in root_rels.values():
                if rel_type in OFFICE_DOC_REL_TYPES:
                    workbook_part = resolved_target
                    break
            if workbook_part is None or workbook_part not in archive_members:
                raise UnsafeArchiveError(
                    "XLSX root relationships do not point to an existing workbook part."
                )

            wb_ctype = part_overrides.get(workbook_part.lower())
            if wb_ctype not in ALLOWED_WORKBOOK_CONTENT_TYPES:
                raise UnsafeArchiveError(
                    "XLSX workbook part does not declare a supported spreadsheet workbook type."
                )

            wb_bytes = core_xml_candidates.get(workbook_part)
            if wb_bytes is None:
                raise UnsafeArchiveError("XLSX workbook XML descriptor exceeds inspectable size.")
            wb_root = _parse_safe_xml_bytes(
                wb_bytes, member_name=workbook_part, max_bytes=policy.max_xlsx_xml_bytes
            )
            if _xml_local_name(wb_root.tag) != "workbook":
                raise UnsafeArchiveError("Resolved XLSX workbook root element is invalid.")

            # 4) Resolve workbook sheets through workbook .rels -> existing worksheet XML parts
            wb_rels_path = _expected_rels_member_for_part(workbook_part)
            wb_rels = rels_by_part.get(wb_rels_path)
            if not wb_rels:
                raise UnsafeArchiveError("XLSX workbook relationships file is missing.")

            sheet_rel_ids: list[str] = []
            for elem in wb_root.iter():
                if _xml_local_name(elem.tag) == "sheet":
                    rid = next(
                        (elem.attrib[attr] for attr in SHEET_REL_ID_ATTRS if attr in elem.attrib),
                        "",
                    )
                    if rid:
                        sheet_rel_ids.append(rid)

            if not sheet_rel_ids:
                raise UnsafeArchiveError("XLSX workbook defines no worksheet references.")

            has_valid_worksheet = False
            for rid in sheet_rel_ids:
                rel_entry = wb_rels.get(rid)
                if rel_entry is None:
                    raise UnsafeArchiveError(
                        "XLSX workbook references a missing worksheet relationship."
                    )
                rel_type, target_part = rel_entry
                if (
                    rel_type in WORKSHEET_REL_TYPES
                    and target_part in archive_members
                    and target_part.lower().endswith(".xml")
                ):
                    has_valid_worksheet = True
            if not has_valid_worksheet:
                raise UnsafeArchiveError(
                    "XLSX workbook does not reference an existing worksheet XML part."
                )
    except (zipfile.BadZipFile, zlib.error, EOFError, RuntimeError) as exc:
        raise UnsafeArchiveError(
            "XLSX archive is corrupted, truncated, or structurally invalid."
        ) from exc


def validate_source_envelope(
    file_path: Path,
    *,
    source_format: str,
    policy: IngestionPolicy,
    cancel_event: threading.Event | None = None,
) -> None:
    """Validate staged source file envelope strictly for CSV or XLSX."""
    if source_format == "csv":
        validate_csv_envelope(file_path, policy=policy)
        return
    if source_format == "xlsx":
        validate_xlsx_envelope(file_path, policy=policy, cancel_event=cancel_event)
        return
    raise UnsupportedFormatError("Unsupported source file format.")


# Shared internal-package aliases for bounded Part 2.2 OOXML connectors
create_hardened_expat_parser = _create_hardened_expat_parser
parse_safe_xml_bytes = _parse_safe_xml_bytes
resolve_ooxml_rel_target = _resolve_ooxml_rel_target
expected_rels_member_for_part = _expected_rels_member_for_part
xml_local_name = _xml_local_name
