"""Conservative CSV and bounded XLSX OOXML archive envelope validators."""

from __future__ import annotations

import codecs
import struct
import time
import xml.etree.ElementTree as ET
import zipfile
import zlib
from pathlib import Path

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
READ_CHUNK_BYTES = 65_536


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

    total_entries = struct.unpack_from("<H", tail, eocd_offset + 10)[0]
    cd_size = struct.unpack_from("<I", tail, eocd_offset + 12)[0]
    cd_offset = struct.unpack_from("<I", tail, eocd_offset + 16)[0]

    # Note: 0xFFFF / 0xFFFFFFFF indicate Zip64 EOCD; enforce conservative cap on standard EOCD.
    if total_entries != 0xFFFF and total_entries > policy.max_xlsx_entries:
        raise UnsafeArchiveError(
            "XLSX archive entry count exceeds safety limit.",
            context={"max_entries": policy.max_xlsx_entries},
        )
    if cd_size != 0xFFFFFFFF and cd_size > policy.max_xlsx_central_directory_bytes:
        raise UnsafeArchiveError("XLSX central directory size exceeds safety limit.")
    if cd_offset != 0xFFFFFFFF and cd_offset + cd_size > file_size:
        raise UnsafeArchiveError("XLSX central directory offsets exceed file size.")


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


def _check_safe_xml_bytes(raw_bytes: bytes, *, member_name: str, max_bytes: int) -> ET.Element:
    if len(raw_bytes) > max_bytes:
        raise UnsafeArchiveError(f"OOXML XML descriptor {member_name} exceeds maximum size.")
    upper_prefix = raw_bytes[:8192].upper()
    if b"<!DOCTYPE" in upper_prefix or b"<!ENTITY" in upper_prefix:
        raise UnsafeArchiveError(
            "OOXML descriptor contains prohibited DOCTYPE or XML entity declarations."
        )
    try:
        return ET.fromstring(raw_bytes)
    except ET.ParseError as exc:
        raise UnsafeArchiveError(f"Malformed OOXML XML descriptor: {member_name}.") from exc


def validate_xlsx_envelope(file_path: Path, *, policy: IngestionPolicy) -> None:
    """Validate bounded XLSX ZIP archive safety and required OOXML package envelope."""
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
            declared_total = 0
            actual_total = 0
            actual_compressed_total = 0

            xml_to_inspect: dict[str, bytes] = {}
            has_content_types = False
            has_root_rels = False
            has_workbook_xml = False
            has_worksheet_xml = False

            for info in infos:
                if time.monotonic() - started > policy.max_xlsx_validation_seconds:
                    raise UnsafeArchiveError("XLSX archive inspection exceeded time budget.")

                # Detect Unix symlink entries (S_IFLNK = 0o120000)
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

                if name == "[Content_Types].xml":
                    has_content_types = True
                elif name == "_rels/.rels":
                    has_root_rels = True
                elif name == "xl/workbook.xml":
                    has_workbook_xml = True
                elif name.startswith("xl/worksheets/") and lower_norm.endswith(".xml"):
                    has_worksheet_xml = True

                should_buffer_xml = name == "[Content_Types].xml" or lower_norm.endswith(".rels")
                xml_chunks: list[bytes] = []
                member_actual = 0

                with zf.open(info, "r") as member_stream:
                    while True:
                        if time.monotonic() - started > policy.max_xlsx_validation_seconds:
                            raise UnsafeArchiveError(
                                "XLSX archive inspection exceeded time budget."
                            )
                        chunk = member_stream.read(READ_CHUNK_BYTES)
                        if not chunk:
                            break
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
                            member_actual >= policy.min_ratio_check_bytes
                            and info.compress_size > 0
                            and (member_actual / info.compress_size)
                            > policy.max_xlsx_compression_ratio
                        ):
                            raise UnsafeArchiveError(
                                "XLSX member exceeds safe compression-ratio threshold."
                            )
                        if should_buffer_xml:
                            if member_actual > policy.max_xlsx_xml_bytes:
                                raise UnsafeArchiveError(
                                    "OOXML XML descriptor exceeds maximum inspectable size."
                                )
                            xml_chunks.append(chunk)

                actual_compressed_total += info.compress_size
                if (
                    actual_total >= policy.min_ratio_check_bytes
                    and (actual_total / max(actual_compressed_total, 1))
                    > policy.max_xlsx_compression_ratio
                ):
                    raise UnsafeArchiveError(
                        "XLSX archive exceeds safe cumulative expansion ratio."
                    )

                if should_buffer_xml:
                    xml_to_inspect[name] = b"".join(xml_chunks)

            if not (has_content_types and has_root_rels and has_workbook_xml and has_worksheet_xml):
                raise UnsafeArchiveError(
                    "Uploaded archive is not a valid XLSX workbook package "
                    "(missing required OOXML components)."
                )

            # Inspect [Content_Types].xml and all *.rels XML parts safely without DTD/entities
            ct_bytes = xml_to_inspect.get("[Content_Types].xml")
            if ct_bytes is None:
                raise UnsafeArchiveError("XLSX package is missing [Content_Types].xml.")
            ct_root = _check_safe_xml_bytes(
                ct_bytes, member_name="[Content_Types].xml", max_bytes=policy.max_xlsx_xml_bytes
            )
            for elem in ct_root.iter():
                ctype = elem.attrib.get("ContentType", "").lower()
                if "macroenabled" in ctype or "vbaproject" in ctype:
                    raise UnsupportedFormatError(
                        "Macro-enabled spreadsheets (.xlsm/vbaProject) are not permitted."
                    )

            for rel_name, rel_bytes in xml_to_inspect.items():
                if not rel_name.lower().endswith(".rels"):
                    continue
                rel_root = _check_safe_xml_bytes(
                    rel_bytes, member_name=rel_name, max_bytes=policy.max_xlsx_xml_bytes
                )
                for elem in rel_root.iter():
                    target_mode = elem.attrib.get("TargetMode", "")
                    if target_mode.lower() == "external":
                        raise UnsafeArchiveError(
                            "XLSX package contains prohibited external relationship references."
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
) -> None:
    """Validate staged source file envelope strictly for CSV or XLSX."""
    if source_format == "csv":
        validate_csv_envelope(file_path, policy=policy)
        return
    if source_format == "xlsx":
        validate_xlsx_envelope(file_path, policy=policy)
        return
    raise UnsupportedFormatError("Unsupported source file format.")
