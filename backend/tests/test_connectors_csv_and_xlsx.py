"""Preservation-first CSV and XLSX connector parsing, schema, and Parquet tests."""

from __future__ import annotations

import zipfile
from pathlib import Path

import polars as pl
import pytest

from lighthouse_engine.config import ConnectorResourcePolicy, IngestionPolicy
from lighthouse_engine.domain.connectors import (
    CANONICAL_REPRESENTATION_VERSION,
    CONNECTOR_VERSION,
    CanonicalSchema,
    ConnectorConfig,
    SchemaColumn,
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
from lighthouse_engine.infrastructure.connectors import (
    detect_csv_delimiter,
    discover_xlsx_workbook,
    extract_csv_to_parquet,
    extract_xlsx_to_parquet,
    verify_parquet_roundtrip,
)


def _build_custom_xlsx(
    dest: Path,
    *,
    entries: dict[str, bytes],
) -> Path:
    """Create a deterministic pure-stdlib OOXML ZIP package for synthetic tests."""
    with zipfile.ZipFile(dest, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, data in entries.items():
            zf.writestr(name, data)
    return dest


def _minimal_ooxml_entries(
    *,
    sheet_xml: bytes,
    workbook_path: str = "xl/workbook.xml",
    sheet_path: str = "xl/worksheets/sheet1.xml",
    shared_strings_xml: bytes | None = None,
    shared_strings_path: str = "xl/sharedStrings.xml",
    styles_xml: bytes | None = None,
    styles_path: str = "xl/styles.xml",
    date1904: bool = False,
    sheets_spec: list[tuple[str, str, str, str, str]] | None = None,
    extra_entries: dict[str, bytes] | None = None,
) -> dict[str, bytes]:
    """Assemble compliant OOXML package entries supporting non-default paths and multi-sheets."""
    wb_rel_target = workbook_path
    wb_dir = workbook_path.rsplit("/", 1)[0] if "/" in workbook_path else ""
    wb_rels_path = (
        f"{wb_dir}/_rels/{workbook_path.rsplit('/', 1)[-1]}.rels"
        if wb_dir
        else f"_rels/{workbook_path}.rels"
    )

    if sheets_spec is None:
        # (name, state, rid, rel_type, target_relative_to_workbook_or_abs)
        sheets_spec = [
            (
                "Data",
                "visible",
                "rId1",
                "http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet",
                f"/{sheet_path}",
            )
        ]

    sheet_tags = "\n".join(
        f'<sheet name="{name}" sheetId="{idx + 1}" state="{state}" r:id="{rid}"/>'
        for idx, (name, state, rid, _, _) in enumerate(sheets_spec)
    )
    wb_pr = '<workbookPr date1904="1"/>' if date1904 else "<workbookPr/>"
    workbook_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        f"{wb_pr}<sheets>{sheet_tags}</sheets></workbook>"
    ).encode()

    wb_rels_items = [
        f'<Relationship Id="{rid}" Type="{rel_type}" Target="{target}"/>'
        for _, _, rid, rel_type, target in sheets_spec
    ]
    ct_overrides = [
        f'<Override PartName="/{workbook_path}" '
        'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
    ]
    for _, _, _, rel_type, target in sheets_spec:
        part_name = target if target.startswith("/") else f"/{wb_dir}/{target}"
        if rel_type.endswith("/chartsheet"):
            ct = "application/vnd.openxmlformats-officedocument.spreadsheetml.chartsheet+xml"
        else:
            ct = "application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"
        ct_overrides.append(f'<Override PartName="{part_name}" ContentType="{ct}"/>')

    entries: dict[str, bytes] = {
        "_rels/.rels": (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" '
            'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/'
            'officeDocument" '
            f'Target="{wb_rel_target}"/>'
            "</Relationships>"
        ).encode(),
        workbook_path: workbook_xml,
        sheet_path: sheet_xml,
    }

    next_rid = len(sheets_spec) + 1
    if shared_strings_xml is not None:
        entries[shared_strings_path] = shared_strings_xml
        wb_rels_items.append(
            f'<Relationship Id="rId{next_rid}" '
            'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/'
            'sharedStrings" '
            f'Target="/{shared_strings_path}"/>'
        )
        ct_overrides.append(
            f'<Override PartName="/{shared_strings_path}" '
            "ContentType="
            '"application/vnd.openxmlformats-officedocument.spreadsheetml.sharedStrings+xml"/>'
        )
        next_rid += 1

    if styles_xml is not None:
        entries[styles_path] = styles_xml
        wb_rels_items.append(
            f'<Relationship Id="rId{next_rid}" '
            'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" '
            f'Target="/{styles_path}"/>'
        )
        ct_overrides.append(
            f'<Override PartName="/{styles_path}" '
            'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
        )

    entries[wb_rels_path] = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        + "".join(wb_rels_items)
        + "</Relationships>"
    ).encode("utf-8")

    entries["[Content_Types].xml"] = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" '
        'ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        + "".join(ct_overrides)
        + "</Types>"
    ).encode("utf-8")

    if extra_entries:
        entries.update(extra_entries)
    return entries


def test_connector_config_schema_a1_and_fingerprints() -> None:
    """Verify A1 helpers, config bounds, header validation, and fingerprints."""
    assert column_index_to_letters(1) == "A"
    assert column_index_to_letters(27) == "AA"
    assert parse_a1_cell_ref("AC12") == (12, 29)
    assert parse_a1_range("b2:d5") == (2, 2, 5, 4)

    with pytest.raises(InvalidInputError):
        parse_a1_cell_ref("A0")
    with pytest.raises(InvalidInputError):
        parse_a1_range("D5:B2")

    cfg_a = ConnectorConfig(
        source_format="xlsx",
        xlsx_sheet_name="Sales",
        xlsx_table_range="b2:d8",
        header_row_index=2,
    )
    cfg_b = ConnectorConfig(
        source_format="xlsx",
        xlsx_sheet_name="Sales",
        xlsx_table_range="B2:D8",
        header_row_index=2,
    )
    assert cfg_a.xlsx_table_range == "B2:D8"
    assert cfg_a.config_fingerprint() == cfg_b.config_fingerprint()
    assert cfg_a.connector_version == CONNECTOR_VERSION
    assert cfg_a.canonical_version == CANONICAL_REPRESENTATION_VERSION

    with pytest.raises(InvalidInputError):
        ConnectorConfig(source_format="csv", xlsx_sheet_name="Sheet1")
    with pytest.raises(InvalidInputError):
        ConnectorConfig(source_format="csv", csv_delimiter_mode="explicit", csv_delimiter=None)
    with pytest.raises(InvalidInputError):
        ConnectorConfig(source_format="csv", has_header=False, header_row_index=2)
    with pytest.raises(InvalidInputError):
        ConnectorConfig(
            source_format="xlsx",
            xlsx_table_range="C5:F10",
            has_header=True,
            header_row_index=2,
        )

    assert validate_header_names(
        [" id ", "amount"], max_columns=10, max_header_bytes=64, row_index=1
    ) == [" id ", "amount"]
    for bad_headers in (
        [""],
        ["   "],
        ["dup", "dup"],
        ["__lh_internal"],
    ):
        with pytest.raises(InvalidInputError):
            validate_header_names(bad_headers, max_columns=10, max_header_bytes=64, row_index=1)

    schema = CanonicalSchema(
        columns=(
            SchemaColumn(name="id", position=0, source_column_ref="1"),
            SchemaColumn(name="amount", position=1, source_column_ref="2"),
        ),
        source_format="csv",
        connector_version=CONNECTOR_VERSION,
        canonical_version=CANONICAL_REPRESENTATION_VERSION,
        has_header=True,
        header_row_index=1,
        resolved_delimiter=",",
    )
    assert schema.schema_fingerprint() == schema.schema_fingerprint()


def test_csv_connector_parsing_preservation_and_edge_cases(tmp_path: Path) -> None:
    """Verify strict RFC-4180 CSV extraction, BOM, preservation, diagnostics, and limits."""
    policy = ConnectorResourcePolicy(batch_rows=2)

    # 1. Ambiguous delimiter raises ConnectorSelectionRequiredError
    ambig_csv = tmp_path / "ambig.csv"
    ambig_csv.write_bytes(b"a,b;c\n1,2;3\n4,5;6\n")
    with pytest.raises(ConnectorSelectionRequiredError):
        detect_csv_delimiter(ambig_csv, policy=policy)

    # 2. BOM + CRLF + quoted multiline + preservation of 00123 / 12.3400 / NA / NULL / ""
    csv_path = tmp_path / "pres.csv"
    csv_bytes = (
        "\ufeff"
        " note row ignored \n"
        "id;amount;code;note;blank_check\r\n"
        '00123;12.3400;NA;"line1\r\n""quoted""";\r\n'
        "00456;99999999999999999999;NULL;  padded  ;ok\r\n"
        ";;;;\r\n"
    ).encode("utf-8")
    csv_path.write_bytes(csv_bytes)

    staging = tmp_path / "stage1"
    staging.mkdir()
    out_parquet = tmp_path / "out1.parquet"
    res = extract_csv_to_parquet(
        csv_path,
        config=ConnectorConfig(
            source_format="csv",
            csv_delimiter_mode="explicit",
            csv_delimiter=";",
            header_row_index=2,
            blank_row_policy="preserve",
        ),
        policy=policy,
        staging_dir=staging,
        target_parquet_path=out_parquet,
    )
    assert res.row_count == 3
    assert res.column_count == 5
    assert res.provenance["source_row_ranges"] == [[3, 3]]
    assert any(d["code"] == "PRE_HEADER_RECORD_SKIPPED" for d in res.diagnostics["items"])

    verify_parquet_roundtrip(
        out_parquet,
        expected_columns=["id", "amount", "code", "note", "blank_check"],
        expected_row_count=3,
    )
    df = pl.read_parquet(out_parquet)
    assert all(dtype == pl.String for dtype in df.dtypes)
    assert df.row(0) == ("00123", "12.3400", "NA", 'line1\r\n"quoted"', "")
    assert df.row(1) == ("00456", "99999999999999999999", "NULL", "  padded  ", "ok")
    assert df.row(2) == ("", "", "", "", "")

    # 3. blank_row_policy='reject' rejects empty row
    with pytest.raises(ConnectorValidationError) as exc_blank:
        extract_csv_to_parquet(
            csv_path,
            config=ConnectorConfig(
                source_format="csv",
                csv_delimiter_mode="explicit",
                csv_delimiter=";",
                header_row_index=2,
                blank_row_policy="reject",
            ),
            policy=policy,
            staging_dir=staging,
            target_parquet_path=tmp_path / "out_reject.parquet",
        )
    assert exc_blank.value.context.get("diagnostic_code") == "EMPTY_RECORD"

    # 4. Headerless CSV assigns deterministic column_1..column_n
    no_hdr = tmp_path / "no_hdr.csv"
    no_hdr.write_bytes(b"001,alpha\n002,beta\n")
    res_nh = extract_csv_to_parquet(
        no_hdr,
        config=ConnectorConfig(source_format="csv", has_header=False),
        policy=policy,
        staging_dir=staging,
        target_parquet_path=tmp_path / "out_nh.parquet",
    )
    assert [c.name for c in res_nh.schema.columns] == ["column_1", "column_2"]
    df_nh = pl.read_parquet(tmp_path / "out_nh.parquet")
    assert df_nh.rows() == [("001", "alpha"), ("002", "beta")]

    # 5. Single-column auto-detection
    single_col = tmp_path / "single.csv"
    single_col.write_bytes(b"id\n001\n002\n")
    assert detect_csv_delimiter(single_col, policy=policy) == ","

    # 6. Malformed quoting / ragged rows / header collisions rejected cleanly
    for bad_name, content in (
        ("ragged_short.csv", b"a,b,c\n1,2\n"),
        ("ragged_long.csv", b"a,b\n1,2,3\n"),
        ("mid_quote.csv", b'a,b\nx"y"z,2\n'),
        ("trailing_quote.csv", b'a,b\n"abc"tail,2\n'),
        ("unclosed_quote.csv", b'a,b\n"abc,2\n'),
        ("dup_hdr.csv", b"a,a\n1,2\n"),
        ("reserved_hdr.csv", b"a,__lh_row\n1,2\n"),
        ("header_only.csv", b"a,b\n"),
    ):
        bad_file = tmp_path / bad_name
        bad_file.write_bytes(content)
        with pytest.raises((ConnectorValidationError, InvalidInputError)):
            extract_csv_to_parquet(
                bad_file,
                config=ConnectorConfig(
                    source_format="csv",
                    csv_delimiter_mode="explicit",
                    csv_delimiter=",",
                ),
                policy=policy,
                staging_dir=staging,
                target_parquet_path=tmp_path / f"{bad_name}.parquet",
            )

    # 7. Bounded row limit enforced strictly
    many_rows = tmp_path / "many.csv"
    many_rows.write_bytes(b"id\n1\n2\n3\n4\n")
    with pytest.raises(ConnectorValidationError):
        extract_csv_to_parquet(
            many_rows,
            config=ConnectorConfig(
                source_format="csv",
                csv_delimiter_mode="explicit",
                csv_delimiter=",",
            ),
            policy=ConnectorResourcePolicy(max_rows=3),
            staging_dir=staging,
            target_parquet_path=tmp_path / "many.parquet",
        )


def test_xlsx_connector_discovery_and_preservation_first_extraction(tmp_path: Path) -> None:
    """Verify OOXML discovery, Expat extraction, formula/error/merge guards, and preservation."""
    ing_policy = IngestionPolicy()
    conn_policy = ConnectorResourcePolicy(batch_rows=2)

    # Multi-sheet + hidden + veryHidden + empty + chartsheet + non-default part paths
    shared_strings = (
        b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        b'<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        b'count="5" uniqueCount="5">'
        b'<si><t xml:space="preserve">  padded  </t></si>'
        b"<si><t>00123</t></si>"
        b'<si><r><t>Hello </t></r><r><t>World</t></r><rPh sb="0" eb="5"><t>PH</t></rPh></si>'
        b"<si><t>#N/A</t></si>"
        b"<si><t></t></si>"
        b"</sst>"
    )

    # Style 1 has zero-padding format "00000"
    styles = (
        b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        b'<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        b'<numFmts count="1"><numFmt numFmtId="164" formatCode="00000"/></numFmts>'
        b'<cellXfs count="2">'
        b'<xf numFmtId="0" fontId="0" fillId="0" borderId="0"/>'
        b'<xf numFmtId="164" fontId="0" fillId="0" borderId="0" applyNumberFormat="1"/>'
        b"</cellXfs>"
        b"</styleSheet>"
    )

    # Sheet uses inflated dimension, sparse columns B..H, raw <v>, booleans, explicit "", NULL gap
    main_sheet = (
        b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        b'<dimension ref="A1:Z99999"/>'
        b"<sheetData>"
        b'<row r="2">'
        b'<c r="B2" t="inlineStr"><is><t>code</t></is></c>'
        b'<c r="C2" t="inlineStr"><is><t>amount</t></is></c>'
        b'<c r="D2" t="inlineStr"><is><t>flag</t></is></c>'
        b'<c r="E2" t="inlineStr"><is><t>padded</t></is></c>'
        b'<c r="F2" t="inlineStr"><is><t>rich</t></is></c>'
        b'<c r="G2" t="inlineStr"><is><t>empty_vs_null</t></is></c>'
        b'<c r="H2" t="inlineStr"><is><t>zero_fmt</t></is></c>'
        b"</row>"
        b'<row r="3">'
        b'<c r="B3" t="s"><v>1</v></c>'
        b'<c r="C3"><v>123.4500</v></c>'
        b'<c r="D3" t="b"><v>1</v></c>'
        b'<c r="E3" t="s"><v>0</v></c>'
        b'<c r="F3" t="s"><v>2</v></c>'
        b'<c r="G3" t="s"><v>4</v></c>'
        b'<c r="H3" s="1"><v>42</v></c>'
        b"</row>"
        b'<row r="4">'
        b'<c r="B4" t="s"><v>3</v></c>'
        b'<c r="C4"><v>1.23e+10</v></c>'
        b'<c r="D4" t="b"><v>0</v></c>'
        b'<c r="E4"><v>60</v></c>'
        b'<c r="F4" t="str"><v>formula_str</v></c>'
        b'<c r="H4"><f>10+20</f><v>30</v></c>'
        b"</row>"
        b"</sheetData>"
        b"</worksheet>"
    )

    empty_sheet = (
        b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        b"<sheetData/></worksheet>"
    )

    hidden_sheet = (
        b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        b'<sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>x</t></is></c></row>'
        b'<row r="2"><c r="A2"><v>1</v></c></row></sheetData></worksheet>'
    )

    sheets_spec = [
        (
            "Orders",
            "visible",
            "rId1",
            "http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet",
            "/xl/sheets/custom_orders.xml",
        ),
        (
            "EmptyTab",
            "visible",
            "rId2",
            "http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet",
            "/xl/sheets/empty.xml",
        ),
        (
            "SecretTab",
            "veryHidden",
            "rId3",
            "http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet",
            "/xl/sheets/hidden.xml",
        ),
        (
            "Chart1",
            "visible",
            "rId4",
            "http://schemas.openxmlformats.org/officeDocument/2006/relationships/chartsheet",
            "/xl/chartsheets/chart1.xml",
        ),
    ]
    entries = _minimal_ooxml_entries(
        sheet_xml=main_sheet,
        workbook_path="xl/customBook.xml",
        sheet_path="xl/sheets/custom_orders.xml",
        shared_strings_xml=shared_strings,
        shared_strings_path="xl/customStrings.xml",
        styles_xml=styles,
        styles_path="xl/customStyles.xml",
        date1904=True,
        sheets_spec=sheets_spec,
        extra_entries={
            "xl/sheets/empty.xml": empty_sheet,
            "xl/sheets/hidden.xml": hidden_sheet,
            "xl/chartsheets/chart1.xml": (
                b'<?xml version="1.0" encoding="UTF-8"?><chartsheet '
                b'xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"/>'
            ),
        },
    )
    wb_path = _build_custom_xlsx(tmp_path / "complex.xlsx", entries=entries)

    discovery = discover_xlsx_workbook(
        wb_path, ingestion_policy=ing_policy, connector_policy=conn_policy
    )
    assert discovery.date_system == "1904"
    # Only 1 visible non-empty supported worksheet ('Orders'), so auto-selected cleanly
    assert discovery.selection_required is False
    assert discovery.selected_sheet_name == "Orders"
    assert [w.name for w in discovery.worksheets] == ["Orders", "EmptyTab", "SecretTab", "Chart1"]
    assert discovery.worksheets[3].is_supported_sheet is False
    assert discovery.worksheets[2].state == "veryHidden"
    assert any(d.code == "UNSUPPORTED_WORKSHEET_TYPE_PRESENT" for d in discovery.diagnostics)
    assert any(d.code == "HIDDEN_WORKSHEETS_PRESENT" for d in discovery.diagnostics)

    staging = tmp_path / "xlsx_stage"
    staging.mkdir()

    # reject_formulas rejects H4 formula
    with pytest.raises(ConnectorValidationError) as exc_formula:
        extract_xlsx_to_parquet(
            wb_path,
            config=ConnectorConfig(
                source_format="xlsx",
                xlsx_sheet_name="Orders",
                header_row_index=2,
                xlsx_formula_policy="reject_formulas",
            ),
            ingestion_policy=ing_policy,
            connector_policy=conn_policy,
            staging_dir=staging,
            target_parquet_path=tmp_path / "fail_formula.parquet",
        )
    assert exc_formula.value.context.get("diagnostic_code") == "FORMULA_POLICY_VIOLATION"

    # cached_value extracts faithfully preserving precision, whitespace, "" vs None, warnings
    out_xlsx = tmp_path / "orders.parquet"
    res = extract_xlsx_to_parquet(
        wb_path,
        config=ConnectorConfig(
            source_format="xlsx",
            xlsx_sheet_name="Orders",
            header_row_index=2,
            xlsx_formula_policy="cached_value",
        ),
        ingestion_policy=ing_policy,
        connector_policy=conn_policy,
        staging_dir=staging,
        target_parquet_path=out_xlsx,
    )
    assert res.row_count == 2
    assert res.column_count == 7
    assert res.schema.date_system == "1904"
    assert res.provenance["cached_formula_cell_count"] == 1
    col_prov = res.provenance["column_provenance"]
    assert isinstance(col_prov, list) and col_prov[-1]["number_formats"] == {
        "00000": 1,
        "numFmtId:0": 1,
    }
    assert col_prov[2]["cell_types"] == {"b": 2}
    diag_codes = {d["code"] for d in res.diagnostics["items"]}
    assert {
        "NUMERIC_ZERO_PADDING_FORMAT_DETECTED",
        "CACHED_FORMULA_VALUE_USED",
    }.issubset(diag_codes)

    df = pl.read_parquet(out_xlsx)
    assert all(dt_item == pl.String for dt_item in df.dtypes)
    assert df.row(0) == ("00123", "123.4500", "true", "  padded  ", "Hello World", "", "42")
    assert df.row(1) == ("#N/A", "1.23e+10", "false", "60", "formula_str", None, "30")

    # 1900 date system emits EXCEL_1900_LEAP_BUG_SERIAL_60 when date-formatted serial 60 present
    wb_1900 = _build_custom_xlsx(
        tmp_path / "leap.xlsx",
        entries=_minimal_ooxml_entries(
            styles_xml=(
                b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
                b'<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                b'<cellXfs count="2">'
                b'<xf numFmtId="0" fontId="0" fillId="0" borderId="0"/>'
                b'<xf numFmtId="14" fontId="0" fillId="0" borderId="0" applyNumberFormat="1"/>'
                b"</cellXfs></styleSheet>"
            ),
            sheet_xml=(
                b'<?xml version="1.0" encoding="UTF-8"?>'
                b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                b'<sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>d</t></is></c></row>'
                b'<row r="2"><c r="A2" s="1"><v>60</v></c></row></sheetData></worksheet>'
            ),
            date1904=False,
        ),
    )
    res_1900 = extract_xlsx_to_parquet(
        wb_1900,
        config=ConnectorConfig(source_format="xlsx", xlsx_sheet_name="Data"),
        ingestion_policy=ing_policy,
        connector_policy=conn_policy,
        staging_dir=staging,
        target_parquet_path=tmp_path / "leap.parquet",
    )
    assert any(d["code"] == "EXCEL_1900_LEAP_BUG_SERIAL_60" for d in res_1900.diagnostics["items"])

    # Error cell t="e", uncached formula, merged cells, duplicate coordinate, bad shared string idx
    bad_cases: list[tuple[str, bytes, bytes | None, str, str]] = [
        (
            "err_cell.xlsx",
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            b'<sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>x</t></is></c></row>'
            b'<row r="2"><c r="A2" t="e"><v>#DIV/0!</v></c></row></sheetData></worksheet>',
            None,
            "reject_formulas",
            "EXCEL_ERROR_CELL",
        ),
        (
            "uncached_formula.xlsx",
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            b'<sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>x</t></is></c></row>'
            b'<row r="2"><c r="A2"><f>1+1</f></c></row></sheetData></worksheet>',
            None,
            "cached_value",
            "MISSING_FORMULA_CACHED_RESULT",
        ),
        (
            "merged_cells.xlsx",
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            b'<sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>a</t></is></c>'
            b'<c r="B1" t="inlineStr"><is><t>b</t></is></c></row>'
            b'<row r="2"><c r="A2"><v>1</v></c></row></sheetData>'
            b'<mergeCells count="1"><mergeCell ref="A2:B2"/></mergeCells></worksheet>',
            None,
            "reject_formulas",
            "UNSUPPORTED_MERGED_LAYOUT",
        ),
        (
            "dup_coord.xlsx",
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            b'<sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>a</t></is></c></row>'
            b'<row r="2"><c r="A2"><v>1</v></c><c r="A2"><v>2</v></c></row></sheetData>'
            b"</worksheet>",
            None,
            "reject_formulas",
            "DUPLICATE_COORDINATE",
        ),
        (
            "bad_sst.xlsx",
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            b'<sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>a</t></is></c></row>'
            b'<row r="2"><c r="A2" t="s"><v>9</v></c></row></sheetData></worksheet>',
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            b"<si><t>only_zero</t></si></sst>",
            "reject_formulas",
            "INVALID_SHARED_STRING",
        ),
    ]
    for fname, s_xml, sst_xml, f_policy, expected_diag in bad_cases:
        fx = _build_custom_xlsx(
            tmp_path / fname,
            entries=_minimal_ooxml_entries(sheet_xml=s_xml, shared_strings_xml=sst_xml),
        )
        with pytest.raises(ConnectorValidationError) as exc_bad:
            extract_xlsx_to_parquet(
                fx,
                config=ConnectorConfig(
                    source_format="xlsx",
                    xlsx_sheet_name="Data",
                    xlsx_formula_policy=f_policy,  # type: ignore[arg-type]
                ),
                ingestion_policy=ing_policy,
                connector_policy=conn_policy,
                staging_dir=staging,
                target_parquet_path=tmp_path / f"{fname}.parquet",
            )
        assert exc_bad.value.context.get("diagnostic_code") == expected_diag
