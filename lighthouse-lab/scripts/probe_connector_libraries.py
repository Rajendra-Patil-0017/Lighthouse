"""Reproducible Part 2.2 connector capability probe for Polars CSV and fastexcel XLSX."""

from __future__ import annotations

import csv
import io
import json
import tempfile
import zipfile
from pathlib import Path

import fastexcel
import polars as pl


def probe_csv_capabilities(root: Path) -> dict[str, object]:
    """Compare Polars read_csv against stdlib csv.reader on strict preservation edge cases."""
    dup_hdr = root / "dup.csv"
    dup_hdr.write_bytes(b"id,amt,amt\n001,10,20\n")
    pl_dup = pl.read_csv(dup_hdr, infer_schema=False)

    ragged = root / "ragged.csv"
    ragged.write_bytes(b"a,b,c\n1,2\n")
    pl_ragged = pl.read_csv(ragged, infer_schema=False, truncate_ragged_lines=True)

    mid_quote = root / "mid_quote.csv"
    mid_quote.write_bytes(b'a,b\nx"y"z,2\n')
    pl_mid = pl.read_csv(mid_quote, infer_schema=False)
    py_mid = list(csv.reader(io.StringIO(mid_quote.read_text(encoding="utf-8")), strict=True))

    return {
        "polars_version": pl.__version__,
        "polars_dup_headers": pl_dup.columns,
        "polars_truncated_ragged": pl_ragged.rows(),
        "polars_unquoted_midquote": pl_mid.rows(),
        "stdlib_strict_midquote": py_mid,
    }


def probe_fastexcel_preservation(root: Path) -> dict[str, object]:
    """Verify fastexcel preservation gaps across trailing decimals, whitespace, errors, formulas."""
    wb = root / "probe.xlsx"
    with zipfile.ZipFile(wb, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "_rels/.rels",
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            b'<Relationship Id="rId1" '
            b'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/'
            b'officeDocument" Target="xl/workbook.xml"/></Relationships>',
        )
        zf.writestr(
            "xl/workbook.xml",
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
            b'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
            b'<workbookPr date1904="1"/>'
            b'<sheets><sheet name="S1" sheetId="1" state="visible" r:id="rId1"/></sheets>'
            b"</workbook>",
        )
        zf.writestr(
            "xl/_rels/workbook.xml.rels",
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            b'<Relationship Id="rId1" '
            b'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/'
            b'worksheet" Target="worksheets/sheet1.xml"/></Relationships>',
        )
        zf.writestr(
            "[Content_Types].xml",
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            b'<Default Extension="rels" '
            b'ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            b'<Default Extension="xml" ContentType="application/xml"/>'
            b'<Override PartName="/xl/workbook.xml" ContentType='
            b'"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
            b'<Override PartName="/xl/worksheets/sheet1.xml" ContentType='
            b'"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            b"</Types>",
        )
        zf.writestr(
            "xl/worksheets/sheet1.xml",
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            b"<sheetData>"
            b'<row r="1">'
            b'<c r="A1" t="inlineStr"><is><t>dec</t></is></c>'
            b'<c r="B1" t="inlineStr"><is><t>sci</t></is></c>'
            b'<c r="C1" t="inlineStr"><is><t>err</t></is></c>'
            b'<c r="D1" t="inlineStr"><is><t>cached_f</t></is></c>'
            b'<c r="E1" t="inlineStr"><is><t>uncached_f</t></is></c>'
            b'<c r="F1" t="inlineStr"><is><t>pad</t></is></c>'
            b"</row>"
            b'<row r="2">'
            b'<c r="A2"><v>123.4500</v></c>'
            b'<c r="B2"><v>1.23e+10</v></c>'
            b'<c r="C2" t="e"><v>#DIV/0!</v></c>'
            b'<c r="D2"><f>1+1</f><v>2</v></c>'
            b'<c r="E2"><f>2+2</f></c>'
            b'<c r="F2" t="inlineStr"><is><t xml:space="preserve">  padded  </t></is></c>'
            b"</row>"
            b"</sheetData></worksheet>",
        )

    excel = fastexcel.read_excel(wb)
    df = excel.load_sheet(0, dtypes="string").to_polars()
    return {
        "fastexcel_version": fastexcel.__version__,
        "extracted_row": df.row(0),
    }


def main() -> None:
    """Run capability probe in a disposable temp dir and print JSON findings."""
    with tempfile.TemporaryDirectory(prefix="lh_cap_probe_") as tmp:
        root = Path(tmp)
        print(
            json.dumps(
                {
                    "csv": probe_csv_capabilities(root),
                    "xlsx": probe_fastexcel_preservation(root),
                },
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
