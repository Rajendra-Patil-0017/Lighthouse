"""Deterministic synthetic fixture generator for Part 0.3 ingestion experiments."""

from __future__ import annotations

import csv
import datetime as dt
import random
from pathlib import Path

import xlsxwriter

SEED = 20260105

CLEAN_ROWS: list[dict[str, str]] = [
    {
        "donation_id": "000001",
        "donor_id": "D001",
        "donor_name": "Asha Nair",
        "donation_date": "2026-01-05",
        "amount": "5000.00",
        "currency": "INR",
        "payment_method": "UPI",
        "region": "South",
        "notes": "Monthly pledge",
    },
    {
        "donation_id": "000002",
        "donor_id": "D002",
        "donor_name": "Bikram Sen",
        "donation_date": "2026-01-06",
        "amount": "2500.50",
        "currency": "INR",
        "payment_method": "BankTransfer",
        "region": "East",
        "notes": "",
    },
    {
        "donation_id": "000003",
        "donor_id": "D003",
        "donor_name": "Chitra Rao",
        "donation_date": "2026-01-07",
        "amount": "0.10",
        "currency": "INR",
        "payment_method": "Card",
        "region": "West",
        "notes": "Micro donation",
    },
    {
        "donation_id": "000004",
        "donor_id": "D004",
        "donor_name": "Devendra Joshi",
        "donation_date": "2026-01-08",
        "amount": "499.50",
        "currency": "INR",
        "payment_method": "UPI",
        "region": "North",
        "notes": "Quarter 1",
    },
    {
        "donation_id": "000005",
        "donor_id": "D005",
        "donor_name": "Elena D'Souza",
        "donation_date": "2026-01-09",
        "amount": "100.25",
        "currency": "INR",
        "payment_method": "Cash",
        "region": "Central",
        "notes": "",
    },
]

SCHEMA_COLUMNS = list(CLEAN_ROWS[0].keys())

FINANCIAL_TEST_VALUES = [
    "0.10",
    "0.20",
    "0.30",
    "100.25",
    "2500.50",
    "499.50",
    "9999999.99",
    "-100.25",
    "0.00",
    "12.345",
]

INVALID_FINANCIAL_VALUES = [
    "invalid",
    "NaN",
    "Infinity",
    "1,000.50",
    "₹500",
]


def write_clean_csv(path: Path) -> None:
    """Write the 5-row deterministic clean NGO donations CSV."""
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=SCHEMA_COLUMNS)
        writer.writeheader()
        writer.writerows(CLEAN_ROWS)


def write_csv_edge_fixtures(base_dir: Path) -> dict[str, Path]:
    """Generate targeted CSV edge-case fixtures and return their paths."""
    paths: dict[str, Path] = {}

    def _w(name: str, data: bytes | str, encoding: str = "utf-8") -> Path:
        target = base_dir / name
        if isinstance(data, bytes):
            target.write_bytes(data)
        else:
            target.write_bytes(data.encode(encoding))
        paths[name] = target
        return target

    _w(
        "leading_zero_min.csv",
        "donation_id,amount\n000001,500.00\n000002,1000.00\n",
    )
    _w(
        "utf8_unicode.csv",
        "donation_id,donor_name,amount,notes\n"
        "000001,Meera Krishnan — मीरा,500.00,Café & Relief 🌿\n"
        "000002,José Álvarez,250.50,Educación\n",
    )
    _w(
        "utf8_bom.csv",
        b"\xef\xbb\xbfdonation_id,donor_name,amount\n000001,Asha Nair,500.00\n",
    )
    _w(
        "quoted_and_newlines.csv",
        "donation_id,donor_name,notes,amount\n"
        '000001,"Rao, Chitra","Line 1\nLine 2",100.25\n'
        '000002,"Sen, Bikram","Normal, note",200.50\n',
    )
    _w("empty_file.csv", b"")
    _w("header_only.csv", "donation_id,donor_id,amount\n")
    _w("missing_header_name.csv", "donation_id,,amount\n000001,D001,100.00\n")
    _w("duplicate_headers.csv", "donation_id,amount,amount\n000001,100.00,200.00\n")
    _w(
        "inconsistent_row_lengths.csv",
        "donation_id,donor_id,amount\n000001,D001,100.00\n000002,D002\n000003,D003,300.00,EXTRA\n",
    )
    _w(
        "malformed_quotes.csv",
        'donation_id,donor_name,amount\n000001,"Unclosed quote,100.00\n000002,Valid,200.00\n',
    )
    _w(
        "invalid_encoding.csv",
        b"donation_id,donor_name,amount\n000001,\xff\xfeInvalidBytes,100.00\n",
    )
    _w(
        "mixed_types.csv",
        "donation_id,amount,donation_date\n"
        "000001,100.00,2026-01-05\n"
        "000002,not-a-number,2026-13-45\n"
        "000003,  250.50 ,2026-01-07\n",
    )
    _w(
        "missing_vs_empty.csv",
        'donation_id,notes,amount\n000001,"",100.00\n000002,,200.00\n000003,  ,300.00\n',
    )
    _w(
        "extra_delimiters.csv",
        "donation_id,donor_id,amount\n000001,D001,100.00,\n",
    )
    _w(
        "semicolon_delimited.csv",
        "donation_id;donor_id;amount\n000001;D001;100.00\n000002;D002;200.50\n",
    )
    _w(
        "dirty_duplicates_and_drift.csv",
        "donation_id,donor_id,donor_name,donation_date,amount,extra_col\n"
        "000001,D001,Asha Nair,2026-01-05,500.00,X\n"
        "000001,D001,Asha Nair,2026-01-05,500.00,X\n"
        "000002,D002,Bikram Sen,2026-01-06,750.00,Y\n"
        "000002,D002,Bikram Sen,2026-01-06,999.00,Y\n",
    )
    fin_valid = base_dir / "financial_valid.csv"
    with fin_valid.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["label", "amount"])
        for i, val in enumerate(FINANCIAL_TEST_VALUES, start=1):
            writer.writerow([f"row_{i}", val])
    paths["financial_valid.csv"] = fin_valid

    fin_invalid = base_dir / "financial_invalid.csv"
    with fin_invalid.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["label", "amount"])
        for i, val in enumerate(INVALID_FINANCIAL_VALUES, start=1):
            writer.writerow([f"bad_{i}", val])
    paths["financial_invalid.csv"] = fin_invalid
    return paths


def write_excel_fixtures(base_dir: Path) -> dict[str, Path]:
    """Generate deterministic .xlsx fixtures via XlsxWriter."""
    paths: dict[str, Path] = {}

    # 1. Multi-sheet workbook covering core Excel scenarios
    multi_path = base_dir / "donations_multisheet.xlsx"
    wb = xlsxwriter.Workbook(str(multi_path))
    date_fmt = wb.add_format({"num_format": "yyyy-mm-dd"})
    zero_pad_fmt = wb.add_format({"num_format": "000000"})

    ws = wb.add_worksheet("Donations")
    headers = [
        "donation_id_text",
        "donation_id_num_fmt",
        "donor_name",
        "donation_date",
        "amount_num",
        "amount_text",
        "notes",
    ]
    ws.write_row(0, 0, headers)
    ws.write_string(1, 0, "000001")
    ws.write_number(1, 1, 1, zero_pad_fmt)
    ws.write_string(1, 2, "Meera Krishnan — मीरा")
    ws.write_datetime(1, 3, dt.datetime(2026, 1, 5), date_fmt)
    ws.write_number(1, 4, 2500.50)
    ws.write_string(1, 5, "2500.50")
    ws.write_string(1, 6, "Clean row")

    ws.write_string(2, 0, "000002")
    ws.write_number(2, 1, 2, zero_pad_fmt)
    ws.write_string(2, 2, "José Álvarez")
    ws.write_datetime(2, 3, dt.datetime(2026, 1, 6), date_fmt)
    ws.write_number(2, 4, 0.10)
    ws.write_string(2, 5, "0.10")
    ws.write_blank(2, 6, None)

    ws_sum = wb.add_worksheet("Summary")
    ws_sum.write_row(0, 0, ["metric", "val_a", "val_b", "cached_sum", "uncached_sum"])
    ws_sum.write_string(1, 0, "total_inr")
    ws_sum.write_number(1, 1, 2500.50)
    ws_sum.write_number(1, 2, 0.10)
    ws_sum.write_formula(1, 3, "=B2+C2", None, 2500.60)
    ws_sum.write_formula(1, 4, "=B2+C2")

    wb.add_worksheet("EmptySheet")

    ws_hdr = wb.add_worksheet("HeaderOnly")
    ws_hdr.write_row(0, 0, ["donation_id", "amount"])

    ws_dup = wb.add_worksheet("DupHeaders")
    ws_dup.write_row(0, 0, ["donation_id", "amount", "amount"])
    ws_dup.write_row(1, 0, ["000001", 100.25, 200.50])

    ws_mixed = wb.add_worksheet("MixedAndMerged")
    ws_mixed.merge_range("A1:B1", "MergedBanner")
    ws_mixed.write_row(1, 0, ["id", "mixed_col"])
    ws_mixed.write_row(2, 0, ["000001", 100.25])
    ws_mixed.write_row(3, 0, ["000002", "text-value"])

    wb.close()
    paths["donations_multisheet.xlsx"] = multi_path

    # 2. Financial precision workbook (numeric vs text cells)
    fin_path = base_dir / "financial_precision.xlsx"
    wb_fin = xlsxwriter.Workbook(str(fin_path))
    ws_fin = wb_fin.add_worksheet("Financial")
    ws_fin.write_row(0, 0, ["label", "amount_text", "amount_num"])
    for idx, val in enumerate(FINANCIAL_TEST_VALUES, start=1):
        ws_fin.write_string(idx, 0, f"row_{idx}")
        ws_fin.write_string(idx, 1, val)
        ws_fin.write_number(idx, 2, float(val))
    wb_fin.close()
    paths["financial_precision.xlsx"] = fin_path

    # 3. Malformed / non-Excel files for EXP-02F
    empty_xlsx = base_dir / "empty_workbook.xlsx"
    empty_xlsx.write_bytes(b"")
    paths["empty_workbook.xlsx"] = empty_xlsx

    fake_xlsx = base_dir / "not_an_excel.xlsx"
    fake_xlsx.write_text("donation_id,amount\n000001,100.00\n", encoding="utf-8")
    paths["not_an_excel.xlsx"] = fake_xlsx

    truncated_xlsx = base_dir / "truncated.xlsx"
    truncated_xlsx.write_bytes(multi_path.read_bytes()[:256])
    paths["truncated.xlsx"] = truncated_xlsx

    bad_ext = base_dir / "unsupported.txt"
    bad_ext.write_text("plain text payload", encoding="utf-8")
    paths["unsupported.txt"] = bad_ext

    return paths


def generate_scaled_fixtures(base_dir: Path, row_counts: list[int]) -> dict[str, Path]:
    """Generate deterministic N-row CSV and Excel fixtures for EXP-02G."""
    rng = random.Random(SEED)
    methods = ("UPI", "BankTransfer", "Card", "Cash")
    regions = ("North", "South", "East", "West", "Central")
    start_date = dt.date(2026, 1, 1)
    paths: dict[str, Path] = {}

    for count in row_counts:
        rows: list[list[object]] = []
        for idx in range(1, count + 1):
            d_date = (start_date + dt.timedelta(days=idx % 28)).isoformat()
            paise = rng.randint(100, 500_000)
            amount_str = f"{paise // 100}.{paise % 100:02d}"
            rows.append(
                [
                    f"{idx:06d}",
                    f"D{(idx % 250) + 1:04d}",
                    f"Synthetic Donor {idx}",
                    d_date,
                    amount_str,
                    "INR",
                    methods[idx % len(methods)],
                    regions[idx % len(regions)],
                    "" if idx % 5 == 0 else f"Batch note {idx}",
                ]
            )

        csv_path = base_dir / f"scale_{count}.csv"
        with csv_path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(SCHEMA_COLUMNS)
            writer.writerows(rows)
        paths[f"csv_{count}"] = csv_path

        if count <= 1000:
            xlsx_path = base_dir / f"scale_{count}.xlsx"
            wb = xlsxwriter.Workbook(str(xlsx_path))
            ws = wb.add_worksheet("Donations")
            ws.write_row(0, 0, SCHEMA_COLUMNS)
            for r_idx, row in enumerate(rows, start=1):
                ws.write_row(r_idx, 0, row)
            wb.close()
            paths[f"xlsx_{count}"] = xlsx_path

    return paths


def generate_all_fixtures(
    output_dir: Path, scale_counts: list[int] | None = None
) -> dict[str, Path]:
    """Generate all deterministic Part 0.3 fixtures under output_dir."""
    output_dir.mkdir(parents=True, exist_ok=True)
    generated: dict[str, Path] = {}

    clean_csv = output_dir / "clean_donations.csv"
    write_clean_csv(clean_csv)
    generated["clean_donations.csv"] = clean_csv

    generated.update(write_csv_edge_fixtures(output_dir))
    generated.update(write_excel_fixtures(output_dir))
    if scale_counts:
        generated.update(generate_scaled_fixtures(output_dir, scale_counts))
    return generated


if __name__ == "__main__":
    default_dir = Path(__file__).resolve().parents[1] / "datasets" / "generated"
    created = generate_all_fixtures(default_dir, scale_counts=[100, 1000])
    print(f"Generated {len(created)} fixtures in {default_dir}")
