"""Deterministic synthetic benchmark fixture generator for Part 0.4."""

from __future__ import annotations

import csv
import datetime as dt
import random
import zipfile
from decimal import Decimal
from pathlib import Path
from typing import Any

import xlsxwriter

from scripts.generate_ingestion_fixtures import SCHEMA_COLUMNS, SEED

METHODS = ("UPI", "BankTransfer", "Card", "Cash")
REGIONS = ("North", "South", "East", "West", "Central")
UNICODE_NAMES = (
    "Meera Krishnan — मीरा",
    "José Álvarez",
    "Asha Nair",
    "Chitra Rao",
    "Devendra Joshi",
)


def compute_expected_stats(rows: list[list[str]]) -> dict[str, Any]:
    """Independently compute expected totals, nulls, and category counts from raw rows."""
    total_paise = 0
    null_notes = 0
    by_region: dict[str, int] = {}
    for row in rows:
        amount_dec = Decimal(row[4])
        total_paise += int(amount_dec * 100)
        if row[8] == "":
            null_notes += 1
        region = row[7]
        by_region[region] = by_region.get(region, 0) + int(amount_dec * 100)
    return {
        "row_count": len(rows),
        "column_count": len(SCHEMA_COLUMNS),
        "expected_total_decimal": str(Decimal(total_paise) / Decimal(100)),
        "expected_total_paise": total_paise,
        "expected_empty_notes_count": null_notes,
        "expected_region_totals_decimal": {
            k: str(Decimal(v) / Decimal(100)) for k, v in sorted(by_region.items())
        },
    }


def build_clean_benchmark_rows(row_count: int, seed: int = SEED) -> list[list[str]]:
    """Build deterministic NGO donation rows using fixed seed and controlled strings."""
    rng = random.Random(seed)
    start_date = dt.date(2026, 1, 1)
    rows: list[list[str]] = []
    for idx in range(1, row_count + 1):
        paise = rng.randint(100, 500_000)
        d_date = (start_date + dt.timedelta(days=idx % 28)).isoformat()
        notes = "" if idx % 5 == 0 else f"Monthly batch {idx:06d}"
        rows.append(
            [
                f"{idx:06d}",
                f"D{(idx % 250) + 1:04d}",
                UNICODE_NAMES[idx % len(UNICODE_NAMES)],
                d_date,
                f"{paise // 100}.{paise % 100:02d}",
                "INR",
                METHODS[idx % len(METHODS)],
                REGIONS[idx % len(REGIONS)],
                notes,
            ]
        )
    return rows


def write_clean_benchmark_csv(path: Path, row_count: int, seed: int = SEED) -> dict[str, Any]:
    """Write a deterministic clean benchmark CSV and return independent expectations."""
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = build_clean_benchmark_rows(row_count, seed=seed)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(SCHEMA_COLUMNS)
        writer.writerows(rows)
    stats = compute_expected_stats(rows)
    stats["file_bytes"] = path.stat().st_size
    stats["seed"] = seed
    return stats


def write_dirty_benchmark_csv(path: Path) -> dict[str, Any]:
    """Write a small dirty transformation fixture with known duplicates, conflicts, and errors."""
    path.parent.mkdir(parents=True, exist_ok=True)
    dirty_rows = [
        ["000001", "D001", " Asha Nair ", "2026-01-05", "500.00", "INR", "upi", "South", "OK"],
        ["000001", "D001", " Asha Nair ", "2026-01-05", "500.00", "INR", "upi", "South", "OK"],
        ["000002", "D002", "Bikram Sen", "2026-01-06", "250.50", "INR", " card ", "East", ""],
        [
            "000003",
            "D003",
            "Chitra Rao",
            "2026-01-07",
            "750.00",
            "INR",
            "UPI",
            "West",
            "Conflict A",
        ],
        [
            "000003",
            "D003",
            "Chitra Rao",
            "2026-01-07",
            "999.00",
            "INR",
            "UPI",
            "West",
            "Conflict B",
        ],
        [
            "000004",
            "D004",
            "Dev Joshi",
            "2026-01-08",
            "12.345",
            "INR",
            "Cash",
            "North",
            "Bad scale",
        ],
        ["000005", "D005", "Elena D'Souza", "2026-01-09", "invalid", "INR", "Cash", "North", "Bad"],
        [
            "000006",
            "D006",
            "Farhan Ali",
            "2026-01-10",
            "0.00",
            "INR",
            "BankTransfer",
            "South",
            "Zero",
        ],
    ]
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(SCHEMA_COLUMNS)
        writer.writerows(dirty_rows)
    return {
        "row_count": len(dirty_rows),
        "identical_duplicate_groups": ["000001"],
        "conflicting_id_groups": ["000003"],
        "excess_scale_ids": ["000004"],
        "invalid_amount_ids": ["000005"],
        "zero_amount_ids": ["000006"],
        "file_bytes": path.stat().st_size,
    }


def write_excel_formula_audit_fixtures(base_dir: Path) -> dict[str, Path]:
    """Create isolated Excel fixtures for Task 3B cached vs truly uncached XML checks."""
    base_dir.mkdir(parents=True, exist_ok=True)
    default_cached = base_dir / "formula_writer_default.xlsx"
    wb = xlsxwriter.Workbook(str(default_cached))
    ws = wb.add_worksheet("Summary")
    ws.write_row(0, 0, ["val_a", "val_b", "explicit_cached", "writer_default"])
    ws.write_number(1, 0, 2500.50)
    ws.write_number(1, 1, 0.10)
    ws.write_formula(1, 2, "=A2+B2", None, 2500.60)
    ws.write_formula(1, 3, "=A2+B2")
    wb.close()

    truly_uncached = base_dir / "formula_truly_uncached.xlsx"
    with zipfile.ZipFile(default_cached, "r") as zin, zipfile.ZipFile(truly_uncached, "w") as zout:
        for item in zin.infolist():
            raw = zin.read(item.filename)
            if item.filename == "xl/worksheets/sheet1.xml":
                raw = raw.replace(
                    b'<c r="D2"><f>A2+B2</f><v>0</v></c>',
                    b'<c r="D2"><f>A2+B2</f></c>',
                )
            zout.writestr(item, raw)

    return {
        "formula_writer_default": default_cached,
        "formula_truly_uncached": truly_uncached,
    }


def generate_benchmark_suite(base_dir: Path, row_counts: list[int] | None = None) -> dict[str, Any]:
    """Generate clean benchmark CSVs and dirty fixture under base_dir."""
    counts = row_counts or [10, 100, 1000]
    metadata: dict[str, Any] = {"clean": {}, "dirty": {}}
    for n in counts:
        csv_path = base_dir / f"bench_clean_{n}.csv"
        info = write_clean_benchmark_csv(csv_path, n)
        info["path"] = str(csv_path)
        metadata["clean"][str(n)] = info

    dirty_path = base_dir / "bench_dirty_transform.csv"
    dirty_info = write_dirty_benchmark_csv(dirty_path)
    dirty_info["path"] = str(dirty_path)
    metadata["dirty"] = dirty_info
    return metadata
