# Experiment 0.2 Summary — CSV & Excel Data Ingestion Feasibility (`EXP-02`)

**Status:** Executed on Windows 11 x86_64 (`Python 3.12.16`, `polars 2.2.0`, `fastexcel 0.22.0`, `xlsxwriter 3.3.5`, `psutil 7.2.2`). Full raw outputs are stored locally (gitignored) in `lighthouse-lab/results/exp-02-ingestion.json`.

## What Worked

- **Raw-string CSV ingestion (`infer_schema=False`)**: Preserved leading-zero identifiers (`"000001"`), Unicode/multilingual text, UTF-8 BOM stripping, quoted commas, and embedded newlines cleanly, with lazy (`scan_csv`) and eager (`read_csv`) parity.
- **Excel ingestion (`fastexcel` via `pl.read_excel`)**: Enumerated worksheets accurately (`fastexcel.read_excel`), selected explicit sheets, raised explicit errors on missing sheets (`ValueError`), empty sheets (`NoDataError`), and corrupt/non-Excel files (`CalamineError`), and preserved text identifiers, dates, and Unicode.
- **Exact decimal arithmetic (`pl.Decimal(18, 2)` / `str.to_decimal`)**: Matched Python `Decimal` sums (`10003000.59` at scale 2, `10003012.935` at scale 3) and rejected `invalid`, `NaN`, `Infinity`, `1,000.50`, `₹500`, and precision overflow (`InvalidOperationError`) under `strict=True`.
- **Source integrity & round trips**: Input SHA-256 checksums remained unchanged across all reads; CSV and Excel round trips preserved logical equality; `XlsxWriter(..., {"strings_to_formulas": False})` and `pl.DataFrame.write_excel` kept `=1+1`, `+SUM(A1:A2)`, `-100.25`, and `@cmd` as literal text.

## What Did Not Work & Unsafe Default Behaviors

1. **Default CSV schema inference strips leading zeros and uses `Float64`**: `"000001"` became `Int64(1)` and `"5000.00"` became `Float64(5000.0)`.
2. **Silent decimal scale truncation**: Casting `"12.345"` to `pl.Decimal(18, 2)` with `strict=True` silently truncated to `12.34` instead of raising an error.
3. **Excel formula cached values (corrected in Part 0.4 XML audit)**: `XlsxWriter`'s `write_formula` without a cached value parameter writes `<v>0</v>` in sheet XML by default (explaining why `fastexcel` returned `0`). When `<v>` is genuinely absent (`<f>A2+B2</f>`), `fastexcel` returns `null`. Production must not assume cached values are current.
4. **Excel numeric display formatting hides underlying integers**: A numeric cell containing `1` formatted as `"000000"` extracts as `Int64(1)`; casting that integer to `String` yields `"1"` and cannot reconstruct lost leading zeros.
5. **Header normalization & opt-in unsafe flags**: CSV silently accepted empty header names (`""`) and renamed duplicate headers (`amount_duplicated_0`), while Excel renamed duplicates (`amount_1`); merged banner rows shifted headers into data rows. In `pl.read_csv`, `truncate_ragged_lines` defaults to `None` (strict error on ragged lines); enabling `truncate_ragged_lines=True` is an **unsafe explicit opt-in** that silently drops extra columns (`EXTRA`). (XML inspection in Part 0.4 also confirmed `df.write_excel` and `XlsxWriter(..., {"strings_to_formulas": False})` emitted no `<f>` elements for formula-like strings; CSV formula-injection mitigation remains a separate future requirement.)

## Required Production Safeguards (for Phase 2.1–2.2)

- Ingest CSV as raw strings (`infer_schema=False`) and validate/cast explicitly; enforce `truncate_ragged_lines=False` and `ignore_errors=False`.
- Reject duplicate or blank header names before pipeline execution rather than accepting auto-renamed headers.
- Validate fractional digit count in raw financial text before casting to fixed-scale `Decimal` so values exceeding configured scale are quarantined instead of silently truncated.
- Inspect Excel cells/formulas explicitly or document the uncached-formula `0` risk and merged-cell limitation before production connector design.
- Validate file magic bytes / ZIP structure and maximum file size before passing uploads to `calamine`/`fastexcel`.
- Export untrusted text to Excel with `strings_to_formulas=False` (or formula-prefix neutralization).

## Recommended Technology Selections

- **Polars (`2.2.0`)**: `CONDITIONAL` (Supported by initial experiment with mandatory raw-string ingestion and pre-cast scale validation; pending Part 0.4 benchmarks).
- **fastexcel (`0.22.0`)**: `CONDITIONAL` (Supported for `.xlsx` sheet discovery/reading; requires safeguards for uncached formulas, merged cells, and numeric-formatted IDs).
- **XlsxWriter (`3.3.5`)**: `SUPPORTED FOR FURTHER VALIDATION` (Clean deterministic `.xlsx` writing and `strings_to_formulas=False` support).
- **psutil (`7.2.2`)**: `SUPPORTED FOR FURTHER VALIDATION` (Accurate system RAM and process-tree RSS tracking in `lighthouse-lab`).

## Remaining Uncertainty & Deferred to Later Parts

- **10,000-row CSV measurement**: Skipped in Part 0.3 under the initial provisional `1.5 GiB` RAM gate (`0.861 GiB` available); adaptive scaling is evaluated in Part 0.4.
- **Deferred**: Larger row scaling, Parquet storage, SQLite metadata (Part 0.4), crash-safe publication (Part 0.5), and Linux/macOS cross-platform verification.
