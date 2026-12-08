# Experiment 0.3 Summary — Processing, Storage, Financial Correctness & Benchmarks (`EXP-03`)

**Status:** Executed on Windows 11 x86_64 (`Python 3.12.16`, `polars 2.2.0`, `fastexcel 0.22.0`, `xlsxwriter 3.3.5`, `psutil 7.2.2`) under the amended adaptive resource policy. Raw machine-readable metrics live locally (gitignored) in `lighthouse-lab/results/exp-03-processing-storage.json`.

## What Worked

- **Eager, Lazy, and Streaming parity (`EXP-03B`)**: Across `1,000` NGO donation rows, eager `DataFrame`, `LazyFrame.collect()`, and `LazyFrame.collect(engine="streaming")` produced identical `Decimal(18, 2)` region totals (`2,582,990.85` INR) matching independent Python `Decimal` sums.
- **Six candidate transformations & row accounting (`EXP-03C`)**: Whitespace trimming, dictionary mapping (`replace_strict`), pre-cast decimal validation + date parsing, missing-note filling, conflict-first duplicate handling, and deterministic filtering held the accounting invariant (`8` input = `2` retained + `2` removed + `4` rejected) across mutually exclusive categories. Conflicting IDs (`000003`) were quarantined before deduplication could mask them.
- **Pre-cast Decimal safeguard (`EXP-03D`)**: Regex/digit pre-cast validation blocked `"12.345"` (`excess_scale`), `"9"*25` (`precision_overflow`), `"NaN"`/`"Infinity"`/`"1,000.50"`/`"₹500"` (`unsupported_format`), `"invalid"` (`invalid_syntax`), and blanks/nulls (`missing`) before `pl.Decimal(18, 2)` could silently truncate `"12.345"` to `12.34`. Python `Decimal`, Polars `Decimal(18, 2)`, and `Int64` minor units (`paise`) agreed exactly (`3511.10` / `351110`).
- **Parquet storage & round-trip fidelity (`EXP-03E` / `EXP-03F`)**: Parquet `zstd` compressed `1,000` rows from `83,247 B` (CSV) to `8,539 B` (`9.749x` ratio) while preserving `String` leading-zero IDs, Unicode, `Date`, `Decimal(18, 2)`, `Int64`, `Boolean`, and `""` vs `None`. Missing, empty, fake, and truncated Parquet files raised explicit errors (`FileNotFoundError` / `ComputeError`).
- **SQLite metadata persistence (`EXP-03G`)**: Built-in `sqlite3` verified table creation, `PRAGMA foreign_keys = ON`, PK/FK `IntegrityError` enforcement, commit/rollback, persistence across reopen, indexed queries, JSON config round-trip, and `WAL` mode on `D:\`.
- **Part 0.3 XML audit (`Task 3`)**: Confirmed `XlsxWriter` writes `<v>0</v>` by default when no cached value is supplied, whereas truly uncached XML `<f>` without `<v>` returns `null` via `fastexcel`. Confirmed `df.write_excel` and `XlsxWriter(..., {"strings_to_formulas": False})` emit no `<f>` elements for formula-like strings.

## Resource Scaling & Deferred Benchmarks (`EXP-03H`)

- **Executed**: `10`, `100`, and `1,000` rows across `eager`, `lazy`, and `streaming` modes (`3` repetitions each = `27` child runs, `POLARS_MAX_THREADS=2`, `5 ms` RSS polling).
- **Observed**: Median end-to-end time was `1.57–2.12 s` (dominated by `~1.3–1.9 s` Python + Polars import; actual transform execution was `3.5–16.3 ms`). Median observed peak process-tree RSS stayed `~56.3–58.4 MiB`.
- **Deferred**: `10,000` rows (`DEFERRED_BY_ADAPTIVE_POLICY`: host available RAM dropped to `0.157 GiB` after `1,000`-row runs), `100,000` rows (`10k` not cleared), and `1,000,000` rows (future performance milestone).

## Recommendations

- **Polars (`2.2.0`)**: `CONDITIONAL` — Preferred processing engine when wrapped with pre-cast decimal scale validation, raw-string ingestion, and strict header checks.
- **Parquet (via Polars `zstd`)**: `RECOMMENDED FOR PRODUCTION DESIGN` — Lossless internal storage with strong compression and schema preservation.
- **SQLite (`sqlite3`)**: `RECOMMENDED FOR PRODUCTION DESIGN` — Appropriate for local application metadata/audit state; crash-boundary behavior deferred to Part 0.5.
- **DuckDB**: `NOT NEEDED` (`REJECTED` for MVP addition) — No capability or performance gap observed that justifies a second engine.
