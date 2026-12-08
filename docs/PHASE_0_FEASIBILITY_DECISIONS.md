# Phase 0 Consolidated Feasibility Decisions

> **Purpose:** Consolidates Parts `0.1` through `0.5` laboratory findings as architectural inputs for Phase 1. None of these items indicate production readiness or mark `DF-T001`–`DF-T015` implemented.

## Technology & Mechanism Assessment

| Area | Status | Evidence & Phase 1 Requirement |
|---|---|---|
| Python `3.12.16` & `uv` (`0.13.12`) | `VERIFIED IN LABORATORY` | Managed Python + `uv.lock` resolves WindowsApps alias blocks reproducibly on Windows x86_64. |
| Polars (`2.2.0`) processing engine | `CONDITIONAL` | Eager/lazy/`streaming` parity verified (`1k` rows); **must** wrap with raw-string CSV ingestion, blank/duplicate header checks, and pre-cast `Decimal` grammar/scale guards (`12.345` silent truncation risk). |
| CSV ingestion (`infer_schema=False`) | `RECOMMENDED FOR PRODUCTION DESIGN` | Preserves leading-zero IDs, Unicode, BOM, quoted newlines; keep `truncate_ragged_lines=False` and `ignore_errors=False`. |
| Excel ingestion (`fastexcel` `0.22.0`) | `CONDITIONAL` | Clean sheet discovery and corrupt-file detection (`CalamineError`), but uncached formulas (`<v>` absent -> `null`), `XlsxWriter` default `<v>0</v>`, merged banners, and numeric-formatted IDs (`1` -> `"1"`) require explicit user warnings/validation. |
| `XlsxWriter` (`3.3.5`) export | `RECOMMENDED FOR PRODUCTION DESIGN` | Zero extra deps; `strings_to_formulas=False` emits zero `<f>` elements for formula-like strings; CSV formula-injection neutralization still required separately. |
| Exact financial representation | `RECOMMENDED FOR PRODUCTION DESIGN` (`Decimal`) / `REJECTED CONFIGURATION` (`Int64` unguarded) | Polars `Decimal(18, 2)` widens to `Decimal(38, 2)` and fails loudly on overflow, whereas `Int64` minor units silently wrap (`-(2**63)`). Phase 1 must use `Decimal` with ASCII `[0-9]` pre-cast scale validation. |
| Parquet (`zstd`) internal storage | `RECOMMENDED FOR PRODUCTION DESIGN` | `9.749x` compression vs CSV on `1k` rows; lossless `Decimal`, `Date`, `String`, `Boolean`, and `""` vs `None` round trips. |
| SQLite (`sqlite3`, `WAL`, `FULL`) | `RECOMMENDED FOR PRODUCTION DESIGN` | Verified PK/FK enforcement, rollback, persistence, and `WAL` mode for local metadata/audit state. |
| Additional engine (DuckDB) | `REJECTED CONFIGURATION` | No capability or performance gap justifies adding a second engine in MVP. |
| Execution-state machine (`EXP-04A`) | `VERIFIED IN LABORATORY` | Explicit 10-state transition table prevents terminal restarts, unvalidated publishing, and `PUBLISHING -> CANCELLED` races. |
| Schema drift & approval binding (`EXP-04B`/`04C`) | `VERIFIED IN LABORATORY` | Conservative 1-to-1 rename suggestions never auto-apply; approvals bind to execution, snapshot checksum, pipeline version, mapping, and provisional 24h TTL. |
| Quality contracts & quarantine (`EXP-04D`) | `VERIFIED IN LABORATORY` | Exact `Fraction` threshold math, distinct record accounting, and pre-cast conflict detection preserve all conflicting rows. |
| Crash-safe publication (`EXP-04E`/`04F`) | `VERIFIED IN LABORATORY` | Same-FS `fsync` staging + exclusive `mkdir(exist_ok=False)` + `os.replace` + single SQLite commit + idempotent reconciliation survives abrupt `os._exit(99)` crashes. |
| Worker isolation (`EXP-04H`) | `VERIFIED IN LABORATORY` | Bounded single-worker subprocesses with parent validation reject exit-0 missing/corrupt results and timeouts cleanly. |
| Dataset deletion & privacy (`EXP-04G`) | `VERIFIED IN LABORATORY` (with disclosure) | Ownership + containment validation removes dataset trees/metadata while preserving shared pipelines; must disclose non-forensic WAL/freelist/SSD limits. |
| Adaptive resource management | `REQUIRES ADDITIONAL VALIDATION` | Correctness verified on `~7.69 GiB` host (`56–58 MiB` RSS for `<=1k` rows); `10k+` scaling and Linux/macOS behavior remain deferred. |

## Mandatory Phase 1 Architectural Invariants

1. **Confirmed Requirements**: No silent data loss (`infer_schema=False`, `truncate_ragged_lines=False`, `ignore_errors=False`), exact `Decimal` financial arithmetic with ASCII pre-cast scale validation, immutable deletable snapshots, snapshot-replacement monthly semantics, version-bound approvals, conflict-first quarantine accounting, and no-overwrite publication.
2. **Selected Design Directions**: Exclusive run-directory ownership (`mkdir(exist_ok=False)`) + `fsync` staging + same-FS `os.replace` + SQLite `WAL` (`synchronous=FULL`) + idempotent startup reconciliation; bounded subprocess workers validated by parent.
3. **Provisional Policies**: `Decimal(18, 2)` provisional scale/precision and `24`-hour approval TTL require final product policy confirmation before Phase 3–5 implementation; production UI remains gated on outreach to `>= 10` potential users.
