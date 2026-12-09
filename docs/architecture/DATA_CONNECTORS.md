# Lighthouse Data Connectors & Canonical Materialization (`Part 2.2`)

> **Scope notice:** `Part 2.2` implements Lighthouse's preservation-first production CSV and XLSX connectors, read-only snapshot inspection, canonical nullable `String` Zstd Parquet materialization, isolated subprocess execution, provenance tracking (`connector_materializations`), and interrupted-materialization recovery. Dataset listing/previews (`Part 2.3`), deletion (`Part 2.4`), profiling/cleaning/transformations (`Phase 3`), pipeline execution (`Phase 4+`), upload/preview UI (`Phase 6`, gated on `0/10` outreach), and acceptance tests `DF-T001`–`DF-T015` remain **NOT IMPLEMENTED**.

## 1. Purpose & Data-Integrity Principle

Spreadsheet parsing is treated as a security and data-integrity boundary rather than a permissive convenience call:

- **Verified source handoff only**: Connectors never read client-supplied paths. Access flows exclusively through Part 2.1.1's `open_verified_source_snapshot()` (verifying SQLite ownership, containment, regular-file descriptor, byte size, and streaming SHA-256 over one kept-open descriptor) and copies verified bytes cleanly into a per-operation staging workspace (`staging/mat_<id>/input.<ext>`). Original source artifacts remain strictly immutable.
- **No silent value mutation**: Canonical outputs store every column strictly as nullable `pl.String` (`canonical_v1`), preserving leading zeroes (`"00123"`), trailing decimals (`"123.4500"`), large integer literals (`"99999999999999999999"`), scientific notation literals (`"1.23e+10"`), literal sentinels (`"NA"`, `"NULL"`, `"NaN"`), outer whitespace (`"  padded  "`), and explicit empty strings (`""`) distinct from missing/blank cells (`None`).

## 2. Production Library Decision (`polars 2.2.0` vs. Rejected `fastexcel 0.22.0`)

Capability probes run in the backend environment against `polars 2.2.0` (`polars-runtime-32 2.2.0`) and `fastexcel 0.22.0` directly drove our production choices:

- **Added to production (`backend/pyproject.toml` / `uv.lock`)**: `polars>=2.2.0` (`2.2.0`, MIT, AST-isolated exclusively to `lighthouse_engine.infrastructure.connectors.*` and tests) is used strictly for bounded batch `pl.DataFrame(..., strict=True)` (`pl.String`) creation, lazy streaming batch merge via `pl.scan_parquet(...).sink_parquet(..., compression="zstd")`, and independent parent roundtrip verification (`verify_parquet_roundtrip`).
- **Why `pl.read_csv` is NOT used**: `polars.read_csv` silently renames duplicate headers (`amt_duplicated_0`), accepts blank headers `""`, silently pads short ragged rows under options, and permits unquoted mid-field quotes (`x"y"z`). Instead, Lighthouse uses a strict streaming RFC-4180 state-machine scanner (`iter_strict_csv_records`).
- **Why `fastexcel 0.22.0` was REJECTED for production**: Probing `fastexcel` revealed six preservation defects incompatible with Lighthouse's guarantees: (1) trailing decimals stripped (`123.4500` -> `"123.45"`), (2) scientific notation normalized (`1.23e+10` -> `"12300000000"`), (3) error cells silently converted to `None` (`<c t="e"><v>#DIV/0!</v></c>`), (4) cached formula values indistinguishable from literal values while uncached formulas collapsed to `None`, (5) **silent stripping of leading/trailing whitespace** (`"  padded  "` -> `"padded"`), and (6) no exposure of `date1904`, `numFmt="00000"`, `hidden` sheet state, or `<mergeCells>`. Lighthouse uses an encoding-aware, zero-DOM-retention streaming `xml.parsers.expat` OOXML extractor instead.

## 3. Configurable Resource Policy (`ConnectorResourcePolicy`)

All connector resource bounds live in the frozen, validated `ConnectorResourcePolicy` dataclass (`backend/src/lighthouse_engine/config.py`):

| Setting | Default | Enforcement / Scope |
|---|---|---|
| `max_concurrent_materializations` | `1` | Hard lock (`WorkspaceIngestionLock`); rejected with `409 CONNECTOR_BUSY` |
| `worker_deadline_seconds` | `120.0` | Hard wall-clock deadline enforced by parent subprocess supervisor (`408 WORKER_TIMEOUT`) |
| `worker_kill_grace_seconds` | `2.0` | `SIGTERM` grace window before forced `taskkill /T /F` / `SIGKILL` |
| `max_rows` | `250_000` | Hard parser limit (`422 RESOURCE_LIMIT_EXCEEDED`) |
| `max_columns` | `256` | Hard table width limit |
| `max_cells` | `5_000_000` | Hard total cell limit (`rows * columns`) |
| `max_text_utf8_bytes` | `262_144` (`256 KiB`) | Hard per-cell UTF-8 text byte cap |
| `max_logical_record_bytes` | `4_194_304` (`4 MiB`) | Hard CSV logical record byte bound (guards unclosed multiline quotes) |
| `max_parquet_bytes` | `134_217_728` (`128 MiB`) | Hard upper bound on derived Parquet output file size |
| `max_worksheets_inspected` | `128` | Hard OOXML workbook worksheet descriptor cap |
| `max_shared_strings` | `2_000_000` | Hard shared string count limit (`sharedStrings.xml`) |
| `max_shared_string_table_bytes` | `67_108_864` (`64 MiB`) | Hard expanded `sharedStrings.xml` streaming byte limit |
| `max_sheet_row_index` | `250_000` | Hard OOXML `<row r="...">` coordinate upper bound |
| `max_sheet_col_index` | `256` | Hard OOXML cell column coordinate upper bound |
| `batch_rows` | `10_000` | Bounded batch flush interval for Parquet write chunks |
| `polars_max_threads` | `2` | Sets `POLARS_MAX_THREADS` / `RAYON_NUM_THREADS` before Polars import |
| `max_diagnostics` | `32` | Bounds structured diagnostic arrays with overflow count |
| `max_header_bytes` | `1_024` | Hard per-column header UTF-8 byte limit |
| `max_worker_output_bytes` | `524_288` (`512 KiB`) | Hard cap on subprocess `worker_result.json` metadata payload |

*Telemetry vs. Hard Enforcement*: `worker_runner.py` measures process `PeakWorkingSetSize` (`psapi.GetProcessMemoryInfo` on Windows) or `ru_maxrss` (POSIX) as post-execution observability (`sampled_peak_rss_bytes`), not as a hard kernel cgroup/Job memory cap. Subprocess isolation provides failure/memory-reclaim boundaries rather than an OS security sandbox. XLSX ZIP compression ratio (`max_xlsx_compression_ratio = 250.0` above `1 MiB` uncompressed, configurable to `None`) remains enforced in [SECURE_INGESTION.md](SECURE_INGESTION.md) alongside hard member (`100 MiB`) and cumulative (`200 MiB`) expansion caps.

## 4. Preservation-First CSV & XLSX Extraction Rules

- **Versioned Configuration (`ConnectorConfig`)**: `connector_version = "2.2.0"`, `canonical_version = "canonical_v1"`, `encoding = "utf-8"`, `csv_delimiter_mode` (`"auto"` / `"explicit"` over `","`, `";"`, `"\t"`, `"|"`), `has_header`, `header_row_index`, `blank_row_policy` (`"preserve"` / `"reject"`), `xlsx_sheet_name`, normalized `xlsx_table_range` (`A1:Z99`), and `xlsx_formula_policy` (`"reject_formulas"` default or explicit `"cached_value"`). Deterministic `config_fingerprint()` and `CanonicalSchema.schema_fingerprint()` use canonical sorted JSON SHA-256.
- **Strict CSV (`csv_connector.py`)**: Incremental strict UTF-8 decoding stripping UTF-8 BOM only (`utf-8-sig`); auto-detection requiring `409 CONNECTOR_SELECTION_REQUIRED` on ambiguous multi-delimiter consistency (`AMBIGUOUS_DELIMITER`); strict RFC-4180 handling of CRLF/LF/CR, escaped quotes `""`, and multiline quoted fields; explicit rejection of ragged short/long records (`UNEXPECTED_FIELD_COUNT`), unquoted mid-field quotes (`x"y"z`), and trailing characters after closing quotes; deterministic `column_1..column_n` when `has_header=False`; strict rejection of blank, whitespace-only, duplicate, or `__lh_`-prefixed headers; warning `PRE_HEADER_RECORD_SKIPPED` when `header_row_index > 1`.
- **Hardened OOXML XLSX (`xlsx_connector.py`)**: Uses Part 2.1.1's `create_hardened_expat_parser` and semantic `.rels` traversal to support non-default workbook, worksheet, shared strings, and styles part paths; distinguishes `visible`, `hidden`, `veryHidden`, empty worksheets, and unsupported sheet types (e.g. chartsheets); preserves raw XML `<v>` numeric representations, outer whitespace in `<t xml:space="preserve">`, rich-text `<r><t>` concatenation while skipping phonetic `<rPh>` runs, and booleans (`"true"`/`"false"`); warns cleanly on zero-padded numeric formats (`NUMERIC_ZERO_PADDING_FORMAT_DETECTED`) and Excel 1900 leap-year serial `60` (`EXCEL_1900_LEAP_BUG_SERIAL_60`); persists per-column Excel cell-type counts (`cell_types`), bounded observed `number_formats`, `date_system` (`1900`/`1904`), sheet coordinates (`col_start_ref`, `col_end_ref`, `source_row_ranges`), and `cached_formula_cell_count` into SQLite `provenance_json` (without raw cell payloads); rejects error cells (`t="e"` -> `EXCEL_ERROR_CELL`), uncached formulas under `cached_value`, any formulas under `reject_formulas`, duplicate cell coordinates, out-of-range shared strings, overlapping `<mergeCells>`, and empty selected tables while ignoring inflated `<dimension>` metadata.

## 5. Isolated Worker Supervision, Provenance & Crash Recovery

- **Subprocess boundary (`worker.py` / `worker_runner.py`)**: Every materialization runs inside a fresh subprocess (`sys.executable -m lighthouse_engine.infrastructure.connectors.worker_runner <req.json> <res.json>`) using file-based JSON IPC without leaking spreadsheet cell values or tokens in `argv`, logs, or errors. `worker_runner.py` configures `POLARS_MAX_THREADS`/`RAYON_NUM_THREADS` prior to Polars import, holds an OS advisory lock on `staging/mat_<id>/.worker.lock` for its full execution lifetime, and measures process `PeakWorkingSetSize` (Win32 `psapi`, with 64-bit `HANDLE` signatures) or `ru_maxrss` (POSIX). Parent supervision binds the child PID on Windows to a `JOB_OBJECT_LIMIT_KILL_ON_CLOSE` Job Object so abrupt parent termination terminates active workers cleanly, enforces wall-clock timeouts (`408 WORKER_TIMEOUT` with confirmed termination / Windows `taskkill /T /F`), cooperates cleanly with async cancellation before releasing `WorkspaceIngestionLock`, and treats missing/corrupt result payloads or unexpected exits cleanly (`503 WORKER_FAILED`).
- **Parent roundtrip & atomic publication**: Before publishing, the parent independently runs `verify_parquet_roundtrip()`, hashes (`compute_file_integrity`), writes a staging manifest, and publishes exclusively to `outputs/<dataset_id>/canonical/<artifact_id>.parquet` (`ArtifactCategory.CANONICAL_DATASET`) via `os.link` or `os.open(..., os.O_CREAT | os.O_EXCL | os.O_WRONLY)` copy fallback.
- **SQLite provenance & Alembic `8b3c1e9f4a12`**: Adds `connector_materializations` with foreign keys to `datasets`, `source_snapshots`, `artifacts` (source + composite same-dataset `(derived_artifact_id, dataset_id)`), and partial unique index `uq_materializations_succeeded_identity` (`WHERE status = 'succeeded'`). Failed materializations (`status = 'failed'`) remain audit-recorded without blocking retries; repeated identical requests reuse committed healthy artifacts (`200 OK`, `reused: true`) unless on-disk integrity fails (`422 DATA_INTEGRITY`, and missing/size-corrupted derived Parquet marks `/api/v1/health/ready` as `503 not_ready`). Downgrading `8b3c1e9f4a12` to `2a4f9d7c1b08` is destructive to `connector_materializations` provenance and will refuse to drop the `'canonical_dataset'` check value if derived artifacts remain referenced in `artifacts`.
- **Startup reconciliation**: `reconcile_workspace_ingestion` checks `(entry / ".worker.lock")` before cleaning any `staging/mat_*` directory (preserving active-worker directories and flagging `storage_healthy=False` rather than clobbering a live orphaned worker), cleans interrupted uncommitted `staging/mat_*` and `canonical_dataset` files while verifying intact committed derived artifacts, and leaves unrelated workspace files untouched. (As noted in [PERSISTENCE_FOUNDATION.md](PERSISTENCE_FOUNDATION.md), SQLite WAL + exclusive staging protect across abrupt process exits `os._exit(99)` rather than hardware write-cache power-loss.)

## 6. Versioned API Endpoints (`/api/v1`)

| Method | Path | Success Status | Behavior |
|---|---|---|---|
| `GET` | `/api/v1/source-snapshots/{snapshot_id}/connector-info` | `200 OK` | Read-only inspection of verified snapshot structure (`csv` delimiter / `xlsx` worksheets, `date_system`, `selection_required`, `default_config`, diagnostics). Mutates zero DB rows or workspace files; obeys `409 CONNECTOR_BUSY` and `422 DATA_INTEGRITY`. |
| `POST` | `/api/v1/source-snapshots/{snapshot_id}/materialize` | `201 Created` / `200 OK` | Enforces local origin, `X-Lighthouse-Request: 1`, and `X-Lighthouse-Mutation-Token`; validates strict `MaterializeSnapshotRequest`; executes isolated connector worker + atomic Parquet publication + SQLite provenance commit (`201`, `reused: false`) or verified reuse (`200`, `reused: true`). |

## 7. Observed Adaptive Benchmarks & Known Limitations

Measured sequentially on the `~7.69 GiB` RAM Windows 11 development host (`0.39–0.44 GiB` available RAM during runs) via `run_isolated_connector_worker` (`batch_rows=2500`, `polars_max_threads=2`):

| Format | Rows | Cols | Input Bytes | Parquet Bytes | Worker Duration (ms) | Worker Peak RSS (MiB) | Parent RSS (MiB) |
|---|---|---|---|---|---|---|---|
| CSV | 100 | 6 | 3,657 | 3,160 | 1,140.0 | 48.32 | 44.58 |
| CSV | 1,000 | 6 | 38,059 | 4,764 | 1,172.0 | 49.88 | 44.59 |
| CSV | 5,000 | 6 | 198,059 | 14,304 | 1,172.0 | 56.60 | 44.62 |
| CSV | 10,000 | 6 | 400,061 | 26,785 | 1,297.0 | 58.31 | 44.63 |
| XLSX | 100 | 6 | 4,813 | 3,160 | 1,343.0 | 48.61 | 45.02 |
| XLSX | 1,000 | 6 | 33,525 | 4,764 | 1,547.0 | 50.86 | 45.97 |
| XLSX | 5,000 | 6 | 158,576 | 14,304 | 1,329.0 | 62.11 | 46.56 |
| XLSX | 10,000 | 6 | 314,573 | 26,785 | 1,656.0 | 71.37 | 46.07 |

**Known limitations**:

- Production benchmarks cover `100`–`10,000` synthetic rows under Windows loopback development; `100k+`-row sustained workloads, Linux/macOS runtime verification, and OS symlink/junction integration tests remain pending.
- Live browser-origin connector execution was verified end-to-end against headless Windows Chrome via the Vite dev `/api` proxy (`frontend/scripts/verify_connector_live.mjs`), while interactive UI upload/preview workflows remain deferred to `Part 2.3+` and `Phase 6` (`0/10` outreach gate open).
