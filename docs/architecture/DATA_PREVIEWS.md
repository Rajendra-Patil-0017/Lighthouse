# Lighthouse Bounded Canonical Data Preview Engine (`Part 2.3.2`)

> **Scope notice:** `Part 2.3.2` implements Lighthouse's read-only, Level 2 verified bounded Parquet preview engine (`GET /api/v1/materializations/{materialization_id}/preview`). Part 2.3.3 integration/acceptance, dataset deletion (`Part 2.4`), interactive dataset table/upload UI (`Phase 6`, gated on `0/10` outreach), editing, sorting, filtering, profiling, transformations, exports, and acceptance tests `DF-T001`–`DF-T015` remain **NOT IMPLEMENTED**.

## 1. Materialization Selection & Integrity Boundary

Previews require an **explicit** `materialization_id` and never infer a "latest" output or silently fall back to historical versions when a materialization fails or a derived artifact is damaged:

1. Validate opaque `MaterializationId` (`400 INVALID_IDENTIFIER` on malformed IDs or reserved names).
2. Load committed `ConnectorMaterializationRecord`, `DatasetRecord`, `SourceSnapshotRecord`, and `ArtifactRecord` via `get_materialization_detail_bundle_tx` (`404 RESOURCE_NOT_FOUND` if missing).
3. Enforce `mat.status == "succeeded"` (`409 STATE_CONFLICT` if `"failed"`, or `422 DATA_INTEGRITY` on invalid status).
4. Enforce dataset/snapshot ownership parity, `ArtifactCategory.CANONICAL_DATASET` category, `canonical_version == "canonical_v1"`, and byte-size/checksum metadata agreement (`422 DATA_INTEGRITY`).
5. Validate `ArtifactRecord.relative_path` workspace containment, regular-file descriptor (`os.fstat`), and symlink/junction exclusion (`400` / `404` / `422`).
6. Open the committed canonical Parquet file descriptor **once** (`O_RDONLY | O_BINARY | O_NOFOLLOW`) via `copy_verified_file_to_destination()` (`integrity.py`), computing its complete SHA-256 digest (`level_2_checksum`, `"checksum_verified"`) and exact byte count while streaming into an exclusive per-operation staging file (`staging/prv_<id>/verified.parquet`).
   - Any missing file raises `404`; any truncated or same-size byte-flipped Parquet raises `422 DATA_INTEGRITY` before Polars inspects the file.
   - Staging an isolated copy guarantees concurrent same-user writes to the committed path cannot mutate bytes between hash check and Parquet scan.
   - **Honest scope distinction:** Part 2.3.2 verifies the **canonical Parquet derived artifact** (`derived_sha256_hex` / `derived_byte_size`). It does **not** re-hash or claim re-verification of the original CSV/XLSX `source_snapshot` bytes.

## 2. Parquet Query Strategy (`preview_reader.py`)

Evaluated directly against installed `polars 2.2.0`:

- **Physical parity check**: `pl.read_parquet_schema(parquet_path)` validates exact registered column names, order, and `pl.String()` dtype on every column before reading rows (`422 DATA_INTEGRITY` on mismatch).
- **Zero-column row-count check**: `pl.scan_parquet(parquet_path).select(pl.len()).collect()` projects `0/N` data columns in its Polars plan to independently confirm Parquet row count agrees with `mat.row_count` (`422` on mismatch).
- **Literal column projection**: Because Polars `pl.col("*")` behaves as a wildcard selector (returning all columns for a column literally named `"*"`), `preview_reader.py` selects columns strictly by **0-based schema ordinal** using `pl.nth(pos).alias(f"__lh_p_{idx}")` and `.slice(offset, limit)`.
  - Wildcards (`"*"`), dots (`"a.b"`), brackets (`"col[0]"`), expressions (`"sum(a)"`), whitespace, Unicode, and duplicates are rejected or preserved literally without formula/SQL evaluation.
  - Note honestly: Polars Parquet slice/projection pushdown avoids materializing unrequested columns and full Python row lists in ordinary requests, though individual Zstd row-group decoding inside compressed Parquet chunks still depends on row-group boundaries.

## 3. Pagination, Projection & Value Semantics

- **Offset Pagination**: Zero-based non-negative `offset` (default `0`, cap `10_000_000`) and positive `limit` (default `50`, cap `100`). Empty pages at `offset >= total_rows` return `returned_rows: 0`, `has_more: false`, `next_offset: null` cleanly after integrity verification.
- **Column Selection**: Repeated `columns` query parameters preserve caller-specified order, reject duplicates, unknown headers, explicitly empty parameters (`columns=`), > `50` selections, or oversized header names (`> 1024` bytes) with `400 INVALID_INPUT`. Omitting `columns` defaults to the first `20` registered columns and discloses omissions via `default_columns_applied` and `omitted_default_columns`.
- **Canonical String Semantics**: Preserves leading zeros (`"000123"`), financial text precision (`"12.3400"`), scientific notation literals (`"1.23e+10"`), large integer literals (`"99999999999999999999"`), literal `"NA"` / `"NULL"`, outer whitespace, multiline text, Unicode, empty strings `""`, and JSON `null` (`None`) cleanly without type inference or Excel display formatting reconstruction.

## 4. Preview-Only UTF-8 Truncation & Future Full-Cell Retrieval

- Strings exceeding `PreviewResourcePolicy.max_cell_utf8_bytes` (`2,048` UTF-8 bytes) are shortened in Python cleanly along UTF-8 code-point boundaries (walking backward past continuation bytes `0x80..0xBF` so multi-byte characters/emojis are never split).
- Canonical Parquet data on disk is **never** modified.
- No ellipsis (`"..."`) is injected into the value string itself; every shortened cell emits a separate descriptor in `truncated_cells`:
  `{"canonical_row_index", "projected_column_index", "original_utf8_bytes", "returned_utf8_bytes", "truncated": true}`.
- *Deferred full-cell retrieval design*: A future endpoint (e.g., `GET /api/v1/materializations/{id}/cells/{row_index}/{col_index}`) should authenticate read origin, perform Level 2 verification, slice `1` row x `1` column via `pl.nth(col_index).slice(row_index, 1)`, enforce an explicit byte cap or streaming `text/plain; charset=utf-8` transfer, and never log cell content.

## 5. Serialized Response-Size Enforcement (`1 MiB` Budget)

- Envelope bytes are measured using exact UTF-8 compact JSON serialization matching FastAPI (`json.dumps(..., ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")`) — accounting for escaping (`\"`, `\n`, `\\`), Unicode multibyte expansion, headers, provenance, truncation descriptors, and self-consistent `serialized_bytes`.
- **Combined Worker IPC vs. HTTP Budget Protection**: Inside the child worker, `read_verified_parquet_preview_page()` (`preview_reader.py`) accumulates compact UTF-8 JSON row/truncation bytes (`ensure_ascii=False` in `worker_runner.py` as well so multibyte UTF-8 does not expand via `\uXXXX`) and stops adding further rows once cumulative payload exceeds `max_response_bytes` or `max_worker_output_bytes - 512`, propagating `worker_budget_trimmed: true` without failing valid wide/long-cell requests with `503 WORKER_FAILED` before parent HTTP budgeting executes. If row `0` alone exceeds budget, it raises `413 PAYLOAD_TOO_LARGE` (`PayloadTooLargeError`).
- If the returned candidate rows exceed `max_response_bytes` (`1,048,576` bytes by default) after adding envelope headers and source coordinates, `application/previews.py` binary-searches `[1, N - 1]` to return the largest prefix that fits cleanly, sets `response_budget_limited: true` (including `worker_budget_trimmed`), and sets `next_offset = offset + returned_rows` so zero records are skipped. If row `0` alone exceeds `max_response_bytes`, the endpoint returns `413 PAYLOAD_TOO_LARGE` advising fewer projected columns.

## 6. Authoritative Source-Row Mapping (`SourceRowMapper`)

- Mapping uses the complete internal `provenance_json` stored in `connector_materializations`, **not** Part 2.3.1's public detail projection (which caps displayed `source_row_ranges` at `256` items).
- `SourceRowMapper` (`domain/previews.py`) validates strict integer `(start >= 1, count >= 1)` runs, strictly increasing non-overlapping order, `header_row_index` boundaries, XLSX `selected_sheet_name` consistency, exact sum `== mat.row_count`, and bounded `max_provenance_row_ranges` (`250,000`), rejecting corrupted provenance with `422 DATA_INTEGRITY`.
- Lookup uses O(log R) binary search (`bisect_right`) only for rows in the returned page:
  - **CSV**: Returns `logical_record_number` (`header_row_index` + data index), `physical_line_known: false`, `physical_line_number: null` (since per-record multiline line numbers are not persisted).
  - **XLSX**: Returns `worksheet_name` and `worksheet_row_number` across pre-headers, explicit `xlsx_table_range`, sparse blank rows, and noncontiguous row runs. Excel cell-type/format metadata remains `column_summary_only` (`provenance_granularity: "xlsx_worksheet_row_with_column_summary_only"`).

## 7. Supervised Execution, Lock Ordering & Resource Policy

- **Execution Model & Deadline Scope**: Reuses Part 2.2's isolated supervised worker subprocess (`worker.py` + `worker_runner.py`, with Windows `JOB_OBJECT_LIMIT_KILL_ON_CLOSE`, `SIGTERM -> taskkill /T /F -> SIGKILL` confirmation, bounded `POLARS_MAX_THREADS=2`, advisory `.worker.lock`, and `worker_done` asyncio cancellation barrier). `preview_deadline_seconds = 15.0` strictly bounds **child subprocess execution** (process spawn, Polars import/scan, row slicing, truncation, and `worker_result.json` write) with OS kill confirmation (`408 WORKER_TIMEOUT`); it does **not** impose an end-to-end HTTP request timeout covering non-blocking lock acquisition, parent SHA-256 staging copy, provenance validation, or response serialization.
- **Lock Ordering**: Acquire `WorkspaceIngestionLock` (`409 PREVIEW_BUSY` if ingestion/materialization/reconciliation/preview/future deletion holds lock) -> Stage Level 2 verified Parquet copy into `staging/prv_<id>/verified.parquet` -> Run supervised preview worker holding `.worker.lock` -> Compute response budget -> Clean `staging/prv_<id>/` (`finally`) -> Release `WorkspaceIngestionLock` (`finally`). Ordinary Part 2.3.1 metadata GET routes do **not** acquire `WorkspaceIngestionLock`. Startup reconciliation cleans orphaned `staging/prv_*` dirs unless `.worker.lock` is active.
- **Configured Defaults (`PreviewResourcePolicy`, provisional engineering bounds)**:
  `default_rows_per_page=50`, `max_rows_per_page=100`, `default_columns=20`, `max_selected_columns=50`, `max_cells_per_preview=5_000`, `max_cell_utf8_bytes=2_048`, `max_response_bytes=1_048_576`, `max_concurrent_previews=1`, `preview_deadline_seconds=15.0`, `max_offset=10_000_000`, `max_column_param_bytes=1_024`, `max_query_params_total=64`, `max_schema_columns=256`, `max_provenance_row_ranges=250_000`, `max_worker_output_bytes=2_097_152`.

## 8. Read-Only HTTP API & Security Guarantees

- **Route**: `GET /api/v1/materializations/{materialization_id}/preview`
- **Security**: Reuses `verify_metadata_read_request` (duplicate security header `400`, disallowed `Sec-Fetch-Site` `403`, untrusted `Origin` `403`, `TrustedHostMiddleware` `400`), emits `METADATA_READ_SECURITY_HEADERS` (`Cache-Control: no-store, no-cache, must-revalidate, private`, `Pragma: no-cache`, `Vary: Origin, Sec-Fetch-Site`) and server `X-Request-ID` on **both** `200 OK` and all `4xx`/`5xx` error responses.
- **Privacy & Immutability**: Never logs cell values, raw query strings, or workspace filesystem paths (`PARQUET_PREVIEW_SUCCEEDED` logs only aggregate counts/bytes/durations); creates zero DB mutations, materialization records, or persistent preview files.

## 9. Observed Sequential Resource Measurements (Windows Host, Synthetic CSVs)

Measured sequentially via isolated subprocess previews (`PreviewResourcePolicy` defaults) on the `~7.69 GiB` RAM Windows 11 host:

| Fixture / Slice | Parquet (B) | Ret Rows | Cols | Checksum+Stage (ms) | Mapping (ms) | Worker (ms) | Serialize (ms) | Total (ms) | Wire Bytes | Child Peak RSS (MiB) |
|---|---|---|---|---|---|---|---|---|---|---|
| `100` rows / `first` (0,50) | 2,184 | 50 | 6 | 30.27 | 0.05 | 2,468.0 | 4.41 | 2,537.95 | 16,544 | 50.71 |
| `100` rows / `last` (50,50) | 2,184 | 50 | 6 | 40.09 | 0.03 | 2,047.0 | 0.75 | 2,123.27 | 16,568 | 50.68 |
| `1,000` rows / `first` (0,50) | 2,184 | 50 | 6 | 32.46 | 0.02 | 2,016.0 | 0.78 | 2,075.19 | 16,545 | 50.53 |
| `1,000` rows / `late` (950,50) | 2,184 | 50 | 6 | 22.25 | 0.02 | 2,157.0 | 1.54 | 2,220.89 | 16,670 | 50.62 |
| `10,000` rows / `first` (0,50) | 2,228 | 50 | 6 | 23.51 | 0.02 | 2,125.0 | 2.21 | 2,197.18 | 16,546 | 50.68 |
| `10,000` rows / `late` (9950,50) | 2,228 | 50 | 6 | 24.60 | 0.02 | 1,969.0 | 1.77 | 2,026.91 | 16,772 | 50.81 |
| `wide_60c` / `default20` (0,50) | 19,936 | 50 | 20 | 25.14 | 0.02 | 1,907.0 | 1.16 | 1,957.32 | 24,052 | 50.93 |
| `wide_60c` / `explicit50` (0,50) | 19,936 | 50 | 50 | 40.06 | 0.03 | 2,047.0 | 3.35 | 2,127.28 | 40,162 | 51.20 |
| `long_txt` / `trunc20` (0,20) | 1,717 | 20 | 3 | 21.34 | 0.02 | 2,172.0 | 0.98 | 2,276.01 | 49,788 | 50.83 |

*Representative Low-Compressibility Observations (`uv run --locked python scripts/benchmark_previews.py`):*

| Fixture / Slice | Parquet (B) | Ret Rows | Cols | Budgeted | Checksum+Stage (ms) | Worker (ms) | Serialize (ms) | Total (ms) | Wire Bytes | Child Peak RSS (MiB) |
|---|---|---|---|---|---|---|---|---|---|---|
| `rand_2500` / `first50` | 209,672 | 50 | 8 | `false` | 16.57 | 1,204.0 | 1.12 | 1,233.52 | 24,445 | 51.15 |
| `rand_2500` / `late50` | 209,672 | 50 | 8 | `false` | 11.71 | 1,047.0 | 0.87 | 1,081.20 | 24,669 | 51.31 |
| `rand_2500` / `narrow2` | 209,672 | 50 | 2 | `false` | 20.36 | 1,046.0 | 0.65 | 1,086.57 | 16,117 | 51.05 |
| `wide_50c` / `default20` | 160,970 | 50 | 20 | `false` | 12.37 | 1,078.0 | 0.88 | 1,097.06 | 41,122 | 51.05 |
| `wide_50c` / `wide50` | 160,970 | 50 | 50 | `false` | 13.24 | 1,031.0 | 1.18 | 1,055.19 | 82,822 | 51.59 |
| `long_budget` / `budget_50` | 15,797 | 31 | 16 | `true` | 22.04 | 1,172.0 | 83.11 | 1,294.18 | 1,022,062 | 55.50 |

*Empirical note:* The ~`1.0–2.5 s` baseline and ~`51–56 MiB` child `PeakWorkingSetSize` come from spawning an isolated Python + Polars subprocess per request (not an OS hard memory cap); future performance work could consider pooling or read-only worker reuse only after preserving the strict isolation and cleanup guarantees. Level 2 SHA-256 verification scales linearly **O(canonical bytes)** with artifact size, so large multi-megabyte Parquet files will increase `Checksum+Stage` duration proportionally rather than executing in fixed constant time.

## 10. Remaining Limitations

- Child `PeakWorkingSetSize` / `ru_maxrss` is post-run observability telemetry, not an OS hard memory quota.
- Excel format/cell-type summaries remain column-level aggregates (`column_summary_only`), not per-cell provenance.
- Single-concurrency workspace locking protects ingestion, materialization, reconciliation, and previews cleanly in local single-user mode, meaning concurrent preview requests return `409 PREVIEW_BUSY`.
- Cross-platform runtime behavior on Linux and macOS remains unverified.
