# Lighthouse Secure File Ingestion Architecture (`Part 2.1`)

> **Scope notice:** `Part 2.1` establishes Lighthouse's production secure file-ingestion boundary: configurable operational limits, local mutation security, bounded streaming reception, CSV UTF-8 and bounded XLSX OOXML archive validation, immutable source snapshot storage, atomic SQLite metadata commit with `ingestion_records` idempotency tracking, and startup/idempotent crash recovery. Spreadsheet parsing (`Part 2.2`), dataset preview/listing (`Part 2.3`), deletion (`Part 2.4`), profiling/pipelines (`Phase 3+`), upload UI (`Phase 6`), and acceptance tests `DF-T001`–`DF-T015` remain **NOT IMPLEMENTED**.

## 1. Threat Model & Local-First Boundary

Local HTTP daemons on `127.0.0.1` are exposed to untrusted web pages via cross-origin/form/DNS-rebinding requests and to malformed or hostile user-supplied spreadsheets. `Part 2.1` mitigates:

- **Cross-site local mutations / CSRF / DNS rebinding**: Defended with `TrustedHostMiddleware` (`127.0.0.1`, `localhost`, `[::1]`, `::1`), empty-by-default CORS (`cors_allowed_origins=()`), strict `Origin` / `Referer` / `Sec-Fetch-Site` validation against `AppConfig.trusted_origins` (`("http://127.0.0.1:5173",)`), required custom header `X-Lighthouse-Request: 1`, and a process-scoped in-memory `secrets.token_urlsafe(32)` mutation token (`X-Lighthouse-Mutation-Token`).
- **Non-browser local CLI access caveat**: Requests without `Origin`/`Sec-Fetch-*` browser signals are accepted only when `X-Lighthouse-Client: cli` is explicitly sent alongside `X-Lighthouse-Request: 1` (and host-local callers can query `/api/v1/security/mutation-token` directly).
- **Unbounded memory/disk/CPU exhaustion**: Defended via `Request.stream()` chunked reads in `backend/src/lighthouse_engine/api/routes.py`, strict declared and actual byte caps, per-chunk idle timeout + total upload timeout, disk-free headroom checks prior to allocation and before SQLite commit, and workspace-wide single-writer locking.
- **OOXML / ZIP bomb & XML external entity attacks**: Defended without full extraction via pre-`ZipFile` End-Of-Central-Directory (EOCD) bounds inspection, member count/declared-size/actual-expanded-byte/compression-ratio/validation-time limits, forbidden nested archives/symlinks/encryption/macros/unsupported compression, and XML DOCTYPE/ENTITY plus `TargetMode="External"` `.rels` rejection in `backend/src/lighthouse_engine/infrastructure/storage/envelopes.py`.
- **Silent overwrites, orphaned staging artifacts, and DB/disk split-brain**: Defended with per-operation exclusive staging directories (`staging/ingest_<op>/`), `os.link` -> `O_CREAT | O_EXCL` bounded-chunk fallback finalization + `os.fsync`, `manifest.json` recovery markers, atomic multi-table SQLite commits, and startup/idempotent reconciliation.

## 2. Configurable Ingestion Policy (`IngestionPolicy`)

All operational limits live in the frozen, validated `IngestionPolicy` dataclass (`backend/src/lighthouse_engine/config.py`) attached to `AppConfig.ingestion_policy`:

| Policy Field | Default | Purpose / Rationale |
|---|---|---|
| `allowed_extensions` | `("csv", "xlsx")` | Restricts accepted extensions in Part 2.1 |
| `max_source_bytes` | `26_214_400` (`25 MiB`) | Fits safely within ~7.69 GiB Windows host RAM budget |
| `stream_chunk_bytes` | `262_144` (`256 KiB`) | Bounded streaming buffer size |
| `max_concurrent_ingestions` | `1` | Deterministic single-writer SQLite + local disk throughput |
| `max_upload_seconds` | `120.0` | Upper bound on total HTTP upload wall time |
| `idle_chunk_seconds` | `15.0` | Aborts stalled/slowloris upload streams |
| `max_metadata_header_bytes` | `2_048` | Prevents oversized header DoS on filename, dataset name, ID, and key |
| `max_filename_utf8_bytes` | `255` | Portable filesystem component byte limit |
| `min_free_disk_headroom_bytes` | `536_870_912` (`512 MiB`) | Preserves workspace/WAL headroom on local disk |
| `max_xlsx_entries` | `2_048` | Caps ZIP member count |
| `max_xlsx_uncompressed_bytes` | `209_715_200` (`200 MiB`) | Caps total XLSX uncompressed payload |
| `max_xlsx_member_uncompressed_bytes` | `104_857_600` (`100 MiB`) | Caps any single ZIP entry |
| `max_xlsx_central_directory_bytes` | `1_048_576` (`1 MiB`) | Bounds Central Directory parsing overhead |
| `max_xlsx_compression_ratio` | `250.0` | Flags expansion bombs above `min_ratio_check_bytes` |
| `min_ratio_check_bytes` | `1_048_576` (`1 MiB`) | Avoids false positives on legitimate tiny XML metadata |
| `max_xlsx_validation_seconds` | `15.0` | Caps CPU time spent inspecting OOXML members |
| `max_xlsx_xml_bytes` | `2_097_152` (`2 MiB`) | Caps buffered `[Content_Types].xml` / `.rels` XML checks |

## 3. HTTP Ingestion API Contract

### 3.1 Mutation Token Bootstrap (`GET /api/v1/security/mutation-token`)

- Requires `X-Lighthouse-Request: 1` and either a valid `Origin` (or `Sec-Fetch-Site: same-origin` + valid `Referer`) matching `AppConfig.trusted_origins`, OR `X-Lighthouse-Client: cli` with no browser `Sec-Fetch-*` headers.
- Returns `200 OK` (`Cache-Control: no-store, no-cache, must-revalidate, private`, `Pragma: no-cache`, `Vary: Origin, Sec-Fetch-Site`):

```json
{
  "token": "<secrets.token_urlsafe(32)>",
  "header_name": "X-Lighthouse-Mutation-Token",
  "required_header_name": "X-Lighthouse-Request",
  "required_header_value": "1"
}
```

### 3.2 Raw Source Snapshot Upload (`POST /api/v1/datasets/ingest`)

- **Body transport**: Raw binary byte stream (`Content-Type: application/octet-stream`, optional `Content-Encoding: identity`). Rejects URL query parameters (`400`), `multipart/form-data` / other content types (`415`), and compressed encodings (`415`).
- **Required headers**:
  - `X-Lighthouse-Request: 1`
  - `X-Lighthouse-Mutation-Token: <token>`
  - `X-Lighthouse-Filename: <original filename>` (plain ASCII or `UTF-8''<percent-encoded>` / RFC 5987 `filename*=UTF-8''...` capped at `255` UTF-8 bytes; rejects path separators, drive/UNC prefixes, NTFS ADS `:`, control/bidi characters, leading/trailing spaces, trailing dots, Windows reserved names `CON`/`PRN`/`AUX`/`NUL`/`COM1`–`COM9`/`LPT1`–`LPT9`, and unsupported extensions such as `.xls`, `.xlsm`, `.xlsb`, `.txt`)
  - `Idempotency-Key: <1..128 ASCII chars>` (`[A-Za-z0-9._:-]+`)
- **Optional headers**:
  - `X-Lighthouse-Dataset-Id: <ds_...>` (attaches a replacement snapshot to an existing dataset; `404` if missing)
  - `X-Lighthouse-Dataset-Name: <name>` (plain or `UTF-8''...`; defaults to validated filename stem)
  - `Content-Length` (optional; `Transfer-Encoding: chunked` supported cleanly when omitted; rejected early with `413` if declared `> max_source_bytes` or `400` if `0`/invalid)
- **Success responses**: `201 Created` on new snapshot commit (`idempotent_replay: false`), `200 OK` on identical retry replay (`idempotent_replay: true`):

```json
{
  "dataset_id": "ds_...",
  "snapshot_id": "snap_...",
  "artifact_id": "art_...",
  "dataset_name": "...",
  "original_filename": "donations.csv",
  "source_format": "csv",
  "byte_size": 1234,
  "sha256_hex": "...",
  "created_at_utc": "2026-12-08T10:13:18.195985Z",
  "ingestion_status": "accepted",
  "parsing_status": "not_parsed",
  "idempotent_replay": false
}
```

## 4. Format Envelope Validation

- **CSV (`validate_csv_envelope`)**: Reads staged bytes in `64 KiB` chunks through an incremental UTF-8 decoder (`codecs.getincrementaldecoder("utf-8")("strict")`), preserving UTF-8 BOM and all exact line endings/bytes in the stored artifact. Rejects empty payloads (`400`), OLE2 legacy binary files (`415`), NUL bytes / PE (`MZ\x90\x00`) / ZIP signatures / invalid UTF-8 sequences (`422`).
- **XLSX (`validate_xlsx_envelope`)**: Rejects empty files (`400`) and OLE2 legacy `.xls` headers (`415`), locates and validates ZIP End-Of-Central-Directory (`0x06054b50`) size and Central Directory bounds before constructing `zipfile.ZipFile`, enforces member count, time budget, Unix symlink (`0o120000`), encryption bit (`flag_bits & 0x1`), compression algorithm (`STORED` / `DEFLATED` only), case-insensitive duplicate names, traversal paths, `.vbaProject`/macro content types, nested ZIP/OLE2 signatures, `<!DOCTYPE`/`<!ENTITY` XML declarations, `TargetMode="External"` relationships, declared and streamed expanded byte totals, and compression ratios, while confirming required OOXML parts (`[Content_Types].xml`, `_rels/.rels`, `xl/workbook.xml`, `xl/worksheets/*.xml`). Raw staging bytes are never rewritten or extracted to disk.

## 5. Snapshot Identity, Finalization, Database Schema & Recovery

- **Immutable Snapshot Model**: Every accepted upload writes a fresh immutable snapshot artifact under `snapshots/<dataset_id>/<artifact_id>.<ext>` (`os.link` from staging, falling back cleanly on `EXDEV`/`EACCES`/`EPERM` such as Windows sandboxes to `os.open(..., os.O_CREAT | os.O_EXCL | os.O_WRONLY)` chunk copy + `os.fsync`). Uploading the same bytes with a **different** `Idempotency-Key` creates a distinct independent `DatasetId` / `SnapshotId` / `ArtifactId` without deduplicating across datasets.
- **Database Schema (`2a4f9d7c1b08_add_ingestion_records.py`)**: Extends [PERSISTENCE_FOUNDATION.md](PERSISTENCE_FOUNDATION.md) with `ingestion_records` (`id` `ing_...`, `idempotency_key` `UNIQUE`, `request_fingerprint` SHA-256 of `(target_dataset_id, dataset_name, original_filename, source_format, payload_sha256, byte_size)`, `dataset_id`, `snapshot_id`, `artifact_id`, `byte_size > 0`, `sha256_hex`, `created_at_utc`) with composite FK `(artifact_id, dataset_id) -> artifacts(id, dataset_id)`.
- **Atomic Publication Sequence**:
  1. Acquire per-process thread mutex + OS file lock (`staging/ingestion.lock`, `msvcrt.locking` on Windows / `fcntl.flock` on POSIX at byte offset `0`, metadata written from offset `1` via non-append `r+b`) -> concurrent conflicting callers fail fast with `409 INGESTION_BUSY` or `409 IDEMPOTENCY_CONFLICT`.
  2. Check idempotency record prior to streaming if committed -> exact fingerprint replay (`200`) or mismatch (`409 IDEMPOTENCY_CONFLICT`).
  3. Stream body into exclusive `staging/ingest_<op>/payload.<ext>` computing SHA-256 incrementally (`staging_manifest` recorded as `staging/ingest_<op>/manifest.json`).
  4. Validate disk headroom, CSV/XLSX envelope, and idempotency after payload hash is known.
  5. Finalize target file (`snapshots/<dataset_id>/<artifact_id>.<ext>`) with no-overwrite semantics, write `manifest.json` (`target_finalized`, `sqlite_committed: false`), execute single atomic SQLite transaction inserting `datasets` (or touching `updated_at_utc`), `artifacts`, `source_snapshots`, and `ingestion_records`, mark `manifest.json` `sqlite_committed: true`, and clean up the operation's `staging/ingest_<op>/` directory.
- **Startup & Idempotent Crash Recovery (`reconcile_workspace_ingestion`)**:
  - Scans only Lighthouse-owned `staging/ingest_*/manifest.json` and stale `staging/ingest_*` directories (never touching unrelated workspace files).
  - Uncommitted staging dirs (`sqlite_committed: false` and key absent from `ingestion_records`) remove any staged payload + unreferenced materialized target if written prior to commit, freeing the `Idempotency-Key` for clean retry.
  - Crash after SQLite commit but before cleanup (`sqlite_committed: true` or key present in `ingestion_records`): ensures the final `snapshots/...` artifact exists (promoting from staging if needed), cleans staging, and removes nothing committed.
  - Verifies SHA-256 and byte sizes of committed `SOURCE_SNAPSHOT` artifacts (`GET /api/v1/health/ready` reports `workspace: "error"` and `503` if startup integrity or committed snapshot presence fails).

## 6. Verification Commands

From `backend/`:

```powershell
uv lock --check
uv sync --locked
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy
uv run --locked pytest -q
```
