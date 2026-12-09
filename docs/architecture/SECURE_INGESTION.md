# Lighthouse Secure File Ingestion Architecture (`Part 2.1` + `Part 2.1.1`)

> **Scope notice:** `Parts 2.1–2.1.1` establish and harden Lighthouse's production secure file-ingestion boundary: configurable operational limits, local mutation security, bounded streaming reception, CSV UTF-8 and encoding-aware Expat + semantic XLSX OOXML archive validation, immutable source snapshot storage, atomic SQLite metadata commit with `ingestion_records` idempotency tracking, two-level artifact integrity boundaries (readiness presence vs. open verified-handle consumption), ambiguous-commit conservative preservation, cooperative async cancellation lock lifetimes, and startup/idempotent crash recovery. Preservation-first canonical CSV/XLSX parsing (`Part 2.2`, see [DATA_CONNECTORS.md](DATA_CONNECTORS.md)) is now implemented; dataset preview/listing (`Part 2.3`), deletion (`Part 2.4`), profiling/pipelines (`Phase 3+`), upload UI (`Phase 6`), and acceptance tests `DF-T001`–`DF-T015` remain **NOT IMPLEMENTED**.

## 1. Threat Model & Local-First Boundary

Local HTTP daemons on `127.0.0.1` are exposed to untrusted web pages via cross-origin/form/DNS-rebinding requests and to malformed or hostile user-supplied spreadsheets. `Part 2.1` mitigates:

- **Cross-site local mutations / CSRF / DNS rebinding**: Defended with `TrustedHostMiddleware` (`127.0.0.1`, `localhost`, `[::1]`, `::1`), empty-by-default CORS (`cors_allowed_origins=()`), strict `Origin` / `Referer` / `Sec-Fetch-Site` validation against `AppConfig.trusted_origins` (`("http://127.0.0.1:5173",)`), required custom header `X-Lighthouse-Request: 1`, duplicate-header rejection (`Origin`, `Referer`, `Sec-Fetch-Site`, `Sec-Fetch-Mode`, etc.), and a process-scoped in-memory `secrets.token_urlsafe(32)` mutation token (`X-Lighthouse-Mutation-Token`, compared via `hmac.compare_digest` and rotated on every process start).
- **Non-browser local CLI access & OS-account boundary**: Requests without `Origin`/`Sec-Fetch-*` browser signals are accepted only when `X-Lighthouse-Client: cli` is explicitly sent alongside `X-Lighthouse-Request: 1`. By design (local-first single-user no-login architecture), this defends browser boundaries and does **not** authenticate or block malicious native OS processes running under the same user account.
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
| `max_xlsx_compression_ratio` | `250.0` (`float \| None`) | Flags extreme compression bombs above `min_ratio_check_bytes`; set `None` if valid repetitive sheets exceed `250:1` inside absolute byte limits |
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
- **XLSX (`validate_xlsx_envelope`)**:
  - **Pre-`ZipFile` EOCD & ZIP64 preflight (`_inspect_zip_eocd_bounds`)**: Rejects empty payloads (`400`) and OLE2 legacy `.xls` magic (`415`), validates ZIP EOCD (`PK\x05\x06`), rejects multi-disk/spanned archives, parses Zip64 EOCD Locator (`PK\x06\x07`) + Zip64 EOCD (`PK\x06\x06`) whenever sentinel values (`0xFFFF` / `0xFFFFFFFF`) appear, and enforces `max_xlsx_entries` and `max_xlsx_central_directory_bytes` before constructing `zipfile.ZipFile`.
  - **Archive member safety**: Enforces member count, cooperative deadline (`max_xlsx_validation_seconds = 15.0` plus cooperative `cancel_event`, meaning cancellation breaks at entry/chunk boundaries rather than forcibly killing a C decompression call), Unix symlink (`0o120000`), encryption flag (`flag_bits & 0x1`), compression algorithm (`STORED` / `DEFLATED` only), case-insensitive duplicate paths, traversal/backslash paths, `.vbaProject`/macro/ActiveX/OLE prefixes and content types, nested archive/executable extensions, and magic-byte inspection (`ZIP_LOCAL_HEADER`, `OLE2_MAGIC`, `MZ\x90\x00`, `\x7fELF`) plus bounded expansion limits (`100 MiB` per member, `200 MiB` cumulative, configurable `250:1` ratio above `1 MiB`).
  - **Hardened Expat XML policy (`xml.parsers.expat`)**: Replaces naive byte-string scanning with an encoding-aware `xml.parsers.expat` parser registering `XmlDeclHandler` (allowlisting `utf-8`, `utf-16`, `utf-16le`, `utf-16be`, `us-ascii`, `ascii`), forbidding `StartDoctypeDeclHandler`, `EntityDeclHandler`, `UnparsedEntityDeclHandler`, `NotationDeclHandler`, `ElementDeclHandler`, `AttlistDeclHandler`, and `ExternalEntityRefHandler` (blocking DTDs/entities across UTF-8, UTF-8 BOM, UTF-16LE, UTF-16BE, and arbitrarily large comment prefixes), and capping element nesting depth (`MAX_XML_DEPTH = 64`). Applied in buffered mode (`max_xlsx_xml_bytes = 2 MiB`) to package descriptors and incrementally (zero DOM retention) to every `.xml`/`.rels` member stream.
  - **Semantic OOXML workbook subset**: Validates `[Content_Types].xml` (`<Types>`), all `*.rels` (`<Relationships>` rejecting `TargetMode="External"`, URI schemes, backslashes, and root-escaping targets), traverses `_rels/.rels` `officeDocument` to locate the workbook part (verified against `SpreadsheetML` main workbook content types without macro support), parses `<workbook>` sheet `r:id`s, and verifies workbook `.rels` resolves at least one existing worksheet `.xml` member inside the archive. Raw staging bytes are never rewritten or extracted to disk.

## 5. Snapshot Identity, Finalization, Database Schema & Recovery

- **Immutable Snapshot Model**: Every accepted upload writes a fresh immutable snapshot artifact under `snapshots/<dataset_id>/<artifact_id>.<ext>` (`os.link` from staging, falling back cleanly on `EXDEV`/`EACCES`/`EPERM` such as Windows sandboxes to `os.open(..., os.O_CREAT | os.O_EXCL | os.O_WRONLY)` chunk copy + `os.fsync`). Uploading the same bytes with a **different** `Idempotency-Key` creates a distinct independent `DatasetId` / `SnapshotId` / `ArtifactId` without deduplicating across datasets.
- **Two-Level Integrity Boundary (`Part 2.1.1`)**:
  - **Level 1 (`inspect_committed_snapshot_presence`)**: Lightweight check used by `GET /api/v1/health/ready` verifying `(snapshot, artifact)` DB parity (`category == "source_snapshot"`, `dataset_id`, `sha256_hex`, `byte_size`), symlink/junction containment (`resolve_contained_path` also rejects dangling symlinks), regular-file presence, and exact byte size without scanning the whole workspace with SHA-256 on every health probe.
  - **Level 2 (`open_verified_source_snapshot` + `open_verified_file_handle`)**: Reusable context-managed boundary prepared for `Part 2.2` connectors that verifies SQLite dataset/snapshot/artifact ownership and checksum parity, opens a single descriptor (`O_RDONLY`, `O_NOFOLLOW` when supported), validates `S_ISREG` and full streaming SHA-256 + byte size over that already-open handle, and rewinds to offset `0` before yielding without a close/reopen TOCTOU race.
- **Atomic Publication, Ambiguous Commit & Async Cancellation Sequence**:
  1. Acquire per-process thread mutex + OS advisory lock (`staging/.ingest.lock`, `msvcrt.locking` at byte offset `0` on Windows / `fcntl.flock` on POSIX, metadata written from offset `1` via non-append `r+b`; lock file is never unlinked while in use). Concurrent callers fail fast with `409 INGESTION_BUSY` or `409 IDEMPOTENCY_CONFLICT`.
  2. Stream body into exclusive `staging/ingest_<op>/payload.<ext>` computing incremental SHA-256 and `byte_size`, checking disk headroom periodically, then sync/close stage.
  3. Compute `request_fingerprint` and check `ingestion_records` (`lookup_ingestion_and_dataset_tx`). On exact fingerprint match, verify committed `ArtifactRecord` parity + on-disk `verify_file_integrity()` before returning `200 OK` (`422 DATA_INTEGRITY` if missing or corrupted); on mismatch, fail with `409 IDEMPOTENCY_CONFLICT`.
  4. Validate CSV/XLSX envelope, write `staging/ingest_<op>/manifest.json`, finalize `snapshots/<dataset_id>/<artifact_id>.<ext>` (`os.link` -> `O_CREAT | O_EXCL` copy fallback + `os.fsync`; incomplete fallback files on write/`fsync`/post-write check error are unlinked immediately), and run atomic SQLite transaction (`datasets`, `artifacts`, `source_snapshots`, `ingestion_records`).
  5. If `commit_ingestion_bundle_tx` raises ambiguously after entry, open a fresh SQLite lookup (`lookup_committed_artifact_tx`) before ever deleting finalized files: if committed, clean staging safely; if lookup itself fails, preserve artifact and manifest conservatively (`preserve_artifact_on_ambiguous_commit`).
  6. In `execute_ingestion_from_async_stream`, cancellation (`asyncio.CancelledError`) signals `cancel_event` and waits for `worker_done` (OS thread exit) before calling `rollback_uncommitted_files()` or releasing `WorkspaceIngestionLock`.
- **Startup & Idempotent Crash Recovery (`reconcile_workspace_ingestion`)**:
  - Scans only Lighthouse-owned `staging/ingest_*` directories (skipping symlinks/junctions and leaving unrelated files untouched). Note: `WAL` + `synchronous=FULL` + exclusive writes protect across abrupt process crashes (`os._exit`), which is distinct from hardware write-cache power-loss durability; filesystem and SQLite operations are coordinated via manifests rather than a single cross-system atomic transaction.
  - Uncommitted staging dirs (key absent from `ingestion_records` and not committed) remove staged payloads + unreferenced target files, freeing the `Idempotency-Key` for clean retry; committed entries verify intact SHA-256 and remove staging remnants cleanly. Startup failure sets `workspace: "error"` (`503` on `/api/v1/health/ready`) without destroying evidence.
  - **Future deletion/retention requirement (`Part 2.4`)**: Dataset deletion workflows must retain/purge `ingestion_records` coherently with `ON DELETE RESTRICT` foreign keys so deleted keys cannot silently replay vanished snapshots.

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

From `frontend/`:

```powershell
node scripts\verify_ingestion_live.mjs
```
