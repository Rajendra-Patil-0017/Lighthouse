# Lighthouse Dataset Management & Metadata Registry (`Part 2.3.1`)

> **Scope notice:** `Part 2.3.1` implements Lighthouse's read-only dataset registry, source snapshot history, connector materialization history, ordered registered schema retrieval, explicit version/integrity semantics, and O(1) SQLite metadata queries. Tabular Parquet row previews (`Part 2.3.2`), dataset deletion (`Part 2.4`), profiling/cleaning/transformations (`Phase 3`), pipeline execution (`Phase 4+`), upload/preview UI (`Phase 6`, gated on `0/10` outreach), and acceptance tests `DF-T001`–`DF-T015` remain **NOT IMPLEMENTED**.

## 1. Existing Persistence Foundation & Why No Migration Was Added

Part 2.3.1 reuses the schema established across migrations `6e11cee40bf5` -> `2a4f9d7c1b08` -> `8b3c1e9f4a12` (`backend/migrations/`):

- `datasets` — Logical dataset identity (`id`, `name`, `created_at_utc`, `updated_at_utc`).
- `artifacts` — Owned workspace artifact descriptors (`id`, `dataset_id`, `category`, `relative_path`, `sha256_hex`, `byte_size`, `created_at_utc`).
- `source_snapshots` — Immutable original uploads (`id`, `dataset_id`, composite same-dataset FK `source_artifact_id`, `original_filename`, `source_format`, `sha256_hex`, `byte_size`, `created_at_utc`). Indexed by `ix_source_snapshots_dataset_created(dataset_id, created_at_utc)`.
- `connector_materializations` — Versioned connector extraction attempts (`id`, `dataset_id`, `source_snapshot_id`, `source_artifact_id`, `source_sha256_hex`, `derived_artifact_id`, `derived_sha256_hex`, `derived_byte_size`, `connector_version`, `canonical_version`, `source_format`, `config_fingerprint`, `schema_fingerprint`, `config_json`, `schema_json`, `provenance_json`, `diagnostics_json`, `row_count`, `column_count`, `status`, `error_code`, `created_at_utc`, `completed_at_utc`). Indexed by `ix_materializations_snapshot_created(source_snapshot_id, created_at_utc)` and partial unique index `uq_materializations_succeeded_identity`.

Because `ix_source_snapshots_dataset_created` and `ix_materializations_snapshot_created` already index parent-scoped history scans, Part 2.3.1 applies **Ponytail** and adds no speculative Alembic migration or redundant columns.

## 2. Explicit Version & Status Semantics

To prevent workflows or users from confusing imported raw files with historical succeeded connector outputs, metadata responses keep five identities distinct:

1. **Logical Dataset** (`dataset_id`, `name`) — Container across zero or more uploaded source snapshots.
2. **Source Snapshot** (`snapshot_id`, `source_artifact_id`, `sha256_hex`, `original_filename`, `source_format`) — Exact immutable bytes uploaded at a point in time.
3. **Connector Configuration** (`connector_version`, `config_fingerprint`) — Deterministic SHA-256 hash over normalized connector extraction options. Multiple configs may target the same `snapshot_id`.
4. **Materialization Attempt & Derived Artifact** (`materialization_id`, `derived_artifact_id`, `derived_sha256_hex`, `status`) — One recorded attempt (`succeeded` or `failed`) producing at most one canonical Parquet output (`ArtifactCategory.CANONICAL_DATASET`).
5. **Canonical Schema & Representation** (`canonical_version`, `schema_fingerprint`, ordered `columns`) — Canonical nullable `String` table structure recorded at materialization time.

### Latest Source vs. Latest Successful Materialization

On `GET /api/v1/datasets` and `GET /api/v1/datasets/{dataset_id}`:

- `latest_source_snapshot` identifies the newest imported source snapshot ordered by `(created_at_utc DESC, id DESC)`.
- `latest_source_processing_status` reports the state of *that newest source snapshot*: `"not_materialized"` (uploaded, zero attempts), `"materialized"` (latest attempt on that snapshot succeeded), `"failed"` (latest attempt on that snapshot failed), or `"unavailable"` (internal inconsistency).
- `latest_successful_materialization` (when present) includes `"selection_basis": "most_recent_successful_by_created_at_desc"` and `"matches_latest_source": bool`. If a newer snapshot `v2` was uploaded but not materialized or failed materialization, `latest_source_processing_status` reflects `v2` while `latest_successful_materialization` still points to prior `v1` with `matches_latest_source: false`. It is **never** presented as a user-approved production output (`Phase 4+`).

### Separation of Processing Outcome vs. Artifact Integrity

`ProcessingStatus` (what the connector did) is strictly separate from `ArtifactIntegrityStatus` + `IntegrityVerificationLevel` (what filesystem verification actually checked):

| Endpoint Scope | `integrity_check_level` | Behavior |
|---|---|---|
| Registry & history lists (`/datasets`, `/snapshots`, `/materializations`) | `"none"` (`integrity_status = "not_checked"`) | Zero disk `stat()` or SHA-256 reads; database metadata only. |
| Single-entity details (`/datasets/{id}`, `/source-snapshots/{id}`, `/materializations/{id}`) | `"level_1_presence"` | Runs `inspect_artifact_level1_presence()` checking regular file presence, symlink/junction exclusion, exact `byte_size`, and metadata parity (`"presence_verified"`, `"missing"`, `"size_mismatch"`, `"invalid_metadata"`). Does **not** compute SHA-256 on disk. |
| Parquet preview / Connector parsing (Part 2.2 / future Part 2.3.2) | `"level_2_checksum"` | Full streaming SHA-256 hash over one verified open handle (`open_verified_source_snapshot` / derived helper). |

## 3. Keyset Pagination & Bounded Query Design

- **Parameters**: `limit` (optional int `1..100`, default `25`), `sort` (default `"created_desc"`), `cursor` (optional base64url JSON v1 token, max length `1024`), and `status` (`"succeeded"` or `"failed"` on `/source-snapshots/{snapshot_id}/materializations`). Unknown query parameters raise `400 INVALID_INPUT`.
- **Cursor Integrity & Binding**: `encode_pagination_cursor` / `decode_pagination_cursor` (`domain/metadata.py`) encode `{"v": 1, "c": collection, "p": parent_id, "s": "created_desc", "ts": iso_utc, "id": record_id, ["f": status_filter]}` and strictly reject malformed tokens, oversized strings, tampered timestamps/IDs, cross-collection tokens, cross-parent tokens, or mismatched `status` filters (`400 INVALID_INPUT`).
- **Tied Timestamps & Concurrent Inserts**: Ordering uses `(created_at_utc DESC, id DESC)` with SQLAlchemy column expressions binding UTC timestamps identically to `UtcDateTime`. Identical timestamps paginate deterministically without skipping/duplicating rows, and newer rows inserted mid-pagination do not shift already-seen older pages.
- **Constant O(1) SQL Execution (`infrastructure/database/queries.py`)**:
  - `list_datasets_page_tx` fetches datasets (`<= 101` rows) plus 3 batched SQLite window-function queries (`row_number() OVER (...)` + `count() OVER (...)`), keeping total SQL queries constant (`<= 4`) regardless of `N`.
  - `list_dataset_snapshots_page_tx` executes parent existence lookup + keyset slice + 2 batched materialization window queries (`<= 4` SQL queries).
  - `list_snapshot_materializations_page_tx` executes snapshot lookup + keyset slice (`2` SQL queries).
  - List queries project `MaterializationSummaryRow`, explicitly **omitting** `config_json`, `schema_json`, and `provenance_json`.

## 4. Strict Persisted JSON Parsing & Bounding

Stored JSON metadata in `application/datasets.py` is strictly re-validated and bounded on read (without ever reading raw cell payloads from CSV/XLSX/Parquet):

- Invalid or malformed persisted `diagnostics_json`, `config_json`, `schema_json`, or `provenance_json` raises `422 DATA_INTEGRITY` (`DataIntegrityError`) rather than falling back to defaults.
- Requesting `/schema` on a `"failed"` materialization raises `409 STATE_CONFLICT` (`StateConflictError`), and requesting a nonexistent ID raises `404 RESOURCE_NOT_FOUND`.
- Detail/schema bounds mirror ingestion/connector limits (`MAX_DIAGNOSTIC_ITEMS = 32`, `MAX_PROVENANCE_COLUMNS = 256`, `MAX_PROVENANCE_ROW_RANGES = 256`, `MAX_FORMAT_ENTRIES_PER_COLUMN = 16`).
- Registered schemas explicitly tag `"schema_source": "registered_metadata"`, `"nullability_policy": "all_nullable_string"`, and provenance explicitly tags `"provenance_granularity": "column_summary_only"` when column summaries are present.

## 5. Read-Only API Endpoints (`/api/v1`)

| Method | Path | Success | Integrity Level | Purpose |
|---|---|---|---|---|
| `GET` | `/api/v1/datasets` | `200 OK` | `none` | Paginated dataset registry (`DatasetRegistryResponse`). |
| `GET` | `/api/v1/datasets/{dataset_id}` | `200 OK` | `level_1_presence` | Dataset detail + latest source vs. latest succeeded (`DatasetDetailResponse`). |
| `GET` | `/api/v1/datasets/{dataset_id}/snapshots` | `200 OK` | `none` | Paginated immutable source snapshot history (`SnapshotHistoryResponse`). |
| `GET` | `/api/v1/source-snapshots/{snapshot_id}` | `200 OK` | `level_1_presence` | Single source snapshot detail & attempt tallies (`SnapshotDetailResponse`). |
| `GET` | `/api/v1/source-snapshots/{snapshot_id}/materializations` | `200 OK` | `none` | Paginated materialization attempts, optional `status` filter (`MaterializationHistoryResponse`). |
| `GET` | `/api/v1/materializations/{materialization_id}` | `200 OK` | `level_1_presence` | Full config/diagnostics/column-provenance detail (`MaterializationDetailResponse`). |
| `GET` | `/api/v1/materializations/{materialization_id}/schema` | `200 OK` | `level_1_presence` | Ordered canonical column list & schema fingerprint (`RegisteredSchemaResponse`). |

*Example response snippet (`GET /api/v1/datasets/{dataset_id}`):*

```json
{
  "dataset_id": "ds_example001",
  "name": "donations_dataset",
  "snapshot_count": 2,
  "successful_materialization_count": 1,
  "latest_source_processing_status": "failed",
  "latest_source_integrity_status": "presence_verified",
  "latest_source_integrity_level": "level_1_presence",
  "latest_successful_materialization": {
    "materialization_id": "mat_example001",
    "source_snapshot_id": "snap_example001",
    "matches_latest_source": false,
    "selection_basis": "most_recent_successful_by_created_at_desc"
  },
  "latest_successful_integrity_status": "presence_verified",
  "latest_successful_integrity_level": "level_1_presence"
}
```

## 6. Privacy, Read Security & Read-Only Invariance

- **Origin & Cache Protection (`verify_metadata_read_request`, `METADATA_READ_SECURITY_HEADERS`)**: Rejects duplicate `Origin`/`Referer`/`Sec-Fetch-*` headers (`400`), rejects browser `Sec-Fetch-Site` outside `{"same-origin", "none"}` (`403`), and rejects `Origin` headers outside `AppConfig.trusted_origins` (`403`), while permitting normal local UI/same-origin/non-browser CLI calls. All metadata responses return `Cache-Control: no-store, no-cache, must-revalidate, private`, `Pragma: no-cache`, `Vary: Origin, Sec-Fetch-Site`, and a server-generated `X-Request-ID`.
- **No Raw Data Leakage**: Responses and logs never expose spreadsheet row values, workspace filesystem roots, or mutation tokens. Local request middleware logs only `route_template` (avoiding raw cursor tokens or query strings in URLs); running Uvicorn without `--no-access-log` or inspecting upstream reverse-proxy logs remains an operational logging risk documented here honestly.
- **Lock Non-Interference**: All seven metadata GET endpoints run inside read-only SQLite transactions and never acquire `WorkspaceIngestionLock`, remaining available even while an ingestion or materialization lock is held.

## 7. Known Limitations & Downstream Contracts (`Parts 2.3.2` & `2.4`)

- **Known Part 2.3.1 limitations**:
  - Column-level Excel cell-type and number-format provenance reports summary counts/samples per column (`column_summary_only`), not per-cell provenance.
  - Full-text search, arbitrary sorting, disk SHA-256 verification on list endpoints, tabular row previews (`Part 2.3.2`), and dataset deletion (`Part 2.4`) are intentionally omitted.
  - Runtime HTTP verification was conducted on Windows (`Python 3.12.16` / SQLite WAL); Linux and macOS runtime verification remains pending.
- **Part 2.3.2 & 2.3.3 (Bounded Data Preview Engine & Integration — Implemented)**:
  - Exposed via `GET /api/v1/materializations/{materialization_id}/preview` (see [DATA_PREVIEWS.md](DATA_PREVIEWS.md)); preserves all Part 2.3.1 endpoints unchanged while using `stage_verified_canonical_artifact()` Level 2 checksum verification and authoritative un-truncated `provenance_json` mappings, end-to-end Chrome/Vite verification (`frontend/scripts/verify_dataset_management_live.mjs`), and combined worker IPC + `1 MiB` HTTP budget coordination.
- **Part 2.4 (Dataset Deletion Lifecycle) — `Part 2.4.1` Implemented (pending review); `2.4.2–2.4.3` Not Started**:
  - See [DATASET_DELETION.md](DATASET_DELETION.md) for the Part 2.4.1 non-destructive dependency discovery, Level 1 artifact ownership inspection, deterministic plan fingerprinting, and expiring HMAC confirmation-token API (`GET /datasets/{dataset_id}/deletion-plan`, `POST /datasets/{dataset_id}/deletion-authorization`), plus the Part 2.4.2 12-step crash-safe deletion & recovery journal execution contract.
  - **Dataset ownership & foreign keys**: SQLite constraints (`ON DELETE RESTRICT` across `artifacts`, `source_snapshots`, `ingestion_records`, and both succeeded/failed `connector_materializations`) prevent accidental orphan deletion; Part 2.4.2 deletion transactions must remove dependent records in explicit dependency order (materializations -> ingestion records -> source snapshots -> artifacts -> dataset) within one SQLite transaction.
  - **Source & canonical artifacts**: Part 2.4.2 must locate and unlink all owned files (`snapshots/<dataset_id>/*`, `outputs/<dataset_id>/*`, and other verified dataset-owned categories) strictly via containment-validated paths, tolerating already-missing/damaged files without failing cleanup while preserving unrelated datasets.
  - **Active workers & staging recovery**: Acquisitions use `WorkspaceIngestionLock` so planning and future deletions cannot race active ingestion, connector discovery/materialization, startup reconciliation, or active `preview` subprocesses.
  - **Privacy & honesty per [TD-009](../TECHNICAL_DECISIONS.md#decision-9--deletion-and-privacy)**: Must purge filenames, cell-derived metadata, provenance, and configs completely, retaining only minimal non-sensitive deletion audit metadata and explicitly not claiming forensic SSD/WAL block erasure.
