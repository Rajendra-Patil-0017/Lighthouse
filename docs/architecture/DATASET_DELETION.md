# Lighthouse Dataset Deletion Architecture (`Part 2.4.1` Planning & `Part 2.4.2` Execution)

> **Scope notice:** Lighthouse implements deletion planning/authorization (`Part 2.4.1`), crash-safe execution and startup recovery (`Part 2.4.2`), and integration acceptance (`Part 2.4.3`, GO WITH WARNINGS because real-POSIX abrupt hard-link interruption remains platform-unexecuted).

---

## 1. Safety & Scope Principles

1. **Non-destructive Part 2.4.1 guarantee**: Generating plans or issuing confirmation tokens never removes, relocates, truncates, or mutates SQLite metadata rows or workspace artifact files.
2. **Explicit human confirmation**: Issuing a confirmation token requires `explicit_confirmation: true` over verified local mutation security headers and an exact match against the live computed `plan_fingerprint`.
3. **Level 1 planning without full-file hashing**: Planning uses bounded SQLite queries plus Level 1 filesystem safety/presence inspection (`os.lstat`, path containment, junction/symlink checks, object type, `st_nlink`), never computing full SHA-256 hashes over multi-megabyte data files.
4. **Separate non-interference**: Read-only `/api/v1/health` and `/api/v1/datasets` remain non-blocking, while deletion planning and authorization acquire `WorkspaceIngestionLock` only for the duration of consistent inspection and release it immediately afterward (never held across user think time).

---

## 2. Authoritative SQLite Dependency Graph & Deletion Order

SQLite enforces `PRAGMA foreign_keys = ON` with `ON DELETE RESTRICT` and composite same-dataset foreign keys across all persisted Part 1.3–2.2 tables (base deletion journal head `c4e9a1f2b803`, following `8b3c1e9f4a12`):

```mermaid
flowchart TD
    M["connector_materializations<br/>(succeeded & failed)"] -->|RESTRICT / derived same-dataset FK| A["artifacts<br/>(all categories)"]
    M -->|RESTRICT| S["source_snapshots"]
    I["ingestion_records"] -->|RESTRICT / same-dataset FK| A
    I -->|RESTRICT| S
    S -->|RESTRICT / same-dataset FK| A
    S -->|RESTRICT| D["datasets (root)"]
    I -->|RESTRICT| D
    M -->|RESTRICT| D
    A -->|RESTRICT| D
```

`discover_dataset_deletion_dependencies_tx()` discovers all dependencies bound by `DeletionPlanningPolicy.max_dependency_records` (`10,000` default) and rejects overflow with `409 DELETION_BLOCKED` rather than building an incomplete plan:

1. `connector_materializations` (both `succeeded` and `failed`, omitting large `config_json`/`schema_json`/`provenance_json`/`diagnostics_json` blobs during planning)
2. `ingestion_records`
3. `source_snapshots`
4. `artifacts` across all registered `ArtifactCategory` values (`source_snapshot`, `canonical_dataset`, and reserved categories `processed_output`, `quarantine`, `staging`, `orphan`, `preview`)
5. `datasets` root row

Cross-dataset FK corruption (e.g., another dataset's materialization or snapshot referencing an artifact of the target dataset) or broken metadata references are flagged immediately as `BLOCKER` issues. Same-content artifacts (`sha256_hex` match in another dataset with distinct `dataset_id`, `artifact_id`, and `relative_path`) are counted for visibility (`same_content_other_dataset_artifact_count`) and **never** block deletion or create plan staleness.

---

## 3. Artifact Ownership & Level 1 Safety Classification

`inspect_deletion_artifacts_safety()` evaluates every discovered artifact row without reading file contents:

| Status | Eligibility Effect | Condition |
|---|---|---|
| `present` | Eligible | Valid owned category subtree (`snapshots/<dataset_id>/...`, `outputs/<dataset_id>/canonical/...`, etc.), contained, `S_ISREG`, `st_nlink == 1`, `st_size == byte_size`. |
| `missing` | `eligible_with_warnings` | File missing on disk with clean metadata & safe parent directories (`ARTIFACT_MISSING`). |
| `size_mismatch` | `eligible_with_warnings` | Safe regular file with `st_nlink == 1` whose `st_size != byte_size` (`ARTIFACT_SIZE_MISMATCH`). |
| `inaccessible` | `blocked` | `PermissionError` or `OSError` inspecting directories or `os.lstat`. |
| `unsafe_ownership` | `blocked` | Cross-dataset `dataset_id`, wrong subdirectory for category, NTFS/APFS case collision, or `st_nlink > 1` (hard-link collision). |
| `unsafe_path` | `blocked` | Path traversal, NUL/drive/reserved segment, symlink, or directory junction anywhere in path. |
| `unsupported_object` | `blocked` | Existing target is a directory, non-directory parent, FIFO, socket, or special device instead of a regular file. |
| `duplicate_location` | `blocked` | Multiple registered artifact rows normalize to the same canonical relative path. |
| `unsupported_category` | `blocked` | Artifact category string is outside `ArtifactCategory`. |

If an artifact uses a `RESERVED_FUTURE_CATEGORIES` category (`processed_output`, `quarantine`, `staging`, `orphan`, `preview`), deletion remains allowed (if path/ownership checks pass) with an explicit `RESERVED_CATEGORY_ARTIFACT` warning.

**Byte reporting honesty**: Plans report `registered_artifact_bytes` vs `observed_file_bytes` and explicitly return `reclaimable_storage_guarantee: "not_guaranteed"` because OS filesystems, SQLite WAL files, sparse files, and filesystem block allocation cannot be guaranteed to reclaim exact physical bytes immediately.

---

## 4. Deterministic Plan Fingerprinting & Stale Detection

`compute_deletion_plan_fingerprint()` produces a lowercase 64-character SHA-256 hex digest over sorted canonical JSON containing:

- `plan_version`, `dataset_id`, `dataset_name`, `dataset_created_at_utc`, `dataset_updated_at_utc`
- Sorted dependency IDs (`source_snapshot_ids`, `ingestion_record_ids`, `succeeded_materialization_ids`, `failed_materialization_ids`)
- Per-artifact tuples (`artifact_id`, `dataset_id`, `category`, `relative_path`, `sha256_hex`, `registered_byte_size`, `observed_byte_size`, `safety_status`, `detail_code`)
- Computed `eligibility`, sorted `warnings`, and sorted `blockers`

Volatile request fields (`generated_at_utc`, `request_id`, confirmation token nonce, server secret, and unrelated datasets' copy counts) are **excluded**. Any dataset rename, new snapshot, new or failed materialization, missing/resized file, or ownership/path change modifies `plan_fingerprint` and rejects stale authorizations with `409 STALE_DELETION_PLAN`.

---

## 5. Expiring Confirmation-Token Contract & Limitations

Tokens use URL-safe format `lhdel1.<payload_b64url>.<sig_b64url>` signed with HMAC-SHA256 over a process-scoped `AppConfig.deletion_policy.signing_secret_bytes` (`32` bytes default in `app.state.deletion_signing_secret`):

- **Claims**: `v` (`1`), `purpose` (`"dataset_deletion"`), `dataset_id`, `plan_fingerprint`, `iat` (UTC epoch seconds), `exp` (`iat + 600` by default via `DeletionPlanningPolicy.confirmation_token_ttl_seconds`), and random nonce (`jti`).
- **Verification**: `verify_deletion_confirmation_token()` checks length (`<= max_confirmation_token_length`), strict ASCII prefix/segment structure, constant-time `hmac.compare_digest` signature & fingerprint/dataset matching, exact `purpose`/`v`, and clock expiry (`now_epoch >= exp` rejected with `403 INVALID_DELETION_AUTHORIZATION`).
- **Documented Part 2.4.1 limitations**:
  - Signing secrets are process-local in memory (`app.state.deletion_signing_secret`), so server restarts invalidate previously issued confirmation tokens intentionally.

---

## 6. Part 2.4.2 Crash-Safe Execution Journal

Alembic head `d7f1a2b3c4d5` adds exact complete-token replay protection. It follows deletion journal revision `c4e9a1f2b803` and adds:

- `deletion_operations`: operation identity, target dataset identity, plan fingerprint, hashed nonce consumption identity, state, eligibility, staging path, expected/deleted counts, commit phase, timestamps, and minimized completion fields.
- `deletion_operation_artifacts`: bounded original/staging path mapping, byte size, initial safety status, file identity, and transfer state.

The nonce is stored only as SHA-256. SQLite enforces unique nonce consumption and at most one active operation per dataset. Downgrade is rejected while incomplete or recovery-blocked operations exist.

The complete confirmation-token string is stored only as SHA-256. This digest enables exact replay recognition after process restart and signing-secret replacement. It does not store the raw token or signing secret. Modified, malformed, or differently signed tokens are rejected unless they exactly match a previously authenticated consumed-token digest or valid nonce replay path.

## 7. Execution State Machine

The implementation validates:

`authorized -> staging -> staged -> metadata_committed -> purging -> completed`

Pre-commit interruption uses `rollback_pending -> rolled_back`; unsafe recovery uses `recovery_blocked`. The journal transition to `metadata_committed=true/status=metadata_committed` occurs in the same SQLite transaction that removes materializations, ingestions, snapshots, artifacts, and the dataset root row.

## 8. Replay, Staging, and Recovery

Execution revalidates the live plan under `WorkspaceIngestionLock`, verifies the HMAC token, and atomically consumes the nonce in SQLite. Repeated execution with an existing nonce returns the existing receipt/status and never starts a second operation. Restart recovery does not require the original process-local signing secret.

Artifact moves use `staging/del_<operation_id>/artifacts/<artifact_id>.art`. Destinations are exclusive and verified for containment and file identity. Windows uses non-replacing `os.rename`; POSIX uses a same-filesystem `os.link`/`os.unlink` sequence and verifies identity.

Before metadata commit, failures restore staged owned files exactly; conflicts or unresolved restoration move the journal to `recovery_blocked` and preserve staged data. After commit, startup and request recovery purge only the journal's explicit inventory and remove the empty operation directory. Unknown `del_*` directories are reported but never deleted blindly.

POSIX recovery additionally recognizes the interrupt window after `os.link()` succeeds but before source `os.unlink()` completes. Recovery is allowed only while the operation is durably pre-commit, both locations are contained regular files, both reference the exact recorded device/inode and registered byte size, `st_nlink == 2`, and no unexpected third link exists. Recovery removes only the staging duplicate and preserves the original path. Different identities, extra hard links, replacements, committed metadata, or uncertain journal state remain blocked.

## 9. HTTP Contracts and Privacy

`POST /api/v1/datasets/{dataset_id}/deletion-execution` accepts a strict plan fingerprint, confirmation token, and explicit confirmation. Successful completion is `200`; durable pending/recovery states use `202`. `GET /api/v1/deletion-operations/{operation_id}` returns a path-free status/receipt.

Completed receipts retain only operation identity, target binding, state/count/timestamp fields needed for status and replay. Per-artifact inventory and original/staging paths are minimized after completion. Logs exclude tokens, signing secrets, dataset names, filenames, and workspace paths. No secure-erasure guarantee is made.
  - Because `Part 2.4.1` has no persistent deletion journal yet, tokens are bounded by short TTL and live plan revalidation, not single-use nonce consumption in SQLite (`Part 2.4.2` will consume `jti` atomically when transitioning a deletion journal record to executing).

---

## 6. HTTP API Endpoints & Security Boundaries (`/api/v1`)

| Method | Path | Protection | Success | Notes |
|---|---|---|---|---|
| `GET` | `/api/v1/datasets/{dataset_id}/deletion-plan` | `verify_metadata_read_request` + `no-store` | `200 OK` | Non-destructive inspection; `execution_available: false`, `deletion_supported: false`. |
| `POST` | `/api/v1/datasets/{dataset_id}/deletion-authorization` | `verify_mutation_request` (`X-Lighthouse-Request`, `X-Lighthouse-Mutation-Token`, trusted `Origin`/`Sec-Fetch-Site`, duplicate-header guard) + `application/json` + `no-store` | `200 OK` | Revalidates live state under `WorkspaceIngestionLock`; returns `409 STALE_DELETION_PLAN`, `409 DELETION_BLOCKED`, or `409 DELETION_BUSY`. |

Structured logs emit allowlisted stage/status/outcome metadata only (`deletion_planning`, `deletion_authorization`), never recording confirmation tokens, signing secrets, dataset display names, or workspace paths. Both `200` and error responses from deletion endpoints enforce `Cache-Control: no-store, no-cache, must-revalidate, private` and `Pragma: no-cache`. Attempting `DELETE /api/v1/datasets/{dataset_id}` returns `405 Method Not Allowed`.

---

## 7. Integration Contract for `Part 2.4.2` (Crash-Safe Deletion Execution Engine)

Part 2.4.2 will add the persistent deletion execution journal and crash-safe execution lifecycle on top of Part 2.4.1's `revalidate_deletion_authorization()` handoff without rewriting dependency discovery or token contracts:

1. **Step 1 — Mutation & Rate/Lock Gate**: Authenticate mutation headers (`verify_mutation_request`) and acquire `WorkspaceIngestionLock` cleanly (`409 DELETION_BUSY` if ingestion, materialization, preview, or planning holds the workspace).
2. **Step 2 — Pre-Execution Revalidation**: Inside the lock, call `revalidate_deletion_authorization()` to recompute the authoritative dependency bundle + Level 1 safety checks and verify the submitted confirmation token (`dataset_id`, live `plan_fingerprint`, `purpose`, signature, TTL, non-blocked eligibility).
3. **Step 3 — Active Worker Guard**: Verify no `.worker.lock` / active worker process owns an open handle inside `staging/` for this dataset or workspace before touching any files.
4. **Step 4 — SQLite Deletion Journal Reservation (`BEGIN IMMEDIATE`)**: Persist a `deletion_operations` journal row (`status='PREPARING'`, `consumed_token_jti`, exact `plan_fingerprint`, frozen ordered artifact path list, dependency snapshot) with unique constraint preventing token replay (`jti` single-use consumption).
5. **Step 5 — Reversible Staging/Quarantine Move**: Move each existing verified owned file atomically (`os.replace` within workspace) into a dedicated `staging/del_<op_id>/` recovery directory (`manifest.json` written & `fsync`ed), avoiding irreversible `unlink()` prior to DB commit so mid-step failures can roll back cleanly on startup recovery.
6. **Step 6 — Authoritative SQLite Metadata Deletion (`BEGIN IMMEDIATE`)**: Delete rows in exact foreign-key topological order inside one transaction (`connector_materializations` -> `ingestion_records` -> `source_snapshots` -> `artifacts` -> `datasets`), transitioning the journal row to `METADATA_COMMITTED`.
7. **Step 7 — Committed State Boundary**: Once Step 6 commits, deletion is authoritative; any subsequent crash MUST complete remaining cleanup forward rather than restoring deleted metadata.
8. **Step 8 — Staged Payload Purge**: Unlink staged artifact files inside `staging/del_<op_id>/` and prune empty `snapshots/<dataset_id>/` and `outputs/<dataset_id>/` directories safely without traversing junctions or parent directories.
9. **Step 9 — Journal Completion**: Mark the journal record `COMPLETED` (with missing/size-mismatch telemetry preserved safely without raw PII) and remove `staging/del_<op_id>/`.
10. **Step 10 — Release `WorkspaceIngestionLock`**: Release lock and thread mutex cleanly in `finally`.
11. **Step 11 — Startup Crash Reconciliation (`reconcile_workspace_ingestion` extension)**:
    - If a crash occurred during `PREPARING` (before Step 6 committed): verify no metadata deletion occurred, restore moved files back to original paths from `manifest.json`, mark journal `ROLLED_BACK`, and require fresh planning/confirmation.
    - If a crash occurred during `METADATA_COMMITTED` (after Step 6 committed): verify metadata rows are absent, finish deleting any remaining staged payloads inside `staging/del_<op_id>/`, mark journal `COMPLETED`.
12. **Step 12 — Safe Public Receipt & Post-Delete Invariance**: Return explicit structured summary (`dataset_id`, deleted entity counts, handled missing files count, `status="deleted"`) with `no-store` headers; verify unrelated datasets' SQLite rows and file SHA-256 digests remain untouched.
