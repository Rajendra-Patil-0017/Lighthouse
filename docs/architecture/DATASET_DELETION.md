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

SQLite enforces `PRAGMA foreign_keys = ON` with `ON DELETE RESTRICT` and composite same-dataset/ownership foreign keys across all persisted Part 1.3–3.2.3 tables (migrations `c4e9a1f2b803` -> `d7f1a2b3c4d5` -> `e4a1b2c3d4e5` -> `f1a2b3c4d5e6` -> `a7b8c9d0e1f2`):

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

1. `quality_assessment_records` (by exact discovered `quality_assessment_ids`, removed first before `profiling_records` and included in `plan_fingerprint` / `quality_assessment_record_count`)
2. `profiling_records` (by exact discovered `profile_ids`)
3. `connector_materializations` (both `succeeded` and `failed`, omitting large `config_json`/`schema_json`/`provenance_json`/`diagnostics_json` blobs during planning)
4. `ingestion_records`
5. `source_snapshots`
6. `artifacts` across all registered `ArtifactCategory` values (`source_snapshot`, `canonical_dataset`, and reserved categories `processed_output`, `quarantine`, `staging`, `orphan`, `preview`)
7. `datasets` root row

Pipeline execution outputs and bounded lineage sidecars are registered as `processed_output` rows in `artifacts` only after all published files pass integrity verification. The artifact rows are committed together before the staging ownership manifest is removed. Startup reconciliation binds the manifest to its staging execution ID and persisted authorization identity when available, and requires exact all-or-none artifact metadata parity before cleanup. Missing ownership proof, partial or conflicting rows, or failed file verification preserves the manifest, staging evidence, and published files. Dataset deletion inventories and validates registered files through the same dataset ownership, path-safety, relocation, rollback, and purge flow as other registered artifacts. An uncertain artifact-metadata commit preserves both published files and the staging manifest for reconciliation; a confirmed rollback removes the published files or leaves the manifest for recovery if filesystem cleanup fails.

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

Pipeline output files created before durable `processed_output` registration was added may have no artifact rows because their staging manifests were already removed. Their ownership cannot be inferred safely from filenames alone. They are not backfilled or automatically deleted; any legacy orphan inventory requires separate operator review.

## 9. HTTP Contracts and Privacy

`POST /api/v1/datasets/{dataset_id}/deletion-execution` accepts a strict plan fingerprint, confirmation token, and explicit confirmation. Successful completion is `200`; durable pending/recovery states use `202`. `GET /api/v1/deletion-operations/{operation_id}` returns a path-free status/receipt.

Completed receipts retain only operation identity, target binding, state/count/timestamp fields needed for status and replay. Per-artifact inventory and original/staging paths are minimized after completion. Logs exclude tokens, signing secrets, dataset names, filenames, and workspace paths. No secure-erasure guarantee is made.

*(See [API_FOUNDATION.md](API_FOUNDATION.md) for active security headers, `no-store` caching, and structured `405`/`409` responses across planning, authorization, execution, and operation status endpoints.)*
