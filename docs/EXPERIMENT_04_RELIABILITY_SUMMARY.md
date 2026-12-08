# Experiment 0.4 Summary — Reliability, Recovery & Crash-Safe Publication (`EXP-04`)

**Status:** Executed on Windows 11 x86_64 (`Python 3.12.16`, `polars 2.2.0`, `sqlite3`, `psutil 7.2.2`) under the adaptive resource policy. Raw machine-readable outputs live locally (gitignored) in `lighthouse-lab/results/exp-04-reliability.json`.

## What Was Verified

- **Execution lifecycle (`EXP-04A`)**: Explicit 10-state machine (`QUEUED`..`CANCELLED`) enforced validation-before-publish, blocked terminal restarts, rejected duplicate hops, and disallowed `PUBLISHING -> CANCELLED` so cancellation cannot race with commit to produce contradictory states.
- **Conservative schema drift (`EXP-04B`)**: Parsed raw CSV headers before reader auto-renaming to catch blank/duplicate headers (`STRUCTURAL_ERROR`), distinguished reordered vs unchanged vs ambiguous drift, and suggested a rename only for 1-missing/1-unexpected compatible columns (`requires_approval=True`, `auto_applied=False`), including a semantic counterexample (`donor_age` vs `amount`).
- **Bound human approvals & expiry (`EXP-04C`)**: Approvals bound to `execution_id`, `snapshot_id`, `snapshot_checksum`, `pipeline_version_id`, and `proposed_mapping` with injectable UTC clocks; verified idempotent repeat approvals, rejection/replay blocking, stale-content detection, and exact 24-hour boundary expiration (`now >= expires_at`).
- **Quality contracts, quarantine & duplicates (`EXP-04D`)**: Verified `Critical` (blocks), `Standard` (exact `Fraction` threshold comparison, 0% default, 5% example, zero-row safe, all-quarantined blocked), and `Warning` (non-blocking) rules with distinct affected-record counting (`input = retained + removed + quarantined`). Confirmed 3-row conflicts and invalid/missing conflict siblings are all quarantined rather than resolved by first/last selection.
- **Financial arithmetic boundaries (`Task 8`)**: Polars `Decimal(18, 2)` `sum()` widened automatically to `Decimal(38, 2)` (`19999999999999999.98`), `Decimal(38, 2)` overflow failed loudly with `ComputeError`, **whereas `Int64` minor-unit `sum()` silently wrapped `(2**63 - 1) + 1` to `-9223372036854775808`**. Updated `DECIMAL_GRAMMAR_RE` to ASCII `[0-9]` so Unicode digits (e.g., `"५००.००"`) fail explicitly instead of passing Python `\d`.
- **Crash-safe publication & failure recovery (`EXP-04E` / `EXP-04F`)**: Verified exclusive `mkdir(exist_ok=False)` + `os.replace` no-overwrite protocol (replacing `os.link`, which raised `WinError 5` inside the Windows sandbox), `fsync` staging, SHA-256 checksums, single-transaction SQLite pointer updates, all 8 exception boundaries, **actual abrupt child termination (`os._exit(99)`)** before and after SQLite commit, idempotent startup reconciliation, and `MISSING_OR_CORRUPT` detection.
- **Dataset deletion & worker isolation (`EXP-04G` / `EXP-04H`)**: Verified ownership-aware deletion, path-traversal rejection, interrupted/resumable & repeated deletion, unrelated dataset/shared pipeline preservation, minimal opaque `deletion_audit` entries, and bounded subprocess worker handling (`SUCCESS`, `STRUCTURED_FAILURE`, `NON_ZERO_EXIT`, `TIMEOUT`, `ABRUPT_TERMINATION`, `INVALID_RESPONSE` on exit-0 without valid result JSON).

## Limitations & Untested Boundaries

- **Process crash vs power loss**: Abrupt `os._exit(99)` tests verify process-crash recovery on Windows NTFS, **not** hardware power-loss durability or kernel crashes.
- **Hardlink restriction**: `os.link` raised `PermissionError: [WinError 5]` in the Windows sandbox; Phase 1 must use exclusive run-directory ownership (`mkdir(exist_ok=False)`) + same-filesystem `os.replace` (or `O_CREAT | O_EXCL`).
- **Forensic deletion**: SQLite `DELETE` + `shutil.rmtree` clears active state, not SQLite WAL/freelist pages, OS backups, external exports, or SSD wear-leveling blocks.
- **Cross-platform & scale**: Linux/macOS and `10k+` row scaling remain deferred.
