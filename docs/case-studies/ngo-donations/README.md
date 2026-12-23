# Synthetic NGO Donations Case Study — BrightHorizon Community Aid (`Part 7.2`)

> **Notice:** *BrightHorizon Community Aid* and all datasets in this directory are **100% fictional and synthetic**. No real personal or donor information is included.

## 1. Business Scenario & Objectives

BrightHorizon Community Aid receives monthly CSV donation exports from its payment processor. Recurring spreadsheet workflows silently break when duplicate rows, conflicting IDs, missing identifiers, whitespace drift, invalid decimals, or renamed columns appear.

This case study demonstrates Lighthouse's preservation-first workflow end-to-end against realistic synthetic defects using a disposable workspace.

## 2. Synthetic Datasets & Intentional Defects

All files share the 7-column schema: `donation_id,donor_id,donation_date,amount,campaign,payment_method,status`.

| File | Rows | Purpose & Intentional Defects |
|---|---|---|
| `donations_2026_01.csv` | 12 | Baseline defective export: exact duplicate (`DON-1002`), conflicting amount on same ID (`DON-1004`: `75.00` vs `95.00`), missing `donor_id` (`DON-1005`), empty `campaign` (`DON-1006`), literal `"N/A"` marker (`DON-1007`), leading/trailing whitespace (`"  DON-1008  "`, `"  Education  "`), casing inconsistency (`completed` vs `Completed`), formula-like value (`=SUM(1+2)` on `DON-1009`), and invalid decimal (`not_a_number` on `DON-1010`). |
| `donations_2026_01_clean.csv` | 5 | Matched-schema clean subset with exact duplicate (`DON-2002`), whitespace (`DON-2003`), and `"N/A"` marker (`DON-2004`) to verify deterministic pipeline publication. |
| `donations_2026_02_drifted.csv` | 3 | February export with compatible single-column rename (`donor_id` → `supporter_id`) to verify conservative schema-drift detection and human-approved recovery. |

## 3. Reproducible Execution

From the repository root:

```powershell
uv run --project backend --locked python docs/case-studies/ngo-donations/run_case_study.py
```

The runner creates a disposable `tempfile.TemporaryDirectory()` workspace, applies all Alembic migrations (`g4b5c6d7e8f9`), executes every workflow through the real FastAPI production app and isolated workers, verifies SHA-256 digests of the original CSV files remain unchanged, and prints a JSON verification summary.

## 4. Expected vs. Observed Results (`2026-12-23` Run)

| Step | Expected | Observed |
|---|---|---|
| Ingest & materialize `donations_2026_01.csv` | 12 rows, 7 cols, SHA-256 matches raw file | **PASS** (`33b39c2e…3f68e`) |
| Preview preservation | Original strings preserved verbatim | **PASS** (`not_a_number` and `=SUM(1+2)` intact) |
| Profile & observation-only assessment | `is_observation_only: true`, paginated observations | **PASS** (`416` observations, `has_more: true`) |
| Unapproved draft pipeline authorization | Blocked with `409` | **PASS** (`HTTP 409`) |
| Explicit governance approval | Bound to `definition_fingerprint` | **PASS** (`2b3ad193…ea9b8`) |
| Defective Jan export under v2 contract | Conflicting `DON-1004` blocks publication (`422`) | **PASS** (`HTTP 422 PIPELINE_QUALITY_CONTRACT_FAILED`) |
| Clean matched execution | Deterministic verified output | **PASS** (`pipex_ef09d916e8134eaeb2d297df`, `integrity_verified: true`) |
| Drifted Feb export recovery | `compatible_rename_candidate`, `auto_applied: false`, human approve (`decided_at_utc`), verified output, replay `409` | **PASS** (`prec_68fce66509094f5fb7e5`, `pipex_217d6625d76a4610`, replay `HTTP 409`) |
| Safe deletion isolation | Feb dataset deleted; Jan dataset preserved | **PASS** (`ds_b72a199e00034b87` deleted, Jan intact) |

## 5. Known Limitations & Part 7.1 Warnings (Preserved Honestly)

- **`DF-T002` (decimal-cast quarantine):** `cast_column` fails closed on invalid decimals instead of producing per-row decimal-cast quarantine artifacts inside a pipeline step.
- **Deletion verification on Windows:** Three POSIX-emulated `os.link()` tests in `test_dataset_deletion_execution_242.py` fail with `[WinError 5]` in the restricted Windows sandbox; native-POSIX runtime and interruption behavior remain unverified.
- **Historical Windows staged-Parquet `FileNotFoundError`:** Remains unreproducible and unresolved.
- **Blocked recovery evidence FK:** Blocked recovery runs reject publication (`422`) and remain consumed, but do not persist `pipeline_execution_evidence` rows due to the FK to `pipeline_authorization_consumptions`.
- **Frontend step-builder key mismatch (found during Part 7.2):** `PipelineDialogs.tsx` uses legacy draft keys for `normalize_missing_values` (`columns`/`markers` instead of `column`/`exact_markers`) and `remove_exact_duplicates` (`all_columns`/`first` instead of default `{}`). Tracked for Part 7.3 remediation.
- **User outreach gate:** `0/10` potential users contacted; Phase 6 UI workflows remain provisional.
