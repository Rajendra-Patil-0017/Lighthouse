# Technical Decisions Register

> **Specification status:** Consolidated working specification compiled from approved Part 0.2 requirements. The original `DataForge` Master Project Blueprint v0.2 PDF and Technical Decision Addendum 001 are not present in this workspace.
> **Implementation note:** This register defines requirements, not implementation status. Current milestone status and implementation boundaries are tracked in the roadmap and linked architecture documents.

---

### Decision 1 — Data Processing Order

- **Decision ID**: `TD-001`
- **Problem**: Out-of-order transformations, casts, or filters can hide schema drift, silent cast failures, or duplicate-key conflicts.
- **Selected behavior**: Every pipeline run must execute in strict sequence:
  1. Import and preserve an immutable source snapshot.
  2. Compare incoming schema against the approved expected schema.
  3. Detect schema drift and possible rename candidates.
  4. Obtain separate approval for unexpected recovery when required.
  5. Execute approved transformations in deterministic order.
  6. Perform casting and duplicate handling at their specified positions.
  7. Evaluate quality contracts.
  8. Evaluate publication eligibility.
  9. Publish only validated results.
  Failed casts must be recorded and quarantined rather than silently converted into missing values. The NGO donations workflow uses normalization, decimal casting, duplicate-key detection, and contract validation.
- **Rationale**: Prevents silent data corruption and preserves traceability back to the original snapshot.
- **Status**: `Confirmed requirement`
- **Relevant risks**: Early filtering or type coercion before contract checks could mask conflicts if operation ordering rules are underspecified.
- **Required future verification**: Operation-ordering acceptance tests and Part 0.5 reliability feasibility experiments.

---

### Decision 2 — Contract Severity and Quarantine

- **Decision ID**: `TD-002`
- **Problem**: Different data errors carry different business risk; a single global pass/fail rule is either too brittle or unsafe.
- **Selected behavior**: Support three rule severities:
  - **Critical**: Any violation blocks publication (cannot be overridden by standard tolerance).
  - **Standard**: Invalid rows are quarantined and evaluated against an approved threshold (default **0%**; e.g., 5% is an optional per-version policy, never a universal default).
  - **Warning**: Record the issue without automatically blocking publication.
  Count unique affected source records rather than double-counting a record violating multiple rules. An entirely quarantined dataset must never be published as a successful output. Invalid financial amounts and conflicting transaction IDs are **Critical** in the NGO workflow.
- **Rationale**: Ensures critical financial/identity integrity while allowing controlled tolerance only when explicitly approved.
- **Status**: `Confirmed requirement`
- **Relevant risks**: Miscounting multi-rule row violations could distort quarantine percentages near threshold boundaries.
- **Required future verification**: Acceptance tests `DF-T003`, `DF-T004`, `DF-T005`, and `DF-T015`.
- **Part 5.1 implementation boundary**: Version-bound `not_null`, exact numeric-comparison, and typed `allowed_values` predicates are evaluated before publication. Critical and Standard failures block at the current 0% Standard tolerance; Warning failures are reported without blocking. Quarantine artifacts, duplicate conflicts, and nonzero Standard tolerance remain Part 5.2 work. See [PIPELINE_QUALITY_CONTRACTS.md](architecture/PIPELINE_QUALITY_CONTRACTS.md).

---

### Decision 3 — Duplicate Handling

- **Decision ID**: `TD-003`
- **Problem**: Duplicate identifiers can represent benign exact retries or dangerous conflicting financial transactions.
- **Selected behavior**:
  - Identical records may be deduplicated only under an explicitly approved rule, with every removed record accounted for.
  - Records sharing an identifier with conflicting values must **all** be quarantined; the engine must never arbitrarily pick one.
  - Missing identifiers follow the approved contract.
  - Identifiers may repeat across separate monthly snapshots.
  - Earlier filtering or failed casts must not hide relevant duplicate-key conflicts.
- **Rationale**: Prevents silent overwriting or arbitrary selection of conflicting financial records.
- **Status**: `Confirmed requirement`
- **Relevant risks**: Exact accounting when one record fails casting while a same-ID sibling succeeds requires careful fixture design.
- **Required future verification**: Detailed acceptance fixtures and tests `DF-T006` and `DF-T007` prior to engine implementation.

---

### Part 5.2 finalized reconciliation (TD-002 / TD-003)

- **Finalized 5.2 contract representation**: Historical 5.1
  `pipeline_quality_contract_v1` representations and fingerprints are immutable.
  New Part 5.2 versions use `pipeline_quality_contract_v2`; the 5.2 fields are
  not appended to historical v1 canonical JSON.
- **Missing identifiers**: A v2 duplicate policy must explicitly choose
  `accept` or `quarantine`. `accept` means missing identity is not a reason
  for quarantine; other quality rules continue, missing-key records cannot enter
  identifier duplicate grouping, and source/disposition identity is preserved.
  A quarantine policy must explicitly choose `STANDARD` or `CRITICAL`; there
  is no implicit missing-key severity or disposition. Missing-key quarantines
  may consume Standard tolerance only when severity is `STANDARD`.
- **Optional duplicate handling**: `duplicate_handling` is optional in v2.
  Omission disables duplicate-key checking and must not require `key_columns`.
  When present, it requires validated ordered, unique, non-empty source
  `key_columns`, an explicit missing identifier policy, and an exact duplicate
  disposition. Historical v1 representations/fingerprints are unchanged.
- **Duplicate conflicts**: Conflicting identifier groups are `Critical`,
  and every source record in a conflicting group is quarantined. Conflict
  records block publication and are never chosen arbitrarily.
- **Duplicate detection boundary**: Duplicate and missing-key detection occurs
  on canonical source records before casts, filters, or transformations. It
  must preserve source ordinals and source-to-output lineage. Cross-snapshot
  identifier reuse remains allowed.
- **Exact duplicates**: Exact duplicate source rows are preserved by default.
  `deduplicate` requires explicit approved v2 policy and deterministic survivor
  selection; the earliest canonical source ordinal is the survivor. Removed
  records are accounted exactly and receive a removed-disposition with lineage
  to the survivor.
- **Unique disposition**: Every original source record receives exactly one
  terminal disposition (`accepted`, `quarantined`, `rejected`, or
  `removed_duplicate`) and may carry multiple reason codes.
- **Publication gates**: Publication requires no Critical disposition/reason,
  Standard affected-source ratio within the approved version-specific
  tolerance, and at least one accepted source record. An entirely quarantined
  or empty accepted set cannot publish successfully even if tolerance is 100%.
- **Canonical source comparison**: Decimal values compare exactly, dates and
  timestamps use explicit canonical representations/timezone policy, null is
  distinct from empty string, strings are exact and untrimmed, and numeric
  identifiers preserve source representation. Unsupported or ambiguous values
  make duplicate evaluation fail safely; they are never silently coerced.
- **Timestamp canonicalization**: For timestamp-bearing source comparison,
  v2 duplicate handling requires an explicit version-bound policy. Aware
  timestamps normalize to UTC for comparison while original offset/zone/text
  remain lineage metadata. Naive timestamps require an explicit IANA/`tzdata`
  zone and an explicit reject policy for ambiguous/nonexistent local times.
  Host timezone, DST fold choice, gap shift, and platform timezone APIs must
  not affect duplicate identity. Date-only values remain distinct from
  timestamps. Unsupported precision/representations fail closed. This policy
  is included in execution identity and must be reproducible across Windows,
  Linux, and macOS.
- **Canonical key serialization**: Source duplicate keys use
  length-delimited, type-tagged, versioned canonical bytes. Null, empty string,
  Boolean, integer, decimal with scale, string, date, timestamp, and
  unsupported/nested values have closed distinctions or fail closed. No
  floating point, `str(value)`, Python object representation, implicit trimming,
  normalization, or numeric/text coercion is canonical identity. Ordinary
  persisted unsalted hashes of low-entropy identifiers are prohibited as
  privacy-safe lineage; persisted fingerprints use keyed HMAC-SHA-256 or opaque
  per-execution identifiers.
- **Artifacts**: Successful executions may publish verified processed output
  plus quarantine/lineage artifacts atomically as an execution publication set.
  Blocked executions publish no successful processed output or successful
  output pointer. Their verified quarantine and disposition/lineage evidence is
  preserved and registered as execution-owned evidence, remains inspectable
  through an execution-evidence mechanism, and is never silently discarded.
  `ArtifactORM` supplies dataset/category/path/checksum/size registration,
  but is not itself execution ownership and has no direct execution foreign
  key.
- **Execution-evidence ownership**: The smallest safe recommendation is a
  dedicated execution-evidence record per registered evidence artifact, binding
  the artifact/dataset composite to exact authorization nonce, execution,
  dataset, role/type, checksum/size, and evidence-set state. Constraints/
  triggers or an equivalent repository transaction must prove cross-record
  consistency. Extending `ArtifactORM` alone is weaker and a separate large
  evidence subsystem is unnecessary. Paths use opaque allowlisted IDs and
  validated execution-relative segments; no prefix or directory is ownership
  proof. Database failure/uncertain commit remains indeterminate, and startup
  recovery distinguishes valid, incomplete, ambiguous, and orphan/unrelated
  evidence. Ambiguous/unregistered files are preserved. Dataset deletion
  inventories only complete registered evidence and never infers or deletes
  ambiguous/unrelated files.
- **Evidence classes**: (1) successful dataset artifacts are successful
  processed-output publication rows; (2) blocked-execution evidence is
  inspected as evidence and never promoted to successful output; (3)
  ambiguous/unregistered files have no complete proven binding and remain
  recovery evidence.
- **Partial work note**: Existing partial fields named
  `standard_tolerance_percent` and `duplicate_handling` in current worktree
  code are not a substitute for the v2 design. The partial implementation's
  post-transformation duplicate detection and incomplete preservation/dedup
  behavior must not be treated as approved 5.2 behavior.

---

### Decision 4 — Financial Precision

- **Decision ID**: `TD-004`
- **Problem**: Binary floating-point (`float64`) introduces rounding inaccuracies in currency amounts.
- **Selected behavior**: Financial calculations require exact decimal representations (`Decimal` / fixed-scale decimal types). Ordinary binary floating-point arithmetic must not be used for financial calculations. Currency, scale, rounding, and representation policies must be explicitly specified before production implementation.
- **Rationale**: Exact arithmetic is mandatory for trustworthy financial reporting.
- **Status**: `Confirmed requirement` (Polars/Excel decimal fidelity: `Pending experiment`)
- **Relevant risks**: Excel numeric cells store IEEE-754 floats internally in many workbooks, risking precision drift during ingestion or export.
- **Required future verification**: Part 0.3 Excel/Polars decimal ingestion/export precision experiments and tests `DF-T001`, `DF-T002`.

---

### Decision 5 — Monthly Processing Semantics

- **Decision ID**: `TD-005`
- **Problem**: Appending recurring monthly files creates complex partial-state and deduplication bugs in an MVP.
- **Selected behavior**: MVP monthly runs use **snapshot replacement** (never appending incoming data to previous monthly snapshots). Each successful execution produces a separate immutable processed version, and prior successful outputs remain accessible until explicitly deleted.
- **Rationale**: Simplifies reproducibility, rollback, and auditability for v0.1.0.
- **Status**: `Confirmed requirement`
- **Relevant risks**: Users expecting cumulative multi-month tables must wait for deferred append/incremental ingestion.
- **Required future verification**: Pipeline versioning and execution history verification in Phases 4–5.

---

### Decision 6 — Version-Specific Approval

- **Decision ID**: `TD-006`
- **Problem**: Silent pipeline evolution or automatic propagation of one-off fixes compromises auditability.
- **Selected behavior**: Users approve a specific pipeline version. Approved deterministic transformations run automatically inside a manually triggered run. Unexpected recovery requires separate explicit approval bound to the specific source snapshot, pipeline version, and proposed mapping. One-time recovery must never silently become a permanent pipeline rule.
- **Rationale**: Separates pre-approved deterministic logic from exceptional human recovery decisions.
- **Status**: `Confirmed requirement`
- **Relevant risks**: Coupling approval bindings incorrectly could accidentally reuse a stale recovery mapping on a new snapshot.
- **Required future verification**: Approval-binding tests in Phase 4.3 and Phase 5.4.

---

### Decision 7 — Conservative Rename Detection

- **Decision ID**: `TD-007`
- **Problem**: Column renames break recurring workflows, yet aggressive auto-mapping risks mapping semantically unrelated columns.
- **Selected behavior**: Suggest a possible rename only when all hold:
  1. Exactly one expected column is missing.
  2. Exactly one unexpected column is present.
  3. Candidate values are compatible with the expected type.
  4. The proposed destination does not conflict with an existing column.
  Type compatibility is not proof of semantic equivalence; human confirmation is mandatory. Ambiguous or incompatible changes never trigger automatic recovery. Approved mappings must be revalidated; rejected or expired approvals terminate the run without publishing. A **24-hour** approval expiry is recorded as a provisional policy.
- **Rationale**: Minimizes false-positive mappings while giving users clear recovery choices.
- **Status**: `Confirmed requirement` (24-hour approval expiry: `Provisional policy`)
- **Relevant risks**: Multi-column renames fall back to manual intervention in MVP; 24-hour expiry UX needs validation for intermittent solo/NGO users.
- **Required future verification**: Acceptance tests `DF-T008`, `DF-T009`, `DF-T010`, and expiry verification in Phase 5.4.

---

### Decision 8 — Crash-Safe Publication

- **Decision ID**: `TD-008`
- **Problem**: Filesystem writes and SQLite transactions are not jointly atomic; a crash mid-publish can corrupt or overwrite the latest valid output.
- **Selected behavior**: Every run receives a unique run ID and output location. Publication must:
  - Stage output on the same filesystem.
  - Validate output integrity and calculate a checksum.
  - Publish without overwriting an existing run output.
  - Update successful execution metadata and the latest-output pointer transactionally.
  - Preserve the previous successful output if the new run fails.
  - Reconcile incomplete publications and orphaned files after a crash.
- **Rationale**: Protects users from losing known-good outputs during crashes or power loss.
- **Status**: `Approved design direction` (`Pending experiment`)
- **Relevant risks**: Windows file-locking semantics and cross-boundary SQLite/filesystem state drift after crashes.
- **Required future verification**: Part 0.5 crash-boundary experiments and tests `DF-T011`, `DF-T012`.

---

### Decision 9 — Deletion and Privacy

- **Decision ID**: `TD-009`
- **Problem**: Immutable snapshots must still allow complete user-initiated deletion without leaking source data in logs or metadata.
- **Selected behavior**: Complete dataset deletion must remove original files, processed outputs, quarantined records, cached previews, temporary artifacts, dataset-specific recovery mappings, original filenames, sensitive data-derived logs, and metadata dependencies. Only minimal, non-sensitive deletion audit information remains. Lighthouse must not promise removal of external exports, backups, or forensic secure erasure.
- **Rationale**: Balances auditability with honest data-removal guarantees.
- **Status**: `Confirmed requirement`
- **Relevant risks**: Residual filenames or sample values in logs/SQLite tables if audit schemas are not strictly isolated.
- **Required future verification**: Acceptance tests `DF-T013` and `DF-T014` in Phase 2.4.

---

### Decision 10 — Version Naming

- **Decision ID**: `TD-010`
- **Problem**: Coupling documentation revision numbers to software release versions creates confusion.
- **Selected behavior**: Documentation revisions and software releases remain independent:
  - `Master Project Blueprint v0.2` — Existing planning document (absent from workspace).
  - `Technical Decision Addendum 001` — Reliability decisions (absent from workspace).
  - `Lighthouse v0.1.0` — Core MVP.
  - `Lighthouse v0.2.0` — Future engineering expansion.
  - `Lighthouse v0.3.0` — Future automation expansion.
  - `Lighthouse v1.0.0` — First stable major release.
  Intermediate development milestones are not mandatory public releases.
- **Rationale**: Keeps release semantics clear for contributors and users.
- **Status**: `Confirmed requirement`
- **Relevant risks**: Low; requires discipline in changelog/release tagging.
- **Required future verification**: Release gate in Phase 7.3.

---

### Technology Assessment Addendum (Part 0.3 Ingestion Feasibility)

*(Based on `EXP-02A`–`EXP-02H` in `lighthouse-lab`; detailed findings in [EXPERIMENT_02_INGESTION_SUMMARY.md](EXPERIMENT_02_INGESTION_SUMMARY.md).)*

- **Polars (`2.2.0`) — CSV & Dataframe Engine**: `Supported by initial experiment` (conditional).
  - *Evidence*: Raw-string mode (`infer_schema=False`) preserved leading-zero IDs, Unicode, BOM, and quoted newlines; `Decimal(18, 2)` matched Python `Decimal` sums and rejected invalid financial strings under `strict=True`.
  - *Rejected configurations*: Default `infer_schema=True` (corrupts `"000001"` to `Int64(1)` and casts money to `Float64`), `truncate_ragged_lines=True` (silently drops fields), and `ignore_errors=True`.
  - *Requires additional verification*: Pre-cast fractional scale guard (because `strict_cast(Decimal(18, 2))` silently truncated `"12.345"` to `12.34`), duplicate/empty header rejection, and Part 0.4 memory/throughput benchmarks (`Pending performance validation`, `Pending cross-platform verification`).
- **fastexcel (`0.22.0` / Polars `calamine` engine) — `.xlsx` Reader**: `Supported by initial experiment` (conditional).
  - *Evidence*: Cleanly enumerated worksheets, raised errors on missing/empty/corrupt `.xlsx` files, and preserved Unicode, dates, and text IDs.
  - *Risks requiring Phase 2.2 safeguards*: Uncached formula cells returned `0` (`Int64`), numeric cells formatted as `"000000"` extracted as `Int64(1)`, duplicate headers were auto-renamed (`amount_1`), and merged banner rows shifted headers.
- **XlsxWriter (`3.3.5`) — `.xlsx` Writer**: `Supported by initial experiment`.
  - *Evidence*: Produced deterministic multi-sheet/formula/date fixtures and preserved `=`, `+`, `-`, `@` strings as literal text under `{"strings_to_formulas": False}` and `DataFrame.write_excel`.
  - *Requires additional verification*: Larger export memory behavior in Part 0.4 (`Pending performance validation`).
- **psutil (`7.2.2`) — Process & System Resource Telemetry**: `Supported by initial experiment`.
  - *Evidence*: Accurately measured host RAM gates and child process-tree RSS (`~53.6–55.5 MiB` for 100–1,000-row Polars runs on Windows, accounting for the `uv` venv launcher spawning the child Python interpreter).

---

### Technology Assessment Addendum (Part 0.4 Processing, Storage & Adaptive Policy)

*(Based on `EXP-03A`–`EXP-03H` in `lighthouse-lab`; full summary in [EXPERIMENT_03_PROCESSING_STORAGE_SUMMARY.md](EXPERIMENT_03_PROCESSING_STORAGE_SUMMARY.md).)*

- **Polars (`2.2.0`) — Eager / Lazy / Streaming Engine**: `CONDITIONAL` (`Supported by initial experiment`, `Pending performance validation` at 10k+ rows).
  - *Evidence*: Eager, `LazyFrame.collect()`, and `LazyFrame.collect(engine="streaming")` produced identical `Decimal(18, 2)` outputs across `1,000` rows (`2,582,990.85` INR). Six transformation candidates and mutually exclusive row accounting (`8 = 2 + 2 + 4`) verified. Pre-cast regex/digit guard prevented silent `12.345 -> 12.34` truncation.
  - *Rejected configurations*: Unvalidated direct `cast(Decimal(18, 2))` on raw financial strings (silently truncates excess scale), arbitrary duplicate resolution via `unique(..., keep="first"/"last")` before conflict detection.
- **Parquet (Polars native, `zstd` compression)**: `RECOMMENDED FOR PRODUCTION DESIGN` (`Pending performance validation` at 10k+ rows).
  - *Evidence*: `zstd` compressed `1,000` rows `9.749x` vs CSV (`8,539 B` vs `83,247 B`) while preserving leading-zero `String` IDs, Unicode, `Date`, `Decimal(18, 2)`, `Boolean`, and `""` vs `None`; missing/empty/corrupt Parquet files raised explicit errors.
- **SQLite (`sqlite3` stdlib)**: `RECOMMENDED FOR PRODUCTION DESIGN` (for local metadata/audit state; Part 0.5 crash-boundary verification required).
  - *Evidence*: Verified file-backed persistence, `PRAGMA foreign_keys = ON`, PK/FK enforcement, commit/rollback, JSON config storage, and `WAL` mode on `D:\`.
- **DuckDB**: `NOT NEEDED` (`REJECTED CONFIGURATION` for MVP addition) — No capability or performance gap observed that justifies a second processing engine.
- **Amended Laboratory Resource Policy**: Developer-authorized adaptive scaling replaces fixed `0.75`/`1.5`/`2.0 GiB` stop gates. Correctness work proceeds sequentially on the `~7.69 GiB` host; scaling beyond `1,000` rows occurs only when observed RSS, duration, and available RAM headroom remain safe (`10k` and `100k` deferred at `0.157 GiB` available RAM).

---

### Technology Assessment Addendum (Part 0.5 Reliability & Financial Boundaries)

*(Based on `EXP-04A`–`EXP-04H` in `lighthouse-lab`; consolidated in [EXPERIMENT_04_RELIABILITY_SUMMARY.md](EXPERIMENT_04_RELIABILITY_SUMMARY.md) and [PHASE_0_FEASIBILITY_DECISIONS.md](PHASE_0_FEASIBILITY_DECISIONS.md).)*

- **Financial overflow & grammar boundaries**: Polars `Decimal(18, 2)` widens aggregates to `Decimal(38, 2)` and fails loudly (`ComputeError`) if `38` digits overflow; **`Int64` minor-unit sums silently wrap** (`(2**63 - 1) + 1 -> -9223372036854775808`), making `Int64` unsafe for unguarded financial aggregation. Pre-cast regex must use ASCII `[0-9]` (`re.ASCII`) so Unicode digits like `"५००.००"` are explicitly rejected.
- **No-overwrite publication on Windows**: `os.link` raised `PermissionError: [WinError 5]` inside the Windows sandbox; exclusive `run_id` directory reservation (`mkdir(exist_ok=False)`) combined with same-filesystem `fsync` staging and `os.replace` provides portable no-clobber publication.
- **Process crash vs power-loss durability**: SQLite `WAL` + `synchronous=FULL` + single-transaction pointer updates + idempotent reconciliation recovered cleanly from abrupt `os._exit(99)` process crashes (`after_publish_before_sqlite_commit` and `after_sqlite_commit_before_return`), without claiming hardware power-loss durability.
- **Deletion & privacy boundaries**: Ownership-validated directory deletion plus SQLite row deletion keeps shared pipelines and unrelated datasets intact, but does not forensically wipe SQLite WAL/freelist pages, external backups, or SSD blocks.

---

### Production Architecture Addendum (Part 1.1 Foundation)

*(Detailed in [architecture/PRODUCTION_ARCHITECTURE.md](architecture/PRODUCTION_ARCHITECTURE.md).)*

- **Modular-monolith boundary (`Implemented`)**: `backend/` (`lighthouse-engine` `0.1.0.dev0`) uses a `src/` layout separated from `lighthouse-lab/` with its own `pyproject.toml`, `uv.lock`, and `.venv`. `domain` imports only stdlib and `errors`; `backend` never imports `lighthouse-lab`.
- **Workspace & path containment (`Implemented`)**: `AppConfig` never creates directories on import; `resolve_contained_path()` rejects relative traversals, absolute/drive/UNC paths, symlinks, junctions (`is_junction()`), and escapes outside `workspace_root`.
- **Structured errors & allowlisted logging (`Implemented`)**: `LighthouseError.to_public_dict()` isolates safe public error codes/messages from `internal_detail`; `log_event()` logs only `ALLOWED_LOG_METADATA_KEYS` rather than relying on regex redaction.

---

### FastAPI Transport & Security Addendum (Part 1.2)

*(Detailed in [architecture/API_FOUNDATION.md](architecture/API_FOUNDATION.md).)*

- **FastAPI `0.165.2` + base Uvicorn `0.55.0` + Pydantic `2.14.4` (`Implemented`)**: Transport boundary isolated inside `lighthouse_engine.api`; static AST tests enforce `domain` and `application` independence from FastAPI/Pydantic.
- **Part 1.1 security hardening (`Implemented`)**: Opaque IDs and path segments reject Windows reserved device names (`CON`, `PRN`, `AUX`, `NUL`, `COM1`–`9`, `LPT1`–`9`), trailing dots/spaces, and ADS colons; `logging.py` enforces strict value vocabularies/finite-number bounds on allowlisted metadata keys and correlation IDs.
- **Local-first HTTP security (`Implemented`)**: Default loopback bind (`127.0.0.1:8000`, `--no-access-log`), `TrustedHostMiddleware` (explicit loopback hosts), CORS disabled by default, sanitized `RequestValidationError` (no echoed inputs), and generic `500` payloads. Future mutating routes require `Origin` checks and CSRF-like defenses.
- **Static type checker selection (`Implemented`)**: Selected `mypy 2.4.1` over `pyright 1.1.414` because `pyright` wraps `nodeenv` and requires runtime `npm` downloads incompatible with offline sandbox runs; `mypy` runs cleanly offline (`0` errors across `24` source files in Part 1.3).
- **Offline OpenAPI limitation**: `/openapi.json` works offline, while `/docs` Swagger UI relies on external CDN assets unless bundled later.
- **API transport hardening (Part 1.3 review fixes, `Implemented`)**: Switched `X-Request-ID` to strictly server-generated `req_<16-hex>`, removed echoed validation key paths (`error_count` + `error_types` only), and added `SERVICE_UNAVAILABLE -> 503`. Retained Starlette's `httpx2` deprecation warning note until Starlette stabilizes `httpx2`.

---

### Persistence, Alembic Migrations & Artifact Storage Addendum (Part 1.3)

*(Detailed in [architecture/PERSISTENCE_FOUNDATION.md](architecture/PERSISTENCE_FOUNDATION.md).)*

- **SQLAlchemy `2.1.10` + Alembic `1.20.1` (`Implemented`, MIT)**: Synchronous SQLite engine bound to `<workspace>/metadata/lighthouse.sqlite3` with per-connection PRAGMAs (`foreign_keys=ON`, `synchronous=FULL`, `busy_timeout=5000`, `journal_mode=WAL`) and explicit shutdown `dispose_engine()`.
- **Controlled Alembic startup (`Implemented`)**: Initial revision `6e11cee40bf5` creates `datasets`, `artifacts`, and `source_snapshots` with composite same-dataset FK (`fk_snapshots_artifact_same_dataset`), non-negative byte checks, and `UtcDateTime` ISO-8601 UTC persistence. Startup upgrades empty/known DBs cleanly and refuses unknown schemas (`DataIntegrityError`) without dropping existing data; `/api/v1/health/ready` remains read-only.
- **Owned artifact storage & SHA-256 (`Implemented`)**: Opaque-ID workspace-relative paths with Windows/macOS pre-resolve case-collision guards, `O_CREAT | O_EXCL` atomic writes + `os.fsync`, and `65536`-byte streaming SHA-256 checksum/verification. Parquet processing outputs, upload endpoints, and crash-safe publication swaps remain deferred to `Phase 2+`.

---

### Frontend Design System & Visual Identity Addendum (Parts 1.4.1–1.4.2.1)

*(Detailed in [design/DESIGN.md](design/DESIGN.md), [design/stitch/refined/REFINEMENT_REPORT.md](design/stitch/refined/REFINEMENT_REPORT.md), and [design/stitch/refined/DESIGN_HANDOFF.md](design/stitch/refined/DESIGN_HANDOFF.md).)*

- **Approved Design Direction (`Modern Engineering Studio`, `Awaiting Final Visual Review`)**: Developer approved the hybrid visual identity (~60% Direction A Engineering Workspace structure, ~30% Direction B Minimal Data Studio clarity & light polish, ~10% Direction C explicit reliability/scope boundaries) with equal Light and Dark theme priority and strict prohibition on generic AI-dashboard chrome.
- **Contrast & Semantic Hardening**: Replaced Stitch's `#707881` (`4.48:1`) outline color with `#475569` (`7.24:1` on `#F8FAFC`) across [DESIGN.md](design/DESIGN.md); moved foundation scope clarification into neutral Sky Info banners (`#0369A1`/`#F0F9FF` L, `#38BDF8`/`#112236` D), reserving Amber strictly for warnings (`503`/stale) and the geometric Lighthouse beacon lantern SVG mark.
- **Reference Quarantine**: Stitch `reference/*.html` exports use external Tailwind CDN scripts and Google Fonts URLs strictly for design inspection; Part 1.4.3 production React builds must bundle tokens, CSS custom properties, fonts, and icons offline without copying CDN script tags.
- **Unchanged Gate Boundaries (`Parts 1.4.1–1.4.2.1`)**: `0/10` potential-user outreach remains open prior to locking Phase 2–6 feature workflows, and all `DF-T001`–`DF-T015` acceptance tests remain `NOT IMPLEMENTED`.

---

### Frontend Application Foundation Addendum (`Part 1.4.3`)

*(Detailed in [architecture/FRONTEND_FOUNDATION.md](architecture/FRONTEND_FOUNDATION.md) and [../frontend/README.md](../frontend/README.md).)*

- **Locked Stack & Offline Bundling (`Implemented`, MIT / SIL OFL 1.1)**: React `19.3.1`, TypeScript `5.9.3` (strict + `noUncheckedIndexedAccess` + `exactOptionalPropertyTypes`), Vite `6.4.6`, Tailwind CSS `4.3.5` (`@tailwindcss/vite`), React Router `7.18.7`, TanStack Query `5.108.5`, Lucide React `0.511.0`, and Radix Dialog/Tooltip primitives with self-hosted `@fontsource/inter` (`5.3.0`) and `@fontsource/jetbrains-mono` (`5.3.0`, SIL OFL 1.1) and zero external runtime CDNs.
- **Same-Origin Dev Proxy & Runtime Contract Client (`Implemented`)**: `frontend/vite.config.ts` binds loopback `127.0.0.1:5173` and forwards `/api` to `http://127.0.0.1:8000` (`changeOrigin: true`), preserving FastAPI's `TrustedHostMiddleware` and empty-by-default CORS rules. `frontend/src/lib/api/client.ts` enforces bounded `5000ms` timeouts, `AbortSignal` cleanup, strict runtime schema guards matching `backend/src/lighthouse_engine/api/schemas.py`, and explicit HTML/raw-error suppression.
- **Offline Workspace Verification (`pnpm-workspace.yaml`)**: `frontend/pnpm-workspace.yaml` enables `esbuild` build scripts (`allowBuilds: { esbuild: true }`) and sets `verifyDepsBeforeRun: false` so offline checks (`pnpm typecheck`, `pnpm lint`, `pnpm test:run`, `pnpm build`) execute inside sandboxed terminals after `pnpm install --frozen-lockfile`.

### Frontend Audit, Proxy Hardening & Browser Verification Addendum (`Part 1.4.4`)

*(Detailed in [architecture/FRONTEND_VERIFICATION.md](architecture/FRONTEND_VERIFICATION.md).)*

- **Deterministic Proxy Failure Distinction**: `frontend/vite.config.ts` attaches `configureApiProxy()` before Vite's internal error listener (`!res.headersSent && !res.writableEnded`) to emit `502`/`504` JSON `{ proxy_error: { code, message } }` with `X-Lighthouse-Proxy-Error: true` and no fabricated `X-Request-ID`. The frontend distinguishes Vite proxy downtime (`proxy_unavailable`), unmarked `502`/`504` HTML gateways (`gateway_error`), genuine backend `500`s (`http_error`), safe HTTP `503` `ErrorResponse` fallback (`"unknown"` checks), body-stream timeouts, and request cancellations without leaking raw HTML/tracebacks.
- **Browser Verification Scope & Future Production Serving**: Core layout, contrast, keyboard/drawer focus restoration, theme switching, offline asset loading, and live failure/recovery states are verified in headless Google Chrome `158.0.8127.108` on Windows (`1440×900`–`320×800`). Non-Windows OSes, Firefox/Safari, standalone serving of `frontend/dist/` by FastAPI, and future mutation security (`Origin`, `Host`, CSRF protections) remain deferred.

---

### Secure File Ingestion & Mutation Security Addendum (`Part 2.1`)

*(Detailed in [architecture/SECURE_INGESTION.md](architecture/SECURE_INGESTION.md).)*

- **Raw Octet-Stream Transport & Local Mutation Defense (`Implemented`)**: `GET /api/v1/security/mutation-token` and `POST /api/v1/datasets/ingest` enforce `TrustedHostMiddleware`, empty CORS, `Origin`/`Sec-Fetch-Site` checks against `AppConfig.trusted_origins` (default `("http://127.0.0.1:5173",)`) or explicit `X-Lighthouse-Client: cli` policy, custom header `X-Lighthouse-Request: 1`, process-scoped `X-Lighthouse-Mutation-Token`, `Content-Type: application/octet-stream`, `Idempotency-Key`, and `X-Lighthouse-Filename` sanitization without buffering uploads via multipart parsing.
- **Bounded Envelopes & Immutable Snapshots (`Implemented`)**: Enforces `IngestionPolicy` (`25 MiB` default raw size, `512 MiB` free-disk headroom, idle/total streaming timeouts), incremental UTF-8 CSV checks preserving exact bytes/BOM, stdlib ZIP EOCD + OOXML inspection without extraction (`max_xlsx_entries=2048`, `200 MiB` expanded / `100 MiB` member / `250x` ratio limits, no external `.rels`, macros, symlinks, encrypted archives, or XML entities), `ingestion_records` Alembic migration (`2a4f9d7c1b08`), workspace ingestion lock, and startup/idempotent crash reconciliation.
- **Unchanged Scope & Gate Boundaries**: `Part 2.2` spreadsheet parsing, `Part 2.3` listing/preview, `Part 2.4` deletion, `Phase 3+` pipelines, upload UI (`0/10` outreach gate), and acceptance tests `DF-T001`–`DF-T015` remain `NOT IMPLEMENTED`.

### Secure Ingestion Hardening Addendum (`Part 2.1.1`)

- **Hardened XML & Semantic OOXML Package Validation**: `validate_xlsx_envelope` validates `[Content_Types].xml`, all `*.rels`, resolved workbook XML, and incremental `.xml` member streams via encoding-aware `xml.parsers.expat` (`StartDoctypeDeclHandler`, `EntityDeclHandler`, `ExternalEntityRefHandler` disabled, explicit UTF-8/UTF-16 encoding allowlist, `MAX_XML_DEPTH = 64`), traverses `_rels/.rels` `officeDocument` -> workbook `sheet` -> worksheet targets rather than relying on hardcoded filenames, enforces Zip64 EOCD locator bounds before `zipfile.ZipFile`, and treats `max_xlsx_compression_ratio` as configurable (`float | None = 250.0`).
- **Controlled Open-Handle Integrity & Conservative Recovery**: Defines explicit Level 1 readiness checks (`inspect_committed_snapshot_presence`) separate from Level 2 parsing access (`open_verified_source_snapshot` + `open_verified_file_handle`), verifies disk integrity before returning `200 OK` on idempotent replay (`422 DATA_INTEGRITY` on tampering), shields active `asyncio.to_thread` workers via `worker_done` prior to lock release/cleanup, and checks committed DB state via a fresh session on ambiguous transaction exceptions rather than blindly unlinking finalized snapshot files.

---

### Production CSV & XLSX Connectors Addendum (`Part 2.2`)

*(Detailed in [architecture/DATA_CONNECTORS.md](architecture/DATA_CONNECTORS.md).)*

- **Added `polars 2.2.0` (`polars-runtime-32`, MIT) & Rejected `fastexcel 0.22.0`**: Capability probing showed `fastexcel` drops trailing decimals (`123.4500` -> `'123.45'`), normalizes scientific notation (`1.23e+10`), converts error cells to `None`, exposes no `date1904`/format/merge metadata, and **silently trims outer cell whitespace** (`'  padded  '` -> `'padded'`). Production connectors reject `fastexcel` and combine strict RFC-4180 CSV scanning and streaming Expat OOXML XLSX extraction with `polars` `pl.String` Zstd Parquet batching (`pl.scan_parquet(...).sink_parquet(..., compression="zstd")`), AST-restricted strictly to `infrastructure/connectors/` and tests.
- **Canonical Nullable `String` & Isolated Subprocess Worker (`Implemented`)**: Extracts all columns verbatim as nullable `pl.String` (`canonical_v1`), runs inside an isolated supervised child subprocess (`worker_runner.py` with `POLARS_MAX_THREADS=2` and OS wall-clock kill escalation), performs independent parent `verify_parquet_roundtrip()` + SHA-256 verification, registers `connector_materializations` (`8b3c1e9f4a12` with partial unique index on succeeded runs), and reuses verified derived outputs cleanly while rejecting tampered derived files (`422` / `503`).
- **Unchanged Scope & Gate Boundaries**: `Part 2.3` previews/listing, `Part 2.4` deletion, `Phase 3+` profiling/transformations/pipelines, upload/preview UI (`0/10` outreach gate), and acceptance tests `DF-T001`–`DF-T015` remain `NOT IMPLEMENTED`.

---

### Dataset Management & Metadata Registry Addendum (`Part 2.3.1`)

*(Detailed in [architecture/DATASET_MANAGEMENT.md](architecture/DATASET_MANAGEMENT.md).)*

- **Read-Only Registry & History APIs without Extra Migrations (`Implemented`)**: Reuses existing SQLite indexes (`ix_source_snapshots_dataset_created`, `ix_materializations_snapshot_created`) and projects compact `MaterializationSummaryRow` columns (omitting large `config_json`, `schema_json`, and `provenance_json` blobs on list routes) to serve `GET /api/v1/datasets`, `/datasets/{dataset_id}`, `/datasets/{dataset_id}/snapshots`, `/source-snapshots/{snapshot_id}`, `/source-snapshots/{snapshot_id}/materializations`, `/materializations/{materialization_id}`, and `/materializations/{materialization_id}/schema` in constant O(1) SQL queries without N+1 scans.
- **Explicit Version, Integrity & Keyset Contracts (`Implemented`)**: Distinguishes `latest_source_snapshot` / `latest_source_processing_status` from `latest_successful_materialization` (`selection_basis="most_recent_successful_by_created_at_desc"`, `matches_latest_source`), separates processing outcome from `IntegrityVerificationLevel` (`"none"` on lists, `"level_1_presence"` on single-entity details via `inspect_artifact_level1_presence`, never auto-hashing on lists), binds opaque base64url JSON v1 keyset cursors across collection/parent/sort/status filter (`(created_at_utc DESC, id DESC)`), enforces strict persisted metadata schema validation (`422 DATA_INTEGRITY`), and blocks cross-site browser metadata reads via `verify_metadata_read_request` + `Cache-Control: no-store`.
- **Unchanged Scope & Gate Boundaries**: Tabular row previews (`Part 2.3.2`), dataset deletion (`Part 2.4`), `Phase 3+` profiling/transformations/pipelines, dataset management/preview UI (`0/10` outreach gate), and acceptance tests `DF-T001`–`DF-T015` remain `NOT IMPLEMENTED`.

---

### Bounded Data Preview Engine Addendum (`Part 2.3.2`)

*(Detailed in [architecture/DATA_PREVIEWS.md](architecture/DATA_PREVIEWS.md).)*

- **Verified Staging Copy & Literal Polars `pl.nth` Projection (`Implemented`)**: `GET /api/v1/materializations/{materialization_id}/preview` acquires `WorkspaceIngestionLock`, verifies committed metadata/ownership/`CANONICAL_DATASET` parity, streams the derived Parquet file once through `copy_verified_file_to_destination()` into `staging/prv_<id>/verified.parquet` (Level 2 SHA-256 verification before reading), validates physical Parquet schema and zero-column `pl.len()` row-count parity, and projects exact caller-ordered columns via `pl.nth(pos)` + `.slice(offset, limit)` inside the existing supervised worker (`worker_runner.py`).
- **UTF-8 Truncation, 1 MiB JSON Budget & Authoritative Source Provenance (`Implemented`)**: Shortens only cells `> 2,048` UTF-8 bytes on valid code-point boundaries with separate `truncated_cells` metadata, maps every returned canonical row via O(log R) `SourceRowMapper` over complete internal `provenance_json` (`source_row_ranges`), and enforces exact wire UTF-8 compact JSON size (`<= 1,048,576` bytes) via binary-search prefix reduction (`next_offset` advances only by `returned_rows`, returning `413 PAYLOAD_TOO_LARGE` if even 1 row exceeds budget).
- **Unchanged Scope & Gate Boundaries**: Part 2.3.3 integration/acceptance, dataset deletion (`Part 2.4`), `Phase 3+` profiling/transformations/pipelines, dataset/preview UI (`0/10` outreach gate), and acceptance tests `DF-T001`–`DF-T015` remain `NOT IMPLEMENTED`.

### Dataset Management & Preview Integration Closure (`Part 2.3.3`)

- **Confirmed Combined Budget Correction (`Implemented`)**: `read_verified_parquet_preview_page()` + `ensure_ascii=False` inside `worker_runner.py` enforce compact UTF-8 JSON row-budget bounds before writing `worker_result.json`, preventing `max_worker_output_bytes` (`2 MiB`) from rejecting valid `5,000`-cell / `2,048`-byte wide previews with `503 WORKER_FAILED` prior to HTTP `1 MiB` response trimming (`413 PAYLOAD_TOO_LARGE` when even 1 row exceeds budget).
- **Clarified Deadline & Lock Boundaries (`Implemented`)**: `preview_deadline_seconds = 15.0` strictly bounds isolated child subprocess execution (`408 WORKER_TIMEOUT`), not lock acquisition, parent Level 2 staging copy, mapping, or serialization; live Chrome + Vite proxy end-to-end checks (`frontend/scripts/verify_dataset_management_live.mjs`) and portable low-compressibility benchmarks (`backend/scripts/benchmark_previews.py`) are verified.
- **Unchanged Scope & Gate Boundaries**: Dataset deletion (`Part 2.4`), `Phase 3+` profiling/transformations/pipelines, dataset/preview UI (`0/10` outreach gate), and acceptance tests `DF-T001`–`DF-T015` remain `NOT IMPLEMENTED`.

---

### Structural Profiling Foundation (`Part 3.1.1`)

- **Full-Coverage Aggregate Profiling (`Implemented`)**: Structural profiling reads canonical nullable `String` Parquet once through one bounded lazy aggregate query, validates actual row count and schema, and does not sample or create cleaned/canonical replacements.
- **Conservative Structural Semantics (`Implemented`)**: Actual null, exact empty string, whitespace-only and non-blank values are mutually exclusive. Candidate missing markers use exact case-insensitive ASCII matching after observational trimming and remain observations within non-blank values.
- **Privacy and Preservation (`Implemented`)**: Results contain only aggregate counts, ratios and bounded structural metadata. Profiling does not retain raw values or per-value hashes and does not modify source or canonical files.
- **Scope Boundary**: No profile persistence, migration, API route, automatic execution, production worker, semantic inference, quality scoring or transformations are introduced. Detailed contract is in [architecture/DATA_PROFILING.md](architecture/DATA_PROFILING.md).

### Semantic and Statistical Profiling Foundation (`Part 3.1.2`)

- **Evidence-Only Semantics (`Implemented`)**: Numeric, Boolean and supported date categories are lexical observations, not business-type assignments or transformations.
- **Fixed ASCII and Unicode Policies (`Implemented`)**: Numeric and marker matching use explicit ASCII grammar; whitespace uses a fixed Unicode White_Space character set.
- **Exact Cardinality and Duplicates (`Implemented`)**: Cardinality and complete-row duplicate groups use exact canonical equality, preserve null/empty distinctions and never retain group labels or row positions.
- **Aggregate Privacy (`Implemented`)**: Extended profiles contain only aggregate counts, ratios, length totals and unlabelled distributions.
- **Scope Boundary**: No profile persistence, API route, automatic execution, worker orchestration, quality scoring or transformations are introduced.

### Production Profiling Service (`Part 3.1.3`)

- **Manual Production Execution (`Implemented`)**: Profiling is initiated only through the materialization profile POST route.
- **Verified Artifact Staging (`Implemented`)**: A Level 2 checksum copy is exclusive operation-owned staging before supervised execution.
- **Supervised Worker (`Implemented`)**: Profiling runs in an isolated subprocess with Polars thread configuration, deadline and bounded IPC.
- **Persistent Aggregate Reuse (`Implemented`)**: Complete profiles are stored in `profiling_records` and exact deterministic identities are reused.
- **Deletion Integration (`Implemented`)**: Profile dependencies and deletion transaction removal are included in the authoritative dataset lifecycle.

### Profiling Final Integration & Acceptance (`Part 3.1.4`)

- **Closed-Schema & Non-Finite Rejection (`Implemented`)**: `validate_extended_profile_payload_contract()` enforces exact allowlisted keys across all 15 nested schemas, exact population/bucket orders, non-finite JSON rejection across worker IPC and repository loads, and preserves incompatible historical DB rows untouched while returning `422 PROFILE_INTEGRITY_FAILED` on inspection.
- **Cross-Analyzer Parity & Resource Mapping (`Implemented`)**: Structural missing-marker matching is restricted to ASCII strings matching semantic profiling (`^[\x00-\x7F]+$`), with algorithm bump `polars_full_aggregate_v2` / `polars_full_extended_aggregate_v2`, and `max_columns` / serialized size limits consistently map to `413 PROFILING_RESOURCE_LIMIT_EXCEEDED`.
- **Unchanged Scope & Gate Boundaries**: `Parts 3.2.2–3.2.3`, Phase `3.3+` (transformations, recommendations, quarantine, pipeline execution), frontend feature UI (`Part 6.1`, `0/10` user outreach gate), real-POSIX interruption/memory enforcement verification, and `DF-T001`–`DF-T015` remain `NOT IMPLEMENTED`.

### Quality Assessment Domain Foundation (`Part 3.2.1`)

- **Hybrid Observations & Configurable Expectations (`Implemented`)**: Separates non-penalizing `QualityObservation`s from configurable `QualityExpectation`s, produces no universal default quality score without configured expectations, preserves `ACCURACY` and `TIMELINESS` as unsupported from profiles alone, and isolates `CRITICAL` rule failures/unevaluated evidence from numerical `rule_satisfaction_score` (`passed / (passed + failed)`). See [DATA_QUALITY_ASSESSMENT.md](architecture/DATA_QUALITY_ASSESSMENT.md).
- **Controlled Metric Registry, Exact Arithmetic & Bounds (`Implemented`)**: Built-in `71`-metric versioned registry (`quality_metric_registry_v1`) with strict `QualityPopulation` separation, zero-denominator undefined states (never `0%`/`100%`/`NaN`), exact `Fraction` ratios (`ExactRatio`) and bounded 12-digit canonical `Decimal` thresholds (`0.9500 == 0.95`, `-0 == 0`), `128`-rule / `256 KiB` bounds, duplicate predicate rejection, literal column preservation, and `v2`-only profile adaptation reusing `validate_extended_profile_payload_contract()`.
- **Scope Boundary (`3.2.1`–`3.2.2`)**: Pure domain only; production persistence, migrations, APIs, paginated observation retrieval, and deletion integration (`Part 3.2.3`) and `Phase 3.3+` remain `NOT IMPLEMENTED`.

### Deterministic Quality Scoring Engine (`Part 3.2.2`)

- **Exact Arithmetic Evaluation (`Implemented`)**: `evaluate_quality_assessment()` in `domain/quality_evaluation.py` evaluates `eq`/`ne`/`gt`/`gte`/`lt`/`lte` strictly with `int` counts and `Fraction(Decimal)` ratios (`ExactRatio.as_fraction`), yielding `pass`, `fail`, or `not_evaluated` (`ZERO_DENOMINATOR` / `EVIDENCE_UNAVAILABLE`) while preserving `observation_only` (`rule_satisfaction_score=None`, `evaluation_coverage=None`), coexisting severity/completeness flags (`QualityOutcomeConditions`), and separate critical failures.
- **Lossless Canonical Result & Size Budget Insight (`Implemented`)**: Canonical serialization compacts redundant per-observation fields while preserving complete `QualityEvidenceIdentity` lineage and deterministic ordering; 3-layer validation rejects structural, internal accounting, and semantic threshold mismatches; 256-column (`14,360`-observation) serialized payloads measure `~3.86 MB` (`3,859,888 B`), establishing that `Part 3.2.3` needs bounded paginated retrieval or dedicated storage limits exceeding profiling's `1 MiB` cap.

### Production Quality Assessment Integration (`Part 3.2.3`)

- **Level 2 Trust Proofs on Creation & Reuse (`Implemented`)**: Production assessments require verified `v2` persisted profile integrity (`profiling_records`), parent materialization ownership consistency, AND Level 2 full streaming SHA-256 verification of the canonical Parquet artifact (`open_verified_canonical_artifact()`) on both creation and exact identity reuse, binding `evidence_trust_boundary = "full_storage_and_artifact_verified"`.
- **Composite Ownership Persistence & Safe Downgrade (`Implemented`)**: Alembic `a7b8c9d0e1f2` adds `uq_profiling_records_ownership` and `quality_assessment_records` with `ON DELETE RESTRICT` composite ownership FKs binding dataset, snapshot, materialization, artifact, profile ID, profile identity fingerprint, and profile SHA-256; non-empty table downgrades fail closed.
- **Bounded APIs & Exact Deletion (`Implemented`)**: Persists complete canonical results up to `8 MiB` (`QualityAssessmentPolicy.max_result_json_bytes`), omits JSON blobs from `/profiles/{profile_id}/assessments` history, caps `/observations` & `/outcomes` responses cleanly within `1 MiB` via complete-item prefix trimming, rejects duplicate/non-finite incoming JSON keys, and deletes `quality_assessment_records` first inside transactional dataset deletion.
- **Unchanged Deferred Scope**: `Parts 3.3.3–3.3.4` (`cast_column`, `remove_exact_duplicates`, persistence, APIs), `Part 3.4+` (recommendations, pipelines, quarantine, recovery), `Part 6.1` feature UI (`0/10` outreach), real-POSIX hard-link interruption verification, and `DF-T001`–`DF-T015` remain `NOT IMPLEMENTED`.

---

### Safe Transformation Foundation & Column/Value Execution (`Parts 3.3.1`–`3.3.2`)

- **Approved Seven Product Decisions & Six-Operation Registry (`Implemented`)**: Pure-domain `domain/transformations.py` defines versioned registry `transformation_operation_registry_v1` over strictly six operations (`rename_columns`, `trim_whitespace`, `replace_values`, `normalize_missing_values`, `cast_column`, `remove_exact_duplicates`), single-operation standalone execution, all-or-nothing conversion failure semantics, explicit `full_row_exact` + `first_input_occurrence` deduplication, explicit manual confirmation (`TransformationAuthorizationBinding`), and bounded configuration contracts (`<= 256 KiB` canonical bytes, exact byte/codepoint column matching).
- **Mandatory Pre-Cast Polars `2.2.0` Safeguards (`Verified by Probes`)**: Direct feasibility probes against `polars 2.2.0` confirmed that native strict casting silently truncates Decimal excess scale (`100.005 -> 100.00`), accepts Int64 leading zeros (`"000123" -> 123`), accepts leading whitespace in `str.to_date(..., strict=True, exact=True)` (`" 2026-12-16"`), limits Decimal precision to `38`, and normalizes `-0.00` sign to `0.00`. `validate_int64_literal()`, `validate_decimal_literal()`, `validate_boolean_literal()`, and `validate_date_literal()` establish mandatory pure-domain pre-cast validation rules prior to any engine execution (`Part 3.3.3`).
- **Separate Derived Typed Representation (`Implemented`)**: Introduces `transformed_tabular_v1` cleanly separate from `canonical_v1` because `preview_reader.py` and `infrastructure/profiling.py` strictly reject non-`pl.String` columns; future `Part 3.3.4` outputs will publish immutably under `ArtifactCategory.PROCESSED_OUTPUT` while keeping originals untouched. See [DATA_TRANSFORMATIONS.md](architecture/DATA_TRANSFORMATIONS.md).
- **Single-Module Positional Polars Execution & Bounds (`Part 3.3.2`–`3.3.3 COMPLETE WITH WARNINGS`)**: Accepted for documented Windows development scope. `infrastructure/transformations.py` now implements all six registered operations (`rename_columns`, `trim_whitespace`, `replace_values`, `normalize_missing_values`, `cast_column`, `remove_exact_duplicates`) inside a single cohesive module keeping `polars` isolated inside `infrastructure/`. Columns are addressed strictly via `pl.nth(col.position)`; string columns are byte-budgeted (`DEFAULT_MAX_DECODED_UTF8_BYTES = 128 MiB`) and replacement expansions checked prior to materialization; `cast_column` validates every non-null value all-or-nothing against `Int64`/`Decimal(1..38)`/`Boolean`/`Date` grammars (catching Polars year `0000` acceptance via `dt.year() >= 1`, silent Decimal scale truncation, and Int64 leading zeros, while counting only non-null converted cells and reporting schema dtype change distinctly); and `remove_exact_duplicates` performs full-row exact `first_input_occurrence` deduplication across all 5 types backed by compact Arrow `DuplicateLineageEvidence` (`bounded_sidecar_artifact` above `4,096` rows, inline `explicit_survivor_map` at/below `4,096` rows) and non-hash `verify_duplicate_lineage_evidence()` partition, single-representative uniqueness (`n_unique() == height`), & multi-column `.eq_missing` verification while preserving `trust_boundary = "in_memory_identity_consistency_only"` (deferring cryptographic/storage confirmation and HTTP APIs to Part `3.3.4`).

### Production Transformation Integration & Final Acceptance (`Part 3.3.4`)

- **Canonical-Only HTTP Exposure & Single-Use Manual Authorization (`Implemented`)**: Public HTTP endpoints (`POST /plan`, `POST /authorize`, `POST /execute`) accept only succeeded `canonical_v1` materializations (keeping derived-input `transformed_tabular_v1` transformations internal until multi-hop ownership/UI semantics are approved in Part `3.4+`/`Phase 4`). Execution requires an explicit server-issued HMAC-SHA256 confirmation token (`lh_trauth_v1`, `max_confirmation_token_length = 2,048`, TTL `600s`, `explicit_confirmation=True`) bound to exact dataset, materialization, input artifact/SHA-256/schema, configuration fingerprint, operation/registry/engine versions, and unique nonce hash; failed tokens cannot be replayed (`409 TRANSFORMATION_AUTHORIZATION_CONSUMED`), while exact succeeded executions can replay or reuse immutably (`200 OK`) after full persisted & on-disk SHA-256 verification.
- **Supervised Execution, Alembic `b8c9d0e1f2a3` & Crash-Safe Staging (`Implemented`)**: Reuses `WorkspaceIngestionLock`, Level 2 `copy_verified_file_to_destination`, supervised subprocess isolation (`worker_runner.py` with `POLARS_MAX_THREADS=2`, Win32 `KILL_ON_CLOSE` + memory-cap Job Object, and `.transformation_job_release` handshake), and `StagedTransformationWorkspace` (`staging/tx_<id>/` multi-artifact manifest publishing typed `transformed_tabular_v1` output Parquet and single Zstd `bounded_sidecar_artifact` lineage Parquet exclusively under `outputs/<dataset_id>/<execution_id>/` as `processed_output`). Alembic migration `b8c9d0e1f2a3` adds `transformation_executions` (partial unique index on `logical_execution_id WHERE status = 'succeeded'`, composite `ON DELETE RESTRICT` FKs) and `transformation_authorization_consumptions`; `reconcile_workspace_ingestion` cleans uncommitted outputs and marks crashed `running` attempts `failed` while preserving committed outputs intact (`PART_3_3_FINAL_ACCEPTANCE.md`).
- **Dataset Deletion Integration & Preserved Deferred Boundaries (`Implemented`)**: `DeletionDependencyInventory`, fingerprint computation, `discover_dataset_deletion_dependencies_tx`, and `commit_dataset_metadata_deletion_tx` include transformation executions, `processed_output` output/sidecar artifacts, authorization consumptions, and `ACTIVE_TRANSFORMATION_RUNNING` blockers. Canonical preview (`/preview`) and profiling (`/profiles`) continue rejecting non-`canonical_v1` inputs cleanly. Part 3.4 and Phase 4 were deferred at this milestone; their current status is recorded in the roadmap. `Part 6.1` feature UI (`0/10` outreach gate), real-POSIX hard-link tests, and `DF-T001`–`DF-T015` remain `NOT IMPLEMENTED`.

### Recommendation and Preview Engine Integration (`Part 3.4`)

- **Deterministic Evidence-Backed Persistence (`Alembic c9d0e1f2a3b4`)**: `RecommendationPolicy` bounds request bodies (`64 KiB`), persisted payload bytes (`8 MiB`), pagination limits (`25`/`100` history, `50`/`100` items), and wire responses (`1 MiB`). `recommendation_sets` enforces strict composite `ON DELETE RESTRICT` ownership FKs onto `source_snapshots`, `artifacts`, `connector_materializations`, `profiling_records`, and nullable `quality_assessment_records` (guarded by `IS NOT NULL` checks in `ck_rec_assessment_binding_consistency` to avoid SQL three-valued `UNKNOWN` bypasses) plus unique `set_identity_fingerprint` for exact idempotent reuse (`200 OK`) after full Level 2 canonical Parquet + JSON SHA-256 verification.
- **Read-Only Transformation Impact Simulation & Strict Separation of Authority**: Both `POST /api/v1/recommendation-sets/{id}/items/{item_id}/preview` and `POST /api/v1/materializations/{id}/transformations/preview` share supervised subprocess execution (`simulate_transformation_impact` inside `worker_runner.py` using `prv_<16-hex>` ephemeral staging dirs), enforce live materialization/profile/assessment ownership before simulation, reject non-executable advisories (`409`), reject caller configuration overrides on item-bound previews (`400`), report exact non-overlapping row/cell/failure counts without raw values (`blocked_conversion_failure` vs `executable_verified`), and never issue confirmation tokens or execute persisted transformations.
- **Deletion Integration & Preserved Scope**: `DeletionDependencyInventory`, deterministic plan fingerprints, `discover_dataset_deletion_dependencies_tx`, and `commit_dataset_metadata_deletion_tx` account for and atomically delete dataset-owned `recommendation_sets` before parent assessments and profiles while isolating unrelated datasets. Active deletion journals block recommendation generation, retrieval, and preview (`409`). Phase 4 pipeline work was out of scope at this milestone and is now documented below; Phase 5+, `Part 6.1` UI (`0/10` outreach gate), real-POSIX checks, and `DF-T001`–`DF-T015` remain `NOT IMPLEMENTED`.

### Pipeline Governance and Authorization Outcome Semantics (`Part 4.3`)

- **Persisted Definition and Decision Integrity**: Canonical pipeline-version JSON is checked against every duplicated definition column before approval, authorization, execution, or detail retrieval. Approval decisions are append-only and transition-bound; the current lifecycle state, approval pointer, timestamps, pipeline/version identity, and definition fingerprint must agree with the complete decision chain.
- **Single-Use Execution Lifecycle**: A short SQLite `BEGIN IMMEDIATE` transaction verifies the exact source snapshot and materialization context and commits the authorization nonce before isolated execution; no database transaction is held during worker execution. The authorization is never rolled back or reusable. Catchable success, worker failure/timeout, cancellation, and publication failure finalize its ledger row as `succeeded` or `failed` with a completion timestamp and stable error code.
- **Crash Boundary**: Part 4.4 adds persisted worker identity and startup reconciliation for authorizations left `started` or `running`. The nonce remains consumed through every terminal or indeterminate outcome; no recovery path retries execution or treats incomplete evidence as success. Migration `d1e2f3a4b5c6` remains unchanged; the forward lifecycle migration is `e2f3a4b5c6d7`. No release/deployment evidence is available for these migrations.
- **Part 4.3 Verification**: Part 4.3 was accepted with warnings after its backend suite passed (`368` passed, `1` skipped), and Ruff, formatting, and mypy checks passed.

### Pipeline Worker and Execution Lifecycle (`Part 4.4`)

- **Durable Lifecycle and Lock Ownership**: A generated execution ID is stored with the single-use authorization before worker launch. Authorization consumption, worker startup recording, execution, and outcome finalization occur while holding the existing `WorkspaceIngestionLock`; no SQLite transaction is held across worker execution. The worker PID and UTC start time are committed before its release handshake, and the supervisor terminates the child if any post-spawn startup setup fails.
- **Crash Recovery and Failure Semantics**: `reconcile_workspace_ingestion()` rechecks incomplete authorization rows while holding the workspace lock. It binds each pipeline manifest to its `pipex_` staging-directory execution ID and, when present, the persisted authorization's execution and dataset IDs. Before cleanup it compares the complete database artifact set to manifest IDs, dataset, category, relative paths, checksums, and sizes; absent authorization plus absent artifact metadata, partial/conflicting metadata, or unverified output preserves the manifest, staging directory, and published files. Interrupted executions with safely removed uncommitted staging become `failed`; active workers, malformed or misbound manifests, conflicting metadata, surviving outputs without staging, and incomplete cleanup remain `indeterminate` where the lifecycle permits. Reconciliation is idempotent and never publishes, resumes, or replays work.
- **Persistence and Migration**: Migration `e2f3a4b5c6d7` adds nullable execution identity/worker/recovery fields for compatibility with existing Part 4.3 rows, a unique partial execution-ID index, and transition/immutability guards. Legacy rows remain readable and are reconciled conservatively. Downgrade is allowed only when no new lifecycle evidence would be discarded; no historical migration was rewritten.
- **Acceptance Verification**: `372` backend tests passed and `1` skipped. The required lock/sync, Ruff, formatting, and mypy checks passed. Part 4.1–4.3 regression suites passed (`37` tests), and Windows-specific storage/worker regressions passed (`9` tests). Native POSIX behavior remains unverified; the historical Windows staged-Parquet `FileNotFoundError` remains unresolved. Migration release/deployment status is unverified.
