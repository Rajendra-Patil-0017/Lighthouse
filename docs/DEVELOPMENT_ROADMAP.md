# Development Roadmap

> **Note:** Production feature-specific UI workflows (`Phase 6`) require contacting at least **10 potential users** and recording outreach results honestly (`0/10` recorded so far). Developer has authorized starting **Part 1.4** frontend foundation research/architecture before finishing outreach, while detailed feature workflows remain provisional hypotheses until outreach completes.

## Phase 0 — Technical Feasibility

| Part | Title | Status | Notes |
|---|---|---|---|
| 0.1 | Development environment verification | COMPLETE | Initial audit identified Store Python, uv, RAM, and OneDrive issues. |
| 0.1.1 | Environment remediation verification | COMPLETE | Verified `uv 0.13.12`, managed Python `3.12.16`, `D:\Lighthouse` relocation, stdlib & temp venv checks (22/22 PASS; RAM & `.npmrc` warnings noted). |
| 0.2 | Experimental workspace setup | COMPLETE (with warnings) | Root Git repo, `lighthouse-lab`, `uv.lock`, smoke tests, `AGENTS.md`, and `docs/` accepted. |
| 0.3 | Data ingestion feasibility | COMPLETE (with warnings) | `EXP-02A`–`EXP-02H` accepted with warnings; Part 0.4 XML audit clarified `XlsxWriter` default `<v>0</v>` and opt-in `truncate_ragged_lines`. |
| 0.4 | Processing and storage benchmarks | COMPLETE (with warnings) | `EXP-03A`–`EXP-03H`, pre-cast decimal guard, Parquet/SQLite checks, and 10–1,000-row adaptive benchmarks accepted; 10k/100k deferred by adaptive RAM policy. |
| 0.5 | Reliability feasibility | COMPLETE (with warnings) | `EXP-04A`–`EXP-04H`, lifecycle, drift, approvals, contracts, financial bounds, abrupt child crashes, deletion, and worker isolation accepted. |

## Phase 1 — Production Foundation

| Part | Title | Status | Notes |
|---|---|---|---|
| 1.1 | Project architecture and repository | COMPLETE (with warnings) | `backend/` (`lighthouse-engine`), domain invariants, `AppConfig`, path safety, structured errors, allowlisted logging, and `PRODUCTION_ARCHITECTURE.md` accepted. |
| 1.2 | Backend foundation | COMPLETE | FastAPI app factory, `/api/v1` health/ready/info, Pydantic schemas, HTTP error sanitization, server-generated `X-Request-ID`, `TrustedHostMiddleware`, `mypy`, and Part 1.1–1.2 security hardening. |
| 1.3 | Database and storage foundation | COMPLETE | SQLite `WAL`/`FULL` engine, Alembic (`6e11cee40bf5`), `datasets`/`artifacts`/`source_snapshots` metadata schema, exclusive artifact storage, bounded SHA-256 integrity, and DB readiness/lifespan checks (Parquet processing deferred to Phase 2+). |
| 1.4 | Frontend foundation | COMPLETE WITH WARNINGS | Divided into `1.4.1`, `1.4.2`, `1.4.2.1`, `1.4.3`, `1.4.4`; *Modern Engineering Studio* direction approved; outreach `0/10` still required before locking Phase 2–6 feature workflows. |
| 1.4.1 | UI/UX research & design strategy | COMPLETE | Competitive/visual research, IA, 3 conceptual directions, contrast-audited tokens, reliability UX rules, and Google Stitch design brief in `docs/design/`. |
| 1.4.2 | Google Stitch MCP design exploration | COMPLETE | Generated & exported 3 desktop Shell/Overview concepts (`projects/16853736077128776545`) in `docs/design/stitch/direction-{a,b,c}/`; developer selected Hybrid (*Modern Engineering Studio*). |
| 1.4.2.1 | Design refinement & implementation handoff | COMPLETE | Unified *Modern Engineering Studio* Dark/Light Overviews, System & Settings, States (B–G), Mobile (`390×844`), `DESIGN.md`, `DESIGN_HANDOFF.md`, `REFINEMENT_REPORT.md`, and Stitch asset `77b2db5f50c241cb8a826db1e7428424`. |
| 1.4.3 | Frontend implementation | COMPLETE | Production React 19 + TypeScript + Vite 6 + Tailwind v4 + TanStack Query foundation shell in `frontend/` implementing `DESIGN.md`, Light/Dark/System themes, and `/api/v1` readiness wiring. |
| 1.4.4 | Backend integration & visual verification | COMPLETE WITH WARNINGS | Technically accepted with documented warnings: Vite `502`/`504` proxy classification, full-body timeout, `503`/cancellation/stale handling, drawer focus restoration, Windows Chrome verification (`1440×900`–`320×800`), screenshots, and portable scripts in `frontend/scripts/`. Standalone `dist/` serving and non-Windows/Firefox/Safari remain deferred. |

## Phase 2 — Data Ingestion and Storage

| Part | Title | Status | Notes |
|---|---|---|---|
| 2.1 | Secure file ingestion | COMPLETE (pending developer review) | `IngestionPolicy`, mutation security (`/api/v1/security/mutation-token`), `POST /api/v1/datasets/ingest`, streaming limits, CSV/XLSX envelope defenses, immutable snapshots, `ingestion_records` migration (`2a4f9d7c1b08`), and startup crash reconciliation. |
| 2.1.1 | Secure ingestion audit & hardening | COMPLETE (pending developer review) | Hardened Expat XML parser, semantic OOXML traversal, ZIP64 preflight, nullable compression ratio, Level 2 open-handle snapshot verification (`open_verified_source_snapshot`), ambiguous-commit recovery, cooperative worker cancellation lock lifetimes, replay integrity checks, and portable `frontend/scripts/verify_ingestion_live.mjs`. |
| 2.2 | CSV and Excel connectors | COMPLETE (pending developer review) | Preservation-first strict RFC-4180 CSV & Expat OOXML XLSX extractors (rejected `fastexcel` for preservation loss), `polars 2.2.0` canonical nullable `String` Zstd Parquet outputs, isolated supervised worker subprocess, `connector_materializations` (`8b3c1e9f4a12`), `GET /connector-info`, `POST /materialize`, startup crash reconciliation, 10k-row adaptive benchmarks, and `frontend/scripts/verify_connector_live.mjs`. |
| 2.3 | Dataset management | COMPLETE (pending developer review) | Divided into `2.3.1` (dataset management metadata foundation), `2.3.2` (bounded data preview engine), and `2.3.3` (integration & acceptance). Integrated `Part 2.3` verification (`12/32` original milestones upon review). |
| 2.3.1 | Dataset management foundation & metadata registry | COMPLETE (pending developer review) | Keyset-paginated dataset registry, snapshot/materialization histories, ordered registered schema API, O(1) SQLite window queries, Level 1 presence isolation, strict persisted JSON validation, and cross-origin metadata read protection. See [DATASET_MANAGEMENT.md](architecture/DATASET_MANAGEMENT.md). |
| 2.3.2 | Bounded data preview engine | COMPLETE (pending developer review) | Explicit materialization previews (`GET /api/v1/materializations/{materialization_id}/preview`), single-pass Level 2 verified staging (`copy_verified_file_to_destination`), literal `pl.nth` Parquet scanning, UTF-8 boundary-safe truncation, authoritative O(log R) source-row mapping, 1 MiB JSON response budgeting, and supervised worker timeouts/cancellation. See [DATA_PREVIEWS.md](architecture/DATA_PREVIEWS.md). |
| 2.3.3 | Dataset management integration & acceptance | COMPLETE (pending developer review) | Combined worker IPC + `1 MiB` response budget hardening, historical version isolation, concurrency/lock matrix, low-compressibility benchmarks (`backend/scripts/benchmark_previews.py`), live Chrome + Vite proxy workflow verification (`frontend/scripts/verify_dataset_management_live.mjs`), and Part 2.4 deletion contract. |
| 2.4 | Dataset deletion lifecycle | COMPLETE WITH WARNING (2.4.1–2.4.3 verified; real-POSIX interruption platform check deferred) | Substages: `2.4.1` (non-destructive planning & authorization), `2.4.2` (crash-safe deletion engine), `2.4.3` (integration & final acceptance). |
| 2.4.1 | Dataset deletion planning & authorization | COMPLETE (pending developer review) | Authoritative SQLite dependency accounting (`discover_dataset_deletion_dependencies_tx`), Level 1 artifact ownership/safety checks (symlink/junction/hardlink/object/location/cross-dataset), deterministic plan fingerprinting, expiring HMAC confirmation tokens, `WorkspaceIngestionLock` revalidation, `GET /deletion-plan`, `POST /deletion-authorization`, and Part 2.4.2 contract (`execution_available=false`, zero destructive deletion). See [DATASET_DELETION.md](architecture/DATASET_DELETION.md). |
| 2.4.2 | Crash-safe deletion execution | COMPLETE WITH WARNING | Durable deletion journal (`c4e9a1f2b803`), exact complete-token replay digest (`d7f1a2b3c4d5`), atomic nonce consumption, operation-owned staged relocation, transactional metadata deletion, pre-commit rollback, post-commit purge, startup reconciliation, execution/status APIs, minimized completion receipts, and interrupted hard-link recovery correction. Real-POSIX abrupt subprocess interruption remains platform-unexecuted. |
| 2.4.3 | Deletion integration and final acceptance | COMPLETE WITH WARNING | Backend, live HTTP, browser/proxy, migration, privacy, concurrency, and replay regressions pass. Portable interrupted-POSIX hard-link simulations pass; the real-POSIX subprocess interruption boundary remains unexecuted on this Windows host. |

## Phase 3 — Data Quality Engine

| Part | Title | Status | Notes |
|---|---|---|---|
| 3.1 | Data profiling engine | COMPLETE WITH WARNINGS | `3.1.1`–`3.1.4` accepted (`14/32` original milestones; Windows-verified scope with cross-platform OS memory limit / POSIX warnings; profiling UI remains in `Part 6.1`). |
| 3.1.1 | Structural profiling and completeness | COMPLETE | Versioned typed configuration/result contracts, deterministic fingerprints, full nullable-String Parquet aggregates, mutually exclusive structural categories, candidate missing-marker observations, strict invariants, bounded computation and synthetic benchmark. No persistence, API or automatic execution. |
| 3.1.2 | Semantic analysis and aggregate statistics | COMPLETE | Versioned semantic contracts, numeric/Boolean/date evidence, representation-risk observations, exact cardinality and duplicate-row aggregates, unlabelled frequency buckets, Unicode code-point and UTF-8 length statistics. No persistence, API or automatic execution. |
| 3.1.3 | Production profiling service | COMPLETE | Manual profiling API, verified canonical staging, supervised worker execution (with Win32 `0x100` process memory + `KILL_ON_CLOSE` Job Object fix), bounded IPC, full dataclass/privacy payload validation, SQLite profile persistence (`e4a1b2c3d4e5` + composite ownership FKs `f1a2b3c4d5e6`) and exact reuse, startup reconciliation, dataset deletion integration, single-pass semantic loop optimization, and live Chrome CDP + Vite verification. |
| 3.1.4 | Final data profiling integration & acceptance | COMPLETE WITH WARNINGS | Closed-schema validation across all 15 nested schemas, cross-analyzer ASCII missing-marker parity (`v2` algorithm bump), Pyrefly clean contracts, consistent `413` resource-limit error mapping, independent randomized correctness oracles, controlled limit-failure matrix, 10-workload adaptive benchmark envelope, Part 3.2 integration contract, and live E2E/regression verification (`Part 6.1` profiling UI remains deferred). |
| 3.2 | Data quality scoring | COMPLETE WITH WARNINGS | `3.2.1`–`3.2.3` accepted for documented Windows development scope (`15/32` = `46.875%` original milestones; Criterion `#65` live IDE diagnostics not executed; real-POSIX & non-Windows checks deferred). |
| 3.2.1 | Quality assessment foundation | COMPLETE | Controlled built-in metric registry (`71` metrics, `quality_metric_registry_v1`), recognized dimensions, explicit populations, exact `Fraction`/`Decimal` thresholds, validated `v2` profile evidence adapter (`validate_extended_profile_payload_contract`), descriptive observations, bounded expectation config (`128` rules / `256 KiB`), duplicate predicate rejection, future rule/result contracts, and `QualityAssessmentIdentity` without DB/API changes. See [DATA_QUALITY_ASSESSMENT.md](architecture/DATA_QUALITY_ASSESSMENT.md). |
| 3.2.2 | Deterministic scoring engine | COMPLETE | Pure domain evaluator (`evaluate_quality_assessment` in `domain/quality_evaluation.py`), exact `int`/`Fraction` comparisons across all `6` operators, `pass`/`fail`/`not_evaluated` rule outcomes, exact satisfaction/coverage ratios, independent severity/critical/incomplete flags, deterministic canonical serialization (`canonical_assessment_result_bytes`), lossless deserialization, SHA-256 result digest, 3-layer validation, and 256-column (`3.86 MB`) footprint measurements. |
| 3.2.3 | Production quality assessment integration | COMPLETE WITH WARNINGS | `QualityAssessmentPolicy`, `AssessmentId`, immutable `quality_assessment_records` with composite ownership FKs (`a7b8c9d0e1f2`, safe non-destructive downgrade), `WorkspaceIngestionLock`, Level 2 verified canonical Parquet & profile trust proofs, ambiguous commit handling, bounded summary/history/observation/outcome APIs (`1 MiB` prefix trimming, strict JSON duplicate/non-finite rejection), dataset deletion planning/execution integration, subprocess crash tests, live Chrome/Vite/Uvicorn verification, and [PART_3_2_3_FINAL_ACCEPTANCE.md](verification/PART_3_2_3_FINAL_ACCEPTANCE.md). |
| 3.3 | Transformation engine | COMPLETE WITH WARNINGS (`3.3.1`–`3.3.3` accepted; `3.3.4` pending developer acceptance) | `15/32` original milestones (`46.875%`) preserved pending developer acceptance (`16/32` = `50%` and `3/4` Phase 3 milestones upon acceptance; `4/4` internal Part 3.3 substages complete; see [PART_3_3_FINAL_ACCEPTANCE.md](verification/PART_3_3_FINAL_ACCEPTANCE.md)). |
| 3.3.1 | Safe transformation foundation | COMPLETE WITH WARNINGS | COMPLETE — accepted with documented Windows development scope warnings (`domain/transformations.py`, versioned 6-operation registry, strict pre-cast `Int64`/`Decimal`/`Boolean`/`Date` validators, `transformed_tabular_v1` schema prediction, conservation accounting, lineage, execution identity, authorization binding, Polars `2.2.0` probes, `283` non-overlapping backend passes + `1` POSIX skip, Pyrefly clean, and [DATA_TRANSFORMATIONS.md](architecture/DATA_TRANSFORMATIONS.md)). |
| 3.3.2 | Safe column and value operations | COMPLETE WITH WARNINGS | Part 3.3.2 COMPLETE — accepted with documented Windows development scope warnings (`infrastructure/transformations.py` internal Polars `2.2.0` execution for `rename_columns`, `trim_whitespace`, `replace_values`, and `normalize_missing_values`; `pl.nth` positioning, expansion preflight bounds, null-aware accounting, identity lineage, `12` differential/adversarial/privacy tests, `295` non-overlapping backend passes + `1` POSIX skip, Pyrefly `0` errors / `1` suppressed; HTTP/DB/casting/dedup deferred to `3.3.3`–`3.3.4`). |
| 3.3.3 | Exact type conversion, duplicate handling and record accounting | COMPLETE WITH WARNINGS | Part 3.3.3 COMPLETE — accepted with documented Windows development scope warnings (`infrastructure/transformations.py` internal Polars `2.2.0` execution of `cast_column` and `remove_exact_duplicates`, `DuplicateLineageEvidence` & `verify_duplicate_lineage_evidence` with single-representative uniqueness check, bounded sidecar/inline lineage, `11` Part `3.3.3` tests, `10k`/`100k`/wide probes, and Pyrefly `0` errors / `0` warnings / `1` suppressed; HTTP/DB/worker publication deferred to `3.3.4`). |
| 3.3.4 | Production integration and final acceptance | COMPLETE WITH WARNINGS (pending acceptance) | `TransformationPolicy`, HMAC-SHA256 manual confirmation tokens (`lh_trauth_v1`, `2,048`-char max), single-use `transformation_authorization_consumptions` & immutable succeeded `transformation_executions` (Alembic `b8c9d0e1f2a3`), supervised subprocess isolation + Win32 Job Object limits, `StagedTransformationWorkspace` exclusive `ArtifactCategory.PROCESSED_OUTPUT` publication (typed `transformed_tabular_v1` + sidecar lineage Parquet), ambiguous-commit & 5-stage `os._exit(9)` crash recovery, bounded plan/authorize/execute/history/detail/lineage APIs (`1 MiB` response budget), full dataset deletion integration, live Uvicorn HTTP verification (`verify_transformations_live.py`), 100k benchmarks, and `318` non-overlapping backend passes (`379` combined total). Derived-input execution remains internal, and transformation UI remains in `Part 6.1`. |
| 3.4 | Recommendation and preview engine | NOT STARTED | |

## Phase 4 — Reusable Pipelines

| Part | Title | Status | Notes |
|---|---|---|---|
| 4.1 | Pipeline domain model | NOT STARTED | |
| 4.2 | Pipeline execution engine | NOT STARTED | |
| 4.3 | Pipeline approval and versioning | NOT STARTED | |
| 4.4 | Worker and execution lifecycle | NOT STARTED | |

## Phase 5 — Reliability and Recovery

| Part | Title | Status | Notes |
|---|---|---|---|
| 5.1 | Data quality contracts | NOT STARTED | |
| 5.2 | Quarantine and duplicate handling | NOT STARTED | |
| 5.3 | Schema drift detection | NOT STARTED | |
| 5.4 | Human-approved recovery | NOT STARTED | |
| 5.5 | Crash-safe publication | NOT STARTED | |

## Phase 6 — Complete User Experience

| Part | Title | Status | Notes |
|---|---|---|---|
| 6.1 | Dataset and profiling workspace | NOT STARTED | Gated on user outreach milestone. |
| 6.2 | Linear pipeline and recovery workspace | NOT STARTED | Gated on user outreach milestone. |
| 6.3 | Quality dashboard and export | NOT STARTED | Gated on user outreach milestone. |

## Phase 7 — Verification and Release

| Part | Title | Status | Notes |
|---|---|---|---|
| 7.1 | Comprehensive product audit | NOT STARTED | |
| 7.2 | NGO case study and release preparation | NOT STARTED | Uses synthetic data only. |
| 7.3 | Final regression and release gate | NOT STARTED | |
