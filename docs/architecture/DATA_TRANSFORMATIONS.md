# Lighthouse Safe Data Transformation Engine (`Parts 3.3.1`–`3.3.4`)

> **Milestone Status:**
> - `Part 3.3.1` (Safe Transformation Foundation — versioned 6-operation registry, pure domain configuration/schema/accounting/lineage/identity/authorization contracts, and Polars `2.2.0` feasibility probes): **COMPLETE — accepted with documented Windows development scope warnings** (`4329d7cc8`).
> - `Part 3.3.2` (Safe Column & Value Operations — deterministic internal Polars `2.2.0` execution in `infrastructure/transformations.py` for `rename_columns`, `trim_whitespace`, `replace_values`, and `normalize_missing_values`): **COMPLETE — accepted with documented Windows development scope warnings** (`8c09670`).
> - `Part 3.3.3` (Exact Type Conversions, Duplicate Removal & Complete Record Accounting — `cast_column` and `remove_exact_duplicates` internal execution plus `DuplicateLineageEvidence` & `verify_duplicate_lineage_evidence`): **COMPLETE — accepted with documented Windows development scope warnings** (`4a1fe11`).
> - `Part 3.3.4` (Production Transformation Integration & Final Acceptance — supervised worker execution, HMAC-SHA256 manual authorization, SQLite persistence `b8c9d0e1f2a3`, exclusive `processed_output` publication, crash recovery, deletion integration, and bounded APIs): **COMPLETE WITH WARNINGS — pending developer acceptance** (reconciled in [PART_3_3_FINAL_ACCEPTANCE.md](../verification/PART_3_3_FINAL_ACCEPTANCE.md); `15/32` overall = `46.875%` preserved until developer acceptance, advancing to `16/32` = `50%` upon acceptance). `Part 3.4` recommendations and `Part 6.1` transformation UI remain **NOT IMPLEMENTED**.

---

## 1. Confirmed Part 3.3 Product Requirements

1. **Six core operation families only**: `rename_columns`, `trim_whitespace`, `replace_values`, `normalize_missing_values`, `cast_column`, and `remove_exact_duplicates`.
2. **One operation per standalone execution**: Single configured operation per execution (simultaneous multi-column renames and multi-entry replacement maps are single operations; multi-step pipelines belong to Phase 4).
3. **All-or-nothing strict conversion**: Any unconvertible non-null cell under `cast_column` rejects the entire run; invalid cells are never coerced to `null` or left in a typed output column.
4. **Exact full-row deduplication only**: Requires explicit authorization; retains the first input occurrence in original order. Business-key conflict resolution, fuzzy matching, and arbitrary survivor selection are excluded.
5. **Immutable derived outputs**: Future execution (`Part 3.3.4`) emits new versioned artifacts under `ArtifactCategory.PROCESSED_OUTPUT` (`outputs/<dataset_id>/<execution_id>/`) while keeping original sources and `canonical_v1` inputs untouched.
6. **Narrow type-conversion target scope**: Supports signed `Int64`, exact fixed-point `Decimal(precision, scale)`, `Boolean`, and explicit `Date`. Float64, datetime, timezone, and type inference are prohibited.
7. **Explicit manual confirmation**: Profiling observations or failed Part 3.2 quality expectations never trigger or authorize data modifications automatically.

---

## 2. Versioned Contracts & Module Structure (`domain/transformations.py`)

Pure stdlib + `lighthouse_engine.errors` + domain-sibling imports only (zero `polars`, database, HTTP, or filesystem dependencies):

- `TRANSFORMATION_OPERATION_REGISTRY_VERSION = "transformation_operation_registry_v1"`
- `TRANSFORMATION_CONFIGURATION_VERSION = "transformation_configuration_v1"`
- `SAFE_TRANSFORMATION_ENGINE_VERSION = "safe_transformation_engine_v1"`
- `TRANSFORMATION_RESULT_EVIDENCE_VERSION = "transformation_result_evidence_v1"`
- `TRANSFORMED_REPRESENTATION_VERSION = "transformed_tabular_v1"`
- `TRANSFORMATION_AUTHORIZATION_BINDING_VERSION = "transformation_authorization_binding_v1"`

| Operation ID | Version | Allowed Input Types | Schema Names Change | Values Change | Logical Types Change | Row Count Changes | Preserved Guarantees |
|---|---|---|---|---|---|---|---|
| `rename_columns` | `1.0.0` | `String`, `Int64`, `Decimal`, `Boolean`, `Date` | Yes | No | No | No | Positions, logical types, cell values, row count & order |
| `trim_whitespace` | `1.0.0` | `String` | No | Yes | No | No | `None -> None`, `"" -> ""`, interior spaces preserved |
| `replace_values` | `1.0.0` | `String` | No | Yes | No | No | Exact whole-value case-sensitive simultaneous match |
| `normalize_missing_values` | `1.0.0` | `String` | No | Yes | No | No | Explicit markers/flags only; never infers from profiling |
| `cast_column` | `1.0.0` | `String` | No | Yes | Yes | No | All-or-nothing strict conversion, no `Float64`, leading-zero protection |
| `remove_exact_duplicates` | `1.0.0` | `String`, `Int64`, `Decimal`, `Boolean`, `Date` | No | No | No | Yes | Null-aware exact full-row equality, first occurrence order & survivor lineage |

---

## 3. Exact Configuration Policies & Bounds

### Configuration Bounds

- Max columns / rename mappings: `256` (`MAX_TRANSFORMATION_COLUMNS`, `MAX_RENAME_MAPPINGS`), matching `ConnectorResourcePolicy` and `StructuralProfilingPolicy`.
- Max column name length: `1_024` UTF-8 bytes (`MAX_COLUMN_NAME_UTF8_BYTES`), rejecting empty/whitespace-only names and `__lh_`-prefixed reserved provenance names without trimming or Unicode normalization.
- Max `replace_values` mappings: `128` (`MAX_VALUE_REPLACEMENT_MAPPINGS`).
- Max `normalize_missing_values` markers: `32` (`MAX_MISSING_MARKERS`).
- Max Boolean tokens per side: `32` (`MAX_BOOLEAN_TOKENS_PER_SIDE`).
- Max scalar text value / canonical serialized configuration: `262_144` UTF-8 bytes (`256 KiB`), aligned with `ConnectorResourcePolicy.max_text_utf8_bytes` and `QualityAssessmentPolicy.max_canonical_config_bytes`.

### Per-Operation Semantics

- **`rename_columns`**: Closed `renames` list (`source`, `target`). Simultaneous swap (`A -> B`, `B -> A`) permitted; duplicate sources, duplicate targets, collision with unchanged columns, and all-identity (`A -> A` only) sets rejected. Preserves original column positions and `source_column_ref`.
- **`trim_whitespace`**: Explicit column list (`columns`), `mode` (`leading`, `trailing`, `both`), and pinned `whitespace_policy = "unicode_white_space_v1"` reusing `FIXED_WHITESPACE_CHARACTERS` from `domain/profiling.py`. Leaves `\u200b` (ZWSP) and `\ufeff` (BOM) untouched. Does not coerce trimmed whitespace-only strings (`""`) to `null`.
- **`replace_values`**: Single `String` column, exact literal `from -> to` string mappings applied simultaneously (e.g., `A -> B` and `B -> C` yields `B` and `C`, never chained `C` and `C`). Rejects duplicate sources and all-identity maps.
- **`normalize_missing_values`**: Single `String` column; requires at least one of non-empty `exact_markers` (disallowing `""` and whitespace-only strings if `normalize_whitespace_only=True`), `normalize_empty_string=True`, or `normalize_whitespace_only=True`. Existing `null` stays `null`.
- **`cast_column`** (`Int64`, `Decimal`, `Boolean`, `Date`):
  - **`Int64`** (`validate_int64_literal`): Range `-9223372036854775808`..`9223372036854775807`, ASCII `^[+-]?[0-9]+\Z`. Rejects multi-digit leading-zero tokens (`"000123"`, `"+001"`, `"-001"`, `"00"`) via `LEADING_ZERO_INTEGER_PROTECTED` with no bypass flag; explicit `allow_plus_sign` (`True` default) and `allow_negative_zero` (`False` default) flags prevent unannounced sign loss. Lexically bounded magnitude check prevents arbitrary int parsing overflow.
  - **`Decimal`** (`validate_decimal_literal`): Explicit `precision` (`1..38`, Polars `2.2.0` limit) and `scale` (`0..precision`). ASCII grammar `^[+-]?([0-9]+)(?:\.([0-9]+))?\Z` accepts `"0"`, `"0.25"`, `"0.00"`, `"100"`, `"100.00"`, `"+1.25"`, `"-0.00"`, and rejects `".5"`, `"1."`, `"1e2"`, `"NaN"`, `"Infinity"`, commas, currency symbols, and whitespace. Under the default strict policy, multi-digit leading-zero integer parts (`"000123"`, `"+001"`, `"-001"`, `"000123.00"`, `"001.25"`) are rejected via `LEADING_ZERO_INTEGER_PROTECTED` so Decimal casting cannot silently strip identifier or fixed-width padding (future opt-in formatting-loss authorization would require a separate approved decision). Rejects fractional digits `> scale` (`"100.005"` and `"100.000"` at scale `2`) via `DECIMAL_SCALE_EXCEEDED`, and significant integer digits `> precision - scale` via `DECIMAL_PRECISION_EXCEEDED`. Typed Parquet `Decimal` discards negative-zero sign (`-0.00` reads back as `0.00`); canonical source remains preserved.
  - **`Boolean`** (`validate_boolean_literal`): Case-sensitive non-overlapping `true_tokens` / `false_tokens` (`("true",)` / `("false",)` default). No implicit case folding, trimming, or `"1"`/`"0"`/`""` truthiness coercion.
  - **`Date`** (`validate_date_literal`): One explicit format per run (`YYYY-MM-DD`, `DD/MM/YYYY`, or `MM/DD/YYYY`). Exact ASCII digits/separators, zero whitespace, real Gregorian calendar validity (`0001-01-01`..`9999-12-31`).
- **`remove_exact_duplicates`**: Full-row exact null-aware comparison (`comparison="full_row_exact"`), `retention="first_input_occurrence"`. Preserves leading-zero, decimal-scale, whitespace, case, and Unicode NFC/NFD distinctions in `String` data.

---

## 4. Representation Decision & Compatibility Findings

Typed transformed outputs use **`TRANSFORMED_REPRESENTATION_VERSION = "transformed_tabular_v1"`** rather than `canonical_v1`:

- Existing `preview_reader.py` (`read_verified_parquet_preview_page`) raises `422 DataIntegrityError` if any Parquet column is not `pl.String()`.
- Existing `infrastructure/profiling.py` (`profile_canonical_structural`) rejects any schema whose `canonical_version != "canonical_v1"` or `nullability_policy != "all_nullable_string"`.
- Separating `transformed_tabular_v1` preserves existing `canonical_v1` preview and profiling guarantees intact while allowing future `Part 3.3.4+` / `Phase 4` readers to opt into typed derived Parquet support explicitly.

---

## 5. Disposition Accounting, Lineage, Identity & Future Authorization

- **Conservation (`TransformationDispositionSummary`)**: Enforces `input_row_count = retained_row_count + removed_row_count + quarantined_row_count`, with `quarantined_row_count == 0` in Part 3.3, `output_row_count == retained_row_count`, zero `removed_row_count` for non-dedup operations, no fabricated cell/row counts on `rename_columns`, and non-bool non-negative integer enforcement. Failed conversion runs emit `TransformationFailureEvidence` (`conversion_failure_count >= 1`, `affected_column_name`, zero published output).
- **Lineage (`TransformationLineageContract`, `DuplicateSurvivorMapping`)**: Preserves original input ordinal mapping (`identity_ordinal_preserving` for non-removing ops, `explicit_survivor_map` / future `bounded_sidecar_artifact` without injecting hidden `__lh_` columns into artifacts). Foundation validation enforces count conservation, `0 <= survivor_input_ordinal < removed_input_ordinal < parent_row_count`, unique removed ordinals, non-overlap between removed and survivor ordinals, exact `len(mappings) == removed_row_count` for `explicit_survivor_map`, and (when `retained_input_ordinals` is supplied) strictly ascending order, full disjoint partition across `0..parent_row_count-1`, and survivor membership in retained ordinals. For multi-thousand-row `bounded_sidecar_artifact` deduplication, verifying full sidecar partition coverage and survivor membership across every chunk belongs to the `Part 3.3.3` execution verifier.
- **Deterministic Identity & Privacy**: `TransformationConfiguration.canonical_bytes()` orders order-independent sets (`renames`, `replacements`, `columns`, `exact_markers`, `true_tokens`, `false_tokens`) while preserving exact strings. `TransformationExecutionIdentity` SHA-256 binds `dataset_id`, `input_artifact_id`, `input_artifact_sha256`, `input_representation_version`, `input_schema_fingerprint`, `configuration_fingerprint`, `operation_registry_version`, `engine_version`, `output_representation_version`, and `evidence_schema_version`. Ordinary error payloads omit raw configured values and paths (`test_privacy_boundaries_do_not_leak_sentinels`), while future persisted config columns remain subject to dataset ownership and deletion because configured literals may contain sensitive user strings.
- **Future Authorization Binding (`TransformationAuthorizationBinding`)**: Binds exact input artifact, checksum, schema, configuration, versions, execution identity, and `explicit_confirmation=True`, failing closed via `assert_matches()` on stale input or configuration drift. Actual HMAC token issuance, replay consumption, and execution live in Part 3.3.4.

---

## 6. Verified Polars `2.2.0` Technical Feasibility Probe Results

Executed directly against `backend/` production `polars 2.2.0` (isolated scratch script & automated assertions in `backend/tests/test_transformation_foundation_331.py`):

| Probe | Target | Critical Observed Behavior in Polars `2.2.0` | Required Production Control (Enforced in Part 3.3.1 / 3.3.3) |
|---|---|---|---|
| **A** | `Int64` | `cast(pl.Int64, strict=True)` **accepts** `"000123" -> 123`, `"+001" -> 1`, `"-001" -> -1`, `"-0" -> 0`; rejects whitespace, `42.0`, `1e2`, `1,000`, Unicode digits `१२`, and out-of-range Int64 (`-9223372036854775809`, `9223372036854775808`). | Mandatory `validate_int64_literal` pre-cast check to protect leading-zero identifiers and `-0`. |
| **B** | `Decimal` | Max precision is `38` (`39` raises `InvalidOperationError`). `cast(pl.Decimal(18, 2), strict=True)` **silently truncates** `"100.005" -> 100.00`, `"-100.005" -> -100.00`, `"100.000" -> 100.00`, **accepts** `"1e2"`, `".5"`, `"1."`, and normalizes `"-0.00"` sign to `0.00` (`is_signed() == False`). Rejects `NaN`, `Infinity`, commas, `$`, precision overflow. | Mandatory `validate_decimal_literal` pre-cast guard enforcing exact grammar, fractional length `<= scale`, and significant int digits `<= precision - scale`. |
| **C** | `Boolean` | `cast(pl.Boolean, strict=True)` rejects all string literals (`"true"`, `"false"`, `"1"`, `"0"`); `replace_strict(map, return_dtype=pl.Boolean)` without default rejects any unmapped non-null value while keeping `None -> None`. | Use `validate_boolean_literal` + explicit non-overlapping `replace_strict` mapping in Part 3.3.3. |
| **D** | `Date` | `str.to_date(..., strict=True, exact=True)` **accepts leading whitespace** (`" 2026-12-16" -> 2026-12-16`), while rejecting trailing whitespace (`"03/04/2026 "`), Excel serial `"45000"`, `2023-02-29`, `1900-02-29`, `0000-01-01`; `2024-02-29` & `2000-02-29` accepted. | Mandatory `validate_date_literal` pre-cast check rejecting leading/trailing whitespace & enforcing Gregorian validity. |
| **E** | Missing markers | `pl.when(pl.col(c).is_in(markers)).then(None).otherwise(pl.col(c)).alias(c)` alters only exact matching markers (`.alias(c)` required because `.then(None)` defaults column name to `"literal"`). | Explicit `.alias(column)` and strict separation of `null`, `""`, whitespace, and configured markers. |
| **F** | Whitespace | `FIXED_WHITESPACE_CHARACTERS` (`25` exact Unicode `White_Space` codepoints) and Polars `str.strip_chars(FIXED_WHITESPACE_CHARACTERS)` exclude `\u001c`–`\u001f`, `\u180e`, `\u200b`, and `\ufeff`, whereas Python `str.isspace()` returns `True` for `\u001c`–`\u001f`. | Never use Python `.strip()`/`.isspace()`; pin `FIXED_WHITESPACE_CHARACTERS` (`unicode_white_space_v1`) explicitly. |
| **G** | Replacement | `pl.col(c).replace_strict({"A": "B", "B": "C"}, default=pl.col(c), return_dtype=pl.String)` executes simultaneously (`A->B`, `B->C`, `C->C`), preserving `None`, `""`, Unicode, and literal regex punctuation `".*+?"`. | Use single-call `replace_strict` on bounded pre-validated string maps. |
| **H** | Duplicates | `df.unique(subset=..., keep="first", maintain_order=True)` across scanned Parquet batches preserves original order, treats `(None, "") != ("", None)`, `"001" != "1"`, `"10.00" != "10"`, and NFC vs NFD cleanly. | Retain first ordinal via `.with_row_index` and explicit join (`nulls_equal=True` in Part 3.3.3) for survivor mapping. |
| **I/J** | Typed Parquet & scale | `String`, `Int64`, `Decimal(18, 2)`, `Boolean`, `Date` (with `None`s) round-trip with `equals(..., null_equal=True)`; `1,000` & `10,000` row dedup+Decimal Parquet writes complete in ~`10 ms` / ~`32 ms` (`3,942` B / `27,767` B); `canonical_v1` preview/profiling reject typed Parquet as expected. | Isolate derived outputs under `transformed_tabular_v1` in Part 3.3.4+. |

---

## 7. Future Production Integration Boundaries (Deferred to Part 3.3.2–3.3.4)

- **18-step production execution contract**: Validate request/config -> verify input ownership/checksum/schema -> acquire explicit confirmation binding -> acquire `WorkspaceIngestionLock` -> revalidate identity & authorization -> run bounded supervised worker subprocess (`worker.py` / Job Object `KILL_ON_CLOSE`) -> validate disposition conservation & lineage -> stage & hash `transformed_tabular_v1` Parquet -> exclusive publish to `ArtifactCategory.PROCESSED_OUTPUT` (`outputs/<dataset_id>/<execution_id>/`) -> transactional SQLite commit + startup/crash reconciliation -> update dataset deletion discovery/order (`quality_assessment_records` / transformation executions / artifacts).
- **Verification**: Covered by `backend/tests/test_transformation_foundation_331.py` (`Fixtures A–K`, adversarial validation, privacy & Polars probes), `test_foundation_package.py` static AST boundary checks, `uv run --locked ruff check .`, `ruff format --check .`, and strict `mypy`.

---

## 8. Part 3.3.1 Acceptance Reconciliation

- **Criteria `1–24`**: `PASS` — Verified Git checkpoint (`b73306c`), Ponytail `SKILL.md`, Polars `2.2.0`, 7 confirmed product decisions, pure-domain isolation (`test_foundation_package.py`), deterministic 6-op registry (`TRANSFORMATION_OPERATION_REGISTRY`), strict single-op configs, exact column matching, schema collision checks, simultaneous rename, explicit `unicode_white_space_v1`, literal case-sensitive replacement, explicit missing markers, and separation from profiling observations.
- **Criteria `25–30`**: `PASS` — Verified Int64 (`validate_int64_literal`) and Decimal (`validate_decimal_literal`) leading-zero protection (`"000123"`, `"+001"`, `"-001"`, `"000123.00"`, `"001.25"` rejected cleanly while `"0.25"`/`"0.00"` accepted), Int64/Decimal Polars probes (`38` precision ceiling, silent truncation probe), zero Float64 paths, and explicit non-overlapping Boolean tokens (`validate_boolean_literal`).
- **Criteria `31–40`**: `PASS` — Verified explicit Date format + Gregorian validity + Polars leading-whitespace guard (`validate_date_literal`), null-aware full-row duplicate equality (`test_fixture_i_exact_duplicates_and_typed_parquet_compatibility`, `test_reproducible_polars_220_boundary_probes`), strict conservation & failure contracts (`TransformationDispositionSummary`, `TransformationFailureEvidence`), and strengthened `TransformationLineageContract` invariants.
- **Criteria `41–54`**: `PASS` — Verified `256 KiB` / width / mapping bounds, deterministic canonical JSON & SHA-256 fingerprints, `TransformationExecutionIdentity`, stale-input/config `TransformationAuthorizationBinding`, typed Parquet `transformed_tabular_v1` round-trip (`String`, `Int64`, `Decimal`, `Boolean`, `Date`) and `canonical_v1` protection, reproducible fixtures/adversarial/privacy tests, and `uv lock --check` / `ruff` / `mypy` checks.
- **Criterion `55` (Full backend regression)**: `PASS` within documented native Windows verification (`280` non-`os.link` tests passing in post-edit sandbox run + targeted `3` native Windows `os.link()` deletion tests passing outside sandbox -> `283` non-overlapping passes, `1` POSIX-only skip on `nt`).
- **Criterion `56` (Language-server / Pyrefly diagnostics)**: `PASS` — `meta.pyrefly-1.2.0-win32-x64/bin/pyrefly.exe check` against `domain/transformations.py` and `test_transformation_foundation_331.py` (using `D:\Lighthouse\backend\.venv\Scripts\python.exe`) reported `INFO 0 errors (16 suppressed)`.
- **Criteria `57–64`**: `PASS` — `lighthouse-lab` unmodified (`7` processing/decimal tests freshly re-verified + `44` historical baseline), authoritative docs & future boundaries recorded, staging manifest reviewed cleanly, zero new dependencies/migrations, zero unauthorized Git writes, and `Part 3.3.2`–`3.3.4` unimplemented.

---

## 9. Safe Column & Value Execution (`Part 3.3.2`, `infrastructure/transformations.py`)

### 9.1 Internal Execution Contract & Trust Boundary

- **Entrypoint**: `execute_transformation(frame: pl.DataFrame, *, input_schema: TransformationSchema, configuration: TransformationConfiguration, input_identity: TransformationInputIdentity, authorization_binding: TransformationAuthorizationBinding, max_rows: int = 250_000, max_columns: int = 256, max_cells: int = 5_000_000, max_decoded_utf8_bytes: int = 134_217_728) -> TransformationExecutionResult`.
- **Supported Operations (`Part 3.3.2`)**: `rename_columns`, `trim_whitespace`, `replace_values`, `normalize_missing_values`. Unsupported Part `3.3.3` operations (`cast_column`, `remove_exact_duplicates`) explicitly fail closed with `UnsupportedOperationError`.
- **In-Memory Trust Boundary**: Verifies exact consistency across `input_identity`, `input_schema`, `configuration`, and `authorization_binding` plus `explicit_confirmation=True`, returning `trust_boundary = "in_memory_identity_consistency_only"` (full SHA-256 verification of persisted Parquet artifacts and single-use consumption remain `Part 3.3.4`).

### 9.2 Preservation, Positional Addressing & Safety Mechanics

1. **Physical Input & Output Schema Parity**: Validates exact frame height/width, UTF-8 byte caps, duplicate frame column headers, positional name parity, and exact Polars `DataType` equality (`String`, `Int64`, `Decimal(precision, scale)`, `Boolean`, `Date`) against both `input_schema` and `validate_and_predict_output_schema(...)`.
2. **Positional `pl.nth(col.position)` Projection**: Every execution selects columns strictly by positional index via single-pass `frame.select(exprs)`, eliminating Polars wildcard (`"*"`) ambiguity on literal column names and keeping untouched columns and row order intact without mutating the input `pl.DataFrame`.
3. **Replacement-Expansion Preflight Check**: Before materializing `replace_values`, aggregates matched target-key counts via filtered `group_by` and checks projected total UTF-8 output bytes against `max_decoded_utf8_bytes` (`128 MiB` default), rejecting over-limit expansions with `PayloadTooLargeError`.
4. **Vectorized Null-Aware Accounting**: Uses Polars `.ne_missing(...)` across altered target positions (`any_horizontal` for distinct `affected_row_count`, integer sum for `changed_cell_count`); keeps `changed_cell_count = None` and `affected_row_count = None` for schema-only `rename_columns`.
5. **Typed `String` Empty/Null Safety**: `normalize_missing_values` emits explicit `pl.lit(None, dtype=pl.String).alias(col.name)` and evaluates `normalize_whitespace_only` strictly over `FIXED_WHITESPACE_CHARACTERS` with `len_bytes() > 0` so empty strings (`""`) are never treated as whitespace-only.

### 9.3 Bounded Resource Probe Observations (`polars 2.2.0` on Windows)

Measured sequentially in-process (`backend` isolated Python environment, synthetic in-memory frames, no temporary disk writes):

| Workload | Rows | Cols | Cells | In Bytes | Out Bytes | Changed Cells | Affected Rows | Time (`ms`) | Peak RSS (`MiB`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `small_10x4_trim` | 10 | 4 | 40 | 254 | 234 | 10 | 10 | 173.72 | 49.46 |
| `10k_rows_trim` | 10,000 | 4 | 40,000 | 327,000 | 307,000 | 5,000 | 5,000 | 1.84 | 52.19 |
| `10k_rows_trim_overlap_2cols` | 10,000 | 4 | 40,000 | 327,000 | 302,000 | 7,500 | 5,000 | 4.41 | 52.75 |
| `10k_rows_replace` | 10,000 | 4 | 40,000 | 327,000 | 357,000 | 5,000 | 5,000 | 133.76 | 60.06 |
| `10k_rows_normalize_missing` | 10,000 | 4 | 40,000 | 327,000 | 321,000 | 4,000 | 4,000 | 10.27 | 60.41 |
| `100k_rows_trim` | 100,000 | 4 | 400,000 | 3,270,000 | 3,070,000 | 50,000 | 50,000 | 8.57 | 80.09 |
| `100k_rows_trim_overlap_2cols` | 100,000 | 4 | 400,000 | 3,270,000 | 3,020,000 | 75,000 | 50,000 | 8.41 | 80.09 |
| `100k_rows_replace` | 100,000 | 4 | 400,000 | 3,270,000 | 3,570,000 | 50,000 | 50,000 | 23.04 | 87.12 |
| `100k_rows_normalize_missing` | 100,000 | 4 | 400,000 | 3,270,000 | 3,210,000 | 40,000 | 40,000 | 6.88 | 87.16 |
| `wide_256x100_trim_16cols` | 100 | 256 | 25,600 | 75,840 | 74,240 | 800 | 50 | 104.80 | 88.61 |
| `wide_256x100_rename_all` | 100 | 256 | 25,600 | 75,840 | 75,840 | `None` | `None` | 142.88 | 88.73 |
| `expansion_pass_near_cap` | 100 | 1 | 100 | 100 | 1,000 | 100 | 100 | 3.66 | 88.85 |
| `expansion_reject_above_cap` | 100 | 1 | 100 | 100 | rejected | — | — | 1.62 | 88.85 |

- **Focused Part `3.3.2` Verification**: `57` focused tests (`12` new Part `3.3.2` tests + `42` Part `3.3.1` tests + `3` architecture import-boundary tests in `test_foundation_package.py`) pass with `0` Ruff errors, `0` formatting issues, `0` Mypy issues (`57` source files), and `0` Pyrefly errors (`1` suppressed) on Part `3.3.2` files.
- **Boundary to `Part 3.3.4`**: Strict pre-cast validation/casting (`Int64`, `Decimal`, `Boolean`, `Date`) and `remove_exact_duplicates` are implemented internally in `Part 3.3.3` (Section 10 below); worker subprocess orchestration, SQLite execution records, atomic `ArtifactCategory.PROCESSED_OUTPUT` publishing, and FastAPI routes belong to `Part 3.3.4`.

---

## 10. Exact Type Conversions, Duplicate Removal & Complete Record Lineage (`Part 3.3.3`)

### 10.1 Strict `cast_column` Conversion Policies & Numerical Guarantees

All-or-nothing validation runs across every non-null cell via `_execute_cast_column()` before constructing any converted output column; failures route the first violating value through domain validators (`validate_int64_literal`, `validate_decimal_literal`, `validate_boolean_literal`, `validate_date_literal`), attach `TransformationFailureEvidence` failure reason/count cleanly (without leaking raw values or secret headers), and raise `DataIntegrityError` with caller input untouched:

1. **Int64**: Strictly enforces ASCII `^[+-]?[0-9]+\z`, multi-digit leading-zero protection (`"000123"`, `"+001"`, `"-001"`, `"00"`), exact 19-digit signed bounds (`-(2**63)` to `(2**63)-1`), and `allow_plus_sign` / `allow_negative_zero` options; rejects whitespace, Unicode digits (`"१२"`), scientific notation, and fractional values with zero `Float64` intermediate casts.
2. **Decimal (`1 <= precision <= 38`, `0 <= scale <= precision`)**: Strictly enforces ASCII `^[+-]?[0-9]+(?:\.[0-9]+)?\z`, leading-zero integer protection (`"000123.00"`, `"00.50"`), exact fractional digit count `<= scale` (preventing Polars native silent scale truncation on `"100.005"` / `"100.000"` at scale `2`), and significant integer digits `<= precision - scale` (supporting `precision == scale` such as `Decimal(4, 4)` `"0.1234"` and `Decimal(38, 38)` `"0." + "9"*38`, as well as 38-digit `Decimal(38, 0)` verified under `decimal.Context(prec=60)`). Negative zero (`"-0.00"`) normalizes lexically to non-negative zero sign (`Decimal('0.00')`) upon cast.
3. **Boolean**: Exact case-sensitive membership in pre-validated non-overlapping `true_tokens` / `false_tokens`; zero implicit truthiness, trimming, or lowercasing.
4. **Date (`YYYY-MM-DD`, `DD/MM/YYYY`, `MM/DD/YYYY`)**: Enforces strict ASCII digits/separators without whitespace alongside `str.to_date(..., strict=False, exact=True)` AND `(parsed.dt.year() >= 1) & (parsed.dt.year() <= 9999)` (explicitly guarding against Polars `2.2.0` accepting year `"0000"`, which crashes `datetime.date` extraction).
5. **Conversion Accounting**: Unchanged nulls remain `null` and do NOT count toward `changed_cell_count` or `affected_row_count` (`changed_cell_count = affected_row_count = non_null_count`), while `changed_column_count = 1` records the column physical/logical type change (`canonical_v1` -> `transformed_tabular_v1`). Null positions before and after casting are asserted identical.

### 10.2 Exact Duplicate Removal & Complete Survivor Lineage

- **Full-Row Exact First-Occurrence Semantics (`_execute_remove_exact_duplicates`)**: Preserves original column names (including wildcard `"*"` and internal-like headers via temporary internal aliases `__c0..__c{W-1}`), original row order, and exact physical types (`String`, `Int64`, `Decimal`, `Boolean`, `Date`) with `nulls_equal=True` across all columns, producing clean output frames with zero hidden provenance columns.
- **Bounded Hybrid Lineage Evidence (`DuplicateLineageEvidence` + `verify_duplicate_lineage_evidence`)**:
  - For inputs `<= max_inline_lineage_rows` (`4,096` default): emits `lineage_strategy = "explicit_survivor_map"` with full `DuplicateSurvivorMapping` pairs and `retained_input_ordinals`.
  - For larger inputs (`> 4,096` rows): emits `lineage_strategy = "bounded_sidecar_artifact"` backed by complete Arrow-native `DuplicateLineageEvidence(retained_ordinals: pl.Series, removed_to_survivor: pl.DataFrame)` bounded by `max_lineage_bytes` (`16 MiB` default, failing closed via `PayloadTooLargeError` instead of ever dropping mappings).
  - `verify_duplicate_lineage_evidence()` enforces non-hash full-row multi-column `.eq_missing()` equality for **every** removed row against its survivor, exact single-representative uniqueness per equality group (`output_frame.n_unique() == output_frame.height`), strict ascending order on `retained_ordinals`, `0 <= survivor < removed`, disjointness, and complete partition over `0..N-1` alongside `TransformationDispositionSummary` (`input == retained + removed`, `quarantined = 0`, `affected_row_count = removed_row_count`).

### 10.3 Bounded Part `3.3.3` Resource Probes (`polars 2.2.0` on Windows)

Measured sequentially in-process (`probe_333_resources.py`, synthetic in-memory frames, no temporary disk writes):

| Workload | In Rows | Out Rows | Cols | Removed | Changed Cells | Strategy | Evidence (`B`) | Time (`ms`) | Peak RSS (`MiB`) |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| `10k_cast_int64` | 10,000 | 10,000 | 4 | 0 | 10,000 | `identity_ordinal_preserving` | 0 | 6.11 | 54.48 |
| `10k_cast_decimal` | 10,000 | 10,000 | 4 | 0 | 10,000 | `identity_ordinal_preserving` | 0 | 3.23 | 56.49 |
| `10k_cast_boolean` | 10,000 | 10,000 | 4 | 0 | 10,000 | `identity_ordinal_preserving` | 0 | 1.62 | 56.89 |
| `10k_cast_date` | 10,000 | 10,000 | 4 | 0 | 10,000 | `identity_ordinal_preserving` | 0 | 3.64 | 57.33 |
| `10k_dedup_high_card` | 10,000 | 9,000 | 4 | 1,000 | — | `bounded_sidecar_artifact` | 88,000 | 7.07 | 64.93 |
| `10k_dedup_highly_dup` | 10,000 | 100 | 4 | 9,900 | — | `bounded_sidecar_artifact` | 159,200 | 3.37 | 66.66 |
| `100k_cast_int64` | 100,000 | 100,000 | 4 | 0 | 100,000 | `identity_ordinal_preserving` | 0 | 14.50 | 90.78 |
| `100k_cast_decimal` | 100,000 | 100,000 | 4 | 0 | 100,000 | `identity_ordinal_preserving` | 0 | 12.27 | 90.78 |
| `100k_cast_boolean` | 100,000 | 100,000 | 4 | 0 | 100,000 | `identity_ordinal_preserving` | 0 | 3.10 | 90.89 |
| `100k_cast_date` | 100,000 | 100,000 | 4 | 0 | 100,000 | `identity_ordinal_preserving` | 0 | 9.79 | 91.34 |
| `100k_dedup_high_card` | 100,000 | 90,000 | 4 | 10,000 | — | `bounded_sidecar_artifact` | 880,000 | 34.76 | 144.59 |
| `100k_dedup_highly_dup` | 100,000 | 100 | 4 | 99,900 | — | `bounded_sidecar_artifact` | 1,599,200 | 13.53 | 159.26 |
| `wide_256x200_dedup` | 200 | 100 | 256 | 100 | — | `explicit_survivor_map` | 2,400 | 80.81 | 163.12 |
| `wide_256x200_cast_int64` | 200 | 200 | 256 | 0 | 200 | `identity_ordinal_preserving` | 0 | 66.51 | 163.49 |

### 10.4 Delivered `Part 3.3.4` Production Integration Scope

See Section 11 below and [PART_3_3_FINAL_ACCEPTANCE.md](../verification/PART_3_3_FINAL_ACCEPTANCE.md).

---

## 11. Production Transformation Service, Persistence, Recovery & APIs (`Part 3.3.4`)

### 11.1 Persistence & Migration (`b8c9d0e1f2a3`)

- **`transformation_executions`**: Stores exact dataset/snapshot/materialization/input-artifact ownership via composite `ON DELETE RESTRICT` foreign keys (`fk_tx_snapshot_same_dataset`, `fk_tx_materialization_same_ownership`, `fk_tx_output_artifact_same_dataset`, `fk_tx_lineage_artifact_same_dataset`), SHA-256 length checks, row-conservation check constraint on `status = 'succeeded'`, and partial unique index `uq_transformation_executions_succeeded_logical` (`WHERE status = 'succeeded'`). Failed attempts remain distinguishable from succeeded outputs (`status IN ('running', 'succeeded', 'failed')`) with sanitized `error_detail_json`.
- **`transformation_authorization_consumptions`**: Durable ledger recording `auth_nonce_sha256` (PK), unique `auth_token_sha256`, `dataset_id`, `materialization_id`, `execution_id`, `configuration_fingerprint`, `logical_execution_id`, and `consumed_at_utc`, ensuring no raw HMAC tokens are persisted while preventing replay of failed or mismatched tokens.
- **Safe Downgrade**: `b8c9d0e1f2a3` refuses destructive downgrade (`RuntimeError`) whenever `transformation_executions` or `transformation_authorization_consumptions` contains rows.

### 11.2 Operation-Specific Manual Authorization

- `domain/transformations.py` issues and verifies process-scoped HMAC-SHA256 tokens (`lh_trauth_v1`, `max_confirmation_token_length = 2,048`, `authorization_ttl_seconds = 600`) binding `dataset_id`, `materialization_id`, `input_artifact_id`, `input_artifact_sha256`, `input_schema_fingerprint`, `configuration_fingerprint`, `execution_identity_fingerprint`, `operation`, `operation_version`, `registry_version`, `engine_version`, and `explicit_confirmation=True`.
- `authorize_or_reuse_transformation_tx()` atomically consumes single-use authorizations under `WorkspaceIngestionLock`: reusing a succeeded token or re-authorizing a valid identical succeeded run reuses the immutable record after Level 2 SHA-256 verification of input, output, and sidecar artifacts (`reused=True`, `200 OK`); replaying a failed token fails closed with `409 TRANSFORMATION_AUTHORIZATION_CONSUMED`; corrupted/missing artifacts fail closed with `422 TRANSFORMATION_INTEGRITY_FAILED`.

### 11.3 Supervised Execution, Publication, Crash Recovery & Deletion Integration

- **Worker & Staging**: `application/transformations.py` streams verified canonical input Parquet to `staging/tx_<execution_id>/verified_input.parquet`, executes `worker_runner.py` (`operation="transformation"`, protocol `lh_transform_worker_v1`, `.transformation_job_release` handshake, Win32 `KILL_ON_CLOSE` + `1 GiB` memory Job Object, `POLARS_MAX_THREADS=2`), writes `transformed_tabular_v1` output Parquet (`write_and_verify_typed_parquet`) and optional Zstd sidecar lineage Parquet (`write_and_verify_sidecar_lineage_parquet` with `[input_ordinal, role, survivor_input_ordinal]` validated via `verify_duplicate_lineage_evidence`), writes an atomic `manifest.json` multi-artifact record, publishes exclusively into `outputs/<dataset_id>/<execution_id>/<artifact_id>.parquet` (`ArtifactCategory.PROCESSED_OUTPUT`), commits SQLite atomically, and cleans staging.
- **Ambiguous Commit & Startup Reconciliation**: On uncertain SQLite errors, `inspect_ambiguous_transformation_commit_tx()` distinguishes committed vs uncommitted outcomes so committed outputs are never deleted while uncommitted outputs are rolled back cleanly. `reconcile_workspace_ingestion()` cleans orphaned `tx_*` staging directories, deletes only provably uncommitted `processed_output` files listed in `manifest.json`, transitions orphaned `'running'` execution rows to `'failed'`, and verifies Level 2 SHA-256 integrity of all committed `processed_output` artifacts.
- **Deletion Integration**: `discover_dataset_deletion_dependencies_tx()` and `commit_dataset_metadata_deletion_tx()` incorporate `transformation_executions`, `transformation_authorization_consumptions`, `processed_output` output/sidecar artifacts, `ACTIVE_TRANSFORMATION_RUNNING` blockers, plan fingerprint invalidation on new executions, and leaf-to-root atomic purge.

### 11.4 Bounded FastAPI Contracts (`/api/v1`)

| Endpoint | Security & Bounds | Behavior |
|---|---|---|
| `POST /api/v1/materializations/{materialization_id}/transformations/plan` | `verify_mutation_request`, strict JSON (`512 KiB` body), `no-store` | Non-mutating config validation, Level 2 input hash check, predicted `transformed_tabular_v1` schema, and reuse discovery (`canonical_v1` only). |
| `POST /api/v1/materializations/{materialization_id}/transformations/authorize` | `verify_mutation_request`, `explicit_confirmation=True`, `no-store` | Issues signed `lh_trauth_v1` confirmation token bound to exact planned input and config. |
| `POST /api/v1/materializations/{materialization_id}/transformations/execute` | `verify_mutation_request`, `explicit_confirmation=True`, `no-store` | Consumes single-use token, runs supervised worker, publishes `processed_output`, returns `201` (`200` on verified reuse). |
| `GET /api/v1/materializations/{materialization_id}/transformations` | `verify_metadata_read_request`, cursor pagination (`limit` `1..100`) | Lists compact transformation history ordered `(created_at_utc DESC, id DESC)`. |
| `GET /api/v1/transformations/{execution_id}` | `verify_metadata_read_request`, Level 2 output/sidecar check | Returns execution detail, disposition accounting, and verified artifact metadata. |
| `GET /api/v1/transformations/{execution_id}/lineage` | `verify_metadata_read_request`, `1 MiB` budget, `limit` `1..500`, `role` filter | Paginates verified row lineage across `identity_ordinal_preserving`, `explicit_survivor_map`, and `bounded_sidecar_artifact`. |

### 11.5 End-to-End Part `3.3.4` Resource & Performance Observations (Windows Host)

Measured sequentially via `backend/scripts/benchmark_transformations.py` after final code edits:

| Workload | In Rows | Out Rows | Cols | In (`B`) | Out (`B`) | Strategy | Sidecar (`B`) | Worker (`ms`) | E2E (`ms`) | Peak RSS (`MiB`) |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| `small_100_trim` | 100 | 100 | 4 | 2,396 | 2,377 | `identity_ordinal_preserving` | 0 | 1,188.0 | — | 54.79 |
| `medium_10k_cast_dec` | 10,000 | 10,000 | 4 | 10,221 | 9,535 | `identity_ordinal_preserving` | 0 | 1,391.0 | — | 61.62 |
| `wide_64col_2k_rename` | 2,000 | 2,000 | 64 | 36,546 | 36,546 | `identity_ordinal_preserving` | 0 | 1,297.0 | — | 62.00 |
| `high_dup_25k_dedup` | 25,000 | 1,000 | 4 | 4,867 | 3,440 | `bounded_sidecar_artifact` | 35,155 | 1,453.0 | — | 67.88 |
| `scale_100k_cast_int` | 100,000 | 100,000 | 3 | 52,512 | 73,373 | `identity_ordinal_preserving` | 0 | 1,203.0 | — | 73.57 |
| `scale_100k_dedup_sidecar` | 100,000 | 20,000 | 3 | 52,512 | 15,543 | `bounded_sidecar_artifact` | 217,393 | 1,204.0 | — | 96.40 |
| `e2e_service_100k_dedup_sidecar` | 100,000 | 20,000 | 2 | — | 12,916 | `bounded_sidecar_artifact` | 217,393 | 1,094.0 | 1,191.23 | 101.82 |
