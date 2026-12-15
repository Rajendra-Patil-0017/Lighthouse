# Lighthouse Structural Data Profiling (`Part 3.1.1`)

> **Scope:** Part 3.1.1 implements typed, versioned structural profiling contracts and a read-only Polars analyzer for canonical nullable-String Parquet. It does not persist profiles, expose a profiling API, run profiling automatically, or implement semantic/statistical profiling.

## Approved Requirements

1. Profiling coverage is full-dataset within configured supported limits.
2. Results contain aggregate statistics only.
3. Execution is manual in the future production service. Part 3.1.1 is an internal computation foundation.

## Canonical Input Contract

The analyzer accepts:

- An internally supplied canonical Parquet `Path`.
- An existing `CanonicalSchema`.
- An optional expected row count.
- A `StructuralProfilingConfiguration`.
- A `StructuralProfilingPolicy`.

The input must be a regular, non-symlink file. Physical Parquet column names and order must exactly match the canonical schema. Every physical column must be nullable `pl.String`, and the canonical schema version must be `canonical_v1`.

This boundary does not authenticate artifact ownership or verify complete artifact integrity. Part 3.1.3 must provide an operation-owned, Level 2-verified canonical artifact.

## Configuration

Configuration schema: `structural_profiling_config_v1`

Algorithm: `polars_full_aggregate_v2` (bumped from `polars_full_aggregate_v1` in Part 3.1.4 when structural missing-marker matching was restricted to ASCII)

Profile schema: `structural_profile_v1`

Default missing-marker candidates:

- `NA`
- `N/A`
- `NULL`
- `NONE`
- `NAN`

Candidate markers are observations, not confirmed null values. Matching is exact after observational trimming and deterministic ASCII case-insensitive comparison. Marker values remain non-blank values and are never converted to null.

Zero, `FALSE`, `UNKNOWN`, `NOT APPLICABLE`, lone dashes and substrings are not candidates.

## Whitespace Policy

Whitespace policy: `unicode_white_space_v1`

For structural classification, the implementation uses Polars `str.strip_chars()` to determine whether a non-empty string is wholly whitespace under the installed Polars/Unicode whitespace behavior. It does not mutate the value.

Supported:

- ASCII space
- Tab
- Newline
- Carriage return
- Unicode and non-breaking whitespace

Not automatically classified as whitespace:

- Zero-width characters
- Byte-order-mark characters
- Ordinary text

This policy is consistent across null, empty, whitespace and marker classification expressions.

## Mutually Exclusive Categories

For every column:

`total_rows = null_count + empty_string_count + whitespace_only_count + non_blank_count`

Potential missing-marker count is a subset of non-blank count.

- Null: stored `None`
- Empty: exactly `""`
- Whitespace-only: non-null, non-empty, wholly whitespace
- Non-blank: not null, not empty, not whitespace-only

## Aggregate Ratios

Ratios are finite Python floats derived only after integer counts are validated.

- Non-null ratio: `(rows - null_count) / rows`
- Structural completeness ratio: `non_blank_count / rows`
- Potential missing-marker ratio: `marker_count / rows`

Dataset ratios use `row_count * column_count` as the cell denominator.

Zero-denominator ratios are `null`. No NaN or Infinity is serialized.

## Result Validation

Every successful result verifies:

- Profile and algorithm versions.
- Configuration fingerprint length.
- Ordered, unique column names.
- Physical String type.
- Full coverage status.
- Per-column category invariants.
- Per-column and dataset ratio correctness.
- Dataset count sums.
- Diagnostic bounds.
- Serialized payload bounds.

## Resource Policy

Defaults align with canonical connector limits:

- Maximum Parquet bytes: 128 MiB
- Maximum rows: 250,000
- Maximum columns: 256
- Maximum cells: 5,000,000
- Maximum marker entries: 32
- Maximum marker length: 64 UTF-8 bytes
- Maximum diagnostics: 32
- Maximum serialized result: 1 MiB
- Polars threads: 2

Matching connector limits does not by itself prove memory safety. Lazy execution and aggregate collection do not provide a universal hard memory cap.

## Polars Execution Strategy

The analyzer:

1. Preflights file size and physical schema.
2. Rejects unsupported dimensions and types.
3. Builds one positional aggregate query using `pl.nth` to avoid interpreting user-controlled names.
4. Scans all Parquet row groups once for actual row count and aggregate counts.
5. Validates every accounting invariant.
6. Serializes only aggregate structural metrics.

No source values, individual records, raw marker matches or per-value hashes are retained in the result.

## Preservation

The analyzer performs read-only Parquet reads. It does not rewrite canonical or source files, normalize values, remove rows or columns, or persist profiling records.

## Synthetic Reference Fixture

The reference test contains `transaction_id`, `amount`, and `city` with six canonical rows. It produces:

- 6 rows, 3 columns, 18 cells
- Null: 2
- Empty: 2
- Whitespace: 1
- Non-blank: 13
- Potential missing markers: 2
- Non-null ratio: 16/18
- Structural completeness: 13/18
- Marker ratio: 2/18

## Performance Observation

Small synthetic observations from `backend/scripts/benchmark_structural_profiling.py`:

| Case | Rows | Columns | Cells | Parquet bytes | Elapsed ms | Payload bytes |
|---|---:|---:|---:|---:|---:|---:|
| Narrow 10k | 10,000 | 3 | 30,000 | 20,764 | 34.275 | 1,829 |
| Wide 10k | 10,000 | 24 | 240,000 | 164,215 | 69.536 | 9,163 |
| Wide Unicode 10k | 10,000 | 24 | 240,000 | 164,215 | 30.875 | 9,163 |

These are single Windows development-host measurements, not duration guarantees or production-scale benchmarks.

## Future Integration

Part 3.1.2 may extend semantic and statistical aggregates while preserving privacy.

Part 3.1.3 must add:

- Explicit manual execution.
- Materialization identity and verified canonical artifact access.
- Workspace coordination and supervised worker execution.
- Profile persistence and profile history.
- Profile identity based on canonical checksum, schema, configuration and algorithm.

Profile persistence must later be integrated with dataset deletion ownership and dependency recovery. Part 3.1.1 does not add persistence or deletion dependencies.

## Part 3.1.2 Semantic and Statistical Foundation

Scope: `profile_canonical_extended()` is an internal, read-only computation layer for canonical nullable-String Parquet. It composes the existing structural result and adds:

- fixed Unicode White_Space observational trimming;
- evidence-only numeric, Boolean and date candidates;
- exact all-cell and semantic-eligible cardinality;
- exact complete-row duplicate accounting;
- unlabelled frequency distributions;
- original-string code-point and UTF-8 byte-length statistics.

No profile persistence, API route, automatic execution, transformation, quality scoring or recommendation is added.

### Fixed Shared Whitespace and Marker Policies

Whitespace policy: `unicode_white_space_v1`. The fixed character set is U+0009 through U+000D, U+0020, U+0085, U+00A0, U+1680, U+2000 through U+200A, U+2028, U+2029, U+202F, U+205F and U+3000. U+001C through U+001F, U+180E, U+200B and U+FEFF are not whitespace. Structural and semantic classification use this same explicit set.

Missing-marker matching is whole-value, exact, and ASCII case-insensitive after fixed-policy trimming. Unicode normalization, substring matching and transliteration are not performed. Custom markers must be ASCII, non-empty, trimmed and unique, with a maximum of 32 entries and 64 UTF-8 bytes per entry.

### Analysis Populations

- **A — all canonical cells:** null, empty, whitespace, marker and ordinary values; used for raw all-cell cardinality.
- **B — semantic eligible:** non-null, non-empty, non-whitespace values that are not missing-marker candidates.
- **C — non-null strings:** all stored strings, including empty and whitespace-only values; used for raw length statistics.
- **D — all canonical rows:** complete original values; used for exact duplicate-row grouping.

Semantic matching may trim observations. Exact cardinality, exact duplicate grouping and string lengths use original canonical representations.

### Numeric and Boolean Evidence

The numeric policy is `ascii_numeric_grammar_v1`. Integer syntax is `[+-]?[0-9]+`, fixed-point syntax requires a decimal point and at least one ASCII digit, and scientific syntax uses an integer-or-fixed-point mantissa plus an ASCII-digits exponent. Categories are mutually exclusive.

Leading-zero risk is reported only for integer candidates with more than one digit and a leading zero. Lexical integer digit width, fractional digit count and coefficient digit width are separate measurements. Int64 overflow uses exact -2^63 and 2^63-1 boundaries. The binary64 field is named `integer_above_binary64_exact_integer_range_count`; it is a >2^53 observation, not a confirmed precision-loss claim.

Scientific exponents are inspected only for a configured bounded absolute exponent-analysis limit (default 10,000). The implementation does not expand or materialize exponent magnitudes.

Boolean candidates use `ascii_true_false_v1`: only trimmed, ASCII case-insensitive `TRUE` and `FALSE`.

### Date Evidence

Date policy `iso_and_slash_date_v1` supports only `YYYY-MM-DD`, `DD/MM/YYYY` and `MM/DD/YYYY`, with four-digit Gregorian years 0001–9999. The slash classifier is mutually exclusive: day-first only, month-first only, both interpretations with the same calendar date, true ambiguous interpretations with different dates, or invalid supported date-like. Unsupported formats remain unclassified instead of being labelled invalid.

### Cardinality and Duplicate Rows

All-cell cardinality treats null, empty, whitespace and differing text/numeric representations as exact distinct canonical values. Semantic-eligible cardinality uses original stored representations and excludes null, empty, whitespace and markers.

For each column:

- repeated groups = distinct - singleton;
- values in repeated groups = included - singleton;
- excess repeated values = included - distinct;
- distinctness ratio = distinct / included;
- singleton ratio = singleton / included.

Complete-row duplicate grouping uses the full canonical row as a native Polars equality key. Null equals null only for the corresponding column, and null differs from empty. No row contents or keys are retained.

### Frequency and Length Statistics

Semantic-eligible frequency buckets are `once`, `twice`, `three_to_five`, `six_to_ten`, and `eleven_or_more`. Each bucket reports distinct group count and represented value count.

String lengths use original non-null stored strings. Character length is Unicode code-point count, not grapheme count. UTF-8 length is exact encoded byte count. Character-length buckets are `0`, `1`, `2-4`, `5-8`, `9-16`, `17-32`, `33-64`, and `65+`.

### Result and Computation Contracts

Extended profiles use `extended_profile_v1`, `polars_full_extended_aggregate_v2` (bumped from `polars_full_extended_aggregate_v1` in Part 3.1.4 alongside `polars_full_aggregate_v2`), and `semantic_profiling_config_v1`. Configuration fingerprints include every semantic policy and marker vocabulary. The result reuses structural coverage and structural invariants.

The implementation sequentially analyzes semantic candidates and original string lengths per column, exact-cardinality and frequency aggregates per column, and native full-row grouping for duplicate rows. It does not provide a hard memory isolation guarantee. Existing canonical workload limits remain the operational failure boundary, and oversized serialization fails explicitly.

## Part 3.1.3 Production Profiling Service

Scope: Part 3.1.3 makes internal profiling available through explicit manual HTTP execution while preserving read-only canonical artifacts and aggregate-only privacy.

### Production Resource Policy

Default production bounds are:

- Maximum concurrent profile operations: 1.
- Child execution deadline: 120 seconds.
- Polars threads: 2.
- Maximum decoded string bytes: 128 MiB.
- Maximum profile JSON: 1 MiB.
- Maximum worker request: 256 KiB.
- Maximum worker response: 1.5 MiB.
- Windows process memory limit: 512 MiB where the platform mechanism can enforce it.

These are configured workload controls, not universal hard-memory guarantees. On Windows, the supervised Job Object configures `JOB_OBJECT_LIMIT_KILL_ON_CLOSE` (`0x2000`) and `JOB_OBJECT_LIMIT_PROCESS_MEMORY` (`0x100`, committed virtual-memory limit, not RSS) before releasing `.profiling_job_release`.

### Verified Input and Worker Execution

The POST endpoint requires a materialization identifier, never a filesystem path. The application revalidates materialization, dataset, snapshot and canonical artifact ownership, then stages an exclusive verified checksum copy. A supervised Python subprocess receives the operation-owned Parquet path, validated schema metadata and semantic configuration.

The worker uses a startup handshake, effective `POLARS_MAX_THREADS`/`RAYON_NUM_THREADS`, a 120-second default deadline, bounded JSON IPC and operation-owned staging. Worker stdout/stderr do not enter public responses.

### Persistence and Identity

Persisted rows use the `profiling_records` table (introduced in Alembic `e4a1b2c3d4e5`, hardened in `f1a2b3c4d5e6` with composite same-dataset and materialization-ownership `ON DELETE RESTRICT` foreign keys alongside repository-level ownership validation). Before persistence, `validate_extended_profile_payload_contract()` reconstructs and verifies all domain structural, semantic, numeric, Boolean, date, cardinality, frequency, length, duplicate, finiteness, and forbidden raw-key invariants. Identity binds:

- Dataset.
- Source snapshot.
- Materialization.
- Canonical artifact.
- Canonical checksum.
- Canonical schema fingerprint.
- Semantic configuration fingerprint.
- Algorithm version.
- Result schema version.

The unique profile identity is deterministic and independent of timestamps or temporary paths. The persisted result digest covers canonical stable UTF-8 JSON serialization.

### API

- `POST /api/v1/materializations/{materialization_id}/profiles` performs manual execution or exact reuse.
- `GET /api/v1/materializations/{materialization_id}/profiles` returns bounded keyset-paginated profile-history summaries (UTC `Z`-suffixed cursors).
- `GET /api/v1/profiles/{profile_id}` returns one complete validated aggregate profile.

Mutation and read requests enforce active/recovery-blocked deletion gates, local mutation-token / metadata-read security contracts, and `Cache-Control: no-store` response headers.

### Deletion Integration

Profiling records participate in authoritative dataset deletion dependency discovery and plan fingerprinting. A profile created for a dataset invalidates stale deletion plans and authorizations. Transactional deletion removes profile rows before materializations, snapshots, artifacts and the dataset row.

### Recovery and Limitations

Startup reconciliation removes only recognized idle `prof_*` staging directories. Unknown or active-worker staging holding `.worker.lock` is preserved. Interrupted execution never publishes a profile unless a complete profile transaction committed; ambiguous commit outcomes inspect a fresh session and safely return the exact committed record when checksum/identity match without creating duplicates.

Part `3.2+` (data quality scoring, transformations, recommendations, pipeline execution) and frontend profiling UI (`Part 6.1`, gated on user outreach) remain unimplemented.

### Privacy and Preservation

Only aggregate counts, ratios, length totals and unlabelled distributions are serialized. Raw values, examples, numeric extrema, text extrema, date values, per-value hashes and row positions are not retained. Profiling is read-only and does not modify canonical or source artifacts.

## Part 3.1.4 Final Integration, Verification & Part 3.2 Contract

### Hardened Validation, Parity & Error Semantics

- **Closed-Schema Contract**: `validate_extended_profile_payload_contract()` enforces exact dictionary key allowlists at every nesting level (15 object schemas), exact semantic `populations` tuple order, exact `frequency_buckets` and `character_length_buckets` bucket ordering, rejection of arbitrary extra fields, rejection of non-finite JSON constants (`NaN`, `Infinity`, `-Infinity`) across worker IPC and repository reads, and strict privacy key blocking. Inspecting incompatible or tampered persisted rows raises `PROFILE_INTEGRITY_FAILED` (`422`) without deleting or modifying historical rows.
- **Unicode Marker Parity & Algorithm Version Bump**: `profile_canonical_structural()` restricts case-insensitive missing-marker matching to ASCII strings (`^[\x00-\x7F]+$`), ensuring identical handling of Unicode lookalikes (`K`, `ſ`, fullwidth forms) between structural and semantic analyzers. Because this changes results for custom ASCII markers containing `'K'` when Kelvin sign `U+212A` is present, `PROFILING_ALGORITHM_VERSION` and `SEMANTIC_PROFILING_ALGORITHM_VERSION` were bumped to `polars_full_aggregate_v2` and `polars_full_extended_aggregate_v2` so new runs recompute with distinct identity fingerprints without reusing, modifying, or deleting historical `v1` DB rows.
- **Consistent Resource-Limit Mapping**: Pre-worker column-limit violations (`max_columns`) and post-worker serialized size violations (`max_profile_json_bytes`, `max_worker_response_bytes`) consistently return `413 PROFILING_RESOURCE_LIMIT_EXCEEDED` instead of `422`.

### Adaptive Multi-Workload Benchmark Envelope (`Windows Verified`)

Measured sequentially via the supervised isolated profiling worker (`polars_max_threads=2`, `windows_process_memory_limit_bytes=512 MiB` Job virtual commit limit, `worker_deadline_seconds=120.0`, adaptive host ~7.69 GiB RAM):

| Synthetic Workload | Rows | Cols | Cells | Parquet Size | Decoded UTF-8 | Worker Median / Run (ms) | Wall (ms) | Max Sampled RSS (MiB) | Profile JSON (B) |
|---|---|---|---|---:|---:|---:|---:|---:|---:|
| `10k_x_3_mixed` (`n=3`) | 10,000 | 3 | 30,000 | 12,096 B | 177,745 B | 1,312.0 (`1,110.0–1,453.0`) | 1,374.1 | 62.56 | 11,633 |
| `10k_x_24_mixed` (`n=3`) | 10,000 | 24 | 240,000 | 76,881 B | 1,384,444 B | 1,953.0 (`1,937.0–2,203.0`) | 1,968.3 | 76.06 | 78,370 |
| `50k_x_8_mixed` | 50,000 | 8 | 400,000 | 58,434 B | 2,307,454 B | 2,609.0 | 2,619.1 | 102.36 | 27,638 |
| `100k_x_8_mixed` | 100,000 | 8 | 800,000 | 58,991 B | 4,614,910 B | 4,031.0 | 4,074.6 | 130.60 | 27,697 |
| `256cols_x_500rows` (max width) | 500 | 256 | 128,000 | 219,185 B | 738,377 B | 1,937.0 | 1,985.0 | 111.45 | 808,696 |
| `high_card_50k_x_3` | 50,000 | 3 | 150,000 | 687,689 B | 2,550,000 B | 1,859.0 | 1,889.8 | 95.22 | 11,532 |
| `repeated_rows_50k_x_4` | 50,000 | 4 | 200,000 | 1,809 B | 900,006 B | 1,625.0 | 1,664.4 | 76.77 | 14,807 |
| `unicode_heavy_10k_x_4` | 10,000 | 4 | 40,000 | 18,187 B | 408,437 B | 1,500.0 | 1,535.3 | 61.25 | 14,880 |
| `long_str_comp_10k_x_2` | 10,000 | 2 | 20,000 | 2,070 B | 40,940,000 B | 1,406.0 | 1,430.5 | 98.57 | 8,410 |
| `near_limit_200k_x_4` | 200,000 | 4 | 800,000 | 58,598 B | 4,614,917 B | 4,860.0 | 4,874.6 | 168.43 | 14,958 |

Operational limits & boundaries:

- Enforced hard input/serialization caps reject oversized workloads deterministically (`413`) before persistence: `128 MiB` Parquet, `250,000` rows, `256` columns, `5,000,000` cells, `128 MiB` decoded UTF-8 text, `256 KiB` worker request, `1.5 MiB` worker response, `1 MiB` persisted profile JSON, and `120 s` worker deadline (`408`).
- At `256` columns with moderate metadata density, serialized profile payload reached `808,696 B` (~`77.1%` of the `1 MiB` limit); near the `200k`-row boundary, sampled peak RSS reached `168.43 MiB` (~`32.9%` of the `512 MiB` Windows Job limit).
- Hard OS virtual-memory enforcement (`JOB_OBJECT_LIMIT_PROCESS_MEMORY`) is Windows-verified only; Linux/macOS process memory limits and real-POSIX interrupted hard-link verification remain deferred platform items.

### Part 3.2 Data Quality Scoring Integration Contract

Parts `3.2.1`–`3.2.3` consume only validated persisted `v2` aggregate profiles (`profiling_records` / `GET /api/v1/profiles/{profile_id}`) combined with Level 2 verified canonical Parquet artifacts:

- **Authoritative Inputs**: Identity and lineage bindings (`profile_id`, `materialization_id`, `canonical_schema_fingerprint`, `configuration_fingerprint`, `algorithm_version`, `result_schema_version`), dataset/column completeness breakdown (`null`, `empty_string`, `whitespace_only`, `non_blank`), ASCII `potential_missing_marker` observations, exact complete-row duplicate counts (`dataset_duplicates`), lexical numeric/Boolean/date parsing counts/ratios and representation-risk counts (`leading_zero_integer_candidate_count`, `signed_int64_out_of_range_count`, `integer_above_binary64_exact_integer_range_count`, `exponent_out_of_analysis_limit_count`, `binary64_risk_count`), exact distinctness/singleton/repeated-group counts, and UTF-8 / code-point length statistics (`length_statistics`). See [DATA_QUALITY_ASSESSMENT.md](DATA_QUALITY_ASSESSMENT.md) for the Part `3.2.1` quality-assessment domain contract.
- **Boundary Invariants & Non-Claims**: `Part 3.1` supplies deterministic measurements only; it defines **no** quality-scoring weights, pass/fail thresholds, schema-drift actions, transformation rules, quarantine criteria, or raw cell samples. Future Part `3.2` must bind every computed score to the exact `profile_identity_fingerprint` and never silently mutate source snapshots, canonical Parquet artifacts, or historical profile records.
