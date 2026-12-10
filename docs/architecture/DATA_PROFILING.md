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

Algorithm: `polars_full_aggregate_v1`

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
