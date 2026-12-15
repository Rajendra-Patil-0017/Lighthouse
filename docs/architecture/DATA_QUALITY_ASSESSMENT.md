# Lighthouse Data Quality Assessment Foundation & Scoring Engine (`Parts 3.2.1–3.2.2`)

> **Milestone Status:** `Part 3.2.1` (Domain foundation, metric registry, evidence adapter, configs, identity), `Part 3.2.2` (Deterministic scoring engine, exact comparisons, canonical serialization, SHA-256 result digest, and three-layer result validation), and `3.2.3` (database persistence, migrations, repositories, API endpoints, and deletion integration) are implemented for Windows development scope, pending final developer acceptance.

## Six Approved Product Decisions

1. **Hybrid Quality Assessment**: Separates descriptive `QualityObservation`s derived from validated profiling evidence from configurable `QualityExpectation` rules. Observations never become automatic violations.
2. **No Universal Score Without Expectations**: When zero expectations are configured (`is_observation_only = True`), assessment returns objective observations with no fabricated default weights, health percentage, or overall quality score.
3. **Manual Execution**: Quality assessment runs explicitly against a committed compatible profile; never auto-executed during ingestion, materialization, profiling, startup, or metadata reads.
4. **Controlled Built-in Metric Registry**: Supports built-in metrics configured strictly by `scope`, `metric_id`, `population`, `operator`, `threshold`, and `severity`. Arbitrary SQL, Python expressions, regexes, and `eval` are prohibited.
5. **Immutable Versioned History**: Future persisted assessments (`Part 3.2.3`) will be immutable records bound to `QualityAssessmentIdentity`. Part `3.2.1` introduces no DB tables or migrations (head remains `f1a2b3c4d5e6`).
6. **Critical Failures Separate From Score**: Critical rule failures and unevaluated critical rules are surfaced via dedicated counts and `overall_outcome` without forcing the numerical `rule_satisfaction_score` (`passed / (passed + failed)`) to zero.

## Recognized vs. Supported Quality Dimensions

| Dimension | Profile-Backed Support | Evidence Scope & Explicit Limitations |
|---|---|---|
| `completeness` | Supported (built-in metrics) | Null, empty-string, whitespace-only, non-blank, and ASCII missing-marker observations. Does not assume optional fields are required. |
| `uniqueness` | Supported (built-in metrics) | Exact canonical row duplicates and column cardinality across distinct/singleton/repeated/excess counts. Repeated values may be legitimate categories. |
| `validity` | Supported (represented candidates & lengths) | Lexical numeric grammar, Boolean tokens, ISO calendar dates, and bounded non-null string lengths. Lexical validity does not establish domain truth. |
| `consistency` | Supported (observation-only representations) | Ambiguous slash dates and integer representation risks (`leading_zero`, `int64`, `binary64`). Cross-column business consistency is unsupported. |
| `accuracy` | Unsupported | Cannot be established from aggregate profiles alone; no accuracy score is produced. |
| `timeliness` | Unsupported | No business freshness evidence; file modification or ingestion timestamps are never substituted. |

## Measurement Populations, Units & Undefined Behavior

Exact versioned `QualityPopulation` identifiers:

- `dataset_canonical_cells`: `structural_profile.dataset.total_cells`
- `dataset_complete_rows`: `dataset_duplicates.total_rows`
- `column_canonical_cells`: `structural_profile.columns[].total_rows` / `cardinality_all_cells.included_value_count`
- `column_non_null_strings`: `columns[].length_statistics.included_non_null_count`
- `column_non_blank_values`: `structural_profile.columns[].non_blank_count`
- `column_semantic_eligible_values`: `columns[].semantic_eligible_count` / `cardinality_semantic_eligible.included_value_count`
- `column_iso_date_shaped_values`: `columns[].dates.iso_date_shape_count`
- `column_slash_date_shaped_values`: `columns[].dates.slash_date_shape_count`
- `column_numeric_integer_candidates`: `columns[].numeric.integer_candidate_count`
- `column_numeric_supported_candidates`: `columns[].numeric.supported_numeric_candidate_count`

Units (`QualityMetricUnit`) and availability (`MeasurementAvailability`):

- **`count`**: Exact non-negative `int` (`bool` rejected). When optional summary statistics are `None` (e.g., `maximum_character_length` on an all-null column), returns `availability = evidence_unavailable` with `count_value = None`.
- **`ratio`**: Exact `ExactRatio(numerator, denominator)` (`0 <= numerator <= denominator`, `denominator >= 1`), exposing exact `fractions.Fraction(numerator, denominator)` (`as_fraction`) instead of rounded floats so `9999 / 10000 < 1` holds strictly. When denominator is `0` (and numerator is `0`), returns `availability = undefined_zero_denominator` with `ratio_value = None` and explicit `numerator = 0, denominator = 0` — never substituting `0%`, `100%`, `NaN`, or `Infinity`.

## Exact Built-In Metric Registry (`quality_metric_registry_v1`)

All metrics support exact built-in operators `eq`, `ne`, `gt`, `gte`, `lt`, `lte`. Unsupported external metrics (arbitrary min/max ranges, regexes, foreign keys, cross-column rules, business freshness) are rejected.

### Dataset & Column Structural Presence (`dimension = completeness`)

| Metric ID | Source Profile Field / Formula | Scope | Population | Unit | Interpretation | Unsupported / Undefined Conditions |
|---|---|---|---|---|---|---|
| `dataset.non_null_count` | `structural_profile.dataset.(total_cells - total_null_count)` | `dataset` | `dataset_canonical_cells` | `count` | Non-null canonical cells | Always defined (`>= 0`) on valid profiles |
| `dataset.non_null_rate` | `(total_cells - total_null_count) / total_cells` | `dataset` | `dataset_canonical_cells` | `ratio` | Share of non-null dataset cells | Undefined when `total_cells == 0` |
| `dataset.non_blank_count` | `structural_profile.dataset.total_non_blank_count` | `dataset` | `dataset_canonical_cells` | `count` | Cells with non-whitespace characters | Always defined (`>= 0`) |
| `dataset.non_blank_rate` | `total_non_blank_count / total_cells` | `dataset` | `dataset_canonical_cells` | `ratio` | Share of non-blank dataset cells | Undefined when `total_cells == 0` |
| `dataset.marker_excluding_presence_count` | `total_non_blank_count - total_potential_missing_marker_count` | `dataset` | `dataset_canonical_cells` | `count` | Non-blank cells excluding ASCII markers | Depends on profile marker config |
| `dataset.marker_excluding_presence_rate` | `(total_non_blank_count - total_potential_missing_marker_count) / total_cells` | `dataset` | `dataset_canonical_cells` | `ratio` | Marker-excluding dataset presence share | Undefined when `total_cells == 0` |
| `dataset.null_count` | `structural_profile.dataset.total_null_count` | `dataset` | `dataset_canonical_cells` | `count` | Actual null cells | Does not count empty/marker strings |
| `dataset.null_rate` | `total_null_count / total_cells` | `dataset` | `dataset_canonical_cells` | `ratio` | Share of null cells | Undefined when `total_cells == 0` |
| `dataset.empty_string_count` | `structural_profile.dataset.total_empty_string_count` | `dataset` | `dataset_canonical_cells` | `count` | Zero-length strings | Always defined (`>= 0`) |
| `dataset.empty_string_rate` | `total_empty_string_count / total_cells` | `dataset` | `dataset_canonical_cells` | `ratio` | Share of zero-length strings | Undefined when `total_cells == 0` |
| `dataset.whitespace_only_count` | `structural_profile.dataset.total_whitespace_only_count` | `dataset` | `dataset_canonical_cells` | `count` | Unicode White_Space-only non-empty strings | Always defined (`>= 0`) |
| `dataset.whitespace_only_rate` | `total_whitespace_only_count / total_cells` | `dataset` | `dataset_canonical_cells` | `ratio` | Share of whitespace-only strings | Undefined when `total_cells == 0` |
| `dataset.potential_missing_marker_count` | `structural_profile.dataset.total_potential_missing_marker_count` | `dataset` | `dataset_canonical_cells` | `count` | ASCII missing-marker observations | Observational only; not confirmed missing |
| `dataset.potential_missing_marker_rate` | `total_potential_missing_marker_count / total_cells` | `dataset` | `dataset_canonical_cells` | `ratio` | Share of ASCII missing-marker values | Undefined when `total_cells == 0` |
| `column.non_null_count` | `structural_profile.columns[].(total_rows - null_count)` | `column` | `column_canonical_cells` | `count` | Non-null cells in column | Rejects unknown column |
| `column.non_null_rate` | `(total_rows - null_count) / total_rows` | `column` | `column_canonical_cells` | `ratio` | Non-null share in column | Undefined when `total_rows == 0` |
| `column.non_blank_count` | `structural_profile.columns[].non_blank_count` | `column` | `column_canonical_cells` | `count` | Non-blank cells in column | Rejects unknown column |
| `column.non_blank_rate` | `non_blank_count / total_rows` | `column` | `column_canonical_cells` | `ratio` | Non-blank share in column | Undefined when `total_rows == 0` |
| `column.marker_excluding_presence_count` | `non_blank_count - potential_missing_marker_count` | `column` | `column_canonical_cells` | `count` | Column semantic-eligible count | Depends on profile marker config |
| `column.marker_excluding_presence_rate` | `(non_blank_count - potential_missing_marker_count) / total_rows` | `column` | `column_canonical_cells` | `ratio` | Marker-excluding presence share | Undefined when `total_rows == 0` |
| `column.null_count` | `structural_profile.columns[].null_count` | `column` | `column_canonical_cells` | `count` | Null cells in column | Always defined (`>= 0`) |
| `column.null_rate` | `null_count / total_rows` | `column` | `column_canonical_cells` | `ratio` | Null share in column | Undefined when `total_rows == 0` |
| `column.empty_string_count` | `structural_profile.columns[].empty_string_count` | `column` | `column_canonical_cells` | `count` | Empty strings in column | Always defined (`>= 0`) |
| `column.empty_string_rate` | `empty_string_count / total_rows` | `column` | `column_canonical_cells` | `ratio` | Empty-string share in column | Undefined when `total_rows == 0` |
| `column.whitespace_only_count` | `structural_profile.columns[].whitespace_only_count` | `column` | `column_canonical_cells` | `count` | Whitespace-only strings in column | Always defined (`>= 0`) |
| `column.whitespace_only_rate` | `whitespace_only_count / total_rows` | `column` | `column_canonical_cells` | `ratio` | Whitespace-only share in column | Undefined when `total_rows == 0` |
| `column.potential_missing_marker_count` | `structural_profile.columns[].potential_missing_marker_count` | `column` | `column_canonical_cells` | `count` | ASCII missing markers in column | Observational only |
| `column.potential_missing_marker_rate` | `potential_missing_marker_count / total_rows` | `column` | `column_canonical_cells` | `ratio` | ASCII missing-marker share in column | Undefined when `total_rows == 0` |

### Dataset Row Duplicates & Column Cardinality (`dimension = uniqueness`)

| Metric ID | Source Profile Field / Formula | Scope | Population | Unit | Interpretation | Unsupported / Undefined Conditions |
|---|---|---|---|---|---|---|
| `dataset.row_count` | `dataset_duplicates.total_rows` | `dataset` | `dataset_complete_rows` | `count` | Total canonical rows | Always defined (`>= 0`) |
| `dataset.distinct_row_count` | `dataset_duplicates.distinct_rows` | `dataset` | `dataset_complete_rows` | `count` | Distinct canonical rows | Exact full-row canonical equality |
| `dataset.singleton_row_count` | `dataset_duplicates.singleton_rows` | `dataset` | `dataset_complete_rows` | `count` | Rows occurring once | Distinct from `distinct_row_count` |
| `dataset.duplicate_group_count` | `dataset_duplicates.duplicate_groups` | `dataset` | `dataset_complete_rows` | `count` | Distinct row values occurring `>= 2` times | Groups, not individual rows |
| `dataset.duplicate_affected_row_count` | `dataset_duplicates.rows_in_duplicate_groups` | `dataset` | `dataset_complete_rows` | `count` | Rows belonging to duplicate groups | Includes first occurrence |
| `dataset.excess_duplicate_row_count` | `dataset_duplicates.excess_duplicate_rows` | `dataset` | `dataset_complete_rows` | `count` | `total_rows - distinct_rows` | Assumes 1 retained row per distinct group |
| `dataset.distinct_row_ratio` | `distinct_rows / total_rows` | `dataset` | `dataset_complete_rows` | `ratio` | Fraction of distinct rows | Undefined when `total_rows == 0` |
| `dataset.singleton_row_ratio` | `singleton_rows / total_rows` | `dataset` | `dataset_complete_rows` | `ratio` | Fraction of unique-once rows | Undefined when `total_rows == 0` |
| `dataset.duplicate_affected_row_ratio` | `rows_in_duplicate_groups / total_rows` | `dataset` | `dataset_complete_rows` | `ratio` | Share of rows in duplicate groups | Undefined when `total_rows == 0` |
| `dataset.excess_duplicate_row_ratio` | `excess_duplicate_rows / total_rows` | `dataset` | `dataset_complete_rows` | `ratio` | Excess duplicate share | Undefined when `total_rows == 0` |
| `column.distinct_value_count` | `cardinality_{all_cells,semantic_eligible}.distinct_value_count` | `column` | `column_canonical_cells` \| `column_semantic_eligible_values` | `count` | Distinct values in chosen population | Population must be explicitly selected |
| `column.distinctness_ratio` | `distinct_value_count / included_value_count` | `column` | `column_canonical_cells` \| `column_semantic_eligible_values` | `ratio` | Distinctness ratio | Undefined when population count == `0` |
| `column.singleton_count` | `cardinality_{all_cells,semantic_eligible}.singleton_value_count` | `column` | `column_canonical_cells` \| `column_semantic_eligible_values` | `count` | Values occurring once | Distinct from `distinct_value_count` |
| `column.singleton_ratio` | `singleton_value_count / included_value_count` | `column` | `column_canonical_cells` \| `column_semantic_eligible_values` | `ratio` | Singleton share | Undefined when population count == `0` |
| `column.repeated_group_count` | `cardinality_{all_cells,semantic_eligible}.repeated_group_count` | `column` | `column_canonical_cells` \| `column_semantic_eligible_values` | `count` | Distinct values occurring `>= 2` times | Categories may naturally repeat |
| `column.repeated_member_count` | `cardinality_{all_cells,semantic_eligible}.values_in_repeated_groups` | `column` | `column_canonical_cells` \| `column_semantic_eligible_values` | `count` | Total members in repeated groups | Categories may naturally repeat |
| `column.repeated_member_ratio` | `values_in_repeated_groups / included_value_count` | `column` | `column_canonical_cells` \| `column_semantic_eligible_values` | `ratio` | Repeated-member share | Undefined when population count == `0` |
| `column.excess_repeated_member_count` | `cardinality_{all_cells,semantic_eligible}.excess_repeated_values` | `column` | `column_canonical_cells` \| `column_semantic_eligible_values` | `count` | Occurrences beyond 1 per group | Not proof of error |
| `column.excess_repeated_member_ratio` | `excess_repeated_values / included_value_count` | `column` | `column_canonical_cells` \| `column_semantic_eligible_values` | `ratio` | Excess repeated-member share | Undefined when population count == `0` |

### Representation & Length Observations (`dimension = validity | consistency`)

| Metric ID | Source Profile Field / Formula | Scope | Population | Unit | Interpretation | Unsupported / Undefined Conditions |
|---|---|---|---|---|---|---|
| `column.integer_candidate_count` | `columns[].numeric.integer_candidate_count` | `column` | `column_semantic_eligible_values` | `count` | ASCII integer grammar matches | Lexical observation only |
| `column.integer_candidate_rate` | `integer_candidate_count / semantic_eligible_count` | `column` | `column_semantic_eligible_values` | `ratio` | Integer-grammar share | Undefined when `semantic_eligible_count == 0` |
| `column.fixed_point_candidate_count` | `columns[].numeric.fixed_point_candidate_count` | `column` | `column_semantic_eligible_values` | `count` | ASCII fixed-point decimal matches | Lexical observation only |
| `column.fixed_point_candidate_rate` | `fixed_point_candidate_count / semantic_eligible_count` | `column` | `column_semantic_eligible_values` | `ratio` | Fixed-point share | Undefined when `semantic_eligible_count == 0` |
| `column.scientific_candidate_count` | `columns[].numeric.scientific_candidate_count` | `column` | `column_semantic_eligible_values` | `count` | ASCII scientific notation matches | Lexical observation only |
| `column.scientific_candidate_rate` | `scientific_candidate_count / semantic_eligible_count` | `column` | `column_semantic_eligible_values` | `ratio` | Scientific notation share | Undefined when `semantic_eligible_count == 0` |
| `column.supported_numeric_candidate_count` | `columns[].numeric.supported_numeric_candidate_count` | `column` | `column_semantic_eligible_values` | `count` | Integer + fixed-point + scientific matches | Lexical observation only |
| `column.supported_numeric_candidate_rate` | `supported_numeric_candidate_count / semantic_eligible_count` | `column` | `column_semantic_eligible_values` | `ratio` | Combined numeric candidate share | Undefined when `semantic_eligible_count == 0` |
| `column.boolean_candidate_count` | `columns[].boolean.candidate_count` | `column` | `column_semantic_eligible_values` | `count` | Case-insensitive ASCII `true`/`false` matches | Excludes `0`/`1`/`yes`/`no` |
| `column.boolean_candidate_rate` | `boolean.candidate_count / semantic_eligible_count` | `column` | `column_semantic_eligible_values` | `ratio` | Boolean token share | Undefined when `semantic_eligible_count == 0` |
| `column.valid_iso_date_count` | `columns[].dates.valid_iso_date_count` | `column` | `column_iso_date_shaped_values` | `count` | Valid ISO `YYYY-MM-DD` dates | Shape-matched subset |
| `column.valid_iso_date_rate` | `valid_iso_date_count / iso_date_shape_count` | `column` | `column_iso_date_shaped_values` | `ratio` | Calendar validity among ISO-shaped values | Undefined when `iso_date_shape_count == 0` |
| `column.invalid_iso_date_like_count` | `columns[].dates.invalid_iso_date_like_count` | `column` | `column_iso_date_shaped_values` | `count` | ISO-shaped invalid dates (e.g. `2026-02-30`) | Not an error if non-date text |
| `column.invalid_iso_date_like_rate` | `invalid_iso_date_like_count / iso_date_shape_count` | `column` | `column_iso_date_shaped_values` | `ratio` | Invalid share among ISO-shaped strings | Undefined when `iso_date_shape_count == 0` |
| `column.ambiguous_slash_date_count` | `columns[].dates.ambiguous_date_count` | `column` | `column_slash_date_shaped_values` | `count` | Slash dates valid as both DD/MM and MM/DD (distinct dates) | Observational consistency notice |
| `column.ambiguous_slash_date_rate` | `ambiguous_date_count / slash_date_shape_count` | `column` | `column_slash_date_shaped_values` | `ratio` | Ambiguity share among slash-shaped dates | Undefined when `slash_date_shape_count == 0` |
| `column.leading_zero_integer_count` | `columns[].numeric.leading_zero_integer_candidate_count` | `column` | `column_numeric_integer_candidates` | `count` | Integer strings retaining leading zeros | Common in IDs/postal codes |
| `column.leading_zero_integer_rate` | `leading_zero_integer_candidate_count / integer_candidate_count` | `column` | `column_numeric_integer_candidates` | `ratio` | Leading-zero share among integer candidates | Undefined when `integer_candidate_count == 0` |
| `column.signed_int64_out_of_range_count` | `columns[].numeric.signed_int64_out_of_range_count` | `column` | `column_numeric_integer_candidates` | `count` | Integers outside signed 64-bit bounds | Observational range risk |
| `column.signed_int64_out_of_range_rate` | `signed_int64_out_of_range_count / integer_candidate_count` | `column` | `column_numeric_integer_candidates` | `ratio` | Signed int64 risk share among integers | Undefined when `integer_candidate_count == 0` |
| `column.binary64_exact_integer_risk_count` | `columns[].numeric.integer_above_binary64_exact_integer_range_count` | `column` | `column_numeric_integer_candidates` | `count` | Integers exceeding $2^{53}$ binary64 exact range | Observational IEEE-754 risk |
| `column.binary64_exact_integer_risk_rate` | `integer_above_binary64_exact_integer_range_count / integer_candidate_count` | `column` | `column_numeric_integer_candidates` | `ratio` | Binary64 risk share among integers | Undefined when `integer_candidate_count == 0` |
| `column.max_character_length` | `columns[].length_statistics.maximum_character_length` | `column` | `column_non_null_strings` | `count` | Max Unicode code-point count | `evidence_unavailable` when column all-null / 0 rows |
| `column.max_utf8_byte_length` | `columns[].length_statistics.maximum_utf8_byte_length` | `column` | `column_non_null_strings` | `count` | Max UTF-8 encoded byte length | `evidence_unavailable` when column all-null / 0 rows |

## Evidence Adapter & Trust Boundaries

`adapt_validated_profile_evidence(...)` requires:

- `profiling_algorithm_version == "polars_full_extended_aggregate_v2"` (explicitly rejects historical `"polars_full_extended_aggregate_v1"` payloads; never silently regenerates or reinterprets `v1` as `v2`).
- `profiling_result_schema_version == "extended_profile_v1"`.
- Full closed-schema validation via `validate_extended_profile_payload_contract()` from [`domain/profiling.py`](../../backend/src/lighthouse_engine/domain/profiling.py) and `full_dataset_coverage == True`.

Trust level reporting (`QualityEvidenceIdentity.trust_boundary_level`):

- `in_memory_aggregate_validated_only`: Pure domain closed-schema math/structural invariants verified only; does **not** claim SQLite row ownership, digest verification, or canonical Parquet checksum validation.
- `persisted_profile_and_ownership_verified` / `full_storage_and_artifact_verified`: Set only when trusted Part `3.2.3` application boundaries verify persisted `profiling_records` digests, ownership, and Level 2 artifact integrity.

## Expectation Configuration, Bounds & Duplicate Policy

`QualityAssessmentConfiguration` bounds (`quality_assessment_config_v1`):

- **Max rules**: `128` expectations per assessment (`MAX_EXPECTATIONS_PER_ASSESSMENT`).
- **Rule ID**: Validated ASCII opaque ID via `validate_opaque_id(..., kind="quality_rule")`, max `64` UTF-8 bytes (`MAX_RULE_ID_UTF8_BYTES`).
- **Optional label**: Safe non-control text within `256` UTF-8 bytes; included in `configuration_fingerprint` because labels appear in persisted assessment outputs.
- **Max canonical JSON**: `262,144` bytes (`256 KiB`).
- **Threshold normalization**: Counts require exact non-bool integers `[0, 1_000_000_000]`. Ratios accept decimal strings/`Decimal`/integers `0` or `1` within `[0, 1]`, at most `12` fractional digits, no binary `float`s, no `NaN`/`Infinity`, and no scientific/exponent notation (`0.95`, `0.950`, `0.9500` -> `"0.95"`; `-0`, `-0.000`, `0` -> `"0"`).
- **Column literals**: Literal case, leading/trailing whitespace, and Unicode are preserved without trimming or folding; `validate_configuration_against_evidence` rejects unknown columns.
- **Duplicate prevention**: Rejects duplicate `rule_id` and duplicate effective predicates `(metric_id, scope, column_name, population, operator, threshold.canonical_value)` regardless of severity/label.
- **Rule ordering**: Canonical ordering sorts rules by `rule_id` so input permutation never alters `configuration_fingerprint`.

## Assessment Identity & Versioning Contracts (`Part 3.2.2` / `Part 3.2.3` Boundary)

Version constants:

- Registry: `quality_metric_registry_v1`
- Config: `quality_assessment_config_v1`
- Algorithm: `aggregate_expectation_assessment_v1`
- Result schema: `quality_assessment_result_v1`

`QualityAssessmentIdentity` hashes (`dataset_id`, `materialization_id`, `profile_id`, `profile_identity_fingerprint`, `profile_result_sha256`, `assessment_configuration_fingerprint`, `profiling_algorithm_version`, `metric_registry_version`, `algorithm_version`, `result_schema_version`) cleanly without runtime timestamps or temporary paths.

Part `3.2.2` deterministic evaluator (implemented in [`domain/quality_evaluation.py`](../../backend/src/lighthouse_engine/domain/quality_evaluation.py)):

- **Entry Point**: `evaluate_quality_assessment(evidence, configuration) -> QualityAssessmentResult` and `evaluate_single_expectation(evidence, expectation) -> QualityRuleOutcome`. Zero Polars, SQLite, FastAPI, subprocess, or filesystem access; preserves `evidence.identity.trust_boundary_level` without fabricating storage/checksum proof.
- **Exact Comparisons**: Count metrics compare exact `int` values; ratio metrics compare `ExactRatio.as_fraction` against `Fraction(threshold.decimal_value)` across all six operators (`eq`, `ne`, `gt`, `gte`, `lt`, `lte`) with zero rounding tolerances.
- **Outcomes & Reason Codes**: Valid rules yield `pass` (`EXPECTATION_SATISFIED`), `fail` (`EXPECTATION_NOT_SATISFIED`), or `not_evaluated` (`ZERO_DENOMINATOR` / `EVIDENCE_UNAVAILABLE`). Invalid configurations or corrupted evidence raise `InvalidInputError` or `DataIntegrityError` rather than `not_evaluated`.
- **Independent Outcome Conditions & Precedence**: Preserves coexisting boolean indicators (`QualityOutcomeConditions`: `is_observation_only`, `all_configured_rules_passed`, `has_failed_expectations`, `has_unevaluated_expectations`, `has_critical_failure`, `has_unresolved_critical_evidence`) alongside counts and deterministic `overall_outcome` (`observation_only`, `critical_failed_and_incomplete`, `critical_failed`, `failed_and_incomplete`, `failed`, `incomplete_critical_evidence`, `incomplete`, `all_passed`).
- **Explanations**: `format_rule_explanation(outcome)` discloses measured population and notes conditional candidate subsets (`column_iso_date_shaped_values`, `column_slash_date_shaped_values`, `column_numeric_integer_candidates`, etc.) so conditional compliance is never presented as full-column conformance.
- **Canonical Serialization, Digest & Three-Layer Validation**: `canonical_assessment_result_bytes()` compacts redundant per-observation metadata cleanly while retaining lossless `QualityEvidenceIdentity` bindings (`canonical_schema_fingerprint`, `profiling_configuration_fingerprint`, `evidence_trust_boundary`), `compute_assessment_result_digest()` hashes exact bytes via SHA-256 (distinct from `assessment_identity_fingerprint`), `deserialize_and_validate_assessment_result()` enforces closed-schema round trips and non-finite JSON rejection, and `validate_quality_assessment_result(result, evidence=..., configuration=...)` verifies structural accounting plus authoritative recomputed threshold equivalence.

Measured complete canonical `QualityAssessmentResult` footprints (Windows, bounded pure-Python execution):

| Workload | Observations | Rules | Adapt (ms) | Eval (ms) | Validate (ms) | Serialize (ms) | Digest (ms) | Serialized Size |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `small_5x3` | 192 | 3 | 0.27 | 1.28 | 2.31 | 0.58 | 0.55 | 52,982 B |
| `medium_100x24` | 1,368 | 24 | 1.69 | 7.26 | 16.11 | 3.88 | 4.00 | 373,530 B |
| `unicode_escape_64x64` | 3,608 | 64 | 4.51 | 23.66 | 74.32 | 21.52 | 12.38 | 1,005,156 B |
| `max_256_obs_only` | 14,360 | 0 | 34.02 | 79.42 | 198.52 | 37.69 | 40.02 | 3,802,101 B |
| `max_256_128rules` | 14,360 | 128 | 17.27 | 71.89 | 189.11 | 69.81 | 55.05 | 3,859,888 B |

## Production Persistence, APIs & Deletion Integration (`Part 3.2.3`)

Part `3.2.3` integrates the quality assessment foundation and deterministic evaluator into production storage, HTTP transport, workspace locking, and dataset deletion:

- **Configuration & Bounds (`QualityAssessmentPolicy` in `config.py`)**:
  - `max_concurrent_assessments = 1` (guarded by `WorkspaceIngestionLock`).
  - `max_expectations = 128`, `max_canonical_config_bytes = 262,144` (256 KiB), `max_request_body_bytes = 524,288` (512 KiB).
  - `max_result_json_bytes = 8,388,608` (8 MiB — accommodates worst-case `256`-column `14,360`-observation + `128`-rule serialized payloads of `~3.86 MB`).
  - Bounded pagination defaults/caps: history `25 / 100`, observations `50 / 100`, outcomes `25 / 100`; strict serialized HTTP wire-response cap `max_response_bytes = 1,048,576` (1 MiB) with binary-search complete-item prefix trimming (`response_budget_limited=true`).
- **Persistence & Composite Ownership (`a7b8c9d0e1f2`)**:
  - Adds unique ownership index `uq_profiling_records_ownership` on `profiling_records(id, dataset_id, source_snapshot_id, materialization_id, canonical_artifact_id, profile_identity_fingerprint, profile_result_sha256)`.
  - Creates immutable `quality_assessment_records` (`qual_...`, `AssessmentId`) with `ON DELETE RESTRICT` composite FKs binding dataset/snapshot/materialization/artifact/profile ownership, unique `assessment_identity_fingerprint`, rule-count and outcome-valid SQLite `CHECK` constraints, and summary/history indexes (`ix_quality_assessments_profile_created`, `ix_quality_assessments_dataset_created`, `ix_quality_assessments_mat_created`).
  - Safe Alembic `downgrade()` checks row count and refuses destructive schema rollback if `quality_assessment_records` is non-empty.
- **Level 2 Trust Verification & Exact Reuse (`application/quality_assessment.py`)**:
  - Both new creation (`201 Created`) and exact identity reuse (`200 OK`, `reused=true`) require `validate_persisted_profile_integrity()`, schema-contract verification, active/recovery-blocked deletion checks, AND Level 2 full streaming SHA-256 canonical Parquet verification (`open_verified_canonical_artifact()`), setting `evidence_trust_boundary="full_storage_and_artifact_verified"`.
  - Unsupported legacy `v1` profiles fail closed (`422 DATA_INTEGRITY`). Exact reuse validates `validate_persisted_assessment_integrity()` across byte size, SHA-256 digest, canonical configuration round trip, domain math/counts, and metadata parity (`422 QUALITY_ASSESSMENT_INTEGRITY_FAILED` on any tampering).
  - Strict incoming JSON parsing rejects duplicate keys and non-finite constants (`NaN`/`Infinity`) alongside oversized payloads (`413`).
- **Bounded Endpoints (`/api/v1`)**:
  - `POST /api/v1/profiles/{profile_id}/assessments` (`201` / `200`, mutation-token + trusted-origin protected, returns bounded summary without multi-MB JSON).
  - `GET /api/v1/profiles/{profile_id}/assessments` (`limit`, `cursor`, lightweight projection omitting `assessment_json`/`configuration_json`).
  - `GET /api/v1/quality-assessments/{assessment_id}` (verified summary & `QualityOutcomeConditions`).
  - `GET /api/v1/quality-assessments/{assessment_id}/observations` (`limit`, `offset`, exact filters `scope`, `column_name`, `availability`, `metric_id`, 1 MiB budget trimming).
  - `GET /api/v1/quality-assessments/{assessment_id}/outcomes` (`limit`, `offset`, exact filters `status`, `severity`, `metric_id`, human-readable `explanation`, 1 MiB budget trimming).
- **Deletion & Recovery Integration**:
  - Authoritative deletion planning (`GET /deletion-plan`) discovers exact `quality_assessment_ids`, exposes `quality_assessment_record_count` in impact summaries, and binds them in `plan_fingerprint` (`STALE_DELETION_PLAN` on newly added assessments).
  - Transactional metadata deletion (`commit_dataset_metadata_deletion_tx`) verifies exact assessment row count and removes `quality_assessment_records` before `profiling_records`.
  - Ambiguous commit handling verifies persisted identity/checksum on conflict errors, and cancellation waits for worker thread completion before releasing `WorkspaceIngestionLock`.

## Future Part 3.3+ Boundary (Unimplemented)

Part `3.3` (deterministic transformations), Part `3.4` (recommendations), Phase `4` (reusable pipelines), Phase `5` (quality contracts, quarantine, schema drift recovery, crash-safe publication), frontend workspace UI (`Phase 6`, `0/10` outreach), and `DF-T001`–`DF-T015` remain **not implemented**.

## Part 3.2.3 Final Production Closure

**Production status:** implemented and under Windows development-scope developer acceptance.

The production service uses the shared workspace lock for the full verification/evaluation/persistence boundary and rejects exact-reuse or retrieval records whose assessment identity, digest, configuration, counters, ownership, and semantic rule outcomes do not agree with persisted evidence.

Historical retrieval reconstructs evidence from the persisted profile, validates the profile payload, and does not claim a fresh Level 2 canonical-artifact disk check. It does, however, require the persisted profile and materialization ownership fields to remain consistent with the assessment record.

The independent closure review corrected historical parent-ownership validation: retrieval now rejects mismatched profile canonical-artifact SHA-256, canonical schema fingerprint, profiling configuration fingerprint, materialization source snapshot, or materialization schema fingerprint. This prevents a semantically recomputable assessment record from surviving solely because the parent profile metadata changed.

Creation and summary responses enforce `max_response_bytes`. Persisted immutable records remain authoritative; a response-budget failure does not imply metadata rollback.

Verification limits:

- One mutation lock and bounded 128-rule/8 MiB result ceilings.
- Keyset history pagination and offset page retrieval for observations/outcomes.
- Controlled 413 resource failures, 409 lock conflicts, 422 integrity failures, and 499 async cancellation.
- Real subprocess interruption is verified for `os._exit(9)` before commit and after commit on Windows.
- Real POSIX interruption remains the only non-Windows interruption limitation.
