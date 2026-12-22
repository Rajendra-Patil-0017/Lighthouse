# Pipeline Quality Contracts

## Scope

Part 5.1 binds a closed, deterministic row-quality contract to an immutable
pipeline version. It evaluates the final transformed rows in the supervised
pipeline worker, before output publication or artifact registration.

The supported versioned rule predicates are:

- `not_null`: a value is invalid only when it is null. Empty and whitespace-only
  strings remain distinct, present values.
- `numeric_comparison`: exact `eq`, `ne`, `gt`, `gte`, `lt`, or `lte` comparison
  against an integer or fixed-point Decimal column. Decimal thresholds are
  non-scientific exact literals whose scale does not exceed the output column's
  scale. Binary floating-point contract literals and Float columns are rejected.
- `allowed_values`: exact, type-matched membership for String, Int64, Decimal,
  Boolean, or ISO Date columns. Null is not a member; use `not_null` when a
  separate null rule is also useful.

Rules use the existing `CRITICAL`, `STANDARD`, and `WARNING` severities.
Critical and Standard violations block publication; the Standard tolerance is
currently fixed at the confirmed default of 0%. Warning outcomes are reported
but do not block publication. Nonzero, version-specific Standard tolerance
requires quarantine behavior and is deferred to Part 5.2.

## Ownership and execution

The canonical `quality_contract` is part of the pipeline version definition and
its approval-bound definition fingerprint. Rules are checked against exact
columns and types in the predicted final output schema. Legacy versions without
a contract keep their prior canonical representation and fingerprint; the
contract is stored inside the existing canonical version JSON, so Part 5.1
requires no database migration.

The worker evaluates rules after all configured transformations. Current
pipeline operations preserve row identity or remove exact duplicates; they do
not expand rows. The worker carries source-record multiplicities through exact
duplicate survivor lineage, so one final row can represent multiple identical
source records. Per-rule and severity counts use those multiplicities, while
affected-record totals union row masks so a record failing multiple rules is
counted once. No row indices or source values are returned; the denominator
remains the original input record count.

The parent validates result shape, rule IDs/severities, and the original input
count. A non-publishable result raises
`PIPELINE_QUALITY_CONTRACT_FAILED` (HTTP 422) before publication. The staged
output is rolled back; it is not registered, moved to the output area, or
silently filtered. Successful execution responses include the bounded
non-sensitive outcome summary.

## Boundaries and remaining work

Part 5.1 does not create quarantine artifacts, implement nonzero Standard
tolerance, or detect conflicting duplicate identifiers. Those behaviors remain
for Part 5.2. A warning-only contract may publish rows that violate that warning
rule, as required by the non-blocking Warning severity.

The detailed outcome is returned on successful execution and safe scalar
failure counts are returned for blocked executions. The current pipeline
execution lifecycle stores the failure code, not the full rule outcome; durable
outcome history is not added by this milestone. Financial currency/scale policy
and native-POSIX execution remain outside this milestone and retain their
existing documented limitations.

## Part 5.2 enforcement extension

Part 5.2 is a finalized design, not an implementation claim. The partial
contract fields already present in the worktree are not yet authoritative:
duplicate detection must occur against source records before transformations,
and no `preserve`/`deduplicate` partial implementation should be inferred as
the final contract representation.

### 5.2 contract representation

Historical 5.1 `pipeline_quality_contract_v1` versions must remain byte-for-byte
and fingerprint-compatible. New 5.2 versions should use
`pipeline_quality_contract_v2`; 5.1 is not extended in place with 5.2 fields.
This avoids changing historical canonical JSON or approval fingerprints.

The closed v2 shape is:

```json
{
  "schema_version": "pipeline_quality_contract_v2",
  "rules": [],
  "standard_tolerance_percent": "0",
  "duplicate_handling": {
    "key_columns": ["identifier"],
    "missing_identifier_policy": {
      "action": "quarantine",
      "severity": "STANDARD"
    },
    "exact_duplicate_disposition": "preserve"
  }
}
```

The `duplicate_handling` member is optional. Omission disables duplicate-key
checking and is a valid v2 contract. Its presence enables duplicate-key
checking and requires all three members shown above:

- `key_columns`;
- `missing_identifier_policy`;
- `exact_duplicate_disposition`.

For this reconciliation:

- `rules` is the existing closed 5.1 rule list.
- `standard_tolerance_percent` is an exact decimal string in `[0,100]` and is
  required in v2 (no omitted/non-canonical meaning).
- `duplicate_handling` is required only when duplicate-key checking is enabled.
  `key_columns` is then a non-empty ordered, unique list of exact source column
  names.
- `missing_identifier_policy` is required and closed. `action` is `accept` or
  `quarantine`; `severity` is required when action is `quarantine` and may be
  `STANDARD` or `CRITICAL`. There is no implicit missing-key severity.
- `exact_duplicate_disposition` is required and is `preserve` or `deduplicate`;
  absence of this field is invalid. `preserve` is the approved default policy,
  but v2 contracts should express it explicitly.
- `deduplicate` requires explicit version approval and an approved deterministic
  survivor policy.

Contracts that omit `duplicate_handling` must not require or validate
`key_columns`, and must not perform identifier duplicate/conflict/missing-key
evaluation. This preserves v1 behavior and avoids making duplicate checking a
mandatory v2 feature.

When duplicate handling is enabled for a source schema containing timestamp
values that participate in source comparison, `duplicate_handling` must include
the version-bound `timestamp_canonicalization` object described below.
Naive timestamps without an explicit zone policy are unsupported rather than
silently defaulted.

Alternative v2 contract forms should not silently reinterpret 5.1 fields.
Legacy v1 configurations are accepted only through the existing v1 parser;
legitimate v2 configurations are not accepted as v1.

### Source duplicate detection

Duplicate and missing-key detection occurs before pipeline transformations,
casts, filters, or deduplicating steps. The source canonical representation,
exact source ordinals, source schema, and source snapshot identity are inputs
to duplicate evaluation. Repeated identifiers across separate monthly snapshots
are not cross-snapshot conflicts.

Within one execution:

- Missing any configured key component is handled exclusively by
  `missing_identifier_policy`.
- With `accept`, a missing key is not a quarantine reason solely due to missing
  identity. It remains eligible for all other quality rules and keeps its source
  ordinal/disposition accounting. It cannot enter identifier-based duplicate
  grouping.
- With `quarantine`, the policy must include an explicit `STANDARD` or
  `CRITICAL` severity. It is invalid to omit severity or rely on an implicit
  default.
- Records sharing an identifier with conflicting source values are all
  `quarantined` and receive Critical duplicate-conflict reason codes.
- Exact duplicate groups with identical canonical source rows and identical key
  values are not conflicts.
- Exact duplicate disposition is `preserve` unless the approved v2 contract
  explicitly chooses `deduplicate`.

Detection must not depend on earlier failed casts or transformation filtering.
If raw canonical values cannot be compared safely, the execution is indeterminate
rather than silently resolved.

### Canonical source-row comparison

Exact duplicate/conflict comparison uses source canonical values and a closed,
type-aware comparison representation. Comparison must not use binary floating
point or implicit text coercion.

- Decimal values compare exactly; their canonical decimal representation,
  including scale/precision policy, must be known and must not be converted
  through floating point.
- Dates use canonical ISO calendar representation. Timestamps use canonical
  timezone-aware representation with explicit UTC offset/zone policy; if the
  source representation cannot be normalized safely under that policy, the
  comparison is unsupported rather than coerced.
- Null is a distinct typed value and is never equal to an empty string.
- Strings compare exact content, including whitespace and leading zeros.
  Trimming, case-folding, locale normalization, and Unicode normalization are
  never implicit.
- Numeric identifiers preserve source representation for duplicate/lineage
  evidence and do not silently normalize into another numeric type.
- Unsupported Polars/logical types, ambiguous source encodings, failed casts,
  timezone ambiguity, or incompatible canonical representations make duplicate
  evaluation indeterminate and require a safe execution error, not a
  conflict/deduplication decision.

The canonical source schema and type policy are part of the v2 execution
identity/fingerprint. Numeric/text source representation must remain distinguishable
where the source contract requires it. The exact serialization for keys used
in persisted lineage must be collision-resistant and non-sensitive enough for
the existing logging/privacy boundary.

#### Timestamp canonicalization policy

Source duplicate comparison must use a version-bound, deterministic timestamp
policy. This policy is included in the duplicate-handling configuration when
the source schema contains timestamp values that participate in duplicate
comparison (including any timestamp used by a non-key exact-row comparison).
It is not optional silently: a timestamp-bearing source with no applicable
explicit policy makes duplicate evaluation unsupported and blocks safely.

- timezone-aware timestamp values are converted to UTC for comparison; the
  instant is the comparison identity;
- original source offset and, where available, original zone name and text are
  retained in lineage, but are not used instead of UTC for duplicate identity;
- timezone-naive timestamp values are unsupported unless the contract
  explicitly selects an IANA/`tzdata` zone;
- in an explicitly zoned naive timestamp, ambiguous or nonexistent local times
  are unsupported and fail closed;
- date-only values are a distinct `date` type, never a timestamp;
- precision and fractional seconds are preserved to the precision explicitly
  supported; excess precision or unsupported representations fail closed;
- unsupported offsets, invalid calendar/time data, leap seconds, mixed or
  ambiguous encodings make duplicate evaluation unsupported.

An illustrative policy shape is:

```json
"timestamp_canonicalization": {
  "naive_timestamp_policy": "explicit_zone",
  "explicit_zone": "America/New_York",
  "ambiguous_local_time": "reject",
  "nonexistent_local_time": "reject",
  "aware_timestamps": "normalize_utc"
}
```

No policy may imply a host timezone. `UTC` is an explicit zone, not an implicit
default. Zone database identity/version should be recorded in execution
diagnostics so results are reproducible across Windows, Linux, and macOS.
Comparison must not depend on host `time.tzname`, `TZ`, or platform-local
timezone APIs. Alternate explicit resolution behavior requires versioned
contract approval and independent fixtures; it must not gain implicit fold,
gap, or host-zone fallback behavior.

#### Canonical key serialization

Canonical duplicate identity is a length-delimited, type-tagged byte sequence,
with no `str(value)`, Python representation, implicit text conversion,
floating-point conversion, or platform-specific serialization. The framing
version is part of every encoded key and canonical-source identity.

Supported type tags include `NUL`, `BOOL0`/`BOOL1`, `INT`, `DEC`, `STR`,
`DATE`, and `TS`. Each field is encoded as
`[domain+version][tag][payload length][payload]`, and composite keys encode
the ordered fields using a list length followed by each complete field frame.
This framing prevents tag/length concatenation collisions. Null is encoded
separately from empty string; booleans are separate from integers; integers
are separate from decimals; and decimal scale is encoded. For example integer
`1`, decimal `1.0`, and decimal `1.00` are distinct under the conservative
source-exact policy. Strings are strict UTF-8 and neither trimmed nor
Unicode-normalized. Numeric identifiers retain source type and representation:
string `"001"` is distinct from integer `1`. Dates are distinct from timestamps.

Nested maps/lists, unsupported Polars/logical types, mixed encodings, floats,
binary values, failed/ambiguous casts, and timestamps that cannot pass policy
are unsupported. Unsupported values are not assigned an invented canonical
key. Duplicate evaluation becomes unsupported and fails safely; raw bytes must
not be coerced or treated as a conflict/deduplication result.

Canonical key bytes may be hashed in memory with a versioned scheme such as
`LHCK:<framing_version>:SHA256(canonical_bytes)`. Persisted lineage must not
contain raw canonical keys or ordinary unsalted hashes of low-entropy
identifiers: those can expose source identifiers via dictionary matching.
Where persisted fingerprints are required, use application-persistent keyed
HMAC-SHA-256 with a purpose/domain label and full 256-bit digest, or an opaque
random per-execution key-group identifier. In-memory and persisted forms must
not be conflated. Framing and timestamp-policy versions are included in
execution identity; canonical key bytes are not a privacy boundary.

### Unique source-record disposition

Each original source record has exactly one terminal disposition:
`accepted`, `quarantined`, `rejected`, or `removed_duplicate`. Multiple reason
codes may attach to that single disposition. Rule and duplicate reason codes
must not create duplicate terminal dispositions.

Recommended reason-code families:

- `quality_rule:<rule_id>`
- `missing_identifier`
- `conflicting_identifier`
- `exact_duplicate_removed`
- `execution_blocked_by_critical`

Conflicting identifier records are `quarantined`, even though their
`conflicting_identifier` reason is Critical and prevents publication.
Critical row-quality violations are `rejected` and prevent publication.
Standard row-quality violations are `quarantined` and are counted toward
tolerance.
Warning row-quality violations remain report-only and do not change disposition
unless another reason does.
Missing identifiers:

- `accept`: remain eligible for normal accepted/quarantine/rule evaluation.
- `quarantine` with `STANDARD`: are quarantined and count toward Standard tolerance.
- `quarantine` with `CRITICAL`: are quarantined and block publication.

An `accept` missing-key record remains in normal duplicate-independent quality
evaluation. It is not an identifier duplicate candidate and must not bypass
missing/invalid value rules applied to other columns.

The partition invariant is:

```text
source_records
  = accepted
  + quarantined
  + rejected
  + removed_duplicate
```

No source record may have multiple terminal dispositions. Exact duplicate
removed records count in `removed_duplicate`, while an approved survivor remains
eligible for normal disposition. Duplicates whose key group is conflicting are
conflicting records, not exact deduplication candidates.

### Tolerance and publication gates

Tolerance is based on unique source records, not rule outcomes or final output
rows. The Standard percentage is:

```text
unique source records with Standard quarantine reasons
* 100 / total source records
```

Records with multiple Standard reasons are counted once. Records with Critical
and Standard reasons use their Critical disposition/reason and do not create
separate Standard tolerance credit. The boundary is inclusive:
`ratio <= tolerance` passes the threshold gate.

Publication requires all of:

1. no Critical disposition/reason;
2. Standard ratio is within tolerance;
3. accepted output has at least one source record.

Therefore tolerance may not be 100% as a bypass for an entirely quarantined
dataset. Critical or tolerance failure blocks a successful processed output.
An execution that has no accepted rows remains blocked even if its tolerance
calculation would pass.

The terminal disposition/reason and bounded outcome remain available after a
blocked execution.

Blocked executions follow this closed policy:

- no processed dataset is published;
- no successful output pointer is updated;
- execution status remains blocked/failed according to the existing lifecycle
  vocabulary and must not be represented as successful publication;
- verified quarantine records and disposition/lineage evidence are execution-owned
  evidence and must be registered safely;
- evidence remains inspectable through the execution-evidence mechanism rather
  than only as unowned workspace staging;
- ambiguous files and recovery manifests remain preserved for reconciliation;
- recovery must not silently delete quarantine evidence;
- a blocked evidence set is never silently converted into a successful output.

The evidence set is registered with `ArtifactORM` ownership, likely using
execution-bound opaque relative paths and the existing `quarantine` category,
plus verified lineage/disposition artifacts under approved existing or future
ownership categories. `ArtifactORM` itself has dataset ownership and category,
path, checksum, and size, but no direct execution foreign key in its current
shape. Execution ownership must therefore be established through one or more
durable, execution-validated bindings. A dedicated execution-evidence record
is the smallest safe architecture compatible with the current persistence
model; extending `ArtifactORM` with nullable execution fields alone is weaker
because it would not define evidence-set/authorization consistency and could
leave successful and evidence artifacts ambiguous. A larger standalone
execution/evidence subsystem is not justified for the current model.

The recommended record binds one artifact to: the pipeline authorization
consumption nonce, exact execution and dataset identities, artifact
id/dataset composite, evidence role/type, checksum/size, and evidence-set
status. The nonce's ledger row links to the consumed authorization and exact
execution/dataset. Database constraints/triggers or an equivalently
authoritative repository transaction must prove cross-record consistency;
application joins alone are insufficient. `ArtifactORM` remains responsible
for physical artifact registration and integrity.

Paths are execution-bound opaque validated segments containing only
allowlisted root/category, opaque IDs, and validated extensions. Generated
artifact, execution, and dataset identifiers must not contain caller-controlled
text or path separators. No prefix, directory name, or execution-relative path
is accepted as ownership proof. The existing portable, workspace-relative
artifact path builder should remain the model, with no-overwrite and
case-insensitive collision checks.

Successful dataset artifacts, blocked-execution evidence, and ambiguous/
unregistered files are distinct:

1. **Successful dataset artifacts** have exact dataset/artifact registration,
   integrity proof, and a successful processed-output publication/pointer
   relationship.
2. **Blocked-execution evidence** has exact evidence-registration/binding,
   integrity proof, and a non-success terminal execution relationship; it is
   inspectable evidence, not successful dataset output.
3. **Ambiguous/unregistered files** have no complete proven binding (or have
   partial/conflicting/uncertain metadata) and remain recovery evidence.

Registration failures and uncertain commits are handled closed:

- database failure or failed commit: evidence state is indeterminate; do not
  infer unregistered or delete;
- exact evidence and artifact rows, checksum/size, and authorization bindings
  all match: committed/valid;
- no rows and no conflicting registration: uncommitted/recoverable;
- partial/conflicting rows or cross-record mismatch: ambiguous and preserved;
- startup must not infer success, republish, or overwrite from physical files.

Startup recovery classifies evidence as valid, incomplete, ambiguous, or
unrelated/orphan:

- valid: exact complete artifact/evidence/authorization match;
- incomplete: verified staging or partial known state with no complete
  metadata registration;
- ambiguous: partial/conflicting rows, uncertain commit, cross-record mismatch,
  or failed integrity assessment;
- unrelated/orphan: no complete binding or trusted relationship.

Ambiguous and orphan/unrelated files remain preserved for operator/recovery
inspection. Dataset deletion inventories only registered evidence whose
evidence, authorization, dataset, artifact, path, checksum/size, and execution
state agree. Ambiguous, unregistered, unrelated, and insufficiently bound files
are not inferred or deleted. Cleanup of validated staging is allowed only after
exact validation and explicit closed-policy rules; valid registered evidence is
retained until the authorized dataset deletion route removes it.

Artifact registration and execution status must reconcile as an execution
evidence publication set:

1. stage evidence under exclusive execution ownership;
2. verify every file checksum and size;
3. durably bind evidence to execution/dataset/version/snapshot identity;
4. register exact `ArtifactORM` rows or retain an ambiguity/indeterminate
   assessment if metadata cannot be proven complete;
5. persist blocked execution status/evidence identity;
6. preserve staging/recovery manifests until exact cleanup can be proven.

The existing pipeline authorization consumption ledger can bind evidence to
execution identity, but it must not be misused as success evidence; a blocked
terminal status is distinct from `succeeded`. If the current execution table
is insufficient to enumerate/block evidence ownership safely, an execution
evidence table or equivalent durable binding is required rather than trusting
relative paths alone.

Ambiguous commits remain ambiguous, not uncommitted or deleted. Files present
without exact complete metadata, and manifests without exact artifact metadata,
must remain for operator/recovery inspection according to the existing
pipeline startup reconciliation and artifact commit assessment behavior.

Dataset deletion is the only authorized deletion route for registered execution
evidence. Deletion discovery must include execution-owned quarantine and
disposition/lineage artifacts and safely block or inventory related execution
evidence according to existing deletion dependency design. It must not infer
or delete ambiguous/unregistered evidence; uncertain files remain recovery
evidence and require separate operator review. This is consistent with the
existing dataset deletion restriction that pipeline outputs without durable
ownership cannot be safely backfilled or deleted.

### Deterministic exact-duplicate survivor

For `deduplicate`, a group is exact only if all non-key source columns compare
equal under the canonical source representation. The deterministic survivor is
the lowest canonical source ordinal (`source_ordinal`, 1-based). No content
value or later output value is used to choose a survivor.

Removed records receive `removed_duplicate`, reason
`exact_duplicate_removed`, and reference their survivor source ordinal.
The survivor's terminal disposition is evaluated normally. If it is
quarantined/rejected, removed duplicates are not reclassified merely to hide
that outcome. If a removed record is already in a conflict group, conflict
handling takes precedence and exact-deduplication is not applied.

Every removed record must be accounted for in counts and source lineage.
At minimum, duplicate lineage records the execution/version identity, key
values or a non-sensitive key fingerprint, survivor source ordinal, removed
source ordinal, and count/disposition summary.

### Source-to-output lineage

Before transformations, assign an immutable source ordinal to each original
source record. Preserve it across:

- source duplicate/conflict evaluation;
- exact-deduplication survivor/removal;
- pipeline transformations;
- final row-quality evaluation;
- accepted/quarantine/rejected partitioning.

The final accepted/quarantine/removed/rejected record mapping must be verifiable
as a partition of source ordinals. Existing exact-dedup lineage may carry
survivor multiplicity for 5.1, but 5.2 also requires disposition-level source
mapping for quarantine/conflict/missing-key outcomes.

### Artifacts

A successful 5.2 execution may produce:

- one non-empty processed-output artifact;
- an optional quarantine artifact containing source-preserving quarantined
  records and/or bounded disposition lineage;
- bounded lineage/disposition artifacts needed to prove source accounting.

Artifacts must retain source values required for quarantine traceability
without exposing raw records in API summaries. Processed and quarantine artifact
registration, ownership, SHA-256, and deletion behavior follows the existing
artifact categories and dataset deletion inventory. Source snapshots remain
immutable.

For blocked executions, quarantine and disposition/lineage evidence are
execution-owned evidence, not successful processed output. They should be
registered under the existing `quarantine`/approved lineage categories and
execution-relative, no-overwrite ownership paths, with exact dataset,
execution, and artifact metadata. Where existing `ArtifactORM` alone cannot
express execution ownership safely, the implementation design must add an
execution-evidence binding rather than infer ownership from names or prefixes.

### Atomic publication and recovery

Staging, publish, and pointer update follow the existing pipeline lifecycle:

1. exclusive execution staging;
2. verified source/input preparation;
3. source duplicate evaluation;
4. transformations and final rule evaluation;
5. disposition partition and account reconciliation;
6. write and verify staged artifacts;
7. publish with no-overwrite destination claims;
8. register all committed artifact metadata;
9. update execution/output pointers;
10. remove validated staging ownership evidence.

SQLite and filesystem publication are not jointly atomic. Missing metadata,
partial files, uncertain pointer state, or failed integrity verification must
preserve recovery evidence and must not infer success. Startup reconciliation
must not republish or overwrite an output. Recovery must distinguish:

- active worker;
- uncommitted validated staging;
- committed files with uncertain metadata;
- committed metadata/files;
- blocked execution.

Deleted datasets must include processed, quarantine, lineage/disposition,
staging, and published execution artifacts under ownership-validated deletion;
uncertain/unregistered files must not be silently inferred or deleted.

### Acceptance traceability

| Acceptance test | 5.2 design mapping |
|---|---|
| DF-T003 | A Critical row-quality or missing-identifier-Critical disposition blocks publication; no successful processed-output pointer is published. |
| DF-T004 | Standard quarantine ratio strictly above the approved version-specific tolerance blocks publication. |
| DF-T005 | Standard quarantine ratio equal to the approved tolerance passes only if no Critical disposition/reason exists and accepted output is non-empty. |
| DF-T006 | With explicitly approved `deduplicate`, identical exact source rows are deduplicated deterministically; the earliest source ordinal survives and every removed row is recorded. With default `preserve`, identical rows remain and the approved removal accounting is not fabricated. |
| DF-T007 | Every source record in a conflicting identifier group is quarantined with Critical conflict reasons and publication is blocked; no survivor is selected. |
| DF-T015 | When all source records are quarantined/rejected/removed with no accepted output, publication is blocked regardless of a 100% Standard tolerance setting. |
