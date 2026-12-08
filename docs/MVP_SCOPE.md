# MVP Scope Charter (Lighthouse Core v0.1.0)

> **Implementation status:** All 17 MVP capabilities listed below are **PROPOSED / NOT IMPLEMENTED** as of Part 0.2. Only the isolated `lighthouse-lab` environment and project specification exist.

## MUST HAVE — Approved MVP Scope (v0.1.0)

1. **CSV and Excel ingestion** *(Not implemented)*
2. **Immutable, explicitly deletable original snapshots** *(Not implemented)*
3. **Dataset profiling** *(Not implemented)*
4. **Explainable data quality recommendations** *(Not implemented)*
5. **Six deterministic transformation operations** *(Not implemented; exact specifications to be finalized before engine implementation)*
6. **Reusable linear pipelines** *(Not implemented)*
7. **Version-specific pipeline approval** *(Not implemented)*
8. **Basic data quality contracts** *(Not implemented)*
9. **Quarantine and duplicate handling** *(Not implemented)*
10. **Manual pipeline execution** *(Not implemented)*
11. **Conservative column rename detection** *(Not implemented)*
12. **Human-approved recovery** *(Not implemented)*
13. **Crash-safe publication** *(Not implemented)*
14. **Dataset and execution history** *(Not implemented)*
15. **CSV and Excel export** *(Not implemented)*
16. **Basic quality dashboard** *(Not implemented)*
17. **Synthetic NGO donations case study** *(Not implemented)*

## LATER — Explicitly Deferred Features

The following belong to post-MVP milestones and must not be pulled into v0.1.0 without formal scope approval:

- Visual DAG pipeline builder
- React Flow integration
- JSON ingestion
- REST API connectors
- SQL database connectors
- Scheduled execution
- Automatic folder monitoring
- Advanced schema recovery
- Column-level lineage
- Advanced privacy detection
- Append and incremental ingestion
- Public online processing demo
- Optional AI assistance

## PROHIBITED APPROACHES

- Silent data loss
- Unapproved recovery changes
- Invented missing values
- Arbitrary user-supplied code execution
- Mandatory paid services
- Unsupported accuracy or social-impact claims
- Unnecessary distributed processing infrastructure (e.g., Spark, Kafka, Celery)

## MVP Release Acceptance Boundaries

Lighthouse Core v0.1.0 is complete only when:

- All 17 MUST HAVE capabilities are implemented, verified, and free of prohibited approaches.
- All 15 production reliability acceptance tests (`DF-T001`–`DF-T015` in [ACCEPTANCE_TESTS.md](ACCEPTANCE_TESTS.md)) pass.
- Production UI work satisfies the 10-user outreach gate prior to Phase 1.4/Phase 6 completion.
- The synthetic NGO donations reference case study runs end-to-end without silent failures or binary float financial drift.

## Scope Expansion Policy

No deferred feature or new runtime infrastructure may be added to an active milestone without:

1. Written justification tied to a verified user need or technical blocker.
2. Impact assessment on the ~8 GB host RAM constraint and solo-developer timeline.
3. Explicit developer approval and an update to this charter and [TECHNICAL_DECISIONS.md](TECHNICAL_DECISIONS.md).
