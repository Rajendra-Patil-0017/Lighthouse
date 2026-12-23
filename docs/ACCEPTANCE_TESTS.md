# Production Reliability Acceptance Tests

> **Scope distinction:** This register defines the production reliability acceptance tests for Lighthouse Core (`v0.1.0`). Statuses below reflect the **Part 7.1–7.3** repository audit against actual production tests in `backend/tests/` and live Chrome verification (`2026-12-23`), kept strictly distinct from laboratory experiments in `lighthouse-lab/tests/`.
>
> **Traceability note:** Existing `DF-T*` identifiers from the earlier `DataForge` naming are preserved for continuity.

| ID | Scenario | Expected behavior | Status |
|---|---|---|---|
| DF-T001 | Valid decimal conversion | Exact decimal value preserved | VERIFIED (engine level) — `test_transformation_operations_333.py::test_cast_decimal_exact_precision_scale_and_context_safety` |
| DF-T002 | Invalid decimal conversion | Original value quarantined | PARTIALLY VERIFIED — `cast_column` fails closed preserving original input; per-row decimal-cast quarantine artifacts inside pipeline steps remain deferred |
| DF-T003 | Critical contract violation | Publication blocked | VERIFIED — `test_pipeline_quality_contracts_51.py` verifies Critical violation blocks artifact registration |
| DF-T004 | Standard quarantine exceeds threshold | Publication blocked | VERIFIED — `test_pipeline_quarantine_duplicates_52.py::test_tolerance_boundary_overlapping_rules_and_df_t015` |
| DF-T005 | Standard quarantine equals threshold | Threshold check passes | VERIFIED — `test_pipeline_quarantine_duplicates_52.py::test_tolerance_boundary_overlapping_rules_and_df_t015` |
| DF-T006 | Identical duplicate records | Approved removal recorded | VERIFIED (engine + lineage) — `test_transformation_foundation_331.py`, `test_transformation_operations_333.py` |
| DF-T007 | Conflicting transaction IDs | All conflicting records quarantined | VERIFIED (blocks & records evidence) — `test_pipeline_quality_contracts_51.py`, `test_pipeline_quarantine_duplicates_52.py` |
| DF-T008 | Compatible column rename | Execution awaits approval | VERIFIED — `test_schema_drift_53.py::test_df_t008_compatible_rename_candidate_requires_approval` + live Chrome verified (`2026-12-23`) |
| DF-T009 | Ambiguous rename candidates | No automatic mapping | VERIFIED — `test_schema_drift_53.py::test_df_t009_ambiguous_drift_never_auto_maps` |
| DF-T010 | Recovery rejected or expired | Previous output preserved | VERIFIED — `test_human_approved_recovery_54.py::test_recovery_approval_lifecycle_api_triggers_and_deletion_integration` |
| DF-T011 | Crash during publication | Previous successful output accessible | VERIFIED (Windows/simulated) — `test_crash_safe_publication_55.py::test_df_t011_crash_before_commit_preserves_previous_successful_output`; native-POSIX unverified |
| DF-T012 | Output filename collision | Existing output never overwritten | VERIFIED (Windows) — `test_crash_safe_publication_55.py::test_df_t012_output_filename_collision_never_overwrites`; native-POSIX unverified |
| DF-T013 | Complete dataset deletion | Associated data artifacts removed | PARTIALLY VERIFIED — `test_pipeline_evidence_closure_52.py` passes; 3 Windows sandbox `os.link()` tests fail with `[WinError 5]` in `test_dataset_deletion_execution_242.py` |
| DF-T014 | Deletion audit inspection | No sensitive source information retained | VERIFIED — `test_dataset_deletion_planning_241.py::test_workspace_lock_conflict_and_security_headers_and_log_privacy` and minimized completion receipts |
| DF-T015 | All records quarantined | Publication blocked | VERIFIED — `test_pipeline_quarantine_duplicates_52.py::test_tolerance_boundary_overlapping_rules_and_df_t015` |
