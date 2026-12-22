# Production Reliability Acceptance Tests

> **Scope distinction:** This register defines the production reliability acceptance tests for Lighthouse Core (`v0.1.0`). They are **completely separate** from the laboratory tests in `lighthouse-lab/tests/` and the Phase 1.1–1.4.4 + Parts 2.1–2.2 backend/frontend foundation, ingestion, and connector verification tests in `backend/tests/` and `frontend/src/` (all `DF-T001`–`DF-T015` remain `NOT IMPLEMENTED`).
>
> **Traceability note:** Existing `DF-T*` identifiers from the earlier `DataForge` naming are preserved for continuity.

| ID | Scenario | Expected behavior | Status |
|---|---|---|---|
| DF-T001 | Valid decimal conversion | Exact decimal value preserved | NOT IMPLEMENTED |
| DF-T002 | Invalid decimal conversion | Original value quarantined | NOT IMPLEMENTED |
| DF-T003 | Critical contract violation | Publication blocked | IMPLEMENTED — focused pipeline execution suite verifies Critical violation blocks artifact registration |
| DF-T004 | Standard quarantine exceeds threshold | Publication blocked | IMPLEMENTED WITH 0% MVP boundary — focused tests verify any Standard violation exceeds the fixed 0% tolerance and blocks publication; actual quarantine artifacts remain deferred |
| DF-T005 | Standard quarantine equals threshold | Threshold check passes | IMPLEMENTED — focused tests verify a Standard contract with zero violating source records passes the fixed 0% threshold |
| DF-T006 | Identical duplicate records | Approved removal recorded | NOT IMPLEMENTED |
| DF-T007 | Conflicting transaction IDs | All conflicting records quarantined | NOT IMPLEMENTED |
| DF-T008 | Compatible column rename | Execution awaits approval | NOT IMPLEMENTED |
| DF-T009 | Ambiguous rename candidates | No automatic mapping | NOT IMPLEMENTED |
| DF-T010 | Recovery rejected or expired | Previous output preserved | NOT IMPLEMENTED |
| DF-T011 | Crash during publication | Previous successful output accessible | NOT IMPLEMENTED |
| DF-T012 | Output filename collision | Existing output never overwritten | NOT IMPLEMENTED |
| DF-T013 | Complete dataset deletion | Associated data artifacts removed | NOT IMPLEMENTED |
| DF-T014 | Deletion audit inspection | No sensitive source information retained | NOT IMPLEMENTED |
| DF-T015 | All records quarantined | Publication blocked | IMPLEMENTED AT THE PART 5.1 BLOCKING BOUNDARY — Critical or Standard violations for the complete affected record set block publication; quarantine artifacts remain deferred |
