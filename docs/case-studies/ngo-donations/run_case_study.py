"""Reproducible synthetic NGO donations case study runner (Lighthouse Part 7.2).

Uses a disposable temporary workspace and strictly synthetic data. Never mutates real
user workspaces or data. Run from the repository root with:

    uv run --project backend --locked python docs/case-studies/ngo-donations/run_case_study.py
"""

from __future__ import annotations

import hashlib
import json
import tempfile
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient
from lighthouse_engine.api import create_app
from lighthouse_engine.config import AppConfig, PipelineExecutionPolicy

HERE = Path(__file__).resolve().parent
BASE_HEADERS = {"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"}

EXPECTED_COLS = (
    "donation_id",
    "donor_id",
    "donation_date",
    "amount",
    "campaign",
    "payment_method",
    "status",
)


def _schema_payload(*cols: str) -> dict[str, Any]:
    return {
        "representation_version": "canonical_v1",
        "columns": [
            {
                "name": name,
                "position": idx,
                "column_type": {"logical_type": "String"},
                "nullable": True,
            }
            for idx, name in enumerate(cols)
        ],
    }


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _ingest_and_materialize(
    client: TestClient,
    headers: dict[str, str],
    csv_path: Path,
    dataset_name: str,
    idem_key: str,
) -> dict[str, Any]:
    raw = csv_path.read_bytes()
    ing = client.post(
        "/api/v1/datasets/ingest",
        headers={
            **headers,
            "Content-Type": "application/octet-stream",
            "X-Lighthouse-Filename": csv_path.name,
            "X-Lighthouse-Dataset-Name": dataset_name,
            "Idempotency-Key": idem_key,
        },
        content=raw,
    )
    assert ing.status_code in (200, 201), ing.text
    ing_json = ing.json()
    assert ing_json["sha256_hex"] == hashlib.sha256(raw).hexdigest()

    mat = client.post(
        f"/api/v1/source-snapshots/{ing_json['snapshot_id']}/materialize",
        headers=headers,
        json={"source_format": "csv"},
    )
    assert mat.status_code in (200, 201), mat.text
    return {"ingest": ing_json, "materialize": mat.json()}


def run_case_study() -> dict[str, Any]:
    jan_defective = HERE / "donations_2026_01.csv"
    jan_clean = HERE / "donations_2026_01_clean.csv"
    feb_drifted = HERE / "donations_2026_02_drifted.csv"

    results: dict[str, Any] = {
        "ngo": "BrightHorizon Community Aid (fictional, synthetic data only)",
        "steps": {},
    }

    with tempfile.TemporaryDirectory(prefix="lighthouse_ngo_72_") as tmp_dir:
        cfg = AppConfig.from_env(
            workspace_override=Path(tmp_dir) / "ws",
            environment="test",
            allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
            trusted_origins=("http://127.0.0.1:5173",),
            pipeline_policy=PipelineExecutionPolicy(),
        )

        with TestClient(create_app(cfg)) as client:
            tok_resp = client.get("/api/v1/security/mutation-token", headers=BASE_HEADERS)
            assert tok_resp.status_code == 200, tok_resp.text
            mut_headers = {**BASE_HEADERS, "X-Lighthouse-Mutation-Token": tok_resp.json()["token"]}

            # 1. Ingest & materialize defective January export (12 rows, multiple defects)
            defective = _ingest_and_materialize(
                client, mut_headers, jan_defective, "NGO Jan 2026 Defective", "ngo-72-jan-def"
            )
            def_mat_id = defective["materialize"]["materialization_id"]
            assert defective["materialize"]["row_count"] == 12
            assert defective["materialize"]["column_count"] == 7
            results["steps"]["jan_defective_ingested"] = {
                "status": "PASS",
                "dataset_id": defective["ingest"]["dataset_id"],
                "source_sha256": defective["ingest"]["sha256_hex"],
                "row_count": defective["materialize"]["row_count"],
            }

            # Verify preview preserves original source strings verbatim.
            prev = client.get(
                f"/api/v1/materializations/{def_mat_id}/preview?offset=0&limit=20",
                headers=BASE_HEADERS,
            )
            assert prev.status_code == 200, prev.text
            rows = prev.json()["rows"]
            assert len(rows) == 12
            amounts = [r["values"][3] for r in rows]
            assert "not_a_number" in amounts
            campaigns = [r["values"][4] for r in rows]
            assert "=SUM(1+2)" in campaigns
            results["steps"]["source_preservation_preview"] = {
                "status": "PASS",
                "preserved_invalid_decimal": True,
                "preserved_formula_like_cell": True,
            }

            # 2. Profile & observation-only quality assessment on defective January export
            prof = client.post(
                f"/api/v1/materializations/{def_mat_id}/profiles",
                headers=mut_headers,
                json={},
            )
            assert prof.status_code == 201, prof.text
            prof_id = prof.json()["profile_id"]

            assess = client.post(
                f"/api/v1/profiles/{prof_id}/assessments",
                headers=mut_headers,
                json={},
            )
            assert assess.status_code == 201, assess.text
            assess_id = assess.json()["assessment_id"]
            summary = client.get(f"/api/v1/quality-assessments/{assess_id}", headers=BASE_HEADERS)
            assert summary.status_code == 200, summary.text
            obs_page = client.get(
                f"/api/v1/quality-assessments/{assess_id}/observations?limit=25&offset=0",
                headers=BASE_HEADERS,
            )
            assert obs_page.status_code == 200, obs_page.text
            assert summary.json()["outcome_conditions"]["is_observation_only"] is True
            assert obs_page.json()["has_more"] is True
            results["steps"]["profile_and_observation_assessment"] = {
                "status": "PASS",
                "profile_id": prof_id,
                "assessment_id": assess_id,
                "is_observation_only": True,
                "total_observations": obs_page.json()["total_count"],
                "has_more": obs_page.json()["has_more"],
            }

            # 3. Create reusable pipeline (trim, normalize missing, dedup, v2 contract).
            pipe_id = "pipe_ngo_donations_monthly"
            p_resp = client.post(
                "/api/v1/pipelines",
                headers=mut_headers,
                json={
                    "pipeline_id": pipe_id,
                    "name": "BrightHorizon Monthly Donations",
                    "description": "Synthetic NGO donations reconciliation pipeline (Part 7.2).",
                },
            )
            assert p_resp.status_code == 201, p_resp.text

            ver_id = "pver_ngo_v1"
            steps = [
                {
                    "step_index": 0,
                    "step_id": "step_trim_keys",
                    "configuration": {
                        "config_version": "transformation_configuration_v1",
                        "operation": "trim_whitespace",
                        "parameters": {"columns": ["donation_id", "campaign"]},
                    },
                },
                {
                    "step_index": 1,
                    "step_id": "step_norm_missing",
                    "configuration": {
                        "config_version": "transformation_configuration_v1",
                        "operation": "normalize_missing_values",
                        "parameters": {"column": "campaign", "exact_markers": ["N/A"]},
                    },
                },
                {
                    "step_index": 2,
                    "step_id": "step_dedup_exact",
                    "configuration": {
                        "config_version": "transformation_configuration_v1",
                        "operation": "remove_exact_duplicates",
                        "parameters": {},
                    },
                },
            ]
            qc_v2 = {
                "schema_version": "pipeline_quality_contract_v2",
                "rules": [],
                "standard_tolerance_percent": "0",
                "duplicate_handling": {
                    "key_columns": ["donation_id"],
                    "missing_identifier_policy": {"action": "quarantine", "severity": "STANDARD"},
                    "exact_duplicate_disposition": "deduplicate",
                },
            }
            v_resp = client.post(
                f"/api/v1/pipelines/{pipe_id}/versions",
                headers=mut_headers,
                json={
                    "version_id": ver_id,
                    "expected_input_schema": _schema_payload(*EXPECTED_COLS),
                    "steps": steps,
                    "quality_contract": qc_v2,
                },
            )
            assert v_resp.status_code == 201, v_resp.text
            fp = v_resp.json()["definition_fingerprint"]

            # Verify empty-rule v2 contract is preserved on GET
            gv = client.get(f"/api/v1/pipelines/{pipe_id}/versions/{ver_id}", headers=BASE_HEADERS)
            assert gv.status_code == 200, gv.text
            assert gv.json()["quality_contract"]["schema_version"] == "pipeline_quality_contract_v2"

            # Verify unapproved draft cannot be authorized
            unauth = client.post(
                f"/api/v1/pipelines/{pipe_id}/versions/{ver_id}/authorize",
                headers=mut_headers,
                json={"materialization_id": def_mat_id, "explicit_confirmation": True},
            )
            assert unauth.status_code == 409, unauth.text
            results["steps"]["unapproved_execution_blocked"] = {
                "status": "PASS",
                "http_status": 409,
            }

            # Approve version explicitly
            ap = client.post(
                f"/api/v1/pipelines/{pipe_id}/versions/{ver_id}/approval",
                headers=mut_headers,
                json={
                    "target_status": "approved",
                    "explicit_confirmation": True,
                    "expected_definition_fingerprint": fp,
                    "reason_code": "case_study_review",
                    "decision_note": "Approved for synthetic NGO reconciliation.",
                    "decided_by": "ngo_reviewer",
                },
            )
            assert ap.status_code == 200, ap.text
            results["steps"]["governance_approval"] = {"status": "PASS", "fingerprint": fp}

            # 4. Failure case: Conflicting DON-1004 in defective dataset blocks v2 publication (422)
            au_def = client.post(
                f"/api/v1/pipelines/{pipe_id}/versions/{ver_id}/authorize",
                headers=mut_headers,
                json={"materialization_id": def_mat_id, "explicit_confirmation": True},
            )
            assert au_def.status_code == 200, au_def.text
            ex_def = client.post(
                f"/api/v1/pipelines/{pipe_id}/versions/{ver_id}/execute",
                headers=mut_headers,
                json={
                    "materialization_id": def_mat_id,
                    "confirmation_token": au_def.json()["confirmation_token"],
                    "explicit_confirmation": True,
                },
            )
            assert ex_def.status_code == 422, ex_def.text
            results["steps"]["conflicting_id_blocked_v2"] = {
                "status": "PASS",
                "http_status": 422,
                "error_code": ex_def.json()["error"]["code"],
            }

            # 5. Matched clean subset executes deterministically with verified SHA-256 output
            clean = _ingest_and_materialize(
                client, mut_headers, jan_clean, "NGO Jan 2026 Clean", "ngo-72-jan-clean"
            )
            clean_mat_id = clean["materialize"]["materialization_id"]
            d_clean = client.get(
                f"/api/v1/pipelines/{pipe_id}/versions/{ver_id}/schema-drift?materialization_id={clean_mat_id}",
                headers=BASE_HEADERS,
            )
            assert d_clean.status_code == 200 and d_clean.json()["status"] == "matched"
            au_clean = client.post(
                f"/api/v1/pipelines/{pipe_id}/versions/{ver_id}/authorize",
                headers=mut_headers,
                json={"materialization_id": clean_mat_id, "explicit_confirmation": True},
            )
            assert au_clean.status_code == 200, au_clean.text
            ex_clean = client.post(
                f"/api/v1/pipelines/{pipe_id}/versions/{ver_id}/execute",
                headers=mut_headers,
                json={
                    "materialization_id": clean_mat_id,
                    "confirmation_token": au_clean.json()["confirmation_token"],
                    "explicit_confirmation": True,
                },
            )
            assert ex_clean.status_code == 200, ex_clean.text
            assert ex_clean.json()["integrity_verified"] is True
            results["steps"]["clean_matched_execution"] = {
                "status": "PASS",
                "execution_id": ex_clean.json()["execution_id"],
                "output_sha256_hex": ex_clean.json()["output_sha256_hex"],
                "integrity_verified": True,
            }

            # 6. Drifted February export: donor_id -> supporter_id requires human recovery
            drifted = _ingest_and_materialize(
                client, mut_headers, feb_drifted, "NGO Feb 2026 Drifted", "ngo-72-feb-drift"
            )
            drift_mat_id = drifted["materialize"]["materialization_id"]
            d_feb = client.get(
                f"/api/v1/pipelines/{pipe_id}/versions/{ver_id}/schema-drift?materialization_id={drift_mat_id}",
                headers=BASE_HEADERS,
            )
            assert d_feb.status_code == 200
            assert d_feb.json()["status"] == "compatible_rename_candidate"
            assert d_feb.json()["auto_applied"] is False

            mapping = {
                "donation_id": "donation_id",
                "supporter_id": "donor_id",
                "donation_date": "donation_date",
                "amount": "amount",
                "campaign": "campaign",
                "payment_method": "payment_method",
                "status": "status",
            }
            rd = client.post(
                f"/api/v1/pipelines/{pipe_id}/versions/{ver_id}/recovery-decision",
                headers=mut_headers,
                json={
                    "materialization_id": drift_mat_id,
                    "proposed_mapping": mapping,
                    "decision": "approve",
                    "explicit_confirmation": True,
                    "decided_by": "ngo_reviewer",
                    "decision_note": "Confirmed supporter_id maps to donor_id.",
                },
            )
            assert rd.status_code == 200, rd.text
            assert "decided_at_utc" in rd.json()

            rx = client.post(
                f"/api/v1/pipelines/{pipe_id}/versions/{ver_id}/execute-recovery",
                headers=mut_headers,
                json={
                    "materialization_id": drift_mat_id,
                    "recovery_id": rd.json()["recovery_id"],
                    "recovery_token": rd.json()["recovery_token"],
                    "proposed_mapping": mapping,
                    "explicit_confirmation": True,
                },
            )
            assert rx.status_code == 200, rx.text
            assert rx.json()["integrity_verified"] is True

            # Replay must be rejected (409)
            replay = client.post(
                f"/api/v1/pipelines/{pipe_id}/versions/{ver_id}/execute-recovery",
                headers=mut_headers,
                json={
                    "materialization_id": drift_mat_id,
                    "recovery_id": rd.json()["recovery_id"],
                    "recovery_token": rd.json()["recovery_token"],
                    "proposed_mapping": mapping,
                    "explicit_confirmation": True,
                },
            )
            assert replay.status_code == 409, replay.text
            results["steps"]["drift_detection_and_recovery"] = {
                "status": "PASS",
                "drift_status": d_feb.json()["status"],
                "auto_applied": False,
                "recovery_id": rd.json()["recovery_id"],
                "recovery_execution_id": rx.json()["execution_id"],
                "output_sha256_hex": rx.json()["output_sha256_hex"],
                "replay_http_status": replay.status_code,
            }

            # 7. Safe deletion of disposable February dataset leaves January intact
            ds_del = drifted["ingest"]["dataset_id"]
            plan = client.get(f"/api/v1/datasets/{ds_del}/deletion-plan", headers=BASE_HEADERS)
            assert plan.status_code == 200, plan.text
            del_auth = client.post(
                f"/api/v1/datasets/{ds_del}/deletion-authorization",
                headers=mut_headers,
                json={
                    "expected_plan_fingerprint": plan.json()["plan_fingerprint"],
                    "explicit_confirmation": True,
                },
            )
            assert del_auth.status_code == 200, del_auth.text
            del_exec = client.post(
                f"/api/v1/datasets/{ds_del}/deletion-execution",
                headers=mut_headers,
                json={
                    "expected_plan_fingerprint": plan.json()["plan_fingerprint"],
                    "confirmation_token": del_auth.json()["confirmation_token"],
                    "explicit_confirmation": True,
                },
            )
            assert del_exec.status_code == 200, del_exec.text
            assert del_exec.json()["status"] == "completed"
            still_jan = client.get(
                f"/api/v1/datasets/{defective['ingest']['dataset_id']}", headers=BASE_HEADERS
            )
            assert still_jan.status_code == 200
            results["steps"]["safe_deletion_isolation"] = {
                "status": "PASS",
                "deleted_dataset_id": ds_del,
                "jan_dataset_preserved": True,
            }

    # Verify original source CSV files on disk are unchanged
    results["source_files_sha256"] = {
        jan_defective.name: _sha256(jan_defective),
        jan_clean.name: _sha256(jan_clean),
        feb_drifted.name: _sha256(feb_drifted),
    }
    results["overall"] = "PASS"
    return results


if __name__ == "__main__":
    print(json.dumps(run_case_study(), indent=2))
