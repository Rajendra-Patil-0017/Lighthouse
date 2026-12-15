# ruff: noqa: E501
"""Part 3.2.3 production quality assessment API, integrity, pagination, and privacy tests."""

from __future__ import annotations

import datetime as dt
import hashlib
import io
import json
import zipfile
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from lighthouse_engine.api import create_app
from lighthouse_engine.config import AppConfig, QualityAssessmentPolicy
from lighthouse_engine.domain.identifiers import ProfileId
from lighthouse_engine.errors import InvalidConfigurationError
from lighthouse_engine.infrastructure.database import (
    create_sqlite_engine,
    dispose_engine,
    get_database_path,
)


def _cfg(
    tmp_path: Path,
    name: str = "ws",
    *,
    quality_policy: QualityAssessmentPolicy | None = None,
) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        trusted_origins=("http://127.0.0.1:5173",),
        quality_assessment_policy=quality_policy or QualityAssessmentPolicy(),
    )


def _mut_headers(client: TestClient) -> dict[str, str]:
    tok = client.get(
        "/api/v1/security/mutation-token",
        headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
    )
    assert tok.status_code == 200
    return {
        "Origin": "http://127.0.0.1:5173",
        "X-Lighthouse-Request": "1",
        "X-Lighthouse-Mutation-Token": str(tok.json()["token"]),
    }


def _read_headers() -> dict[str, str]:
    return {"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"}


def _make_xlsx_bytes(sheets: list[tuple[str, bytes]]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "_rels/.rels",
            b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            b'<Relationship Id="rId1" '
            b'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/'
            b'officeDocument" Target="xl/workbook.xml"/>'
            b"</Relationships>",
        )
        sheet_tags, rel_tags, ct_tags = [], [], []
        for idx, (name, xml_data) in enumerate(sheets, start=1):
            part = f"xl/worksheets/sheet{idx}.xml"
            zf.writestr(part, xml_data)
            sheet_tags.append(
                f'<sheet name="{name}" sheetId="{idx}" state="visible" r:id="rId{idx}"/>'
            )
            rel_tags.append(
                f'<Relationship Id="rId{idx}" '
                'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/'
                f'worksheet" Target="worksheets/sheet{idx}.xml"/>'
            )
            ct_tags.append(
                f'<Override PartName="/{part}" ContentType='
                '"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            )
        zf.writestr(
            "xl/workbook.xml",
            (
                '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
                '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
                'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
                f"<sheets>{''.join(sheet_tags)}</sheets></workbook>"
            ).encode(),
        )
        zf.writestr(
            "xl/_rels/workbook.xml.rels",
            (
                '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
                '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                f"{''.join(rel_tags)}</Relationships>"
            ).encode(),
        )
        zf.writestr(
            "[Content_Types].xml",
            (
                '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
                '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
                '<Default Extension="rels" '
                'ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
                '<Default Extension="xml" ContentType="application/xml"/>'
                '<Override PartName="/xl/workbook.xml" ContentType='
                '"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
                f"{''.join(ct_tags)}</Types>"
            ).encode(),
        )
    return buf.getvalue()


def _create_profile(
    client: TestClient,
    *,
    headers: dict[str, str],
    filename: str,
    raw_bytes: bytes,
    source_format: str = "csv",
    xlsx_sheet_name: str | None = None,
    dataset_name: str = "Quality Test Dataset",
    prefix: str = "qa",
    markers: list[str] | None = None,
) -> dict[str, Any]:
    ing = client.post(
        "/api/v1/datasets/ingest",
        headers={
            **headers,
            "Content-Type": "application/octet-stream",
            "X-Lighthouse-Filename": filename,
            "X-Lighthouse-Dataset-Name": dataset_name,
            "Idempotency-Key": f"{prefix}-ing-{filename}",
        },
        content=raw_bytes,
    )
    assert ing.status_code in {200, 201}, ing.text
    ing_j = ing.json()
    mat_req: dict[str, Any] = {"source_format": source_format}
    if xlsx_sheet_name is not None:
        mat_req["xlsx_sheet_name"] = xlsx_sheet_name
    mat = client.post(
        f"/api/v1/source-snapshots/{ing_j['snapshot_id']}/materialize",
        headers={**headers, "Content-Type": "application/json"},
        json=mat_req,
    )
    assert mat.status_code in {200, 201}, mat.text
    mat_j = mat.json()

    prof_body: dict[str, Any] = {}
    if markers is not None:
        prof_body["potential_missing_markers"] = markers
    prof = client.post(
        f"/api/v1/materializations/{mat_j['materialization_id']}/profiles",
        headers={**headers, "Content-Type": "application/json"},
        json=prof_body,
    )
    assert prof.status_code in {200, 201}, prof.text
    prof_j = prof.json()
    return {
        "dataset_id": ing_j["dataset_id"],
        "snapshot_id": ing_j["snapshot_id"],
        "materialization_id": mat_j["materialization_id"],
        "profile_id": prof_j["profile_id"],
        "profile_identity_fingerprint": prof_j["profile_identity_fingerprint"],
    }


def test_quality_assessment_policy_validation() -> None:
    default = QualityAssessmentPolicy()
    assert default.max_concurrent_assessments == 1
    assert default.max_expectations == 128
    assert default.max_canonical_config_bytes == 262_144
    assert default.max_request_body_bytes == 524_288
    assert default.max_result_json_bytes == 8_388_608
    assert default.default_history_limit == 25
    assert default.max_history_limit == 100
    assert default.default_observation_limit == 50
    assert default.max_observation_limit == 100
    assert default.default_outcome_limit == 25
    assert default.max_outcome_limit == 100
    assert default.max_response_bytes == 1_048_576

    for bad_kwargs in (
        {"max_concurrent_assessments": 2},
        {"max_expectations": 0},
        {"max_expectations": 129},
        {"max_expectations": True},
        {"max_canonical_config_bytes": 524_288, "max_request_body_bytes": 262_144},
        {"default_history_limit": 50, "max_history_limit": 20},
        {"default_observation_limit": 50, "max_observation_limit": 10},
        {"default_outcome_limit": 30, "max_outcome_limit": 25},
        {"max_response_bytes": 100},
    ):
        with pytest.raises(InvalidConfigurationError):
            QualityAssessmentPolicy(**bad_kwargs)


def test_e2e_csv_and_xlsx_assessments_reuse_pagination_and_privacy(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_e2e")
    canary_secret = "SECRET_PII_CELL_CANARY_987654"
    csv_bytes = (
        f"order_id,amount,category,note\n"
        f"001,100.50,books,{canary_secret}\n"
        f"002,250.00,tools,ok\n"
        f"003,NA,books,missing_amt\n"
        f"004,175.25,,blank_cat\n"
    ).encode()

    xlsx_sheet = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        "<sheetData>"
        '<row r="1">'
        '<c r="A1" t="inlineStr"><is><t>item_id</t></is></c>'
        '<c r="B1" t="inlineStr"><is><t>score</t></is></c>'
        '<c r="C1" t="inlineStr"><is><t>note</t></is></c>'
        "</row>"
        '<row r="2">'
        '<c r="A2" t="inlineStr"><is><t>X1</t></is></c>'
        '<c r="B2"><v>42</v></c>'
        f'<c r="C2" t="inlineStr"><is><t>{canary_secret}</t></is></c>'
        "</row>"
        '<row r="3">'
        '<c r="A3" t="inlineStr"><is><t>X2</t></is></c>'
        '<c r="B3"><v>88</v></c>'
        '<c r="C3" t="inlineStr"><is><t>fine</t></is></c>'
        "</row>"
        "</sheetData>"
        "</worksheet>"
    ).encode()
    xlsx_bytes = _make_xlsx_bytes([("SheetA", xlsx_sheet)])

    with TestClient(create_app(cfg)) as client:
        h = _mut_headers(client)
        csv_ctx = _create_profile(
            client,
            headers=h,
            filename="orders.csv",
            raw_bytes=csv_bytes,
            dataset_name="Orders CSV",
            prefix="csv",
        )
        xlsx_ctx = _create_profile(
            client,
            headers=h,
            filename="scores.xlsx",
            raw_bytes=xlsx_bytes,
            source_format="xlsx",
            xlsx_sheet_name="SheetA",
            dataset_name="Scores XLSX",
            prefix="xlsx",
        )

        # 1. Observation-only assessment ({} and explicit empty expectations)
        obs_only = client.post(
            f"/api/v1/profiles/{csv_ctx['profile_id']}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        assert obs_only.status_code == 201, obs_only.text
        obs_j = obs_only.json()
        assert obs_j["reused"] is False
        assert obs_j["evidence_trust_boundary"] == "full_storage_and_artifact_verified"
        assert obs_j["summary"]["overall_outcome"] == "observation_only"
        assert obs_j["outcome_conditions"]["is_observation_only"] is True
        assert obs_j["summary"]["rule_satisfaction_score"] is None
        assert obs_j["summary"]["evaluation_coverage"] is None
        assert obs_j["observation_count"] > 0
        assert obs_j["assessment_id"].startswith("qual_")
        assert "no-store" in obs_only.headers.get("Cache-Control", "")
        assert "Origin" in obs_only.headers.get("Vary", "")
        assert obs_only.headers.get("X-Request-ID", "").startswith("req_")

        # Exact reuse of observation-only with {"expectations": []}
        obs_reuse = client.post(
            f"/api/v1/profiles/{csv_ctx['profile_id']}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={"expectations": []},
        )
        assert obs_reuse.status_code == 200
        assert obs_reuse.json()["reused"] is True
        assert obs_reuse.json()["assessment_id"] == obs_j["assessment_id"]
        assert (
            obs_reuse.json()["assessment_identity_fingerprint"]
            == obs_j["assessment_identity_fingerprint"]
        )

        # 2. Mixed rule assessment: passing, failing critical, and unevaluated
        rules_payload = {
            "expectations": [
                {
                    "rule_id": "rule_b_rows",
                    "metric_id": "dataset.row_count",
                    "scope": "dataset",
                    "operator": "gte",
                    "threshold": 4,
                    "severity": "standard",
                },
                {
                    "rule_id": "rule_a_cat_non_null",
                    "metric_id": "column.non_blank_rate",
                    "scope": "column",
                    "column_name": "category",
                    "operator": "eq",
                    "threshold": "1",
                    "severity": "critical",
                },
                {
                    "rule_id": "rule_c_note_leading_zero",
                    "metric_id": "column.leading_zero_integer_rate",
                    "scope": "column",
                    "column_name": "note",
                    "operator": "eq",
                    "threshold": "0",
                    "severity": "warning",
                },
            ]
        }
        r_mixed = client.post(
            f"/api/v1/profiles/{csv_ctx['profile_id']}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json=rules_payload,
        )
        assert r_mixed.status_code == 201, r_mixed.text
        rm_j = r_mixed.json()
        assert rm_j["reused"] is False
        assert rm_j["assessment_id"] != obs_j["assessment_id"]
        assert rm_j["summary"]["overall_outcome"] == "critical_failed_and_incomplete"
        assert rm_j["summary"]["total_configured_rules"] == 3
        assert rm_j["summary"]["critical_failed_rules"] == 1
        assert rm_j["summary"]["failed_rules"] == 1
        assert rm_j["summary"]["unevaluated_rules"] == 1
        assert rm_j["outcome_conditions"]["has_critical_failure"] is True
        assert rm_j["outcome_conditions"]["has_unevaluated_expectations"] is True

        # Reordered rules -> exact canonical identity reuse (200)
        reordered = {"expectations": list(reversed(rules_payload["expectations"]))}
        r_reuse = client.post(
            f"/api/v1/profiles/{csv_ctx['profile_id']}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json=reordered,
        )
        assert r_reuse.status_code == 200
        assert r_reuse.json()["reused"] is True
        assert r_reuse.json()["assessment_id"] == rm_j["assessment_id"]

        # 3. Passed assessment (third distinct config for pagination tests)
        r_pass = client.post(
            f"/api/v1/profiles/{csv_ctx['profile_id']}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expectations": [
                    {
                        "rule_id": "rule_distinct_rows",
                        "metric_id": "dataset.distinct_row_count",
                        "scope": "dataset",
                        "operator": "eq",
                        "threshold": 4,
                        "severity": "standard",
                    }
                ]
            },
        )
        assert r_pass.status_code == 201
        rp_j = r_pass.json()
        assert rp_j["summary"]["overall_outcome"] == "all_passed"
        assert rp_j["outcome_conditions"]["all_configured_rules_passed"] is True

        # 4. History pagination (3 items across limit=2 + next_cursor)
        hist1 = client.get(
            f"/api/v1/profiles/{csv_ctx['profile_id']}/assessments?limit=2",
            headers=_read_headers(),
        )
        assert hist1.status_code == 200, hist1.text
        h1_j = hist1.json()
        assert len(h1_j["items"]) == 2
        assert h1_j["next_cursor"] is not None
        assert "assessment_json" not in json.dumps(h1_j)

        hist2 = client.get(
            f"/api/v1/profiles/{csv_ctx['profile_id']}/assessments?limit=2&cursor={h1_j['next_cursor']}",
            headers=_read_headers(),
        )
        assert hist2.status_code == 200, hist2.text
        h2_j = hist2.json()
        assert len(h2_j["items"]) == 1
        assert h2_j["next_cursor"] is None
        seen_ids = [i["assessment_id"] for i in h1_j["items"] + h2_j["items"]]
        assert len(set(seen_ids)) == 3

        # 5. Summary endpoint & paginated observations with filters
        sum_resp = client.get(
            f"/api/v1/quality-assessments/{rm_j['assessment_id']}",
            headers=_read_headers(),
        )
        assert sum_resp.status_code == 200
        assert sum_resp.json()["assessment_result_sha256"] == rm_j["assessment_result_sha256"]

        obs_page1 = client.get(
            f"/api/v1/quality-assessments/{rm_j['assessment_id']}/observations?limit=15&offset=0",
            headers=_read_headers(),
        )
        assert obs_page1.status_code == 200
        op1 = obs_page1.json()
        assert op1["returned_count"] == 15
        assert op1["has_more"] is True
        assert op1["next_offset"] == 15

        obs_col = client.get(
            f"/api/v1/quality-assessments/{rm_j['assessment_id']}/observations?scope=column&column_name=category",
            headers=_read_headers(),
        )
        assert obs_col.status_code == 200
        assert all(i["column_name"] == "category" for i in obs_col.json()["items"])
        assert obs_col.json()["total_count"] > 0

        # 6. Paginated outcomes & filtering
        out_all = client.get(
            f"/api/v1/quality-assessments/{rm_j['assessment_id']}/outcomes?limit=2&offset=0",
            headers=_read_headers(),
        )
        assert out_all.status_code == 200
        oa_j = out_all.json()
        assert oa_j["total_count"] == 3
        assert oa_j["returned_count"] == 2
        assert oa_j["next_offset"] == 2

        out_crit = client.get(
            f"/api/v1/quality-assessments/{rm_j['assessment_id']}/outcomes?status=fail&severity=critical",
            headers=_read_headers(),
        )
        assert out_crit.status_code == 200
        oc_j = out_crit.json()
        assert oc_j["total_count"] == 1
        assert oc_j["items"][0]["rule_id"] == "rule_a_cat_non_null"
        assert canary_secret not in out_crit.text

        # 7. XLSX end-to-end assessment & privacy check
        xlsx_ass = client.post(
            f"/api/v1/profiles/{xlsx_ctx['profile_id']}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expectations": [
                    {
                        "rule_id": "xlsx_rows",
                        "metric_id": "dataset.row_count",
                        "scope": "dataset",
                        "operator": "eq",
                        "threshold": 2,
                        "severity": "critical",
                    }
                ]
            },
        )
        assert xlsx_ass.status_code == 201, xlsx_ass.text
        assert xlsx_ass.json()["summary"]["overall_outcome"] == "all_passed"
        assert canary_secret not in xlsx_ass.text

        xlsx_obs = client.get(
            f"/api/v1/quality-assessments/{xlsx_ass.json()['assessment_id']}/observations",
            headers=_read_headers(),
        )
        assert xlsx_obs.status_code == 200
        assert canary_secret not in xlsx_obs.text

    # Confirm raw canary secret does NOT exist anywhere in persisted SQLite quality table
    eng = create_sqlite_engine(get_database_path(cfg))
    try:
        with eng.connect() as conn:
            blobs = conn.execute(
                text("SELECT configuration_json, assessment_json FROM quality_assessment_records")
            ).fetchall()
            assert len(blobs) == 4
            for cfg_json, res_json in blobs:
                assert canary_secret not in cfg_json
                assert canary_secret not in res_json
    finally:
        dispose_engine(eng)


def test_response_budget_prefix_trimming_on_wide_dataset(tmp_path: Path) -> None:
    cfg = _cfg(
        tmp_path,
        "ws_budget",
        quality_policy=QualityAssessmentPolicy(
            max_response_bytes=4_096,
            default_observation_limit=100,
            max_observation_limit=100,
        ),
    )
    cols = [f"c{i}" for i in range(40)]
    csv_bytes = (",".join(cols) + "\n" + ",".join("1" for _ in cols) + "\n").encode("utf-8")

    with TestClient(create_app(cfg)) as client:
        h = _mut_headers(client)
        ctx = _create_profile(
            client,
            headers=h,
            filename="wide40.csv",
            raw_bytes=csv_bytes,
            dataset_name="Wide 40",
            prefix="w40",
        )
        created = client.post(
            f"/api/v1/profiles/{ctx['profile_id']}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        assert created.status_code == 201
        aid = created.json()["assessment_id"]

        page = client.get(
            f"/api/v1/quality-assessments/{aid}/observations?limit=100&offset=0",
            headers=_read_headers(),
        )
        assert page.status_code == 200, page.text
        pj = page.json()
        assert len(page.content) <= 4_096
        assert pj["response_budget_limited"] is True
        assert pj["returned_count"] < pj["total_count"]
        assert pj["has_more"] is True
        assert pj["next_offset"] == pj["returned_count"]


def test_security_validation_tampering_and_legacy_profile_rejection(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, "ws_sec")
    csv_bytes = b"id,val\n1,10\n2,20\n"
    with TestClient(create_app(cfg)) as client:
        h = _mut_headers(client)
        ctx = _create_profile(
            client,
            headers=h,
            filename="sec.csv",
            raw_bytes=csv_bytes,
            dataset_name="Security DS",
            prefix="sec",
        )
        pid = ctx["profile_id"]

        # Auth & origin checks
        assert (
            client.post(
                f"/api/v1/profiles/{pid}/assessments",
                headers={"Origin": "http://evil.local", "X-Lighthouse-Request": "1"},
                json={},
            ).status_code
            == 403
        )
        assert (
            client.post(
                f"/api/v1/profiles/{pid}/assessments",
                headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
                json={},
            ).status_code
            == 403
        )
        assert (
            client.get(
                f"/api/v1/profiles/{pid}/assessments",
                headers={"Origin": "http://evil.local"},
            ).status_code
            == 403
        )

        # Strict JSON: duplicate key, NaN, bad Content-Type, unknown query param, bad cursor/filters
        dup_resp = client.post(
            f"/api/v1/profiles/{pid}/assessments",
            headers={**h, "Content-Type": "application/json"},
            content=b'{"expectations":[],"expectations":[]}',
        )
        assert dup_resp.status_code == 400

        nan_resp = client.post(
            f"/api/v1/profiles/{pid}/assessments",
            headers={**h, "Content-Type": "application/json"},
            content=b'{"expectations":[{"metric_id":"dataset.row_count","scope":"dataset","operator":"gte","threshold":NaN,"severity":"standard"}]}',
        )
        assert nan_resp.status_code == 400

        nonexistent_col = client.post(
            f"/api/v1/profiles/{pid}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={
                "expectations": [
                    {
                        "rule_id": "bad_col",
                        "metric_id": "column.null_count",
                        "scope": "column",
                        "column_name": "does_not_exist",
                        "operator": "eq",
                        "threshold": 0,
                        "severity": "standard",
                    }
                ]
            },
        )
        assert nonexistent_col.status_code == 400

        bad_cursor = client.get(
            f"/api/v1/profiles/{pid}/assessments?cursor=not_a_valid_cursor",
            headers=_read_headers(),
        )
        assert bad_cursor.status_code == 400

        unknown_qp = client.get(
            f"/api/v1/profiles/{pid}/assessments?unknown=1",
            headers=_read_headers(),
        )
        assert unknown_qp.status_code == 400

        # Create valid assessment before testing tampering
        ok_ass = client.post(
            f"/api/v1/profiles/{pid}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        assert ok_ass.status_code == 201
        aid = ok_ass.json()["assessment_id"]

        assert (
            client.get(
                f"/api/v1/quality-assessments/{aid}/observations?scope=bad_scope",
                headers=_read_headers(),
            ).status_code
            == 400
        )
        assert (
            client.get(
                f"/api/v1/quality-assessments/{aid}/outcomes?status=bad_status",
                headers=_read_headers(),
            ).status_code
            == 400
        )

        # Tamper assessment summary counter in SQLite -> ALL read endpoints & reuse fail closed (422)
        eng = create_sqlite_engine(get_database_path(cfg))
        try:
            with eng.begin() as conn:
                orig_outcome = conn.execute(
                    text("SELECT overall_outcome FROM quality_assessment_records WHERE id = :aid"),
                    {"aid": aid},
                ).scalar_one()
                conn.execute(
                    text(
                        "UPDATE quality_assessment_records SET overall_outcome = 'all_passed' "
                        "WHERE id = :aid"
                    ),
                    {"aid": aid},
                )
            assert (
                client.get(
                    f"/api/v1/quality-assessments/{aid}",
                    headers=_read_headers(),
                ).status_code
                == 422
            )
            assert (
                client.get(
                    f"/api/v1/quality-assessments/{aid}/observations",
                    headers=_read_headers(),
                ).status_code
                == 422
            )
            assert (
                client.post(
                    f"/api/v1/profiles/{pid}/assessments",
                    headers={**h, "Content-Type": "application/json"},
                    json={},
                ).status_code
                == 422
            )
            # Restore assessment counter, then tamper canonical Parquet on disk -> Level 2 fails closed!
            with eng.begin() as conn:
                conn.execute(
                    text(
                        "UPDATE quality_assessment_records SET overall_outcome = :out "
                        "WHERE id = :aid"
                    ),
                    {"out": orig_outcome, "aid": aid},
                )
                rel_path = conn.execute(
                    text(
                        "SELECT a.relative_path FROM artifacts a "
                        "JOIN profiling_records p ON p.canonical_artifact_id = a.id "
                        "WHERE p.id = :pid"
                    ),
                    {"pid": pid},
                ).scalar_one()
        finally:
            dispose_engine(eng)

        parquet_abs = cfg.layout.root / rel_path
        orig_parquet = parquet_abs.read_bytes()
        parquet_abs.write_bytes(b"TAMPERED_PARQUET_BYTES" + orig_parquet[22:])

        # Reuse MUST fail closed when Level 2 Parquet verification fails!
        tampered_reuse = client.post(
            f"/api/v1/profiles/{pid}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        assert tampered_reuse.status_code == 422
        assert tampered_reuse.json()["error"]["code"] == "DATA_INTEGRITY"

        # Restore parquet, verify legacy v1 profiling_algorithm_version is rejected cleanly
        parquet_abs.write_bytes(orig_parquet)
        eng2 = create_sqlite_engine(get_database_path(cfg))
        try:
            with eng2.begin() as conn:
                # Insert a separate synthetic v1 profile row copying payload/metadata
                row = conn.execute(
                    text(
                        "SELECT dataset_id, source_snapshot_id, materialization_id, "
                        "canonical_artifact_id, canonical_artifact_sha256, "
                        "canonical_schema_fingerprint, configuration_fingerprint, "
                        "result_schema_version, profile_json, profile_result_sha256, "
                        "profile_byte_size FROM profiling_records WHERE id = :pid"
                    ),
                    {"pid": pid},
                ).one()
                legacy_pid = ProfileId("prof_legacy_v1_test_0001")
                legacy_fp = hashlib.sha256(b"legacy_v1_fp").hexdigest()
                conn.execute(
                    text(
                        "INSERT INTO profiling_records (id, dataset_id, source_snapshot_id, "
                        "materialization_id, canonical_artifact_id, canonical_artifact_sha256, "
                        "canonical_schema_fingerprint, configuration_fingerprint, "
                        "algorithm_version, result_schema_version, profile_identity_fingerprint, "
                        "profile_json, profile_result_sha256, profile_byte_size, created_at_utc) "
                        "VALUES (:id, :ds, :snap, :mat, :art, :asha, :schema_fp, :cfg_fp, "
                        "'polars_full_extended_aggregate_v1', :rsv, :ifp, :pj, :psha, :plen, :ts)"
                    ),
                    {
                        "id": str(legacy_pid),
                        "ds": row[0],
                        "snap": row[1],
                        "mat": row[2],
                        "art": row[3],
                        "asha": row[4],
                        "schema_fp": row[5],
                        "cfg_fp": row[6],
                        "rsv": row[7],
                        "ifp": legacy_fp,
                        "pj": row[8],
                        "psha": row[9],
                        "plen": int(row[10]),
                        "ts": dt.datetime.now(dt.UTC).isoformat(),
                    },
                )
        finally:
            dispose_engine(eng2)

        legacy_resp = client.post(
            f"/api/v1/profiles/{legacy_pid}/assessments",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        assert legacy_resp.status_code == 422
        assert legacy_resp.json()["error"]["code"] == "DATA_INTEGRITY"
