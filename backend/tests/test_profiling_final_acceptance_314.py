# ruff: noqa: E501
"""Part 3.1.4 independent correctness oracle, adversarial, connector E2E, and resource acceptance tests."""

from __future__ import annotations

import copy
import datetime as dt
import hashlib
import io
import json
import random
import re
import zipfile
from collections import Counter
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import func, select

from lighthouse_engine.api import create_app
from lighthouse_engine.application.profiling import _validate_extended_profile_payload
from lighthouse_engine.config import (
    AppConfig,
    ProductionProfilingPolicy,
    StructuralProfilingPolicy,
)
from lighthouse_engine.domain.connectors import CanonicalSchema, SchemaColumn
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    MaterializationId,
    ProfileId,
    SnapshotId,
)
from lighthouse_engine.domain.profiling import (
    EXTENDED_PROFILING_PROFILE_VERSION,
    FIXED_WHITESPACE_CHARACTERS,
    PROFILING_ALGORITHM_VERSION,
    SEMANTIC_PROFILING_ALGORITHM_VERSION,
    SemanticProfilingConfiguration,
)
from lighthouse_engine.errors import ProfilingInvalidResultError
from lighthouse_engine.infrastructure.connectors import run_isolated_profiling_worker
from lighthouse_engine.infrastructure.database import (
    ProfilingRecord,
    ProfilingRecordORM,
    compute_profile_identity_fingerprint,
    insert_profile_record_tx,
    session_scope,
)
from lighthouse_engine.infrastructure.profiling import profile_canonical_extended
from lighthouse_engine.infrastructure.storage.ingestion_store import WorkspaceIngestionLock

# ---------------------------------------------------------------------------
# TASK 2: Independent Python Stdlib Reference Oracle
# ---------------------------------------------------------------------------

_ORACLE_WHITESPACE = frozenset(FIXED_WHITESPACE_CHARACTERS)
_ORACLE_INT_RE = re.compile(r"[+-]?[0-9]+\Z", re.ASCII)
_ORACLE_FIX_RE = re.compile(r"[+-]?(?:[0-9]+\.[0-9]*|\.[0-9]+)\Z", re.ASCII)
_ORACLE_SCI_RE = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)[eE][+-]?[0-9]+\Z", re.ASCII)
_ORACLE_ISO_RE = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})\Z", re.ASCII)
_ORACLE_SLASH_RE = re.compile(r"([0-9]{2})/([0-9]{2})/([0-9]{4})\Z", re.ASCII)


def _oracle_strip(text: str) -> str:
    lo, hi = 0, len(text)
    while lo < hi and text[lo] in _ORACLE_WHITESPACE:
        lo += 1
    while hi > lo and text[hi - 1] in _ORACLE_WHITESPACE:
        hi -= 1
    return text[lo:hi]


def _oracle_ascii_lower(text: str) -> str:
    return "".join(chr(ord(c) + 32) if "A" <= c <= "Z" else c for c in text)


def _oracle_date(y: int, m: int, d: int) -> dt.date | None:
    if not (1 <= y <= 9999):
        return None
    try:
        return dt.date(y, m, d)
    except ValueError:
        return None


def _oracle_ratio(num: int, den: int) -> float | None:
    return None if den == 0 else num / den


def _independent_oracle_expected(
    rows_by_col: dict[str, list[str | None]],
    *,
    markers: tuple[str, ...] = ("NA", "N/A", "NULL", "NONE", "NAN"),
    max_exp: int = 10_000,
) -> dict[str, Any]:
    """Compute complete expected extended-profile numbers without calling production profiling."""
    col_names = list(rows_by_col.keys())
    n_rows = len(next(iter(rows_by_col.values()))) if col_names else 0
    n_cols = len(col_names)
    n_cells = n_rows * n_cols
    markers_low = {_oracle_ascii_lower(m) for m in markers}

    ds_null = ds_empty = ds_ws = ds_non_blank = ds_markers = 0
    struct_cols: list[dict[str, Any]] = []
    sem_cols: list[dict[str, Any]] = []

    for ordinal, cname in enumerate(col_names):
        vals = rows_by_col[cname]
        assert len(vals) == n_rows

        c_null = sum(v is None for v in vals)
        c_empty = sum(v == "" for v in vals if v is not None)
        c_ws = sum(v is not None and v != "" and _oracle_strip(v) == "" for v in vals)
        non_blanks = [v for v in vals if v is not None and v != "" and _oracle_strip(v) != ""]
        c_non_blank = len(non_blanks)
        eligible = [
            v for v in non_blanks if _oracle_ascii_lower(_oracle_strip(v)) not in markers_low
        ]
        c_mark = c_non_blank - len(eligible)

        assert c_null + c_empty + c_ws + c_non_blank == n_rows
        assert c_mark <= c_non_blank

        ds_null += c_null
        ds_empty += c_empty
        ds_ws += c_ws
        ds_non_blank += c_non_blank
        ds_markers += c_mark

        struct_cols.append(
            {
                "ordinal": ordinal,
                "column_name": cname,
                "physical_type": "String",
                "total_rows": n_rows,
                "null_count": c_null,
                "empty_string_count": c_empty,
                "whitespace_only_count": c_ws,
                "non_blank_count": c_non_blank,
                "potential_missing_marker_count": c_mark,
                "non_null_ratio": _oracle_ratio(n_rows - c_null, n_rows),
                "structural_completeness_ratio": _oracle_ratio(c_non_blank, n_rows),
                "potential_missing_marker_ratio": _oracle_ratio(c_mark, n_rows),
            }
        )

        # Semantic metrics strictly on eligible population
        int_c = fix_c = sci_c = lz_c = ulz_c = i64_c = b64_c = exp_c = long_c = 0
        max_iw: int | None = None
        max_fw: int | None = None
        max_cw: int | None = None
        t_c = f_c = 0
        iso_s = iso_v = iso_i = 0
        sl_s = sl_d = sl_m = sl_same = sl_amb = sl_i = 0
        res_c = 0

        for raw in eligible:
            tr = _oracle_strip(raw)
            matched = False
            if _ORACLE_SCI_RE.fullmatch(tr):
                sci_c += 1
                matched = True
                mant, exp_txt = tr.lower().split("e", 1)
                digs = mant.lstrip("+-")
                cw = len(digs.replace(".", ""))
                max_cw = cw if max_cw is None else max(max_cw, cw)
                if abs(int(exp_txt)) > max_exp:
                    exp_c += 1
            elif _ORACLE_FIX_RE.fullmatch(tr):
                fix_c += 1
                matched = True
                ip, fp = tr.lstrip("+-").split(".", 1)
                iw, fw = len(ip), len(fp)
                max_iw = iw if max_iw is None else max(max_iw, iw)
                max_fw = fw if max_fw is None else max(max_fw, fw)
                cw = iw + fw
                max_cw = cw if max_cw is None else max(max_cw, cw)
            elif _ORACLE_INT_RE.fullmatch(tr):
                int_c += 1
                matched = True
                dseq = tr.lstrip("+-")
                iw = len(dseq)
                max_iw = iw if max_iw is None else max(max_iw, iw)
                max_cw = iw if max_cw is None else max(max_cw, iw)
                if iw > 1 and dseq.startswith("0"):
                    lz_c += 1
                    if tr[0] not in "+-":
                        ulz_c += 1
                if iw > 20:
                    long_c += 1
                val = -int(dseq) if tr.startswith("-") else int(dseq)
                if not (-(2**63) <= val <= (2**63) - 1):
                    i64_c += 1
                if abs(val) > (2**53):
                    b64_c += 1

            low = _oracle_ascii_lower(tr)
            if low == "true":
                t_c += 1
                matched = True
            elif low == "false":
                f_c += 1
                matched = True

            im = _ORACLE_ISO_RE.fullmatch(tr)
            if im:
                iso_s += 1
                if _oracle_date(int(im.group(1)), int(im.group(2)), int(im.group(3))) is not None:
                    iso_v += 1
                    matched = True
                else:
                    iso_i += 1

            sm = _ORACLE_SLASH_RE.fullmatch(tr)
            if sm:
                sl_s += 1
                p1, p2, yr = int(sm.group(1)), int(sm.group(2)), int(sm.group(3))
                dmy = _oracle_date(yr, p2, p1)
                mdy = _oracle_date(yr, p1, p2)
                if dmy is not None and mdy is None:
                    sl_d += 1
                    matched = True
                elif dmy is None and mdy is not None:
                    sl_m += 1
                    matched = True
                elif dmy is not None and mdy is not None:
                    if dmy == mdy:
                        sl_same += 1
                    else:
                        sl_amb += 1
                    matched = True
                else:
                    sl_i += 1

            if not matched:
                res_c += 1

        all_counts = Counter(vals)
        all_dist = len(all_counts)
        all_sing = sum(c == 1 for c in all_counts.values())

        sem_counts = Counter(eligible)
        sem_dist = len(sem_counts)
        sem_sing = sum(c == 1 for c in sem_counts.values())
        freq_buckets = [
            (
                name,
                sum(pred(c) for c in sem_counts.values()),
                sum(c for c in sem_counts.values() if pred(c)),
            )
            for name, pred in (
                ("once", lambda c: c == 1),
                ("twice", lambda c: c == 2),
                ("three_to_five", lambda c: 3 <= c <= 5),
                ("six_to_ten", lambda c: 6 <= c <= 10),
                ("eleven_or_more", lambda c: c >= 11),
            )
        ]

        non_nulls = [v for v in vals if v is not None]
        clens = [len(v) for v in non_nulls]
        blens = [len(v.encode("utf-8")) for v in non_nulls]
        len_buckets = [
            (
                name,
                sum(pred(length) for length in clens),
            )
            for name, pred in (
                ("0", lambda x: x == 0),
                ("1", lambda x: x == 1),
                ("2-4", lambda x: 2 <= x <= 4),
                ("5-8", lambda x: 5 <= x <= 8),
                ("9-16", lambda x: 9 <= x <= 16),
                ("17-32", lambda x: 17 <= x <= 32),
                ("33-64", lambda x: 33 <= x <= 64),
                ("65+", lambda x: x >= 65),
            )
        ]

        sem_cols.append(
            {
                "ordinal": ordinal,
                "column_name": cname,
                "semantic_eligible_count": len(eligible),
                "numeric": {
                    "semantic_eligible_count": len(eligible),
                    "integer_candidate_count": int_c,
                    "fixed_point_candidate_count": fix_c,
                    "scientific_candidate_count": sci_c,
                    "supported_numeric_candidate_count": int_c + fix_c + sci_c,
                    "leading_zero_integer_candidate_count": lz_c,
                    "unsigned_leading_zero_candidate_count": ulz_c,
                    "maximum_lexical_integer_digit_width": max_iw,
                    "long_digit_string_count": long_c,
                    "maximum_fractional_digit_count": max_fw,
                    "maximum_coefficient_digit_count": max_cw,
                    "signed_int64_out_of_range_count": i64_c,
                    "integer_above_binary64_exact_integer_range_count": b64_c,
                    "exponent_out_of_analysis_limit_count": exp_c,
                    "leading_zero_count": lz_c,
                    "binary64_risk_count": b64_c,
                },
                "boolean": {
                    "candidate_count": t_c + f_c,
                    "true_token_count": t_c,
                    "false_token_count": f_c,
                    "ratio": _oracle_ratio(t_c + f_c, len(eligible)),
                },
                "dates": {
                    "iso_date_shape_count": iso_s,
                    "valid_iso_date_count": iso_v,
                    "invalid_iso_date_like_count": iso_i,
                    "slash_date_shape_count": sl_s,
                    "day_first_only_count": sl_d,
                    "month_first_only_count": sl_m,
                    "both_formats_same_date_count": sl_same,
                    "ambiguous_date_count": sl_amb,
                    "invalid_slash_date_like_count": sl_i,
                    "total_supported_date_shape_count": iso_s + sl_s,
                    "total_calendar_valid_candidate_count": iso_v + sl_d + sl_m + sl_same + sl_amb,
                    "total_invalid_supported_date_like_count": iso_i + sl_i,
                },
                "residual_unclassified_text_count": res_c,
                "cardinality_all_cells": {
                    "included_value_count": n_rows,
                    "distinct_value_count": all_dist,
                    "singleton_value_count": all_sing,
                    "repeated_group_count": all_dist - all_sing,
                    "values_in_repeated_groups": n_rows - all_sing,
                    "excess_repeated_values": n_rows - all_dist,
                    "distinctness_ratio": _oracle_ratio(all_dist, n_rows),
                    "singleton_ratio": _oracle_ratio(all_sing, n_rows),
                },
                "cardinality_semantic_eligible": {
                    "included_value_count": len(eligible),
                    "distinct_value_count": sem_dist,
                    "singleton_value_count": sem_sing,
                    "repeated_group_count": sem_dist - sem_sing,
                    "values_in_repeated_groups": len(eligible) - sem_sing,
                    "excess_repeated_values": len(eligible) - sem_dist,
                    "distinctness_ratio": _oracle_ratio(sem_dist, len(eligible)),
                    "singleton_ratio": _oracle_ratio(sem_sing, len(eligible)),
                },
                "frequency_distribution": freq_buckets,
                "length_statistics": {
                    "included_non_null_count": len(non_nulls),
                    "minimum_character_length": min(clens) if clens else None,
                    "maximum_character_length": max(clens) if clens else None,
                    "total_character_length": sum(clens),
                    "mean_character_length": (sum(clens) / len(clens)) if clens else None,
                    "minimum_utf8_byte_length": min(blens) if blens else None,
                    "maximum_utf8_byte_length": max(blens) if blens else None,
                    "total_utf8_byte_length": sum(blens),
                    "mean_utf8_byte_length": (sum(blens) / len(blens)) if blens else None,
                    "character_length_buckets": len_buckets,
                },
            }
        )

    row_tuples = [tuple(rows_by_col[c][r] for c in col_names) for r in range(n_rows)]
    row_counter = Counter(row_tuples)
    d_rows = len(row_counter)
    s_rows = sum(c == 1 for c in row_counter.values())

    return {
        "dataset": {
            "total_rows": n_rows,
            "total_columns": n_cols,
            "total_cells": n_cells,
            "total_null_count": ds_null,
            "total_empty_string_count": ds_empty,
            "total_whitespace_only_count": ds_ws,
            "total_non_blank_count": ds_non_blank,
            "total_potential_missing_marker_count": ds_markers,
            "non_null_ratio": _oracle_ratio(n_cells - ds_null, n_cells),
            "structural_completeness_ratio": _oracle_ratio(ds_non_blank, n_cells),
            "potential_missing_marker_ratio": _oracle_ratio(ds_markers, n_cells),
        },
        "structural_columns": struct_cols,
        "semantic_columns": sem_cols,
        "dataset_duplicates": {
            "total_rows": n_rows,
            "distinct_rows": d_rows,
            "singleton_rows": s_rows,
            "duplicate_groups": d_rows - s_rows,
            "rows_in_duplicate_groups": n_rows - s_rows,
            "excess_duplicate_rows": n_rows - d_rows,
            "distinct_row_ratio": _oracle_ratio(d_rows, n_rows),
            "singleton_row_ratio": _oracle_ratio(s_rows, n_rows),
        },
    }


def _assert_matches_oracle(actual: dict[str, Any], oracle: dict[str, Any]) -> None:
    ds_actual = actual["structural_profile"]["dataset"]
    for key, val in oracle["dataset"].items():
        if isinstance(val, float):
            assert ds_actual[key] == pytest.approx(val, rel=1e-12, abs=1e-12)
        else:
            assert ds_actual[key] == val

    for act_sc, exp_sc in zip(
        actual["structural_profile"]["columns"], oracle["structural_columns"], strict=True
    ):
        for key, val in exp_sc.items():
            if isinstance(val, float):
                assert act_sc[key] == pytest.approx(val, rel=1e-12, abs=1e-12)
            else:
                assert act_sc[key] == val

    for act_c, exp_c in zip(actual["columns"], oracle["semantic_columns"], strict=True):
        assert act_c["ordinal"] == exp_c["ordinal"]
        assert act_c["column_name"] == exp_c["column_name"]
        assert act_c["semantic_eligible_count"] == exp_c["semantic_eligible_count"]
        assert act_c["numeric"] == exp_c["numeric"]
        assert act_c["dates"] == exp_c["dates"]
        assert (
            act_c["residual_unclassified_text_count"] == exp_c["residual_unclassified_text_count"]
        )
        assert act_c["boolean"]["candidate_count"] == exp_c["boolean"]["candidate_count"]
        assert act_c["boolean"]["true_token_count"] == exp_c["boolean"]["true_token_count"]
        assert act_c["boolean"]["false_token_count"] == exp_c["boolean"]["false_token_count"]
        if isinstance(exp_c["boolean"]["ratio"], float):
            assert act_c["boolean"]["ratio"] == pytest.approx(
                exp_c["boolean"]["ratio"], rel=1e-12, abs=1e-12
            )
        else:
            assert act_c["boolean"]["ratio"] is None

        for card_key in ("cardinality_all_cells", "cardinality_semantic_eligible"):
            for k, v in exp_c[card_key].items():
                if isinstance(v, float):
                    assert act_c[card_key][k] == pytest.approx(v, rel=1e-12, abs=1e-12)
                else:
                    assert act_c[card_key][k] == v

        assert [
            (b["bucket"], b["distinct_group_count"], b["represented_value_count"])
            for b in act_c["frequency_distribution"]
        ] == exp_c["frequency_distribution"]

        act_len = act_c["length_statistics"]
        exp_len = exp_c["length_statistics"]
        for k, v in exp_len.items():
            if k == "character_length_buckets":
                assert [(b["bucket"], b["represented_value_count"]) for b in act_len[k]] == v
            elif isinstance(v, float):
                assert act_len[k] == pytest.approx(v, rel=1e-12, abs=1e-12)
            else:
                assert act_len[k] == v

    for k, v in oracle["dataset_duplicates"].items():
        if isinstance(v, float):
            assert actual["dataset_duplicates"][k] == pytest.approx(v, rel=1e-12, abs=1e-12)
        else:
            assert actual["dataset_duplicates"][k] == v


def _schema(names: tuple[str, ...]) -> CanonicalSchema:
    return CanonicalSchema(
        columns=tuple(
            SchemaColumn(name=n, position=i, source_column_ref=f"column_{i + 1}")
            for i, n in enumerate(names)
        ),
        source_format="csv",
        connector_version="2.2.0",
        canonical_version="canonical_v1",
        has_header=True,
        header_row_index=1,
        nullability_policy="all_nullable_string",
    )


def _cfg(
    tmp_path: Path,
    name: str = "ws",
    *,
    profiling_policy: StructuralProfilingPolicy | None = None,
    production_profiling_policy: ProductionProfilingPolicy | None = None,
) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        trusted_origins=("http://127.0.0.1:5173",),
        profiling_policy=profiling_policy or StructuralProfilingPolicy(),
        production_profiling_policy=production_profiling_policy or ProductionProfilingPolicy(),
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


def _policy_dict(
    prod: ProductionProfilingPolicy | None = None,
    struct: StructuralProfilingPolicy | None = None,
) -> dict[str, Any]:
    p = prod or ProductionProfilingPolicy()
    s = struct or StructuralProfilingPolicy()
    return {
        "max_concurrent_profiles": p.max_concurrent_profiles,
        "worker_deadline_seconds": p.worker_deadline_seconds,
        "worker_kill_grace_seconds": p.worker_kill_grace_seconds,
        "polars_max_threads": p.polars_max_threads,
        "max_decoded_string_bytes": p.max_decoded_string_bytes,
        "max_profile_json_bytes": p.max_profile_json_bytes,
        "max_worker_request_bytes": p.max_worker_request_bytes,
        "max_worker_response_bytes": p.max_worker_response_bytes,
        "windows_process_memory_limit_bytes": p.windows_process_memory_limit_bytes,
        "max_canonical_parquet_bytes": s.max_parquet_bytes,
        "max_rows": s.max_rows,
        "max_columns": s.max_columns,
        "max_cells": s.max_cells,
    }


# ---------------------------------------------------------------------------
# TASK 2–5: Adversarial structural, semantic, & seeded randomized fuzz vs oracle
# ---------------------------------------------------------------------------


def test_adversarial_structural_all_25_whitespace_controls_unicode_and_lookalike_markers(
    tmp_path: Path,
) -> None:
    """Verify exact 25 Unicode White_Space codepoints vs format/control chars and ASCII-only markers."""
    assert len(FIXED_WHITESPACE_CHARACTERS) == 25
    ws_rows = [ch for ch in FIXED_WHITESPACE_CHARACTERS]
    non_ws_controls = [
        "\u001c",
        "\u001d",
        "\u001e",
        "\u001f",
        "\u180e",
        "\u200b",
        "\ufeff",
        " \u200b ",
    ]
    unicode_specials = ["e\u0301", "\u00e9", "😀", "𐍈", "long_" + ("X" * 16_384)]
    marker_cases = [
        "OK",
        " ok ",
        "O\u212a",
        "ＯＫ",
        "OKAY",
        "NANOMETER",
        "NA",
        "N/A",
        "NULL",
        None,
        "",
    ]
    all_vals = ws_rows + non_ws_controls + unicode_specials + marker_cases
    # Add identical second column to test dataset-wide totals & cross-column duplicates
    data = {"col_a": all_vals, "col_b": list(reversed(all_vals))}
    pq = tmp_path / "adv_struct.parquet"
    pl.DataFrame(data, schema={k: pl.String() for k in data}, strict=True).write_parquet(
        pq, compression="zstd", row_group_size=7
    )
    before = hashlib.sha256(pq.read_bytes()).hexdigest()

    cfg = SemanticProfilingConfiguration(potential_missing_markers=("OK", "NA", "N/A", "NULL"))
    res = profile_canonical_extended(
        pq,
        expected_schema=_schema(("col_a", "col_b")),
        expected_row_count=len(all_vals),
        configuration=cfg,
    )
    oracle = _independent_oracle_expected(data, markers=cfg.potential_missing_markers)
    _assert_matches_oracle(res.to_canonical_dict(), oracle)

    # Specifically confirm: only the 25 Unicode White_Space chars count as whitespace_only;
    # "O\u212a" (Kelvin sign) & fullwidth "ＯＫ" remain non-markers in BOTH structural & semantic!
    st_col = res.structural_profile.columns[0]
    assert st_col.whitespace_only_count == 25
    assert st_col.potential_missing_marker_count == 5  # OK, ' ok ', NA, N/A, NULL
    assert res.columns[0].semantic_eligible_count == st_col.non_blank_count - 5
    assert hashlib.sha256(pq.read_bytes()).hexdigest() == before


def test_adversarial_semantic_edge_values_equality_and_all_null_column(tmp_path: Path) -> None:
    """Verify numeric boundaries, dates vs unsupported formats, booleans, equality, and 0-eligible ratios."""
    vals = [
        "0",
        "-0",
        "+0",
        "0000",
        "00123",
        "-00123",
        str(-(2**63)),
        str((2**63) - 1),
        str(-(2**63) - 1),
        str(2**63),
        str(2**53),
        str((2**53) + 1),
        "123456789012345678901",
        "１２３",
        "0.00",
        "1.0",
        "1.00",
        ".5",
        "5.",
        "123.45678901234567890123456789",
        "1,000.50",
        "$25.00",
        "1e-5",
        "+1.2E+03",
        "1e0005",
        "1e9999999999",
        "1e",
        "1e+",
        "TRUE",
        "false",
        "1",
        "0",
        "YES",
        "2024-02-29",
        "2025-02-29",
        "1900-02-29",
        "2000-02-29",
        "23/04/2026",
        "04/23/2026",
        "05/05/2026",
        "04/05/2026",
        "32/01/2026",
        "03/04/26",
        "2026-01-01T12:00:00Z",
        "001",
        "1",
        "A",
        "a",
        " A ",
        None,
        "",
        "e\u0301",
        "\u00e9",
    ]
    all_null_col: list[str | None] = [None] * len(vals)
    data = {"mixed": vals, "all_null": all_null_col}
    pq = tmp_path / "adv_sem.parquet"
    pl.DataFrame(
        data, schema={"mixed": pl.String(), "all_null": pl.String()}, strict=True
    ).write_parquet(pq, compression="zstd", row_group_size=11)
    res = profile_canonical_extended(
        pq, expected_schema=_schema(("mixed", "all_null")), expected_row_count=len(vals)
    )
    actual = res.to_canonical_dict()
    _assert_matches_oracle(actual, _independent_oracle_expected(data))

    # Specific semantic protections verified:
    null_sem = actual["columns"][1]
    assert null_sem["boolean"]["ratio"] is None
    assert null_sem["cardinality_semantic_eligible"]["distinctness_ratio"] is None
    assert null_sem["length_statistics"]["minimum_character_length"] is None
    assert null_sem["length_statistics"]["mean_character_length"] is None

    # Unsupported "03/04/26" and "2026-01-01T12:00:00Z" must NOT inflate invalid_supported_date_like!
    dates = actual["columns"][0]["dates"]
    assert (
        dates["total_invalid_supported_date_like_count"] == 3
    )  # 2025-02-29, 1900-02-29, 32/01/2026


@pytest.mark.parametrize("seed", [314_2026, 2026_0314])
def test_deterministic_randomized_fuzz_matches_independent_oracle(
    tmp_path: Path, seed: int
) -> None:
    """Generate deterministic multi-column fuzz datasets and assert exact agreement with independent oracle."""
    rng = random.Random(seed)
    ws_pool = list(FIXED_WHITESPACE_CHARACTERS)
    corpus: list[str | None] = [
        None,
        "",
        " ",
        "\t",
        "\u00a0",
        "\u2003",
        "\u200b",
        "\ufeff",
        "\u001c",
        "NA",
        " n/a ",
        "NULL",
        "0",
        "-0",
        "007",
        "-007",
        "42",
        "9007199254740993",
        "9223372036854775808",
        "1.50",
        "1.5",
        ".5",
        "5.",
        "1e3",
        "1e20000",
        "TRUE",
        "False",
        "2024-02-29",
        "2025-02-29",
        "19/04/2026",
        "04/19/2026",
        "04/05/2026",
        "05/05/2026",
        "31/31/2026",
        "abc",
        "é",
        "e\u0301",
        "😀",
        "1,000",
        "row_dup",
    ]
    n_rows = 320
    c1 = [rng.choice(corpus) for _ in range(n_rows)]
    c2 = [
        rng.choice([None, "", rng.choice(ws_pool), "OK", "O\u212a", "2026-01-01", "10.00"])
        for _ in range(n_rows)
    ]
    c3 = [
        c1[i] if i % 5 == 0 else rng.choice(["x", "x", "y", "001", "1", None])
        for i in range(n_rows)
    ]
    data = {"c1": c1, "c2": c2, "c3": c3}
    pq = tmp_path / f"fuzz_{seed}.parquet"
    pl.DataFrame(data, schema={k: pl.String() for k in data}, strict=True).write_parquet(
        pq, compression="zstd", row_group_size=47
    )
    cfg = SemanticProfilingConfiguration(
        potential_missing_markers=("NA", "N/A", "NULL", "OK"),
        max_scientific_exponent_analysis=5_000,
    )
    res = profile_canonical_extended(
        pq,
        expected_schema=_schema(("c1", "c2", "c3")),
        expected_row_count=n_rows,
        configuration=cfg,
    )
    oracle = _independent_oracle_expected(
        data, markers=cfg.potential_missing_markers, max_exp=cfg.max_scientific_exponent_analysis
    )
    _assert_matches_oracle(res.to_canonical_dict(), oracle)


# ---------------------------------------------------------------------------
# TASK 6: Closed-schema rejection, privacy sentinels & historical DB compatibility
# ---------------------------------------------------------------------------


def test_closed_schema_rejects_arbitrary_extra_fields_and_preserves_legacy_db_rows(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_closed")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        h = _mut_headers(client)
        ing = client.post(
            "/api/v1/datasets/ingest",
            content=b"name,email,phone,amount,notes\n"
            b"Alice Example,alice@example.com,+1-555-0199,100.50,PRIVATE_LONG_NOTE_XYZ\n"
            b"Bob Example,bob@example.com,+1-555-0188,100.50,PRIVATE_LONG_NOTE_XYZ\n",
            headers={
                **h,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": "pii_sentinel.csv",
                "Idempotency-Key": "idem-pii-closed",
            },
        )
        assert ing.status_code == 201
        ing_j = ing.json()
        mat = client.post(
            f"/api/v1/source-snapshots/{ing_j['snapshot_id']}/materialize",
            headers={**h, "Content-Type": "application/json"},
            json={"source_format": "csv"},
        )
        assert mat.status_code == 201
        mat_j = mat.json()

        prof = client.post(
            f"/api/v1/materializations/{mat_j['materialization_id']}/profiles",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        assert prof.status_code == 201
        prof_id = prof.json()["profile_id"]

        detail = client.get(f"/api/v1/profiles/{prof_id}")
        assert detail.status_code == 200
        det_json = detail.json()
        raw_text = detail.text
        for secret in (
            "Alice Example",
            "alice@example.com",
            "+1-555-0199",
            "100.50",
            "PRIVATE_LONG_NOTE_XYZ",
        ):
            assert secret not in raw_text

        # Inject unexpected/arbitrary extra keys at EVERY nesting level -> all MUST raise
        valid_profile = det_json["profile"]
        fp = SemanticProfilingConfiguration().fingerprint()
        cols = ("name", "email", "phone", "amount", "notes")

        def _with_extra(path_fn: Any) -> dict[str, Any]:
            clone = copy.deepcopy(valid_profile)
            path_fn(clone)
            return clone

        nested_extras = [
            _with_extra(lambda p: p.__setitem__("extra_top", "leak")),
            _with_extra(lambda p: p["coverage"].__setitem__("extra_cov", 1)),
            _with_extra(lambda p: p["structural_profile"].__setitem__("extra_sp", 1)),
            _with_extra(lambda p: p["structural_profile"]["coverage"].__setitem__("extra_spc", 1)),
            _with_extra(lambda p: p["structural_profile"]["dataset"].__setitem__("extra_ds", 1)),
            _with_extra(lambda p: p["structural_profile"]["columns"][0].__setitem__("extra_sc", 1)),
            _with_extra(lambda p: p["columns"][0].__setitem__("extra_sem", 1)),
            _with_extra(lambda p: p["columns"][0]["numeric"].__setitem__("extra_num", 1)),
            _with_extra(lambda p: p["columns"][0]["boolean"].__setitem__("extra_bool", 1)),
            _with_extra(lambda p: p["columns"][0]["dates"].__setitem__("extra_dt", 1)),
            _with_extra(
                lambda p: p["columns"][0]["cardinality_all_cells"].__setitem__("extra_c1", 1)
            ),
            _with_extra(
                lambda p: p["columns"][0]["cardinality_semantic_eligible"].__setitem__(
                    "extra_c2", 1
                )
            ),
            _with_extra(
                lambda p: p["columns"][0]["frequency_distribution"][0].__setitem__("extra_fb", 1)
            ),
            _with_extra(lambda p: p["columns"][0]["length_statistics"].__setitem__("extra_ls", 1)),
            _with_extra(
                lambda p: p["columns"][0]["length_statistics"]["character_length_buckets"][
                    0
                ].__setitem__("extra_lb", 1)
            ),
            _with_extra(lambda p: p["dataset_duplicates"].__setitem__("extra_dup", 1)),
            _with_extra(lambda p: p.__setitem__("populations", ["semantic_eligible"])),
            _with_extra(
                lambda p: p["columns"][0]["frequency_distribution"][0].__setitem__(
                    "bucket", "wrong"
                )
            ),
            _with_extra(
                lambda p: p["structural_profile"]["columns"][0].__setitem__("null_count", True)
            ),
        ]
        for bad in nested_extras:
            with pytest.raises(ProfilingInvalidResultError):
                _validate_extended_profile_payload(
                    bad, expected_rows=2, expected_columns=cols, configuration_fingerprint=fp
                )

        mat_detail = client.get(f"/api/v1/materializations/{mat_j['materialization_id']}").json()
        # Persisted incompatible historical row fails safely on GET without auto-deleting!
        incompat_payload = _with_extra(lambda p: p.__setitem__("legacy_extra_field", 123))
        raw_bytes = json.dumps(incompat_payload, sort_keys=True, separators=(",", ":")).encode(
            "utf-8"
        )
        legacy_rec = ProfilingRecord(
            id=ProfileId("prof_legacy_incompat_01"),
            dataset_id=DatasetId(ing_j["dataset_id"]),
            source_snapshot_id=SnapshotId(ing_j["snapshot_id"]),
            materialization_id=MaterializationId(mat_j["materialization_id"]),
            canonical_artifact_id=ArtifactId(mat_j["derived_artifact_id"]),
            canonical_artifact_sha256=str(mat_detail["derived_sha256_hex"]),
            canonical_schema_fingerprint=str(mat_detail["schema_fingerprint"]),
            configuration_fingerprint=compute_profile_identity_fingerprint(
                dataset_id="x",
                source_snapshot_id="x",
                materialization_id="x",
                canonical_artifact_id="x",
                canonical_artifact_sha256="x",
                canonical_schema_fingerprint="x",
                configuration_fingerprint="x",
                algorithm_version="x",
                result_schema_version="x",
            ),
            algorithm_version="polars_full_extended_aggregate_v1",
            result_schema_version=EXTENDED_PROFILING_PROFILE_VERSION,
            profile_identity_fingerprint="e" * 64,
            profile_json=raw_bytes.decode("utf-8"),
            profile_result_sha256=hashlib.sha256(raw_bytes).hexdigest(),
            profile_byte_size=len(raw_bytes),
            created_at_utc=dt.datetime.now(dt.UTC),
        )
        insert_profile_record_tx(app.state.session_factory, record=legacy_rec)
        incompat_get = client.get("/api/v1/profiles/prof_legacy_incompat_01")
        assert incompat_get.status_code == 422
        assert incompat_get.json()["error"]["code"] == "PROFILE_INTEGRITY_FAILED"
        with session_scope(app.state.session_factory) as s:
            assert s.get(ProfilingRecordORM, "prof_legacy_incompat_01") is not None


# ---------------------------------------------------------------------------
# TASK 7 & 8: End-to-end CSV & XLSX connector -> canonical Parquet -> Profiling
# ---------------------------------------------------------------------------


def _build_xlsx_with_two_sheets() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "[Content_Types].xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            '<Default Extension="xml" ContentType="application/xml"/>'
            '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
            '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            '<Override PartName="/xl/worksheets/sheet2.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
            "</Types>",
        )
        zf.writestr(
            "_rels/.rels",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
            "</Relationships>",
        )
        zf.writestr(
            "xl/workbook.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheet/2006/main" '
            'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
            '<sheets><sheet name="Summary" sheetId="1" r:id="rId1"/><sheet name="Data" sheetId="2" r:id="rId2"/></sheets></workbook>',
        )
        zf.writestr(
            "xl/_rels/workbook.xml.rels",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>'
            '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet2.xml"/>'
            '<Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>'
            "</Relationships>",
        )
        zf.writestr(
            "xl/styles.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheet/2006/main">'
            '<numFmts count="1"><numFmt numFmtId="164" formatCode="yyyy-mm-dd"/></numFmts>'
            '<fonts count="1"><font><sz val="11"/><name val="Calibri"/></font></fonts>'
            '<fills count="1"><fill><patternFill patternType="none"/></fill></fills>'
            '<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>'
            '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
            '<cellXfs count="2"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/><xf numFmtId="164" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/></cellXfs>'
            "</styleSheet>",
        )
        zf.writestr(
            "xl/worksheets/sheet1.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheet/2006/main">'
            '<sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>k</t></is></c></row>'
            '<row r="2"><c r="A2" t="inlineStr"><is><t>ok</t></is></c></row></sheetData></worksheet>',
        )
        zf.writestr(
            "xl/worksheets/sheet2.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheet/2006/main">'
            "<sheetData>"
            '<row r="1"><c r="A1" t="inlineStr"><is><t>code</t></is></c><c r="B1" t="inlineStr"><is><t>amt</t></is></c><c r="C1" t="inlineStr"><is><t>dt_serial</t></is></c></row>'
            '<row r="2"><c r="A2" t="inlineStr"><is><t>001</t></is></c><c r="B2"><v>10.5</v></c><c r="C2" s="1"><v>45300</v></c></row>'
            '<row r="3"><c r="A3" t="inlineStr"><is><t>001</t></is></c><c r="B3"><v>10.5</v></c><c r="C3" s="1"><v>45300</v></c></row>'
            '<row r="4"><c r="A4" t="inlineStr"><is><t>café 😀</t></is></c><c r="B4"><f>1+1</f><v>2</v></c></row>'
            "</sheetData></worksheet>",
        )
    return buf.getvalue()


def test_e2e_csv_and_xlsx_connector_to_profiling_checksums_and_identity_isolation(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_e2e_conn")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        h = _mut_headers(client)

        csv_payload = (
            b"id,amt,dt_str,note\r\n"
            b'001,10.00,04/05/2026,"Line1\nLine2"\r\n'
            b'001,10.00,04/05/2026,"Line1\nLine2"\r\n'
            b", ,N/A,caf\xc3\xa9\r\n"
        )
        # Ingest CSV into Dataset A AND identical bytes into independent Dataset A2
        ing_a = client.post(
            "/api/v1/datasets/ingest",
            content=csv_payload,
            headers={
                **h,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": "e2e.csv",
                "Idempotency-Key": "idem-e2e-csv-a",
            },
        ).json()
        ing_a2 = client.post(
            "/api/v1/datasets/ingest",
            content=csv_payload,
            headers={
                **h,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": "e2e_copy.csv",
                "Idempotency-Key": "idem-e2e-csv-a2",
            },
        ).json()
        mat_a = client.post(
            f"/api/v1/source-snapshots/{ing_a['snapshot_id']}/materialize",
            headers={**h, "Content-Type": "application/json"},
            json={"source_format": "csv"},
        ).json()
        mat_a2 = client.post(
            f"/api/v1/source-snapshots/{ing_a2['snapshot_id']}/materialize",
            headers={**h, "Content-Type": "application/json"},
            json={"source_format": "csv"},
        ).json()

        # Verify NO automatic profiling after ingestion/materialization!
        with session_scope(app.state.session_factory) as s:
            assert int(s.scalar(select(func.count(ProfilingRecordORM.id))) or 0) == 0

        src_a_path = cfg.layout.snapshots_dir / ing_a["dataset_id"] / f"{ing_a['artifact_id']}.csv"
        can_a_path = (
            cfg.layout.outputs_dir
            / ing_a["dataset_id"]
            / "canonical"
            / f"{mat_a['derived_artifact_id']}.parquet"
        )
        src_sha_before = hashlib.sha256(src_a_path.read_bytes()).hexdigest()
        can_sha_before = hashlib.sha256(can_a_path.read_bytes()).hexdigest()

        p_a = client.post(
            f"/api/v1/materializations/{mat_a['materialization_id']}/profiles",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        p_a2 = client.post(
            f"/api/v1/materializations/{mat_a2['materialization_id']}/profiles",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        assert p_a.status_code == 201 and p_a2.status_code == 201
        assert p_a.json()["profile_id"] != p_a2.json()["profile_id"]
        assert (
            p_a.json()["profile_identity_fingerprint"]
            != p_a2.json()["profile_identity_fingerprint"]
        )

        # Read canonical DataFrame from Parquet only to feed independent oracle for CSV verification
        can_df = pl.read_parquet(can_a_path)
        oracle_csv = _independent_oracle_expected({c: can_df[c].to_list() for c in can_df.columns})
        det_a = client.get(f"/api/v1/profiles/{p_a.json()['profile_id']}").json()
        _assert_matches_oracle(det_a["profile"], oracle_csv)

        # Unchanged checksums after profiling
        assert hashlib.sha256(src_a_path.read_bytes()).hexdigest() == src_sha_before
        assert hashlib.sha256(can_a_path.read_bytes()).hexdigest() == can_sha_before

        # XLSX multi-sheet selection -> profile matches canonical strings (does not coerce 45300 to date!)
        xlsx_bytes = _build_xlsx_with_two_sheets()
        ing_x = client.post(
            "/api/v1/datasets/ingest",
            content=xlsx_bytes,
            headers={
                **h,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": "multi.xlsx",
                "Idempotency-Key": "idem-e2e-xlsx",
            },
        ).json()
        mat_x_resp = client.post(
            f"/api/v1/source-snapshots/{ing_x['snapshot_id']}/materialize",
            headers={**h, "Content-Type": "application/json"},
            json={
                "source_format": "xlsx",
                "xlsx_sheet_name": "Data",
                "xlsx_formula_policy": "cached_value",
            },
        )
        assert mat_x_resp.status_code == 201, mat_x_resp.text
        mat_x = mat_x_resp.json()
        p_x = client.post(
            f"/api/v1/materializations/{mat_x['materialization_id']}/profiles",
            headers={**h, "Content-Type": "application/json"},
            json={},
        )
        assert p_x.status_code == 201
        can_x_path = (
            cfg.layout.outputs_dir
            / ing_x["dataset_id"]
            / "canonical"
            / f"{mat_x['derived_artifact_id']}.parquet"
        )
        can_x_sha = hashlib.sha256(can_x_path.read_bytes()).hexdigest()
        x_df = pl.read_parquet(can_x_path)
        det_x = client.get(f"/api/v1/profiles/{p_x.json()['profile_id']}").json()
        _assert_matches_oracle(
            det_x["profile"],
            _independent_oracle_expected({c: x_df[c].to_list() for c in x_df.columns}),
        )
        # Serial 45300 stays numeric integer candidate, NOT calendar date!
        dt_col_dates = det_x["profile"]["columns"][2]["dates"]
        assert dt_col_dates["total_supported_date_shape_count"] == 0
        assert det_x["profile"]["columns"][2]["numeric"]["integer_candidate_count"] == 2
        assert hashlib.sha256(can_x_path.read_bytes()).hexdigest() == can_x_sha


# ---------------------------------------------------------------------------
# TASK 11 & 12: Controlled Resource Failure Matrix & Max-Width Escape-Heavy 256-Col
# ---------------------------------------------------------------------------


def test_controlled_resource_limit_failures_matrix_leave_clean_state(tmp_path: Path) -> None:
    """Verify every configured profiling resource limit fails explicitly without partial DB rows."""
    cfg = _cfg(tmp_path, "ws_rlim")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        h = _mut_headers(client)
        csv_rlim = (
            "a,b,c\n" + "".join(f"row_{i:04d},beta_{i * 7},gamma_{i * 13}\n" for i in range(200))
        ).encode("utf-8")
        ing = client.post(
            "/api/v1/datasets/ingest",
            content=csv_rlim,
            headers={
                **h,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": "rlim.csv",
                "Idempotency-Key": "idem-rlim",
            },
        ).json()
        mat = client.post(
            f"/api/v1/source-snapshots/{ing['snapshot_id']}/materialize",
            headers={**h, "Content-Type": "application/json"},
            json={"source_format": "csv"},
        ).json()
        mat_id = str(mat["materialization_id"])

        limit_overrides: list[
            tuple[ProductionProfilingPolicy | None, StructuralProfilingPolicy | None, int]
        ] = [
            (
                None,
                StructuralProfilingPolicy(max_parquet_bytes=1024),
                413,
            ),  # compressed parquet limit
            (None, StructuralProfilingPolicy(max_rows=10), 413),  # max rows
            (None, StructuralProfilingPolicy(max_columns=2), 413),  # max columns
            (None, StructuralProfilingPolicy(max_cells=50), 413),  # max cells
            (
                ProductionProfilingPolicy(max_decoded_string_bytes=100),
                None,
                413,
            ),  # decoded workload
            (ProductionProfilingPolicy(max_worker_request_bytes=1024), None, 413),  # worker request
            (
                ProductionProfilingPolicy(max_worker_response_bytes=1024),
                None,
                503,
            ),  # worker response
            (ProductionProfilingPolicy(max_profile_json_bytes=1024), None, 413),  # persisted JSON
        ]
        orig_prod = app.state.config.production_profiling_policy
        orig_struct = app.state.config.profiling_policy
        for p_ovr, s_ovr, expected_code in limit_overrides:
            app.state.config = _cfg(
                tmp_path,
                "ws_rlim",
                profiling_policy=s_ovr or orig_struct,
                production_profiling_policy=p_ovr or orig_prod,
            )
            resp = client.post(
                f"/api/v1/materializations/{mat_id}/profiles",
                headers={**h, "Content-Type": "application/json"},
                json={},
            )
            assert resp.status_code == expected_code, resp.text
            assert resp.headers["cache-control"] == "no-store, no-cache, must-revalidate, private"

        with session_scope(app.state.session_factory) as s:
            assert int(s.scalar(select(func.count(ProfilingRecordORM.id))) or 0) == 0
        assert not list(cfg.layout.staging_dir.glob("prof_*"))


def test_max_width_256_escape_heavy_unicode_transport_envelope(tmp_path: Path) -> None:
    staging = tmp_path / "staging" / "prof_256_esc"
    staging.mkdir(parents=True)
    names = tuple(f'c_αβ😀_"[{i}]\\{i:03d}' for i in range(256))
    pq = staging / "verified.parquet"
    pl.DataFrame(
        {n: ["x"] for n in names}, schema={n: pl.String() for n in names}, strict=True
    ).write_parquet(pq, compression="zstd")
    schema = _schema(names).to_canonical_dict()
    pol = _policy_dict()
    out = run_isolated_profiling_worker(
        parquet_path=pq,
        staging_dir=staging,
        expected_schema=schema,
        expected_row_count=1,
        semantic_configuration=SemanticProfilingConfiguration().to_canonical_dict(),
        profiling_policy=pol,
    )
    encoded_utf8 = json.dumps(
        out.profile, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    ).encode("utf-8")
    assert len(encoded_utf8) <= 1_048_576
    assert out.profile["structural_profile"]["dataset"]["total_columns"] == 256


# ---------------------------------------------------------------------------
# TASK 14: Local Security Headers, Bad Inputs, & Health Availability Under Lock
# ---------------------------------------------------------------------------


def test_profiling_security_headers_bad_requests_and_health_responsive_under_lock(
    tmp_path: Path,
) -> None:
    cfg = _cfg(tmp_path, "ws_sec_314")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        h = _mut_headers(client)
        ing = client.post(
            "/api/v1/datasets/ingest",
            content=b"k\n1\n",
            headers={
                **h,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": "sec.csv",
                "Idempotency-Key": "idem-sec-314",
            },
        ).json()
        mat = client.post(
            f"/api/v1/source-snapshots/{ing['snapshot_id']}/materialize",
            headers={**h, "Content-Type": "application/json"},
            json={"source_format": "csv"},
        ).json()
        mat_id = str(mat["materialization_id"])

        # Missing mutation token -> 403
        assert (
            client.post(
                f"/api/v1/materializations/{mat_id}/profiles",
                headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
                json={},
            ).status_code
            == 403
        )
        # Untrusted origin -> 403
        assert (
            client.post(
                f"/api/v1/materializations/{mat_id}/profiles",
                headers={**h, "Origin": "https://evil.example"},
                json={},
            ).status_code
            == 403
        )
        # Extra JSON request field rejected -> 422 VALIDATION_ERROR without leaking field name
        bad_req = client.post(
            f"/api/v1/materializations/{mat_id}/profiles",
            headers={**h, "Content-Type": "application/json"},
            json={"unexpected_secret_param": 1},
        )
        assert bad_req.status_code == 422
        assert "unexpected_secret_param" not in bad_req.text

        # Unknown query parameter -> 400
        assert (
            client.get(f"/api/v1/materializations/{mat_id}/profiles?unknown=1").status_code == 400
        )

        # Health and dataset registry remain responsive while workspace lock is held
        with WorkspaceIngestionLock(
            cfg.layout, operation_id="op_held_read_test", conflict_on_same_key=False
        ):
            assert client.get("/api/v1/health").status_code == 200
            assert client.get("/api/v1/datasets").status_code == 200
            busy = client.post(
                f"/api/v1/materializations/{mat_id}/profiles",
                headers={**h, "Content-Type": "application/json"},
                json={},
            )
            assert busy.status_code == 409
            assert busy.json()["error"]["code"] == "PROFILING_BUSY"
            assert "no-store" in busy.headers["cache-control"]


def test_legacy_v1_profile_preserved_and_not_reused_after_v2_algorithm_bump(
    tmp_path: Path,
) -> None:
    assert PROFILING_ALGORITHM_VERSION == "polars_full_aggregate_v2"
    assert SEMANTIC_PROFILING_ALGORITHM_VERSION == "polars_full_extended_aggregate_v2"

    cfg = _cfg(tmp_path, "ws_v1_v2_reuse")
    cfg.initialize_workspace()
    app = create_app(cfg, configure_app_logging=False)
    with TestClient(app) as client:
        h = _mut_headers(client)
        # "OK" matches ASCII marker "OK"; "O\u212a" (Kelvin sign) matched in pre-3.1.4 v1
        # structural profiling but must NOT match under corrected v2 ASCII semantics.
        csv_bytes = "status\nOK\nO\u212a\nvalid\n".encode("utf-8")
        ing = client.post(
            "/api/v1/datasets/ingest",
            content=csv_bytes,
            headers={
                **h,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": "markers_v2.csv",
                "Idempotency-Key": "idem-v1-v2-check",
            },
        ).json()
        mat = client.post(
            f"/api/v1/source-snapshots/{ing['snapshot_id']}/materialize",
            headers={**h, "Content-Type": "application/json"},
            json={"source_format": "csv"},
        ).json()
        mat_id = str(mat["materialization_id"])
        mat_detail = client.get(f"/api/v1/materializations/{mat_id}").json()

        sem_cfg = SemanticProfilingConfiguration(potential_missing_markers=("OK",))
        legacy_identity = compute_profile_identity_fingerprint(
            dataset_id=str(ing["dataset_id"]),
            source_snapshot_id=str(ing["snapshot_id"]),
            materialization_id=mat_id,
            canonical_artifact_id=str(mat["derived_artifact_id"]),
            canonical_artifact_sha256=str(mat_detail["derived_sha256_hex"]),
            canonical_schema_fingerprint=str(mat_detail["schema_fingerprint"]),
            configuration_fingerprint=sem_cfg.fingerprint(),
            algorithm_version="polars_full_extended_aggregate_v1",
            result_schema_version=EXTENDED_PROFILING_PROFILE_VERSION,
        )
        legacy_payload = {
            "profile_schema_version": EXTENDED_PROFILING_PROFILE_VERSION,
            "algorithm_version": "polars_full_extended_aggregate_v1",
            "semantic_configuration_fingerprint": sem_cfg.fingerprint(),
            "structural_profile": {
                "algorithm_version": "polars_full_aggregate_v1",
                "columns": [{"column_name": "status", "potential_missing_marker_count": 2}],
            },
        }
        legacy_bytes = json.dumps(legacy_payload, sort_keys=True, separators=(",", ":")).encode(
            "utf-8"
        )
        legacy_sha = hashlib.sha256(legacy_bytes).hexdigest()
        insert_profile_record_tx(
            app.state.session_factory,
            record=ProfilingRecord(
                id=ProfileId("prof_legacy_algo_v1_01"),
                dataset_id=DatasetId(ing["dataset_id"]),
                source_snapshot_id=SnapshotId(ing["snapshot_id"]),
                materialization_id=MaterializationId(mat_id),
                canonical_artifact_id=ArtifactId(mat["derived_artifact_id"]),
                canonical_artifact_sha256=str(mat_detail["derived_sha256_hex"]),
                canonical_schema_fingerprint=str(mat_detail["schema_fingerprint"]),
                configuration_fingerprint=sem_cfg.fingerprint(),
                algorithm_version="polars_full_extended_aggregate_v1",
                result_schema_version=EXTENDED_PROFILING_PROFILE_VERSION,
                profile_identity_fingerprint=legacy_identity,
                profile_json=legacy_bytes.decode("utf-8"),
                profile_result_sha256=legacy_sha,
                profile_byte_size=len(legacy_bytes),
                created_at_utc=dt.datetime.now(dt.UTC) - dt.timedelta(seconds=5),
            ),
        )

        # Manual execution must NOT reuse historical v1 profile despite identical dataset/config.
        post_v2 = client.post(
            f"/api/v1/materializations/{mat_id}/profiles",
            headers={**h, "Content-Type": "application/json"},
            json={"potential_missing_markers": ["OK"]},
        )
        assert post_v2.status_code == 201, post_v2.text
        v2_body = post_v2.json()
        assert v2_body["reused"] is False
        assert v2_body["profile_id"] != "prof_legacy_algo_v1_01"
        assert v2_body["algorithm_version"] == "polars_full_extended_aggregate_v2"
        det_v2 = client.get(f"/api/v1/profiles/{v2_body['profile_id']}").json()
        assert (
            det_v2["profile"]["structural_profile"]["algorithm_version"]
            == "polars_full_aggregate_v2"
        )
        assert (
            det_v2["profile"]["structural_profile"]["columns"][0]["potential_missing_marker_count"]
            == 1
        )

        # Second identical POST reuses only the newly computed v2 profile.
        reuse_v2 = client.post(
            f"/api/v1/materializations/{mat_id}/profiles",
            headers={**h, "Content-Type": "application/json"},
            json={"potential_missing_markers": ["OK"]},
        )
        assert reuse_v2.status_code == 200
        assert reuse_v2.json()["reused"] is True
        assert reuse_v2.json()["profile_id"] == v2_body["profile_id"]

        # Historical v1 record remains preserved in DB & history while failing strict v2 detail read.
        hist = client.get(f"/api/v1/materializations/{mat_id}/profiles")
        assert hist.status_code == 200
        hist_ids = [item["profile_id"] for item in hist.json()["items"]]
        assert v2_body["profile_id"] in hist_ids
        assert "prof_legacy_algo_v1_01" in hist_ids

        get_legacy = client.get("/api/v1/profiles/prof_legacy_algo_v1_01")
        assert get_legacy.status_code == 422
        assert get_legacy.json()["error"]["code"] == "PROFILE_INTEGRITY_FAILED"

        with session_scope(app.state.session_factory) as s:
            preserved = s.get(ProfilingRecordORM, "prof_legacy_algo_v1_01")
            assert preserved is not None
            assert preserved.algorithm_version == "polars_full_extended_aggregate_v1"
            assert preserved.profile_result_sha256 == legacy_sha
            assert preserved.profile_json == legacy_bytes.decode("utf-8")
