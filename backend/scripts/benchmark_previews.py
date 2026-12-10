"""Portable Part 2.3.2/2.3.3 synthetic canonical preview resource benchmark script."""

from __future__ import annotations

import hashlib
import io
import json
import tempfile
from pathlib import Path

from fastapi.testclient import TestClient

from lighthouse_engine.api import create_app
from lighthouse_engine.application.previews import get_materialization_preview_sync
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.identifiers import MaterializationId


def _make_semi_random_csv(rows: int, cols: int) -> bytes:
    """Build deterministic low-compressibility synthetic CSV rows without real data."""
    header = ",".join(f"col_{c:02d}" for c in range(cols))
    lines = [header]
    for r in range(rows):
        fields: list[str] = []
        for c in range(cols):
            digest = hashlib.sha256(f"{r}:{c}".encode("ascii")).hexdigest()[:12]
            fields.append(f"{r:06d}_{digest}_{(r * 37 + c) % 997:03d}")
        lines.append(",".join(fields))
    return ("\n".join(lines) + "\n").encode("utf-8")


def _run_suite(
    root: Path,
    label: str,
    csv_bytes: bytes,
    slices: list[tuple[str, int, int, list[str] | None]],
) -> None:
    cfg = AppConfig.from_env(
        workspace_override=root / label,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        trusted_origins=("http://127.0.0.1:5173",),
    )
    with TestClient(create_app(cfg, logger_stream=io.StringIO())) as client:
        tok = str(
            client.get(
                "/api/v1/security/mutation-token",
                headers={"Origin": "http://127.0.0.1:5173", "X-Lighthouse-Request": "1"},
            ).json()["token"]
        )
        hdrs = {
            "Origin": "http://127.0.0.1:5173",
            "X-Lighthouse-Request": "1",
            "X-Lighthouse-Mutation-Token": tok,
        }
        ing = client.post(
            "/api/v1/datasets/ingest",
            content=csv_bytes,
            headers={
                **hdrs,
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Filename": f"{label}.csv",
                "Idempotency-Key": f"bench-233-{label}",
            },
        ).json()
        mat = client.post(
            f"/api/v1/source-snapshots/{ing['snapshot_id']}/materialize",
            json={"source_format": "csv", "csv_delimiter_mode": "explicit", "csv_delimiter": ","},
            headers=hdrs,
        ).json()
        sf = client.app.state.session_factory  # type: ignore[attr-defined]
        for sub, off, lim, cols in slices:
            res = get_materialization_preview_sync(
                cfg,
                sf,
                materialization_id=MaterializationId(str(mat["materialization_id"])),
                raw_offset=off,
                raw_limit=lim,
                requested_columns=cols,
            )
            m = res.metrics
            rss = round(m.sampled_peak_rss_bytes / 1048576, 2) if m.sampled_peak_rss_bytes else None
            print(
                json.dumps(
                    {
                        "case": f"{label}/{sub}",
                        "parquet_bytes": m.canonical_artifact_bytes,
                        "req_rows": lim,
                        "ret_rows": res.returned_rows,
                        "cols": len(res.selected_columns),
                        "budget_limited": res.response_budget_limited,
                        "chk_ms": m.checksum_verification_ms,
                        "map_ms": m.provenance_mapping_ms,
                        "worker_ms": m.worker_duration_ms,
                        "ser_ms": m.serialization_ms,
                        "total_ms": m.total_duration_ms,
                        "wire_bytes": res.serialized_bytes,
                        "peak_rss_mib": rss,
                    }
                )
            )


def main() -> None:
    """Run sequential representative preview benchmarks across disposable workspaces."""
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        _run_suite(
            root,
            "rand_2500",
            _make_semi_random_csv(2_500, 8),
            [
                ("first50", 0, 50, None),
                ("late50", 2_450, 50, None),
                ("narrow2", 0, 50, ["col_00", "col_05"]),
            ],
        )
        _run_suite(
            root,
            "wide_50c",
            _make_semi_random_csv(250, 50),
            [
                ("default20", 0, 50, None),
                ("wide50", 0, 50, [f"col_{i:02d}" for i in range(50)]),
            ],
        )
        long_blob = "x" * 2200
        long_headers = ",".join(["id"] + [f"txt_{c:02d}" for c in range(15)])
        long_rows = [long_headers] + [
            ",".join([f"{r:04d}"] + [f"{r:02d}_{c:02d}_{long_blob}" for c in range(15)])
            for r in range(50)
        ]
        long_csv = ("\n".join(long_rows) + "\n").encode("utf-8")
        _run_suite(root, "long_budget", long_csv, [("budget_50", 0, 50, None)])


if __name__ == "__main__":
    main()
