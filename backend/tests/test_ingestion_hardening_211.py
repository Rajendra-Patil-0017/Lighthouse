"""Part 2.1.1 targeted security, XML, package semantics, integrity, recovery, and lock tests."""

from __future__ import annotations

import asyncio
import codecs
import errno
import hashlib
import io
import os
import sqlite3
import struct
import subprocess
import sys
import threading
import time
import zipfile
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import lighthouse_engine.application.ingestion as app_ing
from lighthouse_engine.api import create_app
from lighthouse_engine.application.ingestion import (
    IngestionRequestSpec,
    execute_ingestion_from_async_stream,
    execute_ingestion_from_sync_chunks,
)
from lighthouse_engine.config import AppConfig, IngestionPolicy
from lighthouse_engine.domain.identifiers import ArtifactId, DatasetId, SnapshotId
from lighthouse_engine.domain.ingestion import validate_source_filename
from lighthouse_engine.errors import (
    DataIntegrityError,
    StateConflictError,
    StorageWriteFailedError,
    UnsafeArchiveError,
    UnsafePathError,
    UnsupportedFormatError,
)
from lighthouse_engine.infrastructure.database import initialize_database, list_dataset_metadata
from lighthouse_engine.infrastructure.paths import resolve_contained_path
from lighthouse_engine.infrastructure.storage.envelopes import (
    validate_xlsx_envelope,
)
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    StagedIngestionWriter,
    WorkspaceIngestionLock,
    inspect_committed_snapshot_presence,
    open_verified_source_snapshot,
    reconcile_workspace_ingestion,
)


def _cfg(
    tmp_path: Path,
    name: str = "ws",
    *,
    policy: IngestionPolicy | None = None,
) -> AppConfig:
    return AppConfig.from_env(
        workspace_override=tmp_path / name,
        environment="test",
        allowed_hosts=("127.0.0.1", "localhost", "::1", "testserver"),
        ingestion_policy=policy,
    )


def _xlsx_with_parts(parts: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, content in parts.items():
            zf.writestr(name, content)
    return buf.getvalue()


def _base_xlsx_parts() -> dict[str, bytes]:
    return {
        "[Content_Types].xml": (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            b'<Default Extension="rels" ContentType='
            b'"application/vnd.openxmlformats-package.relationships+xml"/>'
            b'<Default Extension="xml" ContentType="application/xml"/>'
            b'<Override PartName="/xl/workbook.xml" ContentType='
            b'"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
            b'<Override PartName="/xl/worksheets/sheet1.xml" ContentType='
            b'"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            b"</Types>"
        ),
        "_rels/.rels": (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            b'<Relationship Id="rId1" Type='
            b'"http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument"'
            b' Target="xl/workbook.xml"/>'
            b"</Relationships>"
        ),
        "xl/workbook.xml": (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheets>'
            b'<sheet name="S1" sheetId="1" r:id="rId1" xmlns:r='
            b'"http://schemas.openxmlformats.org/officeDocument/2006/relationships"/>'
            b"</sheets></workbook>"
        ),
        "xl/_rels/workbook.xml.rels": (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            b'<Relationship Id="rId1" Type='
            b'"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet"'
            b' Target="worksheets/sheet1.xml"/>'
            b"</Relationships>"
        ),
        "xl/worksheets/sheet1.xml": (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            b"<sheetData/></worksheet>"
        ),
    }


def _ingest_bytes(cfg: AppConfig, *, name: str, key: str, payload: bytes) -> dict[str, str]:
    with TestClient(create_app(cfg)) as client:
        tok = client.get(
            "/api/v1/security/mutation-token",
            headers={"X-Lighthouse-Request": "1", "X-Lighthouse-Client": "cli"},
        ).json()["token"]
        r = client.post(
            "/api/v1/datasets/ingest",
            headers={
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Request": "1",
                "X-Lighthouse-Client": "cli",
                "X-Lighthouse-Mutation-Token": tok,
                "X-Lighthouse-Filename": name,
                "Idempotency-Key": key,
            },
            content=payload,
        )
        assert r.status_code == 201, r.text
        return {k: str(v) for k, v in r.json().items()}


def test_xml_hardening_utf16_encodings_dtd_comments_and_depth(tmp_path: Path) -> None:
    """Verify UTF-8/BOM/UTF-16LE/BE handling and strict DTD/entity/depth/encoding rejection."""
    policy = IngestionPolicy()

    # Valid UTF-8 BOM and UTF-16LE/BE [Content_Types].xml succeed cleanly
    base = _base_xlsx_parts()
    ct_text = base["[Content_Types].xml"].decode("utf-8")
    for encoded_ct in (
        codecs.BOM_UTF8 + ct_text.encode("utf-8"),
        ct_text.replace('encoding="UTF-8"', 'encoding="UTF-16"').encode("utf-16"),
        ct_text.replace('encoding="UTF-8"', 'encoding="UTF-16BE"').encode("utf-16-be"),
    ):
        parts = dict(base)
        parts["[Content_Types].xml"] = (
            codecs.BOM_UTF16_BE + encoded_ct if (encoded_ct.startswith(b"\x00<")) else encoded_ct
        )
        p = tmp_path / "valid_enc.xlsx"
        p.write_bytes(_xlsx_with_parts(parts))
        validate_xlsx_envelope(p, policy=policy)

    # UTF-16LE & UTF-16BE DOCTYPE / ENTITY payloads bypass raw ASCII checks but Expat blocks them
    xxe_text = '<?xml version="1.0"?><!DOCTYPE x [<!ENTITY e "boom">]><Types/>'
    for idx, xxe_bytes in enumerate(
        (
            xxe_text.encode("utf-16"),
            codecs.BOM_UTF16_BE + xxe_text.encode("utf-16-be"),
            b"<?xml version='1.0'?><!--" + (b"x" * 9000) + b"--><!DOCTYPE a><Types/>",
        )
    ):
        parts = dict(base)
        parts["[Content_Types].xml"] = xxe_bytes
        p = tmp_path / f"xxe_enc_{idx}.xlsx"
        p.write_bytes(_xlsx_with_parts(parts))
        with pytest.raises(UnsafeArchiveError):
            validate_xlsx_envelope(p, policy=policy)

    # DOCTYPE inside xl/workbook.xml and inside xl/worksheets/sheet1.xml rejected cleanly
    for target in ("xl/workbook.xml", "xl/worksheets/sheet1.xml"):
        parts = dict(base)
        parts[target] = xxe_text.encode("utf-8")
        p = tmp_path / f"xxe_{target.replace('/', '_')}.xlsx"
        p.write_bytes(_xlsx_with_parts(parts))
        with pytest.raises(UnsafeArchiveError):
            validate_xlsx_envelope(p, policy=policy)

    # Unsupported encoding declaration, malformed XML, and deep nesting (>64)
    unsupported = b'<?xml version="1.0" encoding="ISO-8859-1"?><Types/>'
    malformed = b"<Types><unclosed></Types>"
    deep = b"<workbook>" + (b"<a>" * 70) + b"x" + (b"</a>" * 70) + b"</workbook>"
    for idx, (part_name, content) in enumerate(
        (
            ("[Content_Types].xml", unsupported),
            ("[Content_Types].xml", malformed),
            ("xl/workbook.xml", deep),
        )
    ):
        parts = dict(base)
        parts[part_name] = content
        p = tmp_path / f"bad_xml_{idx}.xlsx"
        p.write_bytes(_xlsx_with_parts(parts))
        with pytest.raises(UnsafeArchiveError):
            validate_xlsx_envelope(p, policy=policy)


def test_xlsx_semantic_resolution_and_security_controls(tmp_path: Path) -> None:
    """Verify semantic OOXML traversal beyond hardcoded filenames plus unsafe rel/magic blocks."""
    policy = IngestionPolicy()

    # Non-default workbook/worksheet paths resolved via OOXML relationships succeed
    custom_parts = {
        "[Content_Types].xml": (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            b'<Default Extension="rels" ContentType='
            b'"application/vnd.openxmlformats-package.relationships+xml"/>'
            b'<Default Extension="xml" ContentType="application/xml"/>'
            b'<Override PartName="/custom/book.xml" ContentType='
            b'"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
            b'<Override PartName="/custom/sheets/main.xml" ContentType='
            b'"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            b"</Types>"
        ),
        "_rels/.rels": (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            b'<Relationship Id="rId1" Type='
            b'"http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument"'
            b' Target="/custom/book.xml"/>'
            b"</Relationships>"
        ),
        "custom/book.xml": (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheets>'
            b'<sheet name="Data" sheetId="1" r:id="rIdS1" xmlns:r='
            b'"http://schemas.openxmlformats.org/officeDocument/2006/relationships"/>'
            b"</sheets></workbook>"
        ),
        "custom/_rels/book.xml.rels": (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            b'<Relationship Id="rIdS1" Type='
            b'"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet"'
            b' Target="sheets/main.xml"/>'
            b"</Relationships>"
        ),
        "custom/sheets/main.xml": (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"/>'
        ),
    }
    custom_path = tmp_path / "custom.xlsx"
    custom_path.write_bytes(_xlsx_with_parts(custom_parts))
    validate_xlsx_envelope(custom_path, policy=policy)

    base = _base_xlsx_parts()

    # Scheme/traversal Target without TargetMode="External", missing workbook override, wrong rid
    bad_rel_scheme = dict(base)
    bad_rel_scheme["xl/_rels/workbook.xml.rels"] = (
        b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        b'<Relationship Id="rId1" Type='
        b'"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet"'
        b' Target="https://evil.example/sheet.xml"/>'
        b"</Relationships>"
    )
    bad_rel_escape = dict(base)
    bad_rel_escape["xl/_rels/workbook.xml.rels"] = (
        b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        b'<Relationship Id="rId1" Type='
        b'"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet"'
        b' Target="../../outside.xml"/>'
        b"</Relationships>"
    )
    bad_wb_ctype = dict(base)
    bad_wb_ctype["[Content_Types].xml"] = base["[Content_Types].xml"].replace(
        b"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml",
        b"application/xml",
    )
    bad_sheet_rid = dict(base)
    bad_sheet_rid["xl/workbook.xml"] = base["xl/workbook.xml"].replace(b"rId1", b"rIdMissing")
    embedded_ole = dict(base)
    embedded_ole["xl/styles.xml"] = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1fake_ole"

    for idx, bad_parts in enumerate(
        (bad_rel_scheme, bad_rel_escape, bad_wb_ctype, bad_sheet_rid, embedded_ole)
    ):
        p = tmp_path / f"sem_bad_{idx}.xlsx"
        p.write_bytes(_xlsx_with_parts(bad_parts))
        with pytest.raises(UnsafeArchiveError):
            validate_xlsx_envelope(p, policy=policy)

    # OLE active control content type rejected cleanly as UnsupportedFormatError
    ole_ct = dict(base)
    ole_ct["[Content_Types].xml"] = base["[Content_Types].xml"].replace(
        b"</Types>",
        b'<Override PartName="/xl/act.xml" '
        b'ContentType="application/vnd.ms-office.activeX+xml"/></Types>',
    )
    ole_p = tmp_path / "ole_ct.xlsx"
    ole_p.write_bytes(_xlsx_with_parts(ole_ct))
    with pytest.raises(UnsupportedFormatError):
        validate_xlsx_envelope(ole_p, policy=policy)


def test_zip64_preflight_ratio_override_and_cooperative_cancel(tmp_path: Path) -> None:
    """Verify ZIP64 EOCD preflight, nullable compression ratio, and cancel_event exit."""
    valid_bytes = _xlsx_with_parts(_base_xlsx_parts())
    eocd_idx = valid_bytes.rfind(b"PK\x05\x06")
    assert eocd_idx != -1

    # Sentinel 0xFFFF without valid ZIP64 locator fails before ZipFile
    fake_sentinel = bytearray(valid_bytes)
    struct.pack_into("<H", fake_sentinel, eocd_idx + 10, 0xFFFF)
    bad_sent_path = tmp_path / "fake_z64.xlsx"
    bad_sent_path.write_bytes(bytes(fake_sentinel))
    with pytest.raises(UnsafeArchiveError):
        validate_xlsx_envelope(bad_sent_path, policy=IngestionPolicy())

    # Bounded real ZIP64 archive claiming 50 entries fails tight preflight (max_xlsx_entries=4)
    z64_path = tmp_path / "z64_test.xlsx"
    with zipfile.ZipFile(z64_path, "w", compression=zipfile.ZIP_DEFLATED, allowZip64=True) as zf:
        for k, v in _base_xlsx_parts().items():
            zf.writestr(k, v)
        for i in range(2, 8):
            zf.writestr(
                f"xl/worksheets/sheet{i}.xml",
                b'<?xml version="1.0"?><worksheet/>',
            )
    with pytest.raises(UnsafeArchiveError):
        validate_xlsx_envelope(z64_path, policy=IngestionPolicy(max_xlsx_entries=5))

    # Multi-disk EOCD rejected cleanly
    spanned = bytearray(valid_bytes)
    struct.pack_into("<H", spanned, eocd_idx + 4, 1)
    spanned_path = tmp_path / "spanned.xlsx"
    spanned_path.write_bytes(bytes(spanned))
    with pytest.raises(UnsafeArchiveError):
        validate_xlsx_envelope(spanned_path, policy=IngestionPolicy())

    # Compression ratio disabled cleanly when set to None (absolute limits still hold)
    parts = _base_xlsx_parts()
    parts["xl/worksheets/sheet1.xml"] = (
        b'<?xml version="1.0"?><worksheet>' + (b"A" * 16_000) + b"</worksheet>"
    )
    rep_path = tmp_path / "repetitive.xlsx"
    rep_path.write_bytes(_xlsx_with_parts(parts))
    validate_xlsx_envelope(
        rep_path,
        policy=IngestionPolicy(min_ratio_check_bytes=1024, max_xlsx_compression_ratio=None),
    )

    # Cooperative cancel_event stops XLSX validation immediately
    ev = threading.Event()
    ev.set()
    with pytest.raises(UnsafeArchiveError):
        validate_xlsx_envelope(rep_path, policy=IngestionPolicy(), cancel_event=ev)


def test_verified_source_snapshot_boundary_and_replay_integrity(tmp_path: Path) -> None:
    """Verify Level 1 readiness, Level 2 open handle boundary, and replay integrity errors."""
    cfg = _cfg(tmp_path)
    payload = b"id,amt\n001,10.00\n002,20.00\n"
    data = _ingest_bytes(cfg, name="verified.csv", key="idem-verify-lvl2-1", payload=payload)
    _, sf = initialize_database(cfg)

    ds_id = DatasetId(data["dataset_id"])
    snap_id = SnapshotId(data["snapshot_id"])
    assert inspect_committed_snapshot_presence(cfg, sf) is True

    # Level 2 open handle returns exact original bytes without close-reopen TOCTOU
    with open_verified_source_snapshot(cfg, sf, dataset_id=ds_id, snapshot_id=snap_id) as verified:
        assert verified.sha256_hex == data["sha256_hex"]
        assert verified.byte_size == len(payload)
        assert verified.handle.read() == payload

    # Corrupt file with identical byte size -> Level 2 detects CHECKSUM_MISMATCH cleanly
    art_path = cfg.layout.snapshots_dir / data["dataset_id"] / f"{data['artifact_id']}.csv"
    tampered = b"id,amt\n001,99.00\n002,20.00\n"
    assert len(tampered) == len(payload)
    art_path.write_bytes(tampered)

    with pytest.raises(DataIntegrityError):
        with open_verified_source_snapshot(cfg, sf, dataset_id=ds_id, snapshot_id=snap_id):
            pass

    # Replay under same Idempotency-Key must NOT return 200 OK for corrupted committed file
    with TestClient(create_app(cfg)) as client:
        tok = client.get(
            "/api/v1/security/mutation-token",
            headers={"X-Lighthouse-Request": "1", "X-Lighthouse-Client": "cli"},
        ).json()["token"]
        replay = client.post(
            "/api/v1/datasets/ingest",
            headers={
                "Content-Type": "application/octet-stream",
                "X-Lighthouse-Request": "1",
                "X-Lighthouse-Client": "cli",
                "X-Lighthouse-Mutation-Token": tok,
                "X-Lighthouse-Filename": "verified.csv",
                "Idempotency-Key": "idem-verify-lvl2-1",
            },
            content=payload,
        )
        assert replay.status_code == 422
        assert replay.json()["error"]["code"] == "DATA_INTEGRITY"

    # Restore valid file, then test DB metadata mismatch detection at Level 1 & Level 2
    art_path.write_bytes(payload)
    assert inspect_committed_snapshot_presence(cfg, sf) is True
    db_file = cfg.layout.metadata_dir / "lighthouse.sqlite3"
    con = sqlite3.connect(db_file)
    try:
        con.execute(
            "UPDATE artifacts SET sha256_hex = ? WHERE id = ?", ("0" * 64, data["artifact_id"])
        )
        con.commit()
    finally:
        con.close()

    assert inspect_committed_snapshot_presence(cfg, sf) is False
    with pytest.raises(DataIntegrityError):
        with open_verified_source_snapshot(cfg, sf, dataset_id=ds_id, snapshot_id=snap_id):
            pass

    # Dangling symlink rejected by resolve_contained_path when OS permits symlink creation
    dangling_link = cfg.layout.snapshots_dir / "dangling.csv"
    try:
        os.symlink(cfg.workspace_root / "nonexistent_target.csv", dangling_link)
    except OSError:
        pass
    else:
        with pytest.raises(UnsafePathError):
            resolve_contained_path(cfg.layout.root, "snapshots/dangling.csv")


def test_fallback_copy_ambiguous_commit_and_subprocess_crash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify forced O_CREAT|O_EXCL copy fallback, ambiguous commits, and subprocess crash."""
    cfg = _cfg(tmp_path)
    cfg.initialize_workspace()
    _, sf = initialize_database(cfg)

    def _no_hardlink(_src: Path, _dst: Path) -> None:
        raise OSError(errno.EACCES, "hardlink disabled for fallback test")

    monkeypatch.setattr("os.link", _no_hardlink)

    # 1) Normal fallback publication succeeds byte-for-byte
    spec_ok = IngestionRequestSpec(
        validated_file=validate_source_filename("fallback_ok.csv"),
        dataset_name="fallback_ok",
        idempotency_key="idem-fallback-ok-1",
    )
    payload = b"col\nfallback_val\n"
    rec = execute_ingestion_from_sync_chunks(cfg, sf, spec=spec_ok, chunks=[payload])
    final_path = cfg.layout.snapshots_dir / rec.dataset_id / f"{rec.artifact_id}.csv"
    assert final_path.read_bytes() == payload

    # 2) Collision & partial-write cleanup inside StagedIngestionWriter.finalize_snapshot_artifact
    writer = StagedIngestionWriter(
        cfg.layout,
        operation_id=__import__(
            "lighthouse_engine.domain.identifiers", fromlist=["IngestionId"]
        ).IngestionId("ingest_fallback_err"),
        source_format="csv",
        policy=cfg.ingestion_policy,
    )
    writer.open_staging()
    writer.write_chunk(payload)
    writer.close_and_sync_stage()
    writer.write_ownership_manifest(
        dataset_id=DatasetId(rec.dataset_id),
        snapshot_id=SnapshotId(rec.snapshot_id),
        artifact_id=ArtifactId(rec.artifact_id),
    )
    with pytest.raises(StateConflictError):
        writer.finalize_snapshot_artifact()
    writer.rollback_uncommitted_files()
    assert final_path.exists()

    # Partial write / fsync failure removes incomplete fallback target immediately
    writer2 = StagedIngestionWriter(
        cfg.layout,
        operation_id=__import__(
            "lighthouse_engine.domain.identifiers", fromlist=["IngestionId"]
        ).IngestionId("ingest_fallback_fsync"),
        source_format="csv",
        policy=cfg.ingestion_policy,
    )
    writer2.open_staging()
    writer2.write_chunk(payload)
    writer2.close_and_sync_stage()
    new_art = ArtifactId("art_partialfail01")
    writer2.write_ownership_manifest(
        dataset_id=DatasetId(rec.dataset_id),
        snapshot_id=SnapshotId("snap_partialfail01"),
        artifact_id=new_art,
    )
    real_fsync = os.fsync

    def _fail_final_fsync(fd: int) -> None:
        raise OSError(errno.EIO, "simulated fsync failure")

    monkeypatch.setattr("os.fsync", _fail_final_fsync)
    with pytest.raises(StorageWriteFailedError):
        writer2.finalize_snapshot_artifact()
    monkeypatch.setattr("os.fsync", real_fsync)
    expected_partial = cfg.layout.snapshots_dir / rec.dataset_id / f"{new_art.value}.csv"
    assert not expected_partial.exists()
    writer2.rollback_uncommitted_files()

    # 3) Ambiguous commit: DB commits, then exception raises -> fresh check preserves artifact!
    spec_ambig = IngestionRequestSpec(
        validated_file=validate_source_filename("ambig.csv"),
        dataset_name="ambig",
        idempotency_key="idem-ambig-commit-1",
    )
    real_commit = app_ing.commit_ingestion_bundle_tx

    def _commit_then_fail(*args: object, **kwargs: object) -> str:
        real_commit(*args, **kwargs)  # type: ignore[arg-type]
        raise RuntimeError("simulated post-commit ambiguous transport failure")

    monkeypatch.setattr(app_ing, "commit_ingestion_bundle_tx", _commit_then_fail)
    with pytest.raises(RuntimeError, match="ambiguous"):
        execute_ingestion_from_sync_chunks(cfg, sf, spec=spec_ambig, chunks=[payload])
    monkeypatch.setattr(app_ing, "commit_ingestion_bundle_tx", real_commit)

    replay_ambig = execute_ingestion_from_sync_chunks(cfg, sf, spec=spec_ambig, chunks=[payload])
    assert replay_ambig.idempotent_replay is True
    assert (
        cfg.layout.snapshots_dir / replay_ambig.dataset_id / f"{replay_ambig.artifact_id}.csv"
    ).exists()

    # 4) Real subprocess os._exit(99) crash on forced copy-fallback path
    monkeypatch.undo()
    for crash_boundary in ("after_finalization_before_commit", "after_commit_before_cleanup"):
        ws_sub = tmp_path / f"sub_fallback_{crash_boundary}"
        cfg_sub = _cfg(tmp_path, f"sub_fallback_{crash_boundary}")
        cfg_sub.initialize_workspace()
        child = f"""
import errno, os
from pathlib import Path
from lighthouse_engine.application.ingestion import (
    IngestionRequestSpec,
    execute_ingestion_from_sync_chunks,
)
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.ingestion import validate_source_filename
from lighthouse_engine.infrastructure.database import initialize_database

os.link = lambda _s, _d: (_ for _ in ()).throw(OSError(errno.EACCES, "forced fallback"))
cfg = AppConfig.from_env(workspace_override=Path({str(ws_sub)!r}), environment="test")
_, sf = initialize_database(cfg)
execute_ingestion_from_sync_chunks(
    cfg,
    sf,
    spec=IngestionRequestSpec(
        validated_file=validate_source_filename("sub_fb.csv"),
        dataset_name="sub_fb",
        idempotency_key="idem-sub-fallback-1",
    ),
    chunks=[b"a,b\\n1,2\\n"],
    fault_hook=lambda b: os._exit(99) if b == {crash_boundary!r} else None,
)
"""
        proc = subprocess.run([sys.executable, "-c", child], check=False)  # noqa: S603
        assert proc.returncode == 99

        _, sf_sub = initialize_database(cfg_sub)
        report = reconcile_workspace_ingestion(cfg_sub, sf_sub)
        assert report.storage_healthy is True
        assert [
            p for p in cfg_sub.layout.staging_dir.iterdir() if p.name.startswith("ingest_")
        ] == []


def test_multiprocess_lock_kill_recovery_and_async_cancel_lock_lifetime(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify multi-process OS lock contention, process kill release, and async cancel safety."""
    cfg = _cfg(tmp_path, "mp_lock")
    cfg.initialize_workspace()
    _, sf = initialize_database(cfg)

    holder_code = f"""
import time
from pathlib import Path
from lighthouse_engine.config import AppConfig
from lighthouse_engine.infrastructure.storage.ingestion_store import WorkspaceIngestionLock

cfg = AppConfig.from_env(workspace_override=Path({str(cfg.workspace_root)!r}), environment="test")
with WorkspaceIngestionLock(cfg.layout, operation_id="ingest_mp", idempotency_key="idem-mp-hold-1"):
    print("LOCKED", flush=True)
    time.sleep(30)
"""
    holder = subprocess.Popen(  # noqa: S603
        [sys.executable, "-c", holder_code],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout is not None
        line = holder.stdout.readline().strip()
        assert line == "LOCKED"

        # Independent second process sees lock busy / idempotency conflict cleanly
        probe_code = f"""
import sys
from pathlib import Path
from lighthouse_engine.config import AppConfig
from lighthouse_engine.errors import IdempotencyConflictError, IngestionBusyError
from lighthouse_engine.infrastructure.storage.ingestion_store import WorkspaceIngestionLock

cfg = AppConfig.from_env(workspace_override=Path({str(cfg.workspace_root)!r}), environment="test")
try:
    with WorkspaceIngestionLock(cfg.layout, operation_id="p1", idempotency_key="idem-mp-hold-1"):
        sys.exit(2)
except IdempotencyConflictError:
    pass
try:
    with WorkspaceIngestionLock(cfg.layout, operation_id="p2", idempotency_key="idem-other-99"):
        sys.exit(3)
except IngestionBusyError:
    pass
print("CONTENTION_OK")
"""
        probe = subprocess.run([sys.executable, "-c", probe_code], capture_output=True, text=True)  # noqa: S603
        assert probe.returncode == 0
        assert "CONTENTION_OK" in probe.stdout
    finally:
        holder.kill()
        holder.wait(timeout=5)

    # Killing lock holder immediately releases OS lock for subsequent workspace operations
    with WorkspaceIngestionLock(cfg.layout, operation_id="after_kill", idempotency_key="idem-ok"):
        pass

    # Async cancellation waits until in-flight worker stops BEFORE releasing lock/rolling back
    worker_entered = threading.Event()
    worker_can_exit = threading.Event()
    worker_exited = threading.Event()

    def _slow_validate(*_args: object, **kwargs: object) -> None:
        cancel_ev = kwargs.get("cancel_event")
        worker_entered.set()
        if isinstance(cancel_ev, threading.Event):
            cancel_ev.wait(timeout=2.0)
        time.sleep(0.05)
        worker_exited.set()
        raise RuntimeError("worker cancelled cooperatively")

    monkeypatch.setattr(app_ing, "validate_source_envelope", _slow_validate)

    async def _run_cancel_scenario() -> None:
        async def _chunks() -> AsyncIterator[bytes]:
            yield b"a,b\n1,2\n"

        task = asyncio.create_task(
            execute_ingestion_from_async_stream(
                cfg,
                sf,
                spec=IngestionRequestSpec(
                    validated_file=validate_source_filename("cancel.csv"),
                    dataset_name="cancel",
                    idempotency_key="idem-cancel-shield-1",
                ),
                chunk_stream=_chunks(),
            )
        )
        while not worker_entered.is_set():
            await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises((asyncio.CancelledError, RuntimeError)):
            await task
        # Lock MUST NOT have been released before worker_exited was set
        assert worker_exited.is_set()
        worker_can_exit.set()

    asyncio.run(_run_cancel_scenario())
    assert [p for p in cfg.layout.staging_dir.iterdir() if p.name.startswith("ingest_")] == []


def test_bounded_larger_representative_ingestion_workload(tmp_path: Path) -> None:
    """Verify multi-chunk ~512 KiB CSV and ~128 KiB XLSX preserve exact bytes without error."""
    cfg = _cfg(tmp_path, "rep_load")
    csv_payload = b"id,region,amount\n" + (b"001,north,125.50\n" * 30_000)
    assert len(csv_payload) > 500_000
    r_csv = _ingest_bytes(cfg, name="rep_500k.csv", key="idem-rep-csv-500k", payload=csv_payload)
    _, sf = initialize_database(cfg)
    with sf() as s:
        bundle = list_dataset_metadata(s, DatasetId(r_csv["dataset_id"]))
    assert bundle is not None
    assert bundle.snapshots[0].byte_size == len(csv_payload)
    assert bundle.snapshots[0].sha256_hex == hashlib.sha256(csv_payload).hexdigest()

    parts = _base_xlsx_parts()
    rows = "".join(f'<row r="{i}"><c r="A{i}"><v>{i}</v></c></row>' for i in range(1, 3500))
    parts["xl/worksheets/sheet1.xml"] = (
        f'<?xml version="1.0"?><worksheet><sheetData>{rows}</sheetData></worksheet>'.encode()
    )
    xlsx_payload = _xlsx_with_parts(parts)
    r_xlsx = _ingest_bytes(cfg, name="rep_sheet.xlsx", key="idem-rep-xlsx-1", payload=xlsx_payload)
    assert r_xlsx["sha256_hex"] == hashlib.sha256(xlsx_payload).hexdigest()
