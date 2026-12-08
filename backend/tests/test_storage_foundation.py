"""Automated tests for Lighthouse artifact storage containment and SHA-256 integrity."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.identifiers import ArtifactId, DatasetId, ExecutionId
from lighthouse_engine.errors import InvalidInputError, StateConflictError, UnsafePathError
from lighthouse_engine.infrastructure.storage import (
    RESERVED_FUTURE_CATEGORIES,
    ArtifactCategory,
    IntegrityStatus,
    build_owned_artifact_relative_path,
    compute_file_integrity,
    resolve_owned_artifact_path,
    verify_file_integrity,
    write_exclusive_artifact_bytes,
)


def test_artifact_relative_path_construction_and_reserved_categories() -> None:
    """Verify opaque ID-based paths and reserved future category definitions."""
    ds = DatasetId("ds_01abc")
    art = ArtifactId("art_99xyz")
    exe = ExecutionId("exec_42def")

    src_rel = build_owned_artifact_relative_path(
        ArtifactCategory.SOURCE_SNAPSHOT,
        dataset_id=ds,
        artifact_id=art,
        extension=".CSV",
    )
    assert src_rel.as_posix() == "snapshots/ds_01abc/art_99xyz.csv"

    out_rel = build_owned_artifact_relative_path(
        ArtifactCategory.PROCESSED_OUTPUT,
        dataset_id=ds,
        artifact_id=art,
        extension="parquet",
        execution_id=exe,
    )
    assert out_rel.as_posix() == "outputs/ds_01abc/exec_42def/art_99xyz.parquet"

    assert ArtifactCategory.SOURCE_SNAPSHOT not in RESERVED_FUTURE_CATEGORIES
    assert ArtifactCategory.PROCESSED_OUTPUT in RESERVED_FUTURE_CATEGORIES
    assert ArtifactCategory.QUARANTINE in RESERVED_FUTURE_CATEGORIES

    with pytest.raises(InvalidInputError):
        build_owned_artifact_relative_path(
            ArtifactCategory.STAGING,
            dataset_id=ds,
            artifact_id=art,
            extension="csv",
        )

    with pytest.raises(InvalidInputError):
        build_owned_artifact_relative_path(
            ArtifactCategory.SOURCE_SNAPSHOT,
            dataset_id=ds,
            artifact_id=art,
            extension="../evil",
        )


def test_storage_containment_traversal_and_case_collision_checks(tmp_path: Path) -> None:
    """Verify traversal rejection, reserved name blocking, and case-collision protection."""
    layout = AppConfig.from_env(
        workspace_override=tmp_path / "ws", environment="test"
    ).initialize_workspace()

    for unsafe in (
        "../outside.csv",
        "..\\outside.csv",
        "D:/external/file.csv",
        "/etc/passwd",
        "snapshots/CON.csv",
        "snapshots/data.csv:ads",
    ):
        with pytest.raises(UnsafePathError):
            resolve_owned_artifact_path(layout, unsafe)

    # Case-insensitive collision test (relevant on Windows/macOS and enforced portably)
    first_rel = Path("snapshots/ds_Case/art_01.csv")
    write_exclusive_artifact_bytes(layout, first_rel, b"header\n1\n")

    with pytest.raises(StateConflictError):
        resolve_owned_artifact_path(layout, Path("snapshots/ds_case/art_02.csv"))

    with pytest.raises(StateConflictError):
        resolve_owned_artifact_path(layout, Path("snapshots/ds_Case/ART_01.CSV"))


def test_exclusive_write_no_overwrite_and_source_preservation(tmp_path: Path) -> None:
    """Verify O_CREAT|O_EXCL refuses silent overwrite and preserves existing files."""
    layout = AppConfig.from_env(
        workspace_override=tmp_path / "ws", environment="test"
    ).initialize_workspace()

    source_file = tmp_path / "external_source.csv"
    source_bytes = b"donor_id,amount\nD001,100.50\n"
    source_file.write_bytes(source_bytes)

    rel = build_owned_artifact_relative_path(
        ArtifactCategory.SOURCE_SNAPSHOT,
        dataset_id=DatasetId("ds_01"),
        artifact_id=ArtifactId("art_01"),
        extension="csv",
    )
    written_path = write_exclusive_artifact_bytes(layout, rel, source_bytes)
    assert written_path.read_bytes() == source_bytes
    assert source_file.read_bytes() == source_bytes

    with pytest.raises(StateConflictError):
        write_exclusive_artifact_bytes(layout, rel, b"tampered")
    assert written_path.read_bytes() == source_bytes


def test_bounded_sha256_integrity_and_tamper_detection(tmp_path: Path) -> None:
    """Verify streaming SHA-256 verification across valid, empty, missing, size, and hash tamper."""
    layout = AppConfig.from_env(
        workspace_override=tmp_path / "ws", environment="test"
    ).initialize_workspace()

    # Non-empty binary payload verified with tiny chunk size to test streaming loop
    payload = bytes(range(256)) * 50  # 12,800 bytes
    expected_sha = hashlib.sha256(payload).hexdigest()
    rel = Path("snapshots/ds_bin/art_bin.bin")
    stored = write_exclusive_artifact_bytes(layout, rel, payload)

    measured = compute_file_integrity(layout.root, rel, chunk_size=13)
    assert measured.sha256_hex == expected_sha
    assert measured.byte_size == len(payload)

    ok = verify_file_integrity(
        layout.root,
        rel,
        expected_sha256=expected_sha,
        expected_byte_size=len(payload),
    )
    assert ok.status == IntegrityStatus.VALID
    assert ok.actual_byte_size == len(payload)

    # Empty file support
    empty_rel = Path("snapshots/ds_empty/art_empty.csv")
    write_exclusive_artifact_bytes(layout, empty_rel, b"")
    empty_sha = hashlib.sha256(b"").hexdigest()
    empty_res = verify_file_integrity(
        layout.root,
        empty_rel,
        expected_sha256=empty_sha,
        expected_byte_size=0,
    )
    assert empty_res.status == IntegrityStatus.VALID

    # Same-length byte flip -> CHECKSUM_MISMATCH
    tampered_same_size = bytearray(payload)
    tampered_same_size[100] ^= 0xFF
    stored.write_bytes(bytes(tampered_same_size))
    hash_mismatch = verify_file_integrity(
        layout.root,
        rel,
        expected_sha256=expected_sha,
        expected_byte_size=len(payload),
    )
    assert hash_mismatch.status == IntegrityStatus.CHECKSUM_MISMATCH

    # Truncation -> SIZE_MISMATCH
    stored.write_bytes(payload[:10])
    size_mismatch = verify_file_integrity(
        layout.root,
        rel,
        expected_sha256=expected_sha,
        expected_byte_size=len(payload),
    )
    assert size_mismatch.status == IntegrityStatus.SIZE_MISMATCH
    assert size_mismatch.actual_byte_size == 10

    # Deleted file -> MISSING
    stored.unlink()
    missing = verify_file_integrity(
        layout.root,
        rel,
        expected_sha256=expected_sha,
        expected_byte_size=len(payload),
    )
    assert missing.status == IntegrityStatus.MISSING
