"""Comprehensive tests for Part 5.2 — Quarantine and Duplicate Handling."""

from __future__ import annotations

import datetime as dt
import hashlib
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import polars as pl
import pytest
from alembic import command
from sqlalchemy import create_engine, text
from sqlalchemy.exc import IntegrityError

from lighthouse_engine.domain.connectors import CANONICAL_REPRESENTATION_VERSION
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    ExecutionId,
    MaterializationId,
    PipelineId,
    PipelineVersionId,
    SnapshotId,
)
from lighthouse_engine.domain.models import ContractSeverity
from lighthouse_engine.domain.pipelines import PipelineStepDefinition, PipelineVersionDefinition
from lighthouse_engine.domain.quality_contracts import (
    QUALITY_CONTRACT_SCHEMA_VERSION,
    QUALITY_CONTRACT_V2_SCHEMA_VERSION,
    QualityContractConfiguration,
    QualityContractPredicate,
    QualityContractRule,
    TimestampCanonicalizationPolicy,
    encode_canonical_field,
    encode_canonical_tuple,
)
from lighthouse_engine.domain.transformations import (
    TRANSFORMATION_CONFIGURATION_VERSION,
    TransformationColumnType,
    TransformationConfiguration,
    TransformationInputIdentity,
    TransformationLogicalType,
    TransformationSchema,
    TransformationSchemaColumn,
)
from lighthouse_engine.errors import DataIntegrityError, InvalidInputError
from lighthouse_engine.infrastructure.database import (
    ArtifactORM,
    ConnectorMaterializationORM,
    DatasetORM,
    PipelineAuthorizationConsumptionORM,
    PipelineExecutionEvidenceInput,
    PipelineExecutionEvidenceORM,
    PipelineORM,
    PipelineVersionORM,
    SourceSnapshotORM,
    assess_pipeline_execution_evidence_tx,
    build_alembic_config,
    commit_pipeline_execution_evidence_tx,
    create_session_factory,
    create_sqlite_engine,
    dispose_engine,
    list_pipeline_execution_evidence_tx,
    upgrade_database_to_head,
)
from lighthouse_engine.infrastructure.pipelines import (
    execute_linear_pipeline,
    write_pipeline_v2_evidence_in_staging,
)
from lighthouse_engine.infrastructure.quality_contracts import (
    evaluate_quality_contract_v2,
    evaluate_source_duplicates,
)
from lighthouse_engine.infrastructure.storage.artifacts import (
    ArtifactCategory,
    build_owned_artifact_relative_path,
)


def _str_schema(*names: str) -> TransformationSchema:
    return TransformationSchema(
        representation_version=CANONICAL_REPRESENTATION_VERSION,
        columns=tuple(
            TransformationSchemaColumn(
                position=idx,
                name=name,
                column_type=TransformationColumnType(logical_type=TransformationLogicalType.STRING),
            )
            for idx, name in enumerate(names)
        ),
    )


def _v2_contract(
    *,
    tolerance: str = "0",
    rules: list[dict[str, object]] | None = None,
    duplicate_handling: dict[str, object] | None = None,
) -> QualityContractConfiguration:
    payload: dict[str, object] = {
        "schema_version": QUALITY_CONTRACT_V2_SCHEMA_VERSION,
        "standard_tolerance_percent": tolerance,
        "rules": rules or [],
    }
    if duplicate_handling is not None:
        payload["duplicate_handling"] = duplicate_handling
    return QualityContractConfiguration.from_mapping(payload)


def _make_identity(dataset_id: str, schema: TransformationSchema) -> TransformationInputIdentity:
    return TransformationInputIdentity(
        dataset_id=DatasetId(dataset_id),
        input_artifact_id=ArtifactId("art_src_test_0001"),
        input_artifact_sha256="a" * 64,
        input_representation_version=CANONICAL_REPRESENTATION_VERSION,
        input_schema_fingerprint=schema.schema_fingerprint(),
        source_snapshot_id=SnapshotId("snap_test_0001"),
        source_materialization_id=MaterializationId("mat_test_0001"),
    )


# ---------------------------------------------------------------------------
# 1. v1 compatibility & v2 contract validation
# ---------------------------------------------------------------------------


def test_v1_fingerprint_preserved_and_rejects_v2_fields() -> None:
    rule = QualityContractRule(
        rule_id="r_id_not_null",
        column_name="id",
        severity=ContractSeverity.CRITICAL,
        predicate=QualityContractPredicate.NOT_NULL,
    )
    v1_cfg = QualityContractConfiguration(rules=(rule,))
    assert v1_cfg.schema_version == QUALITY_CONTRACT_SCHEMA_VERSION
    assert not v1_cfg.is_v2
    canonical = v1_cfg.to_canonical_dict()
    assert "standard_tolerance_percent" not in canonical
    assert "duplicate_handling" not in canonical

    with pytest.raises(InvalidInputError):
        QualityContractConfiguration.from_mapping(
            {
                "schema_version": QUALITY_CONTRACT_SCHEMA_VERSION,
                "rules": [],
                "duplicate_handling": {
                    "key_columns": ["id"],
                    "missing_identifier_policy": {"action": "accept"},
                    "exact_duplicate_disposition": "preserve",
                },
            }
        )


def test_v2_contract_validation_rules() -> None:
    # Requires explicit standard_tolerance_percent string.
    with pytest.raises(InvalidInputError):
        QualityContractConfiguration.from_mapping(
            {"schema_version": QUALITY_CONTRACT_V2_SCHEMA_VERSION, "rules": []}
        )
    with pytest.raises(InvalidInputError):
        QualityContractConfiguration.from_mapping(
            {
                "schema_version": QUALITY_CONTRACT_V2_SCHEMA_VERSION,
                "standard_tolerance_percent": 10,
                "rules": [],
            }
        )
    # missing_identifier_policy severity rules.
    with pytest.raises(InvalidInputError):
        _v2_contract(
            duplicate_handling={
                "key_columns": ["id"],
                "missing_identifier_policy": {"action": "accept", "severity": "STANDARD"},
                "exact_duplicate_disposition": "preserve",
            }
        )
    with pytest.raises(InvalidInputError):
        _v2_contract(
            duplicate_handling={
                "key_columns": ["id"],
                "missing_identifier_policy": {"action": "quarantine"},
                "exact_duplicate_disposition": "preserve",
            }
        )
    with pytest.raises(InvalidInputError):
        _v2_contract(
            duplicate_handling={
                "key_columns": ["id"],
                "missing_identifier_policy": {"action": "quarantine", "severity": "WARNING"},
                "exact_duplicate_disposition": "preserve",
            }
        )
    # Timestamp policy rejects explicit_zone when naive_timestamp_policy == reject.
    with pytest.raises(InvalidInputError):
        TimestampCanonicalizationPolicy(
            naive_timestamp_policy="reject",
            explicit_zone="UTC",
        )


# ---------------------------------------------------------------------------
# 2. Canonical key framing & timestamp canonicalization
# ---------------------------------------------------------------------------


def test_canonical_key_framing_distinguishes_types_and_scales() -> None:
    assert encode_canonical_field(None) != encode_canonical_field("")
    assert encode_canonical_field(True) != encode_canonical_field(1)
    assert encode_canonical_field(1) != encode_canonical_field("001")
    assert encode_canonical_field(1) != encode_canonical_field(Decimal("1.0"))
    assert encode_canonical_field(Decimal("1.0")) != encode_canonical_field(Decimal("1.00"))
    assert encode_canonical_field("a") != encode_canonical_field(" a ")
    assert encode_canonical_field(dt.date(2026, 1, 1)) != encode_canonical_field(
        dt.datetime(2026, 1, 1, 0, 0, tzinfo=dt.UTC),
        timestamp_policy=TimestampCanonicalizationPolicy(naive_timestamp_policy="reject"),
    )
    # Composite delimiter collision resistance.
    assert encode_canonical_tuple(("ab", "c")) != encode_canonical_tuple(("a", "bc"))

    # Unsupported float fails closed.
    with pytest.raises(DataIntegrityError):
        encode_canonical_field(1.5)


def test_timestamp_canonicalization_utc_and_naive_rejection() -> None:
    reject_pol = TimestampCanonicalizationPolicy(naive_timestamp_policy="reject")
    t_utc = dt.datetime(2026, 6, 1, 12, 0, tzinfo=dt.UTC)
    t_offset = dt.datetime(
        2026, 6, 1, 17, 30, tzinfo=dt.timezone(dt.timedelta(hours=5, minutes=30))
    )
    assert encode_canonical_field(t_utc, timestamp_policy=reject_pol) == encode_canonical_field(
        t_offset, timestamp_policy=reject_pol
    )
    with pytest.raises(DataIntegrityError):
        encode_canonical_field(dt.datetime(2026, 6, 1, 12, 0))
    with pytest.raises(DataIntegrityError):
        encode_canonical_field(dt.datetime(2026, 6, 1, 12, 0), timestamp_policy=reject_pol)


# ---------------------------------------------------------------------------
# 3. Missing identifiers, conflicting identifiers & exact duplicates
# ---------------------------------------------------------------------------


def test_missing_identifier_policies() -> None:
    schema = _str_schema("id", "val")
    frame = pl.DataFrame({"id": [None, "", "   ", "k1"], "val": ["a", "b", "c", "d"]})

    # Policy 1: accept
    cfg_accept = _v2_contract(
        tolerance="0",
        duplicate_handling={
            "key_columns": ["id"],
            "missing_identifier_policy": {"action": "accept"},
            "exact_duplicate_disposition": "preserve",
        },
    )
    dup_accept = evaluate_source_duplicates(
        frame, source_schema=schema, duplicate_handling=cfg_accept.duplicate_handling
    )
    res_accept = evaluate_quality_contract_v2(
        frame,
        output_schema=schema,
        configuration=cfg_accept,
        total_source_records=frame.height,
        source_duplicate_evaluation=dup_accept,
        source_frame=frame,
    )
    assert res_accept.result.publishable is True
    assert res_accept.result.accepted_source_records == 4
    assert res_accept.result.quarantined_source_records == 0

    # Policy 2: quarantine STANDARD with 75% tolerance (3/4 = 75% <= 75% passes)
    cfg_std = _v2_contract(
        tolerance="75",
        duplicate_handling={
            "key_columns": ["id"],
            "missing_identifier_policy": {"action": "quarantine", "severity": "STANDARD"},
            "exact_duplicate_disposition": "preserve",
        },
    )
    dup_std = evaluate_source_duplicates(
        frame, source_schema=schema, duplicate_handling=cfg_std.duplicate_handling
    )
    res_std = evaluate_quality_contract_v2(
        frame,
        output_schema=schema,
        configuration=cfg_std,
        total_source_records=frame.height,
        source_duplicate_evaluation=dup_std,
        source_frame=frame,
    )
    assert res_std.result.publishable is True
    assert res_std.result.standard_source_records == 3
    assert res_std.result.quarantined_source_records == 3
    assert res_std.result.accepted_source_records == 1

    # Policy 3: quarantine CRITICAL blocks publication
    cfg_crit = _v2_contract(
        tolerance="100",
        duplicate_handling={
            "key_columns": ["id"],
            "missing_identifier_policy": {"action": "quarantine", "severity": "CRITICAL"},
            "exact_duplicate_disposition": "preserve",
        },
    )
    dup_crit = evaluate_source_duplicates(
        frame, source_schema=schema, duplicate_handling=cfg_crit.duplicate_handling
    )
    res_crit = evaluate_quality_contract_v2(
        frame,
        output_schema=schema,
        configuration=cfg_crit,
        total_source_records=frame.height,
        source_duplicate_evaluation=dup_crit,
        source_frame=frame,
    )
    assert res_crit.result.publishable is False
    assert res_crit.result.critical_source_records == 3
    assert res_crit.result.quarantined_source_records == 3
    assert res_crit.result.accepted_source_records == 1


def test_conflicting_identifier_blocks_and_overrides_deduplicate() -> None:
    schema = _str_schema("id", "amount")
    frame = pl.DataFrame(
        {
            "id": ["k1", "k1", "k2", "k2", "k3"],
            "amount": ["10", "20", "5", "5", "99"],
        }
    )
    cfg = _v2_contract(
        tolerance="0",
        duplicate_handling={
            "key_columns": ["id"],
            "missing_identifier_policy": {"action": "quarantine", "severity": "CRITICAL"},
            "exact_duplicate_disposition": "deduplicate",
        },
    )
    dup = evaluate_source_duplicates(
        frame, source_schema=schema, duplicate_handling=cfg.duplicate_handling
    )
    # k1 rows (ordinals 1,2) conflict -> NOT removed as exact duplicates.
    assert dup.conflicting_identifier_mask == (True, True, False, False, False)
    # k2 rows (ordinals 3,4) are exact duplicates -> ordinal 3 survives, ordinal 4 removed.
    assert dup.removed_duplicate_mask == (False, False, False, True, False)
    assert dup.survivor_source_ordinals[3] == 3

    keep_mask = [not flag for flag in dup.removed_duplicate_mask]
    filtered = frame.filter(pl.Series("_keep", keep_mask))
    row_ords = [(i + 1,) for i, keep in enumerate(keep_mask) if keep]
    ev = evaluate_quality_contract_v2(
        filtered,
        output_schema=schema,
        configuration=cfg,
        total_source_records=frame.height,
        source_duplicate_evaluation=dup,
        output_row_source_ordinals=row_ords,
        source_frame=frame,
    )
    assert ev.result.publishable is False
    assert ev.result.critical_source_records == 2
    assert ev.result.quarantined_source_records == 2
    assert ev.result.removed_duplicate_source_records == 1
    assert ev.result.accepted_source_records == 2
    assert ev.result.rejected_source_records == 0
    # Raw key values must not appear in persisted group_ids.
    gids = [g for g in ev.disposition_lineage_frame["key_group_id"].to_list() if g is not None]
    assert gids
    assert all("k1" not in g and "k2" not in g and len(g) == 64 for g in gids)


# ---------------------------------------------------------------------------
# 4. Tolerance boundaries, overlapping rules, and DF-T015
# ---------------------------------------------------------------------------


def test_tolerance_boundary_overlapping_rules_and_df_t015() -> None:
    schema = _str_schema("a", "b", "c")
    # Row 1: fails both s1 and s2 (counted ONCE toward Standard tolerance!)
    # Row 2: fails both c1 and s1 (Critical takes precedence; NOT counted in Standard!)
    # Row 3: passes all
    # Row 4: passes all
    frame = pl.DataFrame(
        {
            "a": [None, "ok", "ok", "ok"],
            "b": [None, None, "ok", "ok"],
            "c": ["ok", None, "ok", "ok"],
        }
    )
    rules = [
        {
            "rule_id": "s1",
            "column_name": "a",
            "severity": "STANDARD",
            "predicate": "not_null",
        },
        {
            "rule_id": "s2",
            "column_name": "b",
            "severity": "STANDARD",
            "predicate": "not_null",
        },
        {
            "rule_id": "c1",
            "column_name": "c",
            "severity": "CRITICAL",
            "predicate": "not_null",
        },
    ]
    cfg = _v2_contract(tolerance="25", rules=rules)
    dup = evaluate_source_duplicates(frame, source_schema=schema, duplicate_handling=None)
    ev = evaluate_quality_contract_v2(
        frame,
        output_schema=schema,
        configuration=cfg,
        total_source_records=4,
        source_duplicate_evaluation=dup,
        source_frame=frame,
    )
    assert ev.result.standard_source_records == 1
    assert ev.result.critical_source_records == 1
    assert ev.result.quarantined_source_records == 1
    assert ev.result.rejected_source_records == 1
    assert ev.result.accepted_source_records == 2
    assert ev.result.publishable is False

    # DF-T015: 100% tolerance with 0 accepted rows must block publication.
    all_bad = pl.DataFrame({"a": [None, None]}, schema={"a": pl.String})
    s_one = _str_schema("a")
    cfg_100 = _v2_contract(
        tolerance="100",
        rules=[
            {
                "rule_id": "s_all",
                "column_name": "a",
                "severity": "STANDARD",
                "predicate": "not_null",
            }
        ],
    )
    dup_bad = evaluate_source_duplicates(all_bad, source_schema=s_one, duplicate_handling=None)
    ev_bad = evaluate_quality_contract_v2(
        all_bad,
        output_schema=s_one,
        configuration=cfg_100,
        total_source_records=2,
        source_duplicate_evaluation=dup_bad,
        source_frame=all_bad,
    )
    assert ev_bad.result.standard_source_records == 2
    assert ev_bad.result.quarantined_source_records == 2
    assert ev_bad.result.accepted_source_records == 0
    assert ev_bad.result.publishable is False


# ---------------------------------------------------------------------------
# 5. End-to-end pipeline engine v2 execution + staged evidence parquet
# ---------------------------------------------------------------------------


def test_execute_linear_pipeline_v2_pre_transform_dedup_and_evidence(tmp_path: Path) -> None:
    schema = _str_schema("id", "name")
    frame = pl.DataFrame(
        {
            "id": ["1", "1", "2"],
            "name": ["  Alice  ", "  Alice  ", "  Bob  "],
        }
    )
    cfg = _v2_contract(
        tolerance="0",
        duplicate_handling={
            "key_columns": ["id"],
            "missing_identifier_policy": {"action": "quarantine", "severity": "CRITICAL"},
            "exact_duplicate_disposition": "deduplicate",
        },
        rules=[
            {
                "rule_id": "name_ok",
                "column_name": "name",
                "severity": "CRITICAL",
                "predicate": "not_null",
            }
        ],
    )
    trim_cfg = TransformationConfiguration.from_mapping(
        {
            "config_version": TRANSFORMATION_CONFIGURATION_VERSION,
            "operation": "trim_whitespace",
            "parameters": {"columns": ["name"], "mode": "both"},
        }
    )
    pv = PipelineVersionDefinition(
        pipeline_id=PipelineId("pip_v2_test_0001"),
        version_id=PipelineVersionId("pipv_v2_test_0001"),
        version_number=1,
        expected_input_schema=schema,
        steps=(
            PipelineStepDefinition(
                step_index=0,
                step_id="step_trim",
                configuration=trim_cfg,
            ),
        ),
        created_at_utc=dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        quality_contract=cfg,
    )
    res = execute_linear_pipeline(
        frame,
        pipeline_version=pv,
        input_schema=schema,
        input_identity=_make_identity("ds_v2_test_0001", schema),
    )
    assert res.quality_contract_v2_evaluation is not None
    v2_res = res.quality_contract_v2_evaluation.result
    assert v2_res.publishable is True
    assert v2_res.total_source_records == 3
    assert v2_res.removed_duplicate_source_records == 1
    assert v2_res.accepted_source_records == 2
    assert res.output_frame["name"].to_list() == ["Alice", "Bob"]

    staged = write_pipeline_v2_evidence_in_staging(
        res.quality_contract_v2_evaluation,
        staging_dir=tmp_path,
        max_evidence_parquet_bytes=10 * 1024 * 1024,
    )
    assert {item.evidence_role for item in staged} == {
        "quarantine",
        "disposition_lineage",
        "duplicate_lineage",
    }
    for item in staged:
        p = tmp_path / item.staged_relpath
        assert p.exists()
        assert hashlib.sha256(p.read_bytes()).hexdigest() == item.sha256_hex


# ---------------------------------------------------------------------------
# 6. Database migration f3a4b5c6d7e8, composite FK, triggers & repository
# ---------------------------------------------------------------------------


def _seed_auth_row(sf, *, ds_id: str, exec_id: str, nonce_hex: str) -> None:
    now = dt.datetime.now(dt.UTC)
    with sf() as session:
        session.add(
            DatasetORM(
                id=ds_id,
                name="test_ds",
                created_at_utc=now,
                updated_at_utc=now,
            )
        )
        session.flush()
        src_art_id = f"art_src_{uuid4().hex[:16]}"
        der_art_id = f"art_der_{uuid4().hex[:16]}"
        session.add(
            ArtifactORM(
                id=src_art_id,
                dataset_id=ds_id,
                category=ArtifactCategory.SOURCE_SNAPSHOT.value,
                relative_path=f"sources/{ds_id}/{src_art_id}.csv",
                sha256_hex="1" * 64,
                byte_size=10,
                created_at_utc=now,
            )
        )
        session.add(
            ArtifactORM(
                id=der_art_id,
                dataset_id=ds_id,
                category=ArtifactCategory.CANONICAL_DATASET.value,
                relative_path=f"canonical/{ds_id}/{der_art_id}.parquet",
                sha256_hex="2" * 64,
                byte_size=20,
                created_at_utc=now,
            )
        )
        session.flush()
        snap_id = f"snap_{uuid4().hex[:16]}"
        session.add(
            SourceSnapshotORM(
                id=snap_id,
                dataset_id=ds_id,
                source_artifact_id=src_art_id,
                original_filename="test.csv",
                source_format="csv",
                sha256_hex="1" * 64,
                byte_size=10,
                created_at_utc=now,
            )
        )
        session.flush()
        mat_id = f"mat_{uuid4().hex[:16]}"
        session.add(
            ConnectorMaterializationORM(
                id=mat_id,
                dataset_id=ds_id,
                source_snapshot_id=snap_id,
                source_artifact_id=src_art_id,
                source_sha256_hex="1" * 64,
                derived_artifact_id=der_art_id,
                derived_sha256_hex="2" * 64,
                derived_byte_size=20,
                connector_version="1",
                canonical_version="canonical_v1",
                source_format="csv",
                config_fingerprint="3" * 64,
                config_json="{}",
                schema_fingerprint="4" * 64,
                schema_json="{}",
                provenance_json="{}",
                diagnostics_json="{}",
                row_count=3,
                column_count=1,
                status="succeeded",
                created_at_utc=now,
                completed_at_utc=now,
            )
        )
        pip_id = f"pip_{uuid4().hex[:16]}"
        pipv_id = f"pipv_{uuid4().hex[:16]}"
        session.add(
            PipelineORM(
                id=pip_id,
                name="p",
                description="",
                schema_version="pipeline_definition_v1",
                created_at_utc=now,
                updated_at_utc=now,
            )
        )
        session.flush()
        session.add(
            PipelineVersionORM(
                id=pipv_id,
                pipeline_id=pip_id,
                version_number=1,
                schema_version="pipeline_version_v1",
                approval_status="draft",
                step_count=1,
                expected_input_schema_fingerprint="4" * 64,
                expected_input_schema_json="{}",
                predicted_output_schema_fingerprint="5" * 64,
                predicted_output_schema_json="{}",
                steps_json="[]",
                definition_fingerprint="6" * 64,
                canonical_version_json="{}",
                notes="",
                created_at_utc=now,
            )
        )
        session.flush()
        session.add(
            PipelineAuthorizationConsumptionORM(
                auth_nonce_sha256=nonce_hex,
                auth_token_sha256="7" * 64,
                pipeline_id=pip_id,
                version_id=pipv_id,
                version_number=1,
                definition_fingerprint="6" * 64,
                dataset_id=ds_id,
                source_snapshot_id=snap_id,
                materialization_id=mat_id,
                input_artifact_id=der_art_id,
                input_artifact_sha256="2" * 64,
                input_schema_fingerprint="4" * 64,
                output_schema_fingerprint="5" * 64,
                consumed_at_utc=now,
                execution_status="started",
                execution_id=exec_id,
            )
        )
        session.commit()


def test_evidence_migration_triggers_and_repository_lifecycle(tmp_path: Path) -> None:
    db_path = tmp_path / "ev_test.sqlite"
    upgrade_database_to_head(db_path)
    engine = create_sqlite_engine(db_path)
    sf = create_session_factory(engine)
    try:
        ds_id = "ds_ev_test_0001"
        exec_id = "pexec_ev_test_0001"
        nonce_hex = "a" * 64
        _seed_auth_row(sf, ds_id=ds_id, exec_id=exec_id, nonce_hex=nonce_hex)

        art_id = ArtifactId("art_q_0001")
        rel = build_owned_artifact_relative_path(
            ArtifactCategory.QUARANTINE,
            dataset_id=DatasetId(ds_id),
            artifact_id=art_id,
            extension="parquet",
            execution_id=ExecutionId(exec_id),
        ).as_posix()
        ev_input = PipelineExecutionEvidenceInput(
            evidence_id="ev_q_0001",
            artifact_id=art_id,
            evidence_role="quarantine",
            artifact_category=ArtifactCategory.QUARANTINE,
            relative_path=rel,
            sha256_hex="b" * 64,
            byte_size=123,
        )

        # Uncommitted before commit
        assert (
            assess_pipeline_execution_evidence_tx(
                sf,
                auth_nonce_sha256=nonce_hex,
                dataset_id=DatasetId(ds_id),
                execution_id=ExecutionId(exec_id),
                evidence=[ev_input],
            ).outcome
            == "uncommitted"
        )

        now = dt.datetime.now(dt.UTC)
        commit_pipeline_execution_evidence_tx(
            sf,
            auth_nonce_sha256=nonce_hex,
            dataset_id=DatasetId(ds_id),
            execution_id=ExecutionId(exec_id),
            evidence=[ev_input],
            committed_at_utc=now,
        )
        # Idempotent exact retry succeeds
        commit_pipeline_execution_evidence_tx(
            sf,
            auth_nonce_sha256=nonce_hex,
            dataset_id=DatasetId(ds_id),
            execution_id=ExecutionId(exec_id),
            evidence=[ev_input],
            committed_at_utc=now,
        )
        assert (
            assess_pipeline_execution_evidence_tx(
                sf,
                auth_nonce_sha256=nonce_hex,
                dataset_id=DatasetId(ds_id),
                execution_id=ExecutionId(exec_id),
                evidence=[ev_input],
            ).outcome
            == "committed"
        )
        rows = list_pipeline_execution_evidence_tx(sf, execution_id=ExecutionId(exec_id))
        assert len(rows) == 1
        assert rows[0].evidence_role == "quarantine"
        assert rows[0].artifact_category == ArtifactCategory.QUARANTINE

        # BEFORE UPDATE immutability trigger fires.
        with pytest.raises(IntegrityError):
            with sf() as session:
                session.execute(
                    text(
                        "UPDATE pipeline_execution_evidence "
                        "SET byte_size = 999 WHERE id = 'ev_q_0001'"
                    )
                )
                session.commit()

        # BEFORE INSERT trigger rejects mismatched checksum vs ArtifactORM.
        with pytest.raises(IntegrityError):
            with sf() as session:
                art2_id = "art_q_bad_0002"
                rel2 = build_owned_artifact_relative_path(
                    ArtifactCategory.QUARANTINE,
                    dataset_id=DatasetId(ds_id),
                    artifact_id=ArtifactId(art2_id),
                    extension="parquet",
                    execution_id=ExecutionId(exec_id),
                ).as_posix()
                session.add(
                    ArtifactORM(
                        id=art2_id,
                        dataset_id=ds_id,
                        category="quarantine",
                        relative_path=rel2,
                        sha256_hex="c" * 64,
                        byte_size=50,
                        created_at_utc=now,
                    )
                )
                session.flush()
                session.add(
                    PipelineExecutionEvidenceORM(
                        id="ev_q_bad_0002",
                        auth_nonce_sha256=nonce_hex,
                        execution_id=exec_id,
                        dataset_id=ds_id,
                        artifact_id=art2_id,
                        evidence_role="quarantine",
                        evidence_status="registered",
                        artifact_category="quarantine",
                        relative_path=rel2,
                        sha256_hex="d" * 64,  # mismatches artifact
                        byte_size=50,
                        created_at_utc=now,
                    )
                )
                session.commit()

        # Downgrade refuses while evidence rows exist.
        cfg = build_alembic_config(db_path)
        with pytest.raises(RuntimeError, match="Refusing to downgrade"):
            command.downgrade(cfg, "e2f3a4b5c6d7")
    finally:
        dispose_engine(engine)

    # Fresh empty database downgrades cleanly.
    empty_db = tmp_path / "empty_ev.sqlite"
    upgrade_database_to_head(empty_db)
    empty_cfg = build_alembic_config(empty_db)
    command.downgrade(empty_cfg, "e2f3a4b5c6d7")
    command.upgrade(empty_cfg, "head")
    check_engine = create_engine(f"sqlite:///{empty_db}")
    try:
        with check_engine.connect() as conn:
            rev = conn.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
        assert rev == "g4b5c6d7e8f9"
    finally:
        check_engine.dispose()
