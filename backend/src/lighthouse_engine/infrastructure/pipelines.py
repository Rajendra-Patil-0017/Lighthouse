"""Sequential Polars pipeline execution engine reusing Part 3.3 transformations (Part 4.2)."""

from __future__ import annotations

import hashlib
import threading
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl

from lighthouse_engine.domain.connectors import CANONICAL_REPRESENTATION_VERSION
from lighthouse_engine.domain.identifiers import ArtifactId, ExecutionId
from lighthouse_engine.domain.pipelines import (
    MAX_PIPELINE_STEPS,
    PipelineExecutionProvenance,
    PipelineStepExecutionOutcome,
    PipelineStepId,
    PipelineVersionDefinition,
    validate_linear_pipeline_schema_chain,
)
from lighthouse_engine.domain.quality_contracts import QualityContractResult
from lighthouse_engine.domain.transformations import (
    TRANSFORMED_REPRESENTATION_VERSION,
    TransformationAuthorizationBinding,
    TransformationInputIdentity,
    TransformationLineageContract,
    TransformationOperationId,
    TransformationSchema,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    InvalidInputError,
    LighthouseError,
    PipelineCancelledError,
    StateConflictError,
)
from lighthouse_engine.infrastructure.quality_contracts import (
    QualityContractV2Evaluation,
    evaluate_quality_contract,
    evaluate_quality_contract_v2,
    evaluate_source_duplicates,
)
from lighthouse_engine.infrastructure.transformations import (
    DEFAULT_MAX_CELLS,
    DEFAULT_MAX_COLUMNS,
    DEFAULT_MAX_DECODED_UTF8_BYTES,
    DEFAULT_MAX_INLINE_LINEAGE_ROWS,
    DEFAULT_MAX_LINEAGE_BYTES,
    DEFAULT_MAX_ROWS,
    DuplicateLineageEvidence,
    execute_transformation,
    write_and_verify_sidecar_lineage_parquet,
    write_and_verify_typed_parquet,
)


@dataclass(frozen=True, slots=True)
class PipelineStepDuplicateLineage:
    """In-memory duplicate-step lineage data ready for bounded sidecar verification."""

    step_index: int
    step_id: PipelineStepId
    input_frame: pl.DataFrame
    output_frame: pl.DataFrame
    lineage_contract: TransformationLineageContract
    evidence: DuplicateLineageEvidence


@dataclass(frozen=True, slots=True)
class StagedEvidenceFile:
    """Verified staged Part 5.2 quarantine or lineage Parquet evidence file."""

    evidence_role: str
    staged_relpath: str
    byte_size: int
    sha256_hex: str


@dataclass(frozen=True, slots=True)
class PipelineEngineExecutionResult:
    """Complete verified output frame, schema, provenance, and duplicate lineage artifacts."""

    output_frame: pl.DataFrame
    output_schema: TransformationSchema
    provenance: PipelineExecutionProvenance
    step_outcomes: tuple[PipelineStepExecutionOutcome, ...]
    step_duplicate_lineages: tuple[PipelineStepDuplicateLineage, ...] = ()
    quality_contract_result: QualityContractResult | None = None
    quality_contract_v2_evaluation: QualityContractV2Evaluation | None = None


@dataclass(frozen=True, slots=True)
class StagedStepLineageFile:
    """Verified staged sidecar lineage Parquet file for one deduplication step."""

    step_index: int
    step_id: str
    staged_relpath: str
    byte_size: int
    sha256_hex: str


def _annotate_step_error(
    exc: LighthouseError,
    *,
    step_index: int,
    step_id: str,
    operation: str,
) -> LighthouseError:
    """Attach non-sensitive scalar step attribution to a step-level LighthouseError."""
    exc.context.setdefault("failed_step_index", step_index)
    exc.context.setdefault("failed_step_id", step_id)
    exc.context.setdefault("failed_operation", operation)
    exc.context.setdefault("completed_steps", step_index)
    return exc


def _derive_chained_step_identity(
    *,
    canonical_input: TransformationInputIdentity,
    step_index: int,
    prev_execution_identity_fp: str,
    current_schema_fp: str,
) -> TransformationInputIdentity:
    """Build deterministic transformed_tabular_v1 input identity for steps >= 1."""
    step_digest = hashlib.sha256(
        f"{prev_execution_identity_fp}:{step_index}:{current_schema_fp}".encode("ascii")
    ).hexdigest()
    return TransformationInputIdentity(
        dataset_id=canonical_input.dataset_id,
        input_artifact_id=ArtifactId(f"art_pstep_{step_digest[:16]}"),
        input_artifact_sha256=step_digest,
        input_representation_version=TRANSFORMED_REPRESENTATION_VERSION,
        input_schema_fingerprint=current_schema_fp,
        source_snapshot_id=canonical_input.source_snapshot_id,
        source_materialization_id=canonical_input.source_materialization_id,
        parent_transformation_execution_id=ExecutionId(f"pstep_{prev_execution_identity_fp[:16]}"),
    )


def execute_linear_pipeline(
    input_frame: pl.DataFrame,
    *,
    pipeline_version: PipelineVersionDefinition,
    input_schema: TransformationSchema,
    input_identity: TransformationInputIdentity,
    max_steps: int = MAX_PIPELINE_STEPS,
    max_rows: int = DEFAULT_MAX_ROWS,
    max_columns: int = DEFAULT_MAX_COLUMNS,
    max_cells: int = DEFAULT_MAX_CELLS,
    max_decoded_utf8_bytes: int = DEFAULT_MAX_DECODED_UTF8_BYTES,
    max_inline_lineage_rows: int = DEFAULT_MAX_INLINE_LINEAGE_ROWS,
    max_lineage_bytes: int = DEFAULT_MAX_LINEAGE_BYTES,
    cancel_event: threading.Event | None = None,
    step_fault_hook: Callable[[int, str], None] | None = None,
) -> PipelineEngineExecutionResult:
    """Execute validated pipeline steps strictly in order using Part 3.3 transformations."""
    if not isinstance(input_frame, pl.DataFrame):
        raise InvalidInputError("input_frame must be an eager Polars DataFrame.")
    if not isinstance(pipeline_version, PipelineVersionDefinition):
        raise InvalidInputError("pipeline_version must be a validated PipelineVersionDefinition.")
    if not isinstance(input_schema, TransformationSchema):
        raise InvalidInputError("input_schema must be a validated TransformationSchema.")
    if not isinstance(input_identity, TransformationInputIdentity):
        raise InvalidInputError("input_identity must be a validated TransformationInputIdentity.")

    if isinstance(max_steps, bool) or not (1 <= max_steps <= MAX_PIPELINE_STEPS):
        raise InvalidInputError(
            f"max_steps must be between 1 and {MAX_PIPELINE_STEPS}.",
            context={"field": "max_steps"},
        )
    if len(pipeline_version.steps) > max_steps:
        raise InvalidInputError(
            "Pipeline step count exceeds configured execution policy limit.",
            context={"max_steps": max_steps, "step_count": len(pipeline_version.steps)},
        )

    if input_schema.representation_version != CANONICAL_REPRESENTATION_VERSION:
        raise DataIntegrityError(
            "Pipeline execution requires canonical_v1 input schema.",
            context={"field": "input_schema"},
        )
    if input_identity.input_representation_version != CANONICAL_REPRESENTATION_VERSION:
        raise DataIntegrityError(
            "Pipeline input_identity must reference canonical_v1.",
            context={"field": "input_identity"},
        )
    if input_identity.input_schema_fingerprint != input_schema.schema_fingerprint():
        raise DataIntegrityError("input_identity schema_fingerprint disagrees with input_schema.")
    if (
        input_identity.source_snapshot_id is None
        or input_identity.source_materialization_id is None
    ):
        raise DataIntegrityError(
            "canonical_v1 pipeline input_identity requires source_snapshot_id and "
            "source_materialization_id."
        )

    compatibility = pipeline_version.validate_incoming_canonical_schema(input_schema)
    if not compatibility.is_compatible:
        first_reason = compatibility.issues[0].reason.value if compatibility.issues else "unknown"
        raise StateConflictError(
            "Incoming canonical schema does not match pipeline expected_input_schema.",
            context={
                "reason": first_reason,
                "issue_count": len(compatibility.issues),
                "expected_schema_fingerprint": compatibility.expected_schema_fingerprint,
                "actual_schema_fingerprint": compatibility.actual_schema_fingerprint,
            },
        )

    transitions = validate_linear_pipeline_schema_chain(input_schema, pipeline_version.steps)
    source_dup_eval = None
    is_v2_contract = pipeline_version.quality_contract.is_v2
    if is_v2_contract:
        source_dup_eval = evaluate_source_duplicates(
            input_frame,
            source_schema=input_schema,
            duplicate_handling=pipeline_version.quality_contract.duplicate_handling,
        )
        keep_mask = [not flag for flag in source_dup_eval.removed_duplicate_mask]
        current_frame = input_frame.filter(pl.Series("_lh_keep_source", keep_mask))
        current_row_ordinals: list[tuple[int, ...]] = [
            (ordinal,)
            for ordinal, keep in zip(source_dup_eval.source_ordinals, keep_mask, strict=True)
            if keep
        ]
        current_source_record_counts = [1] * current_frame.height
    else:
        current_frame = input_frame
        current_row_ordinals = [(i + 1,) for i in range(input_frame.height)]
        current_source_record_counts = [1] * input_frame.height

    current_schema = input_schema
    current_identity = input_identity
    outcomes: list[PipelineStepExecutionOutcome] = []
    duplicate_lineages: list[PipelineStepDuplicateLineage] = []
    prev_exec_fp: str | None = None

    for step, transition in zip(pipeline_version.steps, transitions, strict=True):
        if cancel_event is not None and cancel_event.is_set():
            raise PipelineCancelledError(
                "Pipeline execution was cancelled before step start.",
                context={
                    "failed_step_index": step.step_index,
                    "failed_step_id": step.step_id,
                    "failed_operation": str(step.configuration.operation),
                    "completed_steps": step.step_index,
                },
            )
        if callable(step_fault_hook):
            step_fault_hook(step.step_index, "before_step")

        if (
            current_schema.representation_version != transition.input_schema.representation_version
            or current_schema.schema_fingerprint() != transition.input_schema.schema_fingerprint()
        ):
            raise DataIntegrityError(
                "Actual step input schema does not match predicted previous step output.",
                context={
                    "failed_step_index": step.step_index,
                    "failed_step_id": step.step_id,
                    "failed_operation": str(step.configuration.operation),
                    "completed_steps": step.step_index,
                },
            )

        if step.step_index >= 1:
            assert prev_exec_fp is not None
            current_identity = _derive_chained_step_identity(
                canonical_input=input_identity,
                step_index=step.step_index,
                prev_execution_identity_fp=prev_exec_fp,
                current_schema_fp=current_schema.schema_fingerprint(),
            )

        binding = TransformationAuthorizationBinding.create(
            input_identity=current_identity,
            configuration=step.configuration,
            explicit_confirmation=True,
        )

        try:
            step_res = execute_transformation(
                current_frame,
                input_schema=current_schema,
                configuration=step.configuration,
                input_identity=current_identity,
                authorization_binding=binding,
                max_rows=max_rows,
                max_columns=max_columns,
                max_cells=max_cells,
                max_decoded_utf8_bytes=max_decoded_utf8_bytes,
                max_inline_lineage_rows=max_inline_lineage_rows,
                max_lineage_bytes=max_lineage_bytes,
            )
        except LighthouseError as exc:
            raise _annotate_step_error(
                exc,
                step_index=step.step_index,
                step_id=step.step_id,
                operation=str(step.configuration.operation),
            ) from exc

        if (
            step_res.output_schema.representation_version != TRANSFORMED_REPRESENTATION_VERSION
            or step_res.output_schema.schema_fingerprint()
            != transition.output_schema.schema_fingerprint()
        ):
            raise DataIntegrityError(
                "Executed step output schema disagrees with expected pipeline schema transition.",
                context={
                    "failed_step_index": step.step_index,
                    "failed_step_id": step.step_id,
                    "failed_operation": str(step.configuration.operation),
                    "completed_steps": step.step_index,
                },
            )

        if step.configuration.operation == TransformationOperationId.REMOVE_EXACT_DUPLICATES:
            evidence = step_res.duplicate_lineage_evidence
            if evidence is None:
                raise DataIntegrityError("Duplicate removal did not return complete row lineage.")
            retained_ordinals = [int(value) for value in evidence.retained_ordinals.to_list()]
            if len(current_source_record_counts) != current_frame.height:
                raise DataIntegrityError(
                    "Pipeline source record lineage no longer matches input rows."
                )
            output_index_by_input = [-1] * current_frame.height
            next_source_record_counts: list[int] = []
            next_row_ordinals: list[tuple[int, ...]] = []
            for output_idx, input_idx in enumerate(retained_ordinals):
                if not 0 <= input_idx < current_frame.height:
                    raise DataIntegrityError("Duplicate retained ordinal is outside step input.")
                output_index_by_input[input_idx] = output_idx
                next_source_record_counts.append(current_source_record_counts[input_idx])
                next_row_ordinals.append(current_row_ordinals[input_idx])
            for removed_idx_raw, survivor_idx_raw in evidence.removed_to_survivor.iter_rows():
                removed_idx = int(removed_idx_raw)
                survivor_idx = int(survivor_idx_raw)
                if not (
                    0 <= removed_idx < current_frame.height
                    and 0 <= survivor_idx < current_frame.height
                ):
                    raise DataIntegrityError("Duplicate lineage ordinal is outside step input.")
                survivor_output_idx = output_index_by_input[survivor_idx]
                if survivor_output_idx < 0:
                    raise DataIntegrityError("Duplicate survivor is absent from retained rows.")
                next_source_record_counts[survivor_output_idx] += current_source_record_counts[
                    removed_idx
                ]
                next_row_ordinals[survivor_output_idx] = (
                    next_row_ordinals[survivor_output_idx] + current_row_ordinals[removed_idx]
                )
            if sum(next_source_record_counts) != sum(current_source_record_counts):
                raise DataIntegrityError("Duplicate lineage does not conserve source records.")
            current_source_record_counts = next_source_record_counts
            current_row_ordinals = next_row_ordinals

        step_exec_fp = step_res.execution_identity.fingerprint()
        outcomes.append(
            PipelineStepExecutionOutcome(
                step_index=step.step_index,
                step_id=step.step_id,
                operation=step.configuration.operation,
                configuration_fingerprint=step.configuration.config_fingerprint(),
                execution_identity_fingerprint=step_exec_fp,
                input_representation_version=current_schema.representation_version,
                input_schema_fingerprint=current_schema.schema_fingerprint(),
                output_representation_version=step_res.output_schema.representation_version,
                output_schema_fingerprint=step_res.output_schema.schema_fingerprint(),
                disposition=step_res.disposition_summary,
                lineage=step_res.lineage_contract,
            )
        )
        if (
            step_res.duplicate_lineage_evidence is not None
            and step_res.lineage_contract.lineage_strategy == "bounded_sidecar_artifact"
        ):
            duplicate_lineages.append(
                PipelineStepDuplicateLineage(
                    step_index=step.step_index,
                    step_id=step.step_id,
                    input_frame=current_frame,
                    output_frame=step_res.transformed_frame,
                    lineage_contract=step_res.lineage_contract,
                    evidence=step_res.duplicate_lineage_evidence,
                )
            )

        current_frame = step_res.transformed_frame
        current_schema = step_res.output_schema
        prev_exec_fp = step_exec_fp

        if callable(step_fault_hook):
            step_fault_hook(step.step_index, "after_step")
        if cancel_event is not None and cancel_event.is_set():
            raise PipelineCancelledError(
                "Pipeline execution was cancelled before completion.",
                context={
                    "failed_step_index": step.step_index,
                    "failed_step_id": step.step_id,
                    "failed_operation": str(step.configuration.operation),
                    "completed_steps": step.step_index + 1,
                },
            )

    expected_out_schema = transitions[-1].output_schema
    if current_schema.schema_fingerprint() != expected_out_schema.schema_fingerprint():
        raise DataIntegrityError("Final pipeline output schema disagrees with version prediction.")

    quality_contract_v2_eval: QualityContractV2Evaluation | None = None
    if is_v2_contract:
        assert source_dup_eval is not None
        quality_contract_v2_eval = evaluate_quality_contract_v2(
            current_frame,
            output_schema=current_schema,
            configuration=pipeline_version.quality_contract,
            total_source_records=input_frame.height,
            source_duplicate_evaluation=source_dup_eval,
            output_row_source_ordinals=current_row_ordinals,
            source_frame=input_frame,
        )
        quality_contract_result: QualityContractResult | None = quality_contract_v2_eval.result
    else:
        quality_contract_result = (
            evaluate_quality_contract(
                current_frame,
                schema=current_schema,
                configuration=pipeline_version.quality_contract,
                total_source_records=input_frame.height,
                source_record_counts=current_source_record_counts,
            )
            if pipeline_version.quality_contract.rules
            else None
        )

    provenance = PipelineExecutionProvenance(
        pipeline_id=pipeline_version.pipeline_id,
        version_id=pipeline_version.version_id,
        version_number=pipeline_version.version_number,
        definition_fingerprint=pipeline_version.definition_fingerprint(),
        dataset_id=input_identity.dataset_id,
        source_snapshot_id=input_identity.source_snapshot_id,
        source_materialization_id=input_identity.source_materialization_id,
        input_artifact_id=input_identity.input_artifact_id,
        input_artifact_sha256=input_identity.input_artifact_sha256,
        input_representation_version=CANONICAL_REPRESENTATION_VERSION,
        input_schema_fingerprint=input_schema.schema_fingerprint(),
        output_representation_version=TRANSFORMED_REPRESENTATION_VERSION,
        output_schema=current_schema,
        output_schema_fingerprint=current_schema.schema_fingerprint(),
        completed_step_count=len(outcomes),
        step_outcomes=tuple(outcomes),
    )

    return PipelineEngineExecutionResult(
        output_frame=current_frame,
        output_schema=current_schema,
        provenance=provenance,
        step_outcomes=tuple(outcomes),
        step_duplicate_lineages=tuple(duplicate_lineages),
        quality_contract_result=quality_contract_result,
        quality_contract_v2_evaluation=quality_contract_v2_eval,
    )


def write_pipeline_outputs_in_staging(
    result: PipelineEngineExecutionResult,
    *,
    staging_dir: Path,
    output_parquet_path: Path,
    max_output_parquet_bytes: int,
    max_lineage_parquet_bytes: int,
) -> tuple[int, str, tuple[StagedStepLineageFile, ...]]:
    """Persist and verify final transformed Parquet and any sidecar step lineage files."""
    out_size, out_sha = write_and_verify_typed_parquet(
        expected_frame=result.output_frame,
        expected_schema=result.output_schema,
        output_parquet_path=output_parquet_path,
        max_output_parquet_bytes=max_output_parquet_bytes,
    )

    staged_sidecars: list[StagedStepLineageFile] = []
    for dup in result.step_duplicate_lineages:
        rel_name = f"step_{dup.step_index}_lineage.parquet"
        sidecar_path = staging_dir / rel_name
        lin_size, lin_sha = write_and_verify_sidecar_lineage_parquet(
            input_frame=dup.input_frame,
            output_frame=dup.output_frame,
            lineage_contract=dup.lineage_contract,
            evidence=dup.evidence,
            lineage_parquet_path=sidecar_path,
            max_lineage_parquet_bytes=max_lineage_parquet_bytes,
        )
        staged_sidecars.append(
            StagedStepLineageFile(
                step_index=dup.step_index,
                step_id=dup.step_id,
                staged_relpath=rel_name,
                byte_size=lin_size,
                sha256_hex=lin_sha,
            )
        )

    return out_size, out_sha, tuple(staged_sidecars)


def write_pipeline_v2_evidence_in_staging(
    v2_eval: QualityContractV2Evaluation,
    *,
    staging_dir: Path,
    max_evidence_parquet_bytes: int,
) -> tuple[StagedEvidenceFile, ...]:
    """Write and verify staged Part 5.2 quarantine, disposition, and duplicate lineage Parquet."""
    specs = (
        ("quarantine", "quarantine.parquet", v2_eval.quarantine_frame),
        ("disposition_lineage", "disposition_lineage.parquet", v2_eval.disposition_lineage_frame),
        ("duplicate_lineage", "duplicate_lineage.parquet", v2_eval.duplicate_lineage_frame),
    )
    staged: list[StagedEvidenceFile] = []
    for role, rel_name, frame in specs:
        target = staging_dir / rel_name
        frame.write_parquet(target, compression="zstd", use_pyarrow=False)
        hasher = hashlib.sha256()
        size_bytes = 0
        with target.open("rb") as handle:
            while chunk := handle.read(65536):
                hasher.update(chunk)
                size_bytes += len(chunk)
        sha256_hex = hasher.hexdigest()
        if size_bytes > max_evidence_parquet_bytes:
            target.unlink(missing_ok=True)
            raise DataIntegrityError(
                f"Staged {role} evidence Parquet exceeds configured byte limit."
            )
        staged.append(
            StagedEvidenceFile(
                evidence_role=role,
                staged_relpath=rel_name,
                byte_size=size_bytes,
                sha256_hex=sha256_hex,
            )
        )
    return tuple(staged)


_ = Any  # keeps typing parity if extended
