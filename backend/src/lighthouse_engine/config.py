"""Explicit local-first application configuration, ingestion policy, and workspace ownership."""

from __future__ import annotations

import os
import platform
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

from lighthouse_engine.errors import InvalidConfigurationError

DEFAULT_ALLOWED_HOSTS: tuple[str, ...] = ("127.0.0.1", "localhost", "[::1]", "::1")
DEFAULT_TRUSTED_ORIGINS: tuple[str, ...] = ("http://127.0.0.1:5173",)
CORS_ORIGIN_RE = re.compile(r"^https?://[A-Za-z0-9.\-:[\]]+$")

OWNED_SUBDIRECTORIES: tuple[str, ...] = (
    "metadata",
    "snapshots",
    "outputs",
    "quarantine",
    "staging",
    "orphan_artifacts",
    "cache",
    "logs",
)

ALLOWED_ENVIRONMENTS: frozenset[str] = frozenset({"local", "test"})


def validate_exact_origin(origin: str, *, field_name: str = "origin") -> str:
    """Validate an explicit scheme://host[:port] origin without wildcards, null, or paths."""
    if not isinstance(origin, str) or not origin or "*" in origin:
        raise InvalidConfigurationError(
            f"Invalid {field_name} configuration.",
            context={"field": field_name},
        )
    if any(ch.isspace() for ch in origin) or not CORS_ORIGIN_RE.fullmatch(origin):
        raise InvalidConfigurationError(
            f"Invalid {field_name} format.",
            context={"field": field_name},
        )
    parsed = urlsplit(origin)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.netloc
        or parsed.path
        or parsed.query
        or parsed.fragment
        or parsed.username is not None
        or parsed.password is not None
    ):
        raise InvalidConfigurationError(
            f"Invalid {field_name} components.",
            context={"field": field_name},
        )
    return origin


@dataclass(frozen=True, slots=True)
class IngestionPolicy:
    """Validated bounded operational policy for secure Part 2.1 source file acceptance."""

    allowed_extensions: tuple[str, ...] = ("csv", "xlsx")
    max_source_bytes: int = 26_214_400
    stream_chunk_bytes: int = 262_144
    max_concurrent_ingestions: int = 1
    max_upload_seconds: float = 120.0
    idle_chunk_seconds: float = 15.0
    max_metadata_header_bytes: int = 2_048
    max_filename_utf8_bytes: int = 255
    min_free_disk_headroom_bytes: int = 536_870_912
    max_xlsx_entries: int = 2_048
    max_xlsx_uncompressed_bytes: int = 209_715_200
    max_xlsx_member_uncompressed_bytes: int = 104_857_600
    max_xlsx_central_directory_bytes: int = 1_048_576
    max_xlsx_compression_ratio: float | None = 250.0
    min_ratio_check_bytes: int = 1_048_576
    max_xlsx_validation_seconds: float = 15.0
    max_xlsx_xml_bytes: int = 2_097_152

    def __post_init__(self) -> None:
        if not self.allowed_extensions:
            raise InvalidConfigurationError("allowed_extensions must not be empty.")
        normalized: list[str] = []
        for ext in self.allowed_extensions:
            cleaned = ext.lstrip(".").lower()
            if cleaned not in {"csv", "xlsx"}:
                raise InvalidConfigurationError(
                    "Unsupported extension in ingestion policy.",
                    context={"field": "allowed_extensions"},
                )
            if cleaned not in normalized:
                normalized.append(cleaned)
        object.__setattr__(self, "allowed_extensions", tuple(normalized))

        positive_ints = (
            ("max_source_bytes", self.max_source_bytes, 1),
            ("stream_chunk_bytes", self.stream_chunk_bytes, 1),
            ("max_concurrent_ingestions", self.max_concurrent_ingestions, 1),
            ("max_metadata_header_bytes", self.max_metadata_header_bytes, 64),
            ("max_filename_utf8_bytes", self.max_filename_utf8_bytes, 1),
            ("min_free_disk_headroom_bytes", self.min_free_disk_headroom_bytes, 0),
            ("max_xlsx_entries", self.max_xlsx_entries, 1),
            ("max_xlsx_uncompressed_bytes", self.max_xlsx_uncompressed_bytes, 1),
            ("max_xlsx_member_uncompressed_bytes", self.max_xlsx_member_uncompressed_bytes, 1),
            ("max_xlsx_central_directory_bytes", self.max_xlsx_central_directory_bytes, 64),
            ("min_ratio_check_bytes", self.min_ratio_check_bytes, 1),
            ("max_xlsx_xml_bytes", self.max_xlsx_xml_bytes, 128),
        )
        for name, val, min_val in positive_ints:
            if isinstance(val, bool) or not isinstance(val, int) or val < min_val:
                raise InvalidConfigurationError(
                    f"IngestionPolicy.{name} must be >= {min_val}.",
                    context={"field": name},
                )
        if self.max_xlsx_member_uncompressed_bytes > self.max_xlsx_uncompressed_bytes:
            raise InvalidConfigurationError(
                "max_xlsx_member_uncompressed_bytes cannot exceed max_xlsx_uncompressed_bytes."
            )
        if self.max_filename_utf8_bytes > 255:
            raise InvalidConfigurationError("max_filename_utf8_bytes cannot exceed 255.")
        if self.max_concurrent_ingestions != 1:
            raise InvalidConfigurationError(
                "max_concurrent_ingestions must remain 1 in local foundation mode."
            )

        for name, fval in (
            ("max_upload_seconds", self.max_upload_seconds),
            ("idle_chunk_seconds", self.idle_chunk_seconds),
            ("max_xlsx_validation_seconds", self.max_xlsx_validation_seconds),
        ):
            if isinstance(fval, bool) or float(fval) <= 0.0:
                raise InvalidConfigurationError(
                    f"IngestionPolicy.{name} must be positive.",
                    context={"field": name},
                )
        if self.max_xlsx_compression_ratio is not None and (
            isinstance(self.max_xlsx_compression_ratio, bool)
            or float(self.max_xlsx_compression_ratio) <= 0.0
        ):
            raise InvalidConfigurationError(
                "IngestionPolicy.max_xlsx_compression_ratio must be positive or None.",
                context={"field": "max_xlsx_compression_ratio"},
            )


@dataclass(frozen=True, slots=True)
class ConnectorResourcePolicy:
    """Validated provisional resource bounds for Part 2.2 CSV and XLSX connectors."""

    max_concurrent_materializations: int = 1
    worker_deadline_seconds: float = 120.0
    worker_kill_grace_seconds: float = 2.0
    max_rows: int = 250_000
    max_columns: int = 256
    max_cells: int = 5_000_000
    max_text_utf8_bytes: int = 262_144
    max_logical_record_bytes: int = 4_194_304
    max_parquet_bytes: int = 134_217_728
    max_worksheets_inspected: int = 128
    max_shared_strings: int = 2_000_000
    max_shared_string_table_bytes: int = 67_108_864
    max_sheet_row_index: int = 250_000
    max_sheet_col_index: int = 256
    batch_rows: int = 10_000
    polars_max_threads: int = 2
    max_diagnostics: int = 32
    max_header_bytes: int = 1_024
    max_worker_output_bytes: int = 524_288

    def __post_init__(self) -> None:
        if self.max_concurrent_materializations != 1:
            raise InvalidConfigurationError(
                "max_concurrent_materializations must remain 1 in local foundation mode."
            )
        int_checks = (
            ("max_rows", self.max_rows, 1),
            ("max_columns", self.max_columns, 1),
            ("max_cells", self.max_cells, 1),
            ("max_text_utf8_bytes", self.max_text_utf8_bytes, 1),
            ("max_logical_record_bytes", self.max_logical_record_bytes, 64),
            ("max_parquet_bytes", self.max_parquet_bytes, 1024),
            ("max_worksheets_inspected", self.max_worksheets_inspected, 1),
            ("max_shared_strings", self.max_shared_strings, 1),
            ("max_shared_string_table_bytes", self.max_shared_string_table_bytes, 1024),
            ("max_sheet_row_index", self.max_sheet_row_index, 1),
            ("max_sheet_col_index", self.max_sheet_col_index, 1),
            ("batch_rows", self.batch_rows, 1),
            ("polars_max_threads", self.polars_max_threads, 1),
            ("max_diagnostics", self.max_diagnostics, 1),
            ("max_header_bytes", self.max_header_bytes, 16),
            ("max_worker_output_bytes", self.max_worker_output_bytes, 1024),
        )
        for name, val, min_val in int_checks:
            if isinstance(val, bool) or not isinstance(val, int) or val < min_val:
                raise InvalidConfigurationError(
                    f"ConnectorResourcePolicy.{name} must be >= {min_val}.",
                    context={"field": name},
                )
        for name, fval in (
            ("worker_deadline_seconds", self.worker_deadline_seconds),
            ("worker_kill_grace_seconds", self.worker_kill_grace_seconds),
        ):
            if isinstance(fval, bool) or float(fval) <= 0.0:
                raise InvalidConfigurationError(
                    f"ConnectorResourcePolicy.{name} must be positive.",
                    context={"field": name},
                )


@dataclass(frozen=True, slots=True)
class PreviewResourcePolicy:
    """Validated provisional resource bounds for Part 2.3.2 bounded canonical previews."""

    default_rows_per_page: int = 50
    max_rows_per_page: int = 100
    default_columns: int = 20
    max_selected_columns: int = 50
    max_cells_per_preview: int = 5_000
    max_cell_utf8_bytes: int = 2_048
    max_response_bytes: int = 1_048_576
    max_concurrent_previews: int = 1
    preview_deadline_seconds: float = 15.0
    preview_kill_grace_seconds: float = 2.0
    polars_max_threads: int = 2
    max_offset: int = 10_000_000
    max_column_param_bytes: int = 1_024
    max_query_params_total: int = 64
    max_schema_columns: int = 256
    max_provenance_row_ranges: int = 250_000
    max_worker_output_bytes: int = 2_097_152

    def __post_init__(self) -> None:
        if self.max_concurrent_previews != 1:
            raise InvalidConfigurationError(
                "max_concurrent_previews must remain 1 in local foundation mode."
            )
        int_checks = (
            ("default_rows_per_page", self.default_rows_per_page, 1),
            ("max_rows_per_page", self.max_rows_per_page, 1),
            ("default_columns", self.default_columns, 1),
            ("max_selected_columns", self.max_selected_columns, 1),
            ("max_cells_per_preview", self.max_cells_per_preview, 1),
            ("max_cell_utf8_bytes", self.max_cell_utf8_bytes, 4),
            ("max_response_bytes", self.max_response_bytes, 512),
            ("polars_max_threads", self.polars_max_threads, 1),
            ("max_offset", self.max_offset, 0),
            ("max_column_param_bytes", self.max_column_param_bytes, 16),
            ("max_query_params_total", self.max_query_params_total, 4),
            ("max_schema_columns", self.max_schema_columns, 1),
            ("max_provenance_row_ranges", self.max_provenance_row_ranges, 1),
            ("max_worker_output_bytes", self.max_worker_output_bytes, 4_096),
        )
        for name, val, min_val in int_checks:
            if isinstance(val, bool) or not isinstance(val, int) or val < min_val:
                raise InvalidConfigurationError(
                    f"PreviewResourcePolicy.{name} must be >= {min_val}.",
                    context={"field": name},
                )
        if self.default_rows_per_page > self.max_rows_per_page:
            raise InvalidConfigurationError(
                "default_rows_per_page cannot exceed max_rows_per_page."
            )
        if self.default_columns > self.max_selected_columns:
            raise InvalidConfigurationError("default_columns cannot exceed max_selected_columns.")
        for name, fval in (
            ("preview_deadline_seconds", self.preview_deadline_seconds),
            ("preview_kill_grace_seconds", self.preview_kill_grace_seconds),
        ):
            if isinstance(fval, bool) or float(fval) <= 0.0:
                raise InvalidConfigurationError(
                    f"PreviewResourcePolicy.{name} must be positive.",
                    context={"field": name},
                )


@dataclass(frozen=True, slots=True)
class StructuralProfilingPolicy:
    """Validated resource bounds for internal full-dataset structural profiling."""

    max_parquet_bytes: int = 134_217_728
    max_rows: int = 250_000
    max_columns: int = 256
    max_cells: int = 5_000_000
    max_marker_entries: int = 32
    max_marker_utf8_bytes: int = 64
    max_diagnostics: int = 32
    max_serialized_result_bytes: int = 1_048_576
    polars_max_threads: int = 2

    def __post_init__(self) -> None:
        int_checks = (
            ("max_parquet_bytes", self.max_parquet_bytes, 1_024),
            ("max_rows", self.max_rows, 1),
            ("max_columns", self.max_columns, 1),
            ("max_cells", self.max_cells, 1),
            ("max_marker_entries", self.max_marker_entries, 1),
            ("max_marker_utf8_bytes", self.max_marker_utf8_bytes, 1),
            ("max_diagnostics", self.max_diagnostics, 1),
            ("max_serialized_result_bytes", self.max_serialized_result_bytes, 1_024),
            ("polars_max_threads", self.polars_max_threads, 1),
        )
        for name, val, min_val in int_checks:
            if isinstance(val, bool) or not isinstance(val, int) or val < min_val:
                raise InvalidConfigurationError(
                    f"StructuralProfilingPolicy.{name} must be >= {min_val}.",
                    context={"field": name},
                )
        if self.max_rows > 250_000:
            raise InvalidConfigurationError(
                "StructuralProfilingPolicy.max_rows cannot exceed canonical connector bounds.",
            )
        if self.max_columns > 256:
            raise InvalidConfigurationError(
                "StructuralProfilingPolicy.max_columns cannot exceed canonical connector bounds.",
            )
        if self.max_cells > 5_000_000:
            raise InvalidConfigurationError(
                "StructuralProfilingPolicy.max_cells cannot exceed canonical connector bounds.",
            )
        if self.max_parquet_bytes > 134_217_728:
            raise InvalidConfigurationError(
                "StructuralProfilingPolicy.max_parquet_bytes cannot exceed 128 MiB.",
            )


@dataclass(frozen=True, slots=True)
class ProductionProfilingPolicy:
    """Validated resource and execution bounds for supervised production profiling."""

    max_concurrent_profiles: int = 1
    worker_deadline_seconds: float = 120.0
    worker_kill_grace_seconds: float = 2.0
    polars_max_threads: int = 2
    max_decoded_string_bytes: int = 134_217_728
    max_profile_json_bytes: int = 1_048_576
    max_worker_request_bytes: int = 262_144
    max_worker_response_bytes: int = 1_573_288
    windows_process_memory_limit_bytes: int | None = 536_870_912
    max_history_limit: int = 100
    default_history_limit: int = 20

    def __post_init__(self) -> None:
        if self.max_concurrent_profiles != 1:
            raise InvalidConfigurationError(
                "max_concurrent_profiles must remain 1 in local foundation mode.",
            )
        int_checks = (
            ("polars_max_threads", self.polars_max_threads, 1),
            ("max_decoded_string_bytes", self.max_decoded_string_bytes, 1),
            ("max_profile_json_bytes", self.max_profile_json_bytes, 1_024),
            ("max_worker_request_bytes", self.max_worker_request_bytes, 1_024),
            ("max_worker_response_bytes", self.max_worker_response_bytes, 1_024),
            ("max_history_limit", self.max_history_limit, 1),
            ("default_history_limit", self.default_history_limit, 1),
        )
        for name, val, min_val in int_checks:
            if isinstance(val, bool) or not isinstance(val, int) or val < min_val:
                raise InvalidConfigurationError(
                    f"ProductionProfilingPolicy.{name} must be >= {min_val}.",
                    context={"field": name},
                )
        if self.default_history_limit > self.max_history_limit:
            raise InvalidConfigurationError(
                "default_history_limit cannot exceed max_history_limit.",
            )
        if self.windows_process_memory_limit_bytes is not None:
            memory_val = self.windows_process_memory_limit_bytes
            if (
                isinstance(memory_val, bool)
                or not isinstance(memory_val, int)
                or memory_val < 67_108_864
            ):
                raise InvalidConfigurationError(
                    "windows_process_memory_limit_bytes is below the supported minimum.",
                )
        for name, float_val in (
            ("worker_deadline_seconds", self.worker_deadline_seconds),
            ("worker_kill_grace_seconds", self.worker_kill_grace_seconds),
        ):
            if isinstance(float_val, bool) or float(float_val) <= 0.0:
                raise InvalidConfigurationError(
                    f"ProductionProfilingPolicy.{name} must be positive.",
                    context={"field": name},
                )


@dataclass(frozen=True, slots=True)
class DeletionPlanningPolicy:
    """Bounds and confirmation-token parameters for Part 2.4.1 deletion planning."""

    plan_version: str = "1"
    token_version: int = 1
    confirmation_token_ttl_seconds: int = 600
    max_dependency_records: int = 10_000
    max_public_warnings: int = 32
    max_public_blockers: int = 32
    max_confirmation_token_length: int = 512
    signing_secret_bytes: int = 32

    def __post_init__(self) -> None:
        if (
            not isinstance(self.plan_version, str)
            or not self.plan_version.strip()
            or len(self.plan_version) > 16
        ):
            raise InvalidConfigurationError(
                "DeletionPlanningPolicy.plan_version must be a non-empty string.",
                context={"field": "plan_version"},
            )
        int_checks = (
            ("token_version", self.token_version, 1, 10),
            (
                "confirmation_token_ttl_seconds",
                self.confirmation_token_ttl_seconds,
                1,
                86_400,
            ),
            ("max_dependency_records", self.max_dependency_records, 1, 1_000_000),
            ("max_public_warnings", self.max_public_warnings, 1, 256),
            ("max_public_blockers", self.max_public_blockers, 1, 256),
            ("max_confirmation_token_length", self.max_confirmation_token_length, 128, 2_048),
            ("signing_secret_bytes", self.signing_secret_bytes, 32, 128),
        )
        for name, val, min_val, max_val in int_checks:
            if isinstance(val, bool) or not isinstance(val, int) or not (min_val <= val <= max_val):
                raise InvalidConfigurationError(
                    f"DeletionPlanningPolicy.{name} must be between {min_val} and {max_val}.",
                    context={"field": name},
                )


@dataclass(frozen=True, slots=True)
class QualityAssessmentPolicy:
    """Explicit resource and pagination bounds for Part 3.2.3 production quality assessments."""

    max_concurrent_assessments: int = 1
    max_expectations: int = 128
    max_canonical_config_bytes: int = 262_144
    max_request_body_bytes: int = 524_288
    max_result_json_bytes: int = 8_388_608
    default_history_limit: int = 25
    max_history_limit: int = 100
    default_observation_limit: int = 50
    max_observation_limit: int = 100
    default_outcome_limit: int = 25
    max_outcome_limit: int = 100
    max_response_bytes: int = 1_048_576

    def __post_init__(self) -> None:
        if self.max_concurrent_assessments != 1:
            raise InvalidConfigurationError(
                "max_concurrent_assessments must remain 1 in local foundation mode.",
            )
        int_checks = (
            ("max_expectations", self.max_expectations, 1, 128),
            ("max_canonical_config_bytes", self.max_canonical_config_bytes, 1_024, 262_144),
            ("max_request_body_bytes", self.max_request_body_bytes, 1_024, 1_048_576),
            ("max_result_json_bytes", self.max_result_json_bytes, 65_536, 16_777_216),
            ("default_history_limit", self.default_history_limit, 1, 100),
            ("max_history_limit", self.max_history_limit, 1, 100),
            ("default_observation_limit", self.default_observation_limit, 1, 100),
            ("max_observation_limit", self.max_observation_limit, 1, 100),
            ("default_outcome_limit", self.default_outcome_limit, 1, 100),
            ("max_outcome_limit", self.max_outcome_limit, 1, 100),
            ("max_response_bytes", self.max_response_bytes, 4_096, 1_048_576),
        )
        for name, val, min_val, max_val in int_checks:
            if isinstance(val, bool) or not isinstance(val, int) or not (min_val <= val <= max_val):
                raise InvalidConfigurationError(
                    f"QualityAssessmentPolicy.{name} must be between {min_val} and {max_val}.",
                    context={"field": name},
                )
        if self.max_canonical_config_bytes > self.max_request_body_bytes:
            raise InvalidConfigurationError(
                "max_canonical_config_bytes cannot exceed max_request_body_bytes.",
            )
        if self.default_history_limit > self.max_history_limit:
            raise InvalidConfigurationError(
                "default_history_limit cannot exceed max_history_limit.",
            )
        if self.default_observation_limit > self.max_observation_limit:
            raise InvalidConfigurationError(
                "default_observation_limit cannot exceed max_observation_limit.",
            )
        if self.default_outcome_limit > self.max_outcome_limit:
            raise InvalidConfigurationError(
                "default_outcome_limit cannot exceed max_outcome_limit.",
            )


@dataclass(frozen=True, slots=True)
class TransformationPolicy:
    """Bounded worker, artifact, authorization, and pagination policy for Part 3.3.4."""

    max_concurrent_transformations: int = 1
    max_rows: int = 250_000
    max_columns: int = 256
    max_cells: int = 5_000_000
    max_decoded_utf8_bytes: int = 134_217_728
    max_output_parquet_bytes: int = 67_108_864
    max_inline_lineage_rows: int = 4_096
    max_lineage_bytes: int = 16_777_216
    max_lineage_parquet_bytes: int = 16_777_216
    max_canonical_config_bytes: int = 262_144
    max_request_body_bytes: int = 524_288
    worker_deadline_seconds: float = 30.0
    worker_kill_grace_seconds: float = 2.0
    windows_process_memory_limit_bytes: int | None = 1_073_741_824
    polars_max_threads: int = 2
    max_worker_output_bytes: int = 4_194_304
    authorization_ttl_seconds: int = 600
    token_version: int = 1
    max_confirmation_token_length: int = 2_048
    signing_secret_bytes: int = 32
    max_response_bytes: int = 1_048_576
    default_list_limit: int = 25
    max_list_limit: int = 100
    default_history_limit: int = 25
    max_history_limit: int = 100
    default_lineage_limit: int = 100
    max_lineage_limit: int = 500

    def __post_init__(self) -> None:
        if self.max_concurrent_transformations != 1:
            raise InvalidConfigurationError(
                "max_concurrent_transformations must remain 1 in local foundation mode.",
            )
        int_checks = (
            ("max_rows", self.max_rows, 1, 250_000),
            ("max_columns", self.max_columns, 1, 256),
            ("max_cells", self.max_cells, 1, 5_000_000),
            ("max_decoded_utf8_bytes", self.max_decoded_utf8_bytes, 1_024, 536_870_912),
            ("max_output_parquet_bytes", self.max_output_parquet_bytes, 1_024, 268_435_456),
            ("max_inline_lineage_rows", self.max_inline_lineage_rows, 1, 16_384),
            ("max_lineage_bytes", self.max_lineage_bytes, 1_024, 67_108_864),
            ("max_lineage_parquet_bytes", self.max_lineage_parquet_bytes, 1_024, 67_108_864),
            ("max_canonical_config_bytes", self.max_canonical_config_bytes, 1_024, 262_144),
            ("max_request_body_bytes", self.max_request_body_bytes, 1_024, 1_048_576),
            ("polars_max_threads", self.polars_max_threads, 1, 16),
            ("max_worker_output_bytes", self.max_worker_output_bytes, 4_096, 16_777_216),
            ("authorization_ttl_seconds", self.authorization_ttl_seconds, 1, 86_400),
            ("token_version", self.token_version, 1, 10),
            ("max_confirmation_token_length", self.max_confirmation_token_length, 128, 4_096),
            ("signing_secret_bytes", self.signing_secret_bytes, 32, 128),
            ("default_history_limit", self.default_history_limit, 1, 100),
            ("max_history_limit", self.max_history_limit, 1, 100),
            ("default_lineage_limit", self.default_lineage_limit, 1, 500),
            ("max_lineage_limit", self.max_lineage_limit, 1, 500),
            ("max_response_bytes", self.max_response_bytes, 4_096, 1_048_576),
        )
        for name, val, min_val, max_val in int_checks:
            if isinstance(val, bool) or not isinstance(val, int) or not (min_val <= val <= max_val):
                raise InvalidConfigurationError(
                    f"TransformationPolicy.{name} must be between {min_val} and {max_val}.",
                    context={"field": name},
                )
        for name, fval, min_f, max_f in (
            ("worker_deadline_seconds", self.worker_deadline_seconds, 0.1, 600.0),
            ("worker_kill_grace_seconds", self.worker_kill_grace_seconds, 0.1, 30.0),
        ):
            if (
                isinstance(fval, bool)
                or not isinstance(fval, (int, float))
                or not (min_f <= float(fval) <= max_f)
            ):
                raise InvalidConfigurationError(
                    f"TransformationPolicy.{name} must be between {min_f} and {max_f}.",
                    context={"field": name},
                )
        if self.windows_process_memory_limit_bytes is not None:
            wmem = self.windows_process_memory_limit_bytes
            if isinstance(wmem, bool) or not isinstance(wmem, int) or wmem < 1_048_576:
                raise InvalidConfigurationError(
                    "TransformationPolicy.windows_process_memory_limit_bytes must be >= 1 MiB."
                )
        if self.max_canonical_config_bytes > self.max_request_body_bytes:
            raise InvalidConfigurationError(
                "max_canonical_config_bytes cannot exceed max_request_body_bytes."
            )
        if self.default_history_limit > self.max_history_limit:
            raise InvalidConfigurationError(
                "default_history_limit cannot exceed max_history_limit."
            )
        if self.default_lineage_limit > self.max_lineage_limit:
            raise InvalidConfigurationError(
                "default_lineage_limit cannot exceed max_lineage_limit."
            )


@dataclass(frozen=True, slots=True)
class RecommendationPolicy:
    """Explicit bounds for Part 3.4 recommendation persistence and paginated APIs."""

    max_concurrent_operations: int = 1
    max_recommendations: int = 1_000
    max_request_body_bytes: int = 65_536
    max_result_json_bytes: int = 8_388_608
    default_history_limit: int = 25
    max_history_limit: int = 100
    default_item_limit: int = 50
    max_item_limit: int = 100
    max_response_bytes: int = 1_048_576

    def __post_init__(self) -> None:
        if self.max_concurrent_operations != 1:
            raise InvalidConfigurationError(
                "max_concurrent_operations must remain 1 in local foundation mode."
            )
        int_checks = (
            ("max_recommendations", self.max_recommendations, 1, 1_000),
            ("max_request_body_bytes", self.max_request_body_bytes, 1_024, 1_048_576),
            ("max_result_json_bytes", self.max_result_json_bytes, 65_536, 16_777_216),
            ("default_history_limit", self.default_history_limit, 1, 100),
            ("max_history_limit", self.max_history_limit, 1, 100),
            ("default_item_limit", self.default_item_limit, 1, 100),
            ("max_item_limit", self.max_item_limit, 1, 100),
            ("max_response_bytes", self.max_response_bytes, 4_096, 1_048_576),
        )
        for name, val, min_val, max_val in int_checks:
            if isinstance(val, bool) or not isinstance(val, int) or not (min_val <= val <= max_val):
                raise InvalidConfigurationError(
                    f"RecommendationPolicy.{name} must be between {min_val} and {max_val}.",
                    context={"field": name},
                )
        if self.default_history_limit > self.max_history_limit:
            raise InvalidConfigurationError(
                "default_history_limit cannot exceed max_history_limit."
            )
        if self.default_item_limit > self.max_item_limit:
            raise InvalidConfigurationError("default_item_limit cannot exceed max_item_limit.")


@dataclass(frozen=True, slots=True)
class PipelineExecutionPolicy:
    """Bounded worker, schema, and output resource policy for Part 4.2 pipeline runs."""

    max_concurrent_executions: int = 1
    max_steps: int = 32
    max_rows: int = 250_000
    max_columns: int = 256
    max_cells: int = 5_000_000
    max_decoded_utf8_bytes: int = 134_217_728
    max_output_parquet_bytes: int = 67_108_864
    max_inline_lineage_rows: int = 4_096
    max_lineage_bytes: int = 16_777_216
    max_lineage_parquet_bytes: int = 16_777_216
    worker_deadline_seconds: float = 60.0
    worker_kill_grace_seconds: float = 2.0
    windows_process_memory_limit_bytes: int | None = 1_073_741_824
    polars_max_threads: int = 2
    max_worker_output_bytes: int = 4_194_304
    authorization_ttl_seconds: int = 600
    token_version: int = 1
    max_confirmation_token_length: int = 2_048
    signing_secret_bytes: int = 32
    max_request_body_bytes: int = 524_288
    max_response_bytes: int = 1_048_576
    default_list_limit: int = 25
    max_list_limit: int = 100

    def __post_init__(self) -> None:
        if self.max_concurrent_executions != 1:
            raise InvalidConfigurationError(
                "max_concurrent_executions must remain 1 in local foundation mode.",
            )
        int_checks = (
            ("max_steps", self.max_steps, 1, 32),
            ("max_rows", self.max_rows, 1, 250_000),
            ("max_columns", self.max_columns, 1, 256),
            ("max_cells", self.max_cells, 1, 5_000_000),
            ("max_decoded_utf8_bytes", self.max_decoded_utf8_bytes, 1_024, 536_870_912),
            ("max_output_parquet_bytes", self.max_output_parquet_bytes, 1_024, 268_435_456),
            ("max_inline_lineage_rows", self.max_inline_lineage_rows, 1, 16_384),
            ("max_lineage_bytes", self.max_lineage_bytes, 1_024, 67_108_864),
            ("max_lineage_parquet_bytes", self.max_lineage_parquet_bytes, 1_024, 67_108_864),
            ("polars_max_threads", self.polars_max_threads, 1, 16),
            ("max_worker_output_bytes", self.max_worker_output_bytes, 4_096, 16_777_216),
            ("authorization_ttl_seconds", self.authorization_ttl_seconds, 1, 86_400),
            ("token_version", self.token_version, 1, 10),
            ("max_confirmation_token_length", self.max_confirmation_token_length, 128, 4_096),
            ("signing_secret_bytes", self.signing_secret_bytes, 32, 128),
            ("max_request_body_bytes", self.max_request_body_bytes, 1_024, 1_048_576),
            ("max_response_bytes", self.max_response_bytes, 4_096, 1_048_576),
            ("default_list_limit", self.default_list_limit, 1, 100),
            ("max_list_limit", self.max_list_limit, 1, 100),
        )
        for name, val, min_val, max_val in int_checks:
            if isinstance(val, bool) or not isinstance(val, int) or not (min_val <= val <= max_val):
                raise InvalidConfigurationError(
                    f"PipelineExecutionPolicy.{name} must be between {min_val} and {max_val}.",
                    context={"field": name},
                )
        for name, fval, min_f, max_f in (
            ("worker_deadline_seconds", self.worker_deadline_seconds, 0.1, 600.0),
            ("worker_kill_grace_seconds", self.worker_kill_grace_seconds, 0.1, 30.0),
        ):
            if (
                isinstance(fval, bool)
                or not isinstance(fval, (int, float))
                or not (min_f <= float(fval) <= max_f)
            ):
                raise InvalidConfigurationError(
                    f"PipelineExecutionPolicy.{name} must be between {min_f} and {max_f}.",
                    context={"field": name},
                )
        if self.windows_process_memory_limit_bytes is not None:
            wmem = self.windows_process_memory_limit_bytes
            if isinstance(wmem, bool) or not isinstance(wmem, int) or wmem < 1_048_576:
                raise InvalidConfigurationError(
                    "PipelineExecutionPolicy.windows_process_memory_limit_bytes must be >= 1 MiB."
                )
        if self.default_list_limit > self.max_list_limit:
            raise InvalidConfigurationError("default_list_limit cannot exceed max_list_limit.")


def default_workspace_root(
    *,
    system_name: str | None = None,
    env: Mapping[str, str] | None = None,
    home: Path | None = None,
) -> Path:
    """Return the platform-appropriate default user-data workspace path without creating it."""
    env_map = env if env is not None else os.environ
    sys_name = system_name or platform.system()
    user_home = home or Path.home()

    if sys_name == "Windows":
        local_app_data = env_map.get("LOCALAPPDATA")
        base = Path(local_app_data) if local_app_data else (user_home / "AppData" / "Local")
        return base / "Lighthouse"
    if sys_name == "Darwin":
        return user_home / "Library" / "Application Support" / "Lighthouse"

    xdg_data_home = env_map.get("XDG_DATA_HOME")
    base = Path(xdg_data_home) if xdg_data_home else (user_home / ".local" / "share")
    return base / "lighthouse"


@dataclass(frozen=True, slots=True)
class WorkspaceLayout:
    """Explicit application-owned subdirectories inside an isolated runtime workspace."""

    root: Path
    metadata_dir: Path
    snapshots_dir: Path
    outputs_dir: Path
    quarantine_dir: Path
    staging_dir: Path
    orphan_artifacts_dir: Path
    cache_dir: Path
    logs_dir: Path

    @classmethod
    def from_root(cls, root: Path) -> WorkspaceLayout:
        """Build directory layout paths from a validated workspace root."""
        return cls(
            root=root,
            metadata_dir=root / "metadata",
            snapshots_dir=root / "snapshots",
            outputs_dir=root / "outputs",
            quarantine_dir=root / "quarantine",
            staging_dir=root / "staging",
            orphan_artifacts_dir=root / "orphan_artifacts",
            cache_dir=root / "cache",
            logs_dir=root / "logs",
        )


@dataclass(frozen=True, slots=True)
class AppConfig:
    """Explicit runtime configuration without import-time filesystem side effects."""

    workspace_root: Path
    environment: str = "local"
    api_host: str = "127.0.0.1"
    api_port: int = 8000
    allowed_hosts: tuple[str, ...] = DEFAULT_ALLOWED_HOSTS
    cors_allowed_origins: tuple[str, ...] = ()
    trusted_origins: tuple[str, ...] = DEFAULT_TRUSTED_ORIGINS
    ingestion_policy: IngestionPolicy = field(default_factory=IngestionPolicy)
    connector_policy: ConnectorResourcePolicy = field(default_factory=ConnectorResourcePolicy)
    preview_policy: PreviewResourcePolicy = field(default_factory=PreviewResourcePolicy)
    deletion_policy: DeletionPlanningPolicy = field(default_factory=DeletionPlanningPolicy)
    profiling_policy: StructuralProfilingPolicy = field(default_factory=StructuralProfilingPolicy)
    production_profiling_policy: ProductionProfilingPolicy = field(
        default_factory=ProductionProfilingPolicy
    )
    quality_assessment_policy: QualityAssessmentPolicy = field(
        default_factory=QualityAssessmentPolicy
    )
    transformation_policy: TransformationPolicy = field(default_factory=TransformationPolicy)
    recommendation_policy: RecommendationPolicy = field(default_factory=RecommendationPolicy)
    pipeline_policy: PipelineExecutionPolicy = field(default_factory=PipelineExecutionPolicy)

    def __post_init__(self) -> None:
        if not isinstance(self.workspace_root, Path):
            raise InvalidConfigurationError("workspace_root must be a pathlib.Path.")
        if not self.workspace_root.is_absolute():
            raise InvalidConfigurationError("workspace_root must be an absolute path.")
        if self.workspace_root.is_symlink() or self.workspace_root.is_junction():
            raise InvalidConfigurationError(
                "workspace_root must not be a symbolic link or junction."
            )
        resolved = self.workspace_root.resolve()
        if resolved.parent == resolved:
            raise InvalidConfigurationError("workspace_root cannot be a filesystem root.")
        object.__setattr__(self, "workspace_root", resolved)

        if self.environment not in ALLOWED_ENVIRONMENTS:
            raise InvalidConfigurationError(
                "Unsupported environment setting.",
                context={"environment": self.environment},
            )
        if not self.api_host or not self.api_host.strip():
            raise InvalidConfigurationError("api_host must be non-empty.")
        if isinstance(self.api_port, bool) or not (1 <= self.api_port <= 65535):
            raise InvalidConfigurationError("api_port must be between 1 and 65535.")
        if not self.allowed_hosts or any("*" in h or not h.strip() for h in self.allowed_hosts):
            raise InvalidConfigurationError(
                "allowed_hosts must contain explicit non-wildcard hosts."
            )
        for origin in self.cors_allowed_origins:
            validate_exact_origin(origin, field_name="cors_allowed_origins")
        for origin in self.trusted_origins:
            validate_exact_origin(origin, field_name="trusted_origins")

    @property
    def layout(self) -> WorkspaceLayout:
        """Return explicit workspace directory paths."""
        return WorkspaceLayout.from_root(self.workspace_root)

    @classmethod
    def from_env(
        cls,
        *,
        workspace_override: Path | str | None = None,
        environment: str = "local",
        allowed_hosts: tuple[str, ...] = DEFAULT_ALLOWED_HOSTS,
        cors_allowed_origins: tuple[str, ...] = (),
        trusted_origins: tuple[str, ...] = DEFAULT_TRUSTED_ORIGINS,
        ingestion_policy: IngestionPolicy | None = None,
        connector_policy: ConnectorResourcePolicy | None = None,
        preview_policy: PreviewResourcePolicy | None = None,
        deletion_policy: DeletionPlanningPolicy | None = None,
        profiling_policy: StructuralProfilingPolicy | None = None,
        production_profiling_policy: ProductionProfilingPolicy | None = None,
        quality_assessment_policy: QualityAssessmentPolicy | None = None,
        transformation_policy: TransformationPolicy | None = None,
        recommendation_policy: RecommendationPolicy | None = None,
        pipeline_policy: PipelineExecutionPolicy | None = None,
        env: Mapping[str, str] | None = None,
    ) -> AppConfig:
        """Construct configuration from explicit override, LIGHTHOUSE_WORKSPACE, or OS default."""
        env_map = env if env is not None else os.environ
        if workspace_override is not None:
            raw = os.fspath(workspace_override)
            if not str(raw).strip():
                raise InvalidConfigurationError("workspace_override must not be blank.")
            root = Path(raw)
        elif env_map.get("LIGHTHOUSE_WORKSPACE"):
            env_ws = env_map["LIGHTHOUSE_WORKSPACE"]
            if not env_ws.strip():
                raise InvalidConfigurationError("LIGHTHOUSE_WORKSPACE must not be blank.")
            root = Path(env_ws)
        else:
            root = default_workspace_root(env=env_map)

        return cls(
            workspace_root=root,
            environment=environment,
            allowed_hosts=allowed_hosts,
            cors_allowed_origins=cors_allowed_origins,
            trusted_origins=trusted_origins,
            ingestion_policy=ingestion_policy or IngestionPolicy(),
            connector_policy=connector_policy or ConnectorResourcePolicy(),
            preview_policy=preview_policy or PreviewResourcePolicy(),
            deletion_policy=deletion_policy or DeletionPlanningPolicy(),
            profiling_policy=profiling_policy or StructuralProfilingPolicy(),
            production_profiling_policy=(
                production_profiling_policy or ProductionProfilingPolicy()
            ),
            quality_assessment_policy=(quality_assessment_policy or QualityAssessmentPolicy()),
            transformation_policy=(transformation_policy or TransformationPolicy()),
            recommendation_policy=(recommendation_policy or RecommendationPolicy()),
            pipeline_policy=(pipeline_policy or PipelineExecutionPolicy()),
        )

    def initialize_workspace(self) -> WorkspaceLayout:
        """Explicitly create owned workspace directories only when invoked by the caller."""
        layout = self.layout
        if self.workspace_root.exists() and (
            self.workspace_root.is_symlink() or self.workspace_root.is_junction()
        ):
            raise InvalidConfigurationError("workspace_root cannot be a symlink or junction.")
        layout.root.mkdir(parents=True, exist_ok=True)
        for sub in OWNED_SUBDIRECTORIES:
            subdir = layout.root / sub
            if subdir.exists() and (subdir.is_symlink() or subdir.is_junction()):
                raise InvalidConfigurationError(
                    "Owned workspace subdirectory cannot be a symlink or junction.",
                    context={"subdirectory": sub},
                )
            subdir.mkdir(exist_ok=True)
        return layout
