"""Read-only dataset registry, snapshot/materialization history, and schema services."""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import dataclass
from typing import Any, Literal

from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.connectors import CONNECTOR_VERSION, ConnectorConfig
from lighthouse_engine.domain.deletion import DeletionOperationStatus
from lighthouse_engine.domain.identifiers import DatasetId, MaterializationId, SnapshotId
from lighthouse_engine.domain.metadata import (
    DEFAULT_SORT_ORDER,
    ArtifactIntegrityStatus,
    IntegrityVerificationLevel,
    ProcessingStatus,
    decode_pagination_cursor,
    encode_pagination_cursor,
    validate_page_limit,
    validate_sort_order,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    DeletionInProgressError,
    DeletionRecoveryBlockedError,
    InvalidInputError,
    ResourceNotFoundError,
    ServiceUnavailableError,
    StateConflictError,
)
from lighthouse_engine.infrastructure.database import (
    ConnectorMaterializationRecord,
    DbSessionFactory,
    MaterializationSummaryRow,
    get_active_deletion_for_dataset_tx,
    get_active_deletion_statuses_by_dataset_tx,
    get_dataset_detail_bundle_tx,
    get_materialization_detail_bundle_tx,
    get_snapshot_detail_bundle_tx,
    list_dataset_snapshots_page_tx,
    list_datasets_page_tx,
    list_snapshot_materializations_page_tx,
    lookup_committed_materialization_by_id_tx,
)
from lighthouse_engine.infrastructure.storage.artifacts import ArtifactCategory
from lighthouse_engine.infrastructure.storage.ingestion_store import (
    inspect_artifact_level1_presence,
)

MAX_PROVENANCE_ROW_RANGES = 256
MAX_DIAGNOSTIC_ITEMS = 32
MAX_PROVENANCE_COLUMNS = 256
MAX_FORMAT_ENTRIES_PER_COLUMN = 16


@dataclass(frozen=True, slots=True)
class DiagnosticItemView:
    """Validated safe diagnostic entry surfaced by metadata APIs."""

    code: str
    severity: Literal["error", "warning"]
    message: str
    row: int | None = None
    column: str | None = None
    cell_ref: str | None = None


@dataclass(frozen=True, slots=True)
class DiagnosticsSummaryView:
    """Bounded diagnostic list paired with total omitted count."""

    items: tuple[DiagnosticItemView, ...]
    omitted_count: int


@dataclass(frozen=True, slots=True)
class MaterializationSummaryView:
    """Compact materialization summary omitting large schema/provenance/config JSON."""

    materialization_id: str
    source_snapshot_id: str
    dataset_id: str
    status: Literal["succeeded", "failed"]
    processing_status: ProcessingStatus
    connector_version: str
    canonical_version: str
    source_format: str
    config_fingerprint: str
    schema_fingerprint: str | None
    derived_artifact_id: str | None
    derived_byte_size: int | None
    derived_sha256_hex: str | None
    row_count: int | None
    column_count: int | None
    error_code: str | None
    diagnostics: DiagnosticsSummaryView
    created_at_utc: dt.datetime
    completed_at_utc: dt.datetime
    integrity_status: ArtifactIntegrityStatus
    integrity_check_level: IntegrityVerificationLevel
    active_deletion_status: str | None = None


@dataclass(frozen=True, slots=True)
class SnapshotBriefView:
    """Compact source snapshot descriptor embedded in dataset summaries."""

    snapshot_id: str
    source_artifact_id: str
    original_filename: str
    source_format: str
    byte_size: int
    sha256_hex: str
    created_at_utc: dt.datetime


@dataclass(frozen=True, slots=True)
class LatestSuccessfulMaterializationRefView:
    """Explicitly identified newest successful materialization (not user-approved output)."""

    materialization_id: str
    source_snapshot_id: str
    derived_artifact_id: str
    row_count: int
    column_count: int
    derived_byte_size: int
    derived_sha256_hex: str
    connector_version: str
    canonical_version: str
    config_fingerprint: str
    schema_fingerprint: str
    created_at_utc: dt.datetime
    matches_latest_source: bool
    selection_basis: Literal["most_recent_successful_by_created_at_desc"]


@dataclass(frozen=True, slots=True)
class DatasetSummaryView:
    """Paginated dataset registry entry distinguishing latest source from historical success."""

    dataset_id: str
    name: str
    created_at_utc: dt.datetime
    updated_at_utc: dt.datetime
    snapshot_count: int
    successful_materialization_count: int
    latest_source_snapshot: SnapshotBriefView | None
    latest_source_processing_status: ProcessingStatus
    latest_source_attempt: MaterializationSummaryView | None
    latest_successful_materialization: LatestSuccessfulMaterializationRefView | None
    integrity_status: ArtifactIntegrityStatus
    integrity_check_level: IntegrityVerificationLevel
    active_deletion_status: str | None = None


@dataclass(frozen=True, slots=True)
class DatasetRegistryPageView:
    """Paginated dataset registry response."""

    items: tuple[DatasetSummaryView, ...]
    limit: int
    sort: Literal["created_desc"]
    has_more: bool
    next_cursor: str | None


@dataclass(frozen=True, slots=True)
class DatasetDetailView:
    """Detailed dataset overview with Level 1 storage presence verification."""

    dataset_id: str
    name: str
    created_at_utc: dt.datetime
    updated_at_utc: dt.datetime
    snapshot_count: int
    successful_materialization_count: int
    latest_source_snapshot: SnapshotBriefView | None
    latest_source_processing_status: ProcessingStatus
    latest_source_integrity_status: ArtifactIntegrityStatus
    latest_source_integrity_level: IntegrityVerificationLevel
    latest_source_attempt: MaterializationSummaryView | None
    latest_successful_materialization: LatestSuccessfulMaterializationRefView | None
    latest_successful_integrity_status: ArtifactIntegrityStatus
    latest_successful_integrity_level: IntegrityVerificationLevel
    active_deletion_status: str | None = None


@dataclass(frozen=True, slots=True)
class SnapshotHistoryItemView:
    """Source snapshot entry in paginated dataset snapshot history."""

    snapshot_id: str
    dataset_id: str
    source_artifact_id: str
    original_filename: str
    source_format: str
    byte_size: int
    sha256_hex: str
    created_at_utc: dt.datetime
    processing_status: ProcessingStatus
    attempt_count: int
    latest_attempt: MaterializationSummaryView | None
    latest_successful_materialization_id: str | None
    integrity_status: ArtifactIntegrityStatus
    integrity_check_level: IntegrityVerificationLevel
    active_deletion_status: str | None = None


@dataclass(frozen=True, slots=True)
class SnapshotHistoryPageView:
    """Paginated snapshot history page for a dataset."""

    dataset_id: str
    items: tuple[SnapshotHistoryItemView, ...]
    limit: int
    sort: Literal["created_desc"]
    has_more: bool
    next_cursor: str | None


@dataclass(frozen=True, slots=True)
class SnapshotDetailView:
    """Single source snapshot detail view with Level 1 presence checks."""

    snapshot_id: str
    dataset_id: str
    dataset_name: str
    source_artifact_id: str
    original_filename: str
    source_format: str
    byte_size: int
    sha256_hex: str
    created_at_utc: dt.datetime
    processing_status: ProcessingStatus
    attempt_count: int
    succeeded_count: int
    failed_count: int
    source_integrity_status: ArtifactIntegrityStatus
    source_integrity_level: IntegrityVerificationLevel
    latest_attempt: MaterializationSummaryView | None
    latest_successful_materialization: MaterializationSummaryView | None


@dataclass(frozen=True, slots=True)
class MaterializationHistoryPageView:
    """Paginated materialization history page for a source snapshot."""

    snapshot_id: str
    dataset_id: str
    status_filter: Literal["succeeded", "failed"] | None
    items: tuple[MaterializationSummaryView, ...]
    limit: int
    sort: Literal["created_desc"]
    has_more: bool
    next_cursor: str | None


@dataclass(frozen=True, slots=True)
class MaterializationDetailView:
    """Validated materialization details, config, provenance, and Level 1 checks."""

    materialization_id: str
    source_snapshot_id: str
    dataset_id: str
    source_artifact_id: str
    source_sha256_hex: str
    status: Literal["succeeded", "failed"]
    processing_status: ProcessingStatus
    connector_version: str
    canonical_version: str
    source_format: str
    config_fingerprint: str
    connector_config: dict[str, Any]
    schema_fingerprint: str | None
    derived_artifact_id: str | None
    derived_byte_size: int | None
    derived_sha256_hex: str | None
    row_count: int | None
    column_count: int | None
    error_code: str | None
    diagnostics: DiagnosticsSummaryView
    provenance: dict[str, Any] | None
    created_at_utc: dt.datetime
    completed_at_utc: dt.datetime
    source_integrity_status: ArtifactIntegrityStatus
    source_integrity_level: IntegrityVerificationLevel
    derived_integrity_status: ArtifactIntegrityStatus
    derived_integrity_level: IntegrityVerificationLevel


@dataclass(frozen=True, slots=True)
class SchemaColumnView:
    """Ordered column descriptor from registered canonical schema metadata."""

    name: str
    position: int
    source_column_ref: str
    dtype: Literal["String"]
    nullable: bool


@dataclass(frozen=True, slots=True)
class RegisteredSchemaView:
    """Validated persisted canonical schema metadata (not re-read from Parquet)."""

    materialization_id: str
    dataset_id: str
    source_snapshot_id: str
    schema_fingerprint: str
    canonical_version: str
    connector_version: str
    source_format: Literal["csv", "xlsx"]
    nullability_policy: Literal["all_nullable_string"]
    has_header: bool
    header_row_index: int
    date_system: Literal["1900", "1904"] | None
    resolved_delimiter: str | None
    selected_sheet_name: str | None
    column_count: int
    row_count: int
    columns: tuple[SchemaColumnView, ...]
    provenance_summary: dict[str, Any] | None
    schema_source: Literal["registered_metadata"]


def _derive_processing_status(row: MaterializationSummaryRow | None) -> ProcessingStatus:
    if row is None:
        return ProcessingStatus.NOT_MATERIALIZED
    if row.status == "succeeded":
        if (
            row.derived_artifact_id is not None
            and row.derived_sha256_hex is not None
            and row.schema_fingerprint is not None
        ):
            return ProcessingStatus.MATERIALIZED
        return ProcessingStatus.UNAVAILABLE
    if row.status == "failed":
        return ProcessingStatus.FAILED
    return ProcessingStatus.UNAVAILABLE


def _parse_diagnostics_summary(raw_json: str) -> DiagnosticsSummaryView:
    try:
        parsed = json.loads(raw_json)
    except (json.JSONDecodeError, TypeError) as exc:
        raise DataIntegrityError(
            "Persisted materialization diagnostics metadata is malformed."
        ) from exc
    if not isinstance(parsed, dict):
        raise DataIntegrityError("Persisted materialization diagnostics must be a JSON object.")

    raw_items = parsed.get("items", [])
    omitted_raw = parsed.get("omitted_count", 0)
    if (
        not isinstance(raw_items, list)
        or isinstance(omitted_raw, bool)
        or not isinstance(omitted_raw, int)
        or omitted_raw < 0
    ):
        raise DataIntegrityError("Persisted materialization diagnostics fields are invalid.")

    extra_omitted = max(0, len(raw_items) - MAX_DIAGNOSTIC_ITEMS)
    validated_items: list[DiagnosticItemView] = []
    for entry in raw_items[:MAX_DIAGNOSTIC_ITEMS]:
        if not isinstance(entry, dict):
            raise DataIntegrityError("Persisted diagnostic entry must be a JSON object.")
        code = entry.get("code")
        severity = entry.get("severity")
        message = entry.get("message")
        if (
            not isinstance(code, str)
            or not code
            or severity not in {"error", "warning"}
            or not isinstance(message, str)
            or not message
        ):
            raise DataIntegrityError("Persisted diagnostic entry contains invalid required fields.")
        row_val = entry.get("row")
        col_val = entry.get("column")
        ref_val = entry.get("cell_ref")
        if row_val is not None and (isinstance(row_val, bool) or not isinstance(row_val, int)):
            raise DataIntegrityError("Persisted diagnostic row field must be an integer.")
        if col_val is not None and not isinstance(col_val, str):
            raise DataIntegrityError("Persisted diagnostic column field must be a string.")
        if ref_val is not None and not isinstance(ref_val, str):
            raise DataIntegrityError("Persisted diagnostic cell_ref field must be a string.")
        validated_items.append(
            DiagnosticItemView(
                code=code,
                severity=severity,
                message=message,
                row=row_val,
                column=col_val,
                cell_ref=ref_val,
            )
        )
    return DiagnosticsSummaryView(
        items=tuple(validated_items),
        omitted_count=omitted_raw + extra_omitted,
    )


def _validate_connector_config_json(raw_json: str, *, expected_format: str) -> dict[str, Any]:
    try:
        parsed = json.loads(raw_json)
    except (json.JSONDecodeError, TypeError) as exc:
        raise DataIntegrityError("Persisted connector configuration JSON is malformed.") from exc
    if not isinstance(parsed, dict):
        raise DataIntegrityError("Persisted connector configuration must be a JSON object.")

    allowed_keys = {
        "source_format",
        "connector_version",
        "canonical_version",
        "encoding",
        "csv_delimiter_mode",
        "csv_delimiter",
        "has_header",
        "header_row_index",
        "blank_row_policy",
        "xlsx_sheet_name",
        "xlsx_table_range",
        "xlsx_formula_policy",
    }
    if not set(parsed.keys()).issubset(allowed_keys):
        raise DataIntegrityError("Persisted connector configuration contains unsupported fields.")
    try:
        cfg = ConnectorConfig(**parsed)
    except InvalidInputError as exc:
        raise DataIntegrityError(
            "Persisted connector configuration failed domain validation."
        ) from exc
    if cfg.source_format != expected_format:
        raise DataIntegrityError(
            "Persisted connector configuration format disagrees with materialization."
        )
    return cfg.to_canonical_dict()


def _validate_row_ranges(raw_ranges: Any) -> tuple[list[list[int]], int]:
    if not isinstance(raw_ranges, list):
        raise DataIntegrityError("Persisted provenance source_row_ranges must be a list.")
    total_ranges = len(raw_ranges)
    out: list[list[int]] = []
    for item in raw_ranges[:MAX_PROVENANCE_ROW_RANGES]:
        if (
            not isinstance(item, list)
            or len(item) != 2
            or any(isinstance(x, bool) or not isinstance(x, int) for x in item)
            or item[0] < 1
            or item[1] < 1
        ):
            raise DataIntegrityError("Persisted provenance source_row_ranges entry is invalid.")
        out.append([item[0], item[1]])
    return out, max(0, total_ranges - len(out))


def _validate_int_pair(raw: Any, *, field_name: str) -> list[int]:
    if (
        not isinstance(raw, list)
        or len(raw) != 2
        or any(isinstance(x, bool) or not isinstance(x, int) or x < 1 for x in raw)
    ):
        raise DataIntegrityError(f"Persisted provenance {field_name} must be a [start, end] pair.")
    return [raw[0], raw[1]]


def _validate_provenance_json(
    raw_json: str | None,
    *,
    source_format: str,
) -> dict[str, Any] | None:
    if raw_json is None:
        return None
    try:
        parsed = json.loads(raw_json)
    except (json.JSONDecodeError, TypeError) as exc:
        raise DataIntegrityError("Persisted provenance metadata JSON is malformed.") from exc
    if not isinstance(parsed, dict):
        raise DataIntegrityError("Persisted provenance metadata must be a JSON object.")

    bounded_ranges, truncated_ranges = _validate_row_ranges(parsed.get("source_row_ranges"))
    if source_format == "csv":
        allowed_csv = {"source_row_ranges", "header_line_range", "data_line_range"}
        if not set(parsed.keys()).issubset(allowed_csv):
            raise DataIntegrityError("Persisted CSV provenance contains unsupported fields.")
        hdr_range = parsed.get("header_line_range")
        validated_hdr = (
            _validate_int_pair(hdr_range, field_name="header_line_range")
            if hdr_range is not None
            else None
        )
        data_range = _validate_int_pair(parsed.get("data_line_range"), field_name="data_line_range")
        return {
            "source_row_ranges": bounded_ranges,
            "omitted_row_ranges": truncated_ranges,
            "header_line_range": validated_hdr,
            "data_line_range": data_range,
        }

    if source_format == "xlsx":
        allowed_xlsx = {
            "source_row_ranges",
            "selected_sheet_name",
            "selected_sheet_index",
            "date_system",
            "col_start_ref",
            "col_end_ref",
            "cached_formula_cell_count",
            "column_provenance",
        }
        if not set(parsed.keys()).issubset(allowed_xlsx):
            raise DataIntegrityError("Persisted XLSX provenance contains unsupported fields.")
        sheet_name = parsed.get("selected_sheet_name")
        sheet_idx = parsed.get("selected_sheet_index")
        date_sys = parsed.get("date_system")
        col_start = parsed.get("col_start_ref")
        col_end = parsed.get("col_end_ref")
        formula_cnt = parsed.get("cached_formula_cell_count", 0)
        if (
            not isinstance(sheet_name, str)
            or not sheet_name
            or isinstance(sheet_idx, bool)
            or not isinstance(sheet_idx, int)
            or sheet_idx < 0
            or date_sys not in {"1900", "1904"}
            or not isinstance(col_start, str)
            or not isinstance(col_end, str)
            or isinstance(formula_cnt, bool)
            or not isinstance(formula_cnt, int)
            or formula_cnt < 0
        ):
            raise DataIntegrityError("Persisted XLSX provenance metadata fields are invalid.")

        raw_col_prov = parsed.get("column_provenance")
        validated_col_prov: list[dict[str, Any]] | None = None
        omitted_col_prov = 0
        if raw_col_prov is not None:
            if not isinstance(raw_col_prov, list):
                raise DataIntegrityError("Persisted XLSX column_provenance must be a list.")
            omitted_col_prov = max(0, len(raw_col_prov) - MAX_PROVENANCE_COLUMNS)
            validated_col_prov = []
            for entry in raw_col_prov[:MAX_PROVENANCE_COLUMNS]:
                if not isinstance(entry, dict):
                    raise DataIntegrityError("Persisted column_provenance item must be an object.")
                c_name = entry.get("column_name")
                c_ref = entry.get("source_column_ref")
                c_types = entry.get("cell_types")
                n_fmts = entry.get("number_formats")
                if (
                    not isinstance(c_name, str)
                    or not c_name
                    or not isinstance(c_ref, str)
                    or not c_ref
                    or not isinstance(c_types, dict)
                    or not isinstance(n_fmts, dict)
                ):
                    raise DataIntegrityError("Persisted column_provenance fields are invalid.")
                clean_types = {
                    str(k): int(v)
                    for k, v in c_types.items()
                    if isinstance(k, str)
                    and isinstance(v, int)
                    and not isinstance(v, bool)
                    and v >= 0
                }
                clean_fmts = {
                    str(k): int(v)
                    for k, v in list(n_fmts.items())[:MAX_FORMAT_ENTRIES_PER_COLUMN]
                    if isinstance(k, str)
                    and isinstance(v, int)
                    and not isinstance(v, bool)
                    and v >= 0
                }
                validated_col_prov.append(
                    {
                        "column_name": c_name,
                        "source_column_ref": c_ref,
                        "cell_types": clean_types,
                        "number_formats": clean_fmts,
                    }
                )
        out_xlsx: dict[str, Any] = {
            "provenance_granularity": "column_summary_only",
            "source_row_ranges": bounded_ranges,
            "omitted_row_ranges": truncated_ranges,
            "selected_sheet_name": sheet_name,
            "selected_sheet_index": sheet_idx,
            "date_system": date_sys,
            "col_start_ref": col_start,
            "col_end_ref": col_end,
            "cached_formula_cell_count": formula_cnt,
        }
        if validated_col_prov is not None:
            out_xlsx["column_provenance"] = validated_col_prov
            out_xlsx["omitted_column_provenance"] = omitted_col_prov
        return out_xlsx

    raise DataIntegrityError("Unsupported materialization source_format in provenance.")


def _to_materialization_summary_view(
    row: MaterializationSummaryRow,
    *,
    integrity_status: ArtifactIntegrityStatus = ArtifactIntegrityStatus.NOT_CHECKED,
    integrity_level: IntegrityVerificationLevel = IntegrityVerificationLevel.NONE,
) -> MaterializationSummaryView:
    proc = _derive_processing_status(row)
    status_lit: Literal["succeeded", "failed"] = (
        "succeeded" if row.status == "succeeded" else "failed"
    )
    if status_lit not in {"succeeded", "failed"} or row.status not in {"succeeded", "failed"}:
        raise DataIntegrityError("Unsupported materialization status stored in database.")
    diagnostics = _parse_diagnostics_summary(row.diagnostics_json)
    is_success = status_lit == "succeeded" and proc == ProcessingStatus.MATERIALIZED
    return MaterializationSummaryView(
        materialization_id=row.id.value,
        source_snapshot_id=row.source_snapshot_id.value,
        dataset_id=row.dataset_id.value,
        status=status_lit,
        processing_status=proc,
        connector_version=row.connector_version,
        canonical_version=row.canonical_version,
        source_format=row.source_format,
        config_fingerprint=row.config_fingerprint,
        schema_fingerprint=row.schema_fingerprint if is_success else None,
        derived_artifact_id=(
            row.derived_artifact_id.value
            if is_success and row.derived_artifact_id is not None
            else None
        ),
        derived_byte_size=row.derived_byte_size if is_success else None,
        derived_sha256_hex=row.derived_sha256_hex if is_success else None,
        row_count=row.row_count if is_success else None,
        column_count=row.column_count if is_success else None,
        error_code=row.error_code if not is_success else None,
        diagnostics=diagnostics,
        created_at_utc=row.created_at_utc,
        completed_at_utc=row.completed_at_utc,
        integrity_status=integrity_status,
        integrity_check_level=integrity_level,
    )


def _to_latest_successful_ref(
    row: MaterializationSummaryRow | None,
    *,
    latest_snapshot_id: str | None,
) -> LatestSuccessfulMaterializationRefView | None:
    if row is None:
        return None
    if (
        row.status != "succeeded"
        or row.derived_artifact_id is None
        or row.derived_sha256_hex is None
        or row.schema_fingerprint is None
    ):
        raise DataIntegrityError("Succeeded materialization is missing required derived fields.")
    return LatestSuccessfulMaterializationRefView(
        materialization_id=row.id.value,
        source_snapshot_id=row.source_snapshot_id.value,
        derived_artifact_id=row.derived_artifact_id.value,
        row_count=row.row_count,
        column_count=row.column_count,
        derived_byte_size=row.derived_byte_size,
        derived_sha256_hex=row.derived_sha256_hex,
        connector_version=row.connector_version,
        canonical_version=row.canonical_version,
        config_fingerprint=row.config_fingerprint,
        schema_fingerprint=row.schema_fingerprint,
        created_at_utc=row.created_at_utc,
        matches_latest_source=(
            latest_snapshot_id is not None and row.source_snapshot_id.value == latest_snapshot_id
        ),
        selection_basis="most_recent_successful_by_created_at_desc",
    )


def _require_session_factory(session_factory: DbSessionFactory | None) -> DbSessionFactory:
    if session_factory is None:
        raise ServiceUnavailableError("Metadata database is not initialized.")
    return session_factory


def list_datasets_registry(
    session_factory: DbSessionFactory | None,
    *,
    limit: int | None = None,
    cursor: str | None = None,
    sort: str | None = None,
) -> DatasetRegistryPageView:
    """Return paginated dataset summaries without performing full disk hashes."""
    sf = _require_session_factory(session_factory)
    norm_limit = validate_page_limit(limit)
    norm_sort = validate_sort_order(sort)
    decoded_cursor = (
        decode_pagination_cursor(
            cursor,
            expected_collection="datasets",
            expected_parent_id=None,
            expected_sort=norm_sort,
        )
        if cursor is not None
        else None
    )

    rows, has_more = list_datasets_page_tx(sf, limit=norm_limit, cursor=decoded_cursor)
    active_del_map = get_active_deletion_statuses_by_dataset_tx(
        sf, [r.dataset.id.value for r in rows]
    )
    items: list[DatasetSummaryView] = []
    for row in rows:
        ds_val = row.dataset.id.value
        active_del_status = active_del_map.get(ds_val)
        snap = row.latest_snapshot
        snap_brief = (
            SnapshotBriefView(
                snapshot_id=snap.id.value,
                source_artifact_id=snap.source_artifact_id.value,
                original_filename=snap.original_filename,
                source_format=snap.source_format,
                byte_size=snap.byte_size,
                sha256_hex=snap.sha256_hex,
                created_at_utc=snap.created_at_utc,
            )
            if snap is not None
            else None
        )
        attempt_view = (
            _to_materialization_summary_view(row.latest_snapshot_attempt)
            if row.latest_snapshot_attempt is not None
            else None
        )
        succ_ref = _to_latest_successful_ref(
            row.latest_successful_materialization,
            latest_snapshot_id=snap.id.value if snap is not None else None,
        )
        items.append(
            DatasetSummaryView(
                dataset_id=ds_val,
                name=row.dataset.name,
                created_at_utc=row.dataset.created_at_utc,
                updated_at_utc=row.dataset.updated_at_utc,
                snapshot_count=row.snapshot_count,
                successful_materialization_count=row.successful_materialization_count,
                latest_source_snapshot=snap_brief,
                latest_source_processing_status=(
                    ProcessingStatus.UNAVAILABLE
                    if active_del_status is not None
                    else _derive_processing_status(row.latest_snapshot_attempt)
                ),
                latest_source_attempt=attempt_view,
                latest_successful_materialization=succ_ref,
                integrity_status=(
                    ArtifactIntegrityStatus.UNAVAILABLE
                    if active_del_status is not None
                    else ArtifactIntegrityStatus.NOT_CHECKED
                ),
                integrity_check_level=IntegrityVerificationLevel.NONE,
                active_deletion_status=active_del_status,
            )
        )

    next_cursor: str | None = None
    if has_more and rows:
        last_ds = rows[-1].dataset
        next_cursor = encode_pagination_cursor(
            collection="datasets",
            parent_id=None,
            created_at_utc=last_ds.created_at_utc,
            record_id=last_ds.id.value,
            sort=norm_sort,
        )
    return DatasetRegistryPageView(
        items=tuple(items),
        limit=norm_limit,
        sort=DEFAULT_SORT_ORDER,
        has_more=has_more,
        next_cursor=next_cursor,
    )


def get_dataset_detail(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    dataset_id: DatasetId,
) -> DatasetDetailView:
    """Return single-dataset detail with bounded Level 1 presence checks."""
    sf = _require_session_factory(session_factory)
    bundle = get_dataset_detail_bundle_tx(sf, dataset_id)
    if bundle is None:
        raise ResourceNotFoundError(
            "Requested dataset was not found.",
            context={"entity_type": "dataset"},
        )

    snap = bundle.latest_snapshot
    snap_brief = (
        SnapshotBriefView(
            snapshot_id=snap.id.value,
            source_artifact_id=snap.source_artifact_id.value,
            original_filename=snap.original_filename,
            source_format=snap.source_format,
            byte_size=snap.byte_size,
            sha256_hex=snap.sha256_hex,
            created_at_utc=snap.created_at_utc,
        )
        if snap is not None
        else None
    )

    active_del = get_active_deletion_for_dataset_tx(sf, bundle.dataset.id)
    if active_del is not None:
        return DatasetDetailView(
            dataset_id=bundle.dataset.id.value,
            name=bundle.dataset.name,
            created_at_utc=bundle.dataset.created_at_utc,
            updated_at_utc=bundle.dataset.updated_at_utc,
            snapshot_count=bundle.snapshot_count,
            successful_materialization_count=bundle.successful_materialization_count,
            latest_source_snapshot=snap_brief,
            latest_source_processing_status=ProcessingStatus.UNAVAILABLE,
            latest_source_integrity_status=ArtifactIntegrityStatus.UNAVAILABLE,
            latest_source_integrity_level=IntegrityVerificationLevel.NONE,
            latest_source_attempt=None,
            latest_successful_materialization=None,
            latest_successful_integrity_status=ArtifactIntegrityStatus.UNAVAILABLE,
            latest_successful_integrity_level=IntegrityVerificationLevel.NONE,
            active_deletion_status=str(active_del.status),
        )

    if snap is not None:
        src_int, src_lvl = inspect_artifact_level1_presence(
            config.layout.root,
            bundle.latest_snapshot_source_artifact,
            expected_dataset_id=bundle.dataset.id,
            expected_category=ArtifactCategory.SOURCE_SNAPSHOT,
            expected_sha256=snap.sha256_hex,
            expected_byte_size=snap.byte_size,
        )
    else:
        src_int = ArtifactIntegrityStatus.NOT_CHECKED
        src_lvl = IntegrityVerificationLevel.NONE

    attempt_view: MaterializationSummaryView | None = None
    if bundle.latest_snapshot_attempt is not None:
        att = bundle.latest_snapshot_attempt
        if att.status == "succeeded":
            att_int, att_lvl = inspect_artifact_level1_presence(
                config.layout.root,
                bundle.latest_snapshot_attempt_derived_artifact,
                expected_dataset_id=bundle.dataset.id,
                expected_category=ArtifactCategory.CANONICAL_DATASET,
                expected_sha256=att.derived_sha256_hex,
                expected_byte_size=att.derived_byte_size,
            )
        else:
            att_int = ArtifactIntegrityStatus.NOT_CHECKED
            att_lvl = IntegrityVerificationLevel.NONE
        attempt_view = _to_materialization_summary_view(
            att,
            integrity_status=att_int,
            integrity_level=att_lvl,
        )

    succ_ref = _to_latest_successful_ref(
        bundle.latest_successful_materialization,
        latest_snapshot_id=snap.id.value if snap is not None else None,
    )
    if bundle.latest_successful_materialization is not None:
        succ = bundle.latest_successful_materialization
        succ_int, succ_lvl = inspect_artifact_level1_presence(
            config.layout.root,
            bundle.latest_successful_derived_artifact,
            expected_dataset_id=bundle.dataset.id,
            expected_category=ArtifactCategory.CANONICAL_DATASET,
            expected_sha256=succ.derived_sha256_hex,
            expected_byte_size=succ.derived_byte_size,
        )
    else:
        succ_int = ArtifactIntegrityStatus.NOT_CHECKED
        succ_lvl = IntegrityVerificationLevel.NONE

    return DatasetDetailView(
        dataset_id=bundle.dataset.id.value,
        name=bundle.dataset.name,
        created_at_utc=bundle.dataset.created_at_utc,
        updated_at_utc=bundle.dataset.updated_at_utc,
        snapshot_count=bundle.snapshot_count,
        successful_materialization_count=bundle.successful_materialization_count,
        latest_source_snapshot=snap_brief,
        latest_source_processing_status=_derive_processing_status(bundle.latest_snapshot_attempt),
        latest_source_integrity_status=src_int,
        latest_source_integrity_level=src_lvl,
        latest_source_attempt=attempt_view,
        latest_successful_materialization=succ_ref,
        latest_successful_integrity_status=succ_int,
        latest_successful_integrity_level=succ_lvl,
    )


def list_dataset_snapshots(
    session_factory: DbSessionFactory | None,
    *,
    dataset_id: DatasetId,
    limit: int | None = None,
    cursor: str | None = None,
    sort: str | None = None,
) -> SnapshotHistoryPageView:
    """Return bounded keyset-paginated snapshot history for a dataset."""
    sf = _require_session_factory(session_factory)
    norm_limit = validate_page_limit(limit)
    norm_sort = validate_sort_order(sort)
    decoded_cursor = (
        decode_pagination_cursor(
            cursor,
            expected_collection="dataset_snapshots",
            expected_parent_id=dataset_id.value,
            expected_sort=norm_sort,
        )
        if cursor is not None
        else None
    )

    exists, rows, has_more = list_dataset_snapshots_page_tx(
        sf,
        dataset_id=dataset_id,
        limit=norm_limit,
        cursor=decoded_cursor,
    )
    if not exists:
        raise ResourceNotFoundError(
            "Requested dataset was not found.",
            context={"entity_type": "dataset"},
        )
    _raise_if_dataset_unavailable_for_deletion(sf, dataset_id)

    items = tuple(
        SnapshotHistoryItemView(
            snapshot_id=r.snapshot.id.value,
            dataset_id=r.snapshot.dataset_id.value,
            source_artifact_id=r.snapshot.source_artifact_id.value,
            original_filename=r.snapshot.original_filename,
            source_format=r.snapshot.source_format,
            byte_size=r.snapshot.byte_size,
            sha256_hex=r.snapshot.sha256_hex,
            created_at_utc=r.snapshot.created_at_utc,
            processing_status=_derive_processing_status(r.latest_attempt),
            attempt_count=r.attempt_count,
            latest_attempt=(
                _to_materialization_summary_view(r.latest_attempt)
                if r.latest_attempt is not None
                else None
            ),
            latest_successful_materialization_id=(
                r.latest_successful.id.value if r.latest_successful is not None else None
            ),
            integrity_status=ArtifactIntegrityStatus.NOT_CHECKED,
            integrity_check_level=IntegrityVerificationLevel.NONE,
        )
        for r in rows
    )

    next_cursor: str | None = None
    if has_more and rows:
        last_snap = rows[-1].snapshot
        next_cursor = encode_pagination_cursor(
            collection="dataset_snapshots",
            parent_id=dataset_id.value,
            created_at_utc=last_snap.created_at_utc,
            record_id=last_snap.id.value,
            sort=norm_sort,
        )
    return SnapshotHistoryPageView(
        dataset_id=dataset_id.value,
        items=items,
        limit=norm_limit,
        sort=norm_sort,
        has_more=has_more,
        next_cursor=next_cursor,
    )


def get_snapshot_detail(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    snapshot_id: SnapshotId,
) -> SnapshotDetailView:
    """Return single source snapshot detail with Level 1 source and derived presence checks."""
    sf = _require_session_factory(session_factory)
    bundle = get_snapshot_detail_bundle_tx(sf, snapshot_id)
    if bundle is None:
        raise ResourceNotFoundError(
            "Requested source snapshot was not found.",
            context={"entity_type": "source_snapshot"},
        )
    if bundle.dataset is None or bundle.snapshot.dataset_id != bundle.dataset.id:
        raise DataIntegrityError("Source snapshot parent dataset ownership metadata is missing.")

    active_del = get_active_deletion_for_dataset_tx(sf, bundle.snapshot.dataset_id)
    if active_del is not None:
        return SnapshotDetailView(
            snapshot_id=bundle.snapshot.id.value,
            dataset_id=bundle.snapshot.dataset_id.value,
            dataset_name=bundle.dataset.name,
            source_artifact_id=bundle.snapshot.source_artifact_id.value,
            original_filename=bundle.snapshot.original_filename,
            source_format=bundle.snapshot.source_format,
            byte_size=bundle.snapshot.byte_size,
            sha256_hex=bundle.snapshot.sha256_hex,
            created_at_utc=bundle.snapshot.created_at_utc,
            processing_status=ProcessingStatus.UNAVAILABLE,
            attempt_count=bundle.attempt_count,
            succeeded_count=bundle.succeeded_count,
            failed_count=bundle.failed_count,
            source_integrity_status=ArtifactIntegrityStatus.UNAVAILABLE,
            source_integrity_level=IntegrityVerificationLevel.NONE,
            latest_attempt=None,
            latest_successful_materialization=None,
        )

    src_int, src_lvl = inspect_artifact_level1_presence(
        config.layout.root,
        bundle.source_artifact,
        expected_dataset_id=bundle.snapshot.dataset_id,
        expected_category=ArtifactCategory.SOURCE_SNAPSHOT,
        expected_sha256=bundle.snapshot.sha256_hex,
        expected_byte_size=bundle.snapshot.byte_size,
    )

    latest_attempt_view = (
        _to_materialization_summary_view(bundle.latest_attempt)
        if bundle.latest_attempt is not None
        else None
    )
    latest_succ_view: MaterializationSummaryView | None = None
    if bundle.latest_successful is not None:
        succ = bundle.latest_successful
        succ_int, succ_lvl = inspect_artifact_level1_presence(
            config.layout.root,
            bundle.latest_successful_derived_artifact,
            expected_dataset_id=bundle.snapshot.dataset_id,
            expected_category=ArtifactCategory.CANONICAL_DATASET,
            expected_sha256=succ.derived_sha256_hex,
            expected_byte_size=succ.derived_byte_size,
        )
        latest_succ_view = _to_materialization_summary_view(
            succ,
            integrity_status=succ_int,
            integrity_level=succ_lvl,
        )

    return SnapshotDetailView(
        snapshot_id=bundle.snapshot.id.value,
        dataset_id=bundle.snapshot.dataset_id.value,
        dataset_name=bundle.dataset.name,
        source_artifact_id=bundle.snapshot.source_artifact_id.value,
        original_filename=bundle.snapshot.original_filename,
        source_format=bundle.snapshot.source_format,
        byte_size=bundle.snapshot.byte_size,
        sha256_hex=bundle.snapshot.sha256_hex,
        created_at_utc=bundle.snapshot.created_at_utc,
        processing_status=_derive_processing_status(bundle.latest_attempt),
        attempt_count=bundle.attempt_count,
        succeeded_count=bundle.succeeded_count,
        failed_count=bundle.failed_count,
        source_integrity_status=src_int,
        source_integrity_level=src_lvl,
        latest_attempt=latest_attempt_view,
        latest_successful_materialization=latest_succ_view,
    )


def list_snapshot_materializations(
    session_factory: DbSessionFactory | None,
    *,
    snapshot_id: SnapshotId,
    limit: int | None = None,
    cursor: str | None = None,
    sort: str | None = None,
    status_filter: str | None = None,
) -> MaterializationHistoryPageView:
    """Return paginated materialization history for one source snapshot."""
    sf = _require_session_factory(session_factory)
    norm_limit = validate_page_limit(limit)
    norm_sort = validate_sort_order(sort)
    norm_status: Literal["succeeded", "failed"] | None = None
    if status_filter is not None:
        if status_filter == "succeeded":
            norm_status = "succeeded"
        elif status_filter == "failed":
            norm_status = "failed"
        else:
            raise InvalidInputError(
                "Unsupported materialization status filter.",
                context={"field": "status"},
            )

    decoded_cursor = (
        decode_pagination_cursor(
            cursor,
            expected_collection="snapshot_materializations",
            expected_parent_id=snapshot_id.value,
            expected_sort=norm_sort,
            expected_status_filter=norm_status,
        )
        if cursor is not None
        else None
    )

    exists, rows, has_more = list_snapshot_materializations_page_tx(
        sf,
        snapshot_id=snapshot_id,
        limit=norm_limit,
        cursor=decoded_cursor,
        status_filter=norm_status,
    )
    if not exists:
        raise ResourceNotFoundError(
            "Requested source snapshot was not found.",
            context={"entity_type": "source_snapshot"},
        )

    items = tuple(_to_materialization_summary_view(r) for r in rows)
    dataset_id = rows[0].dataset_id.value if rows else ""
    if not dataset_id:
        snap_bundle = get_snapshot_detail_bundle_tx(sf, snapshot_id)
        if snap_bundle is None:
            raise ResourceNotFoundError(
                "Requested source snapshot was not found.",
                context={"entity_type": "source_snapshot"},
            )
        dataset_id = snap_bundle.snapshot.dataset_id.value
    if dataset_id:
        _raise_if_dataset_unavailable_for_deletion(sf, DatasetId(dataset_id))

    next_cursor: str | None = None
    if has_more and rows:
        last_mat = rows[-1]
        next_cursor = encode_pagination_cursor(
            collection="snapshot_materializations",
            parent_id=snapshot_id.value,
            created_at_utc=last_mat.created_at_utc,
            record_id=last_mat.id.value,
            sort=norm_sort,
            status_filter=norm_status,
        )
    return MaterializationHistoryPageView(
        snapshot_id=snapshot_id.value,
        dataset_id=dataset_id,
        status_filter=norm_status,
        items=items,
        limit=norm_limit,
        sort=norm_sort,
        has_more=has_more,
        next_cursor=next_cursor,
    )


def get_materialization_detail(
    config: AppConfig,
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
) -> MaterializationDetailView:
    """Return full validated materialization details with Level 1 artifact checks."""
    sf = _require_session_factory(session_factory)
    bundle = get_materialization_detail_bundle_tx(sf, materialization_id)
    if bundle is None:
        raise ResourceNotFoundError(
            "Requested materialization was not found.",
            context={"entity_type": "materialization"},
        )
    mat = bundle.materialization
    if (
        bundle.dataset is None
        or bundle.snapshot is None
        or mat.dataset_id != bundle.dataset.id
        or mat.source_snapshot_id != bundle.snapshot.id
        or bundle.snapshot.dataset_id != bundle.dataset.id
    ):
        raise DataIntegrityError("Materialization parent dataset or snapshot parity is invalid.")

    cfg_dict = _validate_connector_config_json(mat.config_json, expected_format=mat.source_format)
    diag_view = _parse_diagnostics_summary(mat.diagnostics_json)
    prov_dict = (
        _validate_provenance_json(mat.provenance_json, source_format=mat.source_format)
        if mat.status == "succeeded"
        else None
    )

    active_del = get_active_deletion_for_dataset_tx(sf, mat.dataset_id)
    if active_del is not None:
        is_success_del = mat.status == "succeeded"
        return MaterializationDetailView(
            materialization_id=mat.id.value,
            source_snapshot_id=mat.source_snapshot_id.value,
            dataset_id=mat.dataset_id.value,
            source_artifact_id=mat.source_artifact_id.value,
            source_sha256_hex=mat.source_sha256_hex,
            status="succeeded" if is_success_del else "failed",
            processing_status=ProcessingStatus.UNAVAILABLE,
            connector_version=mat.connector_version,
            canonical_version=mat.canonical_version,
            source_format=mat.source_format,
            config_fingerprint=mat.config_fingerprint,
            connector_config=cfg_dict,
            schema_fingerprint=mat.schema_fingerprint if is_success_del else None,
            derived_artifact_id=(
                mat.derived_artifact_id.value
                if is_success_del and mat.derived_artifact_id is not None
                else None
            ),
            derived_byte_size=mat.derived_byte_size if is_success_del else None,
            derived_sha256_hex=mat.derived_sha256_hex if is_success_del else None,
            row_count=mat.row_count if is_success_del else None,
            column_count=mat.column_count if is_success_del else None,
            error_code=mat.error_code if not is_success_del else None,
            diagnostics=diag_view,
            provenance=prov_dict,
            created_at_utc=mat.created_at_utc,
            completed_at_utc=mat.completed_at_utc,
            source_integrity_status=ArtifactIntegrityStatus.UNAVAILABLE,
            source_integrity_level=IntegrityVerificationLevel.NONE,
            derived_integrity_status=ArtifactIntegrityStatus.UNAVAILABLE,
            derived_integrity_level=IntegrityVerificationLevel.NONE,
        )

    src_int, src_lvl = inspect_artifact_level1_presence(
        config.layout.root,
        bundle.source_artifact,
        expected_dataset_id=mat.dataset_id,
        expected_category=ArtifactCategory.SOURCE_SNAPSHOT,
        expected_sha256=mat.source_sha256_hex,
    )

    if mat.status == "succeeded":
        if (
            mat.derived_artifact_id is None
            or mat.derived_sha256_hex is None
            or mat.schema_fingerprint is None
        ):
            raise DataIntegrityError(
                "Succeeded materialization is missing derived artifact metadata."
            )
        drv_int, drv_lvl = inspect_artifact_level1_presence(
            config.layout.root,
            bundle.derived_artifact,
            expected_dataset_id=mat.dataset_id,
            expected_category=ArtifactCategory.CANONICAL_DATASET,
            expected_sha256=mat.derived_sha256_hex,
            expected_byte_size=mat.derived_byte_size,
        )
        proc = ProcessingStatus.MATERIALIZED
        status_lit: Literal["succeeded", "failed"] = "succeeded"
    elif mat.status == "failed":
        if mat.derived_artifact_id is not None:
            raise DataIntegrityError(
                "Failed materialization must not reference a derived artifact."
            )
        drv_int = ArtifactIntegrityStatus.NOT_CHECKED
        drv_lvl = IntegrityVerificationLevel.NONE
        proc = ProcessingStatus.FAILED
        status_lit = "failed"
    else:
        raise DataIntegrityError("Unsupported materialization status stored in database.")

    is_success = status_lit == "succeeded"
    return MaterializationDetailView(
        materialization_id=mat.id.value,
        source_snapshot_id=mat.source_snapshot_id.value,
        dataset_id=mat.dataset_id.value,
        source_artifact_id=mat.source_artifact_id.value,
        source_sha256_hex=mat.source_sha256_hex,
        status=status_lit,
        processing_status=proc,
        connector_version=mat.connector_version,
        canonical_version=mat.canonical_version,
        source_format=mat.source_format,
        config_fingerprint=mat.config_fingerprint,
        connector_config=cfg_dict,
        schema_fingerprint=mat.schema_fingerprint if is_success else None,
        derived_artifact_id=mat.derived_artifact_id.value
        if is_success and mat.derived_artifact_id is not None
        else None,
        derived_byte_size=mat.derived_byte_size if is_success else None,
        derived_sha256_hex=mat.derived_sha256_hex if is_success else None,
        row_count=mat.row_count if is_success else None,
        column_count=mat.column_count if is_success else None,
        error_code=mat.error_code if not is_success else None,
        diagnostics=diag_view,
        provenance=prov_dict,
        created_at_utc=mat.created_at_utc,
        completed_at_utc=mat.completed_at_utc,
        source_integrity_status=src_int,
        source_integrity_level=src_lvl,
        derived_integrity_status=drv_int,
        derived_integrity_level=drv_lvl,
    )


def parse_registered_schema_metadata(
    mat: ConnectorMaterializationRecord,
    *,
    max_columns: int = 256,
) -> RegisteredSchemaView:
    """Validate persisted canonical schema metadata without reading Parquet."""
    if mat.status == "failed":
        raise StateConflictError(
            "Failed materialization does not have a registered canonical schema.",
            context={"entity_type": "materialization"},
        )
    if mat.status != "succeeded":
        raise DataIntegrityError("Unsupported materialization status stored in database.")
    if mat.schema_fingerprint is None or mat.schema_json is None:
        raise DataIntegrityError("Succeeded materialization is missing registered schema metadata.")

    try:
        parsed = json.loads(mat.schema_json)
    except (json.JSONDecodeError, TypeError) as exc:
        raise DataIntegrityError("Persisted schema metadata JSON is malformed.") from exc
    if not isinstance(parsed, dict):
        raise DataIntegrityError("Persisted schema metadata must be a JSON object.")

    src_fmt = parsed.get("source_format")
    if src_fmt not in {"csv", "xlsx"} or src_fmt != mat.source_format:
        raise DataIntegrityError("Persisted schema source_format does not match materialization.")

    can_ver = parsed.get("canonical_version")
    conn_ver = parsed.get("connector_version")
    null_pol = parsed.get("nullability_policy")
    has_hdr = parsed.get("has_header")
    hdr_row = parsed.get("header_row_index")
    date_sys = parsed.get("date_system")
    delim = parsed.get("resolved_delimiter")
    sheet_name = parsed.get("selected_sheet_name")

    if (
        can_ver != mat.canonical_version
        or not isinstance(conn_ver, str)
        or conn_ver != mat.connector_version
        or null_pol != "all_nullable_string"
        or not isinstance(has_hdr, bool)
        or isinstance(hdr_row, bool)
        or not isinstance(hdr_row, int)
        or hdr_row < 1
    ):
        raise DataIntegrityError("Persisted schema header metadata is invalid or inconsistent.")

    if date_sys is not None and date_sys not in {"1900", "1904"}:
        raise DataIntegrityError("Persisted schema date_system is invalid.")
    if delim is not None and not isinstance(delim, str):
        raise DataIntegrityError("Persisted schema resolved_delimiter is invalid.")
    if sheet_name is not None and not isinstance(sheet_name, str):
        raise DataIntegrityError("Persisted schema selected_sheet_name is invalid.")

    raw_cols = parsed.get("columns")
    if (
        not isinstance(raw_cols, list)
        or len(raw_cols) != mat.column_count
        or len(raw_cols) == 0
        or len(raw_cols) > max_columns
    ):
        raise DataIntegrityError(
            "Persisted schema column list is missing, oversized, or disagrees with column_count."
        )

    columns: list[SchemaColumnView] = []
    seen_names: set[str] = set()
    for expected_pos, raw_col in enumerate(raw_cols):
        if not isinstance(raw_col, dict):
            raise DataIntegrityError("Persisted schema column entry must be a JSON object.")
        c_name = raw_col.get("name")
        c_pos = raw_col.get("position")
        c_ref = raw_col.get("source_column_ref")
        c_dtype = raw_col.get("dtype")
        c_nullable = raw_col.get("nullable")
        if (
            not isinstance(c_name, str)
            or not c_name
            or c_name in seen_names
            or isinstance(c_pos, bool)
            or c_pos != expected_pos
            or not isinstance(c_ref, str)
            or not c_ref
            or c_dtype != "String"
            or c_nullable is not True
        ):
            raise DataIntegrityError("Persisted schema column descriptor is invalid.")
        seen_names.add(c_name)
        columns.append(
            SchemaColumnView(
                name=c_name,
                position=c_pos,
                source_column_ref=c_ref,
                dtype="String",
                nullable=True,
            )
        )

    fmt_lit: Literal["csv", "xlsx"] = "csv" if src_fmt == "csv" else "xlsx"
    date_lit: Literal["1900", "1904"] | None = None
    if date_sys == "1900":
        date_lit = "1900"
    elif date_sys == "1904":
        date_lit = "1904"

    _ = CONNECTOR_VERSION
    return RegisteredSchemaView(
        materialization_id=mat.id.value,
        dataset_id=mat.dataset_id.value,
        source_snapshot_id=mat.source_snapshot_id.value,
        schema_fingerprint=mat.schema_fingerprint,
        canonical_version=can_ver,
        connector_version=conn_ver,
        source_format=fmt_lit,
        nullability_policy="all_nullable_string",
        has_header=has_hdr,
        header_row_index=hdr_row,
        date_system=date_lit,
        resolved_delimiter=delim,
        selected_sheet_name=sheet_name,
        column_count=mat.column_count,
        row_count=mat.row_count,
        columns=tuple(columns),
        provenance_summary=None,
        schema_source="registered_metadata",
    )


def _raise_if_dataset_unavailable_for_deletion(
    sf: DbSessionFactory,
    dataset_id: DatasetId,
) -> None:
    active_del = get_active_deletion_for_dataset_tx(sf, dataset_id)
    if active_del is not None:
        if active_del.status == DeletionOperationStatus.RECOVERY_BLOCKED:
            raise DeletionRecoveryBlockedError(
                "Dataset has an unresolved deletion recovery operation."
            )
        raise DeletionInProgressError(
            "Dataset is currently undergoing deletion and is unavailable.",
            context={"status": str(active_del.status)},
        )


def get_materialization_schema(
    session_factory: DbSessionFactory | None,
    *,
    materialization_id: MaterializationId,
) -> RegisteredSchemaView:
    """Return validated persisted ordered canonical schema without reading Parquet files."""
    sf = _require_session_factory(session_factory)
    mat = lookup_committed_materialization_by_id_tx(sf, materialization_id)
    if mat is None:
        raise ResourceNotFoundError(
            "Requested materialization was not found.",
            context={"entity_type": "materialization"},
        )
    _raise_if_dataset_unavailable_for_deletion(sf, mat.dataset_id)
    base_schema = parse_registered_schema_metadata(mat)
    prov_summary = _validate_provenance_json(mat.provenance_json, source_format=mat.source_format)
    return RegisteredSchemaView(
        materialization_id=base_schema.materialization_id,
        dataset_id=base_schema.dataset_id,
        source_snapshot_id=base_schema.source_snapshot_id,
        schema_fingerprint=base_schema.schema_fingerprint,
        canonical_version=base_schema.canonical_version,
        connector_version=base_schema.connector_version,
        source_format=base_schema.source_format,
        nullability_policy=base_schema.nullability_policy,
        has_header=base_schema.has_header,
        header_row_index=base_schema.header_row_index,
        date_system=base_schema.date_system,
        resolved_delimiter=base_schema.resolved_delimiter,
        selected_sheet_name=base_schema.selected_sheet_name,
        column_count=base_schema.column_count,
        row_count=base_schema.row_count,
        columns=base_schema.columns,
        provenance_summary=prov_summary,
        schema_source=base_schema.schema_source,
    )
