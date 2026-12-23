# Lighthouse API Foundation (`Part 1.2` + `Parts 2.1–2.4.3` + `Part 3.1` + `Part 3.2` + `Part 3.3` + `Part 3.4` + `Part 4`)

> **Scope notice:** Parts 1.2–1.3, Parts 2.1–2.4.3, Parts 3.1–3.4, and Parts 4.1–4.4 are implemented. Phase 5 reliability features (`5.1`–`5.5`, Alembic head `g4b5c6d7e8f9`) are implemented and accepted with warnings. Phase 6 frontend workflows (`/datasets`, `/pipelines`, `/quality`) are implemented and accepted provisionally with warnings; live Chrome CDP end-to-end verification passed on `2026-12-23`. Phase 6 user-outreach validation remains incomplete (`0/10` users). Refer to the [development roadmap](../DEVELOPMENT_ROADMAP.md) for milestone acceptance status, verification warnings, and outstanding limitations.

## 1. Application Factory & Lifespan

- **Factory**: `lighthouse_engine.api.app:create_app(config: AppConfig | None = None, ...)`
- **Defaults**: Resolves `AppConfig.from_env()` at factory invocation time (never on module import).
- **Startup**: Explicitly initializes workspace directories (`initialize_workspace()`), safely upgrades/verifies the SQLite database via `initialize_database()`, and configures an isolated per-instance logger (`lighthouse_engine.api.<id>`) emitting `API_STARTED`.
- **Shutdown**: Disposes the SQLite engine cleanly (`app.state.db_disposed = True`), emits `API_STOPPED`, and closes owned logger handlers without touching global root loggers.
- **Test isolation**: Supports injecting per-test `AppConfig`, `initialize_workspace_on_startup=False`, and `initialize_database_on_startup=False` for non-ready probes.

## 2. Versioned Endpoints (`/api/v1`)

| Method | Path | Success Status | Purpose |
|---|---|---|---|
| `GET` | `/api/v1/health` | `200 OK` | Process liveness (`{"status": "ok", "service": "lighthouse"}`). |
| `GET` | `/api/v1/health/ready` | `200 OK` / `503` | Non-mutating readiness check verifying `configuration`, `workspace` (including startup integrity & committed snapshot presence), `database`, and `schema` (Alembic head match). |
| `GET` | `/api/v1/system/info` | `200 OK` | Non-sensitive app metadata (`name`, `version`, `api_version`, `deployment_mode`, `development_stage`). |
| `GET` | `/api/v1/security/mutation-token` | `200 OK` | Issues the process-scoped local mutation token (`X-Lighthouse-Mutation-Token`) to trusted local browser origins (`Origin` / `Sec-Fetch-Site`) or explicit non-browser CLI callers (`X-Lighthouse-Client: cli`). |
| `POST` | `/api/v1/datasets/ingest` | `201 Created` / `200 OK` | Bounded streaming raw binary (`application/octet-stream`) CSV/XLSX source snapshot ingestion with envelope validation, SHA-256 verification, atomic SQLite metadata commit, and idempotent replay (`200`). See [SECURE_INGESTION.md](SECURE_INGESTION.md). |
| `GET` | `/api/v1/source-snapshots/{snapshot_id}/connector-info` | `200 OK` | Read-only inspection of a verified source snapshot (`csv` delimiter discovery / `xlsx` worksheets, `date_system`, default config, and selection requirement). See [DATA_CONNECTORS.md](DATA_CONNECTORS.md). |
| `POST` | `/api/v1/source-snapshots/{snapshot_id}/materialize` | `201 Created` / `200 OK` | Verifies mutation credentials, runs isolated CSV/XLSX connector worker, validates canonical nullable `String` Zstd Parquet, and commits provenance (`201`) or reuses verified output (`200`). See [DATA_CONNECTORS.md](DATA_CONNECTORS.md). |
| `GET` | `/api/v1/datasets`, `/datasets/{dataset_id}`, `/datasets/{dataset_id}/snapshots`, `/source-snapshots/{snapshot_id}`, `/source-snapshots/{snapshot_id}/materializations`, `/materializations/{materialization_id}`, `/materializations/{materialization_id}/schema` | `200 OK` | Read-only keyset-paginated dataset registry, snapshot/materialization histories, detail inspection (`level_1_presence`), and registered schema endpoints with cross-origin metadata guards and `Cache-Control: no-store`. See [DATASET_MANAGEMENT.md](DATASET_MANAGEMENT.md). |
| `GET` | `/api/v1/materializations/{materialization_id}/preview` | `200 OK` | Read-only Level 2 checksum-verified bounded Parquet preview with ordered literal column projection, UTF-8 truncation, `1 MiB` serialized wire-byte budget enforcement, authoritative source-row mapping, and `no-store` headers on successes and errors. See [DATA_PREVIEWS.md](DATA_PREVIEWS.md). |
| `GET` | `/api/v1/datasets/{dataset_id}/deletion-plan` | `200 OK` | Non-destructive dataset dependency accounting, Level 1 ownership/safety inspection, deterministic plan fingerprint, and `no-store` headers (`execution_available=true`). See [DATASET_DELETION.md](DATASET_DELETION.md). |
| `POST` | `/api/v1/datasets/{dataset_id}/deletion-authorization` | `200 OK` | Mutation-protected revalidation under workspace lock issuing an expiring HMAC-SHA256 confirmation token bound to `plan_fingerprint` (`no-store`; rejects stale/blocked plans `409`). See [DATASET_DELETION.md](DATASET_DELETION.md). |
| `POST` | `/api/v1/datasets/{dataset_id}/deletion-execution` | `200 OK` / `202` | Crash-safe authorized dataset deletion execution with atomic nonce consumption, exact token replay, and staging/metadata recovery. See [DATASET_DELETION.md](DATASET_DELETION.md). |
| `GET` | `/api/v1/deletion-operations/{operation_id}` | `200 OK` | Non-sensitive durable deletion operation status and completion receipt (`no-store`). See [DATASET_DELETION.md](DATASET_DELETION.md). |
| `POST` | `/api/v1/materializations/{materialization_id}/profiles` | `201 Created` / `200 OK` | Mutation-protected supervised manual aggregate profiling execution (`201`) or exact identity reuse (`200`), `no-store`. See [DATA_PROFILING.md](DATA_PROFILING.md). |
| `GET` | `/api/v1/materializations/{materialization_id}/profiles` | `200 OK` | Read-only bounded keyset-paginated profile history summaries (`no-store`). See [DATA_PROFILING.md](DATA_PROFILING.md). |
| `GET` | `/api/v1/profiles/{profile_id}` | `200 OK` | Read-only verified aggregate profile detail payload (`no-store`). See [DATA_PROFILING.md](DATA_PROFILING.md). |
| `POST` | `/api/v1/profiles/{profile_id}/assessments` | `201 Created` / `200 OK` | Mutation-protected deterministic quality assessment execution (`201`) or Level-2-verified exact reuse (`200`), `no-store`. See [DATA_QUALITY_ASSESSMENT.md](DATA_QUALITY_ASSESSMENT.md). |
| `GET` | `/api/v1/profiles/{profile_id}/assessments` | `200 OK` | Read-only keyset-paginated quality assessment history summaries without multi-MB JSON (`no-store`). See [DATA_QUALITY_ASSESSMENT.md](DATA_QUALITY_ASSESSMENT.md). |
| `GET` | `/api/v1/quality-assessments/{assessment_id}` | `200 OK` | Read-only integrity-verified quality assessment summary and outcome flags (`no-store`). See [DATA_QUALITY_ASSESSMENT.md](DATA_QUALITY_ASSESSMENT.md). |
| `GET` | `/api/v1/quality-assessments/{assessment_id}/observations` | `200 OK` | Read-only filtered, offset-paginated, 1 MiB byte-budgeted quality observations (`no-store`). See [DATA_QUALITY_ASSESSMENT.md](DATA_QUALITY_ASSESSMENT.md). |
| `GET` | `/api/v1/quality-assessments/{assessment_id}/outcomes` | `200 OK` | Read-only filtered, offset-paginated, 1 MiB byte-budgeted rule evaluation outcomes (`no-store`). See [DATA_QUALITY_ASSESSMENT.md](DATA_QUALITY_ASSESSMENT.md). |
| `POST` | `/api/v1/materializations/{materialization_id}/transformations/plan` | `200 OK` | Read-only dry-run transformation validation, schema preview, and identity fingerprint calculation (`no-store`). See [DATA_TRANSFORMATIONS.md](DATA_TRANSFORMATIONS.md). |
| `POST` | `/api/v1/materializations/{materialization_id}/transformations/authorize` | `200 OK` | Mutation-protected validation issuing an expiring single-use HMAC-SHA256 `lh_trauth_v1` confirmation token (`no-store`). See [DATA_TRANSFORMATIONS.md](DATA_TRANSFORMATIONS.md). |
| `POST` | `/api/v1/materializations/{materialization_id}/transformations/execute` | `201 Created` / `200 OK` | Authorized isolated transformation execution publishing immutable `transformed_tabular_v1` Zstd Parquet (`201`) or verified exact reuse/replay (`200`), `no-store`. See [DATA_TRANSFORMATIONS.md](DATA_TRANSFORMATIONS.md). |
| `GET` | `/api/v1/materializations/{materialization_id}/transformations` | `200 OK` | Read-only keyset-paginated transformation execution history (`no-store`). See [DATA_TRANSFORMATIONS.md](DATA_TRANSFORMATIONS.md). |
| `GET` | `/api/v1/transformations/{execution_id}` | `200 OK` | Read-only Level 2 integrity-verified transformation execution detail and accounting summary (`no-store`). See [DATA_TRANSFORMATIONS.md](DATA_TRANSFORMATIONS.md). |
| `GET` | `/api/v1/transformations/{execution_id}/lineage` | `200 OK` | Read-only offset-paginated, 1 MiB byte-budgeted source-row transformation lineage (`no-store`). See [DATA_TRANSFORMATIONS.md](DATA_TRANSFORMATIONS.md). |
| `POST` | `/api/v1/profiles/{profile_id}/recommendations` | `201 Created` / `200 OK` | Mutation-protected deterministic recommendation generation from verified `v2` profile (+ optional compatible assessment) with immutable persistence (`201`) or exact reuse (`200`), `no-store`. |
| `GET` | `/api/v1/profiles/{profile_id}/recommendations`, `/api/v1/materializations/{materialization_id}/recommendations` | `200 OK` | Read-only keyset-paginated, `1 MiB` byte-budgeted recommendation-set history summaries (`no-store`). |
| `GET` | `/api/v1/recommendation-sets/{recommendation_set_id}` | `200 OK` | Read-only integrity-verified persisted recommendation-set summary and parent ownership validation (`no-store`). |
| `GET` | `/api/v1/recommendation-sets/{recommendation_set_id}/items` | `200 OK` | Read-only filtered, offset-paginated, `1 MiB` byte-budgeted recommendation items without raw cell values (`no-store`). |
| `POST` | `/api/v1/recommendation-sets/{recommendation_set_id}/items/{recommendation_id}/preview` | `200 OK` | Supervised read-only transformation impact simulation for one verified executable recommendation item (`no-store`; never authorizes or executes). |
| `POST` | `/api/v1/materializations/{materialization_id}/transformations/preview` | `200 OK` | Supervised read-only transformation impact simulation for any valid Part 3.3 single-step configuration (`no-store`; never authorizes or executes). |
| `GET` | `/docs`, `/openapi.json` | `200 OK` | Interactive Swagger UI and machine-readable OpenAPI schema. |

*(Note: `/docs` Swagger UI assets depend on external CDN JS/CSS unless bundled later; `/openapi.json` and all `/api/v1/*` endpoints work fully offline.)*

## 3. Structured Error Contract

All error responses use `ErrorResponse` (`X-Request-ID` header always included):

```json
{
  "error": {
    "code": "RESOURCE_NOT_FOUND",
    "message": "Safe public message.",
    "request_id": "req_0123456789abcdef"
  }
}
```

- `LighthouseError` maps `INVALID_INPUT` / `INVALID_IDENTIFIER` / `UNSAFE_PATH` / `UNSUPPORTED_OPERATION` / `INVALID_FILENAME` / `EMPTY_UPLOAD` -> `400`, `UNAUTHORIZED_MUTATION` / `INVALID_DELETION_AUTHORIZATION` / `INVALID_TRANSFORMATION_AUTHORIZATION` -> `403`, `RESOURCE_NOT_FOUND` -> `404`, `REQUEST_TIMEOUT` / `WORKER_TIMEOUT` / `PROFILING_TIMEOUT` -> `408`, `STATE_CONFLICT` / `INGESTION_BUSY` / `IDEMPOTENCY_CONFLICT` / `CONNECTOR_SELECTION_REQUIRED` / `CONNECTOR_BUSY` / `PREVIEW_BUSY` / `DELETION_BUSY` / `DELETION_BLOCKED` / `STALE_DELETION_PLAN` / `PROFILING_BUSY` / `QUALITY_ASSESSMENT_BUSY` / `TRANSFORMATION_BUSY` / `TRANSFORMATION_AUTHORIZATION_CONSUMED` / `STALE_TRANSFORMATION_PLAN` -> `409`, `PROFILING_CANCELLED` / `QUALITY_ASSESSMENT_CANCELLED` / `TRANSFORMATION_CANCELLED` -> `499`, `PAYLOAD_TOO_LARGE` / `PROFILING_RESOURCE_LIMIT_EXCEEDED` / `QUALITY_ASSESSMENT_RESOURCE_LIMIT_EXCEEDED` -> `413`, `UNSUPPORTED_FORMAT` -> `415`, `DATA_INTEGRITY` / `UNSAFE_ARCHIVE` / `CONNECTOR_VALIDATION_FAILED` / `PROFILING_INVALID_RESULT` / `PROFILE_INTEGRITY_FAILED` / `QUALITY_ASSESSMENT_INTEGRITY_FAILED` / `TRANSFORMATION_INTEGRITY_FAILED` -> `422`, `INVALID_CONFIGURATION` / `SERVICE_UNAVAILABLE` / `STORAGE_WRITE_FAILED` / `WORKER_FAILED` / `PROFILING_WORKER_FAILED` -> `503`, `INSUFFICIENT_STORAGE` -> `507`, `INTERNAL_ERROR` -> `500`.
- `RequestValidationError` (`422`, `VALIDATION_ERROR`) returns controlled `error_count` and Pydantic `error_types` only—never echoed keys, nested dictionary paths, or submitted input values.
- `StarletteHTTPException` preserves framework headers (e.g., `Allow` on `405`).
- Unexpected exceptions (`500`) log structured safe metadata internally and return a generic message without tracebacks or `internal_detail`.

## 4. Request Correlation & Privacy Diagnostics

- Incoming client `X-Request-ID` headers are ignored; the server always generates a fresh `req_<16-hex>` correlation ID per request so external callers cannot inject unvalidated values into responses or logs.
- Request middleware measures duration with `time.perf_counter()` and logs only `http_method`, matched `route_template`, `http_status`, `duration_ms`, `stage`, `event_outcome`, and `request_id`. Raw URLs, query strings, bodies, cookies, and headers are never logged.

## 5. Local-First Network Security

- **Binding**: Default server binds strictly to `127.0.0.1:8000` with `--no-access-log`.
- **Host validation**: `TrustedHostMiddleware` defaults to `("127.0.0.1", "localhost", "[::1]", "::1")`, rejecting unexpected `Host` headers (`400`) to mitigate DNS rebinding.
- **CORS**: Disabled by default (`cors_allowed_origins=()`). When configured explicitly, wildcards and `allow_credentials=True` are disallowed.
- **Mutating endpoint defense (`Part 2.1`)**: Implemented in `lighthouse_engine.api.security` for `/api/v1/security/mutation-token` and `POST /api/v1/datasets/ingest`. Enforces exact `AppConfig.trusted_origins` (`("http://127.0.0.1:5173",)` by default) or explicit `X-Lighthouse-Client: cli` policy (no browser `Sec-Fetch-*` signals), required `X-Lighthouse-Request: 1`, process-scoped `X-Lighthouse-Mutation-Token` (`secrets.token_urlsafe(32)`), and strict `Content-Type: application/octet-stream` without compression (`Content-Encoding` empty or `identity`). See [SECURE_INGESTION.md](SECURE_INGESTION.md).

## 6. Commands (`backend/`)

```powershell
# Synchronize locked dependencies
uv sync --locked

# Launch local server (loopback only, no unsafe access log)
uv run --locked uvicorn lighthouse_engine.api.app:create_app --factory --host 127.0.0.1 --port 8000 --no-access-log

# Run automated tests, Ruff, and Mypy
uv run --locked pytest -q
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy
```