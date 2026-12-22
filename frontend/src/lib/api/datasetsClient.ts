import {
  API_BASE_PATH,
  DEFAULT_TIMEOUT_MS,
  LighthouseApiError,
  type ApiCallResult,
} from "./client";
import { parseProxyErrorPayload, parseSafeErrorPayload, validateRequestId } from "./contracts";
import {
  expectObjectWithKeys,
  type CanonicalPreviewResponse,
  type ConnectorInfoResponse,
  type DatasetDeletionPlanResponse,
  type DatasetDetailResponse,
  type DatasetRegistryResponse,
  type DeletionAuthorizationResponse,
  type DeletionOperationStatusResponse,
  type IngestionReceiptResponse,
  type MaterializationReceiptResponse,
  type MaterializeSnapshotRequest,
  type MutationTokenResponse,
  type ProfilingDetailResponse,
  type ProfilingExecutionResponse,
  type ProfilingHistoryResponse,
  type QualityAssessmentExecutionResponse,
  type QualityAssessmentHistoryResponse,
  type QualityAssessmentSummaryResponse,
  type QualityObservationsResponse,
  type QualityOutcomesResponse,
  type RegisteredSchemaResponse,
  type SnapshotHistoryResponse,
} from "./datasetsContracts";

const WORKER_TIMEOUT_MS = 60_000;

async function apiRequest<T>(options: {
  method: "GET" | "POST";
  path: string;
  headers?: Record<string, string>;
  body?: BodyInit | null;
  acceptStatuses?: readonly number[];
  timeoutMs?: number;
  signal?: AbortSignal;
  parse: (data: unknown) => T | null;
}): Promise<ApiCallResult<T>> {
  const {
    method,
    path,
    headers = {},
    body,
    acceptStatuses = [200],
    timeoutMs = DEFAULT_TIMEOUT_MS,
    signal,
    parse,
  } = options;

  const controller = new AbortController();
  const timeoutState = { triggered: false };
  const onExternalAbort = () => {
    controller.abort();
  };
  if (signal) {
    if (signal.aborted) {
      throw new LighthouseApiError("cancelled", "Request was cancelled.");
    }
    signal.addEventListener("abort", onExternalAbort, { once: true });
  }
  const timer = window.setTimeout(() => {
    timeoutState.triggered = true;
    controller.abort();
  }, timeoutMs);

  let response: Response;
  let rawText: string;
  try {
    response = await fetch(`${API_BASE_PATH}${path}`, {
      method,
      headers: {
        Accept: "application/json",
        "X-Lighthouse-Request": "1",
        ...headers,
      },
      ...(body !== undefined ? { body } : {}),
      signal: controller.signal,
    });
    rawText = await response.text();
  } catch (err) {
    if (timeoutState.triggered) {
      throw new LighthouseApiError("timeout", "Local backend request timed out.");
    }
    if (signal?.aborted || (err instanceof DOMException && err.name === "AbortError")) {
      throw new LighthouseApiError("cancelled", "Request was cancelled.");
    }
    throw new LighthouseApiError("network", "Unable to reach the local backend service.");
  } finally {
    window.clearTimeout(timer);
    if (signal) {
      signal.removeEventListener("abort", onExternalAbort);
    }
  }

  const isMarkedProxyError = response.headers.get("X-Lighthouse-Proxy-Error") === "true";
  const headerReqId = isMarkedProxyError
    ? null
    : validateRequestId(response.headers.get("X-Request-ID"));

  let parsedJson: unknown;
  try {
    parsedJson = JSON.parse(rawText);
  } catch {
    throw new LighthouseApiError(
      acceptStatuses.includes(response.status) ? "invalid_json" : "http_error",
      `Local backend returned non-JSON HTTP ${String(response.status)}.`,
      { httpStatus: response.status, requestId: headerReqId },
    );
  }

  if (isMarkedProxyError) {
    const proxyErr = parseProxyErrorPayload(parsedJson);
    if (proxyErr) {
      throw new LighthouseApiError(
        proxyErr.code === "PROXY_UPSTREAM_TIMEOUT" ? "timeout" : "proxy_unavailable",
        proxyErr.message,
        { httpStatus: response.status, errorCode: proxyErr.code, requestId: null },
      );
    }
  }

  if (!acceptStatuses.includes(response.status)) {
    const safeErr = parseSafeErrorPayload(parsedJson);
    throw new LighthouseApiError(
      "http_error",
      safeErr?.message ?? `Local backend returned HTTP ${String(response.status)}.`,
      {
        httpStatus: response.status,
        errorCode: safeErr?.code ?? `HTTP_${String(response.status)}`,
        requestId: safeErr?.requestId ?? headerReqId,
      },
    );
  }

  const validated = parse(parsedJson);
  if (validated === null) {
    throw new LighthouseApiError(
      "invalid_schema",
      "Local backend response did not match the expected contract.",
      { httpStatus: response.status, requestId: headerReqId },
    );
  }
  return { data: validated, httpStatus: response.status, requestId: headerReqId };
}

export async function fetchMutationToken(signal?: AbortSignal): Promise<string> {
  const res = await apiRequest<MutationTokenResponse>({
    method: "GET",
    path: "/security/mutation-token",
    ...(signal ? { signal } : {}),
    parse: (d) =>
      expectObjectWithKeys<MutationTokenResponse>(d, [
        "token",
        "header_name",
        "required_header_name",
        "required_header_value",
      ]),
  });
  return res.data.token;
}

export async function fetchDatasetsRegistry(
  options?: { limit?: number; cursor?: string | null; signal?: AbortSignal },
): Promise<ApiCallResult<DatasetRegistryResponse>> {
  const params = new URLSearchParams();
  params.set("limit", String(options?.limit ?? 50));
  if (options?.cursor) {
    params.set("cursor", options.cursor);
  }
  return apiRequest({
    method: "GET",
    path: `/datasets?${params.toString()}`,
    ...(options?.signal ? { signal: options.signal } : {}),
    parse: (d) =>
      expectObjectWithKeys<DatasetRegistryResponse>(d, ["items", "limit", "sort", "has_more"]),
  });
}

export async function fetchDatasetDetail(
  datasetId: string,
  signal?: AbortSignal,
): Promise<ApiCallResult<DatasetDetailResponse>> {
  return apiRequest({
    method: "GET",
    path: `/datasets/${encodeURIComponent(datasetId)}`,
    ...(signal ? { signal } : {}),
    parse: (d) =>
      expectObjectWithKeys<DatasetDetailResponse>(d, [
        "dataset_id",
        "name",
        "snapshot_count",
        "successful_materialization_count",
        "latest_source_processing_status",
      ]),
  });
}

export async function fetchDatasetSnapshots(
  datasetId: string,
  signal?: AbortSignal,
): Promise<ApiCallResult<SnapshotHistoryResponse>> {
  return apiRequest({
    method: "GET",
    path: `/datasets/${encodeURIComponent(datasetId)}/snapshots?limit=50`,
    ...(signal ? { signal } : {}),
    parse: (d) =>
      expectObjectWithKeys<SnapshotHistoryResponse>(d, [
        "dataset_id",
        "items",
        "limit",
        "has_more",
      ]),
  });
}

export async function ingestSourceFile(params: {
  file: File;
  datasetName: string;
  idempotencyKey?: string;
}): Promise<ApiCallResult<IngestionReceiptResponse>> {
  const token = await fetchMutationToken();
  const idemKey =
    params.idempotencyKey ??
    `ui-ing-${String(Date.now())}-${Math.random().toString(36).slice(2, 10)}`;
  const rawBytes = await params.file.arrayBuffer();
  return apiRequest({
    method: "POST",
    path: "/datasets/ingest",
    acceptStatuses: [200, 201],
    timeoutMs: WORKER_TIMEOUT_MS,
    headers: {
      "Content-Type": "application/octet-stream",
      "X-Lighthouse-Mutation-Token": token,
      "X-Lighthouse-Filename": params.file.name,
      "X-Lighthouse-Dataset-Name": params.datasetName.trim(),
      "Idempotency-Key": idemKey,
    },
    body: rawBytes,
    parse: (d) =>
      expectObjectWithKeys<IngestionReceiptResponse>(d, [
        "dataset_id",
        "snapshot_id",
        "artifact_id",
        "source_format",
        "byte_size",
        "sha256_hex",
      ]),
  });
}

export async function fetchConnectorInfo(
  snapshotId: string,
  signal?: AbortSignal,
): Promise<ApiCallResult<ConnectorInfoResponse>> {
  return apiRequest({
    method: "GET",
    path: `/source-snapshots/${encodeURIComponent(snapshotId)}/connector-info`,
    timeoutMs: WORKER_TIMEOUT_MS,
    ...(signal ? { signal } : {}),
    parse: (d) =>
      expectObjectWithKeys<ConnectorInfoResponse>(d, [
        "snapshot_id",
        "dataset_id",
        "source_format",
        "worksheets",
        "default_config",
        "diagnostics",
      ]),
  });
}

export async function materializeSnapshot(
  snapshotId: string,
  payload: MaterializeSnapshotRequest,
): Promise<ApiCallResult<MaterializationReceiptResponse>> {
  const token = await fetchMutationToken();
  return apiRequest({
    method: "POST",
    path: `/source-snapshots/${encodeURIComponent(snapshotId)}/materialize`,
    acceptStatuses: [200, 201],
    timeoutMs: WORKER_TIMEOUT_MS,
    headers: {
      "Content-Type": "application/json",
      "X-Lighthouse-Mutation-Token": token,
    },
    body: JSON.stringify(payload),
    parse: (d) =>
      expectObjectWithKeys<MaterializationReceiptResponse>(d, [
        "dataset_id",
        "source_snapshot_id",
        "materialization_id",
        "derived_artifact_id",
        "row_count",
        "column_count",
      ]),
  });
}

export async function fetchMaterializationSchema(
  materializationId: string,
  signal?: AbortSignal,
): Promise<ApiCallResult<RegisteredSchemaResponse>> {
  return apiRequest({
    method: "GET",
    path: `/materializations/${encodeURIComponent(materializationId)}/schema`,
    ...(signal ? { signal } : {}),
    parse: (d) =>
      expectObjectWithKeys<RegisteredSchemaResponse>(d, [
        "materialization_id",
        "schema_fingerprint",
        "columns",
        "row_count",
        "column_count",
      ]),
  });
}

export async function fetchMaterializationPreview(params: {
  materializationId: string;
  offset?: number;
  limit?: number;
  signal?: AbortSignal;
}): Promise<ApiCallResult<CanonicalPreviewResponse>> {
  const qs = new URLSearchParams();
  qs.set("offset", String(params.offset ?? 0));
  qs.set("limit", String(params.limit ?? 25));
  return apiRequest({
    method: "GET",
    path: `/materializations/${encodeURIComponent(params.materializationId)}/preview?${qs.toString()}`,
    timeoutMs: WORKER_TIMEOUT_MS,
    ...(params.signal ? { signal: params.signal } : {}),
    parse: (d) =>
      expectObjectWithKeys<CanonicalPreviewResponse>(d, [
        "materialization_id",
        "total_rows",
        "total_columns",
        "selected_columns",
        "rows",
        "has_more",
      ]),
  });
}

export async function fetchProfilingHistory(
  materializationId: string,
  signal?: AbortSignal,
): Promise<ApiCallResult<ProfilingHistoryResponse>> {
  return apiRequest({
    method: "GET",
    path: `/materializations/${encodeURIComponent(materializationId)}/profiles?limit=25`,
    ...(signal ? { signal } : {}),
    parse: (d) => expectObjectWithKeys<ProfilingHistoryResponse>(d, ["items"]),
  });
}

export async function runMaterializationProfile(
  materializationId: string,
): Promise<ApiCallResult<ProfilingExecutionResponse>> {
  const token = await fetchMutationToken();
  return apiRequest({
    method: "POST",
    path: `/materializations/${encodeURIComponent(materializationId)}/profiles`,
    acceptStatuses: [200, 201],
    timeoutMs: WORKER_TIMEOUT_MS,
    headers: {
      "Content-Type": "application/json",
      "X-Lighthouse-Mutation-Token": token,
    },
    body: JSON.stringify({}),
    parse: (d) =>
      expectObjectWithKeys<ProfilingExecutionResponse>(d, [
        "profile_id",
        "materialization_id",
        "algorithm_version",
        "summary",
      ]),
  });
}

export async function fetchProfileDetail(
  profileId: string,
  signal?: AbortSignal,
): Promise<ApiCallResult<ProfilingDetailResponse>> {
  return apiRequest({
    method: "GET",
    path: `/profiles/${encodeURIComponent(profileId)}`,
    ...(signal ? { signal } : {}),
    parse: (d) =>
      expectObjectWithKeys<ProfilingDetailResponse>(d, [
        "profile_id",
        "materialization_id",
        "profile",
        "algorithm_version",
      ]),
  });
}

export async function fetchProfileAssessments(
  profileId: string,
  signal?: AbortSignal,
): Promise<ApiCallResult<QualityAssessmentHistoryResponse>> {
  return apiRequest({
    method: "GET",
    path: `/profiles/${encodeURIComponent(profileId)}/assessments?limit=25`,
    ...(signal ? { signal } : {}),
    parse: (d) => expectObjectWithKeys<QualityAssessmentHistoryResponse>(d, ["items"]),
  });
}

export async function runProfileQualityAssessment(
  profileId: string,
): Promise<ApiCallResult<QualityAssessmentExecutionResponse>> {
  const token = await fetchMutationToken();
  return apiRequest({
    method: "POST",
    path: `/profiles/${encodeURIComponent(profileId)}/assessments`,
    acceptStatuses: [200, 201],
    timeoutMs: WORKER_TIMEOUT_MS,
    headers: {
      "Content-Type": "application/json",
      "X-Lighthouse-Mutation-Token": token,
    },
    body: JSON.stringify({}),
    parse: (d) =>
      expectObjectWithKeys<QualityAssessmentExecutionResponse>(d, [
        "assessment_id",
        "profile_id",
        "observation_count",
        "summary",
      ]),
  });
}

export async function fetchQualityAssessmentSummary(
  assessmentId: string,
  signal?: AbortSignal,
): Promise<ApiCallResult<QualityAssessmentSummaryResponse>> {
  return apiRequest({
    method: "GET",
    path: `/quality-assessments/${encodeURIComponent(assessmentId)}`,
    ...(signal ? { signal } : {}),
    parse: (d) =>
      expectObjectWithKeys<QualityAssessmentSummaryResponse>(d, [
        "assessment_id",
        "profile_id",
        "materialization_id",
        "assessment_result_sha256",
        "observation_count",
        "summary",
        "outcome_conditions",
        "created_at_utc",
      ]),
  });
}

export async function fetchQualityAssessmentObservations(params: {
  assessmentId: string;
  limit?: number;
  offset?: number;
  scope?: string;
  columnName?: string;
  availability?: string;
  metricId?: string;
  signal?: AbortSignal;
}): Promise<ApiCallResult<QualityObservationsResponse>> {
  const qs = new URLSearchParams();
  qs.set("limit", String(params.limit ?? 25));
  qs.set("offset", String(params.offset ?? 0));
  if (params.scope) qs.set("scope", params.scope);
  if (params.columnName) qs.set("column_name", params.columnName);
  if (params.availability) qs.set("availability", params.availability);
  if (params.metricId) qs.set("metric_id", params.metricId);
  return apiRequest({
    method: "GET",
    path: `/quality-assessments/${encodeURIComponent(params.assessmentId)}/observations?${qs.toString()}`,
    ...(params.signal ? { signal: params.signal } : {}),
    parse: (d) =>
      expectObjectWithKeys<QualityObservationsResponse>(d, [
        "assessment_id",
        "profile_id",
        "items",
        "limit",
        "offset",
        "returned_count",
        "total_count",
        "unfiltered_total_count",
        "has_more",
        "response_budget_limited",
      ]),
  });
}

export async function fetchQualityAssessmentOutcomes(params: {
  assessmentId: string;
  limit?: number;
  offset?: number;
  status?: string;
  severity?: string;
  metricId?: string;
  signal?: AbortSignal;
}): Promise<ApiCallResult<QualityOutcomesResponse>> {
  const qs = new URLSearchParams();
  qs.set("limit", String(params.limit ?? 25));
  qs.set("offset", String(params.offset ?? 0));
  if (params.status) qs.set("status", params.status);
  if (params.severity) qs.set("severity", params.severity);
  if (params.metricId) qs.set("metric_id", params.metricId);
  return apiRequest({
    method: "GET",
    path: `/quality-assessments/${encodeURIComponent(params.assessmentId)}/outcomes?${qs.toString()}`,
    ...(params.signal ? { signal: params.signal } : {}),
    parse: (d) =>
      expectObjectWithKeys<QualityOutcomesResponse>(d, [
        "assessment_id",
        "profile_id",
        "items",
        "limit",
        "offset",
        "returned_count",
        "total_count",
        "unfiltered_total_count",
        "has_more",
        "response_budget_limited",
      ]),
  });
}

export async function fetchDatasetDeletionPlan(
  datasetId: string,
  signal?: AbortSignal,
): Promise<ApiCallResult<DatasetDeletionPlanResponse>> {
  return apiRequest({
    method: "GET",
    path: `/datasets/${encodeURIComponent(datasetId)}/deletion-plan`,
    ...(signal ? { signal } : {}),
    parse: (d) =>
      expectObjectWithKeys<DatasetDeletionPlanResponse>(d, [
        "dataset_id",
        "eligibility",
        "plan_fingerprint",
        "impact",
        "warnings",
        "blockers",
      ]),
  });
}

export async function executeSafeDatasetDeletion(params: {
  datasetId: string;
  planFingerprint: string;
}): Promise<ApiCallResult<DeletionOperationStatusResponse>> {
  const token = await fetchMutationToken();
  const authRes = await apiRequest<DeletionAuthorizationResponse>({
    method: "POST",
    path: `/datasets/${encodeURIComponent(params.datasetId)}/deletion-authorization`,
    timeoutMs: WORKER_TIMEOUT_MS,
    headers: {
      "Content-Type": "application/json",
      "X-Lighthouse-Mutation-Token": token,
    },
    body: JSON.stringify({
      expected_plan_fingerprint: params.planFingerprint,
      explicit_confirmation: true,
    }),
    parse: (d) =>
      expectObjectWithKeys<DeletionAuthorizationResponse>(d, [
        "dataset_id",
        "plan_fingerprint",
        "confirmation_token",
      ]),
  });

  const execToken = await fetchMutationToken();
  return apiRequest<DeletionOperationStatusResponse>({
    method: "POST",
    path: `/datasets/${encodeURIComponent(params.datasetId)}/deletion-execution`,
    timeoutMs: WORKER_TIMEOUT_MS,
    headers: {
      "Content-Type": "application/json",
      "X-Lighthouse-Mutation-Token": execToken,
    },
    body: JSON.stringify({
      expected_plan_fingerprint: params.planFingerprint,
      confirmation_token: authRes.data.confirmation_token,
      explicit_confirmation: true,
    }),
    parse: (d) =>
      expectObjectWithKeys<DeletionOperationStatusResponse>(d, [
        "operation_id",
        "dataset_id",
        "status",
        "metadata_deleted",
      ]),
  });
}
