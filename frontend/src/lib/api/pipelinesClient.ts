import {
  API_BASE_PATH,
  DEFAULT_TIMEOUT_MS,
  LighthouseApiError,
  type ApiCallResult,
} from "./client";
import { parseProxyErrorPayload, parseSafeErrorPayload, validateRequestId } from "./contracts";
import { fetchMutationToken } from "./datasetsClient";
import {
  parsePipelineApprovalDecision,
  parsePipelineAuthorizationResponse,
  parsePipelineDetailResponse,
  parsePipelineExecutionReceipt,
  parsePipelineListResponse,
  parsePipelineRecoveryDecisionResponse,
  parsePipelineRecoveryRecord,
  parsePipelineSummary,
  parsePipelineVersionDetailResponse,
  parsePipelineVersionSummary,
  parseSchemaDriftReport,
  type PipelineApprovalDecision,
  type PipelineApprovalDecisionRequest,
  type PipelineAuthorizationResponse,
  type PipelineCreateRequest,
  type PipelineDetailResponse,
  type PipelineExecutionReceipt,
  type PipelineListResponse,
  type PipelineRecoveryDecisionResponse,
  type PipelineRecoveryRecord,
  type PipelineSummary,
  type PipelineVersionCreateRequest,
  type PipelineVersionDetailResponse,
  type PipelineVersionSummary,
  type SchemaDriftReport,
} from "./pipelinesContracts";

const WORKER_TIMEOUT_MS = 60_000;

async function pipelineRequest<T>(options: {
  method: "GET" | "POST";
  path: string;
  headers?: Record<string, string>;
  body?: string;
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

export async function fetchPipelinesList(options?: {
  limit?: number;
  cursor?: string | null;
  signal?: AbortSignal;
}): Promise<ApiCallResult<PipelineListResponse>> {
  const params = new URLSearchParams();
  params.set("limit", String(options?.limit ?? 50));
  if (options?.cursor) {
    params.set("cursor", options.cursor);
  }
  return pipelineRequest({
    method: "GET",
    path: `/pipelines?${params.toString()}`,
    ...(options?.signal ? { signal: options.signal } : {}),
    parse: parsePipelineListResponse,
  });
}

export async function createPipeline(
  payload: PipelineCreateRequest,
): Promise<ApiCallResult<PipelineSummary>> {
  const token = await fetchMutationToken();
  return pipelineRequest({
    method: "POST",
    path: "/pipelines",
    acceptStatuses: [201],
    headers: {
      "Content-Type": "application/json",
      "X-Lighthouse-Mutation-Token": token,
    },
    body: JSON.stringify(payload),
    parse: parsePipelineSummary,
  });
}

export async function fetchPipelineDetail(
  pipelineId: string,
  signal?: AbortSignal,
): Promise<ApiCallResult<PipelineDetailResponse>> {
  return pipelineRequest({
    method: "GET",
    path: `/pipelines/${encodeURIComponent(pipelineId)}?limit=50`,
    ...(signal ? { signal } : {}),
    parse: parsePipelineDetailResponse,
  });
}

export async function createPipelineVersion(
  pipelineId: string,
  payload: PipelineVersionCreateRequest,
): Promise<ApiCallResult<PipelineVersionSummary>> {
  const token = await fetchMutationToken();
  return pipelineRequest({
    method: "POST",
    path: `/pipelines/${encodeURIComponent(pipelineId)}/versions`,
    acceptStatuses: [201],
    headers: {
      "Content-Type": "application/json",
      "X-Lighthouse-Mutation-Token": token,
    },
    body: JSON.stringify(payload),
    parse: parsePipelineVersionSummary,
  });
}

export async function fetchPipelineVersionDetail(
  pipelineId: string,
  versionId: string,
  signal?: AbortSignal,
): Promise<ApiCallResult<PipelineVersionDetailResponse>> {
  return pipelineRequest({
    method: "GET",
    path: `/pipelines/${encodeURIComponent(pipelineId)}/versions/${encodeURIComponent(versionId)}`,
    ...(signal ? { signal } : {}),
    parse: parsePipelineVersionDetailResponse,
  });
}

export async function applyPipelineApprovalDecision(
  pipelineId: string,
  versionId: string,
  payload: PipelineApprovalDecisionRequest,
): Promise<ApiCallResult<PipelineApprovalDecision>> {
  const token = await fetchMutationToken();
  return pipelineRequest({
    method: "POST",
    path: `/pipelines/${encodeURIComponent(pipelineId)}/versions/${encodeURIComponent(versionId)}/approval`,
    headers: {
      "Content-Type": "application/json",
      "X-Lighthouse-Mutation-Token": token,
    },
    body: JSON.stringify(payload),
    parse: parsePipelineApprovalDecision,
  });
}

export async function authorizePipelineExecution(
  pipelineId: string,
  versionId: string,
  payload: { materialization_id: string; explicit_confirmation: boolean },
): Promise<ApiCallResult<PipelineAuthorizationResponse>> {
  const token = await fetchMutationToken();
  return pipelineRequest({
    method: "POST",
    path: `/pipelines/${encodeURIComponent(pipelineId)}/versions/${encodeURIComponent(versionId)}/authorize`,
    headers: {
      "Content-Type": "application/json",
      "X-Lighthouse-Mutation-Token": token,
    },
    body: JSON.stringify(payload),
    parse: parsePipelineAuthorizationResponse,
  });
}

export async function executeAuthorizedPipeline(
  pipelineId: string,
  versionId: string,
  payload: {
    materialization_id: string;
    confirmation_token: string;
    explicit_confirmation: boolean;
  },
): Promise<ApiCallResult<PipelineExecutionReceipt>> {
  const token = await fetchMutationToken();
  return pipelineRequest({
    method: "POST",
    path: `/pipelines/${encodeURIComponent(pipelineId)}/versions/${encodeURIComponent(versionId)}/execute`,
    timeoutMs: WORKER_TIMEOUT_MS,
    headers: {
      "Content-Type": "application/json",
      "X-Lighthouse-Mutation-Token": token,
    },
    body: JSON.stringify(payload),
    parse: parsePipelineExecutionReceipt,
  });
}

export async function fetchPipelineSchemaDrift(
  pipelineId: string,
  versionId: string,
  materializationId: string,
  signal?: AbortSignal,
): Promise<ApiCallResult<SchemaDriftReport>> {
  const params = new URLSearchParams({ materialization_id: materializationId });
  return pipelineRequest({
    method: "GET",
    path: `/pipelines/${encodeURIComponent(pipelineId)}/versions/${encodeURIComponent(versionId)}/schema-drift?${params.toString()}`,
    ...(signal ? { signal } : {}),
    parse: parseSchemaDriftReport,
  });
}

export async function submitPipelineRecoveryDecision(
  pipelineId: string,
  versionId: string,
  payload: {
    materialization_id: string;
    proposed_mapping: Record<string, string>;
    decision: "approve" | "reject";
    explicit_confirmation: boolean;
    decided_by: string;
    decision_note: string;
    recovery_id?: string;
  },
): Promise<ApiCallResult<PipelineRecoveryDecisionResponse>> {
  const token = await fetchMutationToken();
  return pipelineRequest({
    method: "POST",
    path: `/pipelines/${encodeURIComponent(pipelineId)}/versions/${encodeURIComponent(versionId)}/recovery-decision`,
    headers: {
      "Content-Type": "application/json",
      "X-Lighthouse-Mutation-Token": token,
    },
    body: JSON.stringify(payload),
    parse: parsePipelineRecoveryDecisionResponse,
  });
}

export async function fetchPipelineRecoveryApproval(
  pipelineId: string,
  versionId: string,
  recoveryId: string,
  signal?: AbortSignal,
): Promise<ApiCallResult<PipelineRecoveryRecord>> {
  return pipelineRequest({
    method: "GET",
    path: `/pipelines/${encodeURIComponent(pipelineId)}/versions/${encodeURIComponent(versionId)}/recovery-approvals/${encodeURIComponent(recoveryId)}`,
    ...(signal ? { signal } : {}),
    parse: parsePipelineRecoveryRecord,
  });
}

export async function executePipelineWithRecovery(
  pipelineId: string,
  versionId: string,
  payload: {
    materialization_id: string;
    recovery_id: string;
    recovery_token: string;
    proposed_mapping: Record<string, string>;
    explicit_confirmation: boolean;
  },
): Promise<ApiCallResult<PipelineExecutionReceipt>> {
  const token = await fetchMutationToken();
  return pipelineRequest({
    method: "POST",
    path: `/pipelines/${encodeURIComponent(pipelineId)}/versions/${encodeURIComponent(versionId)}/execute-recovery`,
    timeoutMs: WORKER_TIMEOUT_MS,
    headers: {
      "Content-Type": "application/json",
      "X-Lighthouse-Mutation-Token": token,
    },
    body: JSON.stringify(payload),
    parse: parsePipelineExecutionReceipt,
  });
}
