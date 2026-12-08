import {
  parseHealthResponse,
  parseProxyErrorPayload,
  parseReadinessResponse,
  parseSafeErrorPayload,
  parseSystemInfoResponse,
  validateRequestId,
  type HealthResponse,
  type ReadinessResponse,
  type SystemInfoResponse,
} from "./contracts";

export const API_BASE_PATH = "/api/v1";
export const DEFAULT_TIMEOUT_MS = 5000;

export type ApiErrorKind =
  | "cancelled"
  | "timeout"
  | "network"
  | "proxy_unavailable"
  | "gateway_error"
  | "http_error"
  | "invalid_json"
  | "invalid_schema";

export interface ApiCallResult<T> {
  data: T;
  httpStatus: number;
  requestId: string | null;
}

export class LighthouseApiError extends Error {
  readonly kind: ApiErrorKind;
  readonly httpStatus: number | null;
  readonly errorCode: string | null;
  readonly requestId: string | null;

  constructor(
    kind: ApiErrorKind,
    message: string,
    options?: {
      httpStatus?: number | null;
      errorCode?: string | null;
      requestId?: string | null;
    },
  ) {
    super(message);
    this.name = "LighthouseApiError";
    this.kind = kind;
    this.httpStatus = options?.httpStatus ?? null;
    this.errorCode = options?.errorCode ?? null;
    this.requestId = options?.requestId ?? null;
  }
}

export function isAbortLikeError(error: unknown): boolean {
  if (error instanceof LighthouseApiError && error.kind === "cancelled") {
    return true;
  }
  return error instanceof DOMException && error.name === "AbortError";
}

interface RequestOptions<T> {
  path: string;
  parse: (data: unknown, httpStatus: number) => T | null;
  acceptStatuses?: readonly number[];
  signal?: AbortSignal;
  timeoutMs?: number;
}

async function requestJson<T>({
  path,
  parse,
  acceptStatuses = [200],
  signal,
  timeoutMs = DEFAULT_TIMEOUT_MS,
}: RequestOptions<T>): Promise<ApiCallResult<T>> {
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
      method: "GET",
      headers: { Accept: "application/json" },
      signal: controller.signal,
    });
    // Keep timeout and external abort armed until the response body is read.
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
    const isGatewayStatus = response.status === 502 || response.status === 504;
    if (isGatewayStatus && headerReqId === null) {
      throw new LighthouseApiError(
        "gateway_error",
        `Local API gateway returned HTTP ${String(response.status)} without a structured backend payload.`,
        {
          httpStatus: response.status,
          errorCode: `GATEWAY_${String(response.status)}`,
          requestId: null,
        },
      );
    }
    if (!acceptStatuses.includes(response.status)) {
      if (response.status >= 500 && headerReqId === null) {
        throw new LighthouseApiError(
          "gateway_error",
          `Upstream service or proxy returned non-JSON HTTP ${String(response.status)}.`,
          {
            httpStatus: response.status,
            errorCode: `HTTP_${String(response.status)}`,
            requestId: null,
          },
        );
      }
      throw new LighthouseApiError(
        "http_error",
        `Local backend returned non-JSON HTTP ${String(response.status)}.`,
        {
          httpStatus: response.status,
          requestId: headerReqId,
        },
      );
    }
    throw new LighthouseApiError("invalid_json", "Local backend returned non-JSON content.", {
      httpStatus: response.status,
      requestId: headerReqId,
    });
  }

  if (isMarkedProxyError) {
    const proxyErr = parseProxyErrorPayload(parsedJson);
    if (proxyErr) {
      const kind: ApiErrorKind = proxyErr.code === "PROXY_UPSTREAM_TIMEOUT" ? "timeout" : "proxy_unavailable";
      throw new LighthouseApiError(kind, proxyErr.message, {
        httpStatus: response.status,
        errorCode: proxyErr.code,
        requestId: null,
      });
    }
  }

  if (!acceptStatuses.includes(response.status)) {
    const safeErr = parseSafeErrorPayload(parsedJson);
    if ((response.status === 502 || response.status === 504) && !safeErr && headerReqId === null) {
      throw new LighthouseApiError(
        "gateway_error",
        `Local API gateway returned HTTP ${String(response.status)}.`,
        {
          httpStatus: response.status,
          errorCode: `GATEWAY_${String(response.status)}`,
          requestId: null,
        },
      );
    }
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

  const validated = parse(parsedJson, response.status);
  if (validated === null) {
    throw new LighthouseApiError(
      "invalid_schema",
      "Local backend response did not match the expected contract.",
      {
        httpStatus: response.status,
        requestId: headerReqId,
      },
    );
  }

  const responseErrId = parseSafeErrorPayload(parsedJson)?.requestId ?? null;
  return {
    data: validated,
    httpStatus: response.status,
    requestId: responseErrId ?? headerReqId,
  };
}

export async function fetchHealth(signal?: AbortSignal): Promise<ApiCallResult<HealthResponse>> {
  return requestJson({
    path: "/health",
    parse: (data) => parseHealthResponse(data),
    acceptStatuses: [200],
    ...(signal ? { signal } : {}),
  });
}

function parseReadinessOrSafe503(data: unknown, httpStatus: number): ReadinessResponse | null {
  const structured = parseReadinessResponse(data);
  if (structured !== null) {
    return structured;
  }
  if (httpStatus === 503) {
    const safeErr = parseSafeErrorPayload(data);
    if (safeErr !== null) {
      return {
        status: "not_ready",
        checks: {
          configuration: "unknown",
          workspace: "unknown",
          database: "unknown",
          schema: "unknown",
        },
        fallbackMessage: safeErr.message,
      };
    }
  }
  return null;
}

export async function fetchReadiness(
  signal?: AbortSignal,
): Promise<ApiCallResult<ReadinessResponse>> {
  return requestJson({
    path: "/health/ready",
    parse: parseReadinessOrSafe503,
    acceptStatuses: [200, 503],
    ...(signal ? { signal } : {}),
  });
}

export async function fetchSystemInfo(
  signal?: AbortSignal,
): Promise<ApiCallResult<SystemInfoResponse>> {
  return requestJson({
    path: "/system/info",
    parse: (data) => parseSystemInfoResponse(data),
    acceptStatuses: [200],
    ...(signal ? { signal } : {}),
  });
}
