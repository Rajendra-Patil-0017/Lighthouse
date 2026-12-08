import type {
  HealthResponse,
  ReadinessResponse,
  SystemInfoResponse,
} from "@/lib/api/contracts";
import {
  isAbortLikeError,
  LighthouseApiError,
  type ApiCallResult,
} from "@/lib/api/client";

export type CheckTone = "success" | "warning" | "error" | "muted" | "loading";

export interface EndpointSnapshot<T> {
  data: ApiCallResult<T> | undefined;
  error: unknown;
  isLoading: boolean;
  isFetching: boolean;
  isError: boolean;
  dataUpdatedAt: number;
}

export interface FoundationCheckView {
  key: "api" | "configuration" | "workspace" | "database" | "schema";
  label: string;
  description: string;
  statusLabel: string;
  tone: CheckTone;
  verifiedOk: boolean;
  isHistorical: boolean;
}

export type OverallFoundationState =
  | "loading"
  | "ready"
  | "not_ready"
  | "disconnected"
  | "server_error"
  | "invalid_response"
  | "partial_failure"
  | "stale";

export interface FoundationStatusModel {
  overallState: OverallFoundationState;
  headerBadgeLabel: string;
  headerBadgeTone: CheckTone;
  readinessSummaryLabel: string;
  readinessSummaryTone: CheckTone;
  verifiedCount: number;
  evaluatedCount: number;
  checks: readonly FoundationCheckView[];
  systemInfo: SystemInfoResponse | null;
  systemInfoHistorical: boolean;
  systemInfoUnavailableReason: string | null;
  isInitialLoading: boolean;
  isRefreshing: boolean;
  isStale: boolean;
  isProxyUnavailable: boolean;
  lastVerifiedAt: number | null;
  endpointTimestamps: {
    health: number | null;
    readiness: number | null;
    systemInfo: number | null;
  };
  hasDivergentTimestamps: boolean;
  lastErrorKind: string | null;
  safeErrorMessage: string | null;
  safeRequestId: string | null;
}

function getApiError(error: unknown): LighthouseApiError | null {
  return error instanceof LighthouseApiError ? error : null;
}

function isInvalidPayloadError(error: unknown): boolean {
  const apiErr = getApiError(error);
  return apiErr !== null && (apiErr.kind === "invalid_json" || apiErr.kind === "invalid_schema");
}

function isUnreachableError(error: unknown): boolean {
  const apiErr = getApiError(error);
  if (apiErr === null) {
    return error !== null && error !== undefined && !isAbortLikeError(error);
  }
  return (
    apiErr.kind === "network" ||
    apiErr.kind === "timeout" ||
    apiErr.kind === "proxy_unavailable"
  );
}

function isServerOrGatewayError(error: unknown): boolean {
  const apiErr = getApiError(error);
  return apiErr !== null && (apiErr.kind === "http_error" || apiErr.kind === "gateway_error");
}

function mapCheckValue(
  key: "configuration" | "workspace" | "database" | "schema",
  value: string,
  historical: boolean,
): { statusLabel: string; tone: CheckTone; verifiedOk: boolean } {
  const suffix = historical ? " (historical)" : "";
  if (value === "unknown") {
    return {
      statusLabel: `Unknown${suffix}`,
      tone: "muted",
      verifiedOk: false,
    };
  }
  if (value === "ok") {
    const labelMap: Record<typeof key, string> = {
      configuration: "Valid",
      workspace: "Available",
      database: "Ready",
      schema: "Up to date",
    };
    return {
      statusLabel: `${labelMap[key]}${suffix}`,
      tone: historical ? "muted" : "success",
      verifiedOk: !historical,
    };
  }
  if (value === "not_initialized") {
    return {
      statusLabel: `Not initialized${suffix}`,
      tone: historical ? "muted" : "warning",
      verifiedOk: false,
    };
  }
  if (value === "incompatible_schema") {
    return {
      statusLabel: `Update required${suffix}`,
      tone: historical ? "muted" : "warning",
      verifiedOk: false,
    };
  }
  return {
    statusLabel: `Unavailable${suffix}`,
    tone: historical ? "muted" : "error",
    verifiedOk: false,
  };
}

export function deriveFoundationStatusModel(
  health: EndpointSnapshot<HealthResponse>,
  readiness: EndpointSnapshot<ReadinessResponse>,
  systemInfo: EndpointSnapshot<SystemInfoResponse>,
): FoundationStatusModel {
  const healthErr = health.isError && !isAbortLikeError(health.error);
  const readinessErr = readiness.isError && !isAbortLikeError(readiness.error);
  const systemInfoErr = systemInfo.isError && !isAbortLikeError(systemInfo.error);

  const isInitialLoading =
    (health.isLoading && !health.data) ||
    (readiness.isLoading && !readiness.data) ||
    (systemInfo.isLoading && !systemInfo.data);

  const isRefreshing =
    !isInitialLoading && (health.isFetching || readiness.isFetching || systemInfo.isFetching);

  const hasAnyError = healthErr || readinessErr || systemInfoErr;
  const hasAnyInvalid =
    (healthErr && isInvalidPayloadError(health.error)) ||
    (readinessErr && isInvalidPayloadError(readiness.error)) ||
    (systemInfoErr && isInvalidPayloadError(systemInfo.error));

  const isProxyUnavailable =
    (healthErr && getApiError(health.error)?.kind === "proxy_unavailable") ||
    (readinessErr && getApiError(readiness.error)?.kind === "proxy_unavailable") ||
    (systemInfoErr && getApiError(systemInfo.error)?.kind === "proxy_unavailable");

  const allFailedUnreachable =
    healthErr &&
    readinessErr &&
    isUnreachableError(health.error) &&
    isUnreachableError(readiness.error) &&
    !systemInfo.data;

  const healthHistorical = Boolean(health.data && healthErr);
  const readinessHistorical = Boolean(readiness.data && readinessErr);
  const systemInfoHistorical = Boolean(systemInfo.data && systemInfoErr);
  const isStale = healthHistorical || readinessHistorical || systemInfoHistorical;

  // Determine API liveness check view
  let apiCheck: FoundationCheckView;
  if (health.isLoading && !health.data) {
    apiCheck = {
      key: "api",
      label: "Local API",
      description: "Checking local HTTP interface",
      statusLabel: "Checking",
      tone: "loading",
      verifiedOk: false,
      isHistorical: false,
    };
  } else if (health.data && !healthErr) {
    apiCheck = {
      key: "api",
      label: "Local API",
      description: "Connected and responding on local loopback",
      statusLabel: "Connected",
      tone: "success",
      verifiedOk: true,
      isHistorical: false,
    };
  } else if (health.data && healthErr) {
    apiCheck = {
      key: "api",
      label: "Local API",
      description: "Refresh failed; last known connectivity shown below",
      statusLabel: "Connected (historical)",
      tone: "muted",
      verifiedOk: false,
      isHistorical: true,
    };
  } else if (healthErr && isInvalidPayloadError(health.error)) {
    apiCheck = {
      key: "api",
      label: "Local API",
      description: "Response did not match the expected health contract",
      statusLabel: "Invalid response",
      tone: "error",
      verifiedOk: false,
      isHistorical: false,
    };
  } else if (healthErr && isServerOrGatewayError(health.error)) {
    const apiErr = getApiError(health.error);
    apiCheck = {
      key: "api",
      label: "Local API",
      description:
        apiErr?.kind === "gateway_error"
          ? "Local API gateway did not return a valid backend response"
          : "Local backend returned an HTTP error on health check",
      statusLabel: apiErr?.kind === "gateway_error" ? "Gateway error" : "Service error",
      tone: "error",
      verifiedOk: false,
      isHistorical: false,
    };
  } else {
    apiCheck = {
      key: "api",
      label: "Local API",
      description: isProxyUnavailable
        ? "Development proxy could not connect to the local backend"
        : "Unable to reach local backend server",
      statusLabel: "Disconnected",
      tone: "error",
      verifiedOk: false,
      isHistorical: false,
    };
  }

  const readyMeta: Array<{
    key: "configuration" | "workspace" | "database" | "schema";
    label: string;
    description: string;
  }> = [
    {
      key: "configuration",
      label: "Configuration",
      description: "Runtime workspace and network settings",
    },
    {
      key: "workspace",
      label: "Workspace Storage",
      description: "Owned local storage directories",
    },
    {
      key: "database",
      label: "Database Engine",
      description: "Local SQLite metadata store availability",
    },
    {
      key: "schema",
      label: "Metadata Schema",
      description: "Database schema migration alignment",
    },
  ];

  const readyChecks: FoundationCheckView[] = readyMeta.map((meta) => {
    if (readiness.isLoading && !readiness.data) {
      return {
        ...meta,
        statusLabel: "Checking",
        tone: "loading",
        verifiedOk: false,
        isHistorical: false,
      };
    }
    if (readiness.data) {
      const val = readiness.data.data.checks[meta.key];
      const mapped = mapCheckValue(meta.key, val, readinessHistorical);
      return {
        ...meta,
        ...mapped,
        isHistorical: readinessHistorical,
      };
    }
    return {
      ...meta,
      statusLabel:
        readinessErr && isInvalidPayloadError(readiness.error) ? "Unverified" : "Unavailable",
      tone: readinessErr && isInvalidPayloadError(readiness.error) ? "error" : "muted",
      verifiedOk: false,
      isHistorical: false,
    };
  });

  const checks: FoundationCheckView[] = [apiCheck, ...readyChecks];
  const verifiedCount = checks.filter((c) => c.verifiedOk).length;
  const evaluatedCount = checks.filter(
    (c) =>
      c.tone !== "loading" &&
      !c.isHistorical &&
      c.statusLabel !== "Unavailable" &&
      c.statusLabel !== "Unknown",
  ).length;

  const firstApiErr =
    (healthErr ? getApiError(health.error) : null) ??
    (readinessErr ? getApiError(readiness.error) : null) ??
    (systemInfoErr ? getApiError(systemInfo.error) : null);

  const safeRequestId = hasAnyError
    ? (firstApiErr?.requestId ?? null)
    : (readiness.data?.requestId ??
      health.data?.requestId ??
      systemInfo.data?.requestId ??
      null);

  const timestamps = [health.dataUpdatedAt, readiness.dataUpdatedAt, systemInfo.dataUpdatedAt].filter(
    (t) => t > 0,
  );
  const lastVerifiedAt = timestamps.length > 0 ? Math.max(...timestamps) : null;
  const hasDivergentTimestamps =
    timestamps.length > 1 && Math.max(...timestamps) - Math.min(...timestamps) > 2000;

  const hasAllUnknownReadyChecks =
    readiness.data !== undefined &&
    readiness.data.data.checks.configuration === "unknown" &&
    readiness.data.data.checks.workspace === "unknown" &&
    readiness.data.data.checks.database === "unknown" &&
    readiness.data.data.checks.schema === "unknown";

  const hasNonOkWithoutHealth =
    !apiCheck.verifiedOk &&
    !readiness.data &&
    !systemInfo.data &&
    (isServerOrGatewayError(health.error) || isServerOrGatewayError(readiness.error));

  // Determine overall unified application state
  let overallState: OverallFoundationState;
  if (isInitialLoading) {
    overallState = "loading";
  } else if (isStale) {
    overallState = "stale";
  } else if (hasAnyInvalid) {
    overallState = "invalid_response";
  } else if (allFailedUnreachable) {
    overallState = "disconnected";
  } else if (hasNonOkWithoutHealth) {
    overallState = "server_error";
  } else if (hasAnyError) {
    overallState = "partial_failure";
  } else if (readiness.data?.data.status === "ready" && health.data && systemInfo.data) {
    overallState = "ready";
  } else {
    overallState = "not_ready";
  }

  let headerBadgeLabel = "Checking API";
  let headerBadgeTone: CheckTone = "loading";
  if (overallState === "ready") {
    headerBadgeLabel = `API Connected · ${systemInfo.data?.data.api_version ?? "v1"}`;
    headerBadgeTone = "success";
  } else if (overallState === "not_ready") {
    headerBadgeLabel = "API Connected · Not Ready";
    headerBadgeTone = "warning";
  } else if (overallState === "stale") {
    headerBadgeLabel = "Status Stale · Retry";
    headerBadgeTone = "warning";
  } else if (overallState === "invalid_response") {
    headerBadgeLabel = "Invalid API Response";
    headerBadgeTone = "error";
  } else if (overallState === "server_error") {
    headerBadgeLabel =
      firstApiErr?.kind === "gateway_error" ? "API Gateway Error" : "Backend Error";
    headerBadgeTone = "error";
  } else if (overallState === "disconnected") {
    headerBadgeLabel = isProxyUnavailable ? "Proxy · Backend Offline" : "Backend Disconnected";
    headerBadgeTone = "error";
  } else if (overallState === "partial_failure") {
    headerBadgeLabel = apiCheck.verifiedOk ? "API Connected · Partial" : "Status Partial";
    headerBadgeTone = "warning";
  }

  let readinessSummaryLabel = "Checking foundation";
  let readinessSummaryTone: CheckTone = "loading";
  if (overallState === "ready") {
    readinessSummaryLabel = `${String(verifiedCount)}/5 foundation checks ready`;
    readinessSummaryTone = "success";
  } else if (overallState === "not_ready") {
    readinessSummaryLabel = hasAllUnknownReadyChecks
      ? `${String(verifiedCount)}/5 checked · Readiness unknown`
      : `${String(verifiedCount)}/5 foundation checks ready`;
    readinessSummaryTone = "warning";
  } else if (overallState === "stale") {
    readinessSummaryLabel = "Historical status only";
    readinessSummaryTone = "warning";
  } else if (
    overallState === "invalid_response" ||
    overallState === "disconnected" ||
    overallState === "server_error"
  ) {
    readinessSummaryLabel = "Foundation unavailable";
    readinessSummaryTone = "error";
  } else if (overallState === "partial_failure") {
    readinessSummaryLabel = `${String(verifiedCount)}/5 verified (partial)`;
    readinessSummaryTone = "warning";
  }

  const safeErrorMessage =
    firstApiErr?.message ?? readiness.data?.data.fallbackMessage ?? null;

  return {
    overallState,
    headerBadgeLabel,
    headerBadgeTone,
    readinessSummaryLabel,
    readinessSummaryTone,
    verifiedCount,
    evaluatedCount,
    checks,
    systemInfo: systemInfo.data ? systemInfo.data.data : null,
    systemInfoHistorical,
    systemInfoUnavailableReason:
      systemInfoErr && !systemInfo.data
        ? getApiError(systemInfo.error)?.message ?? "System metadata unavailable."
        : null,
    isInitialLoading,
    isRefreshing,
    isStale,
    isProxyUnavailable,
    lastVerifiedAt,
    endpointTimestamps: {
      health: health.dataUpdatedAt > 0 ? health.dataUpdatedAt : null,
      readiness: readiness.dataUpdatedAt > 0 ? readiness.dataUpdatedAt : null,
      systemInfo: systemInfo.dataUpdatedAt > 0 ? systemInfo.dataUpdatedAt : null,
    },
    hasDivergentTimestamps,
    lastErrorKind: firstApiErr?.kind ?? null,
    safeErrorMessage,
    safeRequestId,
  };
}
