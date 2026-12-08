/** Runtime-validated TypeScript contracts matching backend/src/lighthouse_engine/api/schemas.py. */

export interface HealthResponse {
  status: "ok";
  service: "lighthouse";
}

export type ConfigCheckStatus = "ok" | "error" | "unknown";
export type WorkspaceCheckStatus = "ok" | "not_initialized" | "error" | "unknown";
export type DatabaseCheckStatus = "ok" | "not_initialized" | "error" | "unknown";
export type SchemaCheckStatus = "ok" | "not_initialized" | "incompatible_schema" | "error" | "unknown";

export interface ReadinessChecks {
  configuration: ConfigCheckStatus;
  workspace: WorkspaceCheckStatus;
  database: DatabaseCheckStatus;
  schema: SchemaCheckStatus;
}

export interface ReadinessResponse {
  status: "ready" | "not_ready";
  checks: ReadinessChecks;
  fallbackMessage?: string;
}

export interface SystemInfoResponse {
  name: "Lighthouse";
  version: string;
  api_version: "v1";
  deployment_mode: "local" | "test";
  development_stage: "foundation";
}

export interface SafeErrorPayload {
  code: string;
  message: string;
  requestId: string | null;
}

export interface ProxyErrorPayload {
  code: string;
  message: string;
}

const REQUEST_ID_RE = /^[A-Za-z0-9][A-Za-z0-9_-]{3,63}$/;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function hasRequiredKeys(obj: Record<string, unknown>, required: readonly string[]): boolean {
  return required.every((k) => Object.hasOwn(obj, k));
}

export function validateRequestId(value: string | null | undefined): string | null {
  if (typeof value !== "string") {
    return null;
  }
  const trimmed = value.trim();
  return REQUEST_ID_RE.test(trimmed) ? trimmed : null;
}

export function parseHealthResponse(data: unknown): HealthResponse | null {
  if (!isRecord(data) || !hasRequiredKeys(data, ["status", "service"])) {
    return null;
  }
  if (data.status !== "ok" || data.service !== "lighthouse") {
    return null;
  }
  return { status: "ok", service: "lighthouse" };
}

export function parseReadinessResponse(data: unknown): ReadinessResponse | null {
  if (!isRecord(data) || !hasRequiredKeys(data, ["status", "checks"])) {
    return null;
  }
  if (data.status !== "ready" && data.status !== "not_ready") {
    return null;
  }
  const checks = data.checks;
  if (!isRecord(checks) || !hasRequiredKeys(checks, ["configuration", "workspace", "database", "schema"])) {
    return null;
  }
  if (checks.configuration !== "ok" && checks.configuration !== "error") {
    return null;
  }
  if (
    checks.workspace !== "ok" &&
    checks.workspace !== "not_initialized" &&
    checks.workspace !== "error"
  ) {
    return null;
  }
  if (
    checks.database !== "ok" &&
    checks.database !== "not_initialized" &&
    checks.database !== "error"
  ) {
    return null;
  }
  if (
    checks.schema !== "ok" &&
    checks.schema !== "not_initialized" &&
    checks.schema !== "incompatible_schema" &&
    checks.schema !== "error"
  ) {
    return null;
  }
  return {
    status: data.status,
    checks: {
      configuration: checks.configuration,
      workspace: checks.workspace,
      database: checks.database,
      schema: checks.schema,
    },
  };
}

export function parseSystemInfoResponse(data: unknown): SystemInfoResponse | null {
  if (
    !isRecord(data) ||
    !hasRequiredKeys(data, ["name", "version", "api_version", "deployment_mode", "development_stage"])
  ) {
    return null;
  }
  if (data.name !== "Lighthouse") {
    return null;
  }
  if (typeof data.version !== "string" || data.version.trim().length === 0) {
    return null;
  }
  if (data.api_version !== "v1") {
    return null;
  }
  if (data.deployment_mode !== "local" && data.deployment_mode !== "test") {
    return null;
  }
  if (data.development_stage !== "foundation") {
    return null;
  }
  return {
    name: "Lighthouse",
    version: data.version,
    api_version: "v1",
    deployment_mode: data.deployment_mode,
    development_stage: "foundation",
  };
}

export function parseSafeErrorPayload(data: unknown): SafeErrorPayload | null {
  if (!isRecord(data) || !isRecord(data.error)) {
    return null;
  }
  const err = data.error;
  if (typeof err.code !== "string" || typeof err.message !== "string") {
    return null;
  }
  if (!err.code.trim() || !err.message.trim()) {
    return null;
  }
  return {
    code: err.code.slice(0, 64),
    message: err.message.slice(0, 240),
    requestId: typeof err.request_id === "string" ? validateRequestId(err.request_id) : null,
  };
}

export function parseProxyErrorPayload(data: unknown): ProxyErrorPayload | null {
  if (!isRecord(data) || !isRecord(data.proxy_error)) {
    return null;
  }
  const err = data.proxy_error;
  if (typeof err.code !== "string" || typeof err.message !== "string") {
    return null;
  }
  if (!err.code.trim() || !err.message.trim()) {
    return null;
  }
  return {
    code: err.code.slice(0, 64),
    message: err.message.slice(0, 240),
  };
}
