import { describe, expect, it } from "vitest";
import { LighthouseApiError } from "@/lib/api/client";
import type { HealthResponse, ReadinessResponse, SystemInfoResponse } from "@/lib/api/contracts";
import { deriveFoundationStatusModel, type EndpointSnapshot } from "./statusModel";

function okSnap<T>(data: T, updatedAt = 1000, requestId = "req_test1234"): EndpointSnapshot<T> {
  return {
    data: { data, httpStatus: 200, requestId },
    error: null,
    isLoading: false,
    isFetching: false,
    isError: false,
    dataUpdatedAt: updatedAt,
  };
}

function errSnap<T>(
  error: unknown,
  prior?: { data: T; httpStatus: number; requestId: string | null },
): EndpointSnapshot<T> {
  return {
    data: prior,
    error,
    isLoading: false,
    isFetching: false,
    isError: true,
    dataUpdatedAt: prior ? 1000 : 0,
  };
}

function loadingSnap<T>(): EndpointSnapshot<T> {
  return {
    data: undefined,
    error: null,
    isLoading: true,
    isFetching: true,
    isError: false,
    dataUpdatedAt: 0,
  };
}

const VALID_HEALTH: HealthResponse = { status: "ok", service: "lighthouse" };
const VALID_READY: ReadinessResponse = {
  status: "ready",
  checks: { configuration: "ok", workspace: "ok", database: "ok", schema: "ok" },
};
const VALID_INFO: SystemInfoResponse = {
  name: "Lighthouse",
  version: "0.1.0.dev0",
  api_version: "v1",
  deployment_mode: "local",
  development_stage: "foundation",
};

describe("deriveFoundationStatusModel", () => {
  it("models initial loading without premature success", () => {
    const model = deriveFoundationStatusModel(loadingSnap(), loadingSnap(), loadingSnap());
    expect(model.overallState).toBe("loading");
    expect(model.verifiedCount).toBe(0);
    expect(model.checks.every((c) => c.tone === "loading")).toBe(true);
  });

  it("derives 5/5 count only when all 5 live checks succeed", () => {
    const model = deriveFoundationStatusModel(
      okSnap(VALID_HEALTH),
      okSnap(VALID_READY),
      okSnap(VALID_INFO),
    );
    expect(model.overallState).toBe("ready");
    expect(model.verifiedCount).toBe(5);
    expect(model.readinessSummaryLabel).toBe("5/5 foundation checks ready");
  });

  it("distinguishes HTTP 503 not_ready from disconnected backend", () => {
    const notReadySnap = {
      data: {
        data: {
          status: "not_ready" as const,
          checks: {
            configuration: "ok" as const,
            workspace: "ok" as const,
            database: "not_initialized" as const,
            schema: "incompatible_schema" as const,
          },
        },
        httpStatus: 503,
        requestId: "req_503abc",
      },
      error: null,
      isLoading: false,
      isFetching: false,
      isError: false,
      dataUpdatedAt: 1000,
    };
    const model = deriveFoundationStatusModel(
      okSnap(VALID_HEALTH),
      notReadySnap,
      okSnap(VALID_INFO),
    );
    expect(model.overallState).toBe("not_ready");
    expect(model.headerBadgeLabel).toBe("API Connected · Not Ready");
    expect(model.verifiedCount).toBe(3);
    expect(model.checks.find((c) => c.key === "schema")?.statusLabel).toBe("Update required");
  });

  it("handles disconnected, invalid schema, stale historical, partial, and refreshing states", () => {
    const disconnected = deriveFoundationStatusModel(
      errSnap(new LighthouseApiError("network", "offline")),
      errSnap(new LighthouseApiError("network", "offline")),
      errSnap(new LighthouseApiError("network", "offline")),
    );
    expect(disconnected.overallState).toBe("disconnected");
    expect(disconnected.verifiedCount).toBe(0);
    expect(disconnected.headerBadgeLabel).toBe("Backend Disconnected");

    const invalid = deriveFoundationStatusModel(
      okSnap(VALID_HEALTH),
      errSnap(new LighthouseApiError("invalid_schema", "bad contract", { requestId: "req_bad1" })),
      okSnap(VALID_INFO),
    );
    expect(invalid.overallState).toBe("invalid_response");
    expect(invalid.safeRequestId).toBe("req_bad1");
    expect(invalid.verifiedCount).toBe(1);

    const stale = deriveFoundationStatusModel(
      errSnap(new LighthouseApiError("network", "offline"), {
        data: VALID_HEALTH,
        httpStatus: 200,
        requestId: "req_old1",
      }),
      errSnap(new LighthouseApiError("network", "offline"), {
        data: VALID_READY,
        httpStatus: 200,
        requestId: "req_old1",
      }),
      errSnap(new LighthouseApiError("network", "offline"), {
        data: VALID_INFO,
        httpStatus: 200,
        requestId: "req_old1",
      }),
    );
    expect(stale.overallState).toBe("stale");
    expect(stale.isStale).toBe(true);
    expect(stale.verifiedCount).toBe(0);
    expect(stale.safeRequestId).toBeNull();
    expect(stale.checks[0]?.statusLabel).toContain("historical");

    const partial = deriveFoundationStatusModel(
      okSnap(VALID_HEALTH),
      errSnap(new LighthouseApiError("timeout", "timeout")),
      errSnap(new LighthouseApiError("timeout", "timeout")),
    );
    expect(partial.overallState).toBe("partial_failure");
    expect(partial.verifiedCount).toBe(1);
    expect(partial.headerBadgeLabel).toBe("API Connected · Partial");

    const refreshing = deriveFoundationStatusModel(
      { ...okSnap(VALID_HEALTH), isFetching: true },
      okSnap(VALID_READY),
      okSnap(VALID_INFO),
    );
    expect(refreshing.overallState).toBe("ready");
    expect(refreshing.isRefreshing).toBe(true);
    expect(refreshing.verifiedCount).toBe(5);
  });

  it("classifies genuine HTTP 500, proxy offline, safe 503 unknown checks, cancellation, and timestamp divergence", () => {
    const serverError = deriveFoundationStatusModel(
      errSnap(
        new LighthouseApiError("http_error", "Internal server failure.", {
          httpStatus: 500,
          requestId: "req_srv500",
        }),
      ),
      errSnap(
        new LighthouseApiError("http_error", "Internal server failure.", {
          httpStatus: 500,
          requestId: "req_srv500",
        }),
      ),
      errSnap(
        new LighthouseApiError("http_error", "Internal server failure.", {
          httpStatus: 500,
          requestId: "req_srv500",
        }),
      ),
    );
    expect(serverError.overallState).toBe("server_error");
    expect(serverError.headerBadgeLabel).toBe("Backend Error");
    expect(serverError.safeRequestId).toBe("req_srv500");

    const proxyDown = deriveFoundationStatusModel(
      errSnap(new LighthouseApiError("proxy_unavailable", "Proxy unreachable.", { httpStatus: 502 })),
      errSnap(new LighthouseApiError("proxy_unavailable", "Proxy unreachable.", { httpStatus: 502 })),
      errSnap(new LighthouseApiError("proxy_unavailable", "Proxy unreachable.", { httpStatus: 502 })),
    );
    expect(proxyDown.overallState).toBe("disconnected");
    expect(proxyDown.isProxyUnavailable).toBe(true);
    expect(proxyDown.headerBadgeLabel).toBe("Proxy · Backend Offline");
    expect(proxyDown.safeRequestId).toBeNull();

    const unknownReadiness = deriveFoundationStatusModel(
      okSnap(VALID_HEALTH, 1000),
      {
        data: {
          data: {
            status: "not_ready",
            checks: {
              configuration: "unknown",
              workspace: "unknown",
              database: "unknown",
              schema: "unknown",
            },
            fallbackMessage: "Workspace initialization pending.",
          },
          httpStatus: 503,
          requestId: "req_503safe",
        },
        error: null,
        isLoading: false,
        isFetching: false,
        isError: false,
        dataUpdatedAt: 4500,
      },
      okSnap(VALID_INFO, 1000),
    );
    expect(unknownReadiness.overallState).toBe("not_ready");
    expect(unknownReadiness.verifiedCount).toBe(1);
    expect(unknownReadiness.evaluatedCount).toBe(1);
    expect(unknownReadiness.hasDivergentTimestamps).toBe(true);
    expect(unknownReadiness.readinessSummaryLabel).toBe("1/5 checked · Readiness unknown");
    expect(unknownReadiness.checks.find((c) => c.key === "database")?.statusLabel).toBe("Unknown");

    const cancelled = deriveFoundationStatusModel(
      { ...okSnap(VALID_HEALTH), isError: true, error: new LighthouseApiError("cancelled", "Aborted") },
      okSnap(VALID_READY),
      okSnap(VALID_INFO),
    );
    expect(cancelled.overallState).toBe("ready");
    expect(cancelled.isStale).toBe(false);
  });
});
