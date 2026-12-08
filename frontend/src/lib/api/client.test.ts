import { afterEach, describe, expect, it, vi } from "vitest";
import {
  fetchHealth,
  fetchReadiness,
  fetchSystemInfo,
  isAbortLikeError,
  LighthouseApiError,
} from "./client";
import { validateRequestId } from "./contracts";

function jsonResponse(body: unknown, status = 200, requestId?: string): Response {
  const headers = new Headers({ "Content-Type": "application/json" });
  if (requestId) {
    headers.set("X-Request-ID", requestId);
  }
  return new Response(JSON.stringify(body), { status, headers });
}

describe("API client and runtime contracts", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("validates valid health, readiness (200 & 503), and system info payloads", async () => {
    const fetchMock = vi
      .spyOn(globalThis, "fetch")
      .mockResolvedValueOnce(
        jsonResponse({ status: "ok", service: "lighthouse" }, 200, "req_1234abcd"),
      )
      .mockResolvedValueOnce(
        jsonResponse(
          {
            status: "not_ready",
            checks: {
              configuration: "ok",
              workspace: "ok",
              database: "not_initialized",
              schema: "not_initialized",
            },
          },
          503,
          "req_5678efab",
        ),
      )
      .mockResolvedValueOnce(
        jsonResponse(
          {
            name: "Lighthouse",
            version: "0.1.0.dev0",
            api_version: "v1",
            deployment_mode: "local",
            development_stage: "foundation",
          },
          200,
          "req_9012cdef",
        ),
      );

    const health = await fetchHealth();
    expect(health.data).toEqual({ status: "ok", service: "lighthouse" });
    expect(health.requestId).toBe("req_1234abcd");

    const ready503 = await fetchReadiness();
    expect(ready503.httpStatus).toBe(503);
    expect(ready503.data.status).toBe("not_ready");
    expect(ready503.data.checks.database).toBe("not_initialized");

    const info = await fetchSystemInfo();
    expect(info.data.version).toBe("0.1.0.dev0");
    expect(fetchMock).toHaveBeenCalledTimes(3);
  });

  it("rejects malformed schemas, missing keys, invalid JSON, and unexpected HTTP status", async () => {
    vi.spyOn(globalThis, "fetch")
      .mockResolvedValueOnce(jsonResponse({ status: "ok" }, 200))
      .mockResolvedValueOnce(
        jsonResponse({ status: "ready", checks: { configuration: "ok" } }, 200),
      )
      .mockResolvedValueOnce(new Response("<html>bad gateway</html>", { status: 200 }))
      .mockResolvedValueOnce(
        jsonResponse(
          {
            error: {
              code: "INTERNAL_ERROR",
              message: "An unexpected internal error occurred.",
              request_id: "req_err9999",
            },
          },
          500,
        ),
      );

    await expect(fetchHealth()).rejects.toMatchObject({ kind: "invalid_schema" });
    await expect(fetchReadiness()).rejects.toMatchObject({ kind: "invalid_schema" });
    await expect(fetchSystemInfo()).rejects.toMatchObject({ kind: "invalid_json" });
    await expect(fetchSystemInfo()).rejects.toMatchObject({
      kind: "http_error",
      httpStatus: 500,
      requestId: "req_err9999",
      message: "An unexpected internal error occurred.",
    });
  });

  it("classifies network errors, timeouts, and request cancellations cleanly", async () => {
    vi.spyOn(globalThis, "fetch").mockRejectedValueOnce(new TypeError("Failed to fetch"));
    await expect(fetchHealth()).rejects.toMatchObject({ kind: "network" });

    const abortController = new AbortController();
    abortController.abort();
    await expect(fetchHealth(abortController.signal)).rejects.toSatisfy((err: unknown) => {
      return isAbortLikeError(err) && err instanceof LighthouseApiError && err.kind === "cancelled";
    });

    vi.useFakeTimers();
    vi.spyOn(globalThis, "fetch").mockImplementationOnce(
      (_input, init) =>
        new Promise((_resolve, reject) => {
          init?.signal?.addEventListener("abort", () => {
            reject(new DOMException("Aborted", "AbortError"));
          });
        }),
    );

    const pending = fetchHealth();
    const assertion = expect(pending).rejects.toMatchObject({ kind: "timeout" });
    await vi.advanceTimersByTimeAsync(5001);
    await assertion;
  });

  it("accepts only safe correlation IDs", () => {
    expect(validateRequestId("req_01234567abcdef")).toBe("req_01234567abcdef");
    expect(validateRequestId("bad\nINJECTED")).toBeNull();
    expect(validateRequestId("")).toBeNull();
    expect(validateRequestId(null)).toBeNull();
  });

  it("distinguishes proxy connection failures, gateway HTML, genuine backend 500, and safe 503 fallback", async () => {
    vi.spyOn(globalThis, "fetch")
      .mockResolvedValueOnce(
        new Response(
          JSON.stringify({
            proxy_error: {
              code: "PROXY_UPSTREAM_UNAVAILABLE",
              message: "Local API proxy could not reach the Lighthouse backend server.",
            },
          }),
          {
            status: 502,
            headers: {
              "Content-Type": "application/json",
              "X-Lighthouse-Proxy-Error": "true",
              "X-Request-ID": "req_fakeignored",
            },
          },
        ),
      )
      .mockResolvedValueOnce(
        new Response("<html><body>502 Bad Gateway</body></html>", {
          status: 502,
          headers: { "Content-Type": "text/html" },
        }),
      )
      .mockResolvedValueOnce(
        jsonResponse(
          {
            error: {
              code: "SERVICE_UNAVAILABLE",
              message: "Workspace initialization pending.",
              request_id: "req_safe503err",
            },
          },
          503,
        ),
      )
      .mockResolvedValueOnce(
        jsonResponse({ status: "ok", service: "lighthouse", extra_future_field: true }, 200),
      );

    await expect(fetchHealth()).rejects.toMatchObject({
      kind: "proxy_unavailable",
      httpStatus: 502,
      requestId: null,
    });

    await expect(fetchHealth()).rejects.toMatchObject({
      kind: "gateway_error",
      httpStatus: 502,
      requestId: null,
    });

    const fallbackReady = await fetchReadiness();
    expect(fallbackReady.httpStatus).toBe(503);
    expect(fallbackReady.requestId).toBe("req_safe503err");
    expect(fallbackReady.data.checks.database).toBe("unknown");
    expect(fallbackReady.data.fallbackMessage).toBe("Workspace initialization pending.");

    const tolerantHealth = await fetchHealth();
    expect(tolerantHealth.data).toEqual({ status: "ok", service: "lighthouse" });
  });

  it("enforces timeout even when response headers arrive before a hanging body", async () => {
    vi.useFakeTimers();
    vi.spyOn(globalThis, "fetch").mockImplementationOnce((_input, init) => {
      const slowBodyResponse = {
        status: 200,
        headers: new Headers({ "Content-Type": "application/json" }),
        text: () =>
          new Promise<string>((_resolve, reject) => {
            init?.signal?.addEventListener("abort", () => {
              reject(new DOMException("Aborted", "AbortError"));
            });
          }),
      } as unknown as Response;
      return Promise.resolve(slowBodyResponse);
    });

    const pending = fetchHealth();
    const assertion = expect(pending).rejects.toMatchObject({ kind: "timeout" });
    await vi.advanceTimersByTimeAsync(5001);
    await assertion;
  });
});
