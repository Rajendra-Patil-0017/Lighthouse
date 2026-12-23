import { QueryClientProvider } from "@tanstack/react-query";
import { act, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router";
import { describe, expect, it, vi } from "vitest";
import { TooltipProvider } from "@/components/ui/Tooltip";
import { createLighthouseQueryClient } from "@/lib/query";
import { ThemeProvider } from "@/lib/theme";
import { THEME_STORAGE_KEY } from "@/lib/themeContext";
import { AppRoutes } from "./router";

function mockFoundationFetch(options?: {
  readinessStatus?: 200 | 503;
  disconnect?: boolean;
  version?: string;
}) {
  const readyCode = options?.readinessStatus ?? 200;
  const version = options?.version ?? "0.1.0.dev0";

  return vi.spyOn(globalThis, "fetch").mockImplementation((input) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
    if (options?.disconnect) {
      return Promise.reject(new TypeError("Failed to fetch"));
    }
    if (url.endsWith("/api/v1/health")) {
      return Promise.resolve(
        new Response(JSON.stringify({ status: "ok", service: "lighthouse" }), {
          status: 200,
          headers: { "Content-Type": "application/json", "X-Request-ID": "req_livehealth01" },
        }),
      );
    }
    if (url.endsWith("/api/v1/health/ready")) {
      const payload =
        readyCode === 200
          ? {
              status: "ready",
              checks: { configuration: "ok", workspace: "ok", database: "ok", schema: "ok" },
            }
          : {
              status: "not_ready",
              checks: {
                configuration: "ok",
                workspace: "ok",
                database: "not_initialized",
                schema: "not_initialized",
              },
            };
      return Promise.resolve(
        new Response(JSON.stringify(payload), {
          status: readyCode,
          headers: { "Content-Type": "application/json", "X-Request-ID": "req_liveready02" },
        }),
      );
    }
    if (url.endsWith("/api/v1/system/info")) {
      return Promise.resolve(
        new Response(
          JSON.stringify({
            name: "Lighthouse",
            version,
            api_version: "v1",
            deployment_mode: "local",
            development_stage: "foundation",
          }),
          {
            status: 200,
            headers: { "Content-Type": "application/json", "X-Request-ID": "req_liveinfo03" },
          },
        ),
      );
    }
    return Promise.resolve(new Response("Not found", { status: 404 }));
  });
}

function renderApp(initialEntries: string[] = ["/"]) {
  const client = createLighthouseQueryClient();
  return render(
    <ThemeProvider>
      <QueryClientProvider client={client}>
        <TooltipProvider>
          <MemoryRouter initialEntries={initialEntries}>
            <AppRoutes />
          </MemoryRouter>
        </TooltipProvider>
      </QueryClientProvider>
    </ThemeProvider>,
  );
}

describe("Lighthouse foundation frontend", () => {
  it("renders real Overview readiness data, technical disclosure, and zero fake metrics", async () => {
    mockFoundationFetch({ version: "0.1.0.dev0" });
    const user = userEvent.setup();

    renderApp(["/"]);

    expect(await screen.findByText("5/5 foundation checks ready")).toBeInTheDocument();
    expect(screen.getByText("0.1.0.dev0")).toBeInTheDocument();
    expect(screen.getByText("Local Single-User")).toBeInTheDocument();
    expect(screen.queryByText(/datasets processed/i)).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: /Technical details/i }));
    expect(screen.getByText("req_liveready02")).toBeInTheDocument();
  });

  it("navigates across planned routes, settings, and unknown 404 route", async () => {
    mockFoundationFetch();
    const user = userEvent.setup();

    renderApp(["/"]);
    await screen.findByText("5/5 foundation checks ready");

    await user.click(screen.getByRole("link", { name: "Datasets" }));
    expect(await screen.findByRole("heading", { level: 1, name: "Datasets & Profiling" })).toBeInTheDocument();
    expect(screen.getByText(/Provisional workspace \(Part 6\.1\)/i)).toBeInTheDocument();

    await user.click(screen.getByRole("link", { name: "Quality" }));
    expect(await screen.findByRole("heading", { level: 1, name: "Quality Dashboard" })).toBeInTheDocument();
    expect(screen.getByRole("banner")).toHaveTextContent("Quality");
    expect(screen.getByRole("banner")).not.toHaveTextContent("Page Not Found");

    await user.click(screen.getByRole("link", { name: "Overview" }));
    expect(await screen.findByRole("heading", { name: "Workspace Overview" })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Workspace Capabilities" })).toBeInTheDocument();
    const main = screen.getByRole("main");
    expect(main.textContent).not.toMatch(/Planned Capabilities/i);
    // Only Executions & Safe Recovery remains Planned in Workspace Capabilities.
    const plannedInMain = Array.from(main.querySelectorAll("span")).filter(
      (el) => el.textContent === "Planned",
    );
    expect(plannedInMain).toHaveLength(1);

    await user.click(screen.getByRole("link", { name: "System & Settings" }));
    expect(await screen.findByRole("heading", { name: "System & Settings" })).toBeInTheDocument();
    // Shares live cached status cleanly without resetting to unverified values
    expect(screen.getByText("5/5 foundation checks ready")).toBeInTheDocument();

    renderApp(["/does-not-exist"]);
    expect(await screen.findByRole("heading", { name: "Page Not Found" })).toBeInTheDocument();
  });

  it("synchronizes shared theme state across sidebar, settings, storage, and OS matchMedia", async () => {
    window.localStorage.setItem(THEME_STORAGE_KEY, "corrupt_value");
    const mediaListeners: Array<(e: MediaQueryListEvent) => void> = [];
    vi.spyOn(window, "matchMedia").mockImplementation(
      (query: string) =>
        ({
          matches: false,
          media: query,
          onchange: null,
          addEventListener: (_evt: string, cb: (e: MediaQueryListEvent) => void) => {
            mediaListeners.push(cb);
          },
          removeEventListener: vi.fn(),
          dispatchEvent: vi.fn(),
        }) as unknown as MediaQueryList,
    );

    mockFoundationFetch();
    const user = userEvent.setup();
    renderApp(["/settings"]);

    // Falls back safely from corrupt localStorage to system (light)
    expect(document.documentElement.getAttribute("data-theme")).toBe("light");

    // Simulate OS switching to dark in system mode
    act(() => {
      for (const listener of mediaListeners) {
        listener({ matches: true } as MediaQueryListEvent);
      }
    });
    await waitFor(() => {
      expect(document.documentElement.getAttribute("data-theme")).toBe("dark");
    });

    // Click detailed Light option in Settings and check sidebar compact radio updates too
    const detailedGroup = screen.getByRole("radiogroup", { name: "Appearance theme" });
    const lightRadioDetailed = detailedGroup.querySelectorAll('[role="radio"]')[0];
    expect(lightRadioDetailed).toBeDefined();
    if (lightRadioDetailed) {
      await user.click(lightRadioDetailed);
    }

    expect(document.documentElement.getAttribute("data-theme")).toBe("light");
    expect(window.localStorage.getItem(THEME_STORAGE_KEY)).toBe("light");

    const sidebarGroup = screen.getByRole("radiogroup", { name: "Theme preference" });
    const sidebarLightRadio = sidebarGroup.querySelectorAll('[role="radio"]')[0];
    expect(sidebarLightRadio).toHaveAttribute("aria-checked", "true");
  });

  it("handles sidebar collapse and HTTP 503 / disconnected / retry states accurately", async () => {
    const fetchSpy = mockFoundationFetch({ readinessStatus: 503 });
    const user = userEvent.setup();
    renderApp(["/"]);

    expect(await screen.findByText("API Connected · Not Ready")).toBeInTheDocument();
    expect(screen.getByText("3/5 foundation checks ready")).toBeInTheDocument();

    const collapseBtn = screen.getByRole("button", { name: "Collapse navigation sidebar" });
    await user.click(collapseBtn);
    expect(window.localStorage.getItem("lighthouse.sidebar_collapsed")).toBe("true");
    expect(screen.getByRole("button", { name: "Expand navigation sidebar" })).toBeInTheDocument();

    // Switch backend mock to disconnected & trigger manual refresh -> preserves historical check notice
    fetchSpy.mockRejectedValue(new TypeError("Failed to fetch"));
    await user.click(screen.getByRole("button", { name: "Refresh backend status" }));
    expect(await screen.findByText(/Showing historical values/i)).toBeInTheDocument();
  });

  it("opens and closes the mobile navigation drawer and tolerates failing localStorage", async () => {
    vi.spyOn(Storage.prototype, "getItem").mockImplementation(() => {
      throw new DOMException("Blocked", "SecurityError");
    });
    vi.spyOn(Storage.prototype, "setItem").mockImplementation(() => {
      throw new DOMException("Blocked", "SecurityError");
    });
    mockFoundationFetch();
    const user = userEvent.setup();

    renderApp(["/"]);
    await screen.findByText("5/5 foundation checks ready");

    await user.click(screen.getByRole("button", { name: "Open navigation menu" }));
    expect(await screen.findByRole("dialog")).toBeInTheDocument();

    const drawer = screen.getByRole("dialog");
    const datasetsLink = drawer.querySelector('a[href="/datasets"]');
    expect(datasetsLink).not.toBeNull();
    if (datasetsLink) {
      await user.click(datasetsLink);
    }

    await waitFor(() => {
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    });
    expect(screen.getByRole("heading", { level: 1, name: "Datasets & Profiling" })).toBeInTheDocument();
  });

  it("distinguishes proxy 502 disconnection from genuine backend 500 and clears stale state on recovery", async () => {
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockImplementation(() =>
      Promise.resolve(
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
            },
          },
        ),
      ),
    );

    const user = userEvent.setup();
    renderApp(["/"]);

    expect(
      await screen.findByText("Local backend unreachable via development proxy"),
    ).toBeInTheDocument();
    expect(screen.getByText("Proxy · Backend Offline")).toBeInTheDocument();

    // Recover cleanly when backend comes online
    fetchSpy.mockImplementation((input) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.endsWith("/api/v1/health")) {
        return Promise.resolve(
          new Response(JSON.stringify({ status: "ok", service: "lighthouse" }), {
            status: 200,
            headers: { "Content-Type": "application/json", "X-Request-ID": "req_rec1" },
          }),
        );
      }
      if (url.endsWith("/api/v1/health/ready")) {
        return Promise.resolve(
          new Response(
            JSON.stringify({
              status: "ready",
              checks: { configuration: "ok", workspace: "ok", database: "ok", schema: "ok" },
            }),
            {
              status: 200,
              headers: { "Content-Type": "application/json", "X-Request-ID": "req_rec2" },
            },
          ),
        );
      }
      return Promise.resolve(
        new Response(
          JSON.stringify({
            name: "Lighthouse",
            version: "0.1.0.dev0",
            api_version: "v1",
            deployment_mode: "local",
            development_stage: "foundation",
          }),
          {
            status: 200,
            headers: { "Content-Type": "application/json", "X-Request-ID": "req_rec3" },
          },
        ),
      );
    });

    await user.click(screen.getByRole("button", { name: "Retry check" }));
    expect(await screen.findByText("5/5 foundation checks ready")).toBeInTheDocument();
    expect(screen.queryByText(/historical/i)).not.toBeInTheDocument();
  });
});
