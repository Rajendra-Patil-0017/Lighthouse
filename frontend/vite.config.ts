import type { IncomingMessage, ServerResponse } from "node:http";
import path from "node:path";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig, type HttpProxy } from "vite";

function writeProxyErrorResponse(err: NodeJS.ErrnoException, res: ServerResponse): void {
  if (res.headersSent || res.writableEnded) {
    return;
  }
  const isTimeout = err.code === "ETIMEDOUT" || err.code === "ESOCKETTIMEDOUT";
  const status = isTimeout ? 504 : 502;
  const code = isTimeout ? "PROXY_UPSTREAM_TIMEOUT" : "PROXY_UPSTREAM_UNAVAILABLE";
  const message = isTimeout
    ? "Local API gateway timed out waiting for the Lighthouse backend."
    : "Local API proxy could not reach the Lighthouse backend server.";

  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
    "X-Lighthouse-Proxy-Error": "true",
  });
  res.end(JSON.stringify({ proxy_error: { code, message } }));
}

function configureApiProxy(proxy: HttpProxy.Server): void {
  proxy.on("error", (err: Error, _req: IncomingMessage, res: ServerResponse) => {
    // Only HTTP ServerResponse has writeHead; WebSocket sockets pass through runtime check safely.
    if (typeof (res as Partial<ServerResponse>).writeHead === "function") {
      writeProxyErrorResponse(err as NodeJS.ErrnoException, res);
    }
  });
}

export default defineConfig({
  plugins: [react(), tailwindcss()],
  resolve: {
    alias: {
      "@": path.resolve(__dirname, "./src"),
    },
  },
  server: {
    host: "127.0.0.1",
    port: 5173,
    proxy: {
      "/api": {
        target: "http://127.0.0.1:8000",
        changeOrigin: true,
        configure: configureApiProxy,
      },
    },
  },
  preview: {
    host: "127.0.0.1",
    port: 4173,
  },
  test: {
    environment: "jsdom",
    globals: true,
    setupFiles: ["./src/test/setup.ts"],
    css: false,
    pool: "forks",
    poolOptions: {
      forks: {
        maxForks: 1,
        minForks: 1,
      },
    },
  },
});
