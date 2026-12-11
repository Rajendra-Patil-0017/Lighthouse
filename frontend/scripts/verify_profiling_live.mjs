/**
 * Portable live Part 3.1.3 profiling verification through FastAPI and Vite proxy.
 */

import { spawn } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const scriptDir = path.dirname(fileURLToPath(import.meta.url));
const frontendDir = path.resolve(scriptDir, "..");
const repoRoot = path.resolve(frontendDir, "..");
const backendDir = path.join(repoRoot, "backend");
const viteJs = path.join(frontendDir, "node_modules", "vite", "bin", "vite.js");
const backendPort = Number(process.env.LIGHTHOUSE_BACKEND_PORT ?? "8000");
const frontendPort = Number(process.env.LIGHTHOUSE_FRONTEND_PORT ?? "5173");

function pythonExe() {
  for (const candidate of [
    path.join(backendDir, ".venv", "Scripts", "python.exe"),
    path.join(backendDir, ".venv", "bin", "python"),
  ]) {
    if (fs.existsSync(candidate)) return candidate;
  }
  throw new Error("Could not locate the Lighthouse backend virtualenv Python.");
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function checkPort(port, name) {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection({ host: "127.0.0.1", port });
    socket.once("connect", () => {
      socket.destroy();
      reject(new Error(`Port ${port} needed for ${name} is already in use.`));
    });
    socket.once("error", () => {
      socket.destroy();
      resolve();
    });
  });
}

function httpReq(method, url, headers = {}, body = null) {
  return new Promise((resolve, reject) => {
    const u = new URL(url);
    const req = http.request(
      {
        hostname: u.hostname,
        port: u.port,
        path: u.pathname + u.search,
        method,
        headers,
      },
      (res) => {
        const chunks = [];
        res.on("data", (chunk) => chunks.push(chunk));
        res.on("end", () =>
          resolve({
            status: res.statusCode ?? 0,
            headers: res.headers,
            body: Buffer.concat(chunks).toString("utf8"),
          }),
        );
      },
    );
    req.setTimeout(120000, () => req.destroy(new Error("timeout")));
    req.on("error", reject);
    if (body) req.write(body);
    req.end();
  });
}

async function waitForHttp(url, timeoutMs = 20000) {
  const deadline = Date.now() + timeoutMs;
  let lastError;
  while (Date.now() < deadline) {
    try {
      return await httpReq("GET", url);
    } catch (error) {
      lastError = error;
      await sleep(250);
    }
  }
  throw new Error(`Timed out waiting for ${url}: ${String(lastError)}`);
}

async function stopProc(proc) {
  if (!proc || proc.exitCode !== null) return;
  proc.kill("SIGTERM");
  await sleep(500);
  if (proc.exitCode === null) proc.kill("SIGKILL");
}

async function main() {
  const py = pythonExe();
  await checkPort(backendPort, "backend");
  await checkPort(frontendPort, "Vite");

  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "lighthouse_profiling_live_"));
  const workspace = path.join(tmpRoot, "workspace");
  fs.mkdirSync(workspace, { recursive: true });
  const bLog = fs.openSync(path.join(tmpRoot, "backend.log"), "w");
  const vLog = fs.openSync(path.join(tmpRoot, "vite.log"), "w");
  const backend = spawn(
    py,
    [
      "-m",
      "uvicorn",
      "lighthouse_engine.api.app:create_app",
      "--factory",
      "--host",
      "127.0.0.1",
      "--port",
      String(backendPort),
      "--no-access-log",
    ],
    {
      cwd: backendDir,
      env: { ...process.env, LIGHTHOUSE_WORKSPACE: workspace },
      stdio: ["ignore", bLog, bLog],
    },
  );
  const vite = spawn(
    process.execPath,
    [viteJs, "--host", "127.0.0.1", "--port", String(frontendPort), "--strictPort"],
    { cwd: frontendDir, stdio: ["ignore", vLog, vLog] },
  );

  try {
    await waitForHttp(`http://127.0.0.1:${backendPort}/api/v1/health`);
    await waitForHttp(`http://127.0.0.1:${frontendPort}/`);

    const tokenResponse = await httpReq(
      "GET",
      `http://127.0.0.1:${frontendPort}/api/v1/security/mutation-token`,
      { "X-Lighthouse-Request": "1", "X-Lighthouse-Client": "cli" },
    );
    if (tokenResponse.status !== 200) throw new Error(`mutation token failed: ${tokenResponse.body}`);
    const token = JSON.parse(tokenResponse.body).token;
    const headers = {
      "X-Lighthouse-Request": "1",
      "X-Lighthouse-Client": "cli",
      "X-Lighthouse-Mutation-Token": token,
    };

    const csv = Buffer.from("id,amount\n001,10.00\n002,10.00\n001,10.00\n", "utf8");
    const ingest = await httpReq(
      "POST",
      `http://127.0.0.1:${frontendPort}/api/v1/datasets/ingest`,
      {
        ...headers,
        "Content-Type": "application/octet-stream",
        "X-Lighthouse-Filename": "profiling_live.csv",
        "Idempotency-Key": "profiling-live-ingest",
      },
      csv,
    );
    if (ingest.status !== 201) throw new Error(`ingest failed: ${ingest.body}`);
    const snapshotId = JSON.parse(ingest.body).snapshot_id;

    const mat = await httpReq(
      "POST",
      `http://127.0.0.1:${frontendPort}/api/v1/source-snapshots/${snapshotId}/materialize`,
      { ...headers, "Content-Type": "application/json" },
      JSON.stringify({ source_format: "csv" }),
    );
    if (mat.status !== 201) throw new Error(`materialize failed: ${mat.body}`);
    const materializationId = JSON.parse(mat.body).materialization_id;

    const profileOne = await httpReq(
      "POST",
      `http://127.0.0.1:${frontendPort}/api/v1/materializations/${materializationId}/profiles`,
      { ...headers, "Content-Type": "application/json" },
      JSON.stringify({}),
    );
    if (profileOne.status !== 201) throw new Error(`profile create failed: ${profileOne.body}`);
    const profileOneJson = JSON.parse(profileOne.body);

    const profileTwo = await httpReq(
      "POST",
      `http://127.0.0.1:${frontendPort}/api/v1/materializations/${materializationId}/profiles`,
      { ...headers, "Content-Type": "application/json" },
      JSON.stringify({}),
    );
    if (profileTwo.status !== 200) throw new Error(`profile reuse failed: ${profileTwo.body}`);
    const profileTwoJson = JSON.parse(profileTwo.body);

    const history = await httpReq(
      "GET",
      `http://127.0.0.1:${frontendPort}/api/v1/materializations/${materializationId}/profiles?limit=20`,
      { "X-Lighthouse-Request": "1", "X-Lighthouse-Client": "cli" },
    );
    if (history.status !== 200) throw new Error(`profile history failed: ${history.body}`);

    const detail = await httpReq(
      "GET",
      `http://127.0.0.1:${frontendPort}/api/v1/profiles/${profileOneJson.profile_id}`,
      { "X-Lighthouse-Request": "1", "X-Lighthouse-Client": "cli" },
    );
    if (detail.status !== 200) throw new Error(`profile detail failed: ${detail.body}`);
    const detailJson = JSON.parse(detail.body);
    if (profileTwoJson.reused !== true) throw new Error("Exact profile reuse did not reuse record");
    if (detailJson.profile.profile_schema_version !== "extended_profile_v1") {
      throw new Error("Profile detail payload has unexpected schema");
    }
    if (detail.headers["cache-control"] !== "no-store, no-cache, must-revalidate, private") {
      throw new Error("Profile detail missing no-store cache policy");
    }

    console.log(
      "CHROME_VITE_PROFILING_LIVE_OK:",
      JSON.stringify({
        materializationId,
        profileId: profileOneJson.profile_id,
        createStatus: profileOne.status,
        reuseStatus: profileTwo.status,
        historyStatus: history.status,
        detailStatus: detail.status,
      }),
    );
  } finally {
    await stopProc(vite);
    await stopProc(backend);
  }
}

await main();
