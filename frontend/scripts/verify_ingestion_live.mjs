/**
 * Portable live Part 2.1 ingestion verification via real FastAPI, Vite dev proxy, and headless Chrome.
 *
 * Launches an isolated Uvicorn FastAPI server against a temporary workspace and a Vite dev
 * server, verifies direct HTTP origin/CLI token checks plus real browser-origin CSV/XLSX
 * uploads, idempotent replay, 409 conflict, unsupported format rejection, and 422 corrupted-replay
 * integrity detection over the real /api Vite proxy, then removes all temp resources cleanly.
 */

import { spawn, spawnSync } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const SCRIPT_DIR = path.dirname(fileURLToPath(import.meta.url));
const FRONTEND_DIR = path.resolve(SCRIPT_DIR, "..");
const REPO_ROOT = path.resolve(FRONTEND_DIR, "..");
const BACKEND_DIR = path.join(REPO_ROOT, "backend");
const VITE_JS = path.join(FRONTEND_DIR, "node_modules", "vite", "bin", "vite.js");

const BACKEND_PORT = Number(process.env.LIGHTHOUSE_BACKEND_PORT ?? "8000");
const FRONTEND_PORT = Number(process.env.LIGHTHOUSE_FRONTEND_PORT ?? "5173");

function resolveBackendPython() {
  if (process.env.LIGHTHOUSE_BACKEND_PYTHON) {
    return process.env.LIGHTHOUSE_BACKEND_PYTHON;
  }
  const candidates = [
    path.join(BACKEND_DIR, ".venv", "Scripts", "python.exe"),
    path.join(BACKEND_DIR, ".venv", "bin", "python"),
  ];
  for (const candidate of candidates) {
    if (fs.existsSync(candidate)) {
      return candidate;
    }
  }
  throw new Error(
    "Could not locate backend virtualenv Python. Set LIGHTHOUSE_BACKEND_PYTHON if installed elsewhere.",
  );
}

function resolveBrowserExecutable() {
  if (process.env.LIGHTHOUSE_BROWSER_EXE && fs.existsSync(process.env.LIGHTHOUSE_BROWSER_EXE)) {
    return process.env.LIGHTHOUSE_BROWSER_EXE;
  }
  const platformCandidates =
    process.platform === "win32"
      ? [
          "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe",
          "C:\\Program Files (x86)\\Google\\Chrome\\Application\\chrome.exe",
          "C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe",
          "C:\\Program Files\\Microsoft\\Edge\\Application\\msedge.exe",
        ]
      : process.platform === "darwin"
        ? [
            "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
            "/Applications/Chromium.app/Contents/MacOS/Chromium",
            "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
          ]
        : [
            "/usr/bin/google-chrome",
            "/usr/bin/chromium",
            "/usr/bin/chromium-browser",
            "/usr/bin/microsoft-edge",
          ];
  for (const candidate of platformCandidates) {
    if (fs.existsSync(candidate)) {
      return candidate;
    }
  }
  const lookupCmd = process.platform === "win32" ? "where" : "which";
  for (const bin of ["google-chrome", "chromium", "chromium-browser", "msedge"]) {
    const res = spawnSync(lookupCmd, [bin], { encoding: "utf8" });
    if (res.status === 0 && res.stdout) {
      const firstLine = res.stdout.split(/\r?\n/)[0]?.trim();
      if (firstLine && fs.existsSync(firstLine)) {
        return firstLine;
      }
    }
  }
  throw new Error(
    "No Chromium/Chrome/Edge executable found. Set LIGHTHOUSE_BROWSER_EXE to run live verification.",
  );
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function checkPortFree(host, port, name) {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection({ host, port });
    socket.once("connect", () => {
      socket.destroy();
      reject(new Error(`Loopback port ${host}:${String(port)} needed for ${name} is already in use.`));
    });
    socket.once("error", () => {
      socket.destroy();
      resolve();
    });
    socket.setTimeout(500, () => {
      socket.destroy();
      resolve();
    });
  });
}

function stopProc(proc) {
  return new Promise((resolve) => {
    if (!proc || proc.exitCode !== null) {
      resolve("already_exited");
      return;
    }
    proc.once("exit", () => resolve("stopped"));
    try {
      proc.kill("SIGTERM");
    } catch {
      resolve("kill_error");
      return;
    }
    setTimeout(() => {
      if (proc.exitCode === null && proc.pid) {
        try {
          if (process.platform === "win32") {
            spawnSync("taskkill", ["/PID", String(proc.pid), "/T", "/F"], { stdio: "ignore" });
          } else {
            proc.kill("SIGKILL");
          }
        } catch {
          // ignore cleanup failures
        }
      }
      resolve("forced");
    }, 2500);
  });
}

function httpReq(method, urlStr, headers = {}, body = null) {
  return new Promise((resolve, reject) => {
    const u = new URL(urlStr);
    const req = http.request(
      { hostname: u.hostname, port: u.port, path: u.pathname + u.search, method, headers },
      (res) => {
        const chunks = [];
        res.on("data", (c) => chunks.push(c));
        res.on("end", () =>
          resolve({
            status: res.statusCode ?? 0,
            headers: res.headers,
            body: Buffer.concat(chunks).toString("utf8"),
          }),
        );
      },
    );
    req.setTimeout(5000, () => req.destroy(new Error("timeout")));
    req.on("error", reject);
    if (body) req.write(body);
    req.end();
  });
}

async function waitForHttp(urlStr, timeoutMs = 20000) {
  const deadline = Date.now() + timeoutMs;
  let lastErr;
  while (Date.now() < deadline) {
    try {
      return await httpReq("GET", urlStr);
    } catch (e) {
      lastErr = e;
      await sleep(250);
    }
  }
  throw new Error(`Timed out waiting for ${urlStr}: ${String(lastErr)}`);
}

class CdpClient {
  constructor(wsUrl) {
    this.ws = new WebSocket(wsUrl);
    this.nextId = 1;
    this.pending = new Map();
    this.ready = new Promise((resolve, reject) => {
      this.ws.addEventListener("open", resolve);
      this.ws.addEventListener("error", (e) => reject(new Error(`WS error: ${String(e)}`)));
    });
    this.ws.addEventListener("message", (ev) => {
      const msg = JSON.parse(String(ev.data));
      if (msg.id !== undefined) {
        const entry = this.pending.get(msg.id);
        if (entry) {
          this.pending.delete(msg.id);
          if (msg.error) entry.reject(new Error(`CDP ${msg.error.message}`));
          else entry.resolve(msg.result);
        }
      }
    });
  }
  send(method, params = {}, sessionId = undefined) {
    const id = this.nextId++;
    const payload = { id, method, params };
    if (sessionId) payload.sessionId = sessionId;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.ws.send(JSON.stringify(payload));
    });
  }
  close() {
    this.ws.close();
  }
}

async function main() {
  if (!fs.existsSync(VITE_JS)) {
    throw new Error(`Missing Vite entrypoint at ${VITE_JS}; run pnpm install --frozen-lockfile first.`);
  }
  const backendPy = resolveBackendPython();
  const browserExe = resolveBrowserExecutable();

  await checkPortFree("127.0.0.1", BACKEND_PORT, "FastAPI backend");
  await checkPortFree("127.0.0.1", FRONTEND_PORT, "Vite dev server");

  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "lighthouse_ingest_live_"));
  const wsDir = path.join(tmpRoot, "workspace");
  const chromeProfile = path.join(tmpRoot, "chrome_profile");
  const xlsxFixture = path.join(tmpRoot, "sample.xlsx");
  fs.mkdirSync(wsDir, { recursive: true });
  fs.mkdirSync(chromeProfile, { recursive: true });

  const genRes = spawnSync(
    backendPy,
    [
      "-c",
      `import zipfile, sys
with zipfile.ZipFile(sys.argv[1], "w", compression=zipfile.ZIP_DEFLATED) as zf:
    zf.writestr("[Content_Types].xml", b'<?xml version="1.0" encoding="UTF-8"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/></Types>')
    zf.writestr("_rels/.rels", b'<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>')
    zf.writestr("xl/workbook.xml", b'<?xml version="1.0" encoding="UTF-8"?><workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheets><sheet name="S1" sheetId="1" r:id="rId1" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"/></sheets></workbook>')
    zf.writestr("xl/_rels/workbook.xml.rels", b'<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/></Relationships>')
    zf.writestr("xl/worksheets/sheet1.xml", b'<?xml version="1.0" encoding="UTF-8"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData/></worksheet>')`,
      xlsxFixture,
    ],
    { encoding: "utf8" },
  );
  if (genRes.status !== 0) {
    throw new Error(`XLSX fixture build failed: ${genRes.stderr}`);
  }
  const xlsxBytes = fs.readFileSync(xlsxFixture);
  const xlsxB64 = xlsxBytes.toString("base64");
  const xlsxSha = crypto.createHash("sha256").update(xlsxBytes).digest("hex");

  const csvBuf = Buffer.concat([
    Buffer.from([0xef, 0xbb, 0xbf]),
    Buffer.from("id,donor,amount\n1,Alice,10.50\n2,Bob,25.00\n", "utf8"),
  ]);
  const csvB64 = csvBuf.toString("base64");
  const csvSha = crypto.createHash("sha256").update(csvBuf).digest("hex");

  const bLog = fs.openSync(path.join(tmpRoot, "backend.log"), "w");
  const vLog = fs.openSync(path.join(tmpRoot, "vite.log"), "w");

  const backendProc = spawn(
    backendPy,
    [
      "-m",
      "uvicorn",
      "lighthouse_engine.api.app:create_app",
      "--factory",
      "--host",
      "127.0.0.1",
      "--port",
      String(BACKEND_PORT),
      "--no-access-log",
    ],
    {
      cwd: BACKEND_DIR,
      env: { ...process.env, LIGHTHOUSE_WORKSPACE: wsDir },
      stdio: ["ignore", bLog, bLog],
    },
  );
  const viteProc = spawn(
    process.execPath,
    [VITE_JS, "--host", "127.0.0.1", "--port", String(FRONTEND_PORT), "--strictPort"],
    { cwd: FRONTEND_DIR, stdio: ["ignore", vLog, vLog] },
  );

  let chromeProc = null;
  let cdp = null;

  try {
    await waitForHttp(`http://127.0.0.1:${BACKEND_PORT}/api/v1/health`);
    await waitForHttp(`http://127.0.0.1:${FRONTEND_PORT}/`);

    const directUntrusted = await httpReq(
      "GET",
      `http://127.0.0.1:${BACKEND_PORT}/api/v1/security/mutation-token`,
      { Origin: "https://evil.example", "X-Lighthouse-Request": "1" },
    );
    if (directUntrusted.status !== 403) {
      throw new Error(`Expected 403 for untrusted origin, got ${directUntrusted.status}`);
    }
    const directCliTok = await httpReq(
      "GET",
      `http://127.0.0.1:${BACKEND_PORT}/api/v1/security/mutation-token`,
      { "X-Lighthouse-Request": "1", "X-Lighthouse-Client": "cli" },
    );
    if (directCliTok.status !== 200) {
      throw new Error(`Expected 200 for CLI token bootstrap, got ${directCliTok.status}`);
    }
    console.log("DIRECT_HTTP_ORIGIN_AND_CLI_TOKEN: OK (403 untrusted, 200 CLI)");

    chromeProc = spawn(
      browserExe,
      [
        "--headless=new",
        "--disable-gpu",
        "--remote-debugging-port=0",
        "--proxy-bypass-list=<-loopback>",
        `--user-data-dir=${chromeProfile}`,
        "--no-first-run",
        "--no-default-browser-check",
        "about:blank",
      ],
      { stdio: ["ignore", "pipe", "pipe"] },
    );

    const wsUrl = await new Promise((resolve, reject) => {
      let stderrBuf = "";
      const timer = setTimeout(() => {
        reject(new Error(`Browser DevTools URL timeout. stderr=${stderrBuf}`));
      }, 15000);
      chromeProc.stderr.on("data", (chunk) => {
        stderrBuf += chunk.toString();
        const match = /DevTools listening on (ws:\/\/[^\s]+)/.exec(stderrBuf);
        if (match && match[1]) {
          clearTimeout(timer);
          resolve(match[1]);
        }
      });
      chromeProc.once("exit", (code) => {
        clearTimeout(timer);
        reject(new Error(`Browser exited early code=${String(code)} stderr=${stderrBuf}`));
      });
    });

    cdp = new CdpClient(wsUrl);
    await cdp.ready;
    const { targetId } = await cdp.send("Target.createTarget", {
      url: `http://127.0.0.1:${FRONTEND_PORT}/`,
    });
    const { sessionId } = await cdp.send("Target.attachToTarget", { targetId, flatten: true });
    await cdp.send("Page.enable", {}, sessionId);
    await cdp.send("Runtime.enable", {}, sessionId);
    const navDeadline = Date.now() + 10000;
    while (Date.now() < navDeadline) {
      const probe = await cdp.send(
        "Runtime.evaluate",
        {
          returnByValue: true,
          expression: "({ origin: window.location.origin, state: document.readyState })",
        },
        sessionId,
      );
      if (
        probe?.result?.value?.origin === `http://127.0.0.1:${FRONTEND_PORT}` &&
        probe?.result?.value?.state === "complete"
      ) {
        break;
      }
      await sleep(150);
    }

    const evalRes = await cdp.send(
      "Runtime.evaluate",
      {
        awaitPromise: true,
        returnByValue: true,
        expression: `(async () => {
          const b64ToBytes = (b64) => Uint8Array.from(atob(b64), (c) => c.charCodeAt(0));
          const tokRes = await fetch("/api/v1/security/mutation-token", {
            headers: { "X-Lighthouse-Request": "1" },
          });
          const tokJson = await tokRes.json();

          const noTokRes = await fetch("/api/v1/datasets/ingest", {
            method: "POST",
            headers: {
              "Content-Type": "application/octet-stream",
              "X-Lighthouse-Request": "1",
              "X-Lighthouse-Filename": "no_tok.csv",
              "Idempotency-Key": "idem-browser-notok",
            },
            body: b64ToBytes(${JSON.stringify(csvB64)}),
          });

          const csvRes = await fetch("/api/v1/datasets/ingest", {
            method: "POST",
            headers: {
              "Content-Type": "application/octet-stream",
              "X-Lighthouse-Request": "1",
              "X-Lighthouse-Mutation-Token": tokJson.token,
              "X-Lighthouse-Filename": "browser_bom.csv",
              "Idempotency-Key": "idem-browser-csv-1",
            },
            body: b64ToBytes(${JSON.stringify(csvB64)}),
          });
          const csvJson = await csvRes.json();

          const replayRes = await fetch("/api/v1/datasets/ingest", {
            method: "POST",
            headers: {
              "Content-Type": "application/octet-stream",
              "X-Lighthouse-Request": "1",
              "X-Lighthouse-Mutation-Token": tokJson.token,
              "X-Lighthouse-Filename": "browser_bom.csv",
              "Idempotency-Key": "idem-browser-csv-1",
            },
            body: b64ToBytes(${JSON.stringify(csvB64)}),
          });
          const replayJson = await replayRes.json();

          const conflictRes = await fetch("/api/v1/datasets/ingest", {
            method: "POST",
            headers: {
              "Content-Type": "application/octet-stream",
              "X-Lighthouse-Request": "1",
              "X-Lighthouse-Mutation-Token": tokJson.token,
              "X-Lighthouse-Filename": "browser_bom.csv",
              "Idempotency-Key": "idem-browser-csv-1",
            },
            body: new TextEncoder().encode("different,csv\\n9,9\\n"),
          });

          const xlsxRes = await fetch("/api/v1/datasets/ingest", {
            method: "POST",
            headers: {
              "Content-Type": "application/octet-stream",
              "X-Lighthouse-Request": "1",
              "X-Lighthouse-Mutation-Token": tokJson.token,
              "X-Lighthouse-Filename": "browser_sheet.xlsx",
              "Idempotency-Key": "idem-browser-xlsx-1",
            },
            body: b64ToBytes(${JSON.stringify(xlsxB64)}),
          });
          const xlsxJson = await xlsxRes.json();

          const badExtRes = await fetch("/api/v1/datasets/ingest", {
            method: "POST",
            headers: {
              "Content-Type": "application/octet-stream",
              "X-Lighthouse-Request": "1",
              "X-Lighthouse-Mutation-Token": tokJson.token,
              "X-Lighthouse-Filename": "notes.txt",
              "Idempotency-Key": "idem-browser-badext-1",
            },
            body: new TextEncoder().encode("hello"),
          });

          return {
            origin: window.location.origin,
            tokStatus: tokRes.status,
            noTokStatus: noTokRes.status,
            csvStatus: csvRes.status,
            csvJson,
            replayStatus: replayRes.status,
            replayJson,
            conflictStatus: conflictRes.status,
            xlsxStatus: xlsxRes.status,
            xlsxJson,
            badExtStatus: badExtRes.status,
            token: tokJson.token,
          };
        })()`,
      },
      sessionId,
    );

    const out = evalRes.result.value;
    if (!out) throw new Error(`Evaluate returned empty: ${JSON.stringify(evalRes)}`);
    if (out.origin !== `http://127.0.0.1:${FRONTEND_PORT}`) {
      throw new Error(`Unexpected origin: ${out.origin}`);
    }
    if (out.tokStatus !== 200) throw new Error(`tokStatus=${out.tokStatus}`);
    if (out.noTokStatus !== 403) throw new Error(`noTokStatus=${out.noTokStatus}`);
    if (out.csvStatus !== 201 || out.csvJson.sha256_hex !== csvSha) {
      throw new Error(`CSV ingest mismatch: ${JSON.stringify(out)}`);
    }
    if (out.replayStatus !== 200 || out.replayJson.idempotent_replay !== true) {
      throw new Error(`Replay mismatch: ${JSON.stringify(out)}`);
    }
    if (out.conflictStatus !== 409) throw new Error(`conflictStatus=${out.conflictStatus}`);
    if (out.xlsxStatus !== 201 || out.xlsxJson.sha256_hex !== xlsxSha) {
      throw new Error(`XLSX ingest mismatch: ${JSON.stringify(out)}`);
    }
    if (out.badExtStatus !== 415) throw new Error(`badExtStatus=${out.badExtStatus}`);

    // Verify committed files & DB parity, then corrupt CSV on disk and verify replay rejects (422)
    const verifyDb = spawnSync(
      backendPy,
      [
        "-c",
        `import hashlib, json
from pathlib import Path
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.identifiers import DatasetId
from lighthouse_engine.infrastructure.database import initialize_database, list_dataset_metadata

cfg = AppConfig.from_env(workspace_override=Path(${JSON.stringify(wsDir)}), environment="test")
_, sf = initialize_database(cfg)
csv_ds = ${JSON.stringify(out.csvJson.dataset_id)}
xlsx_ds = ${JSON.stringify(out.xlsxJson.dataset_id)}
with sf() as s:
    b_csv = list_dataset_metadata(s, DatasetId(csv_ds))
    b_xlsx = list_dataset_metadata(s, DatasetId(xlsx_ds))
assert b_csv and len(b_csv.snapshots) == 1 and len(b_csv.artifacts) == 1
assert b_xlsx and len(b_xlsx.snapshots) == 1 and len(b_xlsx.artifacts) == 1
p_csv = cfg.workspace_root / b_csv.artifacts[0].relative_path
p_xlsx = cfg.workspace_root / b_xlsx.artifacts[0].relative_path
assert hashlib.sha256(p_csv.read_bytes()).hexdigest() == b_csv.snapshots[0].sha256_hex == ${JSON.stringify(csvSha)}
assert hashlib.sha256(p_xlsx.read_bytes()).hexdigest() == b_xlsx.snapshots[0].sha256_hex == ${JSON.stringify(xlsxSha)}
assert [p for p in cfg.layout.staging_dir.iterdir() if p.name.startswith("ingest_")] == []
# Simulate same-size byte corruption on disk to verify 422 replay integrity check
raw = bytearray(p_csv.read_bytes())
raw[-1] ^= 0xFF
p_csv.write_bytes(bytes(raw))
print("DB_AND_DISK_VERIFIED:", json.dumps({"csv_bytes": p_csv.stat().st_size, "xlsx_bytes": p_xlsx.stat().st_size}))`,
      ],
      { cwd: BACKEND_DIR, encoding: "utf8" },
    );
    if (verifyDb.status !== 0) {
      throw new Error(`DB verification failed: ${verifyDb.stdout}\n${verifyDb.stderr}`);
    }

    const corruptReplayRes = await cdp.send(
      "Runtime.evaluate",
      {
        awaitPromise: true,
        returnByValue: true,
        expression: `(async () => {
          const b64ToBytes = (b64) => Uint8Array.from(atob(b64), (c) => c.charCodeAt(0));
          const r = await fetch("/api/v1/datasets/ingest", {
            method: "POST",
            headers: {
              "Content-Type": "application/octet-stream",
              "X-Lighthouse-Request": "1",
              "X-Lighthouse-Mutation-Token": ${JSON.stringify(out.token)},
              "X-Lighthouse-Filename": "browser_bom.csv",
              "Idempotency-Key": "idem-browser-csv-1",
            },
            body: b64ToBytes(${JSON.stringify(csvB64)}),
          });
          const body = await r.json();
          return { status: r.status, code: body?.error?.code };
        })()`,
      },
      sessionId,
    );
    const cr = corruptReplayRes.result.value;
    if (!cr || cr.status !== 422 || cr.code !== "DATA_INTEGRITY") {
      throw new Error(`Expected 422 DATA_INTEGRITY on corrupted replay, got ${JSON.stringify(cr)}`);
    }

    console.log(
      "CHROME_VITE_PROXY_RESULTS:",
      JSON.stringify({
        origin: out.origin,
        tokStatus: out.tokStatus,
        noTokStatus: out.noTokStatus,
        csvStatus: out.csvStatus,
        csvShaMatch: out.csvJson.sha256_hex === csvSha,
        replayStatus: out.replayStatus,
        replayedFlag: out.replayJson.idempotent_replay,
        conflictStatus: out.conflictStatus,
        xlsxStatus: out.xlsxStatus,
        xlsxShaMatch: out.xlsxJson.sha256_hex === xlsxSha,
        badExtStatus: out.badExtStatus,
        corruptedReplayStatus: cr.status,
        corruptedReplayCode: cr.code,
      }),
    );
    console.log(verifyDb.stdout.trim());
  } finally {
    cdp?.close();
    await stopProc(chromeProc);
    await stopProc(viteProc);
    await stopProc(backendProc);
    fs.closeSync(bLog);
    fs.closeSync(vLog);
    await sleep(300);
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
