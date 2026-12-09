/**
 * Portable live Part 2.2 connector verification via real FastAPI, Vite proxy, and headless Chrome.
 *
 * Launches an isolated Uvicorn FastAPI server against a temporary workspace and a Vite dev
 * server, verifies real browser-origin CSV/XLSX ingestion -> GET /connector-info ->
 * POST /materialize -> 200 reuse -> 409 selection required -> 403 credential gate ->
 * 422 validation rejection -> independent SQLite/Parquet/source verification, then cleans up.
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
    if (fs.existsSync(candidate)) return candidate;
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
    if (fs.existsSync(candidate)) return candidate;
  }
  const lookupCmd = process.platform === "win32" ? "where" : "which";
  for (const bin of ["google-chrome", "chromium", "chromium-browser", "msedge"]) {
    const res = spawnSync(lookupCmd, [bin], { encoding: "utf8" });
    if (res.status === 0 && res.stdout) {
      const firstLine = res.stdout.split(/\r?\n/)[0]?.trim();
      if (firstLine && fs.existsSync(firstLine)) return firstLine;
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

  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "lighthouse_connector_live_"));
  const wsDir = path.join(tmpRoot, "workspace");
  const chromeProfile = path.join(tmpRoot, "chrome_profile");
  const xlsxMultiFixture = path.join(tmpRoot, "multi.xlsx");
  fs.mkdirSync(wsDir, { recursive: true });
  fs.mkdirSync(chromeProfile, { recursive: true });

  // Multi-sheet XLSX fixture: Summary (literal leading zeroes & formula), Raw (formula-free table)
  const genRes = spawnSync(
    backendPy,
    [
      "-c",
      `import zipfile, sys
with zipfile.ZipFile(sys.argv[1], "w", compression=zipfile.ZIP_DEFLATED) as zf:
    zf.writestr("[Content_Types].xml", b'<?xml version="1.0" encoding="UTF-8"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/><Override PartName="/xl/worksheets/sheet2.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/></Types>')
    zf.writestr("_rels/.rels", b'<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>')
    zf.writestr("xl/workbook.xml", b'<?xml version="1.0" encoding="UTF-8"?><workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheets><sheet name="Summary" sheetId="1" state="visible" r:id="rId1" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"/><sheet name="Ledger" sheetId="2" state="visible" r:id="rId2" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"/></sheets></workbook>')
    zf.writestr("xl/_rels/workbook.xml.rels", b'<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/><Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet2.xml"/></Relationships>')
    zf.writestr("xl/worksheets/sheet1.xml", b'<?xml version="1.0" encoding="UTF-8"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>k</t></is></c></row><row r="2"><c r="A2"><f>1+1</f><v>2</v></c></row></sheetData></worksheet>')
    zf.writestr("xl/worksheets/sheet2.xml", b'<?xml version="1.0" encoding="UTF-8"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>code</t></is></c><c r="B1" t="inlineStr"><is><t>amount</t></is></c></row><row r="2"><c r="A2" t="inlineStr"><is><t>00123</t></is></c><c r="B2"><v>45.5000</v></c></row></sheetData></worksheet>')`,
      xlsxMultiFixture,
    ],
    { encoding: "utf8" },
  );
  if (genRes.status !== 0) {
    throw new Error(`XLSX fixture build failed: ${genRes.stderr}`);
  }
  const xlsxBytes = fs.readFileSync(xlsxMultiFixture);
  const xlsxB64 = xlsxBytes.toString("base64");
  const xlsxSha = crypto.createHash("sha256").update(xlsxBytes).digest("hex");

  const csvBuf = Buffer.concat([
    Buffer.from([0xef, 0xbb, 0xbf]),
    Buffer.from("id,code,amount\r\n001,0042,12.3400\r\n002,NA,0.50\r\n", "utf8"),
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
          try {
          const b64ToBytes = (b64) => Uint8Array.from(atob(b64), (c) => c.charCodeAt(0));
          const tokRes = await fetch("/api/v1/security/mutation-token", {
            headers: { "X-Lighthouse-Request": "1" },
          });
          const tokJson = await tokRes.json();
          const mutHeaders = {
            "Content-Type": "application/json",
            "X-Lighthouse-Request": "1",
            "X-Lighthouse-Mutation-Token": tokJson.token,
          };

          // 1. CSV flow: ingest -> connector-info -> materialize (201) -> reuse (200) -> no-token (403)
          const csvIng = await fetch("/api/v1/datasets/ingest", {
            method: "POST",
            headers: {
              "Content-Type": "application/octet-stream",
              "X-Lighthouse-Request": "1",
              "X-Lighthouse-Mutation-Token": tokJson.token,
              "X-Lighthouse-Filename": "live_conn.csv",
              "Idempotency-Key": "idem-conn-csv-1",
            },
            body: b64ToBytes(${JSON.stringify(csvB64)}),
          });
          const csvIngJson = await csvIng.json();
          const csvInfo = await fetch("/api/v1/source-snapshots/" + csvIngJson.snapshot_id + "/connector-info");
          const csvInfoJson = await csvInfo.json();

          const csvNoTok = await fetch("/api/v1/source-snapshots/" + csvIngJson.snapshot_id + "/materialize", {
            method: "POST",
            headers: { "Content-Type": "application/json", "X-Lighthouse-Request": "1" },
            body: JSON.stringify({ source_format: "csv" }),
          });

          const csvMat1 = await fetch("/api/v1/source-snapshots/" + csvIngJson.snapshot_id + "/materialize", {
            method: "POST",
            headers: mutHeaders,
            body: JSON.stringify({ source_format: "csv" }),
          });
          const csvMat1Json = await csvMat1.json();

          const csvMat2 = await fetch("/api/v1/source-snapshots/" + csvIngJson.snapshot_id + "/materialize", {
            method: "POST",
            headers: mutHeaders,
            body: JSON.stringify({ source_format: "csv" }),
          });
          const csvMat2Json = await csvMat2.json();

          // 2. Multi-sheet XLSX flow: ingest -> info (selection_required) -> 409 -> 422 formula -> 201 Ledger -> 200 reuse
          const xlsxIng = await fetch("/api/v1/datasets/ingest", {
            method: "POST",
            headers: {
              "Content-Type": "application/octet-stream",
              "X-Lighthouse-Request": "1",
              "X-Lighthouse-Mutation-Token": tokJson.token,
              "X-Lighthouse-Filename": "live_multi.xlsx",
              "Idempotency-Key": "idem-conn-xlsx-1",
            },
            body: b64ToBytes(${JSON.stringify(xlsxB64)}),
          });
          const xlsxIngJson = await xlsxIng.json();
          const xlsxInfo = await fetch("/api/v1/source-snapshots/" + xlsxIngJson.snapshot_id + "/connector-info");
          const xlsxInfoJson = await xlsxInfo.json();

          const xlsx409 = await fetch("/api/v1/source-snapshots/" + xlsxIngJson.snapshot_id + "/materialize", {
            method: "POST",
            headers: mutHeaders,
            body: JSON.stringify({ source_format: "xlsx" }),
          });
          const xlsx409Json = await xlsx409.json();

          const xlsx422 = await fetch("/api/v1/source-snapshots/" + xlsxIngJson.snapshot_id + "/materialize", {
            method: "POST",
            headers: mutHeaders,
            body: JSON.stringify({ source_format: "xlsx", xlsx_sheet_name: "Summary" }),
          });
          const xlsx422Json = await xlsx422.json();

          const xlsxMat1 = await fetch("/api/v1/source-snapshots/" + xlsxIngJson.snapshot_id + "/materialize", {
            method: "POST",
            headers: mutHeaders,
            body: JSON.stringify({ source_format: "xlsx", xlsx_sheet_name: "Ledger" }),
          });
          const xlsxMat1Json = await xlsxMat1.json();

          const xlsxMat2 = await fetch("/api/v1/source-snapshots/" + xlsxIngJson.snapshot_id + "/materialize", {
            method: "POST",
            headers: mutHeaders,
            body: JSON.stringify({ source_format: "xlsx", xlsx_sheet_name: "Ledger" }),
          });
          const xlsxMat2Json = await xlsxMat2.json();

          const health = await fetch("/api/v1/health");
          return {
            origin: window.location.origin,
            csvSnapId: csvIngJson.snapshot_id,
            csvInfoStatus: csvInfo.status,
            csvNoTokStatus: csvNoTok.status,
            csvMat1Status: csvMat1.status,
            csvMat1Json,
            csvMat2Status: csvMat2.status,
            csvMat2Json,
            xlsxSnapId: xlsxIngJson.snapshot_id,
            xlsxInfoStatus: xlsxInfo.status,
            xlsxSelectionRequired: xlsxInfoJson.selection_required,
            xlsx409Status: xlsx409.status,
            xlsx409Code: xlsx409Json?.error?.code,
            xlsx422Status: xlsx422.status,
            xlsx422Code: xlsx422Json?.error?.code,
            xlsxMat1Status: xlsxMat1.status,
            xlsxMat1Json,
            xlsxMat2Status: xlsxMat2.status,
            xlsxMat2Json,
            healthStatus: health.status,
            uiTitle: document.title,
          };
          } catch (err) {
            return { jsError: String(err), stack: err && err.stack ? String(err.stack) : null };
          }
        })()`,
      },
      sessionId,
    );

    if (evalRes.exceptionDetails) {
      throw new Error(`CDP exception: ${JSON.stringify(evalRes.exceptionDetails)}`);
    }
    const out = evalRes.result.value;
    if (!out || out.jsError) throw new Error(`Browser evaluate failed: ${JSON.stringify(evalRes)}`);
    if (out.csvNoTokStatus !== 403) throw new Error(`Expected 403, got ${out.csvNoTokStatus}`);
    if (out.csvMat1Status !== 201 || out.csvMat1Json.reused !== false) {
      throw new Error(`CSV mat1 unexpected: ${JSON.stringify(out)}`);
    }
    if (out.csvMat2Status !== 200 || out.csvMat2Json.reused !== true) {
      throw new Error(`CSV mat2 reuse unexpected: ${JSON.stringify(out)}`);
    }
    if (!out.xlsxSelectionRequired || out.xlsx409Status !== 409 || out.xlsx409Code !== "CONNECTOR_SELECTION_REQUIRED") {
      throw new Error(`XLSX 409 selection unexpected: ${JSON.stringify(out)}`);
    }
    if (out.xlsx422Status !== 422 || out.xlsx422Code !== "CONNECTOR_VALIDATION_FAILED") {
      throw new Error(`XLSX 422 formula reject unexpected: ${JSON.stringify(out)}`);
    }
    if (out.xlsxMat1Status !== 201 || out.xlsxMat1Json.reused !== false) {
      throw new Error(`XLSX mat1 unexpected: ${JSON.stringify(out)}`);
    }
    if (out.xlsxMat2Status !== 200 || out.xlsxMat2Json.reused !== true) {
      throw new Error(`XLSX mat2 reuse unexpected: ${JSON.stringify(out)}`);
    }
    if (out.healthStatus !== 200) throw new Error(`Health failed: ${out.healthStatus}`);

    // Independently inspect SQLite rows, derived Zstd Parquet outputs, and immutable source checksums
    const verifyDb = spawnSync(
      backendPy,
      [
        "-c",
        `import hashlib, json
import polars as pl
from pathlib import Path
from lighthouse_engine.config import AppConfig
from lighthouse_engine.infrastructure.database import initialize_database
from lighthouse_engine.infrastructure.database.models import ArtifactORM, ConnectorMaterializationORM, SourceSnapshotORM

cfg = AppConfig.from_env(workspace_override=Path(${JSON.stringify(wsDir)}), environment="test")
_, sf = initialize_database(cfg)
with sf() as s:
    csv_snap = s.get(SourceSnapshotORM, ${JSON.stringify(out.csvSnapId)})
    xlsx_snap = s.get(SourceSnapshotORM, ${JSON.stringify(out.xlsxSnapId)})
    csv_mat = s.get(ConnectorMaterializationORM, ${JSON.stringify(out.csvMat1Json.materialization_id)})
    xlsx_mat = s.get(ConnectorMaterializationORM, ${JSON.stringify(out.xlsxMat1Json.materialization_id)})
    assert csv_snap and xlsx_snap and csv_mat and xlsx_mat
    csv_src = cfg.workspace_root / s.get(ArtifactORM, csv_snap.source_artifact_id).relative_path
    xlsx_src = cfg.workspace_root / s.get(ArtifactORM, xlsx_snap.source_artifact_id).relative_path
    assert hashlib.sha256(csv_src.read_bytes()).hexdigest() == ${JSON.stringify(csvSha)}
    assert hashlib.sha256(xlsx_src.read_bytes()).hexdigest() == ${JSON.stringify(xlsxSha)}
    csv_pq = cfg.workspace_root / s.get(ArtifactORM, csv_mat.derived_artifact_id).relative_path
    xlsx_pq = cfg.workspace_root / s.get(ArtifactORM, xlsx_mat.derived_artifact_id).relative_path
    df_csv = pl.read_parquet(csv_pq)
    df_xlsx = pl.read_parquet(xlsx_pq)
    assert all(dt == pl.String for dt in df_csv.dtypes) and df_csv.rows() == [("001", "0042", "12.3400"), ("002", "NA", "0.50")]
    assert all(dt == pl.String for dt in df_xlsx.dtypes) and df_xlsx.rows() == [("00123", "45.5000")]
    assert [p for p in cfg.layout.staging_dir.iterdir() if p.name.startswith("mat_")] == []
    print("DB_AND_PARQUET_VERIFIED:", json.dumps({
        "csv_rows": df_csv.height, "xlsx_rows": df_xlsx.height,
        "csv_parquet_bytes": csv_pq.stat().st_size, "xlsx_parquet_bytes": xlsx_pq.stat().st_size
    }))`,
      ],
      { cwd: BACKEND_DIR, encoding: "utf8" },
    );
    if (verifyDb.status !== 0) {
      throw new Error(`Independent verification failed: ${verifyDb.stdout}\n${verifyDb.stderr}`);
    }

    console.log(
      "CHROME_VITE_CONNECTOR_LIVE_OK:",
      JSON.stringify({
        origin: out.origin,
        uiTitle: out.uiTitle,
        csvMat1Status: out.csvMat1Status,
        csvMat2ReuseStatus: out.csvMat2Status,
        csvNoTokStatus: out.csvNoTokStatus,
        xlsx409Status: out.xlsx409Status,
        xlsx422Status: out.xlsx422Status,
        xlsxMat1Status: out.xlsxMat1Status,
        xlsxMat2ReuseStatus: out.xlsxMat2Status,
        healthStatus: out.healthStatus,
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
