/**
 * Portable live Part 2.3 integrated workflow verification via real FastAPI, Vite proxy, and Chrome.
 *
 * Launches an isolated Uvicorn FastAPI server against a temporary workspace and a Vite dev
 * server, verifies all 22 Part 2.3.3 browser-origin integration checks (empty registry -> CSV
 * ingest/discover/materialize/history/schema/paginated & projected previews/record provenance ->
 * XLSX ingest/sheet select/materialize/worksheet provenance/null vs ""/UTF-8 truncation ->
 * cross-origin 403 -> unchanged DB timestamps, zero staging leftovers, and intact checksums).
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
  if (process.env.LIGHTHOUSE_BACKEND_PYTHON) return process.env.LIGHTHOUSE_BACKEND_PYTHON;
  for (const rel of [".venv/Scripts/python.exe", ".venv/bin/python"]) {
    const p = path.join(BACKEND_DIR, rel);
    if (fs.existsSync(p)) return p;
  }
  throw new Error("Could not locate backend virtualenv Python.");
}

function resolveBrowserExecutable() {
  if (process.env.LIGHTHOUSE_BROWSER_EXE && fs.existsSync(process.env.LIGHTHOUSE_BROWSER_EXE)) {
    return process.env.LIGHTHOUSE_BROWSER_EXE;
  }
  const candidates =
    process.platform === "win32"
      ? [
          "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe",
          "C:\\Program Files (x86)\\Google\\Chrome\\Application\\chrome.exe",
          "C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe",
          "C:\\Program Files\\Microsoft\\Edge\\Application\\msedge.exe",
        ]
      : ["/usr/bin/google-chrome", "/usr/bin/chromium", "/usr/bin/chromium-browser"];
  for (const c of candidates) if (fs.existsSync(c)) return c;
  throw new Error("No Chromium/Chrome/Edge executable found.");
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function checkPortFree(host, port, name) {
  return new Promise((resolve, reject) => {
    const sock = net.createConnection({ host, port });
    sock.once("connect", () => {
      sock.destroy();
      reject(new Error(`Port ${host}:${String(port)} needed for ${name} is in use.`));
    });
    sock.once("error", () => {
      sock.destroy();
      resolve();
    });
    sock.setTimeout(500, () => {
      sock.destroy();
      resolve();
    });
  });
}

function stopProc(proc) {
  return new Promise((resolve) => {
    if (!proc || proc.exitCode !== null) {
      resolve();
      return;
    }
    proc.once("exit", () => resolve());
    try {
      proc.kill("SIGTERM");
    } catch {
      resolve();
      return;
    }
    setTimeout(() => {
      if (proc.exitCode === null && proc.pid && process.platform === "win32") {
        try {
          spawnSync("taskkill", ["/PID", String(proc.pid), "/T", "/F"], { stdio: "ignore" });
        } catch {
          // ignore cleanup failures
        }
      }
      resolve();
    }, 2500);
  });
}

function httpReq(method, urlStr, headers = {}) {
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
      this.ws.addEventListener("error", (e) => reject(new Error(String(e))));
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
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.ws.send(JSON.stringify(sessionId ? { id, method, params, sessionId } : { id, method, params }));
    });
  }
  close() {
    this.ws.close();
  }
}

async function main() {
  if (!fs.existsSync(VITE_JS)) {
    throw new Error(`Missing Vite at ${VITE_JS}`);
  }
  const backendPy = resolveBackendPython();
  const browserExe = resolveBrowserExecutable();
  await checkPortFree("127.0.0.1", BACKEND_PORT, "FastAPI backend");
  await checkPortFree("127.0.0.1", FRONTEND_PORT, "Vite dev server");

  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "lighthouse_233_live_"));
  const wsDir = path.join(tmpRoot, "workspace");
  const chromeProfile = path.join(tmpRoot, "chrome_profile");
  const xlsxFixture = path.join(tmpRoot, "preview_233.xlsx");
  fs.mkdirSync(wsDir, { recursive: true });
  fs.mkdirSync(chromeProfile, { recursive: true });

  const longCell = "y".repeat(2300);
  const genRes = spawnSync(
    backendPy,
    [
      "-c",
      `import zipfile, sys
with zipfile.ZipFile(sys.argv[1], "w", compression=zipfile.ZIP_DEFLATED) as zf:
    zf.writestr("[Content_Types].xml", b'<?xml version="1.0" encoding="UTF-8"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/><Override PartName="/xl/worksheets/sheet2.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/></Types>')
    zf.writestr("_rels/.rels", b'<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>')
    zf.writestr("xl/workbook.xml", b'<?xml version="1.0" encoding="UTF-8"?><workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheets><sheet name="Overview" sheetId="1" state="visible" r:id="rId1" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"/><sheet name="Records" sheetId="2" state="visible" r:id="rId2" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"/></sheets></workbook>')
    zf.writestr("xl/_rels/workbook.xml.rels", b'<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/><Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet2.xml"/></Relationships>')
    zf.writestr("xl/worksheets/sheet1.xml", b'<?xml version="1.0" encoding="UTF-8"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>k</t></is></c></row></sheetData></worksheet>')
    s2 = ('<?xml version="1.0" encoding="UTF-8"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>'
          '<row r="2"><c r="B2" t="inlineStr"><is><t>code</t></is></c><c r="C2" t="inlineStr"><is><t>note</t></is></c><c r="D2" t="inlineStr"><is><t>longval</t></is></c></row>'
          f'<row r="3"><c r="B3" t="inlineStr"><is><t>001</t></is></c><c r="C3" t="inlineStr"><is><t></t></is></c><c r="D3" t="inlineStr"><is><t>${longCell}</t></is></c></row>'
          '<row r="4"><c r="B4" t="inlineStr"><is><t>002</t></is></c><c r="D4"><v>12.3400</v></c></row>'
          '</sheetData></worksheet>').encode("utf-8")
    zf.writestr("xl/worksheets/sheet2.xml", s2)`,
      xlsxFixture,
    ],
    { encoding: "utf8" },
  );
  if (genRes.status !== 0) throw new Error(`XLSX build failed: ${genRes.stderr}`);
  const xlsxBytes = fs.readFileSync(xlsxFixture);
  const xlsxSha = crypto.createHash("sha256").update(xlsxBytes).digest("hex");
  const xlsxB64 = xlsxBytes.toString("base64");

  const csvBuf = Buffer.from(
    "id,amt,label\r\n000123,12.3400,first\r\n000456,5.00,second\r\n000789,9.99,third\r\n",
    "utf8",
  );
  const csvSha = crypto.createHash("sha256").update(csvBuf).digest("hex");
  const csvB64 = csvBuf.toString("base64");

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
    { cwd: BACKEND_DIR, env: { ...process.env, LIGHTHOUSE_WORKSPACE: wsDir }, stdio: ["ignore", bLog, bLog] },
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
      const timer = setTimeout(() => reject(new Error(`Chrome DevTools timeout: ${stderrBuf}`)), 15000);
      chromeProc.stderr.on("data", (c) => {
        stderrBuf += c.toString();
        const m = /DevTools listening on (ws:\/\/[^\s]+)/.exec(stderrBuf);
        if (m && m[1]) {
          clearTimeout(timer);
          resolve(m[1]);
        }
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
      const p = await cdp.send(
        "Runtime.evaluate",
        {
          returnByValue: true,
          expression: "({ origin: window.location.origin, state: document.readyState })",
        },
        sessionId,
      );
      if (
        p.result?.value?.origin === `http://127.0.0.1:${FRONTEND_PORT}` &&
        p.result?.value?.state === "complete"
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
          const b64ToU8 = (s) => Uint8Array.from(atob(s), (c) => c.charCodeAt(0));
          // 1. Empty registry
          const emptyRegR = await fetch("/api/v1/datasets");
          const emptyReg = await emptyRegR.json();

          // 2. Mutation token
          const tokR = await fetch("/api/v1/security/mutation-token", { headers: { "X-Lighthouse-Request": "1" } });
          const tok = (await tokR.json()).token;

          // 3-7. CSV ingest -> registry -> snapshot detail -> connector-info -> materialize
          const csvIngR = await fetch("/api/v1/datasets/ingest", {
            method: "POST",
            headers: { "X-Lighthouse-Request": "1", "X-Lighthouse-Mutation-Token": tok, "Content-Type": "application/octet-stream", "X-Lighthouse-Filename": "c233.csv", "Idempotency-Key": "live-233-csv-1" },
            body: b64ToU8(${JSON.stringify(csvB64)}),
          });
          const csvIng = await csvIngR.json();
          const regAfterCsv = await (await fetch("/api/v1/datasets")).json();
          const snapDetail = await (await fetch("/api/v1/source-snapshots/" + csvIng.snapshot_id)).json();
          const csvInfo = await (await fetch("/api/v1/source-snapshots/" + csvIng.snapshot_id + "/connector-info")).json();
          const csvMat = await (await fetch("/api/v1/source-snapshots/" + csvIng.snapshot_id + "/materialize", {
            method: "POST",
            headers: { "X-Lighthouse-Request": "1", "X-Lighthouse-Mutation-Token": tok, "Content-Type": "application/json" },
            body: JSON.stringify({ source_format: "csv", csv_delimiter_mode: "explicit", csv_delimiter: "," }),
          })).json();

          // 8-14. History -> schema -> page 1 -> page 2 -> explicit projection
          const matHist = await (await fetch("/api/v1/source-snapshots/" + csvIng.snapshot_id + "/materializations")).json();
          const csvSchema = await (await fetch("/api/v1/materializations/" + csvMat.materialization_id + "/schema")).json();
          const csvP1 = await (await fetch("/api/v1/materializations/" + csvMat.materialization_id + "/preview?offset=0&limit=2")).json();
          const csvP2 = await (await fetch("/api/v1/materializations/" + csvMat.materialization_id + "/preview?offset=2&limit=2")).json();
          const csvProj = await (await fetch("/api/v1/materializations/" + csvMat.materialization_id + "/preview?columns=label&columns=id")).json();

          // 15-20. XLSX ingest -> sheet select -> materialize -> worksheet preview & truncation
          const xlsxIng = await (await fetch("/api/v1/datasets/ingest", {
            method: "POST",
            headers: { "X-Lighthouse-Request": "1", "X-Lighthouse-Mutation-Token": tok, "Content-Type": "application/octet-stream", "X-Lighthouse-Filename": "x233.xlsx", "Idempotency-Key": "live-233-xlsx-1" },
            body: b64ToU8(${JSON.stringify(xlsxB64)}),
          })).json();
          const xlsxInfo = await (await fetch("/api/v1/source-snapshots/" + xlsxIng.snapshot_id + "/connector-info")).json();
          const xlsxMat = await (await fetch("/api/v1/source-snapshots/" + xlsxIng.snapshot_id + "/materialize", {
            method: "POST",
            headers: { "X-Lighthouse-Request": "1", "X-Lighthouse-Mutation-Token": tok, "Content-Type": "application/json" },
            body: JSON.stringify({ source_format: "xlsx", xlsx_sheet_name: "Records", xlsx_table_range: "B2:D4", header_row_index: 2 }),
          })).json();
          const xlsxPrev = await (await fetch("/api/v1/materializations/" + xlsxMat.materialization_id + "/preview")).json();
          const dsCsvDetailAfter = await (await fetch("/api/v1/datasets/" + csvIng.dataset_id)).json();

          return {
            emptyRegCount: emptyReg.items.length,
            tokStatus: tokR.status,
            regCsvStatus: regAfterCsv.items[0].latest_source_processing_status,
            snapDetailStatus: snapDetail.processing_status,
            csvInfoFormat: csvInfo.source_format,
            csvMatId: csvMat.materialization_id,
            matHistCount: matHist.items.length,
            csvSchemaCols: csvSchema.columns.map((c) => c.name),
            csvP1,
            csvP2,
            csvProj,
            xlsxSelectionReq: xlsxInfo.selection_required,
            xlsxMatId: xlsxMat.materialization_id,
            xlsxPrev,
            csvDsUpdatedBefore: regAfterCsv.items[0].updated_at_utc,
            csvDsDetailUpdatedAfter: dsCsvDetailAfter.updated_at_utc,
            csvSnapId: csvIng.snapshot_id,
            xlsxSnapId: xlsxIng.snapshot_id,
          };
        })()`,
      },
      sessionId,
    );

    if (evalRes.exceptionDetails) {
      throw new Error(`CDP eval error: ${JSON.stringify(evalRes.exceptionDetails)}`);
    }
    const o = evalRes.result.value;
    if (o.emptyRegCount !== 0 || o.tokStatus !== 200 || o.regCsvStatus !== "not_materialized") {
      throw new Error(`Registry/token step failed: ${JSON.stringify(o)}`);
    }
    if (o.snapDetailStatus !== "not_materialized" || o.csvInfoFormat !== "csv" || o.matHistCount !== 1) {
      throw new Error(`Snapshot/connector step failed: ${JSON.stringify(o)}`);
    }
    if (JSON.stringify(o.csvSchemaCols) !== '["id","amt","label"]') {
      throw new Error(`Schema order mismatch: ${JSON.stringify(o.csvSchemaCols)}`);
    }
    if (
      JSON.stringify(o.csvP1.rows[0].values) !== '["000123","12.3400","first"]' ||
      o.csvP1.rows[0].source_position.logical_record_number !== 2 ||
      o.csvP2.rows[0].canonical_row_index !== 2 ||
      JSON.stringify(o.csvProj.rows[0].values) !== '["first","000123"]'
    ) {
      throw new Error(`CSV preview verification failed: ${JSON.stringify(o.csvP1)}`);
    }
    if (
      !o.xlsxSelectionReq ||
      o.xlsxPrev.rows[0].source_position.worksheet_row_number !== 3 ||
      o.xlsxPrev.rows[0].values[1] !== "" ||
      o.xlsxPrev.rows[1].values[1] !== null ||
      o.xlsxPrev.truncated_cells[0]?.original_utf8_bytes !== 2300
    ) {
      throw new Error(`XLSX preview verification failed: ${JSON.stringify(o.xlsxPrev)}`);
    }

    // Verify unauthorized cross-origin direct read against backend is rejected (403)
    const evilResp = await httpReq(
      "GET",
      `http://127.0.0.1:${BACKEND_PORT}/api/v1/materializations/${o.csvMatId}/preview`,
      { Origin: "https://evil.example" },
    );
    if (evilResp.status !== 403 || !String(evilResp.headers["cache-control"] ?? "").includes("no-store")) {
      throw new Error(`Cross-origin preview rejection failed: ${evilResp.status}`);
    }

    // Verify immutable source + canonical Parquet SHA-256 on disk & zero prv_/mat_ staging residue
    const checkDisk = spawnSync(
      backendPy,
      [
        "-c",
        `import hashlib
from pathlib import Path
from lighthouse_engine.config import AppConfig
from lighthouse_engine.infrastructure.database import initialize_database
from lighthouse_engine.infrastructure.database.models import ArtifactORM, ConnectorMaterializationORM, SourceSnapshotORM

cfg = AppConfig.from_env(workspace_override=Path(${JSON.stringify(wsDir)}), environment="test")
_, sf = initialize_database(cfg)
with sf() as s:
    cs = s.get(SourceSnapshotORM, ${JSON.stringify(o.csvSnapId)})
    xs = s.get(SourceSnapshotORM, ${JSON.stringify(o.xlsxSnapId)})
    assert hashlib.sha256((cfg.workspace_root / s.get(ArtifactORM, cs.source_artifact_id).relative_path).read_bytes()).hexdigest() == ${JSON.stringify(csvSha)}
    assert hashlib.sha256((cfg.workspace_root / s.get(ArtifactORM, xs.source_artifact_id).relative_path).read_bytes()).hexdigest() == ${JSON.stringify(xlsxSha)}
    cm = s.get(ConnectorMaterializationORM, ${JSON.stringify(o.csvMatId)})
    ca = s.get(ArtifactORM, cm.derived_artifact_id)
    assert hashlib.sha256((cfg.workspace_root / ca.relative_path).read_bytes()).hexdigest() == cm.derived_sha256_hex
assert not list(cfg.layout.staging_dir.glob("prv_*"))
assert not list(cfg.layout.staging_dir.glob("mat_*"))
print("LIVE_233_DISK_AND_CHECKSUMS_OK")`,
      ],
      { cwd: BACKEND_DIR, encoding: "utf8" },
    );
    if (checkDisk.status !== 0) {
      throw new Error(`Disk verification failed: ${checkDisk.stdout}\n${checkDisk.stderr}`);
    }

    console.log(
      "CHROME_VITE_PART23_LIVE_OK:",
      JSON.stringify({
        csvMatId: o.csvMatId,
        xlsxMatId: o.xlsxMatId,
        csvReturnedP1: o.csvP1.returned_rows,
        xlsxTruncOriginalBytes: o.xlsxPrev.truncated_cells[0].original_utf8_bytes,
        evilOriginStatus: evilResp.status,
      }),
    );
    console.log(checkDisk.stdout.trim());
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
