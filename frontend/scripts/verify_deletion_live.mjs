/**
 * Portable live Part 2.4.3 deletion verification through FastAPI, Vite proxy, and Chrome CDP.
 */

import { spawn, spawnSync } from "node:child_process";
import crypto from "node:crypto";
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

function browserExe() {
  if (process.env.LIGHTHOUSE_BROWSER_EXE && fs.existsSync(process.env.LIGHTHOUSE_BROWSER_EXE)) {
    return process.env.LIGHTHOUSE_BROWSER_EXE;
  }
  const candidates = process.platform === "win32"
    ? [
        "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe",
        "C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe",
      ]
    : ["/usr/bin/google-chrome", "/usr/bin/chromium", "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"];
  for (const candidate of candidates) {
    if (fs.existsSync(candidate)) return candidate;
  }
  throw new Error("No Chromium/Chrome executable found.");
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
        res.on("end", () => resolve({
          status: res.statusCode ?? 0,
          headers: res.headers,
          body: Buffer.concat(chunks).toString("utf8"),
        }));
      },
    );
    req.setTimeout(5000, () => req.destroy(new Error("timeout")));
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

class CdpClient {
  constructor(url) {
    this.ws = new WebSocket(url);
    this.id = 1;
    this.pending = new Map();
    this.ready = new Promise((resolve, reject) => {
      this.ws.addEventListener("open", resolve);
      this.ws.addEventListener("error", (error) => reject(new Error(String(error))));
    });
    this.ws.addEventListener("message", (event) => {
      const message = JSON.parse(String(event.data));
      if (message.id !== undefined) {
        const entry = this.pending.get(message.id);
        if (!entry) return;
        this.pending.delete(message.id);
        if (message.error) entry.reject(new Error(message.error.message));
        else entry.resolve(message.result);
      }
    });
  }

  send(method, params = {}, sessionId = undefined) {
    const id = this.id++;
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
  const py = pythonExe();
  const chrome = browserExe();
  await checkPort(backendPort, "backend");
  await checkPort(frontendPort, "Vite");

  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "lighthouse_deletion_live_"));
  const workspace = path.join(tmpRoot, "workspace");
  const profile = path.join(tmpRoot, "chrome_profile");
  fs.mkdirSync(workspace, { recursive: true });
  fs.mkdirSync(profile, { recursive: true });

  const bLog = fs.openSync(path.join(tmpRoot, "backend.log"), "w");
  const vLog = fs.openSync(path.join(tmpRoot, "vite.log"), "w");
  const backend = spawn(py, [
    "-m", "uvicorn", "lighthouse_engine.api.app:create_app",
    "--factory", "--host", "127.0.0.1", "--port", String(backendPort), "--no-access-log",
  ], {
    cwd: backendDir,
    env: { ...process.env, LIGHTHOUSE_WORKSPACE: workspace },
    stdio: ["ignore", bLog, bLog],
  });
  const vite = spawn(process.execPath, [
    viteJs, "--host", "127.0.0.1", "--port", String(frontendPort), "--strictPort",
  ], { cwd: frontendDir, stdio: ["ignore", vLog, vLog] });

  let chromeProc = null;
  let cdp = null;
  try {
    await waitForHttp(`http://127.0.0.1:${backendPort}/api/v1/health`);
    await waitForHttp(`http://127.0.0.1:${frontendPort}/`);

    const fixture = path.join(tmpRoot, "b.xlsx");
    const result = spawnSync(py, ["-c", `import zipfile,sys
with zipfile.ZipFile(sys.argv[1],'w',zipfile.ZIP_DEFLATED) as z:
 z.writestr('[Content_Types].xml','''<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/></Types>''')
 z.writestr('_rels/.rels','''<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>''')
 z.writestr('xl/workbook.xml','''<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Ledger" sheetId="1" r:id="rId1"/></sheets></workbook>''')
 z.writestr('xl/_rels/workbook.xml.rels','''<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/></Relationships>''')
 z.writestr('xl/worksheets/sheet1.xml','''<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>code</t></is></c></row><row r="2"><c r="A2" t="inlineStr"><is><t>B-001</t></is></c></row></sheetData></worksheet>''')`, fixture], { encoding: "utf8" });
    if (result.status !== 0) throw new Error(result.stderr);
    const xlsxBytes = fs.readFileSync(fixture);
    const xlsxB64 = xlsxBytes.toString("base64");
    const csvA1 = Buffer.from("id,name\n1,Alice\n", "utf8");
    const csvA2 = Buffer.from("id,name\n1,Alice\n2,Bob\n", "utf8");
    const csvA3 = Buffer.from("id,name\n1,Alice\n2,Bob\n3,Cara\n", "utf8");

    const tokenResponse = await httpReq(
      "GET",
      `http://127.0.0.1:${backendPort}/api/v1/security/mutation-token`,
      { "X-Lighthouse-Request": "1", "X-Lighthouse-Client": "cli" },
    );
    if (tokenResponse.status !== 200) throw new Error("Could not obtain live mutation token");
    const mutationToken = JSON.parse(tokenResponse.body).token;
    const mutationHeaders = {
      "X-Lighthouse-Request": "1",
      "X-Lighthouse-Client": "cli",
      "X-Lighthouse-Mutation-Token": mutationToken,
    };
    const ingestA1 = await httpReq(
      "POST",
      `http://127.0.0.1:${backendPort}/api/v1/datasets/ingest`,
      { ...mutationHeaders, "Content-Type": "application/octet-stream", "X-Lighthouse-Filename": "a1.csv", "Idempotency-Key": "livdel-direct-a1" },
      csvA1,
    );
    if (ingestA1.status !== 201) throw new Error(`A1 ingestion failed: ${ingestA1.body}`);
    const a1 = JSON.parse(ingestA1.body);
    const ingestA2 = await httpReq(
      "POST",
      `http://127.0.0.1:${backendPort}/api/v1/datasets/ingest`,
      { ...mutationHeaders, "Content-Type": "application/octet-stream", "X-Lighthouse-Filename": "a2.csv", "Idempotency-Key": "livdel-direct-a2", "X-Lighthouse-Dataset-Id": a1.dataset_id },
      csvA2,
    );
    if (ingestA2.status !== 201) throw new Error(`A2 ingestion failed: ${ingestA2.body}`);
    const a2 = JSON.parse(ingestA2.body);
    const ingestB = await httpReq(
      "POST",
      `http://127.0.0.1:${backendPort}/api/v1/datasets/ingest`,
      { ...mutationHeaders, "Content-Type": "application/octet-stream", "X-Lighthouse-Filename": "b.xlsx", "Idempotency-Key": "livdel-direct-b" },
      xlsxBytes,
    );
    if (ingestB.status !== 201) throw new Error(`B ingestion failed: ${ingestB.body}`);
    const b = JSON.parse(ingestB.body);

    const matA = await httpReq(
      "POST",
      `http://127.0.0.1:${backendPort}/api/v1/source-snapshots/${a1.snapshot_id}/materialize`,
      { ...mutationHeaders, "Content-Type": "application/json" },
      JSON.stringify({ source_format: "csv" }),
    );
    if (matA.status !== 201) throw new Error(`A materialization failed: ${matA.body}`);
    const matB = await httpReq(
      "POST",
      `http://127.0.0.1:${backendPort}/api/v1/source-snapshots/${b.snapshot_id}/materialize`,
      { ...mutationHeaders, "Content-Type": "application/json" },
      JSON.stringify({ source_format: "xlsx", xlsx_sheet_name: "Ledger" }),
    );
    if (matB.status !== 201) throw new Error(`B materialization failed: ${matB.body}`);
    const matBJson = JSON.parse(matB.body);

    const seed = spawnSync(py, [
      "-c",
      `import datetime as dt
from pathlib import Path
from lighthouse_engine.config import AppConfig
from lighthouse_engine.domain.identifiers import ArtifactId, DatasetId, MaterializationId, SnapshotId
from lighthouse_engine.infrastructure.database import initialize_database, record_failed_materialization_tx
cfg=AppConfig.from_env(workspace_override=Path(${JSON.stringify(workspace)}),environment='test')
_,sf=initialize_database(cfg)
dataset_id=DatasetId(${JSON.stringify(a1.dataset_id)})
snapshot_id=SnapshotId(${JSON.stringify(a2.snapshot_id)})
artifact_id=ArtifactId(${JSON.stringify(a2.artifact_id)})
now=dt.datetime.now(dt.UTC)
record_failed_materialization_tx(sf,materialization_id=MaterializationId('mat_live_failed_deletion'),dataset_id=dataset_id,source_snapshot_id=snapshot_id,source_artifact_id=artifact_id,source_sha256_hex=${JSON.stringify(a2.sha256_hex)},connector_version='connector_v1',canonical_version='canonical_v1',source_format='csv',config_fingerprint='f'*64,config_json='{}',diagnostics_json='[]',error_code='LIVE_SYNTHETIC_VALIDATION_FAILURE',created_at_utc=now,completed_at_utc=now)
sentinel=cfg.layout.snapshots_dir/dataset_id.value/'unregistered_live_deletion_sentinel.txt'
sentinel.write_text('do-not-delete',encoding='utf-8')
import hashlib,json
b_dataset_id=${JSON.stringify(b.dataset_id)}
b_hashes={}
for p in cfg.layout.root.rglob('*'):
    if p.is_file() and b_dataset_id in p.as_posix():
        b_hashes[p.relative_to(cfg.layout.root).as_posix()]=hashlib.sha256(p.read_bytes()).hexdigest()
print(json.dumps({'b_hashes':b_hashes}))`,
    ], { cwd: backendDir, encoding: "utf8" });
    if (seed.status !== 0) throw new Error(seed.stderr);
    const bHashesBefore = JSON.parse(seed.stdout).b_hashes;

    chromeProc = spawn(chrome, [
      "--headless=new", "--disable-gpu", "--remote-debugging-port=0",
      "--proxy-bypass-list=<-loopback>", `--user-data-dir=${profile}`,
      "--no-first-run", "--no-default-browser-check", "about:blank",
    ], { stdio: ["ignore", "pipe", "pipe"] });

    const wsUrl = await new Promise((resolve, reject) => {
      let stderr = "";
      chromeProc.stderr.on("data", (chunk) => {
        stderr += chunk.toString();
        const match = /DevTools listening on (ws:\/\/[^\s]+)/.exec(stderr);
        if (match) resolve(match[1]);
      });
      chromeProc.once("exit", (code) => reject(new Error(`Chrome exited: ${code}`)));
    });
    cdp = new CdpClient(wsUrl);
    await cdp.ready;
    const { targetId } = await cdp.send("Target.createTarget", { url: `http://127.0.0.1:${frontendPort}/` });
    const { sessionId } = await cdp.send("Target.attachToTarget", { targetId, flatten: true });
    await cdp.send("Page.enable", {}, sessionId);
    await cdp.send("Runtime.enable", {}, sessionId);
    const navDeadline = Date.now() + 10000;
    while (Date.now() < navDeadline) {
      const probe = await cdp.send("Runtime.evaluate", {
        returnByValue: true,
        expression: "({origin:window.location.origin,state:document.readyState})",
      }, sessionId);
      if (probe?.result?.value?.origin === `http://127.0.0.1:${frontendPort}` &&
          probe?.result?.value?.state === "complete") {
        break;
      }
      await sleep(150);
    }

    const evalResult = await cdp.send("Runtime.evaluate", {
      awaitPromise: true,
      returnByValue: true,
      expression: `(async () => {
        const b64 = (value) => Uint8Array.from(atob(value), (ch) => ch.charCodeAt(0));
        const proxyUrl = (route) => window.location.origin + route;
        const tok = await fetch(proxyUrl("/api/v1/security/mutation-token"), { headers: { "X-Lighthouse-Request": "1" } });
        const tokJson = await tok.json();
        const mut = { "X-Lighthouse-Request": "1", "X-Lighthouse-Mutation-Token": tokJson.token };
        const a1 = { dataset_id:${JSON.stringify(a1.dataset_id)}, snapshot_id:${JSON.stringify(a1.snapshot_id)} };
        const b = { dataset_id:${JSON.stringify(b.dataset_id)} };
        const matA = await fetch(proxyUrl("/api/v1/source-snapshots/" + ${JSON.stringify(a1.snapshot_id)} + "/materialize"), { method:"POST", headers:{...mut,"Content-Type":"application/json"}, body:JSON.stringify({source_format:"csv"}) });
        const matB = await fetch(proxyUrl("/api/v1/source-snapshots/" + ${JSON.stringify(b.snapshot_id)} + "/materialize"), { method:"POST", headers:{...mut,"Content-Type":"application/json"}, body:JSON.stringify({source_format:"xlsx",xlsx_sheet_name:"Ledger"}) });
        const matBJson = await matB.json();
        const plan1 = await fetch(proxyUrl("/api/v1/datasets/" + a1.dataset_id + "/deletion-plan"));
        const plan1Json = await plan1.json();
        const auth1 = await fetch(proxyUrl("/api/v1/datasets/" + a1.dataset_id + "/deletion-authorization"), { method:"POST", headers:{...mut,"Content-Type":"application/json"}, body:JSON.stringify({expected_plan_fingerprint:plan1Json.plan_fingerprint,explicit_confirmation:true}) });
        const auth1Json = await auth1.json();
        const ingestA3 = await fetch(proxyUrl("/api/v1/datasets/ingest"), { method:"POST", headers:{...mut,"Content-Type":"application/octet-stream","X-Lighthouse-Filename":"a3.csv","Idempotency-Key":"livdel-a3","X-Lighthouse-Dataset-Id":a1.dataset_id}, body:b64(${JSON.stringify(Buffer.from("id,name\n1,Alice\n2,Bob\n3,Cara\n","utf8").toString("base64"))}) });
        const staleAuth = await fetch(proxyUrl("/api/v1/datasets/" + a1.dataset_id + "/deletion-authorization"), { method:"POST", headers:{...mut,"Content-Type":"application/json"}, body:JSON.stringify({expected_plan_fingerprint:plan1Json.plan_fingerprint,explicit_confirmation:true}) });
        const plan2 = await fetch(proxyUrl("/api/v1/datasets/" + a1.dataset_id + "/deletion-plan"));
        const plan2Json = await plan2.json();
        const auth2 = await fetch(proxyUrl("/api/v1/datasets/" + a1.dataset_id + "/deletion-authorization"), { method:"POST", headers:{...mut,"Content-Type":"application/json"}, body:JSON.stringify({expected_plan_fingerprint:plan2Json.plan_fingerprint,explicit_confirmation:true}) });
        const auth2Json = await auth2.json();
        const unauth = await fetch(proxyUrl("/api/v1/datasets/" + a1.dataset_id + "/deletion-execution"), { method:"POST", headers:{ "Content-Type":"application/json","X-Lighthouse-Request":"1" }, body:JSON.stringify({expected_plan_fingerprint:plan2Json.plan_fingerprint,confirmation_token:auth2Json.confirmation_token,explicit_confirmation:true}) });
        const execBody = { expected_plan_fingerprint:plan2Json.plan_fingerprint, confirmation_token:auth2Json.confirmation_token, explicit_confirmation:true };
        const exec = await fetch(proxyUrl("/api/v1/datasets/" + a1.dataset_id + "/deletion-execution"), { method:"POST", headers:{...mut,"Content-Type":"application/json"}, body:JSON.stringify(execBody) });
        const execJson = await exec.json();
        const replay = await fetch(proxyUrl("/api/v1/datasets/" + a1.dataset_id + "/deletion-execution"), { method:"POST", headers:{...mut,"Content-Type":"application/json"}, body:JSON.stringify(execBody) });
        const replayJson = await replay.json();
        const status = await fetch(proxyUrl("/api/v1/deletion-operations/" + execJson.operation_id));
        const statusJson = await status.json();
        const deletedDetail = await fetch(proxyUrl("/api/v1/datasets/" + a1.dataset_id));
        const bDetail = await fetch(proxyUrl("/api/v1/datasets/" + b.dataset_id));
        const bPreview = await fetch(proxyUrl("/api/v1/materializations/" + matBJson.materialization_id + "/preview"));
        return {aId:a1.dataset_id,bId:b.dataset_id,matAStatus:matA.status,matBStatus:matB.status,plan1Status:plan1.status,auth1Status:auth1.status,staleAuthStatus:staleAuth.status,plan2Status:plan2.status,auth2Status:auth2.status,unauthStatus:unauth.status,execStatus:exec.status,execJson,replayStatus:replay.status,replayJson,statusStatus:status.status,statusJson,deletedDetailStatus:deletedDetail.status,bDetailStatus:bDetail.status,bPreviewStatus:bPreview.status,execCacheControl:exec.headers.get("cache-control"),statusCacheControl:status.headers.get("cache-control")};
      })()`,
    }, sessionId);
    if (evalResult.exceptionDetails) throw new Error(JSON.stringify(evalResult.exceptionDetails));
    const out = evalResult.result.value;
    if (!out) throw new Error("Deletion browser evaluation returned no result");
    const checks = [
      [out.matAStatus === 200, "A materialization reuse"],
      [out.matBStatus === 200, "B materialization reuse"],
      [out.plan1Status === 200 && out.auth1Status === 200, "planning/authorization"],
      [out.staleAuthStatus === 409, "stale-plan rejection"],
      [out.plan2Status === 200 && out.auth2Status === 200, "fresh authorization"],
      [out.unauthStatus === 403, "mutation-token enforcement"],
      [out.execStatus === 200 && out.execJson.status === "completed", "authorized execution"],
      [out.replayStatus === 200 && out.replayJson.replayed === true, "safe replay"],
      [out.statusStatus === 200 && out.statusJson.status === "completed", "status receipt"],
      [out.deletedDetailStatus === 404, "target metadata removal"],
      [out.bDetailStatus === 200 && out.bPreviewStatus === 200, "unrelated dataset preservation"],
      [String(out.execCacheControl).includes("no-store"), "execution no-store"],
      [String(out.statusCacheControl).includes("no-store"), "status no-store"],
    ];
    for (const [passed, name] of checks) {
      if (!passed) throw new Error(`Deletion live check failed: ${name}: ${JSON.stringify(out)}`);
    }

    const verify = spawnSync(py, ["-c", `import json
import hashlib
from pathlib import Path
from lighthouse_engine.config import AppConfig
cfg=AppConfig.from_env(workspace_override=Path(${JSON.stringify(workspace)}),environment='test')
ws=cfg.layout.root
sentinel=cfg.layout.snapshots_dir/${JSON.stringify(a1.dataset_id)}/'unregistered_live_deletion_sentinel.txt'
b_dataset_id=${JSON.stringify(b.dataset_id)}
b_hashes={}
for p in cfg.layout.root.rglob('*'):
    if p.is_file() and b_dataset_id in p.as_posix():
        b_hashes[p.relative_to(cfg.layout.root).as_posix()]=hashlib.sha256(p.read_bytes()).hexdigest()
print(json.dumps({"staging_del_dirs":[p.name for p in cfg.layout.staging_dir.iterdir() if p.is_dir() and p.name.startswith('del_')],"sentinel_preserved":sentinel.read_text(encoding='utf-8')=="do-not-delete","b_hashes":b_hashes}))`], { cwd: backendDir, encoding: "utf8" });
    if (verify.status !== 0) throw new Error(verify.stderr);
    const disk = JSON.parse(verify.stdout);
    if (disk.staging_del_dirs.length !== 0) throw new Error(`Deletion staging remains: ${JSON.stringify(disk)}`);
    if (!disk.sentinel_preserved) throw new Error("Unregistered sentinel was not preserved");
    const normalizeHashes = (value) => JSON.stringify(
      Object.fromEntries(Object.entries(value).sort(([left], [right]) => left.localeCompare(right))),
    );
    if (normalizeHashes(disk.b_hashes) !== normalizeHashes(bHashesBefore)) {
      throw new Error(`Unrelated B checksums changed: ${JSON.stringify({before:bHashesBefore,after:disk.b_hashes})}`);
    }
    console.log("CHROME_VITE_DELETION_LIVE_OK", JSON.stringify(out));
  } finally {
    if (cdp) cdp.close();
    await stopProc(chromeProc);
    await stopProc(vite);
    await stopProc(backend);
  }
}

main().catch((error) => {
  console.error(String(error));
  process.exit(1);
});
