/**
 * Portable live Part 3.1.3 profiling verification through FastAPI, Vite proxy, and Chrome CDP.
 */

import { spawn, spawnSync } from "node:child_process";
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
        res.on("end", () =>
          resolve({
            status: res.statusCode ?? 0,
            headers: res.headers,
            body: Buffer.concat(chunks).toString("utf8"),
          }),
        );
      },
    );
    req.setTimeout(15000, () => req.destroy(new Error("timeout")));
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

  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "lighthouse_profiling_live_"));
  const workspace = path.join(tmpRoot, "workspace");
  const profileDir = path.join(tmpRoot, "chrome_profile");
  fs.mkdirSync(workspace, { recursive: true });
  fs.mkdirSync(profileDir, { recursive: true });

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

  let chromeProc = null;
  let cdp = null;
  try {
    await waitForHttp(`http://127.0.0.1:${backendPort}/api/v1/health`);
    await waitForHttp(`http://127.0.0.1:${frontendPort}/`);

    // Build synthetic XLSX B & sentinel setup
    const xlsxPath = path.join(tmpRoot, "b.xlsx");
    const setupXlsx = spawnSync(
      py,
      [
        "-c",
        `import zipfile, sys
with zipfile.ZipFile(sys.argv[1], 'w', zipfile.ZIP_DEFLATED) as z:
    z.writestr('[Content_Types].xml', '''<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/></Types>''')
    z.writestr('_rels/.rels', '''<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>''')
    z.writestr('xl/workbook.xml', '''<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Ledger" sheetId="1" r:id="rId1"/></sheets></workbook>''')
    z.writestr('xl/_rels/workbook.xml.rels', '''<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/></Relationships>''')
    z.writestr('xl/worksheets/sheet1.xml', '''<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>code</t></is></c><c r="B1" t="inlineStr"><is><t>amount</t></is></c></row><row r="2"><c r="A2" t="inlineStr"><is><t>B-SECRET-001</t></is></c><c r="B2"><v>42.5</v></c></row></sheetData></worksheet>''')`,
        xlsxPath,
      ],
      { encoding: "utf8" },
    );
    if (setupXlsx.status !== 0) throw new Error(setupXlsx.stderr);
    const xlsxB64 = fs.readFileSync(xlsxPath).toString("base64");
    const csvAB64 = Buffer.from(
      "id,amount,secret_col\n001,10.00,ALPHA_CELL_SECRET\n002,20.50,BETA_CELL_SECRET\n001,10.00,ALPHA_CELL_SECRET\n",
      "utf8",
    ).toString("base64");

    // Seed workspace sentinel directory that deletion must leave untouched
    const sentinelDir = path.join(workspace, "snapshots", "sentinel_keep");
    fs.mkdirSync(sentinelDir, { recursive: true });
    const sentinelFile = path.join(sentinelDir, "unregistered_sentinel.txt");
    fs.writeFileSync(sentinelFile, "keep-sentinel-intact", "utf8");

    chromeProc = spawn(
      chrome,
      [
        "--headless=new",
        "--disable-gpu",
        "--remote-debugging-port=0",
        "--proxy-bypass-list=<-loopback>",
        `--user-data-dir=${profileDir}`,
        "--no-first-run",
        "--no-default-browser-check",
        "about:blank",
      ],
      { stdio: ["ignore", "pipe", "pipe"] },
    );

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
    const { targetId } = await cdp.send("Target.createTarget", {
      url: `http://127.0.0.1:${frontendPort}/`,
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
          expression: "({origin:window.location.origin,state:document.readyState})",
        },
        sessionId,
      );
      if (
        probe?.result?.value?.origin === `http://127.0.0.1:${frontendPort}` &&
        probe?.result?.value?.state === "complete"
      ) {
        break;
      }
      await sleep(150);
    }

    // Phase 1 inside real Chrome: ingest CSV A + XLSX B, materialize both, run profiles & history
    const phase1Eval = await cdp.send(
      "Runtime.evaluate",
      {
        awaitPromise: true,
        returnByValue: true,
        expression: `(async () => {
          const b64 = (value) => Uint8Array.from(atob(value), (ch) => ch.charCodeAt(0));
          const proxyUrl = (route) => window.location.origin + route;
          const tok = await fetch(proxyUrl("/api/v1/security/mutation-token"), {
            headers: { "X-Lighthouse-Request": "1" },
          });
          const tokJson = await tok.json();
          const mut = {
            "X-Lighthouse-Request": "1",
            "X-Lighthouse-Mutation-Token": tokJson.token,
          };

          const ingA = await fetch(proxyUrl("/api/v1/datasets/ingest"), {
            method: "POST",
            headers: {
              ...mut,
              "Content-Type": "application/octet-stream",
              "X-Lighthouse-Filename": "a_prof.csv",
              "Idempotency-Key": "chrome-prof-ing-a",
            },
            body: b64(${JSON.stringify(csvAB64)}),
          });
          const aJson = await ingA.json();

          const ingB = await fetch(proxyUrl("/api/v1/datasets/ingest"), {
            method: "POST",
            headers: {
              ...mut,
              "Content-Type": "application/octet-stream",
              "X-Lighthouse-Filename": "b_prof.xlsx",
              "Idempotency-Key": "chrome-prof-ing-b",
            },
            body: b64(${JSON.stringify(xlsxB64)}),
          });
          const bJson = await ingB.json();

          const matA = await fetch(proxyUrl("/api/v1/source-snapshots/" + aJson.snapshot_id + "/materialize"), {
            method: "POST",
            headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({ source_format: "csv" }),
          });
          const matAJson = await matA.json();

          const matB = await fetch(proxyUrl("/api/v1/source-snapshots/" + bJson.snapshot_id + "/materialize"), {
            method: "POST",
            headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({ source_format: "xlsx", xlsx_sheet_name: "Ledger" }),
          });
          const matBJson = await matB.json();

          const pA1 = await fetch(proxyUrl("/api/v1/materializations/" + matAJson.materialization_id + "/profiles"), {
            method: "POST",
            headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({}),
          });
          const pA1Json = await pA1.json();

          const pA1Reuse = await fetch(proxyUrl("/api/v1/materializations/" + matAJson.materialization_id + "/profiles"), {
            method: "POST",
            headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({}),
          });
          const pA1ReuseJson = await pA1Reuse.json();

          const pA2 = await fetch(proxyUrl("/api/v1/materializations/" + matAJson.materialization_id + "/profiles"), {
            method: "POST",
            headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({ max_scientific_exponent_analysis: 50 }),
          });
          const pA2Json = await pA2.json();

          const pA3 = await fetch(proxyUrl("/api/v1/materializations/" + matAJson.materialization_id + "/profiles"), {
            method: "POST",
            headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({ potential_missing_markers: ["UNKNOWN"] }),
          });
          const pA3Json = await pA3.json();

          const hist1 = await fetch(proxyUrl("/api/v1/materializations/" + matAJson.materialization_id + "/profiles?limit=2"));
          const hist1Json = await hist1.json();
          const hist2 = await fetch(proxyUrl("/api/v1/materializations/" + matAJson.materialization_id + "/profiles?limit=2&cursor=" + hist1Json.next_cursor));
          const hist2Json = await hist2.json();

          const detA = await fetch(proxyUrl("/api/v1/profiles/" + pA1Json.profile_id));
          const detAJson = await detA.json();

          const pB = await fetch(proxyUrl("/api/v1/materializations/" + matBJson.materialization_id + "/profiles"), {
            method: "POST",
            headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({}),
          });
          const pBJson = await pB.json();
          const detB = await fetch(proxyUrl("/api/v1/profiles/" + pBJson.profile_id));
          const detBJson = await detB.json();

          return {
            dsA: aJson.dataset_id,
            dsB: bJson.dataset_id,
            matA: matAJson.materialization_id,
            matB: matBJson.materialization_id,
            ingAStatus: ingA.status,
            ingBStatus: ingB.status,
            matAStatus: matA.status,
            matBStatus: matB.status,
            pA1Status: pA1.status,
            pA1Id: pA1Json.profile_id,
            pA1ReuseStatus: pA1Reuse.status,
            pA1Reused: pA1ReuseJson.reused,
            pA1ReuseId: pA1ReuseJson.profile_id,
            pA2Status: pA2.status,
            pA2Id: pA2Json.profile_id,
            pA3Status: pA3.status,
            pA3Id: pA3Json.profile_id,
            hist1Count: hist1Json.items.length,
            hist2Count: hist2Json.items.length,
            hist2Next: hist2Json.next_cursor,
            detAStatus: detA.status,
            detACacheControl: detA.headers.get("cache-control"),
            detASchema: detAJson.profile.profile_schema_version,
            detAHasSecret: JSON.stringify(detAJson).includes("ALPHA_CELL_SECRET"),
            pBStatus: pB.status,
            pBId: pBJson.profile_id,
            detBStatus: detB.status,
            detBHasSecret: JSON.stringify(detBJson).includes("B-SECRET-001"),
          };
        })()`,
      },
      sessionId,
    );
    if (phase1Eval.exceptionDetails) {
      throw new Error(JSON.stringify(phase1Eval.exceptionDetails));
    }
    const r1 = phase1Eval.result.value;

    // Capture Dataset B SHA-256 baseline before deleting A
    const hashCmd = spawnSync(
      py,
      [
        "-c",
        `import hashlib, json
from pathlib import Path
ws = Path(${JSON.stringify(workspace)})
ds_b = ${JSON.stringify(r1.dsB)}
hashes = {}
for p in sorted(ws.rglob('*')):
    if p.is_file() and ds_b in p.as_posix():
        hashes[p.relative_to(ws).as_posix()] = hashlib.sha256(p.read_bytes()).hexdigest()
print(json.dumps(hashes))`,
      ],
      { cwd: backendDir, encoding: "utf8" },
    );
    if (hashCmd.status !== 0) throw new Error(hashCmd.stderr);
    const bHashesBefore = JSON.parse(hashCmd.stdout);

    // Phase 2 inside real Chrome: deletion plan -> auth -> add profile stale check -> fresh auth -> delete A
    const phase2Eval = await cdp.send(
      "Runtime.evaluate",
      {
        awaitPromise: true,
        returnByValue: true,
        expression: `(async () => {
          const proxyUrl = (route) => window.location.origin + route;
          const tok = await fetch(proxyUrl("/api/v1/security/mutation-token"), {
            headers: { "X-Lighthouse-Request": "1" },
          });
          const tokJson = await tok.json();
          const mut = {
            "X-Lighthouse-Request": "1",
            "X-Lighthouse-Mutation-Token": tokJson.token,
          };

          const plan1 = await fetch(proxyUrl("/api/v1/datasets/" + ${JSON.stringify(r1.dsA)} + "/deletion-plan"));
          const plan1Json = await plan1.json();
          const auth1 = await fetch(proxyUrl("/api/v1/datasets/" + ${JSON.stringify(r1.dsA)} + "/deletion-authorization"), {
            method: "POST",
            headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({ expected_plan_fingerprint: plan1Json.plan_fingerprint, explicit_confirmation: true }),
          });
          const auth1Json = await auth1.json();

          // Add 4th profile config to make plan1 stale
          const pA4 = await fetch(proxyUrl("/api/v1/materializations/" + ${JSON.stringify(r1.matA)} + "/profiles"), {
            method: "POST",
            headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({ potential_missing_markers: ["MISSING"] }),
          });
          const staleExec = await fetch(proxyUrl("/api/v1/datasets/" + ${JSON.stringify(r1.dsA)} + "/deletion-execution"), {
            method: "POST",
            headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({
              expected_plan_fingerprint: plan1Json.plan_fingerprint,
              confirmation_token: auth1Json.confirmation_token,
              explicit_confirmation: true,
            }),
          });

          const plan2 = await fetch(proxyUrl("/api/v1/datasets/" + ${JSON.stringify(r1.dsA)} + "/deletion-plan"));
          const plan2Json = await plan2.json();
          const auth2 = await fetch(proxyUrl("/api/v1/datasets/" + ${JSON.stringify(r1.dsA)} + "/deletion-authorization"), {
            method: "POST",
            headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({ expected_plan_fingerprint: plan2Json.plan_fingerprint, explicit_confirmation: true }),
          });
          const auth2Json = await auth2.json();
          const exec2 = await fetch(proxyUrl("/api/v1/datasets/" + ${JSON.stringify(r1.dsA)} + "/deletion-execution"), {
            method: "POST",
            headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({
              expected_plan_fingerprint: plan2Json.plan_fingerprint,
              confirmation_token: auth2Json.confirmation_token,
              explicit_confirmation: true,
            }),
          });
          const exec2Json = await exec2.json();

          const aProfAfter = await fetch(proxyUrl("/api/v1/profiles/" + ${JSON.stringify(r1.pA1Id)}));
          const aDsAfter = await fetch(proxyUrl("/api/v1/datasets/" + ${JSON.stringify(r1.dsA)}));
          const bProfAfter = await fetch(proxyUrl("/api/v1/profiles/" + ${JSON.stringify(r1.pBId)}));
          const bPreviewAfter = await fetch(proxyUrl("/api/v1/materializations/" + ${JSON.stringify(r1.matB)} + "/preview"));

          return {
            plan1Profiles: plan1Json.impact.profile_record_count,
            pA4Status: pA4.status,
            staleExecStatus: staleExec.status,
            plan2Profiles: plan2Json.impact.profile_record_count,
            exec2Status: exec2.status,
            exec2State: exec2Json.status,
            aProfAfterStatus: aProfAfter.status,
            aDsAfterStatus: aDsAfter.status,
            bProfAfterStatus: bProfAfter.status,
            bPreviewAfterStatus: bPreviewAfter.status,
          };
        })()`,
      },
      sessionId,
    );
    if (phase2Eval.exceptionDetails) {
      throw new Error(JSON.stringify(phase2Eval.exceptionDetails));
    }
    const r2 = phase2Eval.result.value;

    const checks = [
      [r1.ingAStatus === 201 && r1.ingBStatus === 201, "ingest A and B"],
      [r1.matAStatus === 201 && r1.matBStatus === 201, "materialize A and B"],
      [r1.pA1Status === 201 && r1.pA1ReuseStatus === 200 && r1.pA1Reused === true && r1.pA1Id === r1.pA1ReuseId, "exact profile create and reuse"],
      [r1.pA2Status === 201 && r1.pA2Id !== r1.pA1Id && r1.pA3Status === 201, "multi-config profile creation"],
      [r1.hist1Count === 2 && r1.hist2Count === 1 && r1.hist2Next === null, "keyset profile pagination"],
      [r1.detAStatus === 200 && r1.detASchema === "extended_profile_v1" && !r1.detAHasSecret, "CSV detail schema and privacy"],
      [String(r1.detACacheControl).includes("no-store"), "profile detail no-store"],
      [r1.pBStatus === 201 && r1.detBStatus === 200 && !r1.detBHasSecret, "XLSX profile detail and privacy"],
      [r2.plan1Profiles === 3 && r2.pA4Status === 201 && r2.staleExecStatus === 409, "stale deletion plan rejected on new profile"],
      [r2.plan2Profiles === 4 && r2.exec2Status === 200 && r2.exec2State === "completed", "authorized deletion execution"],
      [r2.aProfAfterStatus === 404 && r2.aDsAfterStatus === 404, "deleted dataset and profiles removed"],
      [r2.bProfAfterStatus === 200 && r2.bPreviewAfterStatus === 200, "unrelated dataset B profile and preview intact"],
    ];
    for (const [ok, name] of checks) {
      if (!ok) {
        throw new Error(`Chrome CDP profiling check failed (${name}): ${JSON.stringify({ r1, r2 })}`);
      }
    }

    // Verify DB state, sentinel preservation, B hashes, and zero leftover staging dirs
    const diskVerify = spawnSync(
      py,
      [
        "-c",
        `import hashlib, json
from pathlib import Path
from sqlalchemy import func, select
from lighthouse_engine.config import AppConfig
from lighthouse_engine.infrastructure.database import ProfilingRecordORM, dispose_engine, initialize_database, session_scope
cfg = AppConfig.from_env(workspace_override=Path(${JSON.stringify(workspace)}), environment='test')
eng, sf = initialize_database(cfg)
try:
    with session_scope(sf) as s:
        a_cnt = int(s.scalar(select(func.count(ProfilingRecordORM.id)).where(ProfilingRecordORM.dataset_id == ${JSON.stringify(r1.dsA)})) or 0)
        b_cnt = int(s.scalar(select(func.count(ProfilingRecordORM.id)).where(ProfilingRecordORM.dataset_id == ${JSON.stringify(r1.dsB)})) or 0)
finally:
    dispose_engine(eng)
b_hashes = {}
for p in sorted(cfg.layout.root.rglob('*')):
    if p.is_file() and ${JSON.stringify(r1.dsB)} in p.as_posix():
        b_hashes[p.relative_to(cfg.layout.root).as_posix()] = hashlib.sha256(p.read_bytes()).hexdigest()
leftover = [p.name for p in cfg.layout.staging_dir.iterdir() if p.is_dir() and (p.name.startswith('prof_') or p.name.startswith('del_'))]
print(json.dumps({
    "a_profile_count": a_cnt,
    "b_profile_count": b_cnt,
    "sentinel_ok": Path(${JSON.stringify(sentinelFile)}).read_text(encoding='utf-8') == 'keep-sentinel-intact',
    "b_hashes": b_hashes,
    "leftover": leftover,
}))`,
      ],
      { cwd: backendDir, encoding: "utf8" },
    );
    if (diskVerify.status !== 0) throw new Error(diskVerify.stderr);
    const dv = JSON.parse(diskVerify.stdout);
    if (
      dv.a_profile_count !== 0 ||
      dv.b_profile_count !== 1 ||
      !dv.sentinel_ok ||
      dv.leftover.length !== 0 ||
      JSON.stringify(dv.b_hashes) !== JSON.stringify(bHashesBefore)
    ) {
      throw new Error(`Disk/DB verification failed: ${JSON.stringify({ dv, bHashesBefore })}`);
    }

    console.log(
      "CHROME_VITE_PROFILING_LIVE_OK:",
      JSON.stringify({ r1, r2, a_profile_count: dv.a_profile_count, b_profile_count: dv.b_profile_count }),
    );
  } finally {
    if (cdp) cdp.close();
    await stopProc(chromeProc);
    await stopProc(vite);
    await stopProc(backend);
    try {
      fs.rmSync(tmpRoot, { recursive: true, force: true });
    } catch {
      // Best-effort temp cleanup on Windows handle close
    }
  }
}

await main();
