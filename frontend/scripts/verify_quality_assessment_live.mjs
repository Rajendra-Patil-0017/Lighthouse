/**
 * Portable live Part 3.2.3 quality assessment verification through FastAPI, Vite proxy, and Chrome CDP.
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

  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "lighthouse_qa_live_"));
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

    const xlsxPath = path.join(tmpRoot, "b_qa.xlsx");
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
    z.writestr('xl/worksheets/sheet1.xml', '''<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>code</t></is></c><c r="B1" t="inlineStr"><is><t>amount</t></is></c></row><row r="2"><c r="A2" t="inlineStr"><is><t>QA_XLSX_SECRET_VAL</t></is></c><c r="B2"><v>42.5</v></c></row></sheetData></worksheet>''')`,
        xlsxPath,
      ],
      { encoding: "utf8" },
    );
    if (setupXlsx.status !== 0) throw new Error(setupXlsx.stderr);
    const xlsxB64 = fs.readFileSync(xlsxPath).toString("base64");
    const csvAB64 = Buffer.from(
      "order_id,amount,category,note\n001,10.00,books,QA_ALPHA_SECRET_VAL\n002,25.50,tools,ok\n003,NA,,blank\n",
      "utf8",
    ).toString("base64");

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

    const phase1Eval = await cdp.send(
      "Runtime.evaluate",
      {
        awaitPromise: true,
        returnByValue: true,
        expression: `(async () => {
          const b64 = (v) => Uint8Array.from(atob(v), (ch) => ch.charCodeAt(0));
          const u = (route) => window.location.origin + route;
          const tok = await fetch(u("/api/v1/security/mutation-token"), { headers: { "X-Lighthouse-Request": "1" } });
          const mut = { "X-Lighthouse-Request": "1", "X-Lighthouse-Mutation-Token": (await tok.json()).token };

          const ingA = await fetch(u("/api/v1/datasets/ingest"), {
            method: "POST",
            headers: { ...mut, "Content-Type": "application/octet-stream", "X-Lighthouse-Filename": "a_qa.csv", "Idempotency-Key": "qa-chrome-a" },
            body: b64(${JSON.stringify(csvAB64)}),
          });
          const aJson = await ingA.json();

          const ingB = await fetch(u("/api/v1/datasets/ingest"), {
            method: "POST",
            headers: { ...mut, "Content-Type": "application/octet-stream", "X-Lighthouse-Filename": "b_qa.xlsx", "Idempotency-Key": "qa-chrome-b" },
            body: b64(${JSON.stringify(xlsxB64)}),
          });
          const bJson = await ingB.json();

          const matA = await fetch(u("/api/v1/source-snapshots/" + aJson.snapshot_id + "/materialize"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" }, body: JSON.stringify({ source_format: "csv" }),
          });
          const matAJson = await matA.json();

          const matB = await fetch(u("/api/v1/source-snapshots/" + bJson.snapshot_id + "/materialize"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" }, body: JSON.stringify({ source_format: "xlsx", xlsx_sheet_name: "Ledger" }),
          });
          const matBJson = await matB.json();

          const pA1 = await (await fetch(u("/api/v1/materializations/" + matAJson.materialization_id + "/profiles"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" }, body: JSON.stringify({}),
          })).json();
          const pA2 = await (await fetch(u("/api/v1/materializations/" + matAJson.materialization_id + "/profiles"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" }, body: JSON.stringify({ potential_missing_markers: ["UNKNOWN"] }),
          })).json();
          const pB = await (await fetch(u("/api/v1/materializations/" + matBJson.materialization_id + "/profiles"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" }, body: JSON.stringify({}),
          })).json();

          // 1. Observation-only + reuse
          const qa1 = await fetch(u("/api/v1/profiles/" + pA1.profile_id + "/assessments"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" }, body: JSON.stringify({}),
          });
          const qa1Json = await qa1.json();
          const qa1Reuse = await fetch(u("/api/v1/profiles/" + pA1.profile_id + "/assessments"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" }, body: JSON.stringify({ expectations: [] }),
          });
          const qa1ReuseJson = await qa1Reuse.json();

          // 2. Mixed/critical failure + reversed reuse
          const rules = [
            { rule_id: "r1", metric_id: "dataset.row_count", scope: "dataset", operator: "eq", threshold: 3, severity: "standard" },
            { rule_id: "r2", metric_id: "column.non_blank_rate", scope: "column", column_name: "category", operator: "eq", threshold: "1", severity: "critical" },
          ];
          const qa2 = await fetch(u("/api/v1/profiles/" + pA1.profile_id + "/assessments"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" }, body: JSON.stringify({ expectations: rules }),
          });
          const qa2Json = await qa2.json();
          const qa2Reuse = await fetch(u("/api/v1/profiles/" + pA1.profile_id + "/assessments"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" }, body: JSON.stringify({ expectations: [...rules].reverse() }),
          });
          const qa2ReuseJson = await qa2Reuse.json();

          // 3. Passing rule + invalid column + dup key + 2nd profile assessment
          const qa3 = await fetch(u("/api/v1/profiles/" + pA1.profile_id + "/assessments"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({ expectations: [{ rule_id: "r3", metric_id: "dataset.distinct_row_count", scope: "dataset", operator: "eq", threshold: 3, severity: "standard" }] }),
          });
          const qa3Json = await qa3.json();
          const badCol = await fetch(u("/api/v1/profiles/" + pA1.profile_id + "/assessments"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({ expectations: [{ rule_id: "rb", metric_id: "column.null_count", scope: "column", column_name: "nope", operator: "eq", threshold: 0, severity: "standard" }] }),
          });
          const dupJson = await fetch(u("/api/v1/profiles/" + pA1.profile_id + "/assessments"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" },
            body: '{"expectations":[],"expectations":[]}',
          });
          const qaPA2 = await fetch(u("/api/v1/profiles/" + pA2.profile_id + "/assessments"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" }, body: JSON.stringify({}),
          });
          const qaPA2Json = await qaPA2.json();

          // 4. History pagination + summary + observations + outcomes
          const hist1 = await (await fetch(u("/api/v1/profiles/" + pA1.profile_id + "/assessments?limit=2"))).json();
          const hist2 = await (await fetch(u("/api/v1/profiles/" + pA1.profile_id + "/assessments?limit=2&cursor=" + hist1.next_cursor))).json();
          const sumResp = await fetch(u("/api/v1/quality-assessments/" + qa2Json.assessment_id));
          const sumJson = await sumResp.json();
          const obsResp = await fetch(u("/api/v1/quality-assessments/" + qa2Json.assessment_id + "/observations?scope=column&column_name=category"));
          const obsText = await obsResp.text();
          const outResp = await fetch(u("/api/v1/quality-assessments/" + qa2Json.assessment_id + "/outcomes?status=fail&severity=critical"));
          const outText = await outResp.text();

          // 5. XLSX B assessment
          const qaB = await fetch(u("/api/v1/profiles/" + pB.profile_id + "/assessments"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({ expectations: [{ rule_id: "bx", metric_id: "dataset.row_count", scope: "dataset", operator: "eq", threshold: 1, severity: "critical" }] }),
          });
          const qaBJson = await qaB.json();
          const obsBText = await (await fetch(u("/api/v1/quality-assessments/" + qaBJson.assessment_id + "/observations"))).text();

          return {
            dsA: aJson.dataset_id, dsB: bJson.dataset_id, matB: matBJson.materialization_id,
            pA1: pA1.profile_id, qa1Status: qa1.status, qa1Id: qa1Json.assessment_id, qa1Out: qa1Json.summary.overall_outcome,
            qa1ReuseStatus: qa1Reuse.status, qa1Reused: qa1ReuseJson.reused, qa1ReuseId: qa1ReuseJson.assessment_id,
            qa2Status: qa2.status, qa2Id: qa2Json.assessment_id, qa2Out: qa2Json.summary.overall_outcome,
            qa2ReuseStatus: qa2Reuse.status, qa2Reused: qa2ReuseJson.reused, qa2ReuseId: qa2ReuseJson.assessment_id,
            qa3Status: qa3.status, qa3Out: qa3Json.summary.overall_outcome,
            badColStatus: badCol.status, dupJsonStatus: dupJson.status, qaPA2Status: qaPA2.status, qaPA2Id: qaPA2Json.assessment_id,
            hist1Len: hist1.items.length, hist2Len: hist2.items.length, hist2Next: hist2.next_cursor,
            histHasRawJson: JSON.stringify(hist1).includes("assessment_json"),
            sumStatus: sumResp.status, sumCache: sumResp.headers.get("cache-control"), sumVary: sumResp.headers.get("vary"),
            sumReqId: sumResp.headers.get("x-request-id"),
            sumHasSecret: JSON.stringify(sumJson).includes("QA_ALPHA_SECRET_VAL"),
            obsStatus: obsResp.status, obsLen: JSON.parse(obsText).items.length, obsHasSecret: obsText.includes("QA_ALPHA_SECRET_VAL"),
            outStatus: outResp.status, outTotal: JSON.parse(outText).total_count, outHasSecret: outText.includes("QA_ALPHA_SECRET_VAL"),
            qaBStatus: qaB.status, qaBId: qaBJson.assessment_id, qaBOut: qaBJson.summary.overall_outcome,
            obsBHasSecret: obsBText.includes("QA_XLSX_SECRET_VAL"),
          };
        })()`,
      },
      sessionId,
    );
    if (phase1Eval.exceptionDetails) throw new Error(JSON.stringify(phase1Eval.exceptionDetails));
    const r1 = phase1Eval.result.value;

    const hashCmd = spawnSync(
      py,
      [
        "-c",
        `import hashlib, json
from pathlib import Path
ws = Path(${JSON.stringify(workspace)})
ds_b = ${JSON.stringify(r1.dsB)}
hashes = {p.relative_to(ws).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(ws.rglob('*')) if p.is_file() and ds_b in p.as_posix()}
print(json.dumps(hashes))`,
      ],
      { cwd: backendDir, encoding: "utf8" },
    );
    if (hashCmd.status !== 0) throw new Error(hashCmd.stderr);
    const bHashesBefore = JSON.parse(hashCmd.stdout);

    const phase2Eval = await cdp.send(
      "Runtime.evaluate",
      {
        awaitPromise: true,
        returnByValue: true,
        expression: `(async () => {
          const u = (route) => window.location.origin + route;
          const tok = await fetch(u("/api/v1/security/mutation-token"), { headers: { "X-Lighthouse-Request": "1" } });
          const mut = { "X-Lighthouse-Request": "1", "X-Lighthouse-Mutation-Token": (await tok.json()).token };

          const plan1 = await (await fetch(u("/api/v1/datasets/" + ${JSON.stringify(r1.dsA)} + "/deletion-plan"))).json();
          const auth1 = await (await fetch(u("/api/v1/datasets/" + ${JSON.stringify(r1.dsA)} + "/deletion-authorization"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({ expected_plan_fingerprint: plan1.plan_fingerprint, explicit_confirmation: true }),
          })).json();

          // Add 4th assessment on pA1 -> makes plan1 stale (total QA across dsA becomes 5)
          const qaExtra = await fetch(u("/api/v1/profiles/" + ${JSON.stringify(r1.pA1)} + "/assessments"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({ expectations: [{ rule_id: "r_stale", metric_id: "dataset.row_count", scope: "dataset", operator: "gte", threshold: 1, severity: "informational" }] }),
          });
          const staleExec = await fetch(u("/api/v1/datasets/" + ${JSON.stringify(r1.dsA)} + "/deletion-execution"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({ expected_plan_fingerprint: plan1.plan_fingerprint, confirmation_token: auth1.confirmation_token, explicit_confirmation: true }),
          });

          const plan2 = await (await fetch(u("/api/v1/datasets/" + ${JSON.stringify(r1.dsA)} + "/deletion-plan"))).json();
          const auth2 = await (await fetch(u("/api/v1/datasets/" + ${JSON.stringify(r1.dsA)} + "/deletion-authorization"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({ expected_plan_fingerprint: plan2.plan_fingerprint, explicit_confirmation: true }),
          })).json();
          const exec2 = await fetch(u("/api/v1/datasets/" + ${JSON.stringify(r1.dsA)} + "/deletion-execution"), {
            method: "POST", headers: { ...mut, "Content-Type": "application/json" },
            body: JSON.stringify({ expected_plan_fingerprint: plan2.plan_fingerprint, confirmation_token: auth2.confirmation_token, explicit_confirmation: true }),
          });
          const exec2Json = await exec2.json();

          const aAfter = await fetch(u("/api/v1/quality-assessments/" + ${JSON.stringify(r1.qa1Id)}));
          const bAfter = await fetch(u("/api/v1/quality-assessments/" + ${JSON.stringify(r1.qaBId)}));
          const bPrevAfter = await fetch(u("/api/v1/materializations/" + ${JSON.stringify(r1.matB)} + "/preview"));

          return {
            plan1QaCount: plan1.impact.quality_assessment_record_count,
            qaExtraStatus: qaExtra.status,
            staleExecStatus: staleExec.status,
            plan2QaCount: plan2.impact.quality_assessment_record_count,
            exec2Status: exec2.status,
            exec2State: exec2Json.status,
            aAfterStatus: aAfter.status,
            bAfterStatus: bAfter.status,
            bPrevAfterStatus: bPrevAfter.status,
          };
        })()`,
      },
      sessionId,
    );
    if (phase2Eval.exceptionDetails) throw new Error(JSON.stringify(phase2Eval.exceptionDetails));
    const r2 = phase2Eval.result.value;

    const assertions = [
      [r1.qa1Status === 201 && r1.qa1Out === "observation_only" && r1.qa1ReuseStatus === 200 && r1.qa1Reused && r1.qa1Id === r1.qa1ReuseId, "obs-only create and reuse"],
      [r1.qa2Status === 201 && r1.qa2Out === "critical_failed" && r1.qa2ReuseStatus === 200 && r1.qa2Reused && r1.qa2Id === r1.qa2ReuseId, "critical rule create and reordered reuse"],
      [r1.qa3Status === 201 && r1.qa3Out === "all_passed" && r1.qaPA2Status === 201 && r1.qaPA2Id !== r1.qa1Id, "passing and cross-profile assessments"],
      [r1.badColStatus === 400 && r1.dupJsonStatus === 400, "invalid column and duplicate JSON rejection"],
      [r1.hist1Len === 2 && r1.hist2Len === 1 && r1.hist2Next === null && !r1.histHasRawJson, "history pagination without multi-MB JSON"],
      [r1.sumStatus === 200 && String(r1.sumCache).includes("no-store") && String(r1.sumVary).includes("Origin") && String(r1.sumReqId).startsWith("req_") && !r1.sumHasSecret, "summary security and privacy"],
      [r1.obsStatus === 200 && r1.obsLen > 0 && !r1.obsHasSecret && r1.outStatus === 200 && r1.outTotal === 1 && !r1.outHasSecret, "observations/outcomes filtering and privacy"],
      [r1.qaBStatus === 201 && r1.qaBOut === "all_passed" && !r1.obsBHasSecret, "XLSX assessment and privacy"],
      [r2.plan1QaCount === 4 && r2.qaExtraStatus === 201 && r2.staleExecStatus === 409 && r2.plan2QaCount === 5, "stale deletion plan rejected on new assessment"],
      [r2.exec2Status === 200 && r2.exec2State === "completed" && r2.aAfterStatus === 404 && r2.bAfterStatus === 200 && r2.bPrevAfterStatus === 200, "deletion removes A assessments and keeps B intact"],
    ];
    for (const [ok, name] of assertions) {
      if (!ok) throw new Error(`Chrome CDP quality check failed (${name}): ${JSON.stringify({ r1, r2 })}`);
    }

    const diskVerify = spawnSync(
      py,
      [
        "-c",
        `import hashlib, json
from pathlib import Path
from sqlalchemy import func, select
from lighthouse_engine.config import AppConfig
from lighthouse_engine.infrastructure.database import QualityAssessmentRecordORM, dispose_engine, initialize_database, session_scope
cfg = AppConfig.from_env(workspace_override=Path(${JSON.stringify(workspace)}), environment='test')
eng, sf = initialize_database(cfg)
try:
    with session_scope(sf) as s:
        a_cnt = int(s.scalar(select(func.count(QualityAssessmentRecordORM.id)).where(QualityAssessmentRecordORM.dataset_id == ${JSON.stringify(r1.dsA)})) or 0)
        b_cnt = int(s.scalar(select(func.count(QualityAssessmentRecordORM.id)).where(QualityAssessmentRecordORM.dataset_id == ${JSON.stringify(r1.dsB)})) or 0)
finally:
    dispose_engine(eng)
b_hashes = {p.relative_to(cfg.layout.root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(cfg.layout.root.rglob('*')) if p.is_file() and ${JSON.stringify(r1.dsB)} in p.as_posix()}
leftover = [p.name for p in cfg.layout.staging_dir.iterdir() if p.is_dir() and (p.name.startswith('prof_') or p.name.startswith('del_') or p.name.startswith('qa_'))]
print(json.dumps({"a_qa_count": a_cnt, "b_qa_count": b_cnt, "sentinel_ok": Path(${JSON.stringify(sentinelFile)}).read_text(encoding='utf-8') == 'keep-sentinel-intact', "b_hashes": b_hashes, "leftover": leftover}))`,
      ],
      { cwd: backendDir, encoding: "utf8" },
    );
    if (diskVerify.status !== 0) throw new Error(diskVerify.stderr);
    const dv = JSON.parse(diskVerify.stdout);
    if (
      dv.a_qa_count !== 0 ||
      dv.b_qa_count !== 1 ||
      !dv.sentinel_ok ||
      dv.leftover.length !== 0 ||
      JSON.stringify(dv.b_hashes) !== JSON.stringify(bHashesBefore)
    ) {
      throw new Error(`Disk/DB verification failed: ${JSON.stringify({ dv, bHashesBefore })}`);
    }

    console.log("CHROME_VITE_QUALITY_ASSESSMENT_LIVE_OK:", JSON.stringify({ r1, r2, a_qa_count: dv.a_qa_count, b_qa_count: dv.b_qa_count }));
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
