/**
 * Portable headless Chromium verification suite for Lighthouse Phase 1.
 *
 * Launches an isolated Uvicorn FastAPI server against a temporary workspace and
 * a Vite dev server, drives headless Chrome/Chromium over built-in WebSocket CDP
 * (zero extra npm dependencies), verifies viewports, themes, keyboard navigation,
 * offline asset bundling, and live/simulated failure recovery states, and captures
 * screenshots into frontend/verification/part-1.4.4/ (git-ignored).
 */

import { spawn, spawnSync } from "node:child_process";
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
const SHOT_DIR =
  process.env.LIGHTHOUSE_SCREENSHOT_DIR ??
  path.join(FRONTEND_DIR, "verification", "part-1.4.4");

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
    "No Chromium/Chrome/Edge executable found. Set LIGHTHOUSE_BROWSER_EXE to run browser verification.",
  );
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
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

function stopProcess(proc) {
  return new Promise((resolve) => {
    if (!proc || proc.exitCode !== null) {
      resolve("already_exited");
      return;
    }
    proc.once("exit", () => resolve("graceful_sigterm"));
    try {
      proc.kill("SIGTERM");
    } catch {
      resolve("kill_error");
      return;
    }
    setTimeout(() => {
      if (proc.exitCode === null) {
        try {
          if (process.platform === "win32" && proc.pid) {
            spawnSync("taskkill", ["/PID", String(proc.pid), "/T", "/F"], { stdio: "ignore" });
          } else {
            proc.kill("SIGKILL");
          }
        } catch {
          // ignore
        }
        resolve("forced_kill");
      }
    }, 2500);
  });
}

function httpGetDirect(urlStr) {
  return new Promise((resolve, reject) => {
    const u = new URL(urlStr);
    const req = http.request(
      {
        hostname: u.hostname,
        port: u.port,
        path: u.pathname + u.search,
        method: "GET",
      },
      (res) => {
        let data = "";
        res.on("data", (chunk) => {
          data += chunk;
        });
        res.on("end", () => {
          resolve({ status: res.statusCode ?? 0, headers: res.headers, body: data });
        });
      },
    );
    req.setTimeout(2500, () => {
      req.destroy(new Error("timeout"));
    });
    req.on("error", reject);
    req.end();
  });
}

async function waitForHttp(urlStr, timeoutMs = 20000) {
  const deadline = Date.now() + timeoutMs;
  let lastErr = null;
  while (Date.now() < deadline) {
    try {
      return await httpGetDirect(urlStr);
    } catch (err) {
      lastErr = err;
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
    this.listeners = new Map();
    this.ready = new Promise((resolve, reject) => {
      this.ws.addEventListener("open", () => resolve());
      this.ws.addEventListener("error", (e) => reject(new Error(`WebSocket error: ${String(e)}`)));
    });
    this.ws.addEventListener("message", (event) => {
      const msg = JSON.parse(String(event.data));
      if (msg.id !== undefined) {
        const entry = this.pending.get(msg.id);
        if (entry) {
          this.pending.delete(msg.id);
          if (msg.error) {
            entry.reject(new Error(`CDP ${msg.error.message}`));
          } else {
            entry.resolve(msg.result);
          }
        }
      } else if (msg.method) {
        const set = this.listeners.get(msg.method);
        if (set) {
          for (const cb of set) {
            cb(msg.params, msg.sessionId);
          }
        }
      }
    });
  }

  on(method, cb) {
    if (!this.listeners.has(method)) {
      this.listeners.set(method, new Set());
    }
    this.listeners.get(method).add(cb);
  }

  off(method, cb) {
    this.listeners.get(method)?.delete(cb);
  }

  send(method, params = {}, sessionId = undefined) {
    const id = this.nextId++;
    const payload = sessionId ? { id, method, params, sessionId } : { id, method, params };
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.ws.send(JSON.stringify(payload));
    });
  }

  async close() {
    this.ws.close();
  }
}

async function launchChrome(browserExe, userDataDir) {
  const args = [
    "--headless=new",
    "--disable-gpu",
    "--no-first-run",
    "--no-default-browser-check",
    "--remote-debugging-port=0",
    "--proxy-bypass-list=<-loopback>",
    `--user-data-dir=${userDataDir}`,
    "about:blank",
  ];
  const chromeProc = spawn(browserExe, args, { stdio: ["ignore", "pipe", "pipe"] });
  let stderrBuf = "";
  const wsUrl = await new Promise((resolve, reject) => {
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
  return { chromeProc, wsUrl };
}

function parseRgb(str) {
  const m = /rgba?\((\d+),\s*(\d+),\s*(\d+)/.exec(str);
  if (!m) return null;
  return [Number(m[1]), Number(m[2]), Number(m[3])];
}

function relLuminance([r, g, b]) {
  const f = (c) => {
    const s = c / 255;
    return s <= 0.03928 ? s / 12.92 : Math.pow((s + 0.055) / 1.055, 2.4);
  };
  return 0.2126 * f(r) + 0.7152 * f(g) + 0.0722 * f(b);
}

function contrastRatio(rgb1, rgb2) {
  const l1 = relLuminance(rgb1);
  const l2 = relLuminance(rgb2);
  const hi = Math.max(l1, l2);
  const lo = Math.min(l1, l2);
  return Number(((hi + 0.05) / (lo + 0.05)).toFixed(2));
}

function startBackend({ backendPy, workspaceDir, ready = true, logPath }) {
  const logFd = fs.openSync(logPath, "w");
  const env = { ...process.env, LIGHTHOUSE_WORKSPACE: workspaceDir };
  const args = ready
    ? [
        "-m",
        "uvicorn",
        "lighthouse_engine.api.app:create_app",
        "--factory",
        "--host",
        "127.0.0.1",
        "--port",
        String(BACKEND_PORT),
        "--no-access-log",
      ]
    : [
        "-c",
        [
          "import uvicorn",
          "from lighthouse_engine.api.app import create_app",
          "app = create_app(initialize_workspace_on_startup=False, initialize_database_on_startup=False)",
          `uvicorn.run(app, host='127.0.0.1', port=${String(BACKEND_PORT)}, access_log=False)`,
        ].join("; "),
      ];
  const proc = spawn(backendPy, args, { cwd: BACKEND_DIR, env, stdio: ["ignore", logFd, logFd] });
  return { proc, logFd };
}

function startVite(logPath) {
  const logFd = fs.openSync(logPath, "w");
  const proc = spawn(
    process.execPath,
    [VITE_JS, "--host", "127.0.0.1", "--port", String(FRONTEND_PORT), "--strictPort"],
    {
      cwd: FRONTEND_DIR,
      stdio: ["ignore", logFd, logFd],
    },
  );
  return { proc, logFd };
}

async function main() {
  const backendPy = resolveBackendPython();
  const browserExe = resolveBrowserExecutable();
  if (!fs.existsSync(VITE_JS)) {
    throw new Error(`Vite CLI not found at ${VITE_JS}; run pnpm install first.`);
  }

  await checkPortFree("127.0.0.1", BACKEND_PORT, "FastAPI backend");
  await checkPortFree("127.0.0.1", FRONTEND_PORT, "Vite dev server");

  fs.mkdirSync(SHOT_DIR, { recursive: true });
  const tmpBase = fs.mkdtempSync(path.join(os.tmpdir(), "lighthouse_verify_"));
  const wsReady = path.join(tmpBase, "ws_ready");
  const wsNotReady = path.join(tmpBase, "ws_not_ready");
  const chromeProfile = path.join(tmpBase, "chrome_profile");
  fs.mkdirSync(wsReady, { recursive: true });
  fs.mkdirSync(wsNotReady, { recursive: true });
  fs.mkdirSync(chromeProfile, { recursive: true });

  const baseUrl = `http://127.0.0.1:${String(FRONTEND_PORT)}`;
  const report = {
    browserExecutable: path.basename(browserExe),
    totalRequests: 0,
    externalRequests: [],
    consoleErrors: [],
    exceptions: [],
    fontsLoaded: [],
    viewports: [],
    themes: {},
    contrast: {},
    interactions: {},
    accessibility: {},
    scenarios: {},
    screenshotsCaptured: 0,
  };

  let backend = null;
  let vite = null;
  let chrome = null;
  let cdp = null;

  try {
    backend = startBackend({
      backendPy,
      workspaceDir: wsReady,
      ready: true,
      logPath: path.join(tmpBase, "backend1.log"),
    });
    await waitForHttp(`http://127.0.0.1:${String(BACKEND_PORT)}/api/v1/health`);

    vite = startVite(path.join(tmpBase, "vite.log"));
    await waitForHttp(`${baseUrl}/`);

    chrome = await launchChrome(browserExe, chromeProfile);
    cdp = new CdpClient(chrome.wsUrl);
    await cdp.ready;

    const { targetId } = await cdp.send("Target.createTarget", { url: "about:blank" });
    const { sessionId } = await cdp.send("Target.attachToTarget", { targetId, flatten: true });

    const cdpSend = (method, params = {}) => cdp.send(method, params, sessionId);
    const evalJs = async (expr) => {
      const res = await cdpSend("Runtime.evaluate", {
        expression: expr,
        awaitPromise: true,
        returnByValue: true,
      });
      if (res.exceptionDetails) {
        throw new Error(`JS Eval error: ${JSON.stringify(res.exceptionDetails)}`);
      }
      return res.result?.value;
    };

    const setViewport = async (w, h, mobile = false) => {
      await cdpSend("Emulation.setDeviceMetricsOverride", {
        width: w,
        height: h,
        deviceScaleFactor: 1,
        mobile,
      });
      await sleep(120);
    };

    const screenshot = async (filename) => {
      const outPath = path.join(SHOT_DIR, filename);
      const { data } = await cdpSend("Page.captureScreenshot", { format: "png" });
      fs.writeFileSync(outPath, Buffer.from(data, "base64"));
      report.screenshotsCaptured += 1;
      return outPath;
    };

    const waitText = async (needle, timeoutMs = 8000) => {
      const deadline = Date.now() + timeoutMs;
      while (Date.now() < deadline) {
        const txt = await evalJs("document.body ? document.body.innerText : ''");
        if (typeof txt === "string" && txt.includes(needle)) {
          return txt;
        }
        await sleep(150);
      }
      const latest = await evalJs("document.body ? document.body.innerText : ''");
      throw new Error(`Timed out waiting for text "${needle}". Actual:\n${String(latest).slice(0, 400)}`);
    };

    const reloadPage = async () => {
      const loaded = new Promise((resolve) => {
        const handler = (_params, sid) => {
          if (sid === sessionId) {
            cdp.off("Page.loadEventFired", handler);
            resolve();
          }
        };
        cdp.on("Page.loadEventFired", handler);
      });
      await cdpSend("Page.reload");
      await loaded;
    };

    await cdpSend("Page.enable");
    await cdpSend("Runtime.enable");
    await cdpSend("Network.enable");
    await cdpSend("Emulation.setEmulatedMedia", {
      features: [{ name: "prefers-color-scheme", value: "light" }],
    });

    cdp.on("Network.requestWillBeSent", (params, sid) => {
      if (sid !== sessionId) return;
      report.totalRequests += 1;
      const url = params.request.url;
      if (!url.startsWith(`${baseUrl}/`) && !url.startsWith("data:") && !url.startsWith("blob:")) {
        report.externalRequests.push(url);
      }
    });
    cdp.on("Runtime.consoleAPICalled", (params, sid) => {
      if (sid !== sessionId) return;
      if (params.type === "error") {
        report.consoleErrors.push(params.args.map((a) => a.value ?? a.description).join(" "));
      }
    });
    cdp.on("Runtime.exceptionThrown", (params, sid) => {
      if (sid !== sessionId) return;
      report.exceptions.push(params.exceptionDetails.text);
    });

    // 1. Desktop 1440x900 Light + Fonts
    await setViewport(1440, 900, false);
    await cdpSend("Page.navigate", { url: `${baseUrl}/` });
    await waitText("5/5 foundation checks ready");
    await evalJs("document.fonts.ready");
    await sleep(250);

    report.fontsLoaded = await evalJs(
      `Array.from(document.fonts).filter(f => f.status === 'loaded').map(f => ({ family: f.family, weight: f.weight }))`,
    );
    report.themes.initialDataTheme = await evalJs("document.documentElement.getAttribute('data-theme')");

    await evalJs(`
      Array.from(document.querySelectorAll('[role="radiogroup"][aria-label="Theme preference"] [role="radio"]'))[0].click();
    `);
    await sleep(150);
    await reloadPage();
    await waitText("5/5 foundation checks ready");
    await sleep(200);
    report.themes.persistedLight = {
      dataTheme: await evalJs("document.documentElement.getAttribute('data-theme')"),
      stored: await evalJs("window.localStorage.getItem('lighthouse.theme')"),
    };
    report.contrast.light = await evalJs(`(() => {
      const surface = getComputedStyle(document.querySelector('section')).backgroundColor;
      const h1 = getComputedStyle(document.querySelector('h1')).color;
      const sub = getComputedStyle(document.querySelector('h1 + p')).color;
      return { surface, h1, sub };
    })()`);
    await screenshot("overview-light-desktop.png");

    await setViewport(1366, 768, false);
    await screenshot("overview-light-laptop.png");

    await setViewport(1440, 900, false);
    await evalJs(`document.querySelector('button[aria-label="Collapse navigation sidebar"]').click()`);
    await sleep(200);
    await screenshot("sidebar-collapsed.png");
    await evalJs(`document.querySelector('button[aria-label="Expand navigation sidebar"]').click()`);
    await sleep(180);

    await evalJs(`
      Array.from(document.querySelectorAll('[role="radiogroup"][aria-label="Theme preference"] [role="radio"]'))[1].click();
    `);
    await sleep(200);
    await reloadPage();
    await waitText("5/5 foundation checks ready");
    await sleep(200);
    report.themes.persistedDark = {
      dataTheme: await evalJs("document.documentElement.getAttribute('data-theme')"),
      stored: await evalJs("window.localStorage.getItem('lighthouse.theme')"),
    };
    report.contrast.dark = await evalJs(`(() => {
      const surface = getComputedStyle(document.querySelector('section')).backgroundColor;
      const h1 = getComputedStyle(document.querySelector('h1')).color;
      const sub = getComputedStyle(document.querySelector('h1 + p')).color;
      return { surface, h1, sub };
    })()`);
    await screenshot("overview-dark-desktop.png");

    // Settings Dark/Light + Scroll + Sync
    await evalJs(`document.querySelector('a[href="/settings"]').click()`);
    await waitText("Appearance");
    await evalJs(`
      const btns = Array.from(document.querySelectorAll('button'));
      btns.find(b => b.textContent && b.textContent.includes('Technical diagnostics')).click();
    `);
    await sleep(200);
    await screenshot("system-settings-dark.png");

    await evalJs(`
      const m = document.querySelector('main');
      m.scrollTop = m.scrollHeight;
    `);
    await sleep(120);
    const scrollBeforeTheme = await evalJs(`document.querySelector('main').scrollTop`);
    await evalJs(`
      Array.from(document.querySelectorAll('[role="radiogroup"][aria-label="Appearance theme"] [role="radio"]'))[0].click();
    `);
    await sleep(200);
    const scrollAfterTheme = await evalJs(`document.querySelector('main').scrollTop`);
    report.interactions.settingsScrollPreserved =
      Math.abs(scrollAfterTheme - scrollBeforeTheme) <= 2 && scrollBeforeTheme > 0;
    report.themes.settingsSyncSidebarChecked = await evalJs(`
      Array.from(document.querySelectorAll('[role="radiogroup"][aria-label="Theme preference"] [role="radio"]'))[0].getAttribute('aria-checked')
    `);
    await screenshot("system-settings-diagnostics.png");
    await evalJs(`document.querySelector('main').scrollTop = 0`);
    await sleep(100);
    await screenshot("system-settings-light.png");

    // Corrupt localStorage fallback + dynamic system OS toggle
    await evalJs(`window.localStorage.setItem('lighthouse.theme', 'corrupt_theme_value')`);
    await cdpSend("Emulation.setEmulatedMedia", {
      features: [{ name: "prefers-color-scheme", value: "dark" }],
    });
    await reloadPage();
    await waitText("Appearance");
    await sleep(150);
    report.themes.corruptFallbackToSystemDark = await evalJs("document.documentElement.getAttribute('data-theme')");
    await cdpSend("Emulation.setEmulatedMedia", {
      features: [{ name: "prefers-color-scheme", value: "light" }],
    });
    await sleep(150);
    report.themes.dynamicSystemSwitchToLight = await evalJs("document.documentElement.getAttribute('data-theme')");

    // Navigation & 404
    await evalJs(`document.querySelector('a[href="/datasets"]').click()`);
    await waitText("Datasets & Snapshots");
    await evalJs(`document.querySelector('a[href="/pipelines"]').click()`);
    await waitText("Linear Pipelines & Quality Contracts");
    await evalJs(`document.querySelector('a[href="/executions"]').click()`);
    await waitText("Executions & Safe Recovery");
    await evalJs("window.history.back()");
    await waitText("Linear Pipelines & Quality Contracts");
    await evalJs("window.history.forward()");
    await waitText("Executions & Safe Recovery");
    await cdpSend("Page.navigate", { url: `${baseUrl}/unknown-test-route` });
    await waitText("Page Not Found");
    await cdpSend("Page.navigate", { url: `${baseUrl}/` });
    await waitText("5/5 foundation checks ready");
    report.interactions.navigationAllPassed = true;

    // Responsive Matrix
    for (const [w, h, isMob] of [
      [1440, 900, false],
      [1366, 768, false],
      [1280, 720, false],
      [1024, 768, false],
      [1023, 768, true],
      [768, 1024, true],
      [390, 844, true],
      [360, 800, true],
      [320, 800, true],
    ]) {
      await setViewport(w, h, isMob);
      report.viewports.push(
        await evalJs(`({
          width: window.innerWidth,
          overflows: document.documentElement.scrollWidth > window.innerWidth,
          sidebarVisible: getComputedStyle(document.querySelector('aside')).display !== 'none',
          hamburgerVisible: getComputedStyle(document.querySelector('button[aria-label="Open navigation menu"]')).display !== 'none',
          headerHeight: document.querySelector('header').getBoundingClientRect().height
        })`),
      );
    }

    // Mobile drawer Escape & focus restoration
    await setViewport(390, 844, true);
    await sleep(150);
    await screenshot("overview-mobile.png");
    await evalJs(
      `document.querySelector('button[aria-label="Open navigation menu"]').focus(); document.querySelector('button[aria-label="Open navigation menu"]').click();`,
    );
    {
      const deadline = Date.now() + 5000;
      while (Date.now() < deadline) {
        const opened = await evalJs(
          `document.querySelector('[role="dialog"] button[aria-label="Close navigation menu"]') !== null`,
        );
        if (opened) break;
        await sleep(100);
      }
    }
    await sleep(180);
    await screenshot("mobile-navigation.png");
    const activeInsideDialog = await evalJs(
      `Boolean(document.activeElement && document.activeElement.closest('[role="dialog"]'))`,
    );
    await cdpSend("Input.dispatchKeyEvent", {
      type: "keyDown",
      key: "Escape",
      code: "Escape",
      windowsVirtualKeyCode: 27,
    });
    await cdpSend("Input.dispatchKeyEvent", {
      type: "keyUp",
      key: "Escape",
      code: "Escape",
      windowsVirtualKeyCode: 27,
    });
    await sleep(200);
    report.accessibility.mobileDrawerEscape = {
      activeInsideDialog,
      dialogClosedAfterEsc: await evalJs(`document.querySelector('[role="dialog"]') === null`),
      focusRestoredToTrigger: await evalJs(
        `document.activeElement?.getAttribute('aria-label') === 'Open navigation menu'`,
      ),
    };

    // Skip link & Reduced motion
    await setViewport(1440, 900, false);
    await cdpSend("Emulation.setEmulatedMedia", {
      features: [
        { name: "prefers-color-scheme", value: "light" },
        { name: "prefers-reduced-motion", value: "reduce" },
      ],
    });
    const reducedTransitionDur = await evalJs(
      `getComputedStyle(document.querySelector('aside')).transitionDuration`,
    );
    await reloadPage();
    await waitText("5/5 foundation checks ready");
    await sleep(120);
    await cdpSend("Input.dispatchKeyEvent", { type: "keyDown", key: "Tab", code: "Tab", windowsVirtualKeyCode: 9 });
    await cdpSend("Input.dispatchKeyEvent", { type: "keyUp", key: "Tab", code: "Tab", windowsVirtualKeyCode: 9 });
    const skipLinkFocused = await evalJs(`document.activeElement?.textContent === 'Skip to main content'`);
    await cdpSend("Input.dispatchKeyEvent", {
      type: "keyDown",
      key: "Enter",
      code: "Enter",
      windowsVirtualKeyCode: 13,
    });
    await cdpSend("Input.dispatchKeyEvent", {
      type: "keyUp",
      key: "Enter",
      code: "Enter",
      windowsVirtualKeyCode: 13,
    });
    await sleep(80);
    report.accessibility.keyboardAndMotion = {
      reducedTransitionDur,
      skipLinkFocused,
      skippedToMain: await evalJs(`document.activeElement?.id === 'main-content'`),
    };

    // Real Backend Stopped -> Stale Historical -> Cold Disconnected -> Real Restart Recovery
    await stopProcess(backend.proc);
    fs.closeSync(backend.logFd);
    backend = null;

    await evalJs(`document.querySelector('button[aria-label="Refresh backend status"]').click()`);
    await waitText("Showing historical values");
    await sleep(200);
    report.scenarios.realStopWhileLoaded = {
      hasHistorical: await evalJs("document.body.innerText.includes('Connected (historical)')"),
      noMisleadingStaleRequestId: await evalJs("!document.body.innerText.includes('Request ID: req_')"),
    };
    await screenshot("stale-information.png");

    await reloadPage();
    await waitText("Local backend unreachable via development proxy");
    await sleep(200);
    report.scenarios.realProxyDownCold = true;
    await screenshot("backend-disconnected.png");

    backend = startBackend({
      backendPy,
      workspaceDir: wsReady,
      ready: true,
      logPath: path.join(tmpBase, "backend2.log"),
    });
    await waitForHttp(`http://127.0.0.1:${String(BACKEND_PORT)}/api/v1/health`);
    await evalJs(`
      Array.from(document.querySelectorAll('button')).find(b => b.textContent && b.textContent.includes('Retry check')).click()
    `);
    await waitText("5/5 foundation checks ready");
    report.scenarios.realRecoveryAfterRestart = true;
    await stopProcess(backend.proc);
    fs.closeSync(backend.logFd);
    backend = null;

    // Real uninitialized backend HTTP 503
    backend = startBackend({
      backendPy,
      workspaceDir: wsNotReady,
      ready: false,
      logPath: path.join(tmpBase, "backend503.log"),
    });
    await waitForHttp(`http://127.0.0.1:${String(BACKEND_PORT)}/api/v1/health`);
    await reloadPage();
    await waitText("API Connected · Not Ready");
    await sleep(200);
    report.scenarios.realNotReady503 = await evalJs(
      "document.body.innerText.includes('2/5 foundation checks ready')",
    );
    await screenshot("backend-not-ready.png");

    // Simulated HTTP 500, partial failure, and unexpected HTML via CDP Fetch interception
    // Note: req_sim500browser and req_simpartial500 are synthetic test-fixture IDs only.
    await cdpSend("Fetch.enable", { patterns: [{ urlPattern: "*/api/v1/*" }] });
    let interceptMode = "http500";
    cdp.on("Fetch.requestPaused", async (params, sid) => {
      if (sid !== sessionId) return;
      try {
        if (interceptMode === "http500") {
          await cdpSend("Fetch.fulfillRequest", {
            requestId: params.requestId,
            responseCode: 500,
            responseHeaders: [
              { name: "Content-Type", value: "application/json" },
              { name: "X-Request-ID", value: "req_sim500browser" },
            ],
            body: Buffer.from(
              JSON.stringify({
                error: {
                  code: "INTERNAL_ERROR",
                  message: "Simulated backend failure for audit.",
                  request_id: "req_sim500browser",
                },
              }),
            ).toString("base64"),
          });
        } else if (interceptMode === "partial" && !params.request.url.endsWith("/api/v1/health/ready")) {
          await cdpSend("Fetch.continueRequest", { requestId: params.requestId });
        } else if (interceptMode === "partial") {
          await cdpSend("Fetch.fulfillRequest", {
            requestId: params.requestId,
            responseCode: 500,
            responseHeaders: [
              { name: "Content-Type", value: "application/json" },
              { name: "X-Request-ID", value: "req_simpartial500" },
            ],
            body: Buffer.from(
              JSON.stringify({
                error: {
                  code: "INTERNAL_ERROR",
                  message: "Readiness store failed.",
                  request_id: "req_simpartial500",
                },
              }),
            ).toString("base64"),
          });
        } else {
          await cdpSend("Fetch.fulfillRequest", {
            requestId: params.requestId,
            responseCode: 200,
            responseHeaders: [{ name: "Content-Type", value: "text/html" }],
            body: Buffer.from("<html><body>Unexpected Gateway HTML</body></html>").toString("base64"),
          });
        }
      } catch {
        // Ignore invalidated interception ids during reload/disable.
      }
    });

    await reloadPage();
    await waitText("Local backend returned a server error");
    report.scenarios.simulatedHttp500 = await evalJs("document.body.innerText.includes('req_sim500browser')");

    interceptMode = "partial";
    await reloadPage();
    await waitText("Partial backend information");
    report.scenarios.simulatedPartialFailure = await evalJs(
      "document.body.innerText.includes('API Connected · Partial') && document.body.innerText.includes('req_simpartial500')",
    );

    interceptMode = "badHtml";
    await reloadPage();
    await waitText("Unexpected backend response");
    report.scenarios.simulatedHtmlResponse = {
      safeBannerShown: true,
      noRawHtmlTagLeaked: await evalJs("!document.body.innerText.includes('<html>')"),
    };
    await cdpSend("Fetch.disable");

    if (report.contrast.light?.h1 && report.contrast.light?.surface) {
      report.contrast.lightH1OnSurface = contrastRatio(
        parseRgb(report.contrast.light.h1),
        parseRgb(report.contrast.light.surface),
      );
      report.contrast.lightSubOnSurface = contrastRatio(
        parseRgb(report.contrast.light.sub),
        parseRgb(report.contrast.light.surface),
      );
    }
    if (report.contrast.dark?.h1 && report.contrast.dark?.surface) {
      report.contrast.darkH1OnSurface = contrastRatio(
        parseRgb(report.contrast.dark.h1),
        parseRgb(report.contrast.dark.surface),
      );
      report.contrast.darkSubOnSurface = contrastRatio(
        parseRgb(report.contrast.dark.sub),
        parseRgb(report.contrast.dark.surface),
      );
    }

    console.log(JSON.stringify(report, null, 2));
  } finally {
    if (cdp) {
      try {
        await cdp.close();
      } catch {
        // ignore
      }
    }
    if (chrome?.chromeProc) {
      await stopProcess(chrome.chromeProc);
    }
    if (vite) {
      await stopProcess(vite.proc);
      fs.closeSync(vite.logFd);
    }
    if (backend) {
      await stopProcess(backend.proc);
      fs.closeSync(backend.logFd);
    }
    await sleep(300);
    fs.rmSync(tmpBase, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error("BROWSER_VERIFY_FAILED:", err);
  process.exit(1);
});
