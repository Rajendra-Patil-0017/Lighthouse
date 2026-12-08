"""Live FastAPI + Vite dev proxy smoke test for Lighthouse Phase 1.

Starts one isolated Uvicorn FastAPI server against a temporary workspace and one
Vite dev server, verifies /api/v1/{health,health/ready,system/info} through the
Vite proxy, stops Uvicorn cleanly to confirm proxy 502 error classification, and
removes the temporary workspace before exiting.
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

NO_PROXY_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
BACKEND_PORT = int(os.environ.get("LIGHTHOUSE_BACKEND_PORT", "8000"))
FRONTEND_PORT = int(os.environ.get("LIGHTHOUSE_FRONTEND_PORT", "5173"))


def resolve_backend_python(repo_root: Path) -> Path:
    override = os.environ.get("LIGHTHOUSE_BACKEND_PYTHON")
    if override:
        return Path(override)
    for rel in (
        repo_root / "backend" / ".venv" / "Scripts" / "python.exe",
        repo_root / "backend" / ".venv" / "bin" / "python",
    ):
        if rel.is_file():
            return rel
    fallback = shutil.which("python3") or shutil.which("python")
    if fallback:
        return Path(fallback)
    raise RuntimeError("Could not locate Python interpreter for backend server.")


def ensure_port_free(host: str, port: int, name: str) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.5)
        if sock.connect_ex((host, port)) == 0:
            raise RuntimeError(
                f"Loopback port {host}:{port} needed for {name} is already occupied."
            )


def wait_http(url: str, timeout: float = 20.0) -> tuple[int, dict[str, str], str]:
    deadline = time.monotonic() + timeout
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with NO_PROXY_OPENER.open(url, timeout=2.0) as resp:
                body = resp.read().decode("utf-8", errors="replace")
                headers = {k.lower(): v for k, v in resp.headers.items()}
                return resp.status, headers, body
        except urllib.error.HTTPError as err:
            body = err.read().decode("utf-8", errors="replace")
            headers = {k.lower(): v for k, v in err.headers.items()}
            return err.code, headers, body
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            time.sleep(0.25)
    raise RuntimeError(f"Timed out waiting for {url}: {last_err}")


def stop_proc(proc: subprocess.Popen[bytes] | None) -> str:
    if proc is None or proc.poll() is not None:
        return "already_exited"
    proc.terminate()
    try:
        proc.wait(timeout=3)
        return "graceful_sigterm"
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=3)
        return "forced_kill"


def main() -> int:
    repo_root = Path(__file__).resolve().parents[2]
    frontend_dir = repo_root / "frontend"
    backend_dir = repo_root / "backend"
    backend_py = resolve_backend_python(repo_root)
    vite_js = frontend_dir / "node_modules" / "vite" / "bin" / "vite.js"
    node_exe = shutil.which("node") or "node"

    if not vite_js.is_file():
        raise RuntimeError(f"Missing Vite entrypoint at {vite_js}; run pnpm install first.")

    ensure_port_free("127.0.0.1", BACKEND_PORT, "FastAPI backend")
    ensure_port_free("127.0.0.1", FRONTEND_PORT, "Vite dev server")

    tmpdir = Path(tempfile.mkdtemp(prefix="lighthouse_smoke_"))
    ws_dir = tmpdir / "workspace"
    ws_dir.mkdir(parents=True, exist_ok=True)
    b_log = tmpdir / "backend.log"
    v_log = tmpdir / "vite.log"

    backend_proc: subprocess.Popen[bytes] | None = None
    vite_proc: subprocess.Popen[bytes] | None = None

    try:
        env_backend = os.environ.copy()
        env_backend["LIGHTHOUSE_WORKSPACE"] = str(ws_dir)
        with b_log.open("wb") as bf, v_log.open("wb") as vf:
            backend_proc = subprocess.Popen(
                [
                    str(backend_py),
                    "-m",
                    "uvicorn",
                    "lighthouse_engine.api.app:create_app",
                    "--factory",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(BACKEND_PORT),
                    "--no-access-log",
                ],
                cwd=str(backend_dir),
                env=env_backend,
                stdout=bf,
                stderr=subprocess.STDOUT,
            )

            vite_proc = subprocess.Popen(
                [
                    node_exe,
                    str(vite_js),
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(FRONTEND_PORT),
                    "--strictPort",
                ],
                cwd=str(frontend_dir),
                stdout=vf,
                stderr=subprocess.STDOUT,
            )

            b_status, b_headers, b_body = wait_http(
                f"http://127.0.0.1:{BACKEND_PORT}/api/v1/health", 20.0
            )
            print("DIRECT_BACKEND_HEALTH:", b_status, b_headers.get("x-request-id"), b_body, flush=True)
            assert b_status == 200

            v_status, _, v_html = wait_http(f"http://127.0.0.1:{FRONTEND_PORT}/", 20.0)
            print(
                "VITE_INDEX_HTML:",
                v_status,
                "has_root=",
                '<div id="root"></div>' in v_html,
                "has_title=",
                "Lighthouse" in v_html,
                flush=True,
            )
            assert v_status == 200 and '<div id="root"></div>' in v_html

            for ep in ("health", "health/ready", "system/info"):
                status, headers, body = wait_http(
                    f"http://127.0.0.1:{FRONTEND_PORT}/api/v1/{ep}", 10.0
                )
                parsed = json.loads(body)
                print(
                    f"PROXY_{ep}:",
                    status,
                    "x-request-id=",
                    headers.get("x-request-id"),
                    json.dumps(parsed, sort_keys=True),
                    flush=True,
                )
                assert status == 200

            b_stop_mode = stop_proc(backend_proc)
            time.sleep(0.3)
            disc_status, disc_headers, disc_body = wait_http(
                f"http://127.0.0.1:{FRONTEND_PORT}/api/v1/health", 5.0
            )
            print(
                "PROXY_AFTER_BACKEND_STOP:",
                disc_status,
                "stop_mode=",
                b_stop_mode,
                "x-lighthouse-proxy-error=",
                disc_headers.get("x-lighthouse-proxy-error"),
                "x-request-id=",
                disc_headers.get("x-request-id"),
                disc_body,
                flush=True,
            )
            assert disc_status == 502
            assert disc_headers.get("x-lighthouse-proxy-error") == "true"
            assert disc_headers.get("x-request-id") is None

            return 0
    finally:
        stop_proc(vite_proc)
        stop_proc(backend_proc)
        time.sleep(0.2)
        shutil.rmtree(tmpdir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
