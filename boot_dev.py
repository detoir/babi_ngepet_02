"""
Pure-Python zero-dependency instant dev-server launcher for babi_ngepet_02.

Ensures port 3000 (or $PORT) binds within ~100ms even on a cold container start
before .venv is created, bootstraps .venv + python-requirements.txt in the background,
and seamlessly hands over the port via os.execv() to FastAPI/Uvicorn (main:app).
"""

import fcntl
import hashlib
import http.server
import json
import os
import signal
import socketserver
import subprocess
import sys
import threading
import time
import urllib.request

APP_DIR = os.path.dirname(os.path.abspath(__file__))
VENV_DIR = os.path.join(APP_DIR, ".venv")
VENV_PYTHON = os.path.join(VENV_DIR, "bin", "python")
VENV_PIP = os.path.join(VENV_DIR, "bin", "pip")
VENV_PIP3 = os.path.join(VENV_DIR, "bin", "pip3")
VENV_UVICORN = os.path.join(VENV_DIR, "bin", "uvicorn")
REQ_FILE = os.path.join(APP_DIR, "python-requirements.txt")
MARKER_FILE = os.path.join(VENV_DIR, ".deps_sha256")
LOCK_FILE = "/tmp/babi_ngepet_venv_setup.lock"

setup_state = {
    "status": "starting",
    "step": "initializing",
    "error": None,
}


def requirements_hash() -> str:
    try:
        with open(REQ_FILE, "rb") as f:
            return hashlib.sha256(f.read()).hexdigest()
    except OSError:
        return ""


def is_venv_ready() -> bool:
    if not (os.path.isfile(VENV_UVICORN) and os.access(VENV_UVICORN, os.X_OK)):
        return False
    if not (os.path.isfile(VENV_PYTHON) and os.access(VENV_PYTHON, os.X_OK)):
        return False
    expected = requirements_hash()
    if not expected:
        return True
    try:
        with open(MARKER_FILE, "r", encoding="utf-8") as f:
            return f.read().strip() == expected
    except OSError:
        return False


def ensure_venv() -> None:
    os.chdir(APP_DIR)
    with open(LOCK_FILE, "w", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        try:
            if is_venv_ready():
                setup_state["step"] = "ready"
                return

            if not os.path.exists(VENV_PYTHON):
                setup_state["step"] = "creating_venv"
                print("[BOOT] Creating Python virtual environment (.venv)...", flush=True)
                subprocess.check_call([sys.executable, "-m", "venv", "--without-pip", VENV_DIR])

            if not os.path.exists(VENV_PIP):
                setup_state["step"] = "bootstrapping_pip"
                print("[BOOT] Bootstrapping pip into .venv...", flush=True)
                get_pip_path = "/tmp/get-pip.py"
                if not os.path.exists(get_pip_path):
                    urllib.request.urlretrieve("https://bootstrap.pypa.io/get-pip.py", get_pip_path)
                subprocess.check_call([VENV_PYTHON, get_pip_path, "--no-warn-script-location", "-q"])

            setup_state["step"] = "installing_requirements"
            print("[BOOT] Installing python-requirements.txt into .venv...", flush=True)
            subprocess.check_call([VENV_PIP, "install", "--no-cache-dir", "-q", "-r", REQ_FILE])

            # Best-effort symlink pip/pip3 into /usr/local/bin when running with write permission
            for src, dst in ((VENV_PIP3, "/usr/local/bin/pip3"), (VENV_PIP, "/usr/local/bin/pip")):
                try:
                    if os.path.exists(src) and not os.path.exists(dst):
                        os.symlink(os.path.abspath(src), dst)
                except OSError:
                    pass

            # Ensure .venv is readable/executable across users (root vs appuser)
            try:
                subprocess.run(["chmod", "-R", "a+rX", VENV_DIR], check=False)
            except Exception:
                pass

            with open(MARKER_FILE, "w", encoding="utf-8") as f:
                f.write(requirements_hash())

            setup_state["step"] = "ready"
            print("[BOOT] Python environment ready.", flush=True)
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)


class ReusableThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    allow_reuse_address = True
    daemon_threads = True


class BootstrapHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def do_GET(self):
        payload = {
            "status": setup_state["status"],
            "bot": "babi_ngepet_01",
            "step": setup_state["step"],
            "error": setup_state["error"],
            "message": "Bootstrapping Python FastAPI supervisor...",
        }
        body = json.dumps(payload).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def exec_uvicorn(port: int) -> None:
    os.chdir(APP_DIR)
    args = [VENV_UVICORN, "main:app", "--host", "0.0.0.0", "--port", str(port)]
    print(f"[BOOT] Handing off to FastAPI/Uvicorn on 0.0.0.0:{port}", flush=True)
    os.execv(VENV_UVICORN, args)


def main() -> None:
    if "--setup-only" in sys.argv:
        ensure_venv()
        return

    port = int(os.getenv("PORT", "3000"))

    # Fast path: .venv already installed -> exec uvicorn immediately (<300ms)
    if is_venv_ready():
        exec_uvicorn(port)

    # Cold-start path: bind port immediately so health checks pass while .venv installs
    httpd = ReusableThreadingHTTPServer(("0.0.0.0", port), BootstrapHandler)

    def _shutdown_signal(sig, frame):
        threading.Thread(target=httpd.shutdown, daemon=True).start()
        sys.exit(0)

    signal.signal(signal.SIGTERM, _shutdown_signal)
    signal.signal(signal.SIGINT, _shutdown_signal)

    server_thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    server_thread.start()
    print(f"[BOOT] Listening on 0.0.0.0:{port} while bootstrapping Python .venv...", flush=True)

    last_err = None
    for attempt in (1, 2):
        try:
            ensure_venv()
            last_err = None
            break
        except Exception as exc:
            last_err = str(exc)
            setup_state["error"] = last_err
            print(f"[BOOT] Setup attempt {attempt} failed: {exc}", flush=True)
            if attempt == 1:
                time.sleep(3)

    if last_err is None and is_venv_ready():
        httpd.shutdown()
        httpd.server_close()
        exec_uvicorn(port)

    setup_state["status"] = "degraded"
    print(f"[BOOT] Keeping bootstrap HTTP server alive after setup failure: {last_err}", flush=True)
    while True:
        time.sleep(60)


if __name__ == "__main__":
    main()
