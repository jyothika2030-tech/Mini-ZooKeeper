"""
Step 10: HTTP Web Server & Dashboard (`web_server.py`)
----------------------------------------------------
Provides a zero-dependency standard-library HTTP server (`ThreadingHTTPServer`)
so the Distributed Lock Service (Mini ZooKeeper) can run as a long-lived
Web Service (e.g. on Render, listening on `0.0.0.0:$PORT`) with health checks,
JSON API endpoints, and an interactive web dashboard.
"""

from __future__ import annotations

from contextlib import redirect_stdout
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import html
import io
import json
import os
import threading
from typing import Any, Callable
from urllib.parse import urlparse

from config import DEFAULT_CONFIG, LockServiceConfig
from exceptions import LockAcquisitionError
from lock_manager import get_lock_manager, lock, unlock
from resource_store import (
    ensure_shared_store,
    read_operation_history,
    read_shared_state,
    reset_shared_store,
)
from utils import ensure_directories


_DEMO_EXECUTION_LOCK = threading.Lock()


def _read_recent_log_lines(config: LockServiceConfig, limit: int = 80) -> list[str]:
    if not config.service_log_file.exists():
        return []
    try:
        lines = config.service_log_file.read_text(encoding="utf-8").splitlines()
        return lines[-limit:]
    except OSError:
        return []


def _get_active_locks_snapshot(config: LockServiceConfig) -> list[dict[str, Any]]:
    manager = get_lock_manager(config)
    locks: list[dict[str, Any]] = []
    if not config.locks_dir.exists():
        return locks

    for lock_file in sorted(config.locks_dir.glob("*.lock")):
        resource_name = lock_file.stem
        locked = manager.is_locked(resource_name)
        meta = manager.get_lock_owner(resource_name) if locked else None
        locks.append(
            {
                "resource_name": resource_name,
                "lock_file": lock_file.name,
                "is_locked": locked,
                "owner": meta,
            }
        )
    return locks


def build_status_payload(config: LockServiceConfig = DEFAULT_CONFIG) -> dict[str, Any]:
    """Collect current shared resource state, lock status, CSV history, and logs."""
    ensure_directories(config)
    ensure_shared_store(config=config)
    return {
        "service": "mini-zookeeper",
        "status": "ok",
        "shared_state": read_shared_state(config),
        "active_locks": _get_active_locks_snapshot(config),
        "operations": read_operation_history(config),
        "recent_logs": _read_recent_log_lines(config),
    }


def _render_dashboard_html(payload: dict[str, Any]) -> str:
    state_json = html.escape(json.dumps(payload["shared_state"], indent=2))
    locks_json = html.escape(json.dumps(payload["active_locks"], indent=2))
    ops_rows = payload["operations"][-15:]
    logs_text = html.escape("\n".join(payload["recent_logs"]) or "(no log entries yet)")

    op_row_html = "".join(
        "<tr>"
        f"<td>{html.escape(r.get('timestamp_utc', ''))}</td>"
        f"<td>{html.escape(r.get('client_id', ''))}</td>"
        f"<td>{html.escape(r.get('pid', ''))}</td>"
        f"<td>{html.escape(r.get('resource_name', ''))}</td>"
        f"<td>{html.escape(r.get('counter_before', ''))} &rarr; {html.escape(r.get('counter_after', ''))}</td>"
        f"<td>{html.escape(r.get('notes', ''))}</td>"
        "</tr>"
        for r in reversed(ops_rows)
    ) or '<tr><td colspan="6">No critical-section updates recorded yet.</td></tr>'

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Mini ZooKeeper — Distributed Lock Service</title>
  <style>
    :root {{
      --bg: #0f172a;
      --card: #1e293b;
      --border: #334155;
      --text: #e2e8f0;
      --muted: #94a3b8;
      --accent: #38bdf8;
      --ok: #22c55e;
      --warn: #f59e0b;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.5;
      padding: 24px;
    }}
    .container {{ max-width: 1120px; margin: 0 auto; }}
    header {{
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 12px;
      margin-bottom: 20px;
    }}
    h1 {{ margin: 0; font-size: 1.5rem; }}
    .badge {{
      display: inline-block;
      padding: 4px 10px;
      border-radius: 999px;
      background: rgba(34, 197, 94, 0.15);
      color: var(--ok);
      border: 1px solid rgba(34, 197, 94, 0.35);
      font-size: 0.85rem;
      font-weight: 600;
    }}
    .grid {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(320px, 1fr));
      gap: 16px;
      margin-bottom: 16px;
    }}
    .card {{
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 16px;
      margin-bottom: 16px;
    }}
    .card h2 {{ margin-top: 0; font-size: 1.05rem; color: var(--accent); }}
    pre {{
      background: #0b1120;
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 12px;
      overflow-x: auto;
      font-size: 0.84rem;
      max-height: 280px;
    }}
    .controls {{ display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 12px; }}
    button {{
      background: var(--accent);
      color: #0f172a;
      border: none;
      border-radius: 6px;
      padding: 8px 12px;
      font-weight: 600;
      cursor: pointer;
    }}
    button.secondary {{ background: #334155; color: var(--text); }}
    button.warn {{ background: var(--warn); color: #0f172a; }}
    input {{
      background: #0b1120;
      border: 1px solid var(--border);
      color: var(--text);
      border-radius: 6px;
      padding: 8px 10px;
    }}
    table {{ width: 100%; border-collapse: collapse; font-size: 0.85rem; }}
    th, td {{ text-align: left; padding: 8px; border-bottom: 1px solid var(--border); }}
    th {{ color: var(--muted); }}
    #action-output {{ min-height: 44px; }}
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div>
        <h1>Mini ZooKeeper — Distributed Lock Service</h1>
        <div style="color: var(--muted); font-size: 0.9rem;">
          OS-level file locking, multiprocessing coordination, JSON state &amp; CSV audit trail
        </div>
      </div>
      <span class="badge">Web Service Running</span>
    </header>

    <div class="card">
      <h2>Run Demonstrations &amp; Lock Controls</h2>
      <div class="controls">
        <button onclick="runDemo('all')">Run All Demos</button>
        <button class="secondary" onclick="runDemo('mutex')">Demo 1: Mutual Exclusion</button>
        <button class="secondary" onclick="runDemo('timeout')">Demo 2: Timeout</button>
        <button class="secondary" onclick="runDemo('invalid-unlock')">Demo 3: Invalid Unlock</button>
        <button class="secondary" onclick="runDemo('crash')">Demo 4: Crash Recovery</button>
        <button class="warn" onclick="resetStore()">Reset Store</button>
      </div>
      <div class="controls">
        <input id="res-name" value="shared_inventory" placeholder="Resource name" />
        <input id="client-id" value="Web-Client-1" placeholder="Client ID" />
        <input id="timeout-sec" type="number" step="0.1" value="1.0" style="width: 95px;" />
        <button onclick="lockOp('lock')">Acquire Lock</button>
        <button class="secondary" onclick="lockOp('unlock')">Release Lock</button>
        <button class="secondary" onclick="location.reload()">Refresh</button>
      </div>
      <pre id="action-output">Ready. Use the buttons above or query /api/status, /health.</pre>
    </div>

    <div class="grid">
      <div class="card">
        <h2>Shared Resource State (JSON)</h2>
        <pre id="shared-state">{state_json}</pre>
      </div>
      <div class="card">
        <h2>Lock Files &amp; Active Ownership</h2>
        <pre id="active-locks">{locks_json}</pre>
      </div>
    </div>

    <div class="card">
      <h2>Recent Critical-Section Audit Log (CSV)</h2>
      <div style="overflow-x: auto;">
        <table>
          <thead>
            <tr>
              <th>Timestamp (UTC)</th>
              <th>Client</th>
              <th>PID</th>
              <th>Resource</th>
              <th>Counter</th>
              <th>Notes</th>
            </tr>
          </thead>
          <tbody>{op_row_html}</tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <h2>Service Log (logs/lock_service.log)</h2>
      <pre id="service-logs">{logs_text}</pre>
    </div>
  </div>

  <script>
    async function postJson(url, body) {{
      const out = document.getElementById('action-output');
      out.textContent = 'Running request...';
      const resp = await fetch(url, {{
        method: 'POST',
        headers: {{ 'Content-Type': 'application/json' }},
        body: JSON.stringify(body || {{}})
      }});
      const data = await resp.json();
      out.textContent = JSON.stringify(data, null, 2);
      if (data.status_snapshot) {{
        document.getElementById('shared-state').textContent =
          JSON.stringify(data.status_snapshot.shared_state, null, 2);
        document.getElementById('active-locks').textContent =
          JSON.stringify(data.status_snapshot.active_locks, null, 2);
        document.getElementById('service-logs').textContent =
          (data.status_snapshot.recent_logs || []).join('\\n');
      }}
    }}

    function runDemo(demo) {{
      postJson('/api/demos/run', {{ demo }});
    }}

    function resetStore() {{
      postJson('/api/reset', {{}});
    }}

    function lockOp(op) {{
      const resource_name = document.getElementById('res-name').value;
      const client_id = document.getElementById('client-id').value;
      const timeout = parseFloat(document.getElementById('timeout-sec').value || '1.0');
      postJson(op === 'lock' ? '/api/lock' : '/api/unlock', {{
        resource_name, client_id, timeout
      }});
    }}
  </script>
</body>
</html>"""


def create_http_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    config: LockServiceConfig = DEFAULT_CONFIG,
    demo_runner: Callable[[str, float, float, LockServiceConfig], None] | None = None,
) -> ThreadingHTTPServer:
    """Create a configured ThreadingHTTPServer for Mini ZooKeeper."""
    ensure_directories(config)
    ensure_shared_store(config=config)

    if demo_runner is None:
        from main import run_demos

        demo_runner = run_demos

    class MiniZooKeeperHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            # Keep server access logs concise on stdout.
            print(f"[HTTP] {self.address_string()} - {format % args}", flush=True)

        def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
            body = json.dumps(payload, indent=2).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _send_html(self, status_code: int, content: str) -> None:
            body = content.encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json_body(self) -> dict[str, Any]:
            length_hdr = self.headers.get("Content-Length", "0")
            try:
                length = int(length_hdr)
            except ValueError as exc:
                raise ValueError("Invalid Content-Length header.") from exc
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            try:
                data = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ValueError(f"Invalid JSON payload: {exc}") from exc
            if not isinstance(data, dict):
                raise ValueError("JSON request body must be an object.")
            return data

        def do_GET(self) -> None:  # noqa: N802
            path = urlparse(self.path).path
            if path in ("/health", "/healthz"):
                self._send_json(
                    HTTPStatus.OK,
                    {"status": "ok", "service": "mini-zookeeper"},
                )
                return

            if path == "/api/status":
                self._send_json(HTTPStatus.OK, build_status_payload(config))
                return

            if path == "/":
                payload = build_status_payload(config)
                self._send_html(HTTPStatus.OK, _render_dashboard_html(payload))
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown endpoint: {path}"})

        def do_POST(self) -> None:  # noqa: N802
            path = urlparse(self.path).path
            try:
                body = self._read_json_body()
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return

            if path == "/api/lock":
                resource_name = body.get("resource_name", config.default_resource_name)
                client_id = body.get("client_id", "")
                timeout = body.get("timeout", config.default_timeout)
                try:
                    res = lock(
                        resource_name=resource_name,
                        client_id=client_id,
                        timeout=timeout,
                        config=config,
                        verbose=True,
                    )
                except (LockAcquisitionError, TypeError, ValueError) as exc:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                    return

                code = HTTPStatus.OK if res.acquired else HTTPStatus.CONFLICT
                self._send_json(
                    code,
                    {
                        "success": res.success,
                        "status": res.status,
                        "resource_name": res.resource_name,
                        "client_id": res.client_id,
                        "wait_time": res.wait_time,
                        "message": res.message,
                        "status_snapshot": build_status_payload(config),
                    },
                )
                return

            if path == "/api/unlock":
                resource_name = body.get("resource_name", config.default_resource_name)
                client_id = body.get("client_id", "")
                res = unlock(
                    resource_name=resource_name,
                    client_id=client_id,
                    config=config,
                    raise_on_error=False,
                    verbose=True,
                )
                status_map = {
                    "RELEASED": HTTPStatus.OK,
                    "UNAUTHORIZED": HTTPStatus.FORBIDDEN,
                    "NOT_LOCKED": HTTPStatus.NOT_FOUND,
                    "ERROR": HTTPStatus.BAD_REQUEST,
                }
                self._send_json(
                    status_map.get(res.status, HTTPStatus.BAD_REQUEST),
                    {
                        "success": res.success,
                        "status": res.status,
                        "resource_name": res.resource_name,
                        "client_id": res.client_id,
                        "wait_time": res.wait_time,
                        "message": res.message,
                        "status_snapshot": build_status_payload(config),
                    },
                )
                return

            if path == "/api/reset":
                resource_name = body.get("resource_name")
                state = reset_shared_store(resource_name=resource_name, config=config)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "success": True,
                        "shared_state": state,
                        "status_snapshot": build_status_payload(config),
                    },
                )
                return

            if path == "/api/demos/run":
                demo = str(body.get("demo", "all"))
                if demo not in ("all", "mutex", "timeout", "invalid-unlock", "crash"):
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": f"Invalid demo '{demo}'."},
                    )
                    return

                timeout = float(body.get("timeout", 3.0))
                hold = float(body.get("hold", 0.5))
                buf = io.StringIO()
                with _DEMO_EXECUTION_LOCK:
                    with redirect_stdout(buf):
                        demo_runner(demo, timeout, hold, config)

                self._send_json(
                    HTTPStatus.OK,
                    {
                        "success": True,
                        "demo": demo,
                        "output": buf.getvalue(),
                        "status_snapshot": build_status_payload(config),
                    },
                )
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown endpoint: {path}"})

    class _ReusableThreadingHTTPServer(ThreadingHTTPServer):
        allow_reuse_address = True
        daemon_threads = True

    return _ReusableThreadingHTTPServer((host, port), MiniZooKeeperHandler)


def run_server(
    host: str | None = None,
    port: int | None = None,
    config: LockServiceConfig = DEFAULT_CONFIG,
) -> None:
    """Start the HTTP server and block until interrupted."""
    env_port = os.environ.get("PORT", "").strip()
    resolved_port = port if port is not None else (int(env_port) if env_port else 8000)
    resolved_host = host if host is not None else ("0.0.0.0" if env_port else "127.0.0.1")

    server = create_http_server(host=resolved_host, port=resolved_port, config=config)
    print(
        f"Mini ZooKeeper web server listening on http://{resolved_host}:{resolved_port}",
        flush=True,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down Mini ZooKeeper web server...", flush=True)
    finally:
        server.server_close()
