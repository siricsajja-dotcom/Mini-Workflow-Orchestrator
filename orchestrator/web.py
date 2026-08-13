"""Minimal stdlib-only web server for watching a DAG execute live.

No external dependencies (no Flask) — just ``http.server`` — so the demo
runs with nothing but a Python 3.9+ interpreter. Serves:

  GET /                -> static/index.html  (the graph UI)
  GET /static/app.js    -> static/app.js
  GET /static/style.css -> static/style.css
  GET /api/state         -> current DAG state as JSON, polled by app.js

The DAG itself runs on a background thread via DAGExecutor(on_update=...),
which updates a thread-safe snapshot that the HTTP handler reads from.
"""
from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Optional

from .dag import DAG
from .executor import DAGExecutor

STATIC_DIR = Path(__file__).resolve().parent.parent / "static"


class _StateStore:
    """Thread-safe holder for the latest DAG snapshot (as a dict)."""

    def __init__(self):
        self._lock = threading.Lock()
        self._state: dict = {"name": "unstarted", "tasks": {}, "layers": []}

    def update(self, dag: DAG) -> None:
        with self._lock:
            self._state = dag.to_dict()

    def get(self) -> dict:
        with self._lock:
            return self._state


def make_handler(store: _StateStore):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):  # quiet down default stderr logging
            pass

        def _send(self, status: int, body: bytes, content_type: str):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/" or self.path == "/index.html":
                self._serve_file("index.html", "text/html; charset=utf-8")
            elif self.path == "/static/app.js":
                self._serve_file("app.js", "application/javascript; charset=utf-8")
            elif self.path == "/static/style.css":
                self._serve_file("style.css", "text/css; charset=utf-8")
            elif self.path == "/api/state":
                body = json.dumps(store.get()).encode("utf-8")
                self._send(200, body, "application/json")
            else:
                self._send(404, b"not found", "text/plain")

        def _serve_file(self, filename: str, content_type: str):
            path = STATIC_DIR / filename
            try:
                body = path.read_bytes()
            except FileNotFoundError:
                self._send(404, b"not found", "text/plain")
                return
            self._send(200, body, content_type)

    return Handler


def serve_dag(dag: DAG, host: str = "127.0.0.1", port: int = 8765,
              max_workers: int = 4, autorun: bool = True) -> None:
    """Start the HTTP server and (optionally) run the DAG on a background
    thread so the graph UI shows it executing live. Blocks serving
    forever; Ctrl-C to stop.
    """
    store = _StateStore()
    store.update(dag)  # initial pending snapshot so the UI has something to draw

    server = ThreadingHTTPServer((host, port), make_handler(store))
    print(f"DAG orchestrator UI: http://{host}:{port}  (Ctrl-C to stop)")

    if autorun:
        executor = DAGExecutor(dag, max_workers=max_workers, on_update=store.update)

        def run_in_background():
            result = executor.run()
            print("DAG finished. Summary:", result.summary())

        threading.Thread(target=run_in_background, daemon=True).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
