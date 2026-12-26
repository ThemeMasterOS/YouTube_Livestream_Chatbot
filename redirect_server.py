import os
import socket
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", 10000))

# Primary, then fallback
TARGETS = [
    os.environ.get("TARGET1", "http://217.154.36.84:8011"),
    os.environ.get("TARGET2", "http://142.248.80.97:6072"),
]

CHECK_TIMEOUT = float(os.environ.get("CHECK_TIMEOUT", "2.0"))  # seconds per target
CACHE_TTL     = float(os.environ.get("CACHE_TTL", "5.0"))      # seconds to reuse result

_cache = {"target": None, "expires": 0.0, "checked": False}


def _is_reachable(url: str, timeout: float = CHECK_TIMEOUT) -> bool:
    parsed = urlparse(url)
    host = parsed.hostname
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    if not host:
        return False
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def pick_target():
    now = time.monotonic()
    if _cache["checked"] and now < _cache["expires"]:
        return _cache["target"]

    chosen = None
    for url in TARGETS:
        if _is_reachable(url):
            chosen = url
            break

    _cache["target"] = chosen
    _cache["expires"] = now + CACHE_TTL
    _cache["checked"] = True
    return chosen


OFFLINE_HTML = b"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>The bot is offline</title>
  <style>
    body { font-family: system-ui, sans-serif; display: flex;
           align-items: center; justify-content: center;
           min-height: 100vh; margin: 0; background: #111; color: #eee; }
    .card { text-align: center; padding: 2rem 3rem; background: #1c1c1c;
            border-radius: 12px; box-shadow: 0 4px 24px rgba(0,0,0,.4); }
    h1 { margin: 0 0 .5rem; font-size: 1.5rem; }
    p  { margin: 0; color: #aaa; }
  </style>
</head>
<body>
  <div class="card">
    <h1>The bot is offline, come back later</h1>
    <p>Both servers are currently unreachable.</p>
  </div>
</body>
</html>
"""


class RedirectHandler(BaseHTTPRequestHandler):
    def _serve_offline(self):
        self.send_response(503)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(OFFLINE_HTML)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(OFFLINE_HTML)

    def _redirect(self, status):
        target = pick_target()
        if target is None:
            self._serve_offline()
            return
        location = target.rstrip("/") + self.path
        self.send_response(status)
        self.send_header("Location", location)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        self._redirect(302)

    def do_HEAD(self):
        self._redirect(302)

    def do_POST(self):
        self._redirect(307)


if __name__ == "__main__":
    server = ThreadingHTTPServer((HOST, PORT), RedirectHandler)
    print(f"Failover redirect server on port {PORT}")
    for i, t in enumerate(TARGETS, 1):
        print(f"  Target {i}: {t}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down.")
    finally:
        server.server_close()
