#!/usr/bin/env python3
"""mnr node-agent — plan §4: exposes /healthz for the HealthProber.

Checks monerod RPC liveness (get_info over loopback), disk free on the data
volume, and synchronization state. Loopback-only (bound by the unit); the
only way in is cloudflared behind a Cloudflare Access service token.

Stdlib only — no build deps, no third-party packages. Returns 200 when the
node is usable for the prober, 503 otherwise. Never rotates anything.
"""
import json
import shutil
import sys
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MONEROD_RPC = "http://127.0.0.1:18081/json_rpc"
DATA_DIR = "/var/lib/monero"
BIND = "127.0.0.1"
PORT = 18082
DISK_MIN_FREE_PCT = 10.0  # below this the node is not healthy for the mesh


def check_monerod():
    """(ok, detail) — get_info must answer and report synchronized."""
    req = urllib.request.Request(
        MONEROD_RPC,
        data=json.dumps({"jsonrpc": "2.0", "id": "0", "method": "get_info"}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=2) as r:  # 2s prober-style timeout
        payload = json.load(r)
    # monerod (even under --restricted-rpc) returns get_info FLAT under
    # "result" — height, target_height, status, synchronized, top_block_hash,
    # nettype, ... with NO nested "info" object. Reference capture:
    # tests/fixtures/stagenet/json_rpc/get_info.response.json
    result = payload.get("result")
    if not isinstance(result, dict):
        # JSON-RPC error object or a non-object result: same failure path as
        # monerod being down (the handler turns this into healthy=false).
        raise ValueError("get_info returned no result: %s" % json.dumps(payload)[:200])
    return True, {
        "height": result.get("height"),
        "synchronized": result.get("synchronized"),
        "status": result.get("status"),
    }


def handler(cls):
    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/healthz":
                self.send_error(404)
                return
            body, code = {}, 200
            try:
                ok, detail = check_monerod()
            except Exception as e:  # noqa: BLE001 — report, never crash
                ok, detail = False, {"error": str(e)}
            free_pct = None
            try:
                du = shutil.disk_usage(DATA_DIR)
                free_pct = du.free / du.total * 100.0
            except OSError as e:  # unreadable data dir: report, never crash
                detail["disk_error"] = str(e)
            body = {
                "monerod": ok,
                "monerod_detail": detail,
                "disk_free_pct": round(free_pct, 1) if free_pct is not None else None,
                "healthy": bool(
                    ok
                    and detail.get("synchronized")
                    and free_pct is not None
                    and free_pct >= DISK_MIN_FREE_PCT
                ),
            }
            code = 200 if body["healthy"] else 503
            raw = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, fmt, *args):  # no request logging (plan §3.6 spirit)
            pass

    return H


if __name__ == "__main__":
    ThreadingHTTPServer((BIND, PORT), handler(None)).serve_forever()