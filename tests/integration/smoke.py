#!/usr/bin/env python3
"""Integration smoke suite for the Stage 1 gateway (plan §8).

Runs against the Worker under `wrangler dev` (miniflare) and the 3-node
mesh (live stagenet) or the recorded-fixture nodes. Every assertion prints
`PASS smoke:<name>` / `FAIL smoke:<name>`; an observation that live mode
fundamentally cannot make (header allow-list) prints `SKIP <name>` and is
counted in a separate skipped counter, never in the passed counter. The run
ends with a measured summary (passed/total + skipped).

Environment:
  MNR_GATEWAY       default http://127.0.0.1:8787
  MNR_TOKEN         test token; else read from $MNR_TOKEN_FILE
  MNR_MODE          live | fixture   (default live)
  MNR_FIXTURE_LOG   JSONL header log written by fixture-node.mjs (fixture mode)
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

GATEWAY = os.environ.get("MNR_GATEWAY", "http://127.0.0.1:8787").rstrip("/")
MODE = os.environ.get("MNR_MODE", "live")
RUN_DIR = Path(os.environ.get("MNR_RUN_DIR", str(Path(__file__).resolve().parents[1] / ".run")))
FIXTURE_LOG = Path(os.environ.get("MNR_FIXTURE_LOG", str(RUN_DIR / "fixture-headers.jsonl")))

results: list[tuple[str, bool, str]] = []
skipped: list[tuple[str, str]] = []


def token() -> str:
    tok = os.environ.get("MNR_TOKEN")
    if tok:
        return tok
    f = RUN_DIR / "token"
    if f.is_file():
        return f.read_text().strip()
    raise SystemExit("no test token: run tests/integration/seed-token.sh")


def call(method: str, url: str, body: dict | None = None, headers: dict | None = None,
         timeout: float = 15.0):
    data = json.dumps(body).encode() if body is not None else None
    hdrs = {"content-type": "application/json"} if body is not None else {}
    hdrs.update(headers or {})
    req = urllib.request.Request(url, data=data, method=method, headers=hdrs)
    started = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode()
            status = resp.status
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
    except urllib.error.HTTPError as err:  # noqa: PERF203
        raw = err.read().decode()
        status = err.code
        resp_headers = {k.lower(): v for k, v in err.headers.items()}
    except Exception as exc:  # noqa: BLE001
        return None, {}, {"transport_error": str(exc)}, (time.monotonic() - started) * 1000
    try:
        parsed = json.loads(raw) if raw else {}
    except json.JSONDecodeError:
        parsed = {"_raw": raw}
    return status, resp_headers, parsed, (time.monotonic() - started) * 1000


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, ok, detail))
    print(f"{'PASS' if ok else 'FAIL'} smoke:{name}" + (f" — {detail}" if detail else ""))


def skip(name: str, detail: str = "") -> None:
    """Classify an observation that cannot be made in this mode as SKIP.

    Skips never enter `results`, so they never count toward passed/total and
    never flip the exit code — a genuine skip still exits 0 (fact #3119 gap 4).
    """
    skipped.append((name, detail))
    print(f"SKIP {name}" + (f" — {detail}" if detail else ""))


def err_code(body: dict) -> int | None:
    return (body or {}).get("error", {}).get("code")


def main() -> int:
    tok = token()
    base = f"{GATEWAY}/v1/{tok}"

    # 1. Auth + legacy get_info
    status, hdrs, body, ms = call("GET", f"{base}/get_info")
    ok = status == 200 and (body.get("status") or body.get("result", {}).get("status")) == "OK"
    check("auth+legacy-get_info", ok, f"status={status} elapsed={ms:.0f}ms")

    # 2. Unauthenticated / malformed token rejected
    status, _, body, _ = call("GET", f"{GATEWAY}/v1/sub_{'1' * 50}/get_info")
    check("auth-reject", status == 401 and err_code(body) == -32001, f"status={status} code={err_code(body)}")

    # 3. JSON-RPC get_info
    status, _, body, _ = call(
        "POST", f"{base}/json_rpc", {"jsonrpc": "2.0", "id": "0", "method": "get_info"}
    )
    check(
        "jsonrpc-get_info",
        status == 200 and body.get("result", {}).get("status") == "OK",
        f"status={status}",
    )

    # 4. DENY: legacy admin method → 403 -32601
    status, _, body, _ = call("GET", f"{base}/stop_daemon")
    check("deny-legacy-admin", status == 403 and err_code(body) == -32601, f"status={status} code={err_code(body)}")

    # 5. DENY: JSON-RPC admin method → 200 -32601 (monerod-shaped)
    status, _, body, _ = call(
        "POST", f"{base}/json_rpc", {"jsonrpc": "2.0", "id": "0", "method": "flush_txpool"}
    )
    check("deny-jsonrpc-admin", status == 200 and err_code(body) == -32601, f"status={status} code={err_code(body)}")

    # 6. Wallet-RPC is out of scope → -32601 + wallet hint
    status, _, body, _ = call(
        "POST", f"{base}/json_rpc", {"jsonrpc": "2.0", "id": "0", "method": "check_tx_key"}
    )
    hint = str((body or {}).get("error", {}).get("data", {}).get("hint", ""))
    check(
        "wallet-rpc-denied",
        status == 200 and err_code(body) == -32601 and "wallet" in hint.lower(),
        f"status={status} code={err_code(body)}",
    )

    # 7. IMMUTABLE cache (needs a published snapshot): 2nd get_block is a hit
    block_body = {
        "jsonrpc": "2.0",
        "id": "0",
        "method": "get_block",
        "params": {"height": 1},
    }
    status1, headers1, body1, _ = call("POST", f"{base}/json_rpc", block_body)
    time.sleep(0.7)  # let the waitUntil cache write land
    status2, headers2, body2, _ = call("POST", f"{base}/json_rpc", block_body)
    first_ok = status1 == 200 and (body1.get("result") or {}).get("block_header") is not None
    check(
        "immutable-cache-hit",
        first_ok and headers2.get("mnr-cache") == "hit",
        f"first={status1} second={status2} mnr-cache={headers2.get('mnr-cache')} "
        f"mnr-upstream={headers1.get('mnr-upstream')}",
    )

    # 8. Quorum annotation on a dispatched read
    check(
        "quorum-annotation",
        headers1.get("mnr-upstream") in {"a", "b", "c"} and headers1.get("mnr-verify") == "none",
        f"mnr-upstream={headers1.get('mnr-upstream')} mnr-verify={headers1.get('mnr-verify')}",
    )

    # 9. Header allow-list observed by the fixture nodes (fixture mode only).
    #    The Worker dispatches BOTH /json_rpc and every legacy method as a POST
    #    (index.ts:297,302,378-385), so filtering the log on "json_rpc" in the
    #    kind only ever inspected the JSON-RPC leg and never the legacy one
    #    (fact #2666). Inspect every outbound POST record instead.
    if MODE == "fixture":
        forbidden = {"x-forwarded-for", "cf-connecting-ip", "x-real-ip", "authorization", "cookie"}
        records: list[dict] = []
        if FIXTURE_LOG.is_file():
            for line in FIXTURE_LOG.read_text().splitlines():
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                records.append(rec)
        posts = [r for r in records if str(r.get("kind", "")).startswith("POST ")]
        rpc_posts = [r for r in posts if "json_rpc" in r.get("kind", "")]
        legacy_posts = [r for r in posts if "json_rpc" not in r.get("kind", "")]
        leaks = {}
        for rec in posts:
            hdrs = rec.get("headers", {}) or {}
            bad = sorted(h for h in forbidden if h in hdrs)
            if bad:
                leaks[f"{rec.get('kind')}: {bad}"] = True
        leaked = sorted(leaks)
        last = posts[-1]["headers"] if posts else {}
        ua_bad = [
            f"{rec.get('kind')}: {rec.get('headers', {}).get('user-agent')}"
            for rec in posts
            if not str((rec.get("headers") or {}).get("user-agent", "")).startswith("mnr-gateway-edge/")
        ]
        ua_ok = bool(posts) and not ua_bad
        check(
            "header-allowlist-observed",
            bool(rpc_posts) and bool(legacy_posts) and not leaked and ua_ok,
            f"requests={len(posts)} (json_rpc={len(rpc_posts)} legacy={len(legacy_posts)}) "
            f"leaked={leaked} bad_ua={ua_bad[:3]} ua={last.get('user-agent')}",
        )
    else:
        # Live monerod never echoes the Worker's request headers back, so the
        # allow-list is unobservable here. It was previously recorded as
        # check(..., True, ...) — a PASS the live mode never earned (fact
        # #3119 gap 4). Classify it as SKIP instead; fixture mode above
        # remains the real gate for the header allow-list.
        skip("header-allowlist-observed", "live mode cannot observe outbound headers")

    # 10. Two-layer rate limit: free tier burst → 429 + JSON-RPC -32005
    codes = []
    for _ in range(40):
        status, _, body, _ = call("GET", f"{base}/get_info", timeout=5)
        codes.append((status, err_code(body)))
    rate_limited = [c for c in codes if c[0] == 429]
    check(
        "rate-limit-burst",
        bool(rate_limited) and all(c[1] == -32005 for c in rate_limited),
        f"429s={len(rate_limited)}/40 codes={sorted({c[1] for c in rate_limited})}",
    )

    # 11. Health endpoint answers (200 healthy / 503 degraded are both valid)
    status, _, body, _ = call("GET", f"{GATEWAY}/healthz", timeout=5)
    check("healthz", status in (200, 503), f"status={status}")

    passed = sum(1 for _, ok, _ in results if ok)
    total = len(results)
    print(
        f"smoke summary: {passed}/{total} assertions passed, "
        f"{len(skipped)} skipped (mode={MODE})"
    )
    if passed != total:
        for name, ok, detail in results:
            if not ok:
                print(f"  failed: {name} — {detail}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
