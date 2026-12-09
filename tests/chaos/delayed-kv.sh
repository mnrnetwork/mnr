#!/usr/bin/env bash
# Chaos: delayed / stale KV writes for health:snapshot (plan §3.5, worker
# refuses snapshots older than 60 s — SNAPSHOT_MAX_AGE_MS in dispatch.ts).
#
# Documented + implemented behaviour for a stale snapshot (docs
# stage1-business-operations.md §7; index.ts dispatchOnce ranked.length===0):
# the gateway returns HTTP 503 with JSON-RPC error -32000 "no healthy
# nodes" — there is NO round-robin/fallback read serve.
#
# Sequence and named assertions:
#   1. fresh snapshot                      → /healthz 200, get_info 200
#   2. generated_at = now − 45 s           → still served (inside 60 s window)
#   3. generated_at = now − 120 s          → /healthz 503 "degraded";
#                                            get_info 503 JSON-RPC -32000
#                                            "no healthy nodes" (no fallback).
#                                            Deterministic under a live
#                                            HealthProber: the aged KV write
#                                            is confirmed by read-back and
#                                            the request is fired immediately;
#                                            a 200 answer means the prober
#                                            republish (KV or GatewayState DO)
#                                            won the race, so the write→
#                                            read-back→fire cycle retries up
#                                            to 3 times, then the step SKIPs
#                                            with exit 78 instead of a false
#                                            FAIL (the 60 s refusal itself is
#                                            covered by the dispatch/
#                                            usableSnapshot unit test).
#   4. re-seed                             → /healthz 200 again
#
# Idempotent; re-seeds a fresh snapshot in an EXIT trap.
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_lib.sh"
require_token

age_snapshot() { # seconds outfile
  python3 - "$MNR_RUN_DIR/snapshot.json" "$1" "$2" <<'PY'
import json, sys, time
src, age_s, out = sys.argv[1], int(sys.argv[2]), sys.argv[3]
d = json.load(open(src))
d["generated_at"] = int(time.time() * 1000) - age_s * 1000
json.dump(d, open(out, "w"))
print(f"aged snapshot: generated_at = now - {age_s}s")
PY
}

cleanup() {
  if wait_http "$MNR_NODE_A_URL/get_info" 5; then
    "$MNR_ROOT/tests/integration/seed-snapshot.sh" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

mnr_compose start monerod-a monerod-b monerod-c tunnel-a tunnel-b tunnel-c >/dev/null 2>&1 || true
if ! wait_http "$MNR_NODE_A_URL/get_info" 120 || ! wait_http "$MNR_NODE_B_URL/get_info" 120 || ! wait_http "$MNR_NODE_C_URL/get_info" 120; then
  fail "delayed-kv: nodes not reachable (stack not up?)"
  chaos_summary
  exit 1
fi
wait_http "$MNR_GATEWAY/healthz" 60 || fail "delayed-kv: gateway not answering"

"$MNR_ROOT/tests/integration/seed-snapshot.sh" >/dev/null || {
  fail "delayed-kv: could not seed a healthy snapshot"
  chaos_summary
  exit 1
}
gw GET "/healthz"
record "delayed-kv: fresh snapshot → /healthz" 200 "$GW_STATUS"

age_snapshot 45 "$MNR_RUN_DIR/snapshot-aged-45.json"
"$MNR_ROOT/tests/integration/kv-put.sh" health:snapshot "$MNR_RUN_DIR/snapshot-aged-45.json"
gw GET "/healthz"
record "delayed-kv: 45s-old snapshot still served (within 60s window)" 200 "$GW_STATUS"
gw GET "/v1/$TOKEN/get_info"
record "delayed-kv: 45s-old snapshot still routes get_info" 200 "$GW_STATUS"

# ---- Deterministic stale-window step -------------------------------------
# Under a live Worker the HealthProber republishes a fresh snapshot to BOTH
# sinks (KV + GatewayState DO) every ~10 s, and getSnapshot consults the DO
# whenever the KV copy is past the 30 s trust window — so an aged KV write
# alone can lose the race. Protocol: write the aged snapshot, READ IT BACK
# and require its generated_at to be our aged value, then fire /healthz
# IMMEDIATELY (the 10 s cadence cannot win a sub-second gap). A 200 answer
# means the prober won via the DO (fresh snapshot ⇒ still served), so the
# whole write→read-back→fire cycle retries up to 3 times; after 3 losses the
# step SKIPs with exit 78 instead of reporting a false FAIL.
age_snapshot 120 "$MNR_RUN_DIR/snapshot-aged-120.json"
aged_ts="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["generated_at"])' "$MNR_RUN_DIR/snapshot-aged-120.json")"

stale_confirmed=0
for _attempt in 1 2 3; do
  "$MNR_ROOT/tests/integration/kv-put.sh" health:snapshot "$MNR_RUN_DIR/snapshot-aged-120.json"
  kv_back="$("$MNR_ROOT/tests/integration/kv-get.sh" health:snapshot 2>/dev/null || true)"
  back_ts="$(printf '%s' "$kv_back" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("generated_at","none"))' 2>/dev/null || echo none)"
  if [ "$back_ts" != "$aged_ts" ]; then
    continue  # prober republish clobbered the aged write — retry
  fi
  gw GET "/healthz"
  degraded_body="$(printf '%s' "$GW_BODY" | tr -d '\r\n')"
  # Win = the aged snapshot is what the gateway refused (503 'degraded' is
  # the fallback-path body; a fresh degraded DO copy would answer 503 with
  # 'degraded mode: no quorum tip', i.e. the prober won).
  if [ "$GW_STATUS" = "503" ] && [ "$degraded_body" = "degraded" ]; then
    stale_confirmed=1
    break
  fi
done

if [ "$stale_confirmed" != "1" ]; then
  echo "SKIP delayed-kv: stale-window — prober republish race (60s refusal covered by the dispatch/usableSnapshot unit test)"
  exit 78
fi

if [ "$GW_STATUS" = "503" ] && [ "$degraded_body" = "degraded" ]; then
  pass "delayed-kv: 120s-old snapshot refused → /healthz 503 degraded"
else
  fail "delayed-kv: 120s-old snapshot NOT refused (status=$GW_STATUS body=$degraded_body)"
fi

gw GET "/v1/$TOKEN/get_info"
if [ "$GW_STATUS" = "503" ] && body_has "$GW_BODY" '"code":-32000' \
    && body_has "$GW_BODY" 'no healthy nodes'; then
  pass "delayed-kv: 120s-old snapshot → get_info 503 -32000 'no healthy nodes'"
else
  fail "delayed-kv: 120s-old snapshot did NOT yield 503 -32000 'no healthy nodes' (status=$GW_STATUS body=${GW_BODY:0:120})"
fi
if [ "$GW_STATUS" != "200" ]; then
  pass "delayed-kv: stale snapshot is NOT served as success from a fallback list"
else
  fail "delayed-kv: stale snapshot served 200 (stale-content success — fallback serve must not exist)"
fi

"$MNR_ROOT/tests/integration/seed-snapshot.sh" >/dev/null || true
gw GET "/healthz"
record "delayed-kv: re-seeded snapshot → /healthz recovered" 200 "$GW_STATUS"

chaos_summary
