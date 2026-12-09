#!/usr/bin/env bash
# Chaos: Durable Object / isolate eviction (plan §7 M3).
#
# Local model: kill and restart the `wrangler dev` process. All in-memory
# isolates, the auth cache and live DO instances are lost; KV (and the DO
# SQLite persisted under tests/.run/wrangler-state) survive. The gateway must
# keep serving from the published KV health snapshot — i.e. no request may
# depend on warm DO state.
#
# Assertions: snapshot present before restart, worker answers /healthz after,
# get_info 200 with an upstream node id after. Idempotent.
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_lib.sh"
require_token
trap 'restore_stack' EXIT

mnr_compose start monerod-a monerod-b monerod-c tunnel-a tunnel-b tunnel-c >/dev/null 2>&1 || true
if ! wait_http "$MNR_NODE_A_URL/get_info" 120; then
  fail "do-eviction: nodes not reachable (stack not up?)"
  chaos_summary
  exit 1
fi
# Publish the KV snapshot BEFORE waiting on /healthz. The gateway answers 503
# while the snapshot is missing, stale or of an unknown version, so waiting
# first would fail this assertion whenever KV already holds a stale snapshot —
# independently of eviction behaviour. Seeding first makes the ordering
# deterministic; the assertion itself is unchanged.
"$MNR_ROOT/tests/integration/seed-snapshot.sh" >/dev/null || {
  fail "do-eviction: could not seed the KV snapshot"
  chaos_summary
  exit 1
}
wait_http "$MNR_GATEWAY/healthz" 120 || fail "do-eviction: gateway not answering before restart"

gw GET "/v1/$TOKEN/get_info"
record "do-eviction: baseline get_info" 200 "$GW_STATUS"

"$MNR_ROOT/tests/integration/restart-worker.sh" >/dev/null 2>&1 || {
  fail "do-eviction: worker failed to restart"
  chaos_summary
  exit 1
}

ok=0
for _ in $(seq 1 60); do
  if [ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "$MNR_GATEWAY/healthz" || true)" = "200" ]; then
    ok=1
    break
  fi
  sleep 1
done
record_true "do-eviction: gateway serves /healthz 200 after DO/isolate eviction (KV snapshot)" "$ok"

gw GET "/v1/$TOKEN/get_info"
up="$(header_value mnr-upstream)"
if [ "$GW_STATUS" = "200" ] && [ -n "$up" ]; then
  pass "do-eviction: get_info 200 with warm-less DO (upstream $up)"
else
  fail "do-eviction: get_info failed after eviction (status=$GW_STATUS upstream=${up:-?})"
fi

chaos_summary
