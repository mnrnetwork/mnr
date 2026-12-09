#!/usr/bin/env bash
# Chaos: stop the cloudflared stand-in for node-a (tunnel-a).
# The node itself is fine but unreachable through its tunnel — identical
# failure mode to a dead Cloudflare Tunnel. No client request may fail.
#
# Assertions printed: baseline 200, gateway stays 200 and leaves node-a,
# tunnel restored. Idempotent; restores the tunnel in an EXIT trap.
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_lib.sh"
require_token
# Perturbation is `docker compose stop tunnel-a`: without the stagenet
# project it would be a silent no-op, so refuse to run (exit 77) instead of
# asserting against an unperturbed stack.
require_docker_stack
trap restore_stack EXIT

chaos_start monerod-a tunnel-a >/dev/null 2>&1 || true
if ! wait_http "$MNR_NODE_A_URL/get_info" 120; then
  fail "stop-cloudflared: tunnel-a unreachable before the test (stack not up?)"
  chaos_summary
  exit 1
fi
# The node itself must still be healthy — this is a tunnel-only failure.
if wait_http "$MNR_NODE_A_DIRECT_URL/get_info" 30; then
  pass "stop-cloudflared: monerod-a itself is healthy (direct port 18081)"
else
  fail "stop-cloudflared: monerod-a direct port is not healthy"
fi

gw GET "/v1/$TOKEN/get_info"
record "stop-cloudflared: baseline get_info" 200 "$GW_STATUS"

chaos_stop tunnel-a >/dev/null 2>&1
if wait_unreachable "$MNR_NODE_A_URL/get_info" 30; then
  pass "stop-cloudflared: tunnel-a is down (node still up)"
else
  fail "stop-cloudflared: tunnel-a still forwards after stop"
fi

ok=0
last=""
for _ in 1 2 3; do
  gw GET "/v1/$TOKEN/get_info"
  up="$(header_value mnr-upstream)"
  fo="$(header_value mnr-failover)"
  last="status=$GW_STATUS upstream=${up:-?} failover=${fo:-none}"
  if [ "$GW_STATUS" = "200" ] && { [ "$fo" = "1" ] || [ "$up" != "a" ]; }; then
    ok=1
    break
  fi
  sleep 2
done
record_true "stop-cloudflared: 0 client errors, request served off a surviving node" "$ok" "$last"

chaos_start tunnel-a >/dev/null 2>&1
if wait_http "$MNR_NODE_A_URL/get_info" 60; then
  pass "stop-cloudflared: tunnel-a restored"
else
  fail "stop-cloudflared: tunnel-a did not come back"
fi

gw GET "/v1/$TOKEN/get_info"
record "stop-cloudflared: gateway healthy after restore" 200 "$GW_STATUS"

chaos_summary
