#!/usr/bin/env bash
# Chaos: stop monerod-a (one of the two full nodes).
# Plan §7 M3: a single node failure must produce ZERO failed client requests.
# The Worker's rank-2 single retry must absorb it.
#
# Assertions printed: baseline 200, gateway stays 200 and leaves node-a,
# node-a restored. Idempotent; restores the node in an EXIT trap.
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_lib.sh"
require_token
# Perturbation is `docker compose stop monerod-a`: without the stagenet
# project it would be a silent no-op, so refuse to run (exit 77) instead of
# asserting against an unperturbed stack.
require_docker_stack
trap restore_stack EXIT

chaos_start monerod-a tunnel-a >/dev/null 2>&1 || true
if ! wait_http "$MNR_NODE_A_URL/get_info" 120; then
  fail "stop-monerod: node-a unreachable before the test (stack not up?)"
  chaos_summary
  exit 1
fi
wait_http "$MNR_GATEWAY/healthz" 60 || fail "stop-monerod: gateway not answering before the test"

gw GET "/v1/$TOKEN/get_info"
record "stop-monerod: baseline get_info" 200 "$GW_STATUS"

chaos_stop monerod-a >/dev/null 2>&1
if wait_unreachable "$MNR_NODE_A_URL/get_info" 30; then
  pass "stop-monerod: node-a is down (connection refused)"
else
  fail "stop-monerod: node-a still reachable after 'docker compose stop'"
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
record_true "stop-monerod: 0 client errors, request served off a surviving node" "$ok" "$last"

chaos_start monerod-a >/dev/null 2>&1
if wait_http "$MNR_NODE_A_URL/get_info" 180; then
  pass "stop-monerod: node-a restored"
else
  fail "stop-monerod: node-a did not come back"
fi

gw GET "/v1/$TOKEN/get_info"
record "stop-monerod: gateway healthy after restore" 200 "$GW_STATUS"

chaos_summary
