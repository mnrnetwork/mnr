#!/usr/bin/env bash
# Start 3 recorded-fixture node stand-ins on 18481/18482/18483 (direct, no
# tunnel) for the nightly fallback when stagenet has not synced.
# Idempotent: leaves already-running fixture processes alone.
#
# Port choice (fact #2637 C1): 18081-18083 are published by
# tests/docker/docker-compose.stagenet.yml (monerod RPC) and 18091-18093 by
# its socat tunnel stand-ins, both of which are already up when this fallback
# runs — so binding 18081-18083 here collided with compose and the fixture
# path never actually served recorded fixtures. 18481-18483 are free of both
# ranges; the fallback branch exports MNR_NODE_{A,B,C}_URL pointing at them
# (the live branch keeps the 18091-18093 tunnel defaults).
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

# Resolve the run-dir/log paths against $MNR_ROOT before anything else uses
# them (see _common.sh mnr_abs).
MNR_RUN_DIR="$(mnr_abs "$MNR_RUN_DIR")"
MNR_FIXTURE_LOG="$(mnr_abs "$MNR_FIXTURE_LOG")"

port_for() {
  case "$1" in
    a) echo 18481 ;;
    b) echo 18482 ;;
    c) echo 18483 ;;
    *) echo "unknown node $1" >&2; return 1 ;;
  esac
}

# The fixture branch's node endpoints: exported so anything sourced/exec'd from
# here (and the workflow's own fixture steps, which mirror these values) uses
# the ports the stand-ins actually bind.
export MNR_NODE_A_URL="http://127.0.0.1:$(port_for a)"
export MNR_NODE_B_URL="http://127.0.0.1:$(port_for b)"
export MNR_NODE_C_URL="http://127.0.0.1:$(port_for c)"

# Header log path is exported so the fixture processes append to it; the
# truncation happens *after* the readiness probes below, because those probes
# are curl traffic (not gateway traffic) and would otherwise pollute the
# header allow-list assertion in smoke.py.
export MNR_FIXTURE_LOG
: >"$MNR_FIXTURE_LOG"

started=0
for id in a b c; do
  pf="$MNR_RUN_DIR/fixture-$id.pid"
  if [ -f "$pf" ] && kill -0 "$(cat "$pf")" 2>/dev/null; then
    echo "fixture $id already running"
    continue
  fi
  nohup node "$MNR_ROOT/tests/integration/fixture-node.mjs" \
    --port "$(port_for "$id")" --id "$id" \
    >"$MNR_RUN_DIR/fixture-$id.log" 2>&1 &
  echo $! >"$pf"
  started=1
done

# Readiness probe on the wire the Worker actually dispatches: POST /json_rpc
# with a JSON-RPC get_info body (index.ts:297,302). The old GET /get_info
# probe passed against a server that rejected the Worker's POST (fact #2666).
# When MNR_FIXTURE_ACCESS=1 the fixture demands the Access service-token pair.
access_args=()
if [ "${MNR_FIXTURE_ACCESS:-0}" = "1" ]; then
  access_args=(
    -H "cf-access-client-id:${MNR_FIXTURE_ACCESS_ID:-fixture-client-id}"
    -H "cf-access-client-secret:${MNR_FIXTURE_ACCESS_SECRET:-fixture-client-secret}"
  )
fi

for id in a b c; do
  p="$(port_for "$id")"
  code=""
  for _ in $(seq 1 30); do
    code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 -X POST \
      "http://127.0.0.1:$p/json_rpc" \
      -H 'content-type: application/json' \
      ${access_args[@]+"${access_args[@]}"} \
      --data '{"jsonrpc":"2.0","id":"0","method":"get_info"}' || true)"
    [ "$code" = "200" ] && break
    sleep 0.5
  done
  [ "$code" = "200" ] || { echo "FAIL start-fixtures: fixture node $id did not answer POST /json_rpc on $p" >&2; exit 1; }
done

# Readiness probes are done: clear the header log now so smoke.py's header
# allow-list assertion sees only Worker traffic.
: >"$MNR_FIXTURE_LOG"
echo "PASS start-fixtures: 3 recorded-fixture nodes on 18481/18482/18483 (new=$started)"
