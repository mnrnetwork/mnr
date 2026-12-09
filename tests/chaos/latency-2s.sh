#!/usr/bin/env bash
# Chaos: inject 2 s of latency in front of node-a and verify the gateway still
# serves every request (plan §7 M3: one slow node must not surface as a 5xx).
#
# Modes:
#   MNR_LATENCY_MODE=proxy (default) — put a Node delay-proxy on 18091 that
#       forwards to monerod-a's direct RPC port after 2 s. Portable, no
#       capabilities, works on any runner and in fixture topology (the proxy
#       answers on MNR_NODE_A_URL itself when there is no tunnel-a).
#   MNR_LATENCY_MODE=tc — apply `tc netem delay 2000ms` on monerod-a's egress
#       (needs the compose NET_ADMIN capability; requires the docker stagenet
#       stack — exits 77 with a SKIP line when it is absent).
#
# Assertions: 10/10 gateway responses are 200 (ANY non-200 — 429, 5xx,
# transport — counts as a failure so a wrong-upstream answer cannot pass
# silently), and the 2 s injection itself is measured at the injection layer:
# one direct request to $MNR_NODE_A_URL (the delay proxy / perturbed tunnel)
# must take >=1.9 s, unless the explicit opt-out MNR_LATENCY_SKIP_INJECTION
# is set (the default path never takes it). Gateway-observed latency is
# deliberately NOT the injection signal: get_info is SWR with a 1500 ms
# timeout and rankNodes ranks ema_latency_ms ascending, so a 2 s-slow node-a
# is ranked last and never reaches the client by construction (finding
# #3270). node-a restored. Idempotent; EXIT trap removes the qdisc/proxy and
# restarts tunnel-a.
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_lib.sh"
require_token

MODE="${MNR_LATENCY_MODE:-proxy}"
# Knobs for the proxy shim's listen port and upstream (defaults identical to
# the previously hard-coded 18091 / http://127.0.0.1:18081): a hermetic run
# can point the proxy at a fixture that actually exists.
: "${MNR_LATENCY_PROXY_PORT:=18091}"
: "${MNR_LATENCY_PROXY_TARGET:=http://127.0.0.1:18081}"

cleanup() {
  stop_helper delay-proxy 2>/dev/null || true
  if [ "$MODE" = "tc" ]; then
    mnr_compose exec -T monerod-a tc qdisc del dev eth0 root >/dev/null 2>&1 || true
  fi
  mnr_compose start monerod-a tunnel-a >/dev/null 2>&1 || true
}
trap cleanup EXIT

mnr_compose start monerod-a tunnel-a >/dev/null 2>&1 || true
if [ "$MODE" = "tc" ]; then
  # The tc perturbation is a `docker compose exec` into monerod-a: with no
  # stagenet project it would be a silent no-op, so refuse to run instead.
  require_docker_stack
  if ! wait_http "$MNR_NODE_A_URL/get_info" 120; then
    fail "latency-2s: node-a unreachable before the test (stack not up?)"
    chaos_summary
    exit 1
  fi
  if mnr_compose exec -T monerod-a tc qdisc replace dev eth0 root netem delay 2000ms >/dev/null 2>&1; then
    pass "latency-2s: tc netem 2000ms applied on monerod-a egress"
  else
    fail "latency-2s: tc netem unavailable on the image (use MNR_LATENCY_MODE=proxy)"
    chaos_summary
    exit 1
  fi
else
  # Proxy mode: prove the delay-proxy TARGET (monerod-a direct RPC port) is
  # healthy first — MNR_NODE_A_URL may already be the proxy itself in
  # fixture topology, so it cannot serve as the pre-test liveness probe.
  if ! wait_http "${MNR_LATENCY_PROXY_TARGET}/get_info" 120; then
    fail "latency-2s: monerod-a (delay-proxy target) unreachable before the test (stack not up?)"
    chaos_summary
    exit 1
  fi
  mnr_compose stop tunnel-a >/dev/null 2>&1 || true
  # The start-check must read the STATUS CODE, not curl's exit status, and it
  # must probe the loopback port directly: on a runner that exports http_proxy
  # with no loopback bypass (this host: the egress proxy on 127.0.0.1:17890),
  # curl is handed the proxy's own "502 Bad Gateway" for the dead upstream and
  # exits 0 — which used to be read as "the delay-proxy is already serving",
  # skipping start_helper entirely (finding #3634, trace of fact #3639).
  proxy_code="$(curl -s -o /dev/null --noproxy '*' -w '%{http_code}' --max-time 8 \
    "http://127.0.0.1:${MNR_LATENCY_PROXY_PORT}/get_info" || true)"
  if [ "$proxy_code" != "200" ]; then
    wait_unreachable "$MNR_NODE_A_URL/get_info" 30 || true
    start_helper delay-proxy -- node "$MNR_ROOT/tests/chaos/delay-proxy.mjs" \
      --listen "$MNR_LATENCY_PROXY_PORT" --target "$MNR_LATENCY_PROXY_TARGET" --delay-ms 2000
    # Root-cause instrumentation (fact #3584): capture an immediate death and
    # the helper's exit status BEFORE the readiness poll can mask it.
    helper_pid="$(cat "$MNR_RUN_DIR/helper-delay-proxy.pid" 2>/dev/null || true)"
    if [ -n "$helper_pid" ] && ! kill -0 "$helper_pid" 2>/dev/null; then
      echo "helper-delay-proxy (pid $helper_pid) died immediately after start; log:"
      cat "$MNR_RUN_DIR/helper-delay-proxy.log" 2>/dev/null || echo "(log absent)"
    fi
  fi
  ready=0
  for _ in $(seq 1 30); do
    if [ "$(curl -s -o /dev/null --noproxy '*' -w '%{http_code}' --max-time 8 "http://127.0.0.1:${MNR_LATENCY_PROXY_PORT}/get_info" || true)" = "200" ]; then
      ready=1
      break
    fi
    sleep 1
  done
  if [ "$ready" = "1" ]; then
    pass "latency-2s: delay-proxy serving 18091 (+2000ms → monerod-a)"
  else
    fail "latency-2s: delay-proxy did not start"
    echo "--- helper-delay-proxy.log (begin) ---"
    cat "$MNR_RUN_DIR/helper-delay-proxy.log" 2>/dev/null || echo "(log absent)"
    echo "--- helper-delay-proxy.log (end) ---"
    if [ -n "${helper_pid:-}" ]; then
      if kill -0 "$helper_pid" 2>/dev/null; then
        echo "helper-delay-proxy pid $helper_pid STILL ALIVE but not serving 200 on ${MNR_LATENCY_PROXY_PORT}"
      else
        wait "$helper_pid" 2>/dev/null
        echo "helper-delay-proxy pid $helper_pid exit status: $?"
      fi
    fi
    chaos_summary
    exit 1
  fi
fi

fails=0
for _ in $(seq 1 10); do
  gw GET "/v1/$TOKEN/get_info"
  # ANY non-200 counts: a 429 or a 200-from-the-wrong-upstream must not pass
  # silently the way a >=500-only counter let it.
  if [ "$GW_STATUS" != "200" ]; then
    fails=$((fails + 1))
  fi
  sleep 1.2
done

record "latency-2s: all 10 responses 200 under 2s node latency" 0 "$fails"

# 2s-injection assertion, measured at the injection layer itself: one direct
# request to $MNR_NODE_A_URL must take >=1.9 s. Measuring the injection
# through the gateway can never pass (finding #3270): get_info is SWR with
# timeout_ms 1500 and rankNodes sorts ema_latency_ms ascending, so a 2s-slow
# node-a is ranked last and never reaches the client.
if [ -n "${MNR_LATENCY_SKIP_INJECTION:-}" ]; then
  # Explicit, documented opt-out — the default path never takes it. Only the
  # injection measurement is skipped; the resilience assertion above runs
  # either way.
  pass "latency-2s: 2s injection check skipped (MNR_LATENCY_SKIP_INJECTION explicitly set)"
else
  inj_time="$(curl -s -o /dev/null -w '%{time_total}' --max-time 30 "$MNR_NODE_A_URL/get_info" || echo 0)"
  if awk -v t="$inj_time" 'BEGIN { exit !(t >= 1.9) }'; then
    record_true "latency-2s: 2s injection observed at the injection layer" 1 "direct \$MNR_NODE_A_URL request took ${inj_time}s"
  else
    record_true "latency-2s: 2s injection observed at the injection layer" 0 "direct \$MNR_NODE_A_URL request took ${inj_time}s (<1.9s)"
  fi
fi

chaos_summary
