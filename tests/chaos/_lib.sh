#!/usr/bin/env bash
# Shared helpers for tests/chaos/*.sh. Source; do not execute.
#
# Every assertion goes through pass()/fail() and prints
# `PASS <name>` / `FAIL <name>`; chaos_summary() prints the measured total and
# returns non-zero if anything failed. Scripts are idempotent: each starts by
# bringing the services it perturbs back up and restores them in an EXIT trap.

source "$(dirname "${BASH_SOURCE[0]}")/../integration/_common.sh"
mnr_export_token

: "${MNR_HTTP_TIMEOUT:=15}"

CHAOS_CHECKS=0
CHAOS_FAILS=0

pass() { CHAOS_CHECKS=$((CHAOS_CHECKS + 1)); printf 'PASS %s\n' "$1"; }
fail() { CHAOS_CHECKS=$((CHAOS_CHECKS + 1)); CHAOS_FAILS=$((CHAOS_FAILS + 1)); printf 'FAIL %s\n' "$1"; }

# record <name> <expected> <actual>
record() {
  if [ "$2" = "$3" ]; then pass "$1 (expected $2)"; else fail "$1 (expected $2, got $3)"; fi
}

# record_true <name> <0|1> [detail]
record_true() {
  if [ "$2" = "1" ]; then pass "$1${3:+ — $3}"; else fail "$1${3:+ — $3}"; fi
}

chaos_summary() {
  local passed=$((CHAOS_CHECKS - CHAOS_FAILS))
  echo "chaos summary: ${passed}/${CHAOS_CHECKS} assertions passed ($(basename "$0"))"
  [ "$CHAOS_FAILS" -eq 0 ]
}

require_token() {
  TOKEN="$(mnr_token)" || exit 1
}

# gw <method> <path> [json-body]
# Sets GW_STATUS, GW_TIME (seconds), GW_BODY, GW_HEADERS.
gw() {
  local method="$1" path="$2" body="${3-}"
  GW_HDR="$MNR_RUN_DIR/.chaos.hdr"
  GW_BODY_FILE="$MNR_RUN_DIR/.chaos.body"
  : >"$GW_HDR"
  : >"$GW_BODY_FILE"
  local out
  if [ -n "$body" ]; then
    out="$(curl -sS -D "$GW_HDR" -o "$GW_BODY_FILE" -w '%{http_code} %{time_total}' \
      --max-time "$MNR_HTTP_TIMEOUT" -X "$method" -H 'Content-Type: application/json' \
      --data "$body" "$MNR_GATEWAY$path" || echo '000 0')"
  else
    out="$(curl -sS -D "$GW_HDR" -o "$GW_BODY_FILE" -w '%{http_code} %{time_total}' \
      --max-time "$MNR_HTTP_TIMEOUT" -X "$method" "$MNR_GATEWAY$path" || echo '000 0')"
  fi
  GW_STATUS="${out%% *}"
  GW_TIME="${out##* }"
  GW_BODY="$(cat "$GW_BODY_FILE" 2>/dev/null || true)"
  GW_HEADERS="$(cat "$GW_HDR" 2>/dev/null || true)"
}

header_value() {
  printf '%s\n' "$GW_HEADERS" | grep -i "^$1:" | head -n1 | cut -d' ' -f2- | tr -d '\r' | sed -E 's/^ +//; s/ +$//'
}

body_has() { printf '%s' "$1" | grep -q -- "$2"; }

wait_http() { # url [timeout_s]
  local url="$1" timeout="${2:-60}" i=0
  while [ "$i" -lt "$timeout" ]; do
    if [ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "$url" || true)" = "200" ]; then
      return 0
    fi
    sleep 1
    i=$((i + 1))
  done
  return 1
}

wait_unreachable() { # url [timeout_s]
  local url="$1" timeout="${2:-30}" i=0
  while [ "$i" -lt "$timeout" ]; do
    if ! curl -s -o /dev/null --max-time 2 "$url"; then
      return 0
    fi
    sleep 1
    i=$((i + 1))
  done
  return 1
}

# ── Additive hermetic backend (goal #2252 §8; fact #3450 plan) ──────────────
# MNR_CHAOS_BACKEND=docker (default) keeps the nightly CI path byte-identical:
# every guard and perturbation still goes through the compose project. The
# `hermetic` backend perturbs repo-only stand-ins instead — fixture-node.mjs
# fixtures (SIGSTOP/SIGCONT via $MNR_RUN_DIR/fixture-{a,b,c}.pid) and
# tunnel-standin.mjs forwarders — so the three docker-guarded scenarios
# (stop-monerod, stop-cloudflared, stale-snapshot-fork) can run on hosts where
# monero/monero:0.18.5.5 and alpine/socat:1.8.0.0 are absent. The knobs live
# here (not tests/integration/_common.sh, which is read-only for this layer)
# and every default is docker-equal.
: "${MNR_CHAOS_BACKEND:=docker}"
: "${MNR_NODE_A_DIRECT_URL:=http://127.0.0.1:18081}"
: "${MNR_NODE_B_DIRECT_URL:=http://127.0.0.1:18082}"
: "${MNR_NODE_C_DIRECT_URL:=http://127.0.0.1:18083}"
: "${MNR_FORK_PORT_A:=18091}"
: "${MNR_FORK_PORT_B:=18092}"
export MNR_CHAOS_BACKEND MNR_NODE_A_DIRECT_URL MNR_NODE_B_DIRECT_URL \
  MNR_NODE_C_DIRECT_URL MNR_FORK_PORT_A MNR_FORK_PORT_B

chaos_backend() { printf '%s\n' "$MNR_CHAOS_BACKEND"; }

chaos_fixture_pid() { cat "$MNR_RUN_DIR/fixture-$1.pid" 2>/dev/null || true; }

# The URL the Worker dials for node a|b|c, and the node's own direct RPC port.
chaos_node_url() {
  case "$1" in
    a) printf '%s\n' "$MNR_NODE_A_URL" ;;
    b) printf '%s\n' "$MNR_NODE_B_URL" ;;
    c) printf '%s\n' "$MNR_NODE_C_URL" ;;
  esac
}

chaos_fixture_direct_url() {
  case "$1" in
    a) printf '%s\n' "$MNR_NODE_A_DIRECT_URL" ;;
    b) printf '%s\n' "$MNR_NODE_B_DIRECT_URL" ;;
    c) printf '%s\n' "$MNR_NODE_C_DIRECT_URL" ;;
  esac
}

chaos_url_port() { printf '%s\n' "$1" | sed -E 's|^https?://[^:/]+:([0-9]+).*|\1|'; }

# Start (idempotently) the hermetic tunnel stand-in for node a|b|c: a raw TCP
# forwarder from the port the Worker dials to the fixture's direct port. No
# docker image, no Cloudflare credentials; pidfile via start_helper.
chaos_tunnel_start() {
  local n="$1" pf port
  pf="$MNR_RUN_DIR/helper-tunnel-$n.pid"
  if [ -f "$pf" ] && kill -0 "$(cat "$pf")" 2>/dev/null; then
    return 0
  fi
  port="$(chaos_url_port "$(chaos_node_url "$n")")"
  start_helper "tunnel-$n" -- node "$MNR_ROOT/tests/chaos/tunnel-standin.mjs" \
    --listen "$port" --target "$(chaos_fixture_direct_url "$n")"
}

# chaos_stop / chaos_start — backend-dispatched replacements for the raw
# `mnr_compose stop/start <services…>` call sites in the three guarded
# scenarios. Docker branch emits the exact current mnr_compose command; the
# hermetic branch: monerod-a/b/c → SIGSTOP/SIGCONT of the fixture pid,
# tunnel-a/b/c → SIGKILL / relaunch of the tunnel stand-in on the same port.
chaos_stop() {
  if [ "$(chaos_backend)" = "hermetic" ]; then
    local svc n pid tp
    for svc in "$@"; do
      case "$svc" in
        monerod-*)
          n="${svc#monerod-}"
          pid="$(chaos_fixture_pid "$n")"
          [ -n "$pid" ] && kill -STOP "$pid" 2>/dev/null || true
          ;;
        tunnel-*)
          n="${svc#tunnel-}"
          tp="$MNR_RUN_DIR/helper-tunnel-$n.pid"
          [ -f "$tp" ] && kill -9 "$(cat "$tp")" 2>/dev/null || true
          ;;
      esac
    done
    return 0
  fi
  mnr_compose stop "$@"
}

chaos_start() {
  if [ "$(chaos_backend)" = "hermetic" ]; then
    local svc n pid
    for svc in "$@"; do
      case "$svc" in
        monerod-*)
          n="${svc#monerod-}"
          pid="$(chaos_fixture_pid "$n")"
          [ -n "$pid" ] && kill -CONT "$pid" 2>/dev/null || true
          ;;
        tunnel-*)
          n="${svc#tunnel-}"
          chaos_tunnel_start "$n" >/dev/null 2>&1 || true
          ;;
      esac
    done
    return 0
  fi
  mnr_compose start "$@"
}

# require_docker_stack — guard for scenarios whose perturbation is a
# `mnr_compose start/stop`. When the compose project is absent (e.g. a
# fixture-only runner) the perturbation would be a silent no-op and the
# assertions would run against an unperturbed stack, reporting a misleading
# result. Note `docker compose ps -q` exits 0 with EMPTY output when no
# containers exist, so both the rc and the output must be checked.
require_docker_stack() {
  if [ "$(chaos_backend)" = "hermetic" ]; then
    local name pid
    if ! wait_http "$MNR_GATEWAY/healthz" 10; then
      echo "SKIP: hermetic backend — worker /healthz not reachable — scenario NOT exercised"
      exit 77
    fi
    for name in a b c; do
      pid="$(chaos_fixture_pid "$name")"
      if [ -z "$pid" ] || ! kill -0 "$pid" 2>/dev/null; then
        echo "SKIP: hermetic backend — fixture-$name.pid not alive — scenario NOT exercised"
        exit 77
      fi
    done
    return 0
  fi
  local ids rc=0
  ids="$(docker compose -p "$MNR_CHAOS_PROJECT" -f "$MNR_COMPOSE_FILE" ps -q 2>/dev/null)" || rc=$?
  if [ "$rc" != "0" ] || [ -z "$ids" ]; then
    echo "SKIP: docker stagenet stack absent — scenario NOT exercised"
    exit 77
  fi
}

# Start a helper process, record its pidfile so cleanup can stop it.
start_helper() { # name -- cmd...
  local name="$1"; shift
  shift # drop --
  nohup "$@" >"$MNR_RUN_DIR/helper-$name.log" 2>&1 &
  echo $! >"$MNR_RUN_DIR/helper-$name.pid"
}

stop_helper() { # name
  local pf="$MNR_RUN_DIR/helper-$1.pid"
  if [ -f "$pf" ]; then
    kill "$(cat "$pf")" 2>/dev/null || true
    rm -f "$pf"
  fi
}

# Bring the whole stack back to its nominal state (best effort, used in traps).
restore_stack() {
  stop_helper delay-proxy 2>/dev/null || true
  stop_helper fork-a 2>/dev/null || true
  stop_helper fork-b 2>/dev/null || true
  if [ "$(chaos_backend)" = "hermetic" ]; then
    local n pid
    for n in a b c; do
      pid="$(chaos_fixture_pid "$n")"
      [ -n "$pid" ] && kill -CONT "$pid" 2>/dev/null || true
    done
    for n in a b c; do
      [ -f "$MNR_RUN_DIR/helper-tunnel-$n.pid" ] && chaos_tunnel_start "$n" >/dev/null 2>&1 || true
    done
    return 0
  fi
  if command -v docker >/dev/null 2>&1; then
    mnr_compose start monerod-a monerod-b monerod-c tunnel-a tunnel-b tunnel-c >/dev/null 2>&1 || true
  fi
}
