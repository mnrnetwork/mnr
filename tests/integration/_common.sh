#!/usr/bin/env bash
# Shared defaults + helpers for the stagenet integration/chaos harness.
# Source this; do not execute it directly.
#
# Everything here is test-only. The token is never printed: it lives in
# $MNR_RUN_DIR/token (mode 600) and is read by smoke.py / chaos scripts.
#
# Ports (see tests/docker/docker-compose.stagenet.yml):
#   18081/18082/18083  monerod-a/b/c RPC (direct, host)
#   18091/18092/18093  tunnel-a/b/c    (socat "cloudflared" stand-in)
#    8787              wrangler dev    (Workers runtime, miniflare)
# Recorded-fixture stand-ins use 18481/18482/18483: 18081-18083 are published
# by compose (node RPC) and 18091-18093 by the compose socat tunnels, so the
# fixture fallback must not bind either range (fact #2637 C1).

# Resolve a possibly-relative path against $MNR_ROOT. The nightly env block and
# ad-hoc overrides have historically passed relative run-dir paths, which used
# to resolve against the script's cwd — and start-worker.sh / kv-put.sh `cd`
# into apps/edge before using them. Every consumer therefore normalises here
# (and again in the three scripts, before their own `cd`).
mnr_abs() {
  case "$1" in
    /*) printf '%s' "$1" ;;
    *)  printf '%s' "$MNR_ROOT/$1" ;;
  esac
}

: "${MNR_ROOT:=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
: "${MNR_RUN_DIR:=${MNR_ROOT}/tests/.run}"
: "${MNR_WORKER_PORT:=8787}"
: "${MNR_GATEWAY:=http://127.0.0.1:${MNR_WORKER_PORT}}"
: "${MNR_PERSIST:=${MNR_RUN_DIR}/wrangler-state}"
: "${MNR_NODE_A_URL:=http://127.0.0.1:18091}"
: "${MNR_NODE_B_URL:=http://127.0.0.1:18092}"
: "${MNR_NODE_C_URL:=http://127.0.0.1:18093}"
: "${MNR_WORKER_PIDFILE:=${MNR_RUN_DIR}/worker.pid}"
: "${MNR_WORKER_LOG:=${MNR_RUN_DIR}/worker.log}"
: "${MNR_COMPOSE_FILE:=${MNR_ROOT}/tests/docker/docker-compose.stagenet.yml}"
: "${MNR_CHAOS_PROJECT:=mnr-stagenet}"
: "${MNR_EPOCH_FILE:=${MNR_RUN_DIR}/seed-epoch}"
: "${MNR_TOKEN_FILE:=${MNR_RUN_DIR}/token}"
: "${MNR_FIXTURE_LOG:=${MNR_RUN_DIR}/fixture-headers.jsonl}"

# Normalise every run-dir path to absolute BEFORE anything else runs, so a
# relative override (MNR_RUN_DIR=tests/.run, ...) cannot re-break resolution
# after a script cd's into apps/edge.
MNR_RUN_DIR="$(mnr_abs "$MNR_RUN_DIR")"
MNR_PERSIST="$(mnr_abs "$MNR_PERSIST")"
MNR_WORKER_PIDFILE="$(mnr_abs "$MNR_WORKER_PIDFILE")"
MNR_WORKER_LOG="$(mnr_abs "$MNR_WORKER_LOG")"
MNR_FIXTURE_LOG="$(mnr_abs "$MNR_FIXTURE_LOG")"
MNR_EPOCH_FILE="$(mnr_abs "$MNR_EPOCH_FILE")"
MNR_TOKEN_FILE="$(mnr_abs "$MNR_TOKEN_FILE")"

export MNR_ROOT MNR_RUN_DIR MNR_WORKER_PORT MNR_GATEWAY MNR_PERSIST \
  MNR_NODE_A_URL MNR_NODE_B_URL MNR_NODE_C_URL MNR_WORKER_PIDFILE MNR_WORKER_LOG \
  MNR_COMPOSE_FILE MNR_CHAOS_PROJECT MNR_EPOCH_FILE MNR_TOKEN_FILE MNR_FIXTURE_LOG

mkdir -p "$MNR_RUN_DIR"

# Read the test token from env or the 600 run-dir file; fail closed otherwise.
mnr_token() {
  if [ -n "${MNR_TOKEN:-}" ]; then
    printf '%s' "$MNR_TOKEN"
    return 0
  fi
  if [ -f "$MNR_TOKEN_FILE" ]; then
    cat "$MNR_TOKEN_FILE"
    return 0
  fi
  echo "no test token: run tests/integration/seed-token.sh first (or set MNR_TOKEN)" >&2
  return 1
}

# Export MNR_TOKEN for python helpers when a token file exists.
mnr_export_token() {
  if [ -z "${MNR_TOKEN:-}" ] && [ -f "$MNR_TOKEN_FILE" ]; then
    MNR_TOKEN="$(cat "$MNR_TOKEN_FILE")"
    export MNR_TOKEN
  fi
}

# compose wrapper: every call is scoped to the chaos project.
mnr_compose() {
  docker compose -p "$MNR_CHAOS_PROJECT" -f "$MNR_COMPOSE_FILE" "$@"
}

# curl helper that never fails the script on non-2xx.
mnr_http() {
  curl -sS --max-time "${MNR_HTTP_TIMEOUT:-10}" "$@"
}
