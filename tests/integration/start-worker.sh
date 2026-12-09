#!/usr/bin/env bash
# Start apps/edge under `wrangler dev` (miniflare) against the stagenet
# tunnel / fixture node URLs, with the test KV persisted in $MNR_PERSIST.
# Idempotent: if the recorded pid is alive, it exits 0.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

# Resolve the pidfile / persist dir / log against $MNR_ROOT *before* the
# `cd "$MNR_ROOT/apps/edge"` below, so a relative override can never make this
# script write worker.log (or worker.pid) inside apps/edge (fact #2637).
MNR_WORKER_PIDFILE="$(mnr_abs "$MNR_WORKER_PIDFILE")"
MNR_PERSIST="$(mnr_abs "$MNR_PERSIST")"
MNR_WORKER_LOG="$(mnr_abs "$MNR_WORKER_LOG")"

if [ -f "$MNR_WORKER_PIDFILE" ] && kill -0 "$(cat "$MNR_WORKER_PIDFILE")" 2>/dev/null; then
  echo "worker already running (pid $(cat "$MNR_WORKER_PIDFILE"))"
  exit 0
fi

mkdir -p "$MNR_PERSIST" "$(dirname "$MNR_WORKER_PIDFILE")" "$(dirname "$MNR_WORKER_LOG")"
cd "$MNR_ROOT/apps/edge"

# --test-scheduled exposes /__scheduled so the 1-minute cron can be fired
# deterministically by chaos tests.
nohup npx --no-install wrangler dev \
  --ip 127.0.0.1 --port "$MNR_WORKER_PORT" \
  --persist-to "$MNR_PERSIST" \
  --test-scheduled \
  --var "NODE_A_URL:${MNR_NODE_A_URL}" \
  --var "NODE_B_URL:${MNR_NODE_B_URL}" \
  --var "NODE_C_URL:${MNR_NODE_C_URL}" \
  --var "NODE_URLS:${MNR_NODE_A_URL},${MNR_NODE_B_URL},${MNR_NODE_C_URL}" \
  >"$MNR_WORKER_LOG" 2>&1 &
echo $! >"$MNR_WORKER_PIDFILE"

for _ in $(seq 1 120); do
  code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "$MNR_GATEWAY/healthz" || true)"
  if [ "$code" = "200" ] || [ "$code" = "503" ]; then
    echo "worker up on $MNR_GATEWAY (healthz $code)"
    exit 0
  fi
  sleep 1
done

echo "FAIL start-worker: wrangler dev did not answer on $MNR_GATEWAY within 120s" >&2
tail -n 60 "$MNR_WORKER_LOG" >&2 || true
exit 1
