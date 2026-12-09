#!/usr/bin/env bash
# Stop the wrangler dev process started by start-worker.sh. Idempotent.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

if [ ! -f "$MNR_WORKER_PIDFILE" ]; then
  echo "worker not running (no pidfile)"
  exit 0
fi
pid="$(cat "$MNR_WORKER_PIDFILE")"
if kill -0 "$pid" 2>/dev/null; then
  kill -TERM "$pid" 2>/dev/null || true
  for _ in $(seq 1 20); do
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.5
  done
  kill -0 "$pid" 2>/dev/null && kill -KILL "$pid" 2>/dev/null || true
  echo "worker stopped (pid $pid)"
else
  echo "worker already stopped (stale pid $pid)"
fi
rm -f "$MNR_WORKER_PIDFILE"
