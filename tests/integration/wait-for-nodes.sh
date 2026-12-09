#!/usr/bin/env bash
# Wait until the 3-node stagenet mesh answers RPC and decide live vs fixtures.
#
# Exit status:
#   0  mesh usable (live=1) — or unusable but --allow-unsynced was given
#      (live=0, the caller must run the recorded-fixture path)
#   1  mesh unusable and --allow-unsynced was not given
#
# "Usable" means every node answers get_info within a 3 s client timeout,
# reports synchronized=true, and has height >= --sync-height (a fresh
# stagenet node starts at height 0; that is the recorded-fixture case).
#
# Prints one named PASS/FAIL per node plus a final PASS/FAIL line, and can
# write `live=0|1` + `min_height=` to $GITHUB_OUTPUT.
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

: "${MNR_RPC_A_URL:=http://127.0.0.1:18081}"
: "${MNR_RPC_B_URL:=http://127.0.0.1:18082}"
: "${MNR_RPC_C_URL:=http://127.0.0.1:18083}"
export MNR_RPC_A_URL MNR_RPC_B_URL MNR_RPC_C_URL

TIMEOUT=900
SYNC_MIN_HEIGHT=1000
MIN_HEIGHT=1
ALLOW_UNSYNCED=0
GITHUB_OUTPUT_FILE="${GITHUB_OUTPUT:-}"

while [ $# -gt 0 ]; do
  case "$1" in
    --timeout)        TIMEOUT="${2:?}"; shift 2 ;;
    --sync-height)    SYNC_MIN_HEIGHT="${2:?}"; shift 2 ;;
    --min-height)     MIN_HEIGHT="${2:?}"; shift 2 ;;
    --allow-unsynced) ALLOW_UNSYNCED=1; shift ;;
    --require-synced) ALLOW_UNSYNCED=0; shift ;;
    --github-output)  GITHUB_OUTPUT_FILE="${2:?}"; shift 2 ;;
    -h|--help) sed -n '2,16p' "$0"; exit 0 ;;
    *) echo "wait-for-nodes: unknown argument: $1" >&2; exit 2 ;;
  esac
done

deadline=$(( $(date +%s) + TIMEOUT ))
live=0
min_height=0

probe() {
  local url="$1"
  local body='{"jsonrpc":"2.0","id":"wait","method":"get_info"}'
  local resp
  if ! resp="$(curl -fsS --max-time 3 -H 'content-type: application/json' --data "$body" "$url/json_rpc" 2>/dev/null)"; then
    return 1
  fi
  printf '%s' "$resp" | python3 -c '
import json, sys
try:
    r = json.load(sys.stdin)["result"]
except Exception:
    sys.exit(1)
print(int(r.get("height", 0)), str(bool(r.get("synchronized", False))).lower(), r.get("status", ""))
' 2>/dev/null
}

while :; do
  live=1
  min_height=0
  lines=()
  for spec in "a:$MNR_RPC_A_URL" "b:$MNR_RPC_B_URL" "c:$MNR_RPC_C_URL"; do
    id="${spec%%:*}"
    url="${spec#*:}"
    if parsed="$(probe "$url")"; then
      read -r height synced status <<<"$parsed"
      if [ "$height" -gt "$min_height" ]; then min_height="$height"; fi
      ok=1
      [ "$height" -ge "$SYNC_MIN_HEIGHT" ] || ok=0
      [ "$synced" = "true" ] || ok=0
      [ "$status" = "OK" ] || ok=0
      if [ "$ok" -eq 1 ]; then
        lines+=("PASS wait-for-nodes[$id]: height=$height synchronized=$synced status=$status")
      else
        live=0
        lines+=("FAIL wait-for-nodes[$id]: height=$height synchronized=$synced status=$status (need >= $SYNC_MIN_HEIGHT and synchronized)")
      fi
    else
      live=0
      lines+=("FAIL wait-for-nodes[$id]: RPC $url unreachable")
    fi
  done

  if [ "$live" -eq 1 ]; then break; fi
  if [ "$(date +%s)" -ge "$deadline" ]; then break; fi
  # Quiet retry loop; only the final state is printed, to keep CI readable.
  sleep 5
done

for line in "${lines[@]}"; do printf '%s\n' "$line"; done

if [ "$min_height" -lt "$MIN_HEIGHT" ]; then
  live=0
fi

if [ "$live" -eq 1 ]; then
  echo "PASS wait-for-nodes: mesh usable, min_height=$min_height — live integration"
else
  echo "FAIL wait-for-nodes: mesh not usable within ${TIMEOUT}s (min_height=$min_height, need >= $SYNC_MIN_HEIGHT)"
  if [ "$ALLOW_UNSYNCED" -eq 1 ]; then
    echo "PASS wait-for-nodes: --allow-unsynced set — falling back to recorded fixtures (live=0)"
  else
    if [ -n "$GITHUB_OUTPUT_FILE" ]; then
      printf 'live=0\nmin_height=%s\n' "$min_height" >>"$GITHUB_OUTPUT_FILE"
    fi
    exit 1
  fi
fi

if [ -n "$GITHUB_OUTPUT_FILE" ]; then
  {
    printf 'live=%s\n' "$live"
    printf 'min_height=%s\n' "$min_height"
  } >>"$GITHUB_OUTPUT_FILE"
fi
