#!/usr/bin/env bash
# Write one key into the local (miniflare) KV namespace used by the Worker.
#   kv-put.sh <key> <value-file>
# Retries a few times because wrangler dev keeps the same persist directory
# open; a transient SQLITE_BUSY must not flake the nightly.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

key="${1:?usage: kv-put.sh <key> <value-file>}"
value_file="${2:?usage: kv-put.sh <key> <value-file>}"

# Resolve --path/--persist-to/run-dir against $MNR_ROOT *before* the `cd`
# below, so a relative override can never point into apps/edge instead.
value_file="$(mnr_abs "$value_file")"
MNR_RUN_DIR="$(mnr_abs "$MNR_RUN_DIR")"
MNR_PERSIST="$(mnr_abs "$MNR_PERSIST")"

[ -f "$value_file" ] || { echo "FAIL kv-put: $value_file not found" >&2; exit 1; }

cd "$MNR_ROOT/apps/edge"
for attempt in 1 2 3 4 5; do
  if npx --no-install wrangler kv key put "$key" \
      --binding MNR_KV --local --path "$value_file" \
      --persist-to "$MNR_PERSIST" >/dev/null 2>"$MNR_RUN_DIR/kv-put.err"; then
    exit 0
  fi
  sleep 1
  [ "$attempt" = 5 ] || continue
done
echo "FAIL kv-put: could not write $key after 5 attempts" >&2
cat "$MNR_RUN_DIR/kv-put.err" >&2 || true
exit 1
