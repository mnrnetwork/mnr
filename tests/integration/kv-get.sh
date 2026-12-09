#!/usr/bin/env bash
# Read one key from the local (miniflare) KV namespace. Used by chaos tests
# to observe the prober-published health snapshot (epoch / quorum_tip).
#   kv-get.sh <key>            → value on stdout
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

key="${1:?usage: kv-get.sh <key>}"
cd "$MNR_ROOT/apps/edge"
npx --no-install wrangler kv key get "$key" \
  --binding MNR_KV --local --persist-to "$MNR_PERSIST"
