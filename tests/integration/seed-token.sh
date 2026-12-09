#!/usr/bin/env bash
# Seed a valid test tenant into the local KV: mint a token, write its
# TenantRecord under `tok:<sha256hex(token)>`, and keep the token in a
# 0600 run-dir file (never echoed into CI logs). Idempotent: re-running
# overwrites the same record with a fresh token.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

umask 077
record="$MNR_RUN_DIR/tenant.json"
token="$(python3 "$MNR_ROOT/tests/integration/mint_token.py" --record "$record" --print-token)"
printf '%s' "$token" >"$MNR_TOKEN_FILE"
chmod 600 "$MNR_TOKEN_FILE"

hash="$(printf '%s' "$token" | sha256sum | cut -d' ' -f1)"
MNR_TOKEN="$token" "$MNR_ROOT/tests/integration/kv-put.sh" "tok:$hash" "$record"
echo "seeded test tenant: KV key tok:${hash:0:8}… (tier free, record $record)"
