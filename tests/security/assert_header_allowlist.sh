#!/usr/bin/env bash
# CI security gate (Stage 1 plan §3.4/§8): the Worker forwards ONLY the
# allow-listed headers to nodes. Client IP (X-Forwarded-For, CF-Connecting-IP,
# X-Real-IP), Authorization, cookies and the client UA must never reach a node.
#
# Static half of the gate; CI pairs it with the behavioural regression test
#   cd apps/edge && npx vitest run test/gateway.test.ts -t "allow-listed headers"
#
# Exit 0 = allow-list intact; 1 = violation OR inability to check (fail closed:
# a missing source tree or an errored scan must never print PASS on empty input).
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.." || exit 1

SRC="apps/edge/src"
status=0

# ── Gate 0: the source tree this gate greps must exist and be non-empty ───────
if [ ! -d "$SRC" ]; then
  printf 'FAIL header-allowlist: source tree %s is missing — cannot verify (fail closed)\n' "$SRC"
  exit 1
fi
if [ ! -f "$SRC/dispatch.ts" ]; then
  printf 'FAIL header-allowlist: %s/dispatch.ts is missing — cannot verify nodeHeaders() (fail closed)\n' "$SRC"
  exit 1
fi
if [ -z "$(find "$SRC" -type f -print -quit 2>/dev/null)" ]; then
  printf 'FAIL header-allowlist: %s contains no files — scans would pass vacuously (fail closed)\n' "$SRC"
  exit 1
fi

pass() { printf 'PASS header-allowlist: %s\n' "$1"; }
fail() { printf 'FAIL header-allowlist: %s\n' "$1"; status=1; }

# ── Gate 1: nodeHeaders() sets exactly the allow-list ─────────────────────────
FN="$(awk '/^export function nodeHeaders/{f=1} f{print} f&&/^}/{exit}' "$SRC/dispatch.ts")"
if [ -z "$FN" ]; then
  fail "nodeHeaders() not found in $SRC/dispatch.ts"
else
  expected=$'accept\ncf-access-client-id\ncf-access-client-secret\ncontent-type\nuser-agent'
  actual="$(printf '%s\n' "$FN" | grep -oE "h\.set\('[^']+'" | sed -E "s/.*'(.*)'/\1/" | sort -u)"
  if [ "$actual" = "$expected" ]; then
    pass "nodeHeaders() sets exactly the 5 allow-listed headers ($(printf '%s' "$expected" | tr '\n' ' '))"
  else
    fail "nodeHeaders() header set drifted"
    printf '  expected:\n%s\n  actual:\n%s\n' "$expected" "$actual"
  fi

  forbidden='x-forwarded-for|cf-connecting-ip|x-real-ip|true-client-ip|forwarded|authorization|cookie|referer|origin|x-client-ip'
  if hits="$(printf '%s\n' "$FN" | grep -niE "$forbidden")"; then
    fail "nodeHeaders() references a forbidden header:"
    printf '%s\n' "$hits"
  else
    pass "nodeHeaders() references no client-identity or auth header"
  fi
fi

# ── Gate 2: no inbound header object is forwarded wholesale ───────────────────
# grep -r exits 1 when nothing matches (the expected PASS condition) and 2 on a
# scan error (missing/unreadable tree). Only rc=0/1 count; rc>=2 fails closed
# instead of printing PASS on empty input.
hits="$(grep -rnE '(c\.req|request|req)\.headers\b' "$SRC" 2>/dev/null)"
rc=$?
if [ "$rc" -ge 2 ]; then
  fail "header-forwarding scan errored on $SRC (grep rc=$rc) — result unknown (fail closed)"
elif [ "$rc" -eq 0 ] && [ -n "$hits" ]; then
  fail "request headers object forwarded directly to a node:"
  printf '%s\n' "$hits"
else
  pass "no code forwards req.headers / request.headers to a node"
fi

# ── Gate 3: the only inbound header the Worker reads is Authorization ─────────
# Also fail closed if the scan itself errored (empty result would otherwise be
# indistinguishable from a scan failure); the strict equality check below already
# rejects an empty tree, but an explicit rc guard keeps the intent obvious.
read_headers="$(grep -rhoE "c\.req\.header\('[^']+'" "$SRC" 2>/dev/null \
  | sed -E "s/.*'(.*)'/\1/" | sort -u | tr '\n' ' ' | sed -E 's/ +$//')"
if [ "${PIPESTATUS[0]}" -ge 2 ]; then
  fail "inbound-header-read scan errored on $SRC — result unknown (fail closed)"
elif [ "$read_headers" = "authorization" ]; then
  pass "only inbound header read is Authorization (auth), never a client-IP header"
else
  fail "unexpected inbound header reads: '${read_headers:-<none>}' (expected only 'authorization')"
fi

# ── Gate 4: the client UA is replaced, never forwarded ────────────────────────
if grep -qE "h\.set\('user-agent', 'mnr-gateway-edge/" "$SRC/dispatch.ts"; then
  pass "client User-Agent replaced with the gateway's own identity"
else
  fail "nodeHeaders() does not pin a gateway user-agent (client UA could leak)"
fi

exit "$status"
