#!/usr/bin/env bash
# Run every chaos scenario in a safe order against a running harness:
#   1. stop-monerod        2. stop-cloudflared    3. latency-2s
#   4. delayed-kv          5. do-eviction         6. stale-snapshot-fork
# (fork is last: it mutates prober tip_history and is restored afterwards.)
#
# Prerequisite: stack up, Worker up, test tenant seeded, snapshot published —
# i.e. `tests/integration/start-worker.sh` and `seed-token.sh` already ran.
#
# Exit-code contract per scenario (see classify_rc):
#   rc 0  -> PASS
#   rc 77 -> SKIP (docker precondition absent, e.g. image not pullable)
#   rc 78 -> SKIP (stack/Worker not up for this scenario)
#   any other non-zero rc -> FAIL
# Prints a final `chaos summary: N passed, M skipped, K failed` line and exits
# non-zero only when K > 0.
#
# Offline self-test: MNR_CHAOS_SELFTEST=1 exercises classify_rc over rc 0/77/
# 78/1, prints one `self: rc=<n> -> <PASS|SKIP|FAIL>` line per value and exits
# 0 without sourcing _lib.sh or running any scenario.
set -uo pipefail

# classify_rc <rc> — echo PASS | SKIP | FAIL for a scenario's exit code.
classify_rc() {
  local rc="$1"
  case "$rc" in
    0) echo "PASS" ;;
    77|78) echo "SKIP" ;;
    *) echo "FAIL" ;;
  esac
}

# ── Offline self-test (no scenario, no _lib.sh, no docker) ──────────────────
if [ "${MNR_CHAOS_SELFTEST:-0}" = "1" ]; then
  rc=0
  for rc in 0 77 78 1; do
    echo "self: rc=$rc -> $(classify_rc "$rc")"
  done
  exit 0
fi

source "$(dirname "${BASH_SOURCE[0]}")/_lib.sh"

scenarios=(stop-monerod stop-cloudflared latency-2s delayed-kv do-eviction stale-snapshot-fork)
passed=0
skipped=0
failed=0
for name in "${scenarios[@]}"; do
  echo "=== chaos: $name"
  bash "$(dirname "${BASH_SOURCE[0]}")/$name.sh"
  rc=$?
  verdict="$(classify_rc "$rc")"
  case "$verdict" in
    PASS) passed=$((passed + 1)); echo "chaos: $name -> PASS" ;;
    SKIP) skipped=$((skipped + 1)); echo "chaos: $name -> SKIP (rc=$rc)" ;;
    *)    failed=$((failed + 1)); echo "chaos: $name -> FAIL (rc=$rc)" ;;
  esac
done

echo "chaos summary: $passed passed, $skipped skipped, $failed failed"
[ "$failed" -eq 0 ]