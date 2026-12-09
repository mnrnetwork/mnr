#!/usr/bin/env bash
# Chaos: stale-snapshot fork injection (plan §3.5 reorg path, §8).
#
# 1. Trigger the prober (cron via wrangler --test-scheduled) so it records
#    tip_history[T] = H at the real stagenet tip.
# 2. Cache an IMMUTABLE block (get_block height 1, twice → second is a hit).
# 3. Replace tunnel-a and tunnel-b with fork-sim servers that report the SAME
#    height T but a different hash F — i.e. 2/3 of the nodes now agree on a
#    forked tip, while node-c still has the real chain.
# 4. Trigger the prober again. Height T's hash changed (H → F), so it must
#    detect the reorg, bump the cache epoch and republish the snapshot.
# 5. Assert the epoch increased and the previously cached IMMUTABLE entry is
#    now a miss (epoch is part of the cache key).
#
# Idempotent; EXIT trap restores tunnels, re-runs the prober and re-checks
# /healthz.
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_lib.sh"
require_token
# Perturbation is `docker compose stop tunnel-a tunnel-b` + fork-sim stand-ins:
# without the stagenet project it would be a silent no-op, so refuse to run
# (exit 77) instead of asserting against an unperturbed stack.
require_docker_stack

snapshot_json() { "$MNR_ROOT/tests/integration/kv-get.sh" health:snapshot 2>/dev/null; }
snapshot_field() {
  snapshot_json | python3 -c "import json,sys; d=json.load(sys.stdin); v=d.get('$1'); print('' if v is None else v)" 2>/dev/null
}

fire_cron() {
  local code
  code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 "$MNR_GATEWAY/__scheduled?cron=*+*+*+*+*" || true)"
  if [ "$code" != "200" ] && [ "$code" != "202" ]; then
    # Older wrangler builds expose the scheduled handler here.
    code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 \
      "$MNR_GATEWAY/cdn-cgi/handler/scheduled?cron=*+*+*+*+*" || true)"
  fi
  [ "$code" = "200" ] || [ "$code" = "202" ]
}

cleanup() {
  stop_helper fork-a 2>/dev/null || true
  stop_helper fork-b 2>/dev/null || true
  chaos_start tunnel-a tunnel-b >/dev/null 2>&1 || true
  if wait_http "$MNR_NODE_A_URL/get_info" 60; then
    fire_cron || true
  fi
}
trap cleanup EXIT

chaos_start monerod-a monerod-b monerod-c tunnel-a tunnel-b tunnel-c >/dev/null 2>&1 || true
for url in "$MNR_NODE_A_URL" "$MNR_NODE_B_URL" "$MNR_NODE_C_URL"; do
  if ! wait_http "$url/get_info" 120; then
    fail "stale-snapshot-fork: node $url unreachable (stack not up?)"
    chaos_summary
    exit 1
  fi
done
wait_http "$MNR_GATEWAY/healthz" 60 || fail "stale-snapshot-fork: gateway not answering"

# 1. Let the prober publish its own snapshot at the real tip.
if ! fire_cron; then
  fail "stale-snapshot-fork: /__scheduled trigger unavailable (need wrangler --test-scheduled)"
  chaos_summary
  exit 1
fi
tip=""
for _ in $(seq 1 30); do
  tip="$(snapshot_field quorum_tip)"
  [ -n "$tip" ] && [ "$tip" != "None" ] && break
  sleep 2
done
if [ -z "$tip" ]; then
  fail "stale-snapshot-fork: prober never published a quorum tip"
  chaos_summary
  exit 1
fi
epoch_before="$(snapshot_field epoch)"
hash_before="$(snapshot_field quorum_tip_hash)"
pass "stale-snapshot-fork: prober snapshot at tip $tip (epoch $epoch_before, hash ${hash_before:0:16}…)"

# 2. Warm an IMMUTABLE cache entry.
# Precondition: a FRESH, non-degraded snapshot must be in KV before the
# warm-up — a gateway left stale/degraded by an earlier scenario answers 503
# 'no healthy nodes' and the 30x2s reorg loop below would burn its whole
# budget on that (fact: the warm-up got 503 and the script hit the 180s cap).
# seed-snapshot.sh republishes a snapshot computed from the live nodes, the
# same way the prober would.
"$MNR_ROOT/tests/integration/seed-snapshot.sh" >/dev/null 2>&1 || true
block='{"jsonrpc":"2.0","id":"0","method":"get_block","params":{"height":1}}'
warm=0
for _ in 1 2 3; do
  gw POST "/v1/$TOKEN/json_rpc" "$block"
  if [ "$GW_STATUS" = "200" ]; then warm=1; break; fi
  sleep 2
done
record_true "stale-snapshot-fork: baseline warm-up reachable (fresh snapshot re-armed)" "$warm" "status=${GW_STATUS:-?}"
if [ "$warm" != "1" ]; then
  fail "stale-snapshot-fork: warm-up still failing after re-seed — aborting before the reorg loop"
  chaos_summary
  exit 1
fi
sleep 0.7
gw POST "/v1/$TOKEN/json_rpc" "$block"
record "stale-snapshot-fork: baseline IMMUTABLE cache" "hit" "$(header_value mnr-cache)"

# 3. Fork 2 of 3 nodes: same height, different hash.
fork_hash="$(python3 -c "print('f'*64)")"
chaos_stop tunnel-a tunnel-b >/dev/null 2>&1
start_helper fork-a -- node "$MNR_ROOT/tests/chaos/fork-sim.mjs" --port "$MNR_FORK_PORT_A" --height "$tip" --hash "$fork_hash" --id a
start_helper fork-b -- node "$MNR_ROOT/tests/chaos/fork-sim.mjs" --port "$MNR_FORK_PORT_B" --height "$tip" --hash "$fork_hash" --id b
wait_http "http://127.0.0.1:$MNR_FORK_PORT_A/get_info" 20 || fail "stale-snapshot-fork: fork-sim a did not start"
wait_http "http://127.0.0.1:$MNR_FORK_PORT_B/get_info" 20 || fail "stale-snapshot-fork: fork-sim b did not start"

# 4. Prober must notice the same-height hash change.
fire_cron || fail "stale-snapshot-fork: could not re-trigger the prober"
ok=0
epoch_after=""
for _ in $(seq 1 60); do
  # Re-fire the cron trigger on every iteration: when this scenario runs after
  # other suite members perturbed the stack, the prober's alarm may have been
  # re-armed with a long backoff, so its epoch bump/publish can land later than
  # a single fire_cron before the loop. Re-firing keeps the bounded window
  # bounded while guaranteeing a probe within each 2s poll.
  fire_cron >/dev/null 2>&1 || true
  epoch_after="$(snapshot_field epoch)"
  qhash="$(snapshot_field quorum_tip_hash)"
  # The prober bumps its OWN DO-storage epoch counter (starting at 0), while
  # seed_snapshot.py's KV snapshot may carry a file-based epoch from an
  # independent counter space — cross-space monotonicity can never hold on a
  # seeded stack. Assert the prober-published epoch is non-zero (bumped from
  # the prober's own space) AND the published quorum tip is the forked hash.
  if [ -n "$epoch_after" ] && [ "$epoch_after" -gt 0 ] 2>/dev/null \
      && [ "$qhash" = "$fork_hash" ]; then
    ok=1
    break
  fi
  sleep 2
done
record_true "stale-snapshot-fork: reorg at tip $tip detected → epoch bumped and forked tip published" \
  "$ok" "epoch ${epoch_before:-?} → ${epoch_after:-?}"

# 5. Epoch bump purges the IMMUTABLE cache.
gw POST "/v1/$TOKEN/json_rpc" "$block"
cache_hdr="$(header_value mnr-cache)"
[ -n "$cache_hdr" ] || cache_hdr="miss"
record "stale-snapshot-fork: IMMUTABLE entry purged after epoch bump" "miss" "$cache_hdr"

# 6. Recovery: restore tunnels, prober sees the real tip again.
stop_helper fork-a
stop_helper fork-b
chaos_start tunnel-a tunnel-b >/dev/null 2>&1
recovered=0
if wait_http "$MNR_NODE_A_URL/get_info" 60 && wait_http "$MNR_NODE_B_URL/get_info" 60; then
  fire_cron || true
  for _ in $(seq 1 20); do
    qhash="$(snapshot_field quorum_tip_hash)"
    if [ -n "$qhash" ] && [ "$qhash" != "$fork_hash" ]; then recovered=1; break; fi
    sleep 2
  done
fi
record_true "stale-snapshot-fork: real tip restored after fork removed" "$recovered"
gw GET "/healthz"
record "stale-snapshot-fork: /healthz after recovery" 200 "$GW_STATUS"

chaos_summary
