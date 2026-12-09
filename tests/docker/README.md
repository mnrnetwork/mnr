# tests/docker — stagenet integration mesh (Stage 1 plan §8)

Three `monerod` nodes on **stagenet** (node-a + node-b full, node-c pruned)
plus a per-node `socat` stand-in for cloudflared, so the Worker under test
talks to tunnel-shaped endpoints exactly like production.

```
host :18081 → monerod-a RPC ──┐
host :18091 → tunnel-a ───────┘   (socat TCP forwarder, "cloudflared")

host :18082 → monerod-b RPC ──┐
host :18092 → tunnel-b ───────┘

host :18083 → monerod-c RPC ──┐   (-─ --prune-blockchain, the only pruned node)
host :18093 → tunnel-c ───────┘
```

`apps/edge` runs separately with `wrangler dev --local` (miniflare) and is
pointed at the tunnel ports — see `tests/integration/start-worker.sh`.

## Image pinning & healthchecks

* **Image:** `monero/monero:0.18.5.5` — the Docker tag for the
  `monero_version` pinned in `infra/ansible/group_vars/all.yml`
  (`v0.18.5.5`, sha256 and GPG fingerprint verified there). The CI gate
  `tests/security/assert_restricted_rpc.py` fails if the compose tag and the
  infra pin drift apart.
* **Supply chain:** before the first nightly run, verify the published
  digest once (`docker manifest inspect monero/monero:0.18.5.5 | grep digest`)
  and, if your policy requires digests, pin `@sha256:…` in the compose file.
* **Healthcheck:** an RPC `get_info` call with a **2 s client timeout**,
  against `http://127.0.0.1:18081/json_rpc` (`/get_info` fallback via
  `/dev/tcp` when the image has no `curl`). `timeout: 3s`, 120 retries,
  5 s interval. The same probe is repeated host-side by
  `tests/integration/wait-for-nodes.sh`, which is what nightly gates on.
* **Tunnels:** healthcheck is a `socat` connect to the local listener.

## Run it

```bash
docker compose -f tests/docker/docker-compose.stagenet.yml up -d --wait
tests/integration/wait-for-nodes.sh --timeout 1800 --require-synced
docker compose -f tests/docker/docker-compose.stagenet.yml down -v
```

Stagenet sync from scratch can take a while; the nightly job waits up to
30 minutes and then falls back to the recorded-fixture path
(`tests/integration/fixture-node.mjs`) so the Worker still gets exercised.
The fallback is explicitly a *recorded mainnet* fixture, not a fresh stagenet
recording; when a live nightly does sync, it uploads the three nodes'
`get_info` / `get_last_block_header` responses as a stagenet fixture artifact
that can be committed for the unit suite.

## Security constraints

* Every `monerod` here runs `--stagenet --restricted-rpc`; asserted in CI.
* Nothing in this stack exposes `monero-wallet-rpc` (permanently out of
  scope, plan §1).
* `monerod-a` carries `cap_add: NET_ADMIN` only so the optional
  `MNR_LATENCY_MODE=tc` branch of `tests/chaos/latency-2s.sh` can attach a
  `tc netem` qdisc; the default branch is the portable Node delay-proxy shim.

## Chaos harness

`tests/chaos/*.sh` drive this stack plus the Worker started by
`tests/integration/start-worker.sh`. They are idempotent and print
`PASS <name>` / `FAIL <name>` for each named assertion; environment:
`MNR_GATEWAY`, `MNR_TOKEN`, `MNR_PERSIST`, `MNR_CHAOS_PROJECT`,
`MNR_COMPOSE_FILE`, `MNR_WORKER_PIDFILE`.
