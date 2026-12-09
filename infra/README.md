# infra/ — Stage 1 node infrastructure (plan §4)

## ansible/ — Monero node mesh provisioning

`monero-node.yml` provisions the 3-node mesh: **node-a + node-b full, node-c
pruned**, on 3 providers / 3 ASNs. Roles:

| Role | Does |
|---|---|
| `hardening` | ufw default-deny (only SSH rate-limited + P2P 18080), key-only SSH, unattended security upgrades, journald caps |
| `monerod` | pinned v0.18.5.5 tarball, **GPG-verified** (binaryFate fingerprint asserted, detached sig on hashes.txt verified, sha256 checked), hardened systemd unit `Restart=always`, flags `--restricted-rpc --rpc-bind-ip 127.0.0.1 --rpc-bind-port 18081 --log-level 0 --enable-dns-blocklist …` (`--prune-blockchain` only where `monero_prune: true`), optional rsync-from-node-a fast sync; up-front assert of the node-access contract (loopback :18081 + restricted RPC + Access-fronted tunnel) |
| `cloudflared` | pinned binary (sha256), tunnel with **two ingress rules on one hostname** — `/healthz` → node-agent :18082, everything else (`POST /json_rpc` + legacy `.bin` wire paths) → monerod restricted RPC :18081 — plus a 404 catch-all kept last (asserted after render); `Restart=always`; rendered Cloudflare **Access self-hosted application** templates (node-agent + RPC) — nodes unreachable without the service token |
| `node_agent` | stdlib-Python `/healthz` (monerod get_info liveness + synchronized + disk free), loopback :18082, `Restart=always` |
| `monitoring` | disk-alert timer (every 5 min, threshold in group_vars); nightly `monero-blockchain-export` LMDB backup + 7-day rotation on `monero_backup_enabled: true` hosts (node-a) |

### Usage

```sh
# syntax check only (safe anywhere, no SSH):
ansible-playbook -i inventory.example.yml --syntax-check monero-node.yml
# real run (inventory + vault secrets live in the private internal repo):
ansible-playbook -i internal/infra/ansible/inventory.yml monero-node.yml
```

Per-node inventory facts: `cf_tunnel_hostname`, `cloudflared_tunnel`,
`vault_cloudflared_credentials` (tunnel JSON), `monero_backup_enabled`.
Pins (version/sha256/GPG fingerprint) live in `group_vars/all.yml`.

### Node-access contract (RPC path)

The tunnel hostname and the Worker must agree **verbatim**:
`cf_tunnel_hostname` (inventory, per host) must equal the host of
`NODE_A_URL` / `NODE_B_URL` / `NODE_C_URL` / `NODE_URLS` in
`apps/edge/wrangler.toml` (placeholder hosts `node-X.INTERNAL_DOMAIN` in
both files — update both together when the real domain is chosen).

Both ingress rules sit behind Cloudflare Access, so **every RPC client —
the gateway Worker's dispatch AND the HealthProber probe round — must send
the `cf-access-client-id` / `cf-access-client-secret` service-token
headers** on each request to the node hostname, or Access rejects it
before monerod is reached. The Worker request path already sets these
(`nodeHeaders()` in `apps/edge/src/dispatch.ts` from the
`ACCESS_CLIENT_ID` / `ACCESS_CLIENT_SECRET` secrets); the prober forwarder
does not yet (follow-up, apps/edge side).

Note: plan §6 sketches node-agent at `services/node-agent/`; per this
intent's scope only `infra/` is committed, so the agent source ships from
`roles/node_agent/files/healthz.py` and can be relocated later.