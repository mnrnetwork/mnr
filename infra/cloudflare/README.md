# infra/cloudflare — Stage 1 Edge Infrastructure (Terraform)

Provisions the Cloudflare resources required by `docs/stage1-gateway-development-plan.md` §4 and §8 using a **parallel-stack rollout**: Stage 1 comes up on `stage.rpc.<domain>` without touching the live Stage 0 `rpc.<domain>` DNS record or traffic, and only claims `rpc.<domain>` once it earns the hostname.

## What this module manages

- **Zone settings**: Strict TLS, Always Use HTTPS, TLS 1.3, `security_level = "medium"` (marketing site stays protected).
- **Bot Fight Mode OFF** (`cloudflare_bot_management.mnr`): required so stock Monero wallets (`monero-wallet-cli`, `monero-wallet-rpc`, Cake, Feather) are never blocked by JS challenges.
- **Workers KV** (`MNR_KV`) for `tok:<sha256>` auth records and `health:snapshot`.
- **R2 bucket** (`mnr-lmdb-backups`) for nightly LMDB chain exports from `node-a`.
- **3 Cloudflare Tunnels** (`mnr-node-a/b/c`) with ingress routing `/healthz` → `127.0.0.1:18082` (`node-agent`) and everything else → `127.0.0.1:18081` (`monerod --restricted-rpc`).
- **Cloudflare Access** service-token applications protecting all three node origins and `internal.rpc.<domain>` (`/provision`, `/kv/:key`).
- **Parallel staging DNS & routes** (`stage.rpc.<domain>` + `internal.rpc.<domain>`): brand-new hostnames; zero collision with Stage 0.
- **Gated production cutover route** (`enable_production_cutover`, default `false`): attaches `rpc.<domain>/*` over the existing proxied Stage 0 `A` record without replacing DNS. Flipping back to `false` rolls traffic back to the warm Stage 0 relay in seconds with zero DNS TTL lag.
- **Wallet-safe WAF ruleset** (`manage_waf_ruleset`, default `true`): skips JS/security-level challenges on `stage.rpc` + `rpc`, blocks invalid HTTP verbs, and blocks `/provision` + `/kv/*` on public RPC hosts.

> **Pre-flight note on existing zones:** Cloudflare allows only one `http_request_firewall_custom` entry-point ruleset per zone. Always run `terraform plan` first; if the zone already has custom dashboard WAF rules, either import that ruleset or set `manage_waf_ruleset = false` until merged.

## Parallel-Stack Rollout Sequence

### Phase 1 — Stand up Stage 1 on `stage.rpc.<domain>` (Stage 0 untouched)

```bash
cd infra/cloudflare
cp terraform.tfvars.example terraform.tfvars   # leave enable_production_cutover = false
terraform init
terraform plan                                 # verify ZERO changes to existing rpc.<domain> A record
terraform apply
```

1. Copy `kv_namespace_id` and `node_urls` into `apps/edge/wrangler.toml`.
2. Set Worker secrets (`ACCESS_CLIENT_ID`, `ACCESS_CLIENT_SECRET`, `EDGE_SERVICE_TOKEN`) via `wrangler secret put` and deploy `gateway-edge`.
3. Provision 3 **new** node VPSes via `infra/ansible/monero-node.yml` (do not touch Stage 0 `own-1` yet) and the billing VPS via `infra/ansible/billing.yml` pointed at `stage.rpc.<domain>`.
4. Verify end-to-end on `stage.rpc.<domain>`:
   - Stock `monero-wallet-cli --daemon-address stage.rpc.mnr.network:443 --daemon-ssl enabled --daemon-login <tok>:x` sync
   - Free token mint, $9 XMR Pro invoice → 10 confs → token reveal, and Pro renewal
   - `tools/loadtest/` (`get-info-storm`, `wallet-sync-replay`, `mixed-tenant`) passing with 0% 5xx

### Phase 2 — Migrate Stage 0 token hashes & flip cutover

1. Dry-run and execute the Stage 0 token migration (`tools/migrate-stage0-tokens.mjs`) from a copy of Stage 0's `relay.db` into `MNR_KV` + `TenantDO` (hashes only; raw tokens are never needed).
2. Set `enable_production_cutover = true` in `terraform.tfvars` and run `terraform apply` — `rpc.<domain>/*` now routes to `gateway-edge` while Stage 0 stays warm underneath.
3. Monitor 401 rates, explorers, and wallet syncs. To roll back immediately, set `enable_production_cutover = false` and apply (or detach the single route in the Cloudflare dashboard).
4. After soaking past open Stage 0 invoice expiries, retire Stage 0 and update `mnr.network` roadmap/landing page.
