# infra/cloudflare — Stage 1 Edge Infrastructure (Terraform)

Provisions the Cloudflare resources required by `docs/stage1-gateway-development-plan.md` §4 and §8 using a **parallel-stack rollout**: Stage 1 comes up on `stage.rpc.<domain>` without touching the live Stage 0 `rpc.<domain>` DNS record or traffic, and only claims `rpc.<domain>` once it earns the hostname.

> **Important isolation note:** `stage.rpc.<domain>` and `rpc.<domain>` share the same `gateway-edge` Worker script and `MNR_KV` namespace (staging is a production-data rehearsal). Do not mint untrusted throwaway Pro tokens on `stage.rpc` without revoking them before cutover.

## What this module manages

- **Zone settings**: Strict TLS, Always Use HTTPS, TLS 1.3, `security_level = "medium"` (marketing site stays protected). *(Note: `cloudflare_zone_settings_override` is pinned on provider `~> 4.45`; migrate to per-setting resources when bumping to provider v5.)*
- **Bot Fight Mode OFF** (`cloudflare_bot_management.mnr`): required so stock Monero wallets (`monero-wallet-cli`, `monero-wallet-rpc`, Cake, Feather) are never blocked by JS challenges.
- **Workers KV** (`MNR_KV`) for `tok:<sha256>` auth records and `health:snapshot`.
- **R2 bucket** (`mnr-lmdb-backups`) for nightly LMDB chain exports from `node-a`.
- **3 Cloudflare Tunnels** (`mnr-node-a/b/c`) with ingress routing `/healthz` → `127.0.0.1:18082` (`node-agent`) and everything else → `127.0.0.1:18081` (`monerod --restricted-rpc`).
- **Cloudflare Access** service-token applications protecting all three node origins and `internal.rpc.<domain>` (`/provision`, `/kv/:key`).
- **Parallel staging DNS & routes** (`stage.rpc.<domain>` + `internal.rpc.<domain>`): brand-new hostnames; zero collision with Stage 0.
- **Gated production cutover route** (`enable_production_cutover`, default `false`): attaches `rpc.<domain>/*` over the existing proxied Stage 0 `A` record without replacing DNS. Flipping back to `false` rolls routing back to the warm Stage 0 relay in seconds with zero DNS TTL lag.
- **Wallet-safe WAF ruleset** (`manage_waf_ruleset`, default `true`): skips JS/security-level challenges on `stage.rpc` + `rpc`, blocks invalid HTTP verbs, and blocks `/provision` + `/kv/*` on public RPC hosts.

> **Pre-flight note on existing zones:** Cloudflare allows only one `http_request_firewall_custom` entry-point ruleset per zone. Always run `terraform plan` first; if the zone already has custom dashboard WAF rules, import that ruleset (or set `manage_waf_ruleset = false` temporarily, noting that the Worker's `INTERNAL_API_HOST` guard still protects `/provision` + `/kv/*`).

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
4. **Hard readiness gate (must pass before Phase 2):**
   - `curl -fsS https://stage.rpc.mnr.network/healthz` returns `200 ok` (non-degraded, non-fallback) continuously for **≥ 2 minutes** (full HealthProber cron cycle).
   - Stock `monero-wallet-cli --daemon-address stage.rpc.mnr.network:443 --daemon-ssl enabled --daemon-login <tok>:x` sync succeeds.
   - Free token mint, $9 XMR Pro invoice → 10 confs → token reveal, and Pro renewal all succeed on `stage.rpc`.
   - `tools/loadtest/` (`get-info-storm`, `wallet-sync-replay`, `mixed-tenant`) pass with 0% 5xx.

### Phase 2 — Freeze, Migrate (`MNR_KV` + `TenantDO` + `billing.sqlite`), Canary Flip

1. **Dry-run** migration on a copy of Stage 0 `relay.db` (note: Stage 0 tokens with `valid_until IS NULL` are given a `+3650d` default expiry via `--null-valid-days`, and quota moves from Stage 0 monthly WU to Stage 1 daily request caps: Free `10k/day`, Pro `500k/day`):
   ```bash
   node tools/migrate-stage0-tokens.mjs --db /tmp/relay.db
   ```
2. **Freeze Stage 0 issuance** (disable Free issuance and new Pro invoices on Stage 0 relay so no token minted between snapshot and flip is missed), copy fresh `relay.db`, and run the idempotent migration **into both edge KV/DO and `billing.sqlite`** so migrated paying customers can renew:
   ```bash
   node tools/migrate-stage0-tokens.mjs \
     --db /tmp/relay.db \
     --billing-db /var/lib/mnr-billing/billing.sqlite \
     --apply
   ```
3. Verify a migrated token authenticates on `stage.rpc` (both `--daemon-login` Digest and `/v1/<token>`) and that a migrated Pro token hash is recognized by Stage 1 billing's renewal flow.
4. **Canary cutover (separate single-route apply):** keep Stage 1 billing issuance paused during the initial canary window (routing rollback is instant, but any *newly minted* Stage 1 token would not exist in Stage 0 `relay.db`), then set `enable_production_cutover = true` in `terraform.tfvars` and run `terraform apply`.
5. **Rehearse / execute rollback if needed:** set `enable_production_cutover = false` and apply (or detach the single route in the Cloudflare dashboard) — `rpc.<domain>` immediately falls back to the warm Stage 0 relay.
6. Once canary metrics (401 rate, explorers, wallet syncs) are green, re-enable billing issuance, soak past open Stage 0 invoice expiries, retire Stage 0, and update `mnr.network` roadmap/landing page.
