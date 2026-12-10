# infra/cloudflare — Stage 1 Edge Infrastructure (Terraform)

Provisions the Cloudflare resources required by `docs/stage1-gateway-development-plan.md` §4 and §8:

- **Zone settings**: Strict TLS, Always Use HTTPS, TLS 1.3.
- **Bot Fight Mode OFF** (`cloudflare_bot_management.mnr`): required so stock Monero wallets (`monero-wallet-cli`, `monero-wallet-rpc`, Cake, Feather) are never blocked by JS challenges.
- **Workers KV** (`MNR_KV`) for `tok:<sha256>` auth records and `health:snapshot`.
- **R2 bucket** (`mnr-lmdb-backups`) for nightly LMDB chain exports from `node-a`.
- **3 Cloudflare Tunnels** (`mnr-node-a/b/c`) with ingress routing `/healthz` → `127.0.0.1:18082` (`node-agent`) and everything else → `127.0.0.1:18081` (`monerod --restricted-rpc`).
- **Cloudflare Access** service-token applications protecting all three node origins and `internal.rpc.<domain>` (`/provision`, `/kv/:key`).
- **Worker routes** for `rpc.<domain>/*` and `internal.rpc.<domain>/*`.
- **Wallet-safe WAF ruleset** blocking invalid HTTP verbs and blocking `/provision` + `/kv/*` on the public `rpc.<domain>` host.

## Usage

```bash
cd infra/cloudflare
cp terraform.tfvars.example terraform.tfvars   # fill secrets; never commit
terraform init
terraform plan
terraform apply
```

After `terraform apply`:
1. Copy `kv_namespace_id` into `apps/edge/wrangler.toml` (`[[kv_namespaces]]`).
2. Set Worker secrets (`ACCESS_CLIENT_ID`, `ACCESS_CLIENT_SECRET`, `EDGE_SERVICE_TOKEN`) with `wrangler secret put`.
3. Put `tunnel_tokens` into your Ansible vault and run `infra/ansible/monero-node.yml`.
