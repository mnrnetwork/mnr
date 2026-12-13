locals {
  node_ids            = toset(["a", "b", "c"])
  stage_rpc_host      = "${var.stage_rpc_subdomain}.${var.domain}"
  production_rpc_host = "${var.rpc_subdomain}.${var.domain}"
  internal_rpc_host   = "${var.internal_rpc_subdomain}.${var.domain}"
  public_hosts_expr   = "http.host in {\"${local.stage_rpc_host}\" \"${local.production_rpc_host}\"}"
}

# ── Zone TLS & transport baseline (plan §4) ───────────────────────────────────

resource "cloudflare_zone_settings_override" "mnr" {
  zone_id = var.zone_id
  settings {
    ssl                      = "strict"
    always_use_https         = "on"
    min_tls_version          = "1.2"
    tls_1_3                  = "on"
    automatic_https_rewrites = "on"
    # Keep medium protection for the marketing site; stage.rpc and rpc skip
    # managed/JS challenges via the wallet-safe WAF skip rule below.
    security_level           = "medium"
  }
}

# Plan §4 & §8 DoD: Bot Fight Mode MUST be OFF — stock Monero wallets
# (monero-wallet-cli, monero-wallet-rpc, Cake, Feather) cannot execute JS
# challenges and look identical to non-browser automated clients.
resource "cloudflare_bot_management" "mnr" {
  zone_id    = var.zone_id
  fight_mode = false
  enable_js  = false
}

# ── KV + R2 storage (plan §3, §4, §5) ─────────────────────────────────────────

resource "cloudflare_workers_kv_namespace" "mnr_kv" {
  account_id = var.account_id
  title      = "MNR_KV"
}

resource "cloudflare_r2_bucket" "lmdb_backups" {
  account_id = var.account_id
  name       = "mnr-lmdb-backups"
  location   = var.r2_location
}

# ── Three Cloudflare Tunnels + Access-protected node origins (plan §4) ────────

resource "random_password" "tunnel_secret" {
  for_each = local.node_ids
  length   = 32
  special  = false
}

resource "cloudflare_zero_trust_tunnel_cloudflared" "node" {
  for_each   = local.node_ids
  account_id = var.account_id
  name       = "mnr-node-${each.key}"
  secret     = base64encode(random_password.tunnel_secret[each.key].result)
  config_src = "cloudflare"
}

resource "cloudflare_zero_trust_tunnel_cloudflared_config" "node" {
  for_each   = local.node_ids
  account_id = var.account_id
  tunnel_id  = cloudflare_zero_trust_tunnel_cloudflared.node[each.key].id

  config {
    ingress_rule {
      hostname = "node-${each.key}.${var.nodes_internal_zone}"
      path     = "^/healthz$"
      service  = "http://127.0.0.1:18082"
    }
    ingress_rule {
      hostname = "node-${each.key}.${var.nodes_internal_zone}"
      service  = "http://127.0.0.1:18081"
    }
    ingress_rule {
      service = "http_status:404"
    }
  }
}

resource "cloudflare_record" "node_tunnel" {
  for_each = local.node_ids
  zone_id  = var.zone_id
  name     = "node-${each.key}.${trim(trimsuffix(var.nodes_internal_zone, var.domain), ".")}"
  type     = "CNAME"
  content  = "${cloudflare_zero_trust_tunnel_cloudflared.node[each.key].id}.cfargotunnel.com"
  proxied  = true
  ttl      = 1
}

# ── Cloudflare Access service tokens & applications (plan §3.4 & §5) ──────────

resource "cloudflare_zero_trust_access_service_token" "gateway_to_nodes" {
  account_id = var.account_id
  name       = "mnr-gateway-edge-to-nodes"
}

resource "cloudflare_zero_trust_access_application" "node" {
  for_each                  = local.node_ids
  account_id                = var.account_id
  name                      = "mnr-node-${each.key}"
  domain                    = "node-${each.key}.${var.nodes_internal_zone}"
  type                      = "self_hosted"
  session_duration          = "24h"
  auto_redirect_to_identity = false
}

resource "cloudflare_zero_trust_access_policy" "node_service_auth" {
  for_each       = local.node_ids
  account_id     = var.account_id
  application_id = cloudflare_zero_trust_access_application.node[each.key].id
  name           = "allow-gateway-edge-service-token"
  precedence     = 1
  decision       = "non_identity"

  include {
    service_token = [cloudflare_zero_trust_access_service_token.gateway_to_nodes.id]
  }
}

resource "cloudflare_zero_trust_access_service_token" "billing_to_edge" {
  account_id = var.account_id
  name       = "mnr-billing-to-edge-internal"
}

resource "cloudflare_zero_trust_access_application" "edge_internal" {
  account_id                = var.account_id
  name                      = "mnr-edge-internal-billing"
  domain                    = local.internal_rpc_host
  type                      = "self_hosted"
  session_duration          = "24h"
  auto_redirect_to_identity = false
}

resource "cloudflare_zero_trust_access_policy" "billing_service_auth" {
  account_id     = var.account_id
  application_id = cloudflare_zero_trust_access_application.edge_internal.id
  name           = "allow-billing-service-token"
  precedence     = 1
  decision       = "non_identity"

  include {
    service_token = [cloudflare_zero_trust_access_service_token.billing_to_edge.id]
  }
}

# ── Parallel-stack staging DNS & Worker routes (zero impact on Stage 0) ───────
# `stage.rpc.<domain>` and `internal.rpc.<domain>` are brand-new hostnames with
# originless `AAAA 100::` placeholder records. The live Stage 0 proxied A record
# for `rpc.<domain>` is intentionally NOT managed here so Stage 0 stays warm
# underneath; flipping `enable_production_cutover` attaches/detaches the Worker
# route on top of that proxied A record for instant, zero-DNS-lag rollback.

resource "cloudflare_record" "stage_rpc" {
  zone_id = var.zone_id
  name    = var.stage_rpc_subdomain
  type    = "AAAA"
  content = "100::"
  proxied = true
  ttl     = 1
}

resource "cloudflare_record" "internal_rpc" {
  zone_id = var.zone_id
  name    = var.internal_rpc_subdomain
  type    = "AAAA"
  content = "100::"
  proxied = true
  ttl     = 1
}

resource "cloudflare_workers_route" "stage_rpc" {
  zone_id     = var.zone_id
  pattern     = "${local.stage_rpc_host}/*"
  script_name = var.worker_script_name
}

resource "cloudflare_workers_route" "internal_rpc" {
  zone_id     = var.zone_id
  pattern     = "${local.internal_rpc_host}/*"
  script_name = var.worker_script_name
}

# Production cutover route — gated OFF by default until the parallel stack has
# passed all staging checks and Stage 0 relay.db token hashes are seeded in KV.
resource "cloudflare_workers_route" "production_rpc" {
  count       = var.enable_production_cutover ? 1 : 0
  zone_id     = var.zone_id
  pattern     = "${local.production_rpc_host}/*"
  script_name = var.worker_script_name
}

# ── WAF baseline (wallet-safe: block invalid HTTP verbs, never JS challenge) ──

resource "cloudflare_ruleset" "waf_baseline" {
  count       = var.manage_waf_ruleset ? 1 : 0
  zone_id     = var.zone_id
  name        = "mnr-rpc-waf-baseline"
  description = "Wallet-safe RPC method/verb filter; no JS challenges or Bot Fight Mode."
  kind        = "zone"
  phase       = "http_request_firewall_custom"

  rules {
    action      = "skip"
    description = "Skip security-level / browser-integrity JS challenges on stage.rpc and rpc for stock Monero wallets"
    enabled     = true
    expression  = "(${local.public_hosts_expr})"
    action_parameters {
      products = ["securityLevel", "bic"]
    }
  }

  rules {
    action      = "block"
    description = "Block non-GET/POST/HEAD/OPTIONS verbs on public RPC gateway hostnames"
    enabled     = true
    expression  = "(${local.public_hosts_expr} and not http.request.method in {\"GET\" \"POST\" \"HEAD\" \"OPTIONS\"})"
  }

  rules {
    action      = "block"
    description = "Block direct access to internal provisioning paths on public RPC hostnames"
    enabled     = true
    expression  = "(${local.public_hosts_expr} and (http.request.uri.path eq \"/provision\" or starts_with(http.request.uri.path, \"/kv/\")))"
  }
}
