output "kv_namespace_id" {
  value       = cloudflare_workers_kv_namespace.mnr_kv.id
  description = "Bind as MNR_KV in apps/edge/wrangler.toml and CF_KV_NAMESPACE_ID in services/billing."
}

output "r2_bucket_name" {
  value       = cloudflare_r2_bucket.lmdb_backups.name
  description = "R2 bucket for nightly LMDB snapshots (infra/ansible monero_backup_r2_bucket)."
}

output "stage_rpc_url" {
  value       = "https://${local.stage_rpc_host}"
  description = "Parallel Stage 1 staging endpoint for pre-cutover wallet, billing, and load verification."
}

output "internal_rpc_url" {
  value       = "https://${local.internal_rpc_host}"
  description = "Access-protected internal Worker URL for services/billing (EDGE_INTERNAL_URL)."
}

output "production_cutover_enabled" {
  value       = var.enable_production_cutover
  description = "True once rpc.<domain>/* Worker route is attached over the Stage 0 relay."
}

output "tunnel_ids" {
  value       = { for k, t in cloudflare_zero_trust_tunnel_cloudflared.node : k => t.id }
  description = "Tunnel IDs for node-a, node-b, node-c."
}

output "tunnel_tokens" {
  value       = { for k, t in cloudflare_zero_trust_tunnel_cloudflared.node : k => t.tunnel_token }
  sensitive   = true
  description = "cloudflared connector tokens for Ansible vault."
}

output "node_urls" {
  value       = [for k in ["a", "b", "c"] : "https://node-${k}.${var.nodes_internal_zone}"]
  description = "Comma-join into NODE_URLS in apps/edge/wrangler.toml."
}

output "gateway_access_client_id" {
  value       = cloudflare_zero_trust_access_service_token.gateway_to_nodes.client_id
  description = "Set via `wrangler secret put ACCESS_CLIENT_ID`."
}

output "gateway_access_client_secret" {
  value       = cloudflare_zero_trust_access_service_token.gateway_to_nodes.client_secret
  sensitive   = true
  description = "Set via `wrangler secret put ACCESS_CLIENT_SECRET`."
}

output "billing_access_client_id" {
  value       = cloudflare_zero_trust_access_service_token.billing_to_edge.client_id
  description = "Access client ID for billing box -> internal.rpc.<domain>."
}

output "billing_access_client_secret" {
  value       = cloudflare_zero_trust_access_service_token.billing_to_edge.client_secret
  sensitive   = true
  description = "Access client secret for billing box -> internal.rpc.<domain>."
}
