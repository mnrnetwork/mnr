variable "cloudflare_api_token" {
  type        = string
  sensitive   = true
  description = "Cloudflare API token scoped to Zone Settings, Workers KV, Workers Routes, R2, Tunnels, Access, DNS, and Firewall Rules."
}

variable "account_id" {
  type        = string
  description = "Cloudflare account ID."
}

variable "zone_id" {
  type        = string
  description = "Cloudflare zone ID for var.domain."
}

variable "domain" {
  type        = string
  default     = "mnr.network"
  description = "Root DNS zone managed in Cloudflare."
}

variable "stage_rpc_subdomain" {
  type        = string
  default     = "stage.rpc"
  description = "Parallel Stage 1 staging hostname prefix (stage.rpc.<domain>) used to earn the production hostname with zero impact on Stage 0."
}

variable "rpc_subdomain" {
  type        = string
  default     = "rpc"
  description = "Production RPC gateway hostname prefix (rpc.<domain>). Only attached when enable_production_cutover = true."
}

variable "internal_rpc_subdomain" {
  type        = string
  default     = "internal.rpc"
  description = "Access-protected internal Worker hostname for billing /provision and /kv/:key."
}

variable "enable_production_cutover" {
  type        = bool
  default     = false
  description = "Cutover toggle: false keeps rpc.<domain> untouched on Stage 0; true attaches the Worker route on top of the existing proxied A record (instant rollback by flipping back to false)."
}

variable "manage_waf_ruleset" {
  type        = bool
  default     = true
  description = "Manage the zone custom WAF ruleset. Set false (or import the existing phase=http_request_firewall_custom ruleset) if the zone already has dashboard WAF rules."
}

variable "nodes_internal_zone" {
  type        = string
  default     = "nodes.mnr.network"
  description = "Subzone for Access-protected tunnel origins (node-a/b/c.<nodes_internal_zone>)."
}

variable "worker_script_name" {
  type        = string
  default     = "gateway-edge"
  description = "Deployed Cloudflare Worker script name (matches apps/edge/wrangler.toml)."
}

variable "r2_location" {
  type        = string
  default     = "WEUR"
  description = "R2 bucket location hint for nightly LMDB snapshots."
}
