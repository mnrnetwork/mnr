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

variable "rpc_subdomain" {
  type        = string
  default     = "rpc"
  description = "Public RPC gateway hostname prefix (rpc.<domain>)."
}

variable "internal_rpc_subdomain" {
  type        = string
  default     = "internal.rpc"
  description = "Access-protected internal Worker hostname for billing /provision and /kv/:key."
}

variable "nodes_internal_zone" {
  type        = string
  default     = "nodes.mnr.network"
  description = "Subzone for Access-protected tunnel origins (node-a/b/c.<nodes_internal_zone>)."
}

variable "worker_script_name" {
  type        = string
  default     = "mnr-gateway-edge"
  description = "Deployed Cloudflare Worker script name (matches apps/edge/wrangler.toml)."
}

variable "r2_location" {
  type        = string
  default     = "WEUR"
  description = "R2 bucket location hint for nightly LMDB snapshots."
}
