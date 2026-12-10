/**
 * Shared types for the gateway-edge Worker (Stage 1 plan §3).
 *
 * Two external interfaces are consumed here and produced elsewhere:
 *
 *  - Health interface (owner: HealthProber / GatewayState DO, plan §3.5):
 *    a versioned `HealthSnapshot` published to KV key `health:snapshot` and
 *    mirrored into the `GatewayState` Durable Object. The Worker reads it
 *    every 10 s, refuses snapshots older than 60 s, and falls back to
 *    round-robin over the configured node URLs with a loud header.
 *
 *  - Provisioning interface (owner: services/billing, plan §5):
 *    billing writes KV `tok:<sha256hex(token)>` → `TenantRecord` FIRST, then
 *    calls `TenantDO` provision, and only returns the rpc_url after a
 *    same-colo read-back. The Worker reads exactly that KV key.
 */

/** Tiers known to the Worker. Numbers are nominal per-tier defaults; the
 *  authoritative tier table lives in the Ops doc and is injected via
 *  `env.TIERS` (wrangler vars) — see wrangler.toml. */
export type TierName = 'free' | 'pro' | 'business' | 'sovereign';

export interface TierConfig {
  name: TierName;
  /** Nominal burst requests/second (isolate-local bucket refills at this rate). */
  burst_rps: number;
  /** Daily quota in requests (all requests count, cached or not). */
  daily_quota: number;
  /** Max concurrent PASSTHROUGH-STREAM (get_blocks.bin) sync streams per isolate. */
  stream_concurrency?: number;
}

export const DEFAULT_TIERS: readonly TierConfig[] = [
  { name: 'free', burst_rps: 2, daily_quota: 10_000, stream_concurrency: 1 },
  { name: 'pro', burst_rps: 10, daily_quota: 500_000, stream_concurrency: 3 },
  { name: 'business', burst_rps: 50, daily_quota: 5_000_000, stream_concurrency: 10 },
  { name: 'sovereign', burst_rps: 100, daily_quota: 50_000_000, stream_concurrency: 50 },
];

/** Tenant record cached in KV under `tok:<sha256hex(token)>`. */
export interface TenantRecord {
  tenant_id: string;
  tier: TierName;
  /** Unix ms; tenant is served while `valid_until > now`. */
  valid_until: number;
  status: 'active' | 'suspended' | 'revoked';
  /**
   * Present only on the OLD token's record after a rotation: the token is
   * served via the 24 h grace window while `grace_until > now` (plan §3.1).
   */
  grace_until?: number;
}

/** One node's entry in the health snapshot (schema owned by the prober). */
export interface NodeHealth {
  /** Opaque node id (a|b|c). */
  id: string;
  /** Tunnel-fronted origin URL, e.g. https://node-a.nodes.internal. */
  url: string;
  healthy: boolean;
  /** Pruned node: only eligible when the request carries prune=true. */
  pruned: boolean;
  height: number;
  top_block_hash: string;
  /** Probe height >= quorum_tip - 1. */
  on_quorum_tip: boolean;
  ema_latency_ms: number;
}

/** Versioned health snapshot (plan §3.5). */
export interface HealthSnapshot {
  version: number;
  /** Cache-epoch: bumped by the prober on reorg purge. */
  epoch: number;
  /** Unix ms when the snapshot was computed. */
  generated_at: number;
  /** Highest height with >=2/3 hash agreement; null while no majority. */
  quorum_tip: number | null;
  /**
   * Hash of the quorum tip, mirrored from the prober-side snapshot
   * (`src/do/health/types.ts` ProberHealthSnapshot.quorum_tip_hash; the
   * prober populates it in do/health/engine.ts). Optional so older snapshots
   * stay structurally valid: per-response quorum-tip validation degrades to
   * 'none' (index.ts quorumValidator) when it is absent. The per-node
   * `on_quorum_tip` flag (NodeHealth, above) is the prober's per-node
   * counterpart and is already part of the contract.
   */
  quorum_tip_hash?: string | null;
  degraded: boolean;
  nodes: NodeHealth[];
}

/** KV key constants shared with the prober and billing. */
export const KV_KEYS = {
  healthSnapshot: 'health:snapshot',
  tenantToken: (hash: string) => `tok:${hash}`,
} as const;

export interface Env {
  /** Auth cache + health snapshot + everything KV. */
  MNR_KV: KVNamespace;
  /** One DO per tenant, named `<tenant_id>` (or `<tenant_id>:<shard>` for sovereign). */
  TENANT_DO: DurableObjectNamespace;
  /** GatewayState DO: strongly consistent latest health snapshot. */
  HEALTH_STATE: DurableObjectNamespace;
  /** HealthProber DO (Worker only re-arms it from the cron trigger). */
  HEALTH_PROBER?: DurableObjectNamespace;
  /** Cloudflare Access service token sent to nodes (plan §3.4). */
  ACCESS_CLIENT_ID?: string;
  ACCESS_CLIENT_SECRET?: string;
  /** Service token protecting internal billing /provision and /kv/:key routes (plan §5). */
  EDGE_SERVICE_TOKEN?: string;
  /** Optional explicit hostname allowed to reach /provision and /kv/:key (default rejects public rpc.*). */
  INTERNAL_API_HOST?: string;
  /** Fallback node URLs (comma separated) for the stale-snapshot path. */
  NODE_URLS?: string;
  /** Comma-separated pruned node ids (default: "c"). */
  NODE_PRUNED_IDS?: string;
  /** Tier table override (wrangler vars / JSON). */
  TIERS?: string;
  /** Analytics Engine dataset for aggregate metrics (plan §3.6). */
  ANALYTICS?: AnalyticsEngineDataset;
}

/** Minimal slice of a Durable Object stub the gateway needs. */
export interface DoStub {
  fetch(input: string | Request, init?: RequestInit): Promise<Response>;
}