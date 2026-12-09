/**
 * TenantDO — one Durable Object per tenant (plan §3.1/§3.2).
 *
 * Storage of truth for `{status, tier, valid_until, token_hash,
 * prev_token_hash, prev_token_grace_until, daily_quota_used,
 * quota_reset_at}`. Endpoints:
 *
 *  - POST /provision   {tenant_id, tier, token_hash, valid_until}
 *  - POST /rotate      {new_token_hash, now}   → opens the 24 h grace window
 *  - POST /consume    {n}                      → {remaining, reset_at}
 *  - GET  /state
 *
 * Sovereign tenants get N sharded DOs (`<tenant_id>:<shard>`); the shard
 * count is the caller's choice — this class is shard-agnostic.
 *
 * NOTE for billing integration (plan §5): `provision` writes the KV
 * record itself only if a KV binding is injected via the DO's own env; the
 * billing service is the one that must write KV first (plan §5 sequence).
 */

import type { TierName } from '../types';

const QUOTA_WINDOW_MS = 24 * 60 * 60 * 1000;
const ROTATION_GRACE_MS = 24 * 60 * 60 * 1000;

export interface TenantState {
  tenant_id: string;
  tier: TierName;
  status: 'active' | 'suspended' | 'revoked';
  valid_until: number;
  token_hash: string;
  prev_token_hash?: string;
  prev_token_grace_until?: number;
  daily_quota_used: number;
  quota_reset_at: number;
}

export interface TenantDOEnv {
  /** injected in tests; absent in production (state lives in DO storage) */
  now?: () => number;
}

export class TenantDO {
  private state: TenantState | null = null;

  constructor(
    private readonly ctx: DurableObjectState,
    private readonly env: TenantDOEnv & Record<string, unknown>,
  ) {}

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === '/provision' && request.method === 'POST') {
      return this.provision(await request.json());
    }
    if (url.pathname === '/rotate' && request.method === 'POST') {
      return this.rotate(await request.json());
    }
    if (url.pathname === '/consume' && request.method === 'POST') {
      const { n, daily_quota } = (await request.json()) as { n: number; daily_quota?: number };
      return this.consume(n, daily_quota);
    }
    if (url.pathname === '/state' && request.method === 'GET') {
      const s = await this.load();
      return this.json(s ?? { provisioned: false });
    }
    return this.json({ error: 'not found' }, 404);
  }

  private async load(): Promise<TenantState | null> {
    if (this.state) return this.state;
    this.state = (await this.ctx.storage.get<TenantState>('state')) ?? null;
    return this.state;
  }

  private async save(s: TenantState): Promise<void> {
    this.state = s;
    await this.ctx.storage.put('state', s);
  }

  private async provision(body: {
    tenant_id: string;
    tier: TierName;
    token_hash: string;
    valid_until: number;
  }): Promise<Response> {
    if (!body?.tenant_id || !body?.token_hash) return this.json({ error: 'bad request' }, 400);
    const now = this.now();
    const existing = await this.load();
    const state: TenantState = {
      tenant_id: body.tenant_id,
      tier: body.tier,
      status: 'active',
      valid_until: Math.max(body.valid_until, now),
      token_hash: body.token_hash,
      prev_token_hash: existing?.prev_token_hash,
      prev_token_grace_until: existing?.prev_token_grace_until,
      // renewals never reset the daily window mid-flight
      daily_quota_used: existing?.quota_reset_at && existing.quota_reset_at > now
        ? existing.daily_quota_used
        : 0,
      quota_reset_at:
        existing?.quota_reset_at && existing.quota_reset_at > now
          ? existing.quota_reset_at
          : now + QUOTA_WINDOW_MS,
    };
    await this.save(state);
    return this.json({ provisioned: true, valid_until: state.valid_until });
  }

  private async rotate(body: { new_token_hash: string; now?: number }): Promise<Response> {
    const s = await this.load();
    if (!s) return this.json({ error: 'not provisioned' }, 404);
    const now = body?.now ?? this.now();
    s.prev_token_hash = s.token_hash;
    s.prev_token_grace_until = now + ROTATION_GRACE_MS;
    s.token_hash = body.new_token_hash;
    await this.save(s);
    return this.json({ rotated: true, grace_until: s.prev_token_grace_until });
  }

  private async consume(n: number, dailyQuota?: number): Promise<Response> {
    const s = await this.load();
    if (!s) return this.json({ error: 'not provisioned' }, 404);
    const now = this.now();
    if (now >= s.quota_reset_at) {
      s.daily_quota_used = 0;
      s.quota_reset_at = now + QUOTA_WINDOW_MS;
    }
    s.daily_quota_used += n;
    await this.save(s);
    // The Worker passes its tier's daily quota so the DO answers
    // {remaining, reset_at} and the Worker can refuse locally (plan §3.2).
    const quota =
      dailyQuota ??
      (this.env['dailyQuota'] as number | undefined) ??
      Number.MAX_SAFE_INTEGER;
    const remaining = Math.max(quota - s.daily_quota_used, 0);
    return this.json({ remaining, reset_at: s.quota_reset_at });
  }

  private now(): number {
    return this.env.now ? this.env.now() : Date.now();
  }

  private json(body: unknown, status = 200): Response {
    return new Response(JSON.stringify(body), {
      status,
      headers: { 'content-type': 'application/json' },
    });
  }
}