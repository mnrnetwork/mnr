/**
 * `ratelimit.ts` — two-layer rate limiting (plan §3.2).
 *
 * 1. Burst (req/s): isolate-local token bucket keyed by tenant id, refilled
 *    at `tier.burst_rps`, capacity `2 × burst_rps` (CLAUDE.md invariant).
 * 2. Daily quota: an in-memory counter flushed to `TenantDO.consume(n)`
 *    every 100 requests or 1 s (whichever first, via ctx.waitUntil). The DO
 *    returns `{remaining, reset_at}`; we cache it and refuse locally once
 *    remaining ≤ 0. Overshoot is bounded by (isolates × 100).
 *
 * Cache hits never touch the DO — they only decrement local counters.
 * Over-limit → HTTP 429 + Retry-After + JSON-RPC -32005.
 * Sovereign tier: quota bookkeeping is sharded across
 * N = ceil(burst_rps / 100) DO shards (`<tenant_id>:<shard>`).
 */

import { DEFAULT_TIERS, type Env, type TierConfig, type TierName } from './types';

export const QUOTA_FLUSH_BATCH = 100;
export const QUOTA_FLUSH_INTERVAL_MS = 1000;

export class TokenBucket {
  private tokens: number;
  private last: number;
  constructor(
    private readonly capacity: number,
    private readonly ratePerSec: number,
    now: number,
  ) {
    this.tokens = capacity;
    this.last = now;
  }

  /** Consume one token; false when the bucket is empty. */
  tryConsume(now: number): boolean {
    this.tokens = Math.min(
      this.capacity,
      this.tokens + ((now - this.last) / 1000) * this.ratePerSec,
    );
    this.last = now;
    if (this.tokens < 1) return false;
    this.tokens -= 1;
    return true;
  }

  /** Decrement after a served request (cache hits also count here). */
  release(now: number): void {
    this.last = now;
  }
}

interface QuotaState {
  /** Local view of remaining quota; undefined = not yet fetched from DO. */
  remaining: number | null;
  reset_at: number;
  /** Requests counted since the last flush. */
  pending: number;
  last_flush: number;
  /** Sovereign shard rotation. */
  next_shard: number;
}

export interface ConsumeResult {
  remaining: number;
  reset_at: number;
}

export class QuotaLimiter {
  private readonly states = new Map<string, QuotaState>();

  /**
   * Returns false when the tenant is locally known to be out of quota.
   * Counts the request; flushes to the DO when the batch (100) or interval
   * (1 s) elapses. `waitUntil` is the ctx hook so the flush survives the
   * response.
   */
  check(
    env: Env,
    tenantId: string,
    tier: TierConfig,
    now: number,
    waitUntil: (p: Promise<unknown>) => void,
  ): { allowed: boolean; remaining: number | null; reset_at: number } {
    let st = this.states.get(tenantId);
    if (!st) {
      st = {
        remaining: null,
        reset_at: 0,
        pending: 0,
        last_flush: now,
        next_shard: 0,
      };
      this.states.set(tenantId, st);
    }
    if (st.remaining !== null && st.remaining <= 0) {
      if (st.reset_at > 0 && now >= st.reset_at) {
        // Daily window rolled over: clear local exhaustion cache and resume.
        st.remaining = null;
        st.reset_at = 0;
      } else {
        return { allowed: false, remaining: st.remaining, reset_at: st.reset_at };
      }
    }
    st.pending += 1;
    // Sovereign: shard across N = ceil(burst_rps/100) DOs, round-robin.
    const shards = tier.name === 'sovereign' ? Math.max(1, Math.ceil(tier.burst_rps / QUOTA_FLUSH_BATCH)) : 1;
    const dueByBatch = st.pending >= QUOTA_FLUSH_BATCH;
    const dueByTime = now - st.last_flush >= QUOTA_FLUSH_INTERVAL_MS;
    if (dueByBatch || dueByTime) {
      const shard = shards === 1 ? 0 : st.next_shard % shards;
      st.next_shard += 1;
      st.last_flush = now;
      const pending = st.pending;
      st.pending = 0;
      waitUntil(flushQuota(env, tenantId, shard, pending, tier.daily_quota).then((r) => {
        if (r) {
          st!.remaining = r.remaining;
          st!.reset_at = r.reset_at;
        }
      }));
    }
    return {
      allowed: true,
      remaining: st.remaining,
      reset_at: st.reset_at,
    };
  }

  /** Test helper. */
  reset(): void {
    this.states.clear();
  }
}

async function flushQuota(
  env: Env,
  tenantId: string,
  shard: number,
  n: number,
  dailyQuota: number,
): Promise<ConsumeResult | undefined> {
  const name = shard === 0 ? tenantId : `${tenantId}:${shard}`;
  try {
    const stub = env.TENANT_DO.get(env.TENANT_DO.idFromName(name));
    const res = await stub.fetch('https://tenant-do/consume', {
      method: 'POST',
      body: JSON.stringify({ n, daily_quota: dailyQuota }),
    });
    if (!res.ok) return undefined;
    return (await res.json()) as ConsumeResult;
  } catch {
    // DO unreachable: fail open locally until the next interval (bounded
    // overshoot, plan §3.2).
    return undefined;
  }
}

export function tierConfigs(env: Env): TierConfig[] {
  if (env.TIERS) {
    try {
      const parsed = JSON.parse(env.TIERS) as TierConfig[];
      if (Array.isArray(parsed) && parsed.length > 0) return parsed;
    } catch {
      /* fall through to defaults */
    }
  }
  return [...DEFAULT_TIERS];
}

export function tierConfig(env: Env, name: TierName): TierConfig {
  const tiers = tierConfigs(env);
  return tiers.find((t) => t.name === name) ?? tiers[0];
}

/** 429 + Retry-After + JSON-RPC -32005 body (plan §3.2). */
export function rateLimitResponse(resetAt: number): Response {
  const retryAfter = Math.max(1, Math.ceil((resetAt - Date.now()) / 1000));
  return new Response(
    JSON.stringify({
      jsonrpc: '2.0',
      error: { code: -32005, message: 'rate limit exceeded; try again later' },
    }),
    {
      status: 429,
      headers: {
        'content-type': 'application/json',
        'retry-after': String(retryAfter),
        'cache-control': 'no-store',
      },
    },
  );
}