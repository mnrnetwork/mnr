/**
 * `cache.ts` — immutable + SWR cache helpers with epoch keys, the tip−10
 * safety rule, and single-flight coalescing (plan §3.3/§3.5, CLAUDE.md
 * invariant 2).
 *
 * - Cache keys carry the prober's reorg `epoch`; a reorg bumps the epoch and
 *  everything older is unreachable (cheap purge).
 * - Data within TIP_SAFETY_DEPTH of the quorum tip is never cached.
 * - SWR uses `caches.default` with max-age=1/swr=5/stale-if-error=15 and
 *  in-isolate single-flight so concurrent misses coalesce.
 */

import { SWR_CACHE_CONTROL, TIP_SAFETY_DEPTH } from './methods';
import type { HealthSnapshot } from './types';

/** Minimal injectable cache surface so tests need no miniflare. */
export interface CacheStore {
  match(key: string): Promise<Response | undefined>;
  put(key: string, response: Response, options?: { ttlSeconds?: number }): Promise<void>;
}

export function cacheKey(epoch: number, method: string, hash: string): string {
  return `e${epoch}:${method}:${hash}`;
}

/**
 * May this immutable response be cached? Only when the requested height is
 * at most quorum_tip − TIP_SAFETY_DEPTH and the snapshot is not degraded
 * (degraded suspends IMMUTABLE cache writes, plan §3.3).
 */
export function canCacheImmutable(snapshot: HealthSnapshot, height: number | null): boolean {
  if (snapshot.degraded || snapshot.quorum_tip === null) return false;
  if (height === null) return false;
  return height <= snapshot.quorum_tip - TIP_SAFETY_DEPTH;
}

/** The published SWR staleness triplet (max-age=1, swr=5, stale-if-error=15). */
export function swrCacheControl(): string {
  return SWR_CACHE_CONTROL;
}

/** Headers a SWR response must carry toward the client (plan §3.3). */
export function swrHeaders(): Record<string, string> {
  return { 'cache-control': swrCacheControl() };
}

/**
 * Stored freshness for a cached entry: 1 s, so the next request revalidates
 * instead of freezing an answer whose staleness bound is published as ≤6 s.
 */
export function hitCacheControl(): string {
  return 'max-age=1';
}

/** Single-flight coalescer keyed by cache key. */
export class SingleFlight {
  private inflight = new Map<string, Promise<unknown>>();

  async run<T>(key: string, fn: () => Promise<T>): Promise<T> {
    const existing = this.inflight.get(key);
    if (existing) return existing as Promise<T>;
    const p = fn().finally(() => this.inflight.delete(key));
    this.inflight.set(key, p);
    return p;
  }
}

/** caches.default wrapper for Workers runtime. */
export function defaultCacheStore(): CacheStore {
  return {
    async match(key: string) {
      const url = `https://cache.internal/${encodeURIComponent(key)}`;
      const res = await caches.default.match(new Request(url));
      return res ?? undefined;
    },
    async put(key: string, response: Response, options?: { ttlSeconds?: number }) {
      const url = `https://cache.internal/${encodeURIComponent(key)}`;
      const res = new Response(response.body, response);
      res.headers.set('cache-control', options?.ttlSeconds ? `max-age=${options.ttlSeconds}` : swrCacheControl());
      await caches.default.put(new Request(url), res);
    },
  };
}