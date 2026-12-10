/**
 * Stage 1 completion tests — verifies the remaining plan §3 / §8 items:
 *  - Stock-wallet HTTP Digest + Basic auth on bare root routes (`/json_rpc`, `/get_height`)
 *  - Dual `WWW-Authenticate` (Digest + Basic) challenges on 401
 *  - `/v1/<token>/rotate` shorthand alias alongside `/v1/<token>/_gateway/rotate`
 *  - Per-tx `/get_transactions` batch cache (full hit, partial hit + reassembly, mempool never cached)
 *  - `get_block_headers_range` split & header merge across `quorum_tip - 10`
 *  - `get_output_distribution` / `get_output_histogram` 24 h caching below `tip - 10`
 *  - 1 MiB non-stream request body cap → HTTP 413
 *  - Stream concurrency limit (429), non-buffered byte metering via `ANALYTICS`, and idle timeout abort
 *  - CI tier parity: `wrangler.toml` `TIERS` === `DEFAULT_TIERS` === `docs/stage1-business-operations.md`
 */

import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { clearAuthCache, newToken, tokenHash } from '../src/auth';
import type { CacheStore } from '../src/cache';
import {
  activeStreams,
  buckets,
  createApp,
  MAX_RPC_BODY_BYTES,
  quota,
} from '../src/index';
import { OUTPUT_IMMUTABLE_TTL_SECS } from '../src/txcache';
import {
  DEFAULT_TIERS,
  KV_KEYS,
  type Env,
  type HealthSnapshot,
  type TenantRecord,
  type TierConfig,
} from '../src/types';

const T0 = 1_700_000_000_000;
let clock = T0;
const now = () => clock;

class FakeKV {
  map = new Map<string, string>();
  async get(key: string): Promise<string | null> {
    return this.map.get(key) ?? null;
  }
  async put(key: string, value: string): Promise<void> {
    this.map.set(key, value);
  }
}

class MemoryCache implements CacheStore {
  map = new Map<string, Response>();
  puts: { key: string; ttlSeconds?: number }[] = [];
  async match(key: string): Promise<Response | undefined> {
    const stored = this.map.get(key);
    return stored ? stored.clone() : undefined;
  }
  async put(key: string, response: Response, options?: { ttlSeconds?: number }): Promise<void> {
    this.puts.push({ key, ttlSeconds: options?.ttlSeconds });
    this.map.set(key, response);
  }
}

function makeSnapshot(over: Partial<HealthSnapshot> = {}): HealthSnapshot {
  return {
    version: 1,
    epoch: 0,
    generated_at: clock,
    quorum_tip: 100,
    quorum_tip_hash: 'tiphash100',
    degraded: false,
    nodes: [
      {
        id: 'a',
        url: 'https://a.test',
        healthy: true,
        pruned: false,
        height: 100,
        top_block_hash: 'tiphash100',
        on_quorum_tip: true,
        ema_latency_ms: 10,
      },
      {
        id: 'b',
        url: 'https://b.test',
        healthy: true,
        pruned: false,
        height: 100,
        top_block_hash: 'tiphash100',
        on_quorum_tip: true,
        ema_latency_ms: 20,
      },
    ],
    ...over,
  };
}

function makeEnv(opts: { snapshot?: HealthSnapshot; analyticsPoints?: unknown[] } = {}) {
  const kv = new FakeKV();
  if (opts.snapshot) {
    kv.map.set(KV_KEYS.healthSnapshot, JSON.stringify(opts.snapshot));
  }
  const doNs = {
    idFromName: (name: string) => ({ name }),
    get: () => ({
      fetch: async () => new Response(JSON.stringify({ remaining: 1000, reset_at: clock + 86_400_000 })),
    }),
  } as unknown as DurableObjectNamespace;

  const analyticsPoints = opts.analyticsPoints ?? [];
  const analytics = {
    writeDataPoint: (pt: unknown) => {
      analyticsPoints.push(pt);
    },
  } as unknown as AnalyticsEngineDataset;

  const env: Env = {
    MNR_KV: kv as unknown as KVNamespace,
    TENANT_DO: doNs,
    HEALTH_STATE: doNs,
    ANALYTICS: analytics,
  };
  return { env, kv, analyticsPoints };
}

async function seedTenant(kv: FakeKV, token: string, over: Partial<TenantRecord> = {}) {
  const rec: TenantRecord = {
    tenant_id: 't1',
    tier: 'free',
    valid_until: T0 + 86_400_000,
    status: 'active',
    ...over,
  };
  kv.map.set(KV_KEYS.tenantToken(await tokenHash(token)), JSON.stringify(rec));
  return rec;
}

function makeCtx() {
  const pending: Promise<unknown>[] = [];
  return {
    ctx: { waitUntil: (p: Promise<unknown>) => void pending.push(p) } as unknown as ExecutionContext,
    settle: async () => {
      await Promise.allSettled(pending);
      pending.length = 0;
    },
  };
}

beforeEach(() => {
  clock = T0;
  buckets.clear();
  quota.reset();
  activeStreams.clear();
  clearAuthCache();
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe('Stage 1 auth & routing parity (Digest, Basic, bare root routes, rotate)', () => {
  it('emits dual Digest + Basic WWW-Authenticate challenges on 401', async () => {
    const { env } = makeEnv({ snapshot: makeSnapshot() });
    const app = createApp({ cache: new MemoryCache(), now });
    const res = await app.fetch(
      new Request('https://rpc.mnr.network/json_rpc', {
        method: 'POST',
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'get_info' }),
      }),
      env,
    );
    expect(res.status).toBe(401);
    const challenge = res.headers.get('www-authenticate') ?? '';
    expect(challenge).toContain('Digest realm="mnr"');
    expect(challenge).toContain('Basic realm="mnr"');
  });

  it('accepts stock-wallet HTTP Digest auth on bare /json_rpc and /get_height', async () => {
    const token = newToken();
    const { env, kv } = makeEnv({ snapshot: makeSnapshot() });
    await seedTenant(kv, token, { tier: 'pro' });
    const calls: string[] = [];
    vi.stubGlobal('fetch', async (input: RequestInfo | URL) => {
      const u = new URL(typeof input === 'string' ? input : input.toString());
      calls.push(u.pathname);
      if (u.pathname === '/get_height') {
        return new Response(JSON.stringify({ height: 100, status: 'OK' }), { status: 200 });
      }
      return new Response(JSON.stringify({ jsonrpc: '2.0', id: 1, result: { height: 100 } }), {
        status: 200,
      });
    });

    const app = createApp({ cache: new MemoryCache(), now });
    const digestHeader = `Digest username="${token}", realm="mnr", nonce="abc", uri="/json_rpc", response="deadbeef"`;

    const r1 = await app.fetch(
      new Request('https://rpc.mnr.network/json_rpc', {
        method: 'POST',
        headers: { authorization: digestHeader, 'content-type': 'application/json' },
        body: JSON.stringify({ jsonrpc: '2.0', id: 7, method: 'get_info' }),
      }),
      env,
    );
    expect(r1.status).toBe(200);
    expect((await r1.json() as { id: number }).id).toBe(7);

    // Basic auth with token in username slot (`--daemon-login <tok>:x`) on bare /get_height
    const basicUserHeader = 'Basic ' + btoa(`${token}:x`);
    const r2 = await app.fetch(
      new Request('https://rpc.mnr.network/get_height', {
        method: 'POST',
        headers: { authorization: basicUserHeader },
      }),
      env,
    );
    expect(r2.status).toBe(200);
    expect((await r2.json() as { height: number }).height).toBe(100);
    expect(calls).toEqual(['/json_rpc', '/get_height']);
  });

  it('supports POST /v1/<token>/rotate shorthand alongside /_gateway/rotate', async () => {
    const token = newToken();
    const { env, kv } = makeEnv({ snapshot: makeSnapshot() });
    await seedTenant(kv, token);
    const app = createApp({ cache: new MemoryCache(), now });
    const res = await app.fetch(
      new Request(`https://rpc.mnr.network/v1/${token}/rotate`, { method: 'POST' }),
      env,
    );
    expect(res.status).toBe(200);
    const body = (await res.json()) as { token: string; rotated: boolean };
    expect(body.rotated).toBe(true);
    expect(body.token).not.toBe(token);
    expect(kv.map.has(KV_KEYS.tenantToken(await tokenHash(body.token)))).toBe(true);
  });
});

describe('Stage 1 caching: per-tx /get_transactions, split header range, output 24h TTL', () => {
  const H1 = '1'.repeat(64);
  const H2 = '2'.repeat(64);
  const H3 = '3'.repeat(64);

  it('caches confirmed /get_transactions per hash, skips mempool/young txs, and reassembles partial hits', async () => {
    const token = newToken();
    const { env, kv } = makeEnv({ snapshot: makeSnapshot({ quorum_tip: 100 }) });
    await seedTenant(kv, token, { tier: 'pro' });
    const upstreamBatches: string[][] = [];

    vi.stubGlobal('fetch', async (_input: RequestInfo | URL, init?: RequestInit) => {
      const req = JSON.parse(String(init?.body)) as { txs_hashes: string[] };
      upstreamBatches.push(req.txs_hashes);
      const txs = req.txs_hashes.map((h) => {
        if (h === H1) return { tx_hash: H1, block_height: 50, in_pool: false, as_hex: 'aa' };
        if (h === H2) return { tx_hash: H2, block_height: 95, in_pool: false, as_hex: 'bb' }; // above tip-10
        return { tx_hash: H3, block_height: 0, in_pool: true, as_hex: 'cc' }; // mempool
      });
      return new Response(
        JSON.stringify({ status: 'OK', txs, txs_as_hex: txs.map((t) => t.as_hex) }),
        { status: 200, headers: { 'content-type': 'application/json' } },
      );
    });

    const cache = new MemoryCache();
    const app = createApp({ cache, now });
    const c = makeCtx();

    // Call 1: [H1 (old), H2 (young > tip-10), H3 (mempool)] → all fetched upstream; only H1 cached
    const r1 = await app.fetch(
      new Request(`https://rpc.mnr.network/v1/${token}/get_transactions`, {
        method: 'POST',
        body: JSON.stringify({ txs_hashes: [H1, H2, H3] }),
      }),
      env,
      c.ctx,
    );
    expect(r1.status).toBe(200);
    await c.settle();
    const b1 = (await r1.json()) as { txs: { tx_hash: string }[] };
    expect(b1.txs.map((t) => t.tx_hash)).toEqual([H1, H2, H3]);
    expect(upstreamBatches).toEqual([[H1, H2, H3]]);
    expect(cache.puts).toHaveLength(1);

    // Call 2: [H1] alone → full cache hit, zero upstream calls
    const r2 = await app.fetch(
      new Request(`https://rpc.mnr.network/v1/${token}/get_transactions`, {
        method: 'POST',
        body: JSON.stringify({ txs_hashes: [H1] }),
      }),
      env,
      c.ctx,
    );
    expect(r2.status).toBe(200);
    expect(r2.headers.get('mnr-cache')).toBe('hit');
    expect(upstreamBatches).toHaveLength(1);

    // Call 3: [H3, H1] → only H3 fetched upstream, reassembled in caller order [H3, H1]
    const r3 = await app.fetch(
      new Request(`https://rpc.mnr.network/v1/${token}/get_transactions`, {
        method: 'POST',
        body: JSON.stringify({ txs_hashes: [H3, H1] }),
      }),
      env,
      c.ctx,
    );
    expect(r3.status).toBe(200);
    expect(r3.headers.get('mnr-cache')).toBe('partial');
    const b3 = (await r3.json()) as { txs: { tx_hash: string }[] };
    expect(b3.txs.map((t) => t.tx_hash)).toEqual([H3, H1]);
    expect(upstreamBatches[1]).toEqual([H3]);
  });

  it('splits get_block_headers_range straddling tip-10 and merges prefix + suffix headers', async () => {
    const token = newToken();
    const { env, kv } = makeEnv({ snapshot: makeSnapshot({ quorum_tip: 100 }) });
    await seedTenant(kv, token, { tier: 'pro' });
    const seenRanges: Array<{ start_height: number; end_height: number }> = [];

    vi.stubGlobal('fetch', async (_input: RequestInfo | URL, init?: RequestInit) => {
      const req = JSON.parse(String(init?.body)) as {
        id: number;
        params: { start_height: number; end_height: number };
      };
      seenRanges.push(req.params);
      const headers = [];
      for (let h = req.params.start_height; h <= req.params.end_height; h++) {
        headers.push({ height: h, hash: h === 100 ? 'tiphash100' : `h${h}` });
      }
      return new Response(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { headers, status: 'OK' } }), {
        status: 200,
      });
    });

    const cache = new MemoryCache();
    const app = createApp({ cache, now });
    const c = makeCtx();

    const r1 = await app.fetch(
      new Request(`https://rpc.mnr.network/v1/${token}/json_rpc`, {
        method: 'POST',
        body: JSON.stringify({
          jsonrpc: '2.0',
          id: 42,
          method: 'get_block_headers_range',
          params: { start_height: 88, end_height: 92 },
        }),
      }),
      env,
      c.ctx,
    );
    expect(r1.status).toBe(200);
    await c.settle();
    const j1 = (await r1.json()) as { id: number; result: { headers: { height: number }[] } };
    expect(j1.id).toBe(42);
    expect(j1.result.headers.map((h) => h.height)).toEqual([88, 89, 90, 91, 92]);
    expect(seenRanges).toEqual([
      { start_height: 88, end_height: 90 },
      { start_height: 91, end_height: 92 },
    ]);

    // Second call hits cached [88, 90] and only fetches live [91, 92]
    const r2 = await app.fetch(
      new Request(`https://rpc.mnr.network/v1/${token}/json_rpc`, {
        method: 'POST',
        body: JSON.stringify({
          jsonrpc: '2.0',
          id: 43,
          method: 'get_block_headers_range',
          params: { start_height: 88, end_height: 92 },
        }),
      }),
      env,
      c.ctx,
    );
    expect(r2.headers.get('mnr-cache')).toBe('partial');
    const j2 = (await r2.json()) as { id: number; result: { headers: { height: number }[] } };
    expect(j2.id).toBe(43);
    expect(j2.result.headers.map((h) => h.height)).toEqual([88, 89, 90, 91, 92]);
    expect(seenRanges).toHaveLength(3);
    expect(seenRanges[2]).toEqual({ start_height: 91, end_height: 92 });
  });

  it('caches get_output_distribution for 24 h only when to_height is positive and <= tip-10', async () => {
    const token = newToken();
    const { env, kv } = makeEnv({ snapshot: makeSnapshot({ quorum_tip: 100 }) });
    await seedTenant(kv, token, { tier: 'pro' });
    vi.stubGlobal('fetch', async () =>
      new Response(JSON.stringify({ jsonrpc: '2.0', id: 1, result: { distributions: [] } }), {
        status: 200,
      }),
    );

    const cache = new MemoryCache();
    const app = createApp({ cache, now });
    const c = makeCtx();

    // to_height=0 (to tip) → NOT cached
    await app.fetch(
      new Request(`https://rpc.mnr.network/v1/${token}/json_rpc`, {
        method: 'POST',
        body: JSON.stringify({
          jsonrpc: '2.0',
          id: 1,
          method: 'get_output_distribution',
          params: { amounts: [0], from_height: 0, to_height: 0 },
        }),
      }),
      env,
      c.ctx,
    );
    await c.settle();
    expect(cache.puts).toHaveLength(0);

    // to_height=80 <= 90 → cached with 24 h TTL
    await app.fetch(
      new Request(`https://rpc.mnr.network/v1/${token}/json_rpc`, {
        method: 'POST',
        body: JSON.stringify({
          jsonrpc: '2.0',
          id: 2,
          method: 'get_output_distribution',
          params: { amounts: [0], from_height: 0, to_height: 80 },
        }),
      }),
      env,
      c.ctx,
    );
    await c.settle();
    expect(cache.puts).toHaveLength(1);
    expect(cache.puts[0].ttlSeconds).toBe(OUTPUT_IMMUTABLE_TTL_SECS);
  });
});

describe('Stage 1 hardening: 1 MiB cap, stream concurrency, byte metering, idle timeout', () => {
  it('rejects non-stream RPC bodies larger than 1 MiB with HTTP 413', async () => {
    const token = newToken();
    const { env, kv } = makeEnv({ snapshot: makeSnapshot() });
    await seedTenant(kv, token);
    const app = createApp({ cache: new MemoryCache(), now });

    const bigBody = JSON.stringify({
      jsonrpc: '2.0',
      id: 1,
      method: 'get_info',
      params: { pad: 'a'.repeat(MAX_RPC_BODY_BYTES + 64) },
    });
    const res = await app.fetch(
      new Request(`https://rpc.mnr.network/v1/${token}/json_rpc`, {
        method: 'POST',
        body: bigBody,
      }),
      env,
    );
    expect(res.status).toBe(413);
  });

  it('enforces stream_concurrency (429), counts streamed bytes, and releases slot on completion', async () => {
    const token = newToken();
    const { env, kv, analyticsPoints } = makeEnv({ snapshot: makeSnapshot() });
    await seedTenant(kv, token, { tier: 'free' }); // free stream_concurrency = 1

    let finishFirstStream!: () => void;
    vi.stubGlobal('fetch', async () => {
      const stream = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(new Uint8Array([1, 2, 3, 4]));
          finishFirstStream = () => {
            controller.enqueue(new Uint8Array([5, 6]));
            controller.close();
          };
        },
      });
      return new Response(stream, { status: 200 });
    });

    const app = createApp({ cache: new MemoryCache(), now });
    const r1 = await app.fetch(
      new Request(`https://rpc.mnr.network/v1/${token}/get_blocks.bin`, {
        method: 'POST',
        body: new Uint8Array([0x01]),
      }),
      env,
    );
    expect(r1.status).toBe(200);
    expect(activeStreams.get('t1')).toBe(1);

    // Second concurrent stream on Free tier (limit 1) → 429
    const r2 = await app.fetch(
      new Request(`https://rpc.mnr.network/v1/${token}/get_blocks.bin`, {
        method: 'POST',
        body: new Uint8Array([0x01]),
      }),
      env,
    );
    expect(r2.status).toBe(429);

    // Drain first stream → 6 bytes metered, active slot released
    finishFirstStream();
    const drained = new Uint8Array(await r1.arrayBuffer());
    expect(drained).toEqual(new Uint8Array([1, 2, 3, 4, 5, 6]));
    expect(activeStreams.get('t1')).toBeUndefined();

    const streamMetric = analyticsPoints.find(
      (p: any) => p.blobs?.[0] === '/get_blocks.bin' && p.blobs?.[1] === 'miss',
    ) as { doubles: number[] } | undefined;
    expect(streamMetric?.doubles).toEqual([1, 6]);
  });

  it('aborts a stalled PASSTHROUGH-STREAM after streamIdleTimeoutMs and releases concurrency slot', async () => {
    const token = newToken();
    const { env, kv } = makeEnv({ snapshot: makeSnapshot() });
    await seedTenant(kv, token, { tier: 'free' });

    vi.stubGlobal('fetch', async () => {
      const stalled = new ReadableStream<Uint8Array>({
        start() {
          // Never enqueues or closes → triggers idle timeout
        },
      });
      return new Response(stalled, { status: 200 });
    });

    const app = createApp({ cache: new MemoryCache(), now, streamIdleTimeoutMs: 30 });
    const res = await app.fetch(
      new Request(`https://rpc.mnr.network/v1/${token}/get_blocks.bin`, {
        method: 'POST',
        body: new Uint8Array([0x01]),
      }),
      env,
    );
    expect(res.status).toBe(200);
    await expect(res.arrayBuffer()).rejects.toThrow(/idle timeout/i);
    expect(activeStreams.get('t1')).toBeUndefined();
  });
});

describe('CI parity: wrangler.toml TIERS matches DEFAULT_TIERS and Ops doc (plan §8)', () => {
  it('keeps wrangler.toml TIERS byte-identical to DEFAULT_TIERS and documented in Ops doc', () => {
    const wranglerPath = resolve(__dirname, '../wrangler.toml');
    const opsPath = resolve(__dirname, '../../../docs/stage1-business-operations.md');
    const wranglerText = readFileSync(wranglerPath, 'utf8');
    const opsText = readFileSync(opsPath, 'utf8');

    const m = wranglerText.match(/^TIERS\s*=\s*'(.+)'/m);
    expect(m, 'TIERS var must be explicitly configured in apps/edge/wrangler.toml').not.toBeNull();
    const parsed = JSON.parse(m![1]) as TierConfig[];
    expect(parsed).toEqual(DEFAULT_TIERS);

    // Every tier's shipped burst_rps and daily_quota must appear in docs/stage1-business-operations.md
    for (const t of parsed) {
      expect(opsText).toContain(`${t.burst_rps} req/s`);
    }
    expect(opsText).toContain('10,000 requests / day');
    expect(opsText).toContain('500,000 requests / day');
  });
});
