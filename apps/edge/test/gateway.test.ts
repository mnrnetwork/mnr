/**
 * Gateway request-path tests — Stage 1 plan §3.
 *
 * Written against the real module APIs in src/:
 *   createApp({ cache, now }), KV-only auth, sub_<base58> tokens, TenantRecord
 *   under KV_KEYS.tenantToken(hash), rotation with 24 h grace, two-layer rate
 *   limiting (bucket 2×burst_rps → 429/-32005, batched QuotaLimiter flush),
 *   method resolution (JSON-RPC + legacy last-segment form), ranked dispatch
 *   with a single retry, header allow-list, immutable/SWR cache with epoch
 *   keys and tip−10 safety, broadcast fan-out, wallet-rpc -32601, snapshot
 *   precedence (KV → GatewayState DO → stale → fallback) and the 60 s refusal.
 *
 * Fake KV / DO / fetch stubs; no miniflare, no network.
 */

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { clearAuthCache, isToken, newToken, ROTATION_GRACE_MS, tokenHash } from '../src/auth';
import { cacheKey, canCacheImmutable, type CacheStore } from '../src/cache';
import { SNAPSHOT_MAX_AGE_MS } from '../src/do/health/types';
import { GATEWAY_STATE_ID } from '../src/do/HealthProber';
import gateway, { activeStreams, buckets, createApp, quota, TenantDO } from '../src/index';
import {
  Class,
  normalizeSwrResult,
  lookup,
  lookupOrDeny,
  SWR_NORMALIZE_FIELDS,
  TIP_SAFETY_DEPTH,
} from '../src/methods';
import {
  QuotaLimiter,
  QUOTA_FLUSH_BATCH,
  QUOTA_FLUSH_INTERVAL_MS,
  rateLimitResponse,
  TokenBucket,
} from '../src/ratelimit';
import {
  KV_KEYS,
  type Env,
  type HealthSnapshot,
  type NodeHealth,
  type TenantRecord,
  type TierConfig,
} from '../src/types';

const A = 'https://a.test';
const B = 'https://b.test';
const C = 'https://c.test';
const T0 = 1_700_000_000_000;

let clock = T0;
const now = () => clock;

// ------------------------------------------------------------------ fakes ---

class FakeKV {
  map = new Map<string, string>();
  puts: { key: string; value: string }[] = [];
  gets: string[] = [];
  async get(key: string): Promise<string | null> {
    this.gets.push(key);
    return this.map.get(key) ?? null;
  }
  async put(key: string, value: string): Promise<void> {
    this.puts.push({ key, value });
    this.map.set(key, value);
  }
}

class MemoryCache implements CacheStore {
  map = new Map<string, Response>();
  puts: { key: string; ttlSeconds?: number }[] = [];
  async match(key: string): Promise<Response | undefined> {
    const stored = this.map.get(key);
    // clone() so the stored copy stays reusable across hits.
    return stored ? stored.clone() : undefined;
  }
  async put(key: string, response: Response, options?: { ttlSeconds?: number }): Promise<void> {
    this.puts.push({ key, ttlSeconds: options?.ttlSeconds });
    this.map.set(key, response);
  }
}

interface DoCall {
  name: string;
  path: string;
  method: string;
  body: unknown;
}

type DoHandler = (name: string, path: string, method: string, body: unknown) => Response | undefined;

function makeDoNamespace(handler: DoHandler = () => new Response(null, { status: 404 })): {
  ns: DurableObjectNamespace;
  calls: DoCall[];
} {
  const calls: DoCall[] = [];
  const ns = {
    idFromName: (name: string) => ({ name }),
    get: (id: { name: string }) => ({
      fetch: async (input: string | Request, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.url;
        const method = init?.method ?? (typeof input === 'string' ? 'GET' : input.method);
        let body: unknown = null;
        const raw = init?.body;
        if (raw !== undefined && raw !== null) {
          try {
            body = JSON.parse(String(raw));
          } catch {
            body = String(raw);
          }
        }
        const path = new URL(url).pathname;
        calls.push({ name: id.name, path, method, body });
        return handler(id.name, path, method, body) ?? new Response(null, { status: 404 });
      },
    }),
  } as unknown as DurableObjectNamespace;
  return { ns, calls };
}

function jsonRes(status: number, body: unknown, headers?: Record<string, string>): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json', ...headers },
  });
}

interface EnvHarness {
  env: Env;
  kv: FakeKV;
  tenantDo: { ns: DurableObjectNamespace; calls: DoCall[] };
  healthState: { ns: DurableObjectNamespace; calls: DoCall[] };
}

function makeEnv(opts: {
  snapshot?: HealthSnapshot | null;
  doSnapshot?: HealthSnapshot | null;
  nodeUrls?: string;
  tenantHandler?: DoHandler;
  overrides?: Partial<Env>;
} = {}): EnvHarness {
  const kv = new FakeKV();
  if (opts.snapshot) kv.map.set(KV_KEYS.healthSnapshot, JSON.stringify(opts.snapshot));
  const tenantDo = makeDoNamespace(opts.tenantHandler);
  const doSnapshot = opts.doSnapshot ?? null;
  const healthState = makeDoNamespace((_name, path) => {
    if (path === '/snapshot' && doSnapshot) return jsonRes(200, doSnapshot);
    return new Response(null, { status: 404 });
  });
  const env = {
    MNR_KV: kv as unknown as KVNamespace,
    TENANT_DO: tenantDo.ns,
    HEALTH_STATE: healthState.ns,
    NODE_URLS: opts.nodeUrls ?? `${A},${B},${C}`,
    ...opts.overrides,
  } as Env;
  return { env, kv, tenantDo, healthState };
}

interface NodeCall {
  url: string;
  path: string;
  host: string;
  body: any;
  rawBody?: Uint8Array;
  headers: Record<string, string>;
}

type Responder = (body: any, call: NodeCall, n: number) => unknown;

/** Stub global fetch with per-host responders; `__500__` / `__404__` sentinels. */
function stubNodes(responders: Record<string, Responder> = {}): {
  calls: NodeCall[];
  counts: Record<string, number>;
} {
  const calls: NodeCall[] = [];
  const counts: Record<string, number> = {};
  const impl = async (input: any, init?: RequestInit) => {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
    const headers = new Headers(init?.headers as any);
    const hrec: Record<string, string> = {};
    headers.forEach((v, k) => {
      hrec[k.toLowerCase()] = v;
    });
    let body: any = null;
    let rawBody: Uint8Array | undefined;
    if (init?.body instanceof ArrayBuffer) {
      rawBody = new Uint8Array(init.body);
    } else if (ArrayBuffer.isView(init?.body)) {
      rawBody = new Uint8Array(init.body.buffer, init.body.byteOffset, init.body.byteLength);
    } else if (init?.body !== undefined && init?.body !== null) {
      try {
        body = JSON.parse(String(init.body));
      } catch {
        body = String(init.body);
      }
    }
    const u = new URL(url);
    const host = u.hostname.split('.')[0];
    const call: NodeCall = { url, path: u.pathname, host, body, rawBody, headers: hrec };
    calls.push(call);
    const n = (counts[host] = (counts[host] ?? 0) + 1);
    const r = responders[host]?.(body, call, n);
    if (r === '__500__') return new Response('upstream boom', { status: 500 });
    if (r === '__404__') return new Response('nope', { status: 404 });
    if (r === undefined) {
      return jsonRes(200, { jsonrpc: '2.0', id: body?.id ?? 0, result: { status: 'OK' } });
    }
    return jsonRes(200, r);
  };
  vi.stubGlobal('fetch', impl as unknown as typeof fetch);
  return { calls, counts };
}

/** App with an in-memory cache; the default store needs `caches.default` (Workers). */
function makeApp(cache: MemoryCache = new MemoryCache()) {
  return createApp({ cache, now });
}

interface CtxHarness {
  ctx: ExecutionContext;
  pending: Promise<unknown>[];
  settle(): Promise<void>;
}

function makeCtx(): CtxHarness {
  const pending: Promise<unknown>[] = [];
  const ctx = {
    waitUntil(p: Promise<unknown>) {
      pending.push(p);
    },
    passThroughOnException() {
      /* no-op */
    },
  } as unknown as ExecutionContext;
  return {
    ctx,
    pending,
    async settle() {
      await Promise.allSettled(pending);
    },
  };
}

// ------------------------------------------------------------- fixtures -----

function nodeHealth(id: string, over: Partial<NodeHealth> = {}): NodeHealth {
  return {
    id,
    url: id === 'a' ? A : id === 'b' ? B : C,
    healthy: true,
    pruned: id === 'c',
    height: 100,
    top_block_hash: 'h1',
    on_quorum_tip: true,
    ema_latency_ms: id === 'a' ? 10 : 50,
    ...over,
  };
}

function snapshot(over: Partial<HealthSnapshot> = {}): HealthSnapshot {
  return {
    version: 1,
    epoch: 0,
    generated_at: clock,
    quorum_tip: 100,
    degraded: false,
    nodes: [nodeHealth('a'), nodeHealth('b'), nodeHealth('c', { pruned: true })],
    ...over,
  };
}

function mint(): string {
  const t = newToken();
  expect(t).toMatch(/^sub_[1-9A-HJ-NP-Za-km-z]{40,60}$/);
  expect(isToken(t)).toBe(true);
  return t;
}

async function seedTenant(
  kv: FakeKV,
  token: string,
  over: Partial<TenantRecord> = {},
): Promise<TenantRecord> {
  const record: TenantRecord = {
    tenant_id: 't1',
    tier: 'free',
    valid_until: T0 + 30 * 24 * 3600_000,
    status: 'active',
    ...over,
  };
  kv.map.set(KV_KEYS.tenantToken(await tokenHash(token)), JSON.stringify(record));
  return record;
}

function jsonRpc(method: string, params?: unknown, id: unknown = 1) {
  return { jsonrpc: '2.0', id, method, ...(params === undefined ? {} : { params }) };
}

function rpcRequest(token: string, method: string, params?: unknown): Request {
  return new Request(`https://gw.test/v1/${token}/json_rpc`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(jsonRpc(method, params)),
  });
}

function legacyRequest(token: string, path: string, body: unknown = {}): Request {
  return new Request(`https://gw.test/v1/${token}${path}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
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

// ================================================================== auth ====

describe('auth: path token, KV lookup, 401/403 semantics', () => {
  it('serves a valid path token and dispatches the method', async () => {
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    const token = mint();
    await seedTenant(kv, token);
    const nodes = stubNodes();

    const res = await makeApp().fetch(rpcRequest(token, 'get_info'), env);
    expect(res.status).toBe(200);
    expect(nodes.calls).toHaveLength(1);
    expect(nodes.calls[0].path).toBe('/json_rpc');
    expect(nodes.calls[0].body.method).toBe('get_info');
  });

  it('rejects an unknown token with 401 JSON-RPC -32001', async () => {
    const { env } = makeEnv({ snapshot: snapshot() });
    stubNodes();
    const res = await makeApp().fetch(rpcRequest(mint(), 'get_info'), env);
    expect(res.status).toBe(401);
    const body = (await res.json()) as any;
    expect(body.error.code).toBe(-32001);
    expect(body.error.message).toBe('invalid token');
  });

  it('rejects a malformed token (not sub_) with 401 before touching KV', async () => {
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    stubNodes();
    const res = await makeApp().fetch(rpcRequest('tok-test-123', 'get_info'), env);
    expect(res.status).toBe(401);
    expect(((await res.json()) as any).error.code).toBe(-32001);
    expect(kv.gets).toHaveLength(0);
  });

  it('maps suspended / revoked / expired to 403 with readable reasons', async () => {
    const suspendedToken = mint();
    const revokedToken = mint();
    const expiredToken = mint();
    const { env } = makeEnv({ snapshot: snapshot() });
    await seedTenant((env.MNR_KV as unknown as FakeKV), suspendedToken, { status: 'suspended' });
    await seedTenant((env.MNR_KV as unknown as FakeKV), revokedToken, { status: 'revoked' });
    await seedTenant((env.MNR_KV as unknown as FakeKV), expiredToken, { valid_until: T0 - 1 });
    stubNodes();
    const app = makeApp();

    const suspended = await app.fetch(rpcRequest(suspendedToken, 'get_info'), env);
    expect(suspended.status).toBe(403);
    expect(((await suspended.json()) as any).error.message).toBe('subscription suspended');

    const revoked = await app.fetch(rpcRequest(revokedToken, 'get_info'), env);
    expect(revoked.status).toBe(403);
    expect(((await revoked.json()) as any).error.message).toBe('subscription revoked');

    const expired = await app.fetch(rpcRequest(expiredToken, 'get_info'), env);
    expect(expired.status).toBe(403);
    expect(((await expired.json()) as any).error.message).toBe('subscription expired');
  });

  it('serves a rotated old token inside its grace window and rejects it after expiry', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    await seedTenant(kv, token, { grace_until: T0 + 60_000 });
    stubNodes();
    const app = makeApp();
    expect((await app.fetch(rpcRequest(token, 'get_info'), env)).status).toBe(200);

    // Advance past grace; the isolate auth cache (30 s TTL on the injected
    // clock) must be bypassed so the lapsed grace is seen.
    clock = T0 + 60_001;
    const after = await app.fetch(rpcRequest(token, 'get_info'), env);
    expect(after.status).toBe(401);
    expect(((await after.json()) as any).error.code).toBe(-32001);
  });

  it('accepts Basic auth (password = token) on the /v1/<method> form', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    await seedTenant(kv, token);
    const nodes = stubNodes();
    const auth = 'Basic ' + btoa(`wallet:${token}`);
    const res = await makeApp().fetch(
      new Request(`https://gw.test/v1/get_info`, {
        method: 'POST',
        headers: { authorization: auth, 'content-type': 'application/json' },
        body: JSON.stringify(jsonRpc('get_info')),
      }),
      env,
    );
    expect(res.status).toBe(200);
    expect(nodes.calls).toHaveLength(1);
    expect(nodes.calls[0].path).toBe('/get_info'); // legacy wire path
  });

  it('returns 401 when no credentials are supplied at all', async () => {
    const { env } = makeEnv({ snapshot: snapshot() });
    stubNodes();
    const res = await makeApp().fetch(
      new Request('https://gw.test/v1/get_info', { method: 'POST', body: '{}' }),
      env,
    );
    expect(res.status).toBe(401);
    expect(((await res.json()) as any).error.code).toBe(-32001);
  });
});

// ============================================================== rotation ====

describe('rotation: POST /v1/<token>/_gateway/rotate with a 24 h grace', () => {
  it('mints a new token, keeps the old one for 24 h, and returns the new token once', async () => {
    const token = mint();
    const { env, kv, tenantDo } = makeEnv({ snapshot: snapshot() });
    await seedTenant(kv, token, { valid_until: T0 + 10 * 24 * 3600_000 });
    stubNodes();
    const app = makeApp();

    const res = await app.fetch(
      new Request(`https://gw.test/v1/${token}/_gateway/rotate`, { method: 'POST' }),
      env,
    );
    expect(res.status).toBe(200);
    const body = (await res.json()) as { token: string; valid_until: number; rotated: boolean };
    expect(body.rotated).toBe(true);
    expect(body.valid_until).toBe(T0 + 10 * 24 * 3600_000);
    expect(isToken(body.token)).toBe(true);
    expect(body.token).not.toBe(token);

    const newHash = await tokenHash(body.token);
    const newRecord = JSON.parse(kv.map.get(KV_KEYS.tenantToken(newHash))!) as TenantRecord;
    expect(newRecord.tenant_id).toBe('t1');
    expect(newRecord.status).toBe('active');
    expect(newRecord.grace_until).toBeUndefined();

    const oldHash = await tokenHash(token);
    const oldRecord = JSON.parse(kv.map.get(KV_KEYS.tenantToken(oldHash))!) as TenantRecord;
    expect(oldRecord.grace_until).toBe(T0 + ROTATION_GRACE_MS);

    // KV is the read path; the TenantDO write is best-effort but must fire.
    const rotateCalls = tenantDo.calls.filter((c) => c.path === '/rotate');
    expect(rotateCalls).toHaveLength(1);
    expect((rotateCalls[0].body as any).new_token_hash).toBe(newHash);

    // New token authenticates; old token still works inside the grace window.
    expect((await app.fetch(rpcRequest(body.token, 'get_info'), env)).status).toBe(200);
    expect((await app.fetch(rpcRequest(token, 'get_info'), env)).status).toBe(200);
  });

  it('refuses rotation for an unknown token', async () => {
    const { env } = makeEnv({ snapshot: snapshot() });
    stubNodes();
    const res = await makeApp().fetch(
      new Request(`https://gw.test/v1/${mint()}/_gateway/rotate`, { method: 'POST' }),
      env,
    );
    expect(res.status).toBe(401);
  });
});

// ============================================================ rate limit ====

describe('rate limiting layer 1: isolate token bucket (429 + -32005)', () => {
  it('free tier allows 2×burst_rps = 4 requests then returns 429 with retry-after', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    await seedTenant(kv, token);
    stubNodes();
    const app = makeApp();

    const statuses: number[] = [];
    for (let i = 0; i < 5; i++) {
      statuses.push((await app.fetch(rpcRequest(token, 'get_info'), env)).status);
    }
    expect(statuses.slice(0, 4)).toEqual([200, 200, 200, 200]);

    const limited = await app.fetch(rpcRequest(token, 'get_info'), env);
    expect(limited.status).toBe(429);
    expect(limited.headers.get('retry-after')).toMatch(/^\d+$/);
    const body = (await limited.json()) as any;
    expect(body.jsonrpc).toBe('2.0');
    expect(body.error.code).toBe(-32005);
    expect(body.error.message).toBe('rate limit exceeded; try again later');
  });

  it('TokenBucket refills at burst_rps and caps at 2× capacity', () => {
    const bucket = new TokenBucket(4, 2, T0);
    for (let i = 0; i < 4; i++) expect(bucket.tryConsume(T0)).toBe(true);
    expect(bucket.tryConsume(T0)).toBe(false);
    // 1 s → +2 tokens
    expect(bucket.tryConsume(T0 + 1000)).toBe(true);
    expect(bucket.tryConsume(T0 + 1000)).toBe(true);
    expect(bucket.tryConsume(T0 + 1000)).toBe(false);
    // long idle refill clamps at capacity (4), never more
    for (let i = 0; i < 4; i++) expect(bucket.tryConsume(T0 + 60_000)).toBe(true);
    expect(bucket.tryConsume(T0 + 60_000)).toBe(false);
  });

  it('rateLimitResponse carries 429, retry-after and JSON-RPC -32005', async () => {
    const res = rateLimitResponse(Date.now() + 5000);
    expect(res.status).toBe(429);
    expect(res.headers.get('retry-after')).toMatch(/^\d+$/);
    expect(((await res.json()) as any).error.code).toBe(-32005);
  });
});

describe('rate limiting layer 2: quota flush to TenantDO', () => {
  it('batches unsharded requests until the 1 s interval, then refuses once the DO reports remaining 0 and recovers after reset_at', async () => {
    const token = mint();
    let doRemaining = 0;
    const { env, kv, tenantDo } = makeEnv({
      snapshot: snapshot(),
      tenantHandler: (_name, path) => {
        if (path === '/consume') return jsonRes(200, { remaining: doRemaining, reset_at: clock + 60_000 });
        return new Response(null, { status: 404 });
      },
    });
    await seedTenant(kv, token, { tenant_id: 't1' });
    stubNodes();
    const app = makeApp();
    const c = makeCtx();

    // First request within <1 s: counted locally only — NO DO call yet (plan §3.2).
    const first = await app.fetch(rpcRequest(token, 'get_txpool_backlog'), env, c.ctx);
    expect(first.status).toBe(200);
    await c.settle();
    expect(tenantDo.calls.filter((call) => call.path === '/consume')).toHaveLength(0);

    // Advance clock past the 1 s flush interval → flushes accumulated batch (n=2).
    clock += QUOTA_FLUSH_INTERVAL_MS;
    const second = await app.fetch(rpcRequest(token, 'get_txpool_backlog'), env, c.ctx);
    expect(second.status).toBe(200);
    await c.settle(); // resolves remaining=0, reset_at = clock + 60_000

    const consumes = tenantDo.calls.filter((call) => call.path === '/consume');
    expect(consumes).toHaveLength(1);
    expect(consumes[0].name).toBe('t1');
    expect(consumes[0].body).toEqual({ n: 2, daily_quota: 10_000 });

    // Next request before reset_at is refused locally with 429 / -32005.
    const blocked = await app.fetch(rpcRequest(token, 'get_txpool_backlog'), env, c.ctx);
    expect(blocked.status).toBe(429);
    expect(((await blocked.json()) as any).error.code).toBe(-32005);

    // Once daily reset_at elapses, the isolate clears local exhaustion and resumes.
    doRemaining = 9999;
    clock += 60_000;
    await kv.put(KV_KEYS.healthSnapshot, JSON.stringify(snapshot()));
    const recovered = await app.fetch(rpcRequest(token, 'get_txpool_backlog'), env, c.ctx);
    expect(recovered.status).toBe(200);
  });

  it('counts a cached IMMUTABLE hit against the daily quota without touching DO on every hit (plan §3.2 item 3)', async () => {
    const token = mint();
    const { env, kv, tenantDo } = makeEnv({
      snapshot: snapshot(),
      tenantHandler: (_name, path) => {
        if (path === '/consume') return jsonRes(200, { remaining: 1000, reset_at: 0 });
        return new Response(null, { status: 404 });
      },
    });
    await seedTenant(kv, token, { tenant_id: 't1' });
    const nodes = stubNodes({
      a: () => ({ jsonrpc: '2.0', id: 1, result: { block: 'cafe', height: 90 } }),
    });
    const app = makeApp();
    const c = makeCtx();

    // miss: counted locally and cached below the tip−10 line (tip 100); no DO call yet
    const first = await app.fetch(rpcRequest(token, 'get_block', [90, true, []]), env, c.ctx);
    expect(first.status).toBe(200);
    await c.settle();
    expect(tenantDo.calls.filter((call) => call.path === '/consume')).toHaveLength(0);

    // same request again inside <1 s: served from cache, still zero DO calls
    const hit1 = await app.fetch(rpcRequest(token, 'get_block', [90, true, []]), env, c.ctx);
    expect(hit1.status).toBe(200);
    expect(hit1.headers.get('mnr-cache')).toBe('hit');
    await c.settle();
    expect(tenantDo.calls.filter((call) => call.path === '/consume')).toHaveLength(0);

    // after 1 s flush interval: next cache hit flushes all 3 counted requests (1 miss + 2 hits)
    clock += QUOTA_FLUSH_INTERVAL_MS;
    const hit2 = await app.fetch(rpcRequest(token, 'get_block', [90, true, []]), env, c.ctx);
    expect(hit2.status).toBe(200);
    expect(hit2.headers.get('mnr-cache')).toBe('hit');
    await c.settle();

    const consumes = tenantDo.calls.filter((call) => call.path === '/consume');
    expect(consumes).toHaveLength(1);
    expect(consumes[0].body).toEqual({ n: 3, daily_quota: 10_000 });
    expect(nodes.calls).toHaveLength(1); // the hits never went upstream
  });

  it('refuses an over-quota tenant with 429/-32005 even on a cache hit', async () => {
    const token = mint();
    const { env, kv } = makeEnv({
      snapshot: snapshot(),
      tenantHandler: (_name, path) => {
        if (path === '/consume') return jsonRes(200, { remaining: 0, reset_at: clock + 60_000 });
        return new Response(null, { status: 404 });
      },
    });
    await seedTenant(kv, token, { tenant_id: 't1' });
    const nodes = stubNodes({
      a: () => ({ jsonrpc: '2.0', id: 1, result: { block: 'cafe', height: 90 } }),
    });
    const app = makeApp();
    const c = makeCtx();

    const first = await app.fetch(rpcRequest(token, 'get_block', [90, true, []]), env, c.ctx);
    expect(first.status).toBe(200);
    await c.settle();

    // Advance 1 s so the second call flushes the batch and learns remaining = 0
    clock += QUOTA_FLUSH_INTERVAL_MS;
    const second = await app.fetch(rpcRequest(token, 'get_block', [90, true, []]), env, c.ctx);
    expect(second.status).toBe(200);
    await c.settle(); // DO now reports remaining = 0

    const third = await app.fetch(rpcRequest(token, 'get_block', [90, true, []]), env, c.ctx);
    expect(third.status).toBe(429);
    expect(third.headers.get('retry-after')).toBeTruthy();
    expect(((await third.json()) as any).error.code).toBe(-32005);
    expect(nodes.calls).toHaveLength(1); // no upstream call: the answer was cached
  });

  it('sovereign tier shards its quota bookkeeping across <tenant>:<shard> DOs', async () => {
    const limiter = new QuotaLimiter();
    const names: string[] = [];
    const bodies: unknown[] = [];
    const { ns } = makeDoNamespace((name, path, _method, body) => {
      if (path === '/consume') {
        names.push(name);
        bodies.push(body);
        return jsonRes(200, { remaining: 1000, reset_at: 0 });
      }
      return new Response(null, { status: 404 });
    });
    const env = { TENANT_DO: ns } as Env;
    const tier: TierConfig = { name: 'sovereign', burst_rps: 250, daily_quota: 1_000_000 };
    const waits: Promise<unknown>[] = [];
    const waitUntil = (p: Promise<unknown>) => waits.push(p);

    // shards = ceil(250/100) = 3; flushing is time-driven once per second.
    limiter.check(env, 'sov', tier, T0, waitUntil); // not due yet
    limiter.check(env, 'sov', tier, T0 + 1000, waitUntil); // shard 0 → "sov"
    limiter.check(env, 'sov', tier, T0 + 2000, waitUntil); // shard 1 → "sov:1"
    limiter.check(env, 'sov', tier, T0 + 3000, waitUntil); // shard 2 → "sov:2"
    await Promise.allSettled(waits);

    expect(names).toEqual(['sov', 'sov:1', 'sov:2']);
    // n is the batch size accumulated since the previous flush (the first
    // call was not yet due, so the first flush carries 2).
    expect(bodies).toEqual([
      { n: 2, daily_quota: 1_000_000 },
      { n: 1, daily_quota: 1_000_000 },
      { n: 1, daily_quota: 1_000_000 },
    ]);
  });

  it('QUOTA_FLUSH_BATCH=100 is the count-driven flush boundary for a sharded tenant (frozen clock)', async () => {
    expect(QUOTA_FLUSH_BATCH).toBe(100); // plan §3.2: batch flush every 100 reqs
    expect(QUOTA_FLUSH_INTERVAL_MS).toBe(1000); // …or every 1 s, whichever first
    const limiter = new QuotaLimiter();
    const { ns, calls } = makeDoNamespace((_name, path) => {
      if (path === '/consume') return jsonRes(200, { remaining: 1000, reset_at: 0 });
      return new Response(null, { status: 404 });
    });
    const env = { TENANT_DO: ns } as Env;
    // burst_rps 250 → shards = ceil(250/100) = 3, so the flush gate is
    // batch/interval-driven; unsharded tiers flush on every check instead.
    const tier: TierConfig = { name: 'sovereign', burst_rps: 250, daily_quota: 1_000_000 };
    const waits: Promise<unknown>[] = [];
    const waitUntil = (p: Promise<unknown>) => waits.push(p);
    const consumes = () => calls.filter((call) => call.path === '/consume');

    // Clock frozen at T0: now - last_flush never reaches
    // QUOTA_FLUSH_INTERVAL_MS (1 s), so the count-driven boundary is the
    // only trigger that can fire — fully deterministic, no wall-clock.
    for (let i = 0; i < QUOTA_FLUSH_BATCH - 1; i++) {
      limiter.check(env, 'sov', tier, T0, waitUntil);
    }
    // (a) 99 checks accumulate pending only: no /consume yet
    expect(consumes()).toHaveLength(0);

    limiter.check(env, 'sov', tier, T0, waitUntil); // 100th check → dueByBatch
    await Promise.allSettled(waits);
    // (b) exactly one /consume carrying the accumulated count, shard 0 = bare name
    expect(consumes()).toHaveLength(1);
    expect(consumes()[0].name).toBe('sov');
    expect(consumes()[0].body).toEqual({ n: 100, daily_quota: 1_000_000 });

    waits.length = 0;
    for (let i = 0; i < QUOTA_FLUSH_BATCH - 1; i++) {
      limiter.check(env, 'sov', tier, T0, waitUntil);
    }
    expect(consumes()).toHaveLength(1); // checks 101–199: pending only again

    limiter.check(env, 'sov', tier, T0, waitUntil); // 200th check
    await Promise.allSettled(waits);
    // (c) a second batch after the next 100, rotating to shard 1
    expect(consumes()).toHaveLength(2);
    expect(consumes()[1].name).toBe('sov:1');
    expect(consumes()[1].body).toEqual({ n: 100, daily_quota: 1_000_000 });
  });
});

// =============================================================== dispatch ====

describe('dispatch: quorum-tip ranking, single retry, both-fail 502', () => {
  it('fails over from a 5xx rank-1 node to rank-2 and tags mnr-failover: 1', async () => {
    const token = mint();
    const { env, kv } = makeEnv({
      snapshot: snapshot({
        nodes: [
          nodeHealth('a', { ema_latency_ms: 10 }),
          nodeHealth('b', { ema_latency_ms: 50 }),
          nodeHealth('c', { pruned: true }),
        ],
      }),
    });
    await seedTenant(kv, token);
    const nodes = stubNodes({
      a: () => '__500__',
      b: () => ({ jsonrpc: '2.0', id: 1, result: { status: 'OK', height: 100 } }),
    });

    const res = await makeApp().fetch(rpcRequest(token, 'get_info'), env);
    expect(res.status).toBe(200);
    expect(nodes.calls.map((call) => call.host)).toEqual(['a', 'b']);
    expect(res.headers.get('mnr-upstream')).toBe('b');
    expect(res.headers.get('mnr-failover')).toBe('1');
    expect(res.headers.get('mnr-verify')).toBe('none');
  });

  it('returns 502 JSON-RPC -32603 upstream error when every attempt fails', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    await seedTenant(kv, token);
    const nodes = stubNodes({ a: () => '__500__', b: () => '__500__' });

    const res = await makeApp().fetch(rpcRequest(token, 'get_info'), env);
    expect(res.status).toBe(502);
    const body = (await res.json()) as any;
    expect(body.error).toEqual({ code: -32603, message: 'upstream error' });
    expect(res.headers.get('mnr-verify')).toBe('none'); // overrides the transient "failed"
    // no third attempt: at most rank-1 and rank-2
    expect(nodes.calls.length).toBeLessThanOrEqual(2);
  });

  it('sends only the allow-listed headers to nodes (no client IP, no client UA)', async () => {
    const token = mint();
    const { env, kv } = makeEnv({
      snapshot: snapshot(),
      overrides: { ACCESS_CLIENT_ID: 'cid', ACCESS_CLIENT_SECRET: 'csec' },
    });
    await seedTenant(kv, token);
    const nodes = stubNodes();

    const res = await makeApp().fetch(
      new Request(`https://gw.test/v1/${token}/json_rpc`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-forwarded-for': '203.0.113.9',
          'cf-connecting-ip': '203.0.113.9',
          'x-real-ip': '203.0.113.9',
          'user-agent': 'evil-client/1.0',
          authorization: 'Basic ZmFrZTpmYWtl',
        },
        body: JSON.stringify(jsonRpc('get_info')),
      }),
      env,
    );
    expect(res.status).toBe(200);
    const sent = nodes.calls[0].headers;
    expect(sent['x-forwarded-for']).toBeUndefined();
    expect(sent['cf-connecting-ip']).toBeUndefined();
    expect(sent['x-real-ip']).toBeUndefined();
    expect(sent['authorization']).toBeUndefined();
    expect(sent['user-agent']).toBe('mnr-gateway-edge/1.0');
    expect(sent['accept']).toBe('application/json, application/octet-stream');
    expect(sent['content-type']).toBe('application/json');
    expect(sent['cf-access-client-id']).toBe('cid');
    expect(sent['cf-access-client-secret']).toBe('csec');
  });

  it('never routes to the pruned node unless prune=true is requested', async () => {
    const token = mint();
    const { env, kv } = makeEnv({
      snapshot: snapshot({
        nodes: [
          nodeHealth('a'),
          nodeHealth('b'),
          nodeHealth('c', { pruned: true, ema_latency_ms: 5 }),
        ],
      }),
    });
    await seedTenant(kv, token);
    const plain = stubNodes();
    await makeApp().fetch(rpcRequest(token, 'get_info'), env);
    expect(plain.calls.some((call) => call.host === 'c')).toBe(false);

    // Stream class + prune=true is the only path that admits node-c.
    const streams = stubNodes();
    await makeApp().fetch(
      new Request(`https://gw.test/v1/${token}/get_blocks.bin?prune=true`, {
        method: 'POST',
        body: '{}',
      }),
      env,
    );
    expect(streams.calls[0].path).toBe('/get_blocks.bin');
    expect(streams.calls[0].host).toBe('c');
  });

  it('skips off-quorum-tip nodes in normal mode and ranks by height when degraded', async () => {
    const token = mint();
    const { env, kv } = makeEnv({
      snapshot: snapshot({
        nodes: [
          nodeHealth('a', { on_quorum_tip: false, height: 90, ema_latency_ms: 1 }),
          nodeHealth('b', { on_quorum_tip: true, height: 100, ema_latency_ms: 50 }),
        ],
      }),
    });
    await seedTenant(kv, token);
    const normal = stubNodes();
    await makeApp().fetch(rpcRequest(token, 'get_info'), env);
    expect(normal.calls.map((call) => call.host)).toEqual(['b']);

    // Degraded (no quorum tip): highest height wins.
    const degradedEnv = makeEnv({
      snapshot: snapshot({
        degraded: true,
        quorum_tip: null,
        nodes: [
          nodeHealth('a', { height: 99 }),
          nodeHealth('b', { height: 105 }),
          nodeHealth('c', { pruned: true }),
        ],
      }),
    });
    await seedTenant(degradedEnv.kv, token);
    const degraded = stubNodes();
    await makeApp().fetch(rpcRequest(token, 'get_info'), degradedEnv.env);
    expect(degraded.calls[0].host).toBe('b');
  });
});

// ============================================================ snapshots =====

describe('health snapshot precedence and the 60 s refusal', () => {
  it('serves a fresh KV snapshot without consulting the GatewayState DO', async () => {
    const token = mint();
    const { env, kv, healthState } = makeEnv({ snapshot: snapshot({ generated_at: clock - 5_000 }) });
    await seedTenant(kv, token);
    stubNodes();
    const res = await makeApp().fetch(rpcRequest(token, 'get_info'), env);
    expect(res.status).toBe(200);
    expect(res.headers.get('mnr-health')).toBeNull();
    expect(healthState.calls).toHaveLength(0);
  });

  it('falls through to the GatewayState DO when the KV copy is past its trust window', async () => {
    const token = mint();
    const { env, kv } = makeEnv({
      snapshot: snapshot({ generated_at: clock - 40_000 }),
      doSnapshot: snapshot({ generated_at: clock - 5_000, epoch: 7 }),
    });
    await seedTenant(kv, token);
    stubNodes();
    const res = await makeApp().fetch(rpcRequest(token, 'get_info'), env);
    expect(res.status).toBe(200);
    expect(res.headers.get('mnr-health')).toBeNull();
  });

  it('read path resolves the GatewayState DO with the write-side GATEWAY_STATE_ID', async () => {
    const token = mint();
    // No KV snapshot at all → getSnapshot must take the DO read path.
    const { env, kv, healthState } = makeEnv({
      doSnapshot: snapshot({ generated_at: clock - 5_000 }),
    });
    await seedTenant(kv, token);
    stubNodes();
    const res = await makeApp().fetch(rpcRequest(token, 'get_info'), env);
    expect(res.status).toBe(200);
    // Assert on the stub's recorded idFromName argument: the read path must
    // use the SAME id constant the write side (HealthProber) publishes under.
    const readIds = healthState.calls.map((c) => c.name);
    expect(readIds).toContain(GATEWAY_STATE_ID);
    expect(healthState.calls.some((c) => c.name === GATEWAY_STATE_ID && c.path === '/snapshot')).toBe(true);
  });

  it('refuses snapshots older than 60 s: /healthz degraded, reads 503', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot({ generated_at: clock - 61_000 }) });
    await seedTenant(kv, token);
    stubNodes();
    const app = makeApp();

    const health = await app.fetch(new Request('https://gw.test/healthz'), env);
    expect(health.status).toBe(503);
    expect(await health.text()).toBe('degraded');

    const read = await app.fetch(rpcRequest(token, 'get_info'), env);
    expect(read.status).toBe(503);
    expect(((await read.json()) as any).error).toEqual({ code: -32000, message: 'no healthy nodes' });
    expect(61_000).toBeGreaterThan(SNAPSHOT_MAX_AGE_MS);
  });

  it('reports ok from /healthz when a fresh snapshot is available', async () => {
    const { env } = makeEnv({ snapshot: snapshot({ generated_at: clock - 1_000 }) });
    const res = await makeApp().fetch(new Request('https://gw.test/healthz'), env);
    expect(res.status).toBe(200);
    expect(await res.text()).toBe('ok');
  });

  it('serves /healthz 503 naming degraded mode when a FRESH snapshot is degraded', async () => {
    const { env } = makeEnv({
      snapshot: snapshot({ generated_at: clock - 1_000, degraded: true, quorum_tip: null }),
    });
    const res = await makeApp().fetch(new Request('https://gw.test/healthz'), env);
    expect(res.status).toBe(503);
    expect(await res.text()).toContain('degraded');
  });

  it('serves /healthz 503 when the snapshot is degraded AND stale', async () => {
    const { env } = makeEnv({
      snapshot: snapshot({ generated_at: clock - 61_000, degraded: true, quorum_tip: null }),
    });
    const res = await makeApp().fetch(new Request('https://gw.test/healthz'), env);
    expect(res.status).toBe(503);
  });

  it('refuses a fresh snapshot with an unknown schema version: /healthz 503, reads 503', async () => {
    const token = mint();
    // Fresh timestamp (1 s old, well inside both the 30 s trust window and the
    // 60 s refusal) but version 999 — the Worker must refuse it (plan §3.5).
    const { env, kv } = makeEnv({
      snapshot: snapshot({ generated_at: clock - 1_000, version: 999 }),
    });
    await seedTenant(kv, token);
    stubNodes();
    const app = makeApp();

    const health = await app.fetch(new Request('https://gw.test/healthz'), env);
    expect(health.status).toBe(503);
    expect(await health.text()).toBe('degraded');

    const read = await app.fetch(rpcRequest(token, 'get_info'), env);
    expect(read.status).toBe(503);
    expect(((await read.json()) as any).error).toEqual({ code: -32000, message: 'no healthy nodes' });
  });
});

// =============================================================== caching =====

describe('immutable + SWR cache with epoch keys and the tip−10 rule', () => {
  it('serves a get_block at height ≤ tip−10 from cache on the second call, first body readable', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot({ epoch: 0, quorum_tip: 100 }) });
    await seedTenant(kv, token);
    const nodes = stubNodes({
      a: () => ({ jsonrpc: '2.0', id: 1, result: { block: 'cafe', height: 90 } }),
    });
    const cache = new MemoryCache();
    const app = createApp({ cache, now });
    const send = () => app.fetch(rpcRequest(token, 'get_block', [90, true, []]), env);

    const first = await send();
    expect(first.status).toBe(200);
    // The deferred cache write must not steal the client's stream.
    const firstBody = (await first.json()) as any;
    expect(firstBody.result.block).toBe('cafe');

    expect(cache.puts).toHaveLength(1);
    expect(cache.puts[0].key.startsWith('e0:get_block:')).toBe(true);

    const second = await send();
    expect(second.status).toBe(200);
    expect(second.headers.get('mnr-cache')).toBe('hit');
    expect(second.headers.get('mnr-verify')).toBe('none');
    expect(((await second.json()) as any).result.block).toBe('cafe');
    expect(nodes.calls).toHaveLength(1); // the hit never reached a node
  });

  it('does not cache a get_block above tip−10', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot({ quorum_tip: 100 }) });
    await seedTenant(kv, token);
    const nodes = stubNodes({
      a: () => ({ jsonrpc: '2.0', id: 1, result: { block: 'beef' } }),
    });
    const cache = new MemoryCache();
    const app = createApp({ cache, now });

    await app.fetch(rpcRequest(token, 'get_block', [95, true, []]), env);
    await new Promise((r) => setTimeout(r, 0));
    expect(cache.puts).toHaveLength(0);

    await app.fetch(rpcRequest(token, 'get_block', [95, true, []]), env);
    expect(nodes.calls).toHaveLength(2);
  });

  it('suspends immutable cache writes while degraded', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot({ degraded: true, quorum_tip: null }) });
    await seedTenant(kv, token);
    stubNodes();
    const cache = new MemoryCache();
    await createApp({ cache, now }).fetch(rpcRequest(token, 'get_block', [90, true, []]), env);
    expect(cache.puts).toHaveLength(0);
  });

  it('caches SWR results under the snapshot epoch', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot({ epoch: 3 }) });
    await seedTenant(kv, token);
    const nodes = stubNodes({
      a: () => ({ jsonrpc: '2.0', id: 1, result: { status: 'OK', height: 100 } }),
    });
    const cache = new MemoryCache();
    const app = createApp({ cache, now });
    const send = () => app.fetch(rpcRequest(token, 'get_info'), env);

    expect((await send()).status).toBe(200);
    expect(cache.puts).toHaveLength(1);
    expect(cache.puts[0].key.startsWith('e3:get_info:')).toBe(true);

    const hit = await send();
    expect(hit.headers.get('mnr-cache')).toBe('hit');
    expect(nodes.calls).toHaveLength(1);
  });

  it('emits the published SWR triplet to clients and stores max-age=1 only', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot({ epoch: 3 }) });
    await seedTenant(kv, token);
    stubNodes({ a: () => ({ jsonrpc: '2.0', id: 1, result: { status: 'OK', height: 100 } }) });
    const cache = new MemoryCache();
    const app = createApp({ cache, now });
    const c = makeCtx();
    const send = () => app.fetch(rpcRequest(token, 'get_info'), env, c.ctx);

    // plan §3.3 SWR row: the client is told the ≤6 s / ≤15 s staleness bound
    const miss = await send();
    expect(miss.status).toBe(200);
    expect(miss.headers.get('cache-control')).toBe(
      'max-age=1, stale-while-revalidate=5, stale-if-error=15',
    );

    await c.settle(); // the deferred cache.put lands
    const stored = cache.map.get(cache.puts[0].key);
    expect(stored).toBeDefined();
    // the stored copy is what revalidates after 1 s — no triplet on it
    expect(stored!.headers.get('cache-control')).toBe('max-age=1');

    const hit = await send();
    expect(hit.headers.get('mnr-cache')).toBe('hit');
    expect(hit.headers.get('cache-control')).toBe(
      'max-age=1, stale-while-revalidate=5, stale-if-error=15',
    );
  });

  it('splits get_block_headers_range at the tip−10 safety line', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot({ epoch: 0, quorum_tip: 100 }) });
    await seedTenant(kv, token);
    const hexOf = (h: number) => h.toString(16).padStart(64, '0');
    const nodes = stubNodes({
      a: (body) => {
        const s = body?.params?.start_height ?? 0;
        const e = body?.params?.end_height ?? s;
        const headers = [];
        for (let h = s; h <= e; h++) {
          headers.push({ height: h, hash: hexOf(h), prev_hash: hexOf(Math.max(0, h - 1)) });
        }
        return { jsonrpc: '2.0', id: 1, result: { headers } };
      },
    });
    const cache = new MemoryCache();
    const app = createApp({ cache, now });
    const c = makeCtx();
    const range = (start_height: number, end_height: number) =>
      app.fetch(
        rpcRequest(token, 'get_block_headers_range', { start_height, end_height }),
        env,
        c.ctx,
      );

    // whole range at or below the line (10..80 ≤ 100−10): cacheable
    expect((await range(10, 80)).status).toBe(200);
    await c.settle();
    expect(cache.puts).toHaveLength(1);

    // range crossing the line (50..95): split at tip−10 (90) — immutable
    // prefix [50,90] is cached once while live suffix [91,95] stays uncached
    const r1 = await range(50, 95);
    expect(r1.status).toBe(200);
    await c.settle();
    const r2 = await range(50, 95);
    expect(r2.status).toBe(200);
    expect(r2.headers.get('mnr-cache')).toBe('partial');
    await c.settle();
    // cache puts: [10,80] + [50,90] (live [91,95] is never cached)
    expect(cache.puts).toHaveLength(2);
    // upstream calls: [10,80] (1) + [50,90] & [91,95] (2) + [91,95] live only (1) = 4
    expect(nodes.calls).toHaveLength(4);
    expect(nodes.calls[3].body.params).toEqual({ start_height: 91, end_height: 95 });
  });

  it('canCacheImmutable enforces the boundary, quorum, and degraded rules', () => {
    const snap = snapshot({ quorum_tip: 100, degraded: false });
    expect(TIP_SAFETY_DEPTH).toBe(10);
    expect(canCacheImmutable(snap, 90)).toBe(true);
    expect(canCacheImmutable(snap, 91)).toBe(false);
    expect(canCacheImmutable(snap, null)).toBe(false);
    expect(canCacheImmutable(snapshot({ quorum_tip: null }), 90)).toBe(false);
    expect(canCacheImmutable(snapshot({ degraded: true }), 90)).toBe(false);
    expect(cacheKey(7, 'get_block', 'abc')).toBe('e7:get_block:abc');
  });

  it('normalises node-specific get_info fields out of SWR results', () => {
    const raw: Record<string, unknown> = {
      status: 'OK',
      height: 100,
      incoming_connections_count: 8,
      outgoing_connections_count: 12,
      start_time: 123,
      update_available: false,
      white_peerlist_size: 7,
    };
    const norm = normalizeSwrResult(raw);
    for (const field of SWR_NORMALIZE_FIELDS) expect(norm[field]).toBeUndefined();
    expect(norm.status).toBe('OK');
    expect(norm.height).toBe(100);
    expect(raw.incoming_connections_count).toBe(8); // pure: input untouched
  });
});

// ============================================================= broadcast ====

describe('broadcast: send_raw_transaction fan-out', () => {
  it('relays to ≥1 node and reports mnr-relayed k/n', async () => {
    const token = mint();
    const { env, kv } = makeEnv({
      snapshot: snapshot({
        nodes: [nodeHealth('a'), nodeHealth('b'), nodeHealth('c', { pruned: false })],
      }),
    });
    await seedTenant(kv, token);
    const nodes = stubNodes({
      a: () => ({ jsonrpc: '2.0', id: 1, result: { status: 'OK' } }),
      b: () => ({ jsonrpc: '2.0', id: 1, error: { code: -32603, message: 'rejected' } }),
      c: () => ({ jsonrpc: '2.0', id: 1, result: { status: 'OK' } }),
    });

    const res = await makeApp().fetch(
      rpcRequest(token, 'send_raw_transaction', ['8901abcdef']),
      env,
    );
    expect(res.status).toBe(200);
    expect(res.headers.get('mnr-relayed')).toBe('2/3');
    expect(res.headers.get('mnr-verify')).toBe('none');
    expect(((await res.json()) as any).result).toEqual({ status: 'OK' });
    expect(nodes.calls.map((call) => call.path)).toEqual([
      '/send_raw_transaction',
      '/send_raw_transaction',
      '/send_raw_transaction',
    ]);
  });

  it('denies relay_tx instead of fanning it out (plan §3.3: restricted-gated, BROADCAST row withdrawn)', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot() }); // a,b healthy, c pruned
    await seedTenant(kv, token);
    const nodes = stubNodes({
      a: () => ({ jsonrpc: '2.0', id: 1, result: { status: 'OK', tx_hash: 'ab12' } }),
      b: () => ({ jsonrpc: '2.0', id: 1, result: { status: 'OK', tx_hash: 'ab12' } }),
    });

    const res = await makeApp().fetch(
      rpcRequest(token, 'relay_tx', { mode: 0, tx_as_hex: 'deadbeef' }),
      env,
    );
    // monerod gates relay_tx behind !m_restricted and every mesh node runs
    // --restricted-rpc, so the gateway must deny rather than fan it out. A
    // json-rpc-transport deny answers 200 + -32601 like monerod itself.
    const body = (await res.json()) as any;
    expect(res.status).toBe(200);
    expect(body.error.code).toBe(-32601);
    expect(body.error.message).toContain('method not allowed: relay_tx');
    expect(nodes.calls).toHaveLength(0);
  });

  it('propagates the first node error verbatim and reports 0/n when all reject', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot() }); // a,b healthy, c pruned
    await seedTenant(kv, token);
    const nodes = stubNodes({
      a: () => ({ jsonrpc: '2.0', id: 1, error: { code: -32603, message: 'bad tx' } }),
      b: () => ({ jsonrpc: '2.0', id: 1, error: { code: -32603, message: 'bad tx' } }),
    });

    const res = await makeApp().fetch(
      rpcRequest(token, 'send_raw_transaction', ['deadbeef']),
      env,
    );
    expect(res.status).toBe(200);
    expect(res.headers.get('mnr-relayed')).toBe('0/2');
    expect(((await res.json()) as any).error).toEqual({ code: -32603, message: 'bad tx' });
    expect(nodes.calls).toHaveLength(2);
  });
});

// ======================================================== method policy =====

describe('method policy surface', () => {
  it('classifies the plan §3.3 classes and denies unknown methods by default', () => {
    expect(lookup('get_block')?.class).toBe(Class.Immutable);
    expect(lookup('/get_info')?.class).toBe(Class.Swr);
    expect(lookup('get_info')?.class).toBe(Class.Swr);
    expect(lookup('/get_out.bin')).toBeUndefined();
    expect(lookupOrDeny('/get_outs.bin').class).toBe(Class.ImmutableConditional);
    expect(lookupOrDeny('/get_blocks.bin').class).toBe(Class.PassthroughStream);
    expect(lookupOrDeny('/send_raw_transaction').class).toBe(Class.Broadcast);
    expect(lookupOrDeny('get_connections').class).toBe(Class.Deny);
    expect(lookupOrDeny('/stop_mining').class).toBe(Class.Deny);
    expect(lookupOrDeny('check_tx_key').class).toBe(Class.NotDaemon);
    expect(lookupOrDeny('definitely_not_a_method').class).toBe(Class.Deny);
  });

  it('serves the wallet mempool listing /get_transaction_pool instead of denying it', async () => {
    // plan §3.3 PASSTHROUGH row: it sits beside its hash siblings and must not
    // fall to the <unknown> DENY fallback any more
    const info = lookupOrDeny('/get_transaction_pool');
    expect(info.method).toBe('/get_transaction_pool');
    expect(info.class).toBe(Class.Passthrough);
    expect(lookup('/get_transaction_pool_hashes.bin')?.class).toBe(Class.Passthrough);

    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    await seedTenant(kv, token);
    const nodes = stubNodes({
      a: () => ({ jsonrpc: '2.0', id: 1, result: { transactions: [], status: 'OK' } }),
    });
    const res = await makeApp().fetch(legacyRequest(token, '/get_transaction_pool'), env);
    expect(res.status).toBe(200);
    expect(nodes.calls).toHaveLength(1);
    expect(nodes.calls[0].path).toBe('/get_transaction_pool');
    expect(((await res.json()) as any).result).toEqual({ transactions: [], status: 'OK' });
  });

  it('returns wallet-rpc methods as JSON-RPC -32601 with an out-of-scope hint', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    await seedTenant(kv, token);
    const nodes = stubNodes();
    const res = await makeApp().fetch(rpcRequest(token, 'check_tx_key'), env);
    expect(res.status).toBe(200);
    const body = (await res.json()) as any;
    expect(body.error.code).toBe(-32601);
    expect(body.error.data.hint).toContain('wallet-rpc method');
    expect(body.error.data.hint).toContain('monero-wallet-rpc');
    expect(nodes.calls).toHaveLength(0);
  });

  it('denies admin JSON-RPC methods without contacting a node', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    await seedTenant(kv, token);
    const nodes = stubNodes();
    const res = await makeApp().fetch(rpcRequest(token, 'get_connections'), env);
    expect(res.status).toBe(200);
    const body = (await res.json()) as any;
    expect(body.error.code).toBe(-32601);
    expect(body.error.message).toBe('method not allowed: get_connections');
    expect(nodes.calls).toHaveLength(0);
  });

  it('denies admin legacy paths with 403 so wallets never misread the body', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    await seedTenant(kv, token);
    const nodes = stubNodes();
    const res = await makeApp().fetch(legacyRequest(token, '/stop_mining'), env);
    expect(res.status).toBe(403);
    expect(((await res.json()) as any).error.code).toBe(-32601);
    expect(nodes.calls).toHaveLength(0);
  });

  it('resolves the legacy last-segment method and dispatches it on its wire path', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    await seedTenant(kv, token);
    const nodes = stubNodes({
      a: () => ({ jsonrpc: '2.0', id: 1, result: { height: 100, status: 'OK' } }),
    });
    const res = await makeApp().fetch(legacyRequest(token, '/getheight'), env);
    expect(res.status).toBe(200);
    expect(nodes.calls[0].path).toBe('/getheight');
  });
});

// ============================================================ cron re-arm ====

describe('scheduled() cron', () => {
  it('re-arms the HealthProber singleton every minute', async () => {
    const prober = makeDoNamespace((_name, path) =>
      path === '/rearm' ? jsonRes(200, { rearmed: true }) : undefined,
    );
    const { env } = makeEnv({ snapshot: snapshot(), overrides: { HEALTH_PROBER: prober.ns } });
    await gateway.scheduled({} as ScheduledEvent, env, {} as ExecutionContext);
    expect(prober.calls).toHaveLength(1);
    expect(prober.calls[0].path).toBe('/rearm');
    expect(prober.calls[0].method).toBe('POST');
  });

  it('is a no-op when the HealthProber binding is absent', async () => {
    const { env } = makeEnv({ snapshot: snapshot() });
    await expect(gateway.scheduled({} as ScheduledEvent, env, {} as ExecutionContext)).resolves.toBeUndefined();
  });
});

// =========================================== Stage 1 wire & edge-case fixes ==

describe('Stage 1 wire-contract, binary, cache, and internal provisioning fixes', () => {
  it('preserves raw epee binary request bodies on /get_blocks.bin (stream) and /get_outs.bin (read)', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    await seedTenant(kv, token);
    const epee = new Uint8Array([0x01, 0x11, 0x01, 0x01, 0x01, 0x01, 0x02, 0x01, 0x01, 0xfe, 0x00, 0x42]);
    const nodes = stubNodes();
    const app = makeApp();

    const streamRes = await app.fetch(
      new Request(`https://gw.test/v1/${token}/get_blocks.bin`, {
        method: 'POST',
        headers: { 'content-type': 'application/octet-stream' },
        body: epee,
      }),
      env,
    );
    expect(streamRes.status).toBe(200);
    expect(nodes.calls[0].path).toBe('/get_blocks.bin');
    expect(nodes.calls[0].headers['content-type']).toBe('application/octet-stream');
    expect(Array.from(nodes.calls[0].rawBody ?? [])).toEqual(Array.from(epee));

    const outsRes = await app.fetch(
      new Request(`https://gw.test/v1/${token}/get_outs.bin`, {
        method: 'POST',
        headers: { 'content-type': 'application/octet-stream' },
        body: epee,
      }),
      env,
    );
    expect(outsRes.status).toBe(200);
    expect(nodes.calls[1].path).toBe('/get_outs.bin');
    expect(nodes.calls[1].headers['content-type']).toBe('application/octet-stream');
    expect(Array.from(nodes.calls[1].rawBody ?? [])).toEqual(Array.from(epee));
  });

  it('handles flat monerod legacy /send_raw_transaction responses and preserves response shape', async () => {
    const token = mint();
    const { env, kv } = makeEnv({
      snapshot: snapshot({ quorum_tip_hash: 'a'.repeat(64) }),
    });
    await seedTenant(kv, token);
    stubNodes({
      a: () => ({ status: 'OK', double_spend: false, fee_too_low: false }),
      b: () => ({ status: 'OK', double_spend: false, fee_too_low: false }),
    });
    const app = makeApp();

    // Legacy caller gets flat JSON back (no JSON-RPC wrapper).
    const legacyRes = await app.fetch(
      new Request(`https://gw.test/v1/${token}/send_raw_transaction`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ tx_as_hex: 'deadbeef', do_not_relay: false }),
      }),
      env,
    );
    expect(legacyRes.status).toBe(200);
    expect(legacyRes.headers.get('mnr-relayed')).toBe('2/2');
    expect(legacyRes.headers.get('mnr-verify')).toBe('ok');
    expect(await legacyRes.json()).toEqual({ status: 'OK', double_spend: false, fee_too_low: false });

    // JSON-RPC caller gets JSON-RPC 2.0 envelope with id preserved.
    const rpcRes = await app.fetch(
      new Request(`https://gw.test/v1/${token}/json_rpc`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ jsonrpc: '2.0', id: 77, method: 'send_raw_transaction', params: { tx_as_hex: 'deadbeef' } }),
      }),
      env,
    );
    expect(rpcRes.status).toBe(200);
    expect(rpcRes.headers.get('mnr-relayed')).toBe('2/2');
    expect(await rpcRes.json()).toEqual({
      jsonrpc: '2.0',
      id: 77,
      result: { status: 'OK', double_spend: false, fee_too_low: false },
    });
  });

  it('routes legacy /get_height and /getinfo as SWR and normalises flat legacy /get_info', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    await seedTenant(kv, token);
    const nodes = stubNodes({
      a: (_body, call) => {
        if (call.path === '/get_height') return { height: 100, status: 'OK' };
        return {
          height: 100,
          status: 'OK',
          incoming_connections_count: 12,
          outgoing_connections_count: 32,
          white_peerlist_size: 1000,
          update_available: false,
          start_time: 1700000000,
        };
      },
    });
    const app = makeApp();

    const hRes = await app.fetch(legacyRequest(token, '/get_height'), env);
    expect(hRes.status).toBe(200);
    expect(await hRes.json()).toEqual({ height: 100, status: 'OK' });

    const infoRes = await app.fetch(legacyRequest(token, '/getinfo'), env);
    expect(infoRes.status).toBe(200);
    const infoBody = (await infoRes.json()) as Record<string, unknown>;
    expect(infoBody.height).toBe(100);
    expect(infoBody.incoming_connections_count).toBeUndefined();
    expect(infoBody.start_time).toBeUndefined();
    expect(nodes.calls.map((c) => c.path)).toEqual(['/get_height', '/getinfo']);
  });

  it('SingleFlight lets concurrent callers read independent response bodies without stream locking', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    await seedTenant(kv, token);
    let upstreamCalls = 0;
    vi.stubGlobal('fetch', (async () => {
      upstreamCalls++;
      await new Promise((r) => setTimeout(r, 15));
      return jsonRes(200, { jsonrpc: '2.0', id: 1, result: { height: 100, status: 'OK' } });
    }) as unknown as typeof fetch);

    const app = makeApp();
    const [r1, r2] = await Promise.all([
      app.fetch(rpcRequest(token, 'get_info'), env),
      app.fetch(rpcRequest(token, 'get_info'), env),
    ]);
    expect(r1.status).toBe(200);
    expect(r2.status).toBe(200);
    expect(upstreamCalls).toBe(1);
    expect(((await r1.json()) as any).result.height).toBe(100);
    expect(((await r2.json()) as any).result.height).toBe(100);
  });

  it('preserves mnr-verify ok on cached IMMUTABLE hits when quorum tip hash is present', async () => {
    const token = mint();
    const { env, kv } = makeEnv({
      snapshot: snapshot({ quorum_tip: 100, quorum_tip_hash: 'b'.repeat(64) }),
    });
    await seedTenant(kv, token);
    stubNodes({
      a: () => ({ jsonrpc: '2.0', id: 1, result: { block_header: { height: 80, hash: 'c'.repeat(64) } } }),
    });
    const app = makeApp();
    const c = makeCtx();

    const first = await app.fetch(rpcRequest(token, 'get_block', [80]), env, c.ctx);
    expect(first.status).toBe(200);
    expect(first.headers.get('mnr-verify')).toBe('ok');
    await c.settle();

    const second = await app.fetch(rpcRequest(token, 'get_block', [80]), env, c.ctx);
    expect(second.status).toBe(200);
    expect(second.headers.get('mnr-cache')).toBe('hit');
    expect(second.headers.get('mnr-verify')).toBe('ok');
  });

  it('internal /provision and /kv/:key routes require EDGE_SERVICE_TOKEN and enforce tok:<sha256> scope', async () => {
    const token = mint();
    const hash = await tokenHash(token);
    const { env, kv, tenantDo } = makeEnv({
      snapshot: snapshot(),
      overrides: { EDGE_SERVICE_TOKEN: 'svc-secret-123' },
      tenantHandler: (_name, path) =>
        path === '/provision' ? jsonRes(200, { provisioned: true, valid_until: clock + 86_400_000 }) : undefined,
    });
    await kv.put(`tok:${hash}`, JSON.stringify({ tenant_id: 't_new', tier: 'pro', status: 'active', valid_until: clock + 86_400_000, token_hash: hash }));
    const app = makeApp();

    // Missing/wrong bearer → 401
    expect((await app.fetch(new Request('https://gw.test/provision', { method: 'POST', body: '{}' }), env)).status).toBe(401);
    expect((await app.fetch(new Request(`https://gw.test/kv/${encodeURIComponent(`tok:${hash}`)}`, { headers: { authorization: 'Bearer wrong' } }), env)).status).toBe(401);

    // Non-token KV key → 403 even with valid bearer
    const badKey = await app.fetch(
      new Request(`https://gw.test/kv/${encodeURIComponent('health:snapshot')}`, {
        headers: { authorization: 'Bearer svc-secret-123' },
      }),
      env,
    );
    expect(badKey.status).toBe(403);

    // Valid /provision forwards to TenantDO
    const prov = await app.fetch(
      new Request('https://gw.test/provision', {
        method: 'POST',
        headers: { authorization: 'Bearer svc-secret-123', 'content-type': 'application/json' },
        body: JSON.stringify({ tenant_id: 't_new', tier: 'pro', token_hash: hash, valid_until: clock + 86_400_000 }),
      }),
      env,
    );
    expect(prov.status).toBe(200);
    expect(tenantDo.calls.some((call) => call.name === 't_new' && call.path === '/provision')).toBe(true);

    // Valid /kv/tok:<sha256> returns the KV record
    const readBack = await app.fetch(
      new Request(`https://gw.test/kv/${encodeURIComponent(`tok:${hash}`)}`, {
        headers: { authorization: 'Bearer svc-secret-123' },
      }),
      env,
    );
    expect(readBack.status).toBe(200);
    expect((await readBack.json() as any).token_hash).toBe(hash);
  });

  it('TenantDO GET /state loads persisted state after DO eviction', async () => {
    const store = new Map<string, unknown>();
    const ctx = {
      storage: {
        get: async <T>(k: string) => store.get(k) as T | undefined,
        put: async (k: string, v: unknown) => {
          store.set(k, v);
        },
      },
    } as unknown as DurableObjectState;
    const do1 = new TenantDO(ctx, { now });
    const prov = await do1.fetch(
      new Request('https://tenant-do/provision', {
        method: 'POST',
        body: JSON.stringify({ tenant_id: 't_evict', tier: 'pro', token_hash: 'd'.repeat(64), valid_until: clock + 86_400_000 }),
      }),
    );
    expect(prov.status).toBe(200);

    // Fresh DO instance over the same storage simulates eviction + reload.
    const do2 = new TenantDO(ctx, { now });
    const st = await do2.fetch(new Request('https://tenant-do/state', { method: 'GET' }));
    expect(st.status).toBe(200);
    expect(((await st.json()) as any).tenant_id).toBe('t_evict');
  });

  it('H1/M4: mixed broadcast returns the accepting node body (not rank-1 rejection), and wraps all-reject legacy errors for JSON-RPC callers', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    await seedTenant(kv, token);

    // Mixed: rank-1 (a) rejects, rank-2 (b) accepts → must return b's OK body, NOT a's Failed body.
    stubNodes({
      a: () => ({ status: 'Failed', reason: 'not relayed' }),
      b: () => ({ status: 'OK', double_spend: false }),
    });
    const app = makeApp();
    const mixedRes = await app.fetch(
      new Request(`https://gw.test/v1/${token}/send_raw_transaction`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ tx_as_hex: 'deadbeef' }),
      }),
      env,
    );
    expect(mixedRes.status).toBe(200);
    expect(mixedRes.headers.get('mnr-relayed')).toBe('1/2');
    expect(mixedRes.headers.get('mnr-upstream')).toBe('b');
    expect(await mixedRes.json()).toEqual({ status: 'OK', double_spend: false });

    // All-reject from flat legacy monerod for a JSON-RPC caller → wrapped in JSON-RPC envelope.
    stubNodes({
      a: () => ({ status: 'Failed', double_spend: true }),
      b: () => ({ status: 'Failed', double_spend: true }),
    });
    const allReject = await app.fetch(
      new Request(`https://gw.test/v1/${token}/json_rpc`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ jsonrpc: '2.0', id: 42, method: 'send_raw_transaction', params: { tx_as_hex: 'bad' } }),
      }),
      env,
    );
    expect(allReject.status).toBe(200);
    expect(allReject.headers.get('mnr-relayed')).toBe('0/2');
    expect(await allReject.json()).toEqual({
      jsonrpc: '2.0',
      id: 42,
      result: { status: 'Failed', double_spend: true },
    });
  });

  it('M1: stale-snapshot fallbackNodes excludes pruned node-c on broadcast/stream unless prune=true', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: null }); // no snapshot → fallbackNodes
    await seedTenant(kv, token);
    const bcast = stubNodes({
      a: () => ({ status: 'OK' }),
      b: () => ({ status: 'OK' }),
      c: () => ({ status: 'OK' }),
    });
    const app = makeApp();
    const res = await app.fetch(
      new Request(`https://gw.test/v1/${token}/send_raw_transaction`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ tx_as_hex: 'aa' }),
      }),
      env,
    );
    expect(res.status).toBe(200);
    expect(res.headers.get('mnr-relayed')).toBe('2/2');
    expect(bcast.calls.map((c) => c.host)).toEqual(['a', 'b']);
  });

  it('M2: unknown legacy path returns HTTP 403 (not 200)', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    await seedTenant(kv, token);
    const res = await makeApp().fetch(legacyRequest(token, '/unknown_typo'), env);
    expect(res.status).toBe(403);
    expect(((await res.json()) as any).error.code).toBe(-32601);
  });

  it('M3: JSON-RPC incrementing ids hit cache and rewrite each caller id accurately', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot({ quorum_tip: 100 }) });
    await seedTenant(kv, token);
    const nodes = stubNodes({
      a: (body) => ({ jsonrpc: '2.0', id: body.id, result: { block: 'cafe', height: 80 } }),
    });
    const app = makeApp();
    const c = makeCtx();

    const r1 = await app.fetch(
      new Request(`https://gw.test/v1/${token}/json_rpc`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ jsonrpc: '2.0', id: 101, method: 'get_block', params: [80] }),
      }),
      env,
      c.ctx,
    );
    expect(r1.status).toBe(200);
    expect(((await r1.json()) as any).id).toBe(101);
    await c.settle();

    const r2 = await app.fetch(
      new Request(`https://gw.test/v1/${token}/json_rpc`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ jsonrpc: '2.0', id: 202, method: 'get_block', params: [80] }),
      }),
      env,
      c.ctx,
    );
    expect(r2.status).toBe(200);
    expect(r2.headers.get('mnr-cache')).toBe('hit');
    expect(((await r2.json()) as any).id).toBe(202);
    expect(nodes.calls).toHaveLength(1);
  });

  it('M7: HTTP 200 JSON-RPC error responses are never cached as IMMUTABLE', async () => {
    const token = mint();
    const { env, kv } = makeEnv({ snapshot: snapshot({ quorum_tip: 100 }) });
    await seedTenant(kv, token);
    const nodes = stubNodes({
      a: (_body, _call, n) =>
        n === 1
          ? { jsonrpc: '2.0', id: 1, error: { code: -5, message: 'transient error' } }
          : { jsonrpc: '2.0', id: 1, result: { block: 'cafe', height: 80 } },
    });
    const app = makeApp();
    const c = makeCtx();

    const first = await app.fetch(rpcRequest(token, 'get_block', [80]), env, c.ctx);
    expect(first.status).toBe(200);
    expect(((await first.json()) as any).error.code).toBe(-5);
    await c.settle();

    const second = await app.fetch(rpcRequest(token, 'get_block', [80]), env, c.ctx);
    expect(second.status).toBe(200);
    expect(second.headers.get('mnr-cache')).toBeNull();
    expect(((await second.json()) as any).result.block).toBe('cafe');
    expect(nodes.calls).toHaveLength(2);
  });

  it('Low: corrupt KV auth record returns 401 (not 500) and rotate updates token_hash', async () => {
    const token = mint();
    const hash = await tokenHash(token);
    const { env, kv } = makeEnv({ snapshot: snapshot() });
    await kv.put(`tok:${hash}`, '{not-valid-json');
    const bad = await makeApp().fetch(rpcRequest(token, 'get_info'), env);
    expect(bad.status).toBe(401);

    // Valid rotation writes new token_hash into new KV record
    await seedTenant(kv, token);
    const rot = await makeApp().fetch(
      new Request(`https://gw.test/v1/${token}/_gateway/rotate`, { method: 'POST' }),
      env,
    );
    expect(rot.status).toBe(200);
    const { token: rotatedToken } = (await rot.json()) as { token: string };
    const newHash = await tokenHash(rotatedToken);
    const stored = JSON.parse((await kv.get(`tok:${newHash}`))!) as Record<string, unknown>;
    expect(stored.token_hash).toBe(newHash);
  });
});
