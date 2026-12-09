/**
 * Per-response quorum-tip validation tests — Stage 1 plan §3.3 IMMUTABLE
 * rule / audit gap G2 (fact #2612 criterion 7, fact #2603 baseline).
 *
 * Contract under test (this intent's edits):
 *  - HealthSnapshot carries `quorum_tip_hash` (src/types.ts), populated by
 *    the prober (do/health/engine.ts) and passed through getSnapshot.
 *  - dispatchRead accepts a ResponseValidator; an IMMUTABLE /
 *    IMMUTABLE-CONDITIONAL response whose block hash/height disagrees with
 *    the snapshot's quorum tip excludes that node for the request and lets
 *    the bounded rank-2 single-retry path try the next ranked node; if no
 *    tried node is on-tip the request gets JSON-RPC -32000.
 *  - `mnr-verify` carries the actual state ('ok'/'mismatch'/'none') on the
 *    dispatch and broadcast paths instead of a hard-coded 'none'.
 *
 * Fake KV / DO / fetch stubs only; no miniflare, no network.
 */

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { clearAuthCache, newToken, tokenHash } from '../src/auth';
import type { CacheStore } from '../src/cache';
import { buckets, createApp, quota } from '../src/index';
import {
  KV_KEYS,
  type Env,
  type HealthSnapshot,
  type NodeHealth,
  type TenantRecord,
} from '../src/types';

const A = 'https://a.test';
const B = 'https://b.test';
const C = 'https://c.test';
const T0 = 1_700_000_000_000;
const TIP_HASH = 'h1';

let clock = T0;
const now = () => clock;

// ------------------------------------------------------------------ fakes ---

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
  async match(key: string): Promise<Response | undefined> {
    const stored = this.map.get(key);
    return stored ? stored.clone() : undefined;
  }
  async put(key: string, response: Response): Promise<void> {
    this.map.set(key, response);
  }
}

function deadDoNamespace(): DurableObjectNamespace {
  return {
    idFromName: (name: string) => ({ name }),
    get: () => ({
      fetch: async () => new Response(null, { status: 404 }),
    }),
  } as unknown as DurableObjectNamespace;
}

function jsonRes(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json' },
  });
}

function makeEnv(snapshot?: HealthSnapshot | null): Env {
  const kv = new FakeKV();
  if (snapshot) kv.map.set(KV_KEYS.healthSnapshot, JSON.stringify(snapshot));
  return {
    MNR_KV: kv as unknown as KVNamespace,
    TENANT_DO: deadDoNamespace(),
    HEALTH_STATE: deadDoNamespace(),
    NODE_URLS: `${A},${B},${C}`,
  } as Env;
}

interface NodeCall {
  host: string;
  path: string;
  body: any;
}

type Responder = (body: any) => unknown;

/** Stub global fetch with per-host responders (host = first DNS label). */
function stubNodes(responders: Record<string, Responder> = {}): { calls: NodeCall[] } {
  const calls: NodeCall[] = [];
  const impl = async (input: any, init?: RequestInit) => {
    const url = typeof input === 'string' ? input : input.url;
    let body: any = null;
    if (init?.body !== undefined && init?.body !== null) {
      try {
        body = JSON.parse(String(init.body));
      } catch {
        body = String(init.body);
      }
    }
    const u = new URL(url);
    const host = u.hostname.split('.')[0];
    calls.push({ host, path: u.pathname, body });
    const r = responders[host]?.(body);
    if (r === undefined) {
      return jsonRes(200, { jsonrpc: '2.0', id: body?.id ?? 0, result: { status: 'OK' } });
    }
    return jsonRes(200, r);
  };
  vi.stubGlobal('fetch', impl as unknown as typeof fetch);
  return { calls };
}

function makeApp(): ReturnType<typeof createApp> {
  return createApp({ cache: new MemoryCache(), now });
}

// ------------------------------------------------------------- fixtures -----

function node(id: string, over: Partial<NodeHealth> = {}): NodeHealth {
  return {
    id,
    url: id === 'a' ? A : id === 'b' ? B : C,
    healthy: true,
    pruned: id === 'c',
    height: 100,
    top_block_hash: TIP_HASH,
    on_quorum_tip: true,
    ema_latency_ms: id === 'a' ? 10 : 50,
    ...over,
  };
}

/** Snapshot with a usable quorum tip: height 100, hash 'h1'; node a is
 *  rank 1 (lowest EMA), b rank 2, c pruned. */
function snap(over: Partial<HealthSnapshot> = {}): HealthSnapshot {
  return {
    version: 1,
    epoch: 0,
    generated_at: clock,
    quorum_tip: 100,
    quorum_tip_hash: TIP_HASH,
    degraded: false,
    nodes: [node('a'), node('b'), node('c')],
    ...over,
  };
}

function mint(): string {
  return newToken();
}

async function seedTenant(env: Env, token: string): Promise<void> {
  const record: TenantRecord = {
    tenant_id: 't1',
    tier: 'free',
    valid_until: T0 + 30 * 24 * 3600_000,
    status: 'active',
  };
  (env.MNR_KV as unknown as FakeKV).map.set(
    KV_KEYS.tenantToken(await tokenHash(token)),
    JSON.stringify(record),
  );
}

function rpcRequest(token: string, method: string, params?: unknown): Request {
  return new Request(`https://gw.test/v1/${token}/json_rpc`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }),
  });
}

/** Legacy wire-path form (/v1/<token><wire>) for methods registered legacy-only,
 *  e.g. /get_outs (IMMUTABLE-CONDITIONAL, methods.ts:152-153). */
function legacyRequest(token: string, wire: string, body: unknown): Request {
  return new Request(`https://gw.test/v1/${token}${wire}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
}

/** An IMMUTABLE get_block answer at the tip height. */
function blockAtTip(hash: string) {
  return {
    jsonrpc: '2.0',
    id: 1,
    result: { status: 'OK', block_header: { height: 100, hash, major_version: 1 } },
  };
}

beforeEach(() => {
  clock = T0;
  buckets.clear();
  quota.reset();
  clearAuthCache();
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

// ==================================================== quorum-tip validation ==

describe('per-response quorum-tip validation (gap G2)', () => {
  it('retries to rank-2 when the rank-1 node returns an off-tip hash at the tip', async () => {
    const env = makeEnv(snap());
    const token = mint();
    await seedTenant(env, token);
    const nodes = stubNodes({
      a: () => blockAtTip('FORKHASH'), // rank-1 is on a minority fork
      b: () => blockAtTip(TIP_HASH), // rank-2 is on the quorum tip
    });

    const res = await makeApp().fetch(rpcRequest(token, 'get_block', ['deadbeef']), env);

    expect(res.status).toBe(200);
    expect(res.headers.get('mnr-verify')).toBe('ok'); // outcome reflects rank-2
    expect(res.headers.get('mnr-upstream')).toBe('b');
    expect(res.headers.get('mnr-failover')).toBe('1');
    const body = (await res.json()) as any;
    expect(body.result.block_header.hash).toBe(TIP_HASH); // rank-2 body verbatim
    expect(nodes.calls.map((c) => c.host)).toEqual(['a', 'b']); // excluded, retried once
  });

  it('returns mnr-verify ok with no retry when the hash matches the quorum tip', async () => {
    const env = makeEnv(snap());
    const token = mint();
    await seedTenant(env, token);
    const nodes = stubNodes({ a: () => blockAtTip(TIP_HASH) });

    const res = await makeApp().fetch(rpcRequest(token, 'get_block', ['deadbeef']), env);

    expect(res.status).toBe(200);
    expect(res.headers.get('mnr-verify')).toBe('ok');
    expect(res.headers.get('mnr-upstream')).toBe('a');
    expect(res.headers.get('mnr-failover')).toBeNull();
    expect(nodes.calls.map((c) => c.host)).toEqual(['a']); // no second attempt
  });

  it('degrades to none (request still served) when the snapshot has no quorum_tip_hash', async () => {
    const env = makeEnv(snap({ quorum_tip_hash: undefined }));
    const token = mint();
    await seedTenant(env, token);
    const nodes = stubNodes({ a: () => blockAtTip('anything') });

    const res = await makeApp().fetch(rpcRequest(token, 'get_block', ['deadbeef']), env);

    expect(res.status).toBe(200); // not failed, just unverifiable
    expect(res.headers.get('mnr-verify')).toBe('none');
    expect(nodes.calls.map((c) => c.host)).toEqual(['a']);
  });

  it('returns JSON-RPC -32000 when no tried node is on the quorum tip', async () => {
    const env = makeEnv(snap());
    const token = mint();
    await seedTenant(env, token);
    const nodes = stubNodes({
      a: () => blockAtTip('FORKHASH'),
      b: () => blockAtTip('ALSO_FORK'),
    });

    const res = await makeApp().fetch(rpcRequest(token, 'get_block', ['deadbeef']), env);

    expect(res.status).toBe(503);
    expect(res.headers.get('mnr-verify')).toBe('mismatch');
    const body = (await res.json()) as any;
    expect(body.error.code).toBe(-32000);
    expect(body.error.message).toBe('no on-tip nodes');
    expect(nodes.calls.map((c) => c.host)).toEqual(['a', 'b']); // bounded: exactly two attempts
  });

  it('treats a node ahead of the quorum tip (height > tip) as a mismatch and retries', async () => {
    const env = makeEnv(snap());
    const token = mint();
    await seedTenant(env, token);
    const nodes = stubNodes({
      a: () => ({
        jsonrpc: '2.0',
        id: 1,
        result: { status: 'OK', block_header: { height: 101, hash: TIP_HASH } },
      }),
      b: () => blockAtTip(TIP_HASH),
    });

    const res = await makeApp().fetch(rpcRequest(token, 'get_block', ['deadbeef']), env);

    expect(res.status).toBe(200);
    expect(res.headers.get('mnr-verify')).toBe('ok');
    expect(nodes.calls.map((c) => c.host)).toEqual(['a', 'b']);
  });

  it('does not validate SWR responses (validator scoped to IMMUTABLE classes)', async () => {
    const env = makeEnv(snap());
    const token = mint();
    await seedTenant(env, token);
    const nodes = stubNodes({
      a: () => ({
        jsonrpc: '2.0',
        id: 1,
        result: { status: 'OK', header: { height: 100, hash: 'FORKHASH' } },
      }),
    });

    const res = await makeApp().fetch(rpcRequest(token, 'get_last_block_header'), env);

    expect(res.status).toBe(200);
    expect(res.headers.get('mnr-verify')).toBe('none'); // SWR carries no block ref rule
    expect(nodes.calls.map((c) => c.host)).toEqual(['a']); // no retry on SWR
  });

  // ── IMMUTABLE-CONDITIONAL class coverage (fact #3103: the half of the
  // validator gate at index.ts policy.class === ImmutableConditional had no
  // class-level test; get_outs is registered legacy-only, methods.ts:152) ──

  /** A get_outs answer carrying an extractable legacy top-level block ref
   *  (the extractBlockRef fallback container, index.ts). */
  function outsRef(hash: string) {
    return {
      jsonrpc: '2.0',
      id: 1,
      result: { unspent: true, next_unused: [], height: 100, hash },
    };
  }

  it('validates IMMUTABLE-CONDITIONAL get_outs: off-tip rank-1 excluded, rank-2 retry serves', async () => {
    const env = makeEnv(snap());
    const token = mint();
    await seedTenant(env, token);
    const nodes = stubNodes({
      a: () => outsRef('FORKHASH'), // rank-1 at the tip height but wrong hash
      b: () => outsRef(TIP_HASH), // rank-2 on the quorum tip
    });

    const res = await makeApp().fetch(
      legacyRequest(token, '/get_outs', { amounts: [] }),
      env,
    );

    expect(res.status).toBe(200);
    expect(res.headers.get('mnr-verify')).toBe('ok'); // outcome reflects rank-2
    expect(res.headers.get('mnr-upstream')).toBe('b');
    expect(res.headers.get('mnr-failover')).toBe('1');
    const body = (await res.json()) as any;
    expect(body.result.hash).toBe(TIP_HASH);
    expect(nodes.calls.map((c) => c.host)).toEqual(['a', 'b']); // excluded, retried once
  });

  it('get_outs with every tried node off the quorum tip → 503 -32000, mnr-verify mismatch', async () => {
    const env = makeEnv(snap());
    const token = mint();
    await seedTenant(env, token);
    const nodes = stubNodes({
      a: () => outsRef('FORKHASH'),
      b: () => outsRef('ALSO_FORK'),
    });

    const res = await makeApp().fetch(
      legacyRequest(token, '/get_outs', { amounts: [] }),
      env,
    );

    expect(res.status).toBe(503);
    expect(res.headers.get('mnr-verify')).toBe('mismatch');
    const body = (await res.json()) as any;
    expect(body.error.code).toBe(-32000);
    expect(body.error.message).toBe('no on-tip nodes');
    expect(nodes.calls.map((c) => c.host)).toEqual(['a', 'b']); // bounded: exactly two attempts
  });

  it('get_outs matching the quorum tip → mnr-verify ok, single node, no retry', async () => {
    const env = makeEnv(snap());
    const token = mint();
    await seedTenant(env, token);
    const nodes = stubNodes({ a: () => outsRef(TIP_HASH) });

    const res = await makeApp().fetch(
      legacyRequest(token, '/get_outs', { amounts: [] }),
      env,
    );

    expect(res.status).toBe(200);
    expect(res.headers.get('mnr-verify')).toBe('ok');
    expect(res.headers.get('mnr-upstream')).toBe('a');
    expect(res.headers.get('mnr-failover')).toBeNull();
    expect(nodes.calls.map((c) => c.host)).toEqual(['a']);
  });

  it('marks a broadcast mnr-verify ok when every accepting node is on the quorum tip', async () => {
    const env = makeEnv(snap());
    const token = mint();
    await seedTenant(env, token);
    stubNodes(); // default responder: result.status = 'OK' from both nodes

    const res = await makeApp().fetch(
      rpcRequest(token, 'send_raw_transaction', { tx_as_hex: 'aa' }),
      env,
    );

    expect(res.status).toBe(200);
    expect(res.headers.get('mnr-verify')).toBe('ok');
    expect(res.headers.get('mnr-relayed')).toMatch(/^\d+\/\d+$/);
  });
});