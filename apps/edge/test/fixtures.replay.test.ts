/**
 * Recorded-fixture replay tests — goal #2252, Stage 1 plan §8.
 *
 * These tests exercise the real gateway code against raw monerod responses
 * captured from a live daemon, instead of synthesised payloads:
 *
 *   - stagenet: tests/fixtures/stagenet/* — recorded 2026-12-08 from the
 *     SHA-256-verified monerod v0.18.5.5 binary running offline on
 *     127.0.0.1:18091 (--stagenet --offline --restricted-rpc). See the
 *     fixtures README for node identity, capture method and known gaps.
 *   - mainnet: crates/core/fixtures/mainnet/* — the repo's pre-existing
 *     provenance-documented captures (2026-09-04, xmr-node.cakewallet.com),
 *     reused here unchanged.
 *
 * Coverage added on top of gateway.test.ts (38 tests) and health.test.ts
 * (25 tests): method classification of every captured method, token
 * parsing/hashing cross-checked against Node's OpenSSL SHA-256, burst-bucket
 * math driven by the shipped tier table, quorum-tip computation over real
 * tip hashes, reorg epoch bump replayed through HealthEngine with the real
 * get_info/get_last_block_header responses, and get_info normalisation over
 * the mainnet + stagenet payloads.
 */

import { createHash } from 'node:crypto';
import { readFileSync, readdirSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { describe, expect, it, vi } from 'vitest';

import { base58Encode, isToken, tokenHash } from '../src/auth';
import { dispatchRead } from '../src/dispatch';
import { TokenBucket, rateLimitResponse } from '../src/ratelimit';
import {
  Class,
  SWR_CACHE_CONTROL,
  SWR_NORMALIZE_FIELDS,
  lookup,
  lookupOrDeny,
  normalizeSwrResult,
} from '../src/methods';
import {
  type EngineDeps,
  type EngineStorage,
  HealthEngine,
  computeQuorumTip,
} from '../src/do/health/engine';
import { SNAPSHOT_KV_KEY } from '../src/do/health/engine';
import { DEFAULT_TIERS, KV_KEYS, type Env, type NodeHealth } from '../src/types';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const STAGENET = path.join(HERE, '../../../tests/fixtures/stagenet');
const MAINNET = path.join(HERE, '../../../crates/core/fixtures/mainnet');

function readText(file: string): string {
  return readFileSync(file, 'utf8');
}

function readJson<T = any>(file: string): T {
  return JSON.parse(readText(file)) as T;
}

const stagenetJson = (name: string) => readJson(path.join(STAGENET, 'json_rpc', `${name}.response.json`));
const stagenetReq = (name: string) => readJson(path.join(STAGENET, 'json_rpc', `${name}.request.json`));
const stagenetStatus = (name: string) =>
  readText(path.join(STAGENET, 'json_rpc', `${name}.http.status`)).trim();

const mainnetInfo = stagenetSafeRead(path.join(MAINNET, 'get_info.json'));
const mainnetHeader = stagenetSafeRead(path.join(MAINNET, 'get_last_block_header.json'));

/** Read a JSON file relative to an absolute path already computed. */
function stagenetSafeRead<T = any>(file: string): T {
  return JSON.parse(readFileSync(file, 'utf8')) as T;
}

interface ProbeLike {
  id: string;
  ok: boolean;
  height: number | null;
  top_block_hash: string | null;
  synchronized: boolean;
  busy_syncing: boolean;
  rtt_ms: number | null;
  last_error: string | null;
}

function probe(id: string, height: number | null, hash: string | null, ok = true): ProbeLike {
  return {
    id,
    ok,
    height,
    top_block_hash: hash,
    synchronized: true,
    busy_syncing: false,
    rtt_ms: 20,
    last_error: null,
  };
}

// --------------------------------------------------------- fixture sanity ---

describe('recorded fixture sanity', () => {
  it('stagenet captures are real HTTP 200 JSON-RPC responses from monerod v0.18.5.5', () => {
    // The capture script records one status file per call; every JSON-RPC
    // fixture in this directory came back 200 on the loopback daemon.
    const names = [
      'get_info',
      'get_last_block_header',
      'get_block_0',
      'get_block_header_by_height_0',
      'get_block_header_by_hash_genesis',
      'get_block_headers_range_0_0',
      'get_block_count',
      'get_fee_estimate',
      'hard_fork_info',
      'get_version',
      'get_output_histogram_0',
    ];
    for (const name of names) {
      expect(stagenetStatus(name), name).toBe('200');
      const body = stagenetJson(name);
      expect(body.jsonrpc, name).toBe('2.0');
      expect(body.result.status, name).toBe('OK');
    }
    // The node identifies itself as stagenet, offline and restricted — the
    // same posture as a production Stage 1 node.
    const info = stagenetJson('get_info').result;
    expect(info.nettype).toBe('stagenet');
    expect(info.stagenet).toBe(true);
    expect(info.mainnet).toBe(false);
    expect(info.offline).toBe(true);
    expect(info.restricted).toBe(true);
    expect(info.top_block_hash).toBe(
      '76ee3cc98646292206cd3e86f74d88b4dcc1d937088645e9b0cbca84b7ce74eb',
    );
  });

  it('mainnet fixtures carry the same response envelope', () => {
    expect(mainnetInfo.jsonrpc).toBe('2.0');
    expect(mainnetInfo.result.nettype).toBe('mainnet');
    expect(typeof mainnetInfo.result.height).toBe('number');
    expect(mainnetHeader.result.block_header.hash).toMatch(/^[0-9a-f]{64}$/);
  });
});

// -------------------------------------------------- method classification ---

describe('method classification over recorded methods', () => {
  const cases: Array<[string, string, Class]> = [
    ['get_block_0', 'get_block', Class.Immutable],
    ['get_block_header_by_height_0', 'get_block_header_by_height', Class.Immutable],
    ['get_block_header_by_hash_genesis', 'get_block_header_by_hash', Class.Immutable],
    ['get_block_headers_range_0_0', 'get_block_headers_range', Class.Immutable],
    ['get_output_histogram_0', 'get_output_histogram', Class.ImmutableConditional],
    ['get_info', 'get_info', Class.Swr],
    ['get_last_block_header', 'get_last_block_header', Class.Swr],
    ['get_block_count', 'get_block_count', Class.Swr],
    ['get_fee_estimate', 'get_fee_estimate', Class.Swr],
    ['hard_fork_info', 'hard_fork_info', Class.Swr],
    ['get_version', 'get_version', Class.Swr],
  ];

  it('every captured JSON-RPC method resolves to its policy class', () => {
    for (const [fixture, method, expected] of cases) {
      // The fixture's request body really names that method.
      expect(stagenetReq(fixture).method).toBe(method);
      const policy = lookup(method);
      expect(policy, method).toBeDefined();
      expect(policy!.class, method).toBe(expected);
      expect(policy!.transport, method).toBe('json-rpc');
    }
  });

  it('every recorded legacy capture replays through lookup() with its policy class', () => {
    // Fixture-driven: loop over EVERY tests/fixtures/stagenet/legacy/
    // *.request.json capture. request.json holds only the request body, so
    // the key→URL-path map is parsed from capture.sh's own `legacy <key>
    // <path> <body>` lines instead of re-typed here.
    const LEGACY = path.join(STAGENET, 'legacy');
    const capturedPaths = new Map<string, string>();
    for (const line of readText(path.join(STAGENET, 'capture.sh')).split('\n')) {
      const m = /^legacy\s+(\S+)\s+(\S+)\s/.exec(line);
      if (m) capturedPaths.set(m[1], m[2]);
    }
    // Expected policy class per recorded path, per apps/edge/src/methods.ts:
    //   /get_info                       swr('/get_info', 'legacy')             methods.ts:139
    //   /get_outs.bin                   outputsConditional(..., 'legacy')      methods.ts:152
    //   /get_o_indexes.bin               outputsConditional(..., 'legacy')      methods.ts:154
    //   /get_blocks.bin                 stream('/get_blocks.bin')             methods.ts:159
    //   /get_hashes.bin                 stream('/get_hashes.bin')             methods.ts:163
    //   /get_transaction_pool_hashes.bin passthrough(..., 'legacy')            methods.ts:170
    const expected: Record<string, Class> = {
      '/get_info': Class.Swr,
      '/get_transaction_pool_hashes.bin': Class.Passthrough,
      '/get_blocks.bin': Class.PassthroughStream,
      '/get_hashes.bin': Class.PassthroughStream,
      '/get_outs.bin': Class.ImmutableConditional,
      '/get_o_indexes.bin': Class.ImmutableConditional,
    };
    const requestFiles = readdirSync(LEGACY)
      .filter((f) => f.endsWith('.request.json'))
      .sort();
    // One capture per legacy() invocation in capture.sh — a seventh capture
    // file without an expected class entry fails this loop.
    expect(requestFiles.length).toBe(6);
    for (const file of requestFiles) {
      const key = file.replace(/\.request\.json$/, '');
      const requestPath = capturedPaths.get(key);
      expect(requestPath, `${key}: capture.sh records its URL path`).toBeDefined();
      // The recorded request body is real JSON, sitting next to the status.
      expect(() => readJson(path.join(LEGACY, file)), `${key}: request.json`).not.toThrow();
      // The captured HTTP status is recorded next to the request.
      const status = readText(path.join(LEGACY, `${key}.http.status`)).trim();
      expect(status, `${key}: http.status recorded`).toMatch(/^\d{3}$/);
      const policy = lookup(requestPath!);
      expect(policy, requestPath).toBeDefined();
      expect(policy!.class, requestPath).toBe(expected[requestPath!]);
      expect(policy!.transport, requestPath).toBe('legacy');
      // The four *.bin epee captures were recorded as HTTP 400 with 0-byte
      // bodies (capture-time gap: tests/fixtures/README.md "Known gaps" /
      // stagenet/meta.json gaps[] — genesis-only offline daemon), so for
      // those only the classification and the recorded status are asserted,
      // never a successful body.
      if (status === '400') {
        const ext = requestPath!.endsWith('.bin') ? 'bin' : 'json';
        expect(
          readFileSync(path.join(LEGACY, `${key}.response.${ext}`)).byteLength,
          `${key}: empty-body gap capture`,
        ).toBe(0);
      }
    }
  });

  it('wallet/admin methods stay denied even when they resemble captured names', () => {
    expect(lookupOrDeny('get_connections').class).toBe(Class.Deny);
    expect(lookupOrDeny('flush_txpool').class).toBe(Class.Deny);
    expect(lookupOrDeny('totally_unknown_method').class).toBe(Class.Deny);
  });

  it('SWR fixtures are governed by the <=6s normal / <=15s error staleness bound', () => {
    expect(lookup('get_info')!.class).toBe(Class.Swr);
    expect(SWR_CACHE_CONTROL).toBe(
      'max-age=1, stale-while-revalidate=5, stale-if-error=15',
    );
  });
});

// ------------------------------------------------- get_info normalisation ---

describe('get_info normalisation over recorded responses', () => {
  it('strips exactly the five node-specific fields from the stagenet get_info', () => {
    const original = stagenetJson('get_info').result as Record<string, unknown>;
    const normalized = normalizeSwrResult(original);

    for (const field of SWR_NORMALIZE_FIELDS) {
      expect(original, `raw fixture keeps ${field}`).toHaveProperty(field);
      expect(normalized, `normalised drops ${field}`).not.toHaveProperty(field);
    }
    expect(Object.keys(original).length - Object.keys(normalized).length).toBe(
      SWR_NORMALIZE_FIELDS.length,
    );
    // The consensus-bearing fields survive verbatim.
    expect(normalized.nettype).toBe('stagenet');
    expect(normalized.top_block_hash).toBe(original.top_block_hash);
    expect(normalized.height).toBe(original.height);
    expect(normalized.restricted).toBe(true);
  });

  it('strips the same fields from the mainnet get_info', () => {
    const original = mainnetInfo.result as Record<string, unknown>;
    const normalized = normalizeSwrResult(original);
    for (const field of SWR_NORMALIZE_FIELDS) {
      expect(normalized).not.toHaveProperty(field);
    }
    expect(normalized.nettype).toBe('mainnet');
    expect(normalized.height).toBe(3754776);
    expect(normalized.top_block_hash).toBe(
      '401f00ede03d0ad64f2dc2f8dd79807874cfcb40ea98e2d395e30961bd2b74f8',
    );
  });

  it('is pure: the recorded payloads are not mutated', () => {
    const raw = stagenetJson('get_info').result as Record<string, unknown>;
    const before = JSON.stringify(raw);
    normalizeSwrResult(raw);
    expect(JSON.stringify(raw)).toBe(before);
  });
});

// ---------------------------------------------- token parse / hash parity ---

describe('token parse + hash', () => {
  it('parses a real-format sub_ token and hashes it identically to OpenSSL SHA-256', async () => {
    // Deterministic 32-byte seed run through the production base58 encoder,
    // giving a token with the exact shape newToken() emits.
    const seed = Uint8Array.from({ length: 32 }, (_, i) => (i * 7 + 3) & 0xff);
    const token = `sub_${base58Encode(seed)}`;

    expect(isToken(token)).toBe(true);
    expect(token).toMatch(/^sub_[1-9A-HJ-NP-Za-km-z]{40,60}$/);

    const viaWebCrypto = await tokenHash(token);
    const viaNode = createHash('sha256').update(token).digest('hex');
    expect(viaWebCrypto).toBe(viaNode);
    expect(viaWebCrypto).toMatch(/^[0-9a-f]{64}$/);

    // Only the hash reaches KV: key shape is tok:<sha256hex>, and the raw
    // token never appears in the key.
    const key = KV_KEYS.tenantToken(viaWebCrypto);
    expect(key).toBe(`tok:${viaWebCrypto}`);
    expect(key).not.toContain(token);
  });

  it('rejects malformed token shapes', () => {
    expect(isToken('sub_')).toBe(false);
    expect(isToken('sub_0OIl')).toBe(false); // base58 excludes 0 O I l
    expect(isToken('SUB_1111111111111111111111111111111111111111')).toBe(false);
    expect(isToken('1111111111111111111111111111111111111111')).toBe(false);
  });
});

// --------------------------------------------------------- rate limiting ---

describe('burst bucket math over the shipped tier table', () => {
  it('capacity is 2x burst_rps and refills at burst_rps per second', () => {
    for (const tier of DEFAULT_TIERS) {
      const bucket = new TokenBucket(2 * tier.burst_rps, tier.burst_rps, 0);
      let allowed = 0;
      for (let i = 0; i < 2 * tier.burst_rps; i++) {
        if (bucket.tryConsume(0)) allowed++;
      }
      expect(allowed, `${tier.name} burst`).toBe(2 * tier.burst_rps);
      // Empty now: the next request at the same instant is refused.
      expect(bucket.tryConsume(0), `${tier.name} over-burst`).toBe(false);

      // After exactly one second the bucket holds burst_rps tokens again.
      let refilled = 0;
      for (let i = 0; i < tier.burst_rps; i++) {
        if (bucket.tryConsume(1000)) refilled++;
      }
      expect(refilled, `${tier.name} refill`).toBe(tier.burst_rps);
      expect(bucket.tryConsume(1000), `${tier.name} post-refill empty`).toBe(false);
    }
  });

  it('over-limit response is HTTP 429 with JSON-RPC -32005 and Retry-After', async () => {
    const res = rateLimitResponse(Date.now() + 4_000);
    expect(res.status).toBe(429);
    expect(res.headers.get('retry-after')).toMatch(/^\d+$/);
    const body = (await res.json()) as { error: { code: number; message: string } };
    expect(body.error.code).toBe(-32005);
    expect(body.error.message).toMatch(/rate limit/);
  });
});

// --------------------------------------------------- quorum tip replay ----

describe('quorum-tip computation over recorded tip hashes', () => {
  const stagenetHeader = stagenetJson('get_last_block_header').result.block_header;
  const mainnetTip = mainnetHeader.result.block_header;

  it('2 of 3 agreeing nodes form a quorum at the real recorded height/hash', () => {
    const q = computeQuorumTip([
      probe('a', stagenetHeader.height, stagenetHeader.hash),
      probe('b', stagenetHeader.height, stagenetHeader.hash),
      probe('c', stagenetHeader.height, mainnetTip.hash),
    ]);
    expect(q).toEqual({ height: stagenetHeader.height, hash: stagenetHeader.hash });
  });

  it('picks the highest height a majority agrees on', () => {
    // Two real mainnet tip records outrank one stagenet genesis record.
    const q = computeQuorumTip([
      probe('a', mainnetTip.height, mainnetTip.hash),
      probe('b', mainnetTip.height, mainnetTip.hash),
      probe('c', stagenetHeader.height, stagenetHeader.hash),
    ]);
    expect(q).toEqual({ height: mainnetTip.height, hash: mainnetTip.hash });
  });

  it('no majority (1-1-1) yields null -> degraded mode', () => {
    const third = 'f'.repeat(64);
    const q = computeQuorumTip([
      probe('a', stagenetHeader.height, stagenetHeader.hash),
      probe('b', stagenetHeader.height, mainnetTip.hash),
      probe('c', stagenetHeader.height, third),
    ]);
    expect(q).toBeNull();
  });

  it('failed probes do not contribute to quorum', () => {
    const q = computeQuorumTip([
      probe('a', stagenetHeader.height, stagenetHeader.hash),
      probe('b', null, null, false),
      probe('c', null, null, false),
    ]);
    expect(q).toBeNull();
  });
});

// ------------------------------------------- reorg detection via engine ----

class MapStorage implements EngineStorage {
  data = new Map<string, unknown>();
  alarm: number | null = null;
  async get<T>(name: string): Promise<T | undefined> {
    return this.data.get(name) as T | undefined;
  }
  async put(name: string, value: unknown): Promise<void> {
    this.data.set(name, value);
  }
  async getAlarm(): Promise<number | null> {
    return this.alarm;
  }
  async setAlarm(t: number): Promise<void> {
    this.alarm = t;
  }
}

describe('reorg detection replayed through HealthEngine', () => {
  it('bumps the cache epoch when the quorum hash at a height changes', async () => {
    const infoFixture = stagenetJson('get_info');
    const stagenetHeader = stagenetJson('get_last_block_header').result.block_header;
    const mainnetTip = mainnetHeader.result.block_header;

    // Which top hash each node reports this round. Round 1: a+b agree on the
    // recorded stagenet genesis hash. Round 2: a+b agree on the recorded
    // mainnet tip hash instead — a simulated reorg built from two real,
    // independently captured tip hashes (the offline stagenet chain cannot
    // produce a competing tip of its own).
    const round1: Record<string, string> = {
      'https://a.test': stagenetHeader.hash,
      'https://b.test': stagenetHeader.hash,
      'https://c.test': mainnetTip.hash,
    };
    const round2: Record<string, string> = {
      'https://a.test': mainnetTip.hash,
      'https://b.test': mainnetTip.hash,
      'https://c.test': stagenetHeader.hash,
    };
    let network: Record<string, string> = round1;
    let clock = 1_000;

    const storage = new MapStorage();
    const kvWrites: Array<[string, string]> = [];
    const published: unknown[] = [];
    const bumps: Array<[number, number]> = [];

    const deps: EngineDeps = {
      targets: [
        { id: 'a', url: 'https://a.test' },
        { id: 'b', url: 'https://b.test' },
        { id: 'c', url: 'https://c.test', pruned: true },
      ],
      now: () => clock,
      async fetch(url: string, init: { body: string; signal: AbortSignal }) {
        clock += 10; // 2 fetches per probe -> 20 ms RTT
        const req = JSON.parse(init.body) as { method: string };
        if (req.method === 'get_info') {
          return { status: 200, json: async () => infoFixture };
        }
        const hash = network[url];
        return {
          status: 200,
          json: async () => ({
            id: '1',
            jsonrpc: '2.0',
            result: {
              status: 'OK',
              block_header: { hash, height: stagenetHeader.height },
            },
          }),
        };
      },
      storage,
      async kvPut(key: string, body: string) {
        kvWrites.push([key, body]);
      },
      async publishGatewayState(snapshot) {
        published.push(snapshot);
      },
      onEpochBump(epoch: number, purgeAboveHeight: number) {
        bumps.push([epoch, purgeAboveHeight]);
      },
    };

    const engine = new HealthEngine(deps);

    const first = await engine.runRound();
    expect(first.degraded).toBe(false);
    expect(first.epoch).toBe(0);
    // The prober takes the height from get_info (the offline daemon reports
    // height=1) and the tip hash from get_last_block_header.
    expect(first.quorum_tip).toBe(infoFixture.result.height);
    expect(first.quorum_tip_hash).toBe(stagenetHeader.hash);
    expect(bumps).toHaveLength(0);
    // a and b are on the quorum tip; c is not (pruned flag is carried too).
    expect(first.nodes.find((n) => n.id === 'a')!.on_quorum_tip).toBe(true);
    expect(first.nodes.find((n) => n.id === 'b')!.on_quorum_tip).toBe(true);
    expect(first.nodes.find((n) => n.id === 'c')!.on_quorum_tip).toBe(false);
    expect(first.nodes.find((n) => n.id === 'c')!.pruned).toBe(true);
    // EMA seeded from the first measured RTT (all probes are concurrent, so
    // the exact sample depends on interleaving — it must be positive).
    for (const n of first.nodes) expect(n.ema_latency_ms).toBeGreaterThan(0);
    // Snapshot fanned out to KV + GatewayState.
    expect(kvWrites.at(-1)![0]).toBe(SNAPSHOT_KV_KEY);
    expect(JSON.parse(kvWrites.at(-1)![1]).epoch).toBe(0);
    expect(published).toHaveLength(1);

    network = round2;
    const second = await engine.runRound();
    expect(second.epoch).toBe(1);
    expect(second.quorum_tip_hash).toBe(mainnetTip.hash);
    expect(bumps).toEqual([[1, infoFixture.result.height - 20]]);
    expect(second.nodes.find((n) => n.id === 'a')!.on_quorum_tip).toBe(true);
    expect(second.nodes.find((n) => n.id === 'c')!.on_quorum_tip).toBe(false);
    expect(published).toHaveLength(2);
  });
});

// --------------------------------------- error-path replay (-5 capture) ---

describe('error-path replay of the get_output_distribution -5 capture', () => {
  it('surfaces the daemon JSON-RPC error through dispatchRead, not a fabricated success', async () => {
    // Recorded capture (tests/fixtures/stagenet/json_rpc/): HTTP 200 whose
    // body is a JSON-RPC error — the genesis-only chain cannot compute an
    // output distribution (tests/fixtures/README.md "Known gaps").
    expect(stagenetStatus('get_output_distribution_0_0')).toBe('200');
    const reqBody = stagenetReq('get_output_distribution_0_0');
    expect(reqBody.method).toBe('get_output_distribution');
    // Classified ImmutableConditional (methods.ts:156
    // outputsConditional('get_output_distribution', 'json-rpc')), so the
    // gateway runs its quorum validator on this method — but an error body
    // carries no block reference, so quorumValidator (index.ts:513) yields
    // 'none' and the daemon error must pass through untouched.
    expect(lookup('get_output_distribution')!.class).toBe(Class.ImmutableConditional);
    const recordedBody = readText(
      path.join(STAGENET, 'json_rpc', 'get_output_distribution_0_0.response.json'),
    );
    expect(stagenetJson('get_output_distribution_0_0').error).toEqual({
      code: -5,
      message: 'Failed to get output distribution',
    });

    // The real read-path function the gateway uses: dispatchRead
    // (apps/edge/src/dispatch.ts:203), fed the recorded request body; only
    // global fetch is stubbed to replay the recorded HTTP 200 response.
    const fetchStub = vi.fn(
      async (_input: string | URL | Request, _init?: RequestInit) =>
        new Response(recordedBody, {
          status: 200,
          headers: { 'content-type': 'application/json' },
        }),
    );
    vi.stubGlobal('fetch', fetchStub as unknown as typeof fetch);
    try {
      const genesisHash =
        '76ee3cc98646292206cd3e86f74d88b4dcc1d937088645e9b0cbca84b7ce74eb';
      const node: NodeHealth = {
        id: 'a',
        url: 'https://a.test',
        healthy: true,
        pruned: false,
        height: 1,
        top_block_hash: genesisHash,
        on_quorum_tip: true,
        ema_latency_ms: 10,
      };
      const outcome = await dispatchRead(
        {} as Env, // nodeHeaders only reads optional ACCESS_CLIENT_* fields
        [node],
        '/json_rpc',
        {
          method: 'POST',
          body: JSON.stringify(reqBody),
          contentType: 'application/json',
        },
        2000,
      );
      expect(outcome.failed).toBe(false);
      expect(outcome.retried).toBe(false);
      expect(outcome.response.status).toBe(200);
      // The daemon's error surfaces verbatim; no success is fabricated.
      const parsed = (await outcome.response.json()) as Record<string, unknown>;
      expect(parsed.error).toEqual({
        code: -5,
        message: 'Failed to get output distribution',
      });
      expect(parsed).not.toHaveProperty('result');
      // Exactly one upstream call, carrying the recorded request body to
      // /json_rpc unmodified.
      expect(fetchStub).toHaveBeenCalledTimes(1);
      expect(String(fetchStub.mock.calls[0][0])).toContain('/json_rpc');
      expect(JSON.parse(String(fetchStub.mock.calls[0][1]?.body))).toEqual(reqBody);
    } finally {
      vi.unstubAllGlobals();
    }
  });
});
