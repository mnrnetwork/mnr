/**
 * gateway-edge — mnr Stage 1 request path (plan §3).
 *
 * Hono Worker: path-token / Basic-auth → two-layer rate limit → method
 * policy → cache (immutable/SWR) or dispatch (retry-once failover) or
 * broadcast (send_raw_transaction fan-out) → quorum annotation.
 *
 * Logging policy (plan §3.6): the request path is NEVER logged (it contains
 * the token); error paths use only the 8-char sha256(token) prefix.
 */

import { Hono } from 'hono';
import {
  authenticate,
  clearAuthCache,
  extractToken,
  isToken,
  jsonRpcError,
  newToken,
  ROTATION_GRACE_MS,
  tokenHash,
  type AuthResult,
} from './auth';
import {
  cacheKey,
  canCacheImmutable,
  defaultCacheStore,
  hitCacheControl,
  SingleFlight,
  swrHeaders,
  type CacheStore,
} from './cache';
import { broadcastRawTransaction } from './broadcast';
import {
  dispatchRead,
  fallbackNodes,
  fetchNode,
  getSnapshot,
  jsonResponse,
  nodeHeaders,
  rankNodes,
  type ResponseValidator,
  type SnapshotSource,
  type VerifyState,
} from './dispatch';
import { recordMetrics } from './metrics';
import {
  QuotaLimiter,
  rateLimitResponse,
  tierConfig,
  TokenBucket,
} from './ratelimit';
import { Class, lookupOrDeny, normalizeSwrResult, TIP_SAFETY_DEPTH, type Policy } from './methods';
import { KV_KEYS, type Env, type HealthSnapshot, type NodeHealth } from './types';
import { HEALTH_PROBER_ID } from './do/HealthProber';

// wrangler resolves DO bindings by re-exporting the classes from the
// entrypoint (fact 2388: `wrangler dev` failed with "not exported in your
// entrypoint file: GatewayState, HealthProber, TenantDO").
export { GatewayState } from './do/GatewayState';
export { HealthProber, rearmFromCron } from './do/HealthProber';
export { TenantDO } from './do/TenantDO';

/** Isolate-local rate-limit state (token buckets + quota counters). */
export const buckets = new Map<string, TokenBucket>();
export const quota = new QuotaLimiter();
const flight = new SingleFlight();

interface RpcBody {
  jsonrpc?: string;
  id?: unknown;
  method?: string;
  params?: unknown;
}

/** Minimal view of the Hono context the request path needs (testable). */
export interface CtxLike {
  env: Env;
  req: {
    url: string;
    method: string;
    header(name: string): string | undefined;
    json<T = unknown>(): Promise<T>;
  };
  /**
   * Hono v5 exposes `executionCtx` (the getter throws when absent); keep the
   * older `executionContext` alias for hand-rolled contexts in tests.
   */
  executionCtx?: { waitUntil(p: Promise<unknown>): void };
  executionContext?: { waitUntil(p: Promise<unknown>): void };
}

function waitUntilFor(c: CtxLike, p: Promise<unknown>): void {
  let ctx: { waitUntil?(p: Promise<unknown>): void } | undefined;
  try {
    // `executionCtx` is a throwing getter on a real Hono context.
    ctx = c.executionContext ?? c.executionCtx;
  } catch {
    ctx = undefined;
  }
  try {
    if (ctx && typeof ctx.waitUntil === 'function') {
      ctx.waitUntil(p);
      return;
    }
  } catch {
    /* fall through */
  }
  // No portable waitUntil (plain-Node tests): keep the rejection handled.
  p.catch(() => undefined);
}

/** Build the app (tests inject a cache store and a clock). */
export function createApp(opts: {
  cache?: CacheStore;
  now?: () => number;
} = {}): Hono<{ Bindings: Env }> {
  const app = new Hono<{ Bindings: Env }>();
  const now = opts.now ?? (() => Date.now());
  const cache = opts.cache ?? defaultCacheStore();

  app.get('/healthz', async (c) => {
    const snap = await getSnapshot(c.env, now());
    if (snap.source === 'fallback') {
      // No usable snapshot at all (missing / stale / unknown version).
      return c.text('degraded', 503);
    }
    // Plan §3.5 degraded mode: a FRESH snapshot with degraded=true has no
    // quorum tip (IMMUTABLE verification suspended), so report 503 naming
    // degraded mode instead of a misleading 200 'ok'.
    if (snap.snapshot?.degraded === true) {
      return c.text('degraded mode: no quorum tip', 503);
    }
    return c.text('ok', 200);
  });

  // /v1/<token>/<method> — path-token form (json_rpc and legacy paths)
  app.all('/v1/:token/*', (c) => handle(c as unknown as CtxLike, now, cache));
  // /v1/<token> — bare token path
  app.all('/v1/:token', (c) => handle(c as unknown as CtxLike, now, cache));
  // /v1/<method> — Basic-auth form (no token in path)
  app.all('/v1/*', (c) => handle(c as unknown as CtxLike, now, cache));

  return app;
}

async function handle(c: CtxLike, nowFn: () => number, cache: CacheStore): Promise<Response> {
  const url = new URL(c.req.url);
  const now = nowFn();

  // 1. Auth (plan §3.1)
  const rawToken = extractToken(url, c.req.header('authorization') ?? null);
  if (rawToken === null) {
    return jsonResponse(401, jsonRpcError(-32001, 'invalid token'));
  }
  const auth = await authenticate(c.env, rawToken, now);
  if ('status' in auth) {
    return jsonResponse(auth.status, auth.body);
  }

  // 2. Rotation endpoint (plan §3.1): POST /v1/<token>/_gateway/rotate
  const segs = url.pathname.replace(/^\/v1\//, '').split('/').filter(Boolean);
  // Whether the first segment is a credential must be decided from the path
  // itself, not the matched Hono route: `/v1/<method>` (Basic auth) also
  // matches `/v1/:token`. Otherwise the method segment is silently dropped.
  const pathHasToken = isToken(segs[0] ?? '');
  const afterToken = pathHasToken ? segs.slice(1) : segs;
  if (afterToken[0] === '_gateway' && afterToken[1] === 'rotate' && c.req.method === 'POST') {
    return rotate(c.env, auth, now);
  }

  // 3. Method extraction
  const methodInfo = await extractMethod(c, segs, afterToken, pathHasToken);
  if (methodInfo.error) return methodInfo.error;

  const policy = lookupOrDeny(methodInfo.name);

  // 4. Deny / not-daemon (plan §3.3): JSON-RPC callers get -32601 in a 200
  //    like monerod; legacy paths get 403 so a wallet never mistakes the
    // body for a daemon answer (stage-0 ingress convention).
  if (policy.class === Class.Deny || policy.class === Class.NotDaemon) {
    recordMetrics(c.env, { method: policy.method, tenant_handle: handleOf(auth), outcome: 'deny' });
    const msg =
      policy.class === Class.NotDaemon
        ? `method not found: ${policy.method}. ${policy.hint ?? ''}`.trim()
        : `method not allowed: ${policy.method}`;
    const body = jsonRpcError(-32601, msg, { hint: policy.hint ?? 'daemon RPC only' });
    if (policy.transport === 'json-rpc') {
      return jsonResponse(200, body, { 'mnr-verify': 'none' });
    }
    return jsonResponse(403, body, { 'mnr-verify': 'none' });
  }

  // 5. Burst bucket (plan §3.2 layer 1)
  const tier = tierConfig(c.env, auth.tier);
  let bucket = buckets.get(auth.tenant_id);
  if (!bucket) {
    bucket = new TokenBucket(2 * tier.burst_rps, tier.burst_rps, now);
    buckets.set(auth.tenant_id, bucket);
  }
  if (!bucket.tryConsume(now)) {
    recordMetrics(c.env, { method: policy.method, tenant_handle: handleOf(auth), outcome: 'ratelimited' });
    return rateLimitResponse(now + 1000);
  }

  // 6. Quota (plan §3.2 layer 2): counts *all* requests, cached or not, so it
  //    runs BEFORE the cache-hit early return below. A cache hit only touches
  //    local counters (the DO flush is deferred through waitUntil), but an
  //    over-quota tenant is no longer served out of cache for free.
  const q = quota.check(c.env, auth.tenant_id, tier, now, (p) => waitUntilFor(c, p));
  if (!q.allowed) {
    recordMetrics(c.env, { method: policy.method, tenant_handle: handleOf(auth), outcome: 'ratelimited' });
    return rateLimitResponse(q.reset_at || now + 60_000);
  }

  // Health snapshot first: the cache epoch and quorum rules both come from it.
  const snap = await getSnapshot(c.env, now);
  const snapshot: HealthSnapshot | null = snap.snapshot;

  // 7. Cache-hit path (plan §3.2): local accounting only, no DO touch.
  if (
    policy.class === Class.Swr ||
    policy.class === Class.Immutable ||
    policy.class === Class.ImmutableConditional
  ) {
    const ck = await cacheKeyFor(policy, methodInfo, snapshot);
    if (ck) {
      const hit = await cache.match(ck);
      if (hit) {
        // workerd serves caches.default hits with IMMUTABLE headers, so
        // clone()+set() throws ("Can't modify immutable headers", seen in the
        // wrangler dev log during the fixture smoke run). Copy the headers
        // into a fresh mutable set on a new Response; the stored copy stays
        // untouched in the cache for the next hit.
        const headers = new Headers(hit.headers);
        headers.set('mnr-cache', 'hit');
        headers.set('mnr-verify', 'none');
        if (policy.class === Class.Swr) {
          // The stored copy carries max-age=1 (its own freshness); the client
          // still learns the published staleness bound (plan §3.3 SWR row).
          for (const [name, value] of Object.entries(swrHeaders())) headers.set(name, value);
        }
        return new Response(hit.body, {
          status: hit.status,
          statusText: hit.statusText,
          headers,
        });
      }
    }
  }

  // 8. Dispatch by class (plan §3.3/§3.4)
  if (policy.class === Class.Broadcast) {
    // monerod serves a tx write on a legacy path, whose handler deserialises
    // the HTTP body straight into the request struct — so a JSON-RPC caller's
    // envelope has to be unwrapped to its params before the fan-out posts it
    // (plan §3.3 BROADCAST row: fan out to every node, >=1 OK wins).
    const legacy = methodInfo.transport === 'legacy';
    const wirePath = legacy ? methodInfo.wirePath : BROADCAST_WIRE_PATH;
    const body = legacy ? methodInfo.body : unwrapRpcParams(methodInfo.body);
    const out = await broadcastRawTransaction(
      c.env,
      snapshot,
      body,
      fallbackNodes(c.env),
      wirePath,
    );
    recordMetrics(c.env, { method: policy.method, tenant_handle: handleOf(auth), outcome: 'relay' });
    return out.response;
  }

  if (policy.class === Class.PassthroughStream) {
    const allowPruned = wantsPruned(url);
    const ranked = rankNodes(snapshot, allowPruned);
    const nodes = ranked.length > 0 ? ranked : fallbackNodes(c.env);
    const res = await dispatchStream(c, nodes, methodInfo, url);
    recordMetrics(c.env, { method: policy.method, tenant_handle: handleOf(auth), outcome: 'miss' });
    return res;
  }

  // SWR / IMMUTABLE / IMMUTABLE-CONDITIONAL / PASSTHROUGH → single node on
  // quorum tip, retry-once failover (plan §3.4).
  const rankedAll = rankNodes(snapshot, false);
  const ranked =
    snapshot && !snapshot.degraded && snapshot.quorum_tip !== null
      ? rankedAll.filter((n) => n.on_quorum_tip)
      : rankedAll;
  const use = ranked.length > 0 ? ranked : rankedAll;

  const outcome = await flight.run(
    `dispatch:${policy.method}:${hashOf(methodInfo)}`,
    () => dispatchOnce(c, policy, methodInfo, use, snap.source, snapshot),
  );
  recordMetrics(c.env, {
    method: policy.method,
    tenant_handle: handleOf(auth),
    outcome: outcome.status >= 500 ? 'error' : 'miss',
  });

  // cache writes (plan §3.3): IMMUTABLE below the tip−10 safety line — for a
  // range request that means the WHOLE range must sit at or below the line,
  // otherwise the answer above the line would be frozen too (the range is then
  // passed through on every call). SWR always (1/5/15 headers, stored copy
  // max-age=1). Both best-effort via waitUntil.
  if (outcome.ok && snapshot) {
    if (
      policy.class === Class.Immutable ||
      policy.class === Class.ImmutableConditional
    ) {
      if (canCacheImmutableResponse(policy, methodInfo, snapshot)) {
        const ck = await cacheKeyFor(policy, methodInfo, snapshot);
        if (ck) {
          // clone() before the deferred put: wrapping outcome.response.body
          // would lock the stream and make the client's response unreadable.
          const toCache = outcome.response.clone();
          // Stored freshness is max-age=1 (immutable data is re-verified by
          // the epoch key after a reorg); the client-facing triplet is
          // re-applied on the hit path.
          toCache.headers.set('cache-control', hitCacheControl());
          waitUntilFor(
            c,
            cache.put(ck, toCache, { ttlSeconds: 2_592_000 }).catch(() => undefined),
          );
        }
      }
    } else if (policy.class === Class.Swr) {
      const ck = await cacheKeyFor(policy, methodInfo, snapshot);
      if (ck) {
        const toCache = outcome.response.clone();
        // The stored entry must expire after 1 s so the next request
        // revalidates; the client keeps the published 1/5/15 triplet.
        toCache.headers.set('cache-control', hitCacheControl());
        waitUntilFor(c, cache.put(ck, toCache, { ttlSeconds: 1 }).catch(() => undefined));
      }
    }
  }
  return outcome.response;
}

/** JSON-RPC methods whose params are a {start_height,end_height} range. */
const RANGE_METHODS = new Set(['get_block_headers_range', 'getblockheadersrange']);

/**
 * Plan §3.3: "Range requests are split at the safety line." A single JSON
 * range answer cannot be partially cached, so the rule is applied strictly —
 * cache the range only when EVERY height it covers is at or below
 * quorum_tip − TIP_SAFETY_DEPTH; a range crossing the line passes through
 * uncached rather than freezing the above-the-line headers.
 */
function canCacheImmutableResponse(
  policy: Policy,
  methodInfo: MethodInfo,
  snapshot: HealthSnapshot,
): boolean {
  if (!RANGE_METHODS.has(policy.method)) {
    return canCacheImmutable(snapshot, requestedHeight(methodInfo));
  }
  const bounds = rangeBounds(methodInfo.body);
  if (bounds === null) return false; // unknown shape → do not cache
  if (snapshot.degraded || snapshot.quorum_tip === null) return false;
  return bounds.end <= snapshot.quorum_tip - TIP_SAFETY_DEPTH;
}

/**
 * Height range of a range request. monerod takes
 * `{"start_height":n,"end_height":m}`; the array form `[n,m,...]` is accepted
 * too. Returns null when neither bound is a number.
 */
function rangeBounds(body: unknown): { start: number; end: number } | null {
  const p =
    body && typeof body === 'object' ? (body as RpcBody).params : undefined;
  if (Array.isArray(p)) {
    const start = typeof p[0] === 'number' ? (p[0] as number) : null;
    if (start === null) return null;
    const end = typeof p[1] === 'number' ? (p[1] as number) : start;
    return { start, end };
  }
  if (p && typeof p === 'object') {
    const rec = p as Record<string, unknown>;
    const start = typeof rec.start_height === 'number' ? (rec.start_height as number) : null;
    if (start === null) return null;
    const end = typeof rec.end_height === 'number' ? (rec.end_height as number) : start;
    return { start, end };
  }
  return null;
}

interface DispatchResult {
  response: Response;
  status: number;
  ok: boolean;
}

/** One upstream attempt with retry-once already inside dispatchRead. */
async function dispatchOnce(
  c: CtxLike,
  policy: Policy,
  methodInfo: MethodInfo,
  ranked: NodeHealth[],
  snapSource: SnapshotSource['source'],
  snapshot: HealthSnapshot | null,
): Promise<DispatchResult> {
  if (ranked.length === 0) {
    const response = jsonResponse(503, {
      jsonrpc: '2.0',
      error: { code: -32000, message: 'no healthy nodes' },
    });
    return { response, status: 503, ok: false };
  }
  const path = methodInfo.transport === 'json-rpc' ? '/json_rpc' : methodInfo.wirePath;
  // Per-response quorum-tip validation (plan §3.3 IMMUTABLE rule, audit
  // gap G2): only IMMUTABLE and IMMUTABLE-CONDITIONAL bodies carry a block
  // reference comparable against the snapshot's quorum tip; other classes
  // keep the 'none' verification state.
  const validate: ResponseValidator | undefined =
    policy.class === Class.Immutable || policy.class === Class.ImmutableConditional
      ? quorumValidator(snapshot)
      : undefined;
  const res = await dispatchRead(
    c.env,
    ranked,
    path,
    { method: 'POST', body: JSON.stringify(methodInfo.body), contentType: 'application/json' },
    policy.timeout_ms,
    validate,
  );
  let out = res.response;
  // normalise node-specific fields on SWR results (plan §3.3)
  if (policy.class === Class.Swr && res.response.ok) {
    try {
      const parsed = (await res.response.clone().json()) as RpcBody & {
        result?: Record<string, unknown>;
      };
      if (parsed && typeof parsed === 'object' && parsed.result && typeof parsed.result === 'object') {
        const norm = normalizeSwrResult(parsed.result);
        out = jsonResponse(res.response.status, { ...parsed, result: norm });
      }
    } catch {
      /* not JSON → pass through */
    }
  }
  const fh = new Headers(out.headers);
  fh.set('mnr-upstream', res.node.id);
  // Actual per-response verification state from dispatchRead ('ok' when a
  // quorum validator ran and the block matched the tip, 'mismatch' when no
  // tried node was on-tip, 'none' for non-validated classes) — replaces the
  // hard-coded 'none' (audit gap G2).
  fh.set('mnr-verify', res.verify);
  // plan §3.3 SWR row: the client is told the published staleness bound
  // (max-age=1, stale-while-revalidate=5, stale-if-error=15) instead of the
  // no-store that jsonResponse() puts on every synthesized answer.
  if (policy.class === Class.Swr) {
    for (const [name, value] of Object.entries(swrHeaders())) fh.set(name, value);
  }
  if (snapSource === 'fallback') fh.set('mnr-health', 'stale');
  if (res.retried) fh.set('mnr-failover', '1');
  const response = new Response(out.body, {
    status: out.status,
    statusText: out.statusText,
    headers: fh,
  });
  return { response, status: out.status, ok: out.ok };
}

/** A (height, hash) pair best-effort extracted from a monerod result body. */
interface BlockRef {
  height: number | null;
  hash: string | null;
}

/**
 * Extract the block height/hash from an IMMUTABLE result: `block_header`
 * (get_block, get_block_header_by_hash/by_height), the LAST entry of a
 * `headers` array (get_block_headers_range — the highest, most tip-relevant
 * header), or the legacy top-level `height`/`hash` fields. Nulls mean
 * "not extractable".
 */
function extractBlockRef(result: unknown): BlockRef {
  if (!result || typeof result !== 'object') return { height: null, hash: null };
  const r = result as Record<string, unknown>;
  const containers: Record<string, unknown>[] = [];
  if (r.block_header && typeof r.block_header === 'object') {
    containers.push(r.block_header as Record<string, unknown>);
  }
  if (Array.isArray(r.headers) && r.headers.length > 0) {
    const last = r.headers[r.headers.length - 1];
    if (last && typeof last === 'object') containers.push(last as Record<string, unknown>);
  }
  containers.push(r);
  for (const c of containers) {
    const height = typeof c.height === 'number' ? c.height : null;
    const hash = typeof c.hash === 'string' ? c.hash : null;
    if (height !== null || hash !== null) return { height, hash };
  }
  return { height: null, hash: null };
}

/**
 * Build the per-response quorum-tip validator for one request (audit gap
 * G2, plan §3.3): compare the block height/hash a node returned against the
 * snapshot's quorum tip (`quorum_tip` height + `quorum_tip_hash`).
 *
 *  - 'mismatch' — the node is ahead of the quorum chain (height > tip) or
 *    answered AT the tip with a different hash: it is on a minority fork.
 *    dispatchRead excludes it for this request and retries the next ranked
 *    node (bounded single retry); if no tried node is on-tip the request
 *    gets JSON-RPC -32000.
 *  - 'ok' — consistent with the quorum tip (matching hash at the tip, or a
 *    below-tip block the tip hash alone cannot disprove).
 *  - 'none' — nothing comparable: no snapshot, degraded mode, no
 *    `quorum_tip_hash` (older snapshot shape), or a non-JSON body.
 */
function quorumValidator(snapshot: HealthSnapshot | null): ResponseValidator {
  const tipHeight =
    snapshot && !snapshot.degraded && snapshot.quorum_tip !== null
      ? snapshot.quorum_tip
      : null;
  const tipHash =
    snapshot && typeof snapshot.quorum_tip_hash === 'string' && snapshot.quorum_tip_hash.length > 0
      ? snapshot.quorum_tip_hash
      : null;
  return async (res: Response): Promise<VerifyState> => {
    if (tipHeight === null || tipHash === null) return 'none';
    let parsed: RpcBody & { result?: unknown };
    try {
      parsed = (await res.clone().json()) as RpcBody & { result?: unknown };
    } catch {
      return 'none'; // binary / non-JSON body: nothing comparable
    }
    const ref = extractBlockRef(parsed?.result);
    if (ref.height === null && ref.hash === null) return 'none';
    if (ref.height !== null && ref.height > tipHeight) return 'mismatch';
    if (ref.height === tipHeight) {
      return ref.hash !== null && ref.hash !== tipHash ? 'mismatch' : 'ok';
    }
    return 'ok'; // older block: the tip hash alone cannot disprove it
  };
}

interface MethodInfo {
  name: string;
  transport: 'json-rpc' | 'legacy';
  /** wire path for legacy endpoints */
  wirePath: string;
  body: unknown;
  error?: Response;
}

async function extractMethod(c: CtxLike, segs: string[], afterToken: string[], pathHasToken: boolean): Promise<MethodInfo> {
  const last = afterToken[afterToken.length - 1] ?? '';
  if (last === 'json_rpc' || last === 'jsonrpc') {
    let body: RpcBody;
    try {
      body = await c.req.json<RpcBody>();
    } catch {
      return {
        name: '',
        transport: 'json-rpc',
        wirePath: '/json_rpc',
        body: null,
        error: jsonResponse(400, { jsonrpc: '2.0', error: { code: -32700, message: 'parse error' } }),
      };
    }
    if (typeof body.method !== 'string') {
      return {
        name: '',
        transport: 'json-rpc',
        wirePath: '/json_rpc',
        body,
        error: jsonResponse(400, { jsonrpc: '2.0', error: { code: -32600, message: 'invalid request' } }),
      };
    }
    return { name: body.method, transport: 'json-rpc', wirePath: '/json_rpc', body };
  }
  // legacy path form
  if (afterToken.length === 0 && !pathHasToken) {
    return {
      name: '',
      transport: 'legacy',
      wirePath: '/',
      body: null,
      error: jsonResponse(404, jsonRpcError(-32601, 'method not found')),
    };
  }
  const wire = '/' + (afterToken[0] ?? '');
  let body: unknown = null;
  try {
    body = await c.req.json();
  } catch {
    // binary or empty body is fine for legacy endpoints
  }
  return { name: wire, transport: 'legacy', wirePath: wire, body };
}

/** prune=true lets the pruned node participate in stream routing (plan §3.3). */
function wantsPruned(url: URL): boolean {
  return url.searchParams.get('prune') === 'true' || url.searchParams.get('prune') === '1';
}

async function dispatchStream(c: CtxLike, nodes: NodeHealth[], methodInfo: MethodInfo, url: URL): Promise<Response> {
  if (nodes.length === 0) {
    return jsonResponse(503, { jsonrpc: '2.0', error: { code: -32000, message: 'no healthy nodes' } });
  }
  const headers = nodeHeaders(c.env, methodInfo.body !== null ? 'application/json' : undefined);
  const path = methodInfo.wirePath + url.search;
  for (let i = 0; i < Math.min(2, nodes.length); i++) {
    const node = nodes[i];
    const res = await fetchNode(
      node,
      path,
      {
        method: 'POST',
        body: methodInfo.body !== null ? JSON.stringify(methodInfo.body) : undefined,
      },
      60_000,
      headers,
    );
    if (res !== null && res.status < 500) {
      const out = new Response(res.body, res);
      out.headers.set('mnr-upstream', node.id);
      out.headers.set('mnr-verify', 'none');
      if (i > 0) out.headers.set('mnr-failover', '1');
      return out; // streamed body-through, no buffering
    }
  }
  return jsonResponse(502, { jsonrpc: '2.0', error: { code: -32603, message: 'upstream error' } });
}

async function cacheKeyFor(policy: Policy, methodInfo: MethodInfo, snapshot: HealthSnapshot | null): Promise<string | null> {
  const epoch = snapshot?.epoch ?? 0;
  return cacheKey(epoch, policy.method, hashOf(methodInfo));
}

/**
 * Legacy path every node serves for a raw-tx write; the fan-out target for
 * send_raw_transaction (monerod also registers relay_tx as a JSON-RPC method,
 * but gated behind !m_restricted, so the gateway denies it — plan §3.3).
 */
const BROADCAST_WIRE_PATH = '/send_raw_transaction';

/**
 * A JSON-RPC envelope's params, which is what a monerod legacy-path handler
 * deserialises into its request struct. Non-envelope bodies pass through.
 */
function unwrapRpcParams(body: unknown): unknown {
  if (body && typeof body === 'object' && !Array.isArray(body)) {
    const rec = body as Record<string, unknown>;
    if ('params' in rec) return rec.params ?? null;
  }
  return body;
}

function requestedHeight(methodInfo: MethodInfo): number | null {
  // params shape: get_block takes [hash] or {height}; keep it best-effort —
  // null means "do not cache" (safe direction).
  const p =
    methodInfo.body && typeof methodInfo.body === 'object'
      ? (methodInfo.body as RpcBody).params
      : undefined;
  if (Array.isArray(p) && typeof p[0] === 'number') return p[0];
  if (p && typeof p === 'object' && typeof (p as Record<string, unknown>).height === 'number') {
    return (p as Record<string, unknown>).height as number;
  }
  return null;
}

function hashOf(methodInfo: MethodInfo): string {
  // stable-ish content hash for single-flight/cache keys; not cryptographic
  const s = JSON.stringify(methodInfo.body ?? null) + methodInfo.name;
  let h = 0;
  for (let i = 0; i < s.length; i++) h = (Math.imul(31, h) + s.charCodeAt(i)) | 0;
  return (h >>> 0).toString(16);
}

function handleOf(auth: AuthResult): string {
  return auth.token_hash.slice(0, 8);
}

/** POST /v1/<token>/_gateway/rotate — new token, 24 h grace for the old one. */
async function rotate(env: Env, auth: AuthResult, now: number): Promise<Response> {
  const oldKey = KV_KEYS.tenantToken(auth.token_hash);
  const raw = await env.MNR_KV.get(oldKey);
  if (raw === null) {
    return jsonResponse(401, jsonRpcError(-32001, 'invalid token'));
  }
  const record = JSON.parse(raw) as Record<string, unknown>;
  const token = newToken();
  const newHash = await tokenHash(token);
  const newRecord = { ...record };
  delete newRecord.grace_until;
  // billing-side sequence (plan §5): KV first, then DO. Rotation mirrors it.
  await env.MNR_KV.put(KV_KEYS.tenantToken(newHash), JSON.stringify(newRecord));
  const oldRecord = { ...record, grace_until: now + ROTATION_GRACE_MS };
  await env.MNR_KV.put(oldKey, JSON.stringify(oldRecord));
  try {
    const stub = env.TENANT_DO.get(env.TENANT_DO.idFromName(auth.tenant_id));
    await stub.fetch('https://tenant-do/rotate', {
      method: 'POST',
      body: JSON.stringify({ new_token_hash: newHash, now }),
    });
  } catch {
    /* DO write is best-effort here; KV is the read path */
  }
  clearAuthCache();
  recordMetrics(env, { method: '_gateway.rotate', tenant_handle: handleOf(auth), outcome: 'miss' });
  // the new token is returned exactly once, in the response body only
  return jsonResponse(200, { token, valid_until: record.valid_until, rotated: true });
}

const app = createApp();

export default {
  fetch: (req: Request, env: Env, ctx: ExecutionContext) => app.fetch(req, env, ctx),
  /** Cron Trigger (1 min): re-arm the HealthProber alarm if it died (§3.5). */
  scheduled: async (_event: ScheduledEvent, env: Env, _ctx: ExecutionContext) => {
    if (!env.HEALTH_PROBER) return;
    try {
      // Same exported constant as do/HealthProber.rearmFromCron (fact 2379:
      // 'health-prober' here vs 'global' there addressed two different DOs).
      const stub = env.HEALTH_PROBER.get(env.HEALTH_PROBER.idFromName(HEALTH_PROBER_ID));
      await stub.fetch('https://health-prober/rearm', { method: 'POST' });
    } catch {
      /* re-arm is best-effort; next cron tick retries */
    }
  },
};