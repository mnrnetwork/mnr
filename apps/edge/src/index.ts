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
  authChallengeHeaders,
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
import {
  dispatchGetTransactionsBatch,
  dispatchSplitHeaderRange,
  IMMUTABLE_TTL_SECS,
  OUTPUT_IMMUTABLE_TTL_SECS,
} from './txcache';
import { KV_KEYS, type Env, type HealthSnapshot, type NodeHealth } from './types';
import { HEALTH_PROBER_ID } from './do/HealthProber';

// wrangler resolves DO bindings by re-exporting the classes from the
// entrypoint (`wrangler dev` requires GatewayState, HealthProber, TenantDO
// to be exported here).
export { GatewayState } from './do/GatewayState';
export { HealthProber, rearmFromCron } from './do/HealthProber';
export { TenantDO } from './do/TenantDO';

/** Isolate-local rate-limit state (token buckets + quota counters + active streams). */
export const buckets = new Map<string, TokenBucket>();
export const quota = new QuotaLimiter();
export const activeStreams = new Map<string, number>();
const flight = new SingleFlight();

/** Plan §3.3 / §7: max request body for RPC calls (1 MiB, enforced streaming). */
export const MAX_RPC_BODY_BYTES = 1_048_576;
/** Plan §3.3: idle timeout between chunks on PASSTHROUGH-STREAM responses (15 s). */
export const STREAM_IDLE_TIMEOUT_MS = 15_000;
/** spec/verification.md §Streams: max bytes relayed on a single PASSTHROUGH-STREAM (1 GiB). */
export const MAX_STREAM_BYTES = 1_073_741_824;

const TX_BATCH_METHODS = new Set(['/get_transactions', '/gettransactions']);
// Only get_output_distribution accepts a bounded `to_height` safe below tip-10;
// get_output_histogram depends on tip/unlock state and stays uncached.
const OUTPUT_IMMUTABLE_METHODS = new Set(['get_output_distribution']);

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
    arrayBuffer?(): Promise<ArrayBuffer>;
    raw?: { body?: ReadableStream<Uint8Array> | null };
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

/** Build the app (tests inject a cache store, clock, and stream caps). */
export function createApp(opts: {
  cache?: CacheStore;
  now?: () => number;
  streamIdleTimeoutMs?: number;
  maxStreamBytes?: number;
} = {}): Hono<{ Bindings: Env }> {
  const app = new Hono<{ Bindings: Env }>();
  const now = opts.now ?? (() => Date.now());
  const cache = opts.cache ?? defaultCacheStore();
  const streamIdleTimeoutMs = opts.streamIdleTimeoutMs ?? STREAM_IDLE_TIMEOUT_MS;
  const maxStreamBytes = opts.maxStreamBytes ?? MAX_STREAM_BYTES;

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

  // Internal billing provisioning + same-colo KV read-back routes (plan §5),
  // protected by EDGE_SERVICE_TOKEN (Bearer). Never exposed to wallet tokens.
  app.post('/provision', (c) => handleInternalProvision(c as unknown as CtxLike));
  app.get('/kv/:key', (c) => handleInternalKvGet(c as unknown as CtxLike, c.req.param('key')));

  // /v1/<token>/<method> — path-token form (json_rpc and legacy paths)
  app.all('/v1/:token/*', (c) => handle(c as unknown as CtxLike, now, cache, streamIdleTimeoutMs, maxStreamBytes));
  // /v1/<token> — bare token path
  app.all('/v1/:token', (c) => handle(c as unknown as CtxLike, now, cache, streamIdleTimeoutMs, maxStreamBytes));
  // /v1/<method> — Basic/Digest auth form (no token in path)
  app.all('/v1/*', (c) => handle(c as unknown as CtxLike, now, cache, streamIdleTimeoutMs, maxStreamBytes));
  // /<method> — bare root form for stock Monero wallets (`--daemon-login <tok>:x`)
  app.all('/:method', (c) => handle(c as unknown as CtxLike, now, cache, streamIdleTimeoutMs, maxStreamBytes));

  return app;
}

/** 401 response carrying a single WWW-Authenticate challenge (Digest or Basic). */
function unauthorizedResponse(body: unknown, authorization: string | null): Response {
  const headers = authChallengeHeaders(authorization);
  headers.set('content-type', 'application/json');
  headers.set('cache-control', 'no-store');
  return new Response(JSON.stringify(body), { status: 401, headers });
}

async function handle(
  c: CtxLike,
  nowFn: () => number,
  cache: CacheStore,
  streamIdleTimeoutMs: number,
  maxStreamBytes: number,
): Promise<Response> {
  const url = new URL(c.req.url);
  const now = nowFn();

  // 1. Auth (plan §3.1: path token, HTTP Basic, or stock-wallet HTTP Digest)
  const authHeader = c.req.header('authorization') ?? null;
  const rawToken = extractToken(url, authHeader);
  if (rawToken === null) {
    return unauthorizedResponse(jsonRpcError(-32001, 'invalid token'), authHeader);
  }
  const auth = await authenticate(c.env, rawToken, now);
  if ('status' in auth) {
    return auth.status === 401
      ? unauthorizedResponse(auth.body, authHeader)
      : jsonResponse(auth.status, auth.body);
  }

  // 2. Rotation endpoint (plan §3.1): POST /v1/<token>/_gateway/rotate or /v1/<token>/rotate
  const rawPath = url.pathname;
  const stripped = rawPath.startsWith('/v1/')
    ? rawPath.slice(4)
    : rawPath === '/v1'
      ? ''
      : rawPath.replace(/^\/+/, '');
  const segs = stripped.split('/').filter(Boolean);
  // Whether the first segment is a credential must be decided from the path
  // itself, not the matched Hono route: `/v1/<method>` (Basic/Digest auth)
  // also matches `/v1/:token`. Otherwise the method segment is silently dropped.
  const pathHasToken = rawPath.startsWith('/v1/') && isToken(segs[0] ?? '');
  const afterToken = pathHasToken ? segs.slice(1) : segs;
  const isRotate =
    c.req.method === 'POST' &&
    ((afterToken[0] === '_gateway' && afterToken[1] === 'rotate') ||
      (afterToken.length === 1 && afterToken[0] === 'rotate'));
  if (isRotate) {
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
    if (methodInfo.transport === 'json-rpc') {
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

  // Compute request digest once (JSON-RPC hashes method+params without id so
  // incrementing client ids still hit cache and coalesce in SingleFlight).
  const isWholeRequestCacheable =
    (policy.class === Class.Swr ||
      policy.class === Class.Immutable ||
      policy.class === Class.ImmutableConditional) &&
    !TX_BATCH_METHODS.has(policy.method);
  const reqRpcId =
    methodInfo.transport === 'json-rpc' && methodInfo.body && typeof methodInfo.body === 'object'
      ? (methodInfo.body as RpcBody).id
      : undefined;
  const keyHash =
    isWholeRequestCacheable || policy.class === Class.Passthrough ? await hashOf(methodInfo) : null;

  // 7. Cache-hit path (plan §3.2): local accounting only, no DO touch.
  if (isWholeRequestCacheable && keyHash) {
    const ck = cacheKey(snapshot?.epoch ?? 0, policy.method, keyHash);
    const hit = await cache.match(ck);
    if (hit) {
      // workerd serves caches.default hits with IMMUTABLE headers, so
      // clone()+set() throws ("Can't modify immutable headers"). Copy the
      // headers into a fresh mutable set on a new Response; the stored copy
      // stays untouched in the cache for the next hit.
      const headers = new Headers(hit.headers);
      headers.set('mnr-cache', 'hit');
      if (!headers.has('mnr-verify')) headers.set('mnr-verify', 'none');
      if (policy.class === Class.Swr) {
        // The stored copy carries max-age=1 (its own freshness); the client
        // still learns the published staleness bound (plan §3.3 SWR row).
        for (const [name, value] of Object.entries(swrHeaders())) headers.set(name, value);
      }
      recordMetrics(c.env, { method: policy.method, tenant_handle: handleOf(auth), outcome: 'hit' });
      if (methodInfo.transport === 'json-rpc' && reqRpcId !== undefined) {
        const hitBytes = await hit.arrayBuffer();
        const rewritten = rewriteRpcIdBytes(hitBytes, reqRpcId);
        return new Response(rewritten, {
          status: hit.status,
          statusText: hit.statusText,
          headers,
        });
      }
      return new Response(hit.body, {
        status: hit.status,
        statusText: hit.statusText,
        headers,
      });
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
      fallbackNodes(c.env, false),
      wirePath,
      { legacy, rpcId: reqRpcId },
    );
    recordMetrics(c.env, { method: policy.method, tenant_handle: handleOf(auth), outcome: 'relay' });
    return out.response;
  }

  if (policy.class === Class.PassthroughStream) {
    const streamLimit = tier.stream_concurrency ?? 1;
    const active = activeStreams.get(auth.tenant_id) ?? 0;
    if (active >= streamLimit) {
      recordMetrics(c.env, {
        method: policy.method,
        tenant_handle: handleOf(auth),
        outcome: 'ratelimited',
      });
      return rateLimitResponse(now + 1000);
    }
    const allowPruned = wantsPruned(url);
    const ranked = rankNodes(snapshot, allowPruned);
    const nodes = ranked.length > 0 ? ranked : fallbackNodes(c.env, allowPruned);
    return dispatchStream(
      c,
      nodes,
      methodInfo,
      url,
      auth,
      policy.method,
      streamIdleTimeoutMs,
      maxStreamBytes,
    );
  }

  // SWR / IMMUTABLE / IMMUTABLE-CONDITIONAL / PASSTHROUGH → single node on
  // quorum tip, retry-once failover (plan §3.4).
  const rankedAll = rankNodes(snapshot, false);
  const ranked =
    snapshot && !snapshot.degraded && snapshot.quorum_tip !== null
      ? rankedAll.filter((n) => n.on_quorum_tip)
      : rankedAll;
  const use = ranked.length > 0 ? ranked : rankedAll;

  // Plan §3.3: per-tx-hash batch cache + reassembly for /get_transactions.
  if (TX_BATCH_METHODS.has(policy.method) && !methodInfo.isBinary && use.length > 0) {
    const batched = await dispatchGetTransactionsBatch({
      env: c.env,
      cache,
      snapshot,
      ranked: use,
      wirePath: methodInfo.wirePath,
      body: methodInfo.body,
      timeoutMs: policy.timeout_ms,
      waitUntil: (p) => waitUntilFor(c, p),
    });
    if (batched) {
      recordMetrics(c.env, {
        method: policy.method,
        tenant_handle: handleOf(auth),
        outcome: batched.cacheHit ? 'hit' : batched.status >= 500 ? 'error' : 'miss',
      });
      return batched.response;
    }
  }

  // Plan §3.3: split get_block_headers_range straddling quorum_tip − 10 into
  // cached immutable prefix + uncached live suffix and merge `headers`.
  if (RANGE_METHODS.has(policy.method) && snapshot && !snapshot.degraded && snapshot.quorum_tip !== null && use.length > 0) {
    const bounds = rangeBounds(methodInfo.body);
    const safeHeight = snapshot.quorum_tip - TIP_SAFETY_DEPTH;
    if (bounds && bounds.start <= safeHeight && bounds.end > safeHeight) {
      const split = await dispatchSplitHeaderRange({
        env: c.env,
        cache,
        snapshot,
        ranked: use,
        method: policy.method,
        rpcId: reqRpcId,
        bounds,
        timeoutMs: policy.timeout_ms,
        validate: quorumValidator(snapshot),
        waitUntil: (p) => waitUntilFor(c, p),
      });
      if (split) {
        recordMetrics(c.env, {
          method: policy.method,
          tenant_handle: handleOf(auth),
          outcome: split.status >= 500 ? 'error' : 'miss',
        });
        return split.response;
      }
    }
  }

  const resolvedHash = keyHash ?? (await hashOf(methodInfo));
  const outcome = await flight.run(
    `dispatch:${policy.method}:${resolvedHash}`,
    () => dispatchOnce(c, policy, methodInfo, use, snap.source, snapshot),
  );
  recordMetrics(c.env, {
    method: policy.method,
    tenant_handle: handleOf(auth),
    outcome: outcome.status >= 500 ? 'error' : 'miss',
  });

  // Build an independent Response per waiter from the buffered bytes so
  // concurrent SingleFlight callers never share a single-use ReadableStream
  // and each JSON-RPC caller receives its own request id.
  const makeClientResponse = (rewriteId: boolean) => {
    const body =
      rewriteId && methodInfo.transport === 'json-rpc' && reqRpcId !== undefined
        ? rewriteRpcIdBytes(outcome.bodyBytes, reqRpcId)
        : outcome.bodyBytes;
    return new Response(body, {
      status: outcome.status,
      statusText: outcome.statusText,
      headers: new Headers(outcome.headers),
    });
  };

  // cache writes (plan §3.3): IMMUTABLE below the tip−10 safety line (30 d for
  // blocks/headers, 24 h for output distribution/histogram with to_height <= tip−10).
  // Never cache HTTP-200 JSON-RPC error bodies.
  if (outcome.ok && !outcome.hasRpcError && snapshot && isWholeRequestCacheable) {
    if (
      policy.class === Class.Immutable ||
      policy.class === Class.ImmutableConditional
    ) {
      if (canCacheImmutableResponse(policy, methodInfo, snapshot)) {
        const ck = cacheKey(snapshot.epoch ?? 0, policy.method, resolvedHash);
        const toCache = makeClientResponse(false);
        toCache.headers.set('cache-control', hitCacheControl());
        const ttlSeconds = OUTPUT_IMMUTABLE_METHODS.has(policy.method)
          ? OUTPUT_IMMUTABLE_TTL_SECS
          : IMMUTABLE_TTL_SECS;
        waitUntilFor(
          c,
          cache.put(ck, toCache, { ttlSeconds }).catch(() => undefined),
        );
      }
    } else if (policy.class === Class.Swr) {
      const ck = cacheKey(snapshot.epoch ?? 0, policy.method, resolvedHash);
      const toCache = makeClientResponse(false);
      // The stored entry must expire after 1 s so the next request
      // revalidates; the client keeps the published 1/5/15 triplet.
      toCache.headers.set('cache-control', hitCacheControl());
      waitUntilFor(c, cache.put(ck, toCache, { ttlSeconds: 1 }).catch(() => undefined));
    }
  }
  return makeClientResponse(true);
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
  if (OUTPUT_IMMUTABLE_METHODS.has(policy.method)) {
    if (snapshot.degraded || snapshot.quorum_tip === null) return false;
    const p =
      methodInfo.body && typeof methodInfo.body === 'object'
        ? (methodInfo.body as RpcBody).params
        : undefined;
    if (!p || typeof p !== 'object' || Array.isArray(p)) return false;
    const rec = p as Record<string, unknown>;
    const toHeight = typeof rec.to_height === 'number' ? rec.to_height : null;
    if (toHeight === null || toHeight <= 0) return false;
    const fromHeight = typeof rec.from_height === 'number' ? rec.from_height : 0;
    if (fromHeight < 0 || fromHeight > toHeight) return false;
    return toHeight <= snapshot.quorum_tip - TIP_SAFETY_DEPTH;
  }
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
  bodyBytes: ArrayBuffer;
  status: number;
  statusText: string;
  headers: [string, string][];
  ok: boolean;
  hasRpcError: boolean;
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
    return {
      bodyBytes: await response.arrayBuffer(),
      status: 503,
      statusText: response.statusText,
      headers: [...response.headers.entries()],
      ok: false,
      hasRpcError: true,
    };
  }
  const path = methodInfo.transport === 'json-rpc' ? '/json_rpc' : methodInfo.wirePath;
  // Per-response quorum-tip validation (plan §3.3 IMMUTABLE rule): only
  // IMMUTABLE and IMMUTABLE-CONDITIONAL bodies carry a block reference
  // comparable against the snapshot's quorum tip; other classes keep 'none'.
  const validate: ResponseValidator | undefined =
    policy.class === Class.Immutable || policy.class === Class.ImmutableConditional
      ? quorumValidator(snapshot)
      : undefined;
  const reqBody: string | ArrayBuffer | undefined = methodInfo.isBinary
    ? (methodInfo.rawBody ?? undefined)
    : methodInfo.body !== null
      ? JSON.stringify(methodInfo.body)
      : undefined;
  const contentType = methodInfo.isBinary ? 'application/octet-stream' : 'application/json';
  const res = await dispatchRead(
    c.env,
    ranked,
    path,
    { method: 'POST', body: reqBody, contentType },
    policy.timeout_ms,
    validate,
  );
  let out = res.response;
  let hasRpcError = false;
  if (res.response.ok && !methodInfo.isBinary) {
    try {
      const parsed = (await res.response.clone().json()) as RpcBody & {
        result?: Record<string, unknown>;
        error?: unknown;
      };
      if (parsed && typeof parsed === 'object' && parsed.error !== undefined && parsed.error !== null) {
        hasRpcError = true;
      }
      // normalise node-specific fields on SWR results (plan §3.3), handling both
      // JSON-RPC envelopes ({result: {...}}) and flat legacy /get_info payloads.
      if (policy.class === Class.Swr && !hasRpcError) {
        if (parsed && typeof parsed === 'object' && parsed.result && typeof parsed.result === 'object') {
          const norm = normalizeSwrResult(parsed.result);
          out = jsonResponse(res.response.status, { ...parsed, result: norm });
        } else if (
          methodInfo.transport === 'legacy' &&
          parsed &&
          typeof parsed === 'object' &&
          !Array.isArray(parsed)
        ) {
          const norm = normalizeSwrResult(parsed as Record<string, unknown>);
          out = jsonResponse(res.response.status, norm);
        }
      }
    } catch {
      /* not JSON → pass through */
    }
  }
  const fh = new Headers(out.headers);
  fh.set('mnr-upstream', res.node.id);
  fh.set('mnr-verify', res.verify);
  // plan §3.3 SWR row: the client is told the published staleness bound
  // (max-age=1, stale-while-revalidate=5, stale-if-error=15) instead of the
  // no-store that jsonResponse() puts on every synthesized answer.
  if (policy.class === Class.Swr) {
    for (const [name, value] of Object.entries(swrHeaders())) fh.set(name, value);
  }
  if (snapSource === 'fallback') fh.set('mnr-health', 'stale');
  if (res.retried) fh.set('mnr-failover', '1');
  const bodyBytes = await out.arrayBuffer();
  return {
    bodyBytes,
    status: out.status,
    statusText: out.statusText,
    headers: [...fh.entries()],
    ok: out.ok,
    hasRpcError,
  };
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
  /** preserved raw bytes for binary legacy (.bin) requests */
  rawBody?: ArrayBuffer | null;
  isBinary?: boolean;
  error?: Response;
}

/**
 * Read a request body incrementally with a strict byte ceiling so an
 * oversized upload aborts immediately without buffering >maxBytes in isolate
 * memory. Returns `null` when the body exceeds `maxBytes`.
 */
async function readBoundedBody(c: CtxLike, maxBytes: number): Promise<ArrayBuffer | null> {
  const stream = c.req.raw?.body;
  if (stream) {
    const reader = stream.getReader();
    const chunks: Uint8Array[] = [];
    let total = 0;
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        if (value && value.byteLength > 0) {
          total += value.byteLength;
          if (total > maxBytes) {
            reader.cancel('request body too large').catch(() => undefined);
            return null;
          }
          chunks.push(value);
        }
      }
    } finally {
      reader.releaseLock();
    }
    const merged = new Uint8Array(total);
    let offset = 0;
    for (const chunk of chunks) {
      merged.set(chunk, offset);
      offset += chunk.byteLength;
    }
    return merged.buffer;
  }
  if (typeof c.req.arrayBuffer === 'function') {
    const raw = await c.req.arrayBuffer();
    return raw.byteLength > maxBytes ? null : raw;
  }
  return new ArrayBuffer(0);
}

async function extractMethod(c: CtxLike, segs: string[], afterToken: string[], pathHasToken: boolean): Promise<MethodInfo> {
  const last = afterToken[afterToken.length - 1] ?? '';
  if (last === 'json_rpc' || last === 'jsonrpc') {
    let body: RpcBody;
    try {
      if (c.req.raw?.body || typeof c.req.arrayBuffer === 'function') {
        const raw = await readBoundedBody(c, MAX_RPC_BODY_BYTES);
        if (raw === null) {
          return {
            name: '',
            transport: 'json-rpc',
            wirePath: '/json_rpc',
            body: null,
            error: jsonResponse(413, jsonRpcError(-32600, 'request body too large')),
          };
        }
        body = JSON.parse(new TextDecoder().decode(raw)) as RpcBody;
      } else {
        body = await c.req.json<RpcBody>();
      }
    } catch {
      return {
        name: '',
        transport: 'json-rpc',
        wirePath: '/json_rpc',
        body: null,
        error: jsonResponse(400, { jsonrpc: '2.0', error: { code: -32700, message: 'parse error' } }),
      };
    }
    if (typeof body?.method !== 'string') {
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
  const isBinary = wire.endsWith('.bin');
  if (c.req.raw?.body || typeof c.req.arrayBuffer === 'function') {
    const raw = await readBoundedBody(c, MAX_RPC_BODY_BYTES);
    if (raw === null) {
      return {
        name: wire,
        transport: 'legacy',
        wirePath: wire,
        body: null,
        error: jsonResponse(413, jsonRpcError(-32600, 'request body too large')),
      };
    }
    if (isBinary) {
      return {
        name: wire,
        transport: 'legacy',
        wirePath: wire,
        body: null,
        rawBody: raw.byteLength > 0 ? raw : null,
        isBinary: true,
      };
    }
    let body: unknown = null;
    if (raw.byteLength > 0) {
      try {
        body = JSON.parse(new TextDecoder().decode(raw));
      } catch {
        // non-JSON legacy body: preserve raw bytes so payload is never dropped
        return {
          name: wire,
          transport: 'legacy',
          wirePath: wire,
          body: null,
          rawBody: raw,
          isBinary: true,
        };
      }
    }
    return { name: wire, transport: 'legacy', wirePath: wire, body };
  }
  let body: unknown = null;
  try {
    body = await c.req.json();
  } catch {
    // empty body is fine for legacy endpoints
  }
  return { name: wire, transport: 'legacy', wirePath: wire, body, isBinary };
}

/** prune=true lets the pruned node participate in stream routing (plan §3.3). */
function wantsPruned(url: URL): boolean {
  return url.searchParams.get('prune') === 'true' || url.searchParams.get('prune') === '1';
}

async function dispatchStream(
  c: CtxLike,
  nodes: NodeHealth[],
  methodInfo: MethodInfo,
  url: URL,
  auth: AuthResult,
  methodName: string,
  idleTimeoutMs: number,
  maxStreamBytes: number,
): Promise<Response> {
  if (nodes.length === 0) {
    recordMetrics(c.env, { method: methodName, tenant_handle: handleOf(auth), outcome: 'error' });
    return jsonResponse(503, { jsonrpc: '2.0', error: { code: -32000, message: 'no healthy nodes' } });
  }
  activeStreams.set(auth.tenant_id, (activeStreams.get(auth.tenant_id) ?? 0) + 1);
  let released = false;
  const release = (bytes: number, outcome: 'miss' | 'error') => {
    if (released) return;
    released = true;
    const cur = (activeStreams.get(auth.tenant_id) ?? 1) - 1;
    if (cur <= 0) activeStreams.delete(auth.tenant_id);
    else activeStreams.set(auth.tenant_id, cur);
    recordMetrics(c.env, { method: methodName, tenant_handle: handleOf(auth), outcome, bytes });
  };

  try {
    const streamContentType = methodInfo.isBinary
      ? 'application/octet-stream'
      : methodInfo.body !== null
        ? 'application/json'
        : undefined;
    const streamBody: string | ArrayBuffer | undefined = methodInfo.isBinary
      ? (methodInfo.rawBody ?? undefined)
      : methodInfo.body !== null
        ? JSON.stringify(methodInfo.body)
        : undefined;
    const headers = nodeHeaders(c.env, streamContentType);
    const path = methodInfo.wirePath + url.search;
    for (let i = 0; i < Math.min(2, nodes.length); i++) {
      const node = nodes[i];
      const res = await fetchNode(
        node,
        path,
        {
          method: 'POST',
          body: streamBody,
        },
        60_000,
        headers,
      );
      if (res !== null && res.status < 500) {
        const outHeaders = new Headers(res.headers);
        outHeaders.set('mnr-upstream', node.id);
        outHeaders.set('mnr-verify', 'none');
        if (i > 0) outHeaders.set('mnr-failover', '1');
        if (!res.body) {
          release(0, 'miss');
          return new Response(null, { status: res.status, statusText: res.statusText, headers: outHeaders });
        }
        const upstreamBody = res.body;
        const metered = meterStreamWithIdleTimeout(upstreamBody, idleTimeoutMs, maxStreamBytes, release);
        return new Response(metered, {
          status: res.status,
          statusText: res.statusText,
          headers: outHeaders,
        });
      }
    }
    release(0, 'error');
    return jsonResponse(502, { jsonrpc: '2.0', error: { code: -32603, message: 'upstream error' } });
  } catch (err) {
    release(0, 'error');
    throw err;
  }
}

/**
 * Wrap a ReadableStream without buffering: count streamed bytes, enforce an
 * inter-chunk idle timeout (plan §3.3: 15 s) AND a hard max byte cap (1 GiB,
 * spec/verification.md §Streams), and invoke `onFinish` exactly once on
 * completion, error, idle timeout, byte cap exceeded, or client cancel.
 */
function meterStreamWithIdleTimeout(
  upstream: ReadableStream<Uint8Array>,
  idleTimeoutMs: number,
  maxStreamBytes: number,
  onFinish: (bytes: number, outcome: 'miss' | 'error') => void,
): ReadableStream<Uint8Array> {
  const reader = upstream.getReader();
  let bytes = 0;
  let idleTimer: ReturnType<typeof setTimeout> | null = null;
  let timedOut = false;
  let finished = false;

  const finishOnce = (outcome: 'miss' | 'error') => {
    if (finished) return;
    finished = true;
    onFinish(bytes, outcome);
  };

  const clearTimer = () => {
    if (idleTimer !== null) {
      clearTimeout(idleTimer);
      idleTimer = null;
    }
  };

  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      clearTimer();
      const timeoutPromise = new Promise<never>((_, reject) => {
        idleTimer = setTimeout(() => {
          timedOut = true;
          reject(new Error('stream idle timeout'));
        }, idleTimeoutMs);
      });
      try {
        const result = await Promise.race([reader.read(), timeoutPromise]);
        clearTimer();
        if (result.done) {
          finishOnce('miss');
          controller.close();
          return;
        }
        if (result.value) {
          bytes += result.value.byteLength;
          if (bytes > maxStreamBytes) {
            reader.cancel('stream byte cap exceeded').catch(() => undefined);
            finishOnce('error');
            controller.error(new Error('stream byte cap exceeded'));
            return;
          }
          controller.enqueue(result.value);
        }
      } catch (err) {
        clearTimer();
        if (timedOut) {
          reader.cancel('stream idle timeout').catch(() => undefined);
        }
        finishOnce('error');
        controller.error(err);
      }
    },
    cancel(reason) {
      clearTimer();
      finishOnce('miss');
      return reader.cancel(reason);
    },
  });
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

/**
 * Rewrite the top-level JSON-RPC `id` in a cached/coalesced response body to
 * match the current caller's request id. Returns the original bytes untouched
 * when the body is not a JSON-RPC object or already has the same id.
 */
function rewriteRpcIdBytes(bytes: ArrayBuffer, reqId: unknown): ArrayBuffer | string {
  try {
    const parsed = JSON.parse(new TextDecoder().decode(bytes)) as Record<string, unknown> | null;
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed) && 'jsonrpc' in parsed) {
      if (parsed.id === reqId) return bytes;
      return JSON.stringify({ ...parsed, id: reqId });
    }
  } catch {
    /* non-JSON body: pass through untouched */
  }
  return bytes;
}

/**
 * Cryptographic SHA-256 hex digest for cache and single-flight keys.
 * For JSON-RPC requests, hashes only `{ method, params }` (excluding `id`) so
 * clients with incrementing request ids still hit cache and coalesce.
 */
async function hashOf(methodInfo: MethodInfo): Promise<string> {
  const enc = new TextEncoder();
  const prefix = enc.encode(`${methodInfo.name}\0`);
  let payload: Uint8Array;
  if (methodInfo.isBinary && methodInfo.rawBody) {
    payload = new Uint8Array(methodInfo.rawBody);
  } else if (
    methodInfo.transport === 'json-rpc' &&
    methodInfo.body &&
    typeof methodInfo.body === 'object'
  ) {
    const rpc = methodInfo.body as RpcBody;
    payload = enc.encode(JSON.stringify({ method: rpc.method, params: rpc.params ?? null }));
  } else {
    payload = enc.encode(JSON.stringify(methodInfo.body ?? null));
  }
  const combined = new Uint8Array(prefix.byteLength + payload.byteLength);
  combined.set(prefix, 0);
  combined.set(payload, prefix.byteLength);
  const digest = await crypto.subtle.digest('SHA-256', combined);
  return [...new Uint8Array(digest)]
    .map((b) => b.toString(16).padStart(2, '0'))
    .join('');
}

const KV_TOKEN_KEY_RE = /^tok:[0-9a-f]{64}$/;
const VALID_TIERS = new Set(['free', 'pro', 'business', 'sovereign']);

/** Constant-time Bearer check against EDGE_SERVICE_TOKEN for internal routes. */
async function verifyServiceBearer(env: Env, authorization: string | null): Promise<Response | null> {
  const expected = env.EDGE_SERVICE_TOKEN;
  if (!expected) {
    return jsonResponse(503, { error: 'internal route not configured' });
  }
  if (!authorization?.startsWith('Bearer ')) {
    return jsonResponse(401, { error: 'unauthorized' });
  }
  const presented = authorization.slice(7);
  const enc = new TextEncoder();
  const [a, b] = await Promise.all([
    crypto.subtle.digest('SHA-256', enc.encode(presented)),
    crypto.subtle.digest('SHA-256', enc.encode(expected)),
  ]);
  const va = new Uint8Array(a);
  const vb = new Uint8Array(b);
  let diff = 0;
  for (let i = 0; i < va.length; i++) diff |= va[i] ^ vb[i];
  if (diff !== 0) {
    return jsonResponse(401, { error: 'unauthorized' });
  }
  return null;
}

/**
 * Defense-in-depth host gate for internal billing routes (`/provision`, `/kv/:key`):
 * WAF blocks these paths on public RPC hosts, and the Worker also refuses any
 * host unless it matches `INTERNAL_API_HOST` (when set) or is an `internal.*`
 * / local test host — blocking both `rpc.*` and `stage.rpc.*` by default.
 */
function isInternalRouteHostAllowed(c: CtxLike): boolean {
  const host = new URL(c.req.url).hostname.toLowerCase();
  const configured = c.env.INTERNAL_API_HOST?.trim().toLowerCase();
  if (configured) return host === configured;
  return (
    host.startsWith('internal.') ||
    host === '127.0.0.1' ||
    host === 'localhost' ||
    host === 'gw.test' ||
    host === 'edge.test'
  );
}

/** POST /provision — internal billing route forwarding to TenantDO (plan §5). */
async function handleInternalProvision(c: CtxLike): Promise<Response> {
  if (!isInternalRouteHostAllowed(c)) {
    return jsonResponse(404, { error: 'not found' });
  }
  const denied = await verifyServiceBearer(c.env, c.req.header('authorization') ?? null);
  if (denied) return denied;
  let body: { tenant_id?: string; tier?: string; token_hash?: string; valid_until?: number };
  try {
    body = await c.req.json();
  } catch {
    return jsonResponse(400, { error: 'invalid JSON body' });
  }
  if (
    typeof body?.tenant_id !== 'string' ||
    body.tenant_id.length === 0 ||
    typeof body?.token_hash !== 'string' ||
    !/^[0-9a-f]{64}$/.test(body.token_hash) ||
    typeof body?.tier !== 'string' ||
    !VALID_TIERS.has(body.tier) ||
    typeof body?.valid_until !== 'number' ||
    !Number.isFinite(body.valid_until)
  ) {
    return jsonResponse(400, { error: 'invalid provision payload' });
  }
  const stub = c.env.TENANT_DO.get(c.env.TENANT_DO.idFromName(body.tenant_id));
  const res = await stub.fetch('https://tenant-do/provision', {
    method: 'POST',
    body: JSON.stringify(body),
  });
  clearAuthCache();
  return new Response(res.body, {
    status: res.status,
    headers: { 'content-type': 'application/json', 'cache-control': 'no-store' },
  });
}

/** GET /kv/:key — same-colo read-back of tok:<sha256> records for billing (plan §5). */
async function handleInternalKvGet(c: CtxLike, rawKey: string): Promise<Response> {
  if (!isInternalRouteHostAllowed(c)) {
    return jsonResponse(404, { error: 'not found' });
  }
  const denied = await verifyServiceBearer(c.env, c.req.header('authorization') ?? null);
  if (denied) return denied;
  let key: string;
  try {
    key = decodeURIComponent(rawKey);
  } catch {
    return jsonResponse(400, { error: 'invalid key' });
  }
  if (!KV_TOKEN_KEY_RE.test(key)) {
    return jsonResponse(403, { error: 'forbidden key' });
  }
  const val = await c.env.MNR_KV.get(key);
  if (val === null) {
    return new Response(null, { status: 404, headers: { 'cache-control': 'no-store' } });
  }
  return new Response(val, {
    status: 200,
    headers: { 'content-type': 'application/json', 'cache-control': 'no-store' },
  });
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
  const newRecord: Record<string, unknown> = { ...record, token_hash: newHash };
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
      // Same exported constant as do/HealthProber.rearmFromCron so both
      // callers address the exact same HealthProber singleton DO.
      const stub = env.HEALTH_PROBER.get(env.HEALTH_PROBER.idFromName(HEALTH_PROBER_ID));
      await stub.fetch('https://health-prober/rearm', { method: 'POST' });
    } catch {
      /* re-arm is best-effort; next cron tick retries */
    }
  },
};