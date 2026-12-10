/**
 * `txcache.ts` — per-tx `/get_transactions` batch caching/reassembly and
 * tip−10 `get_block_headers_range` splitting (Stage 1 plan §3.3).
 *
 * Pure helpers over the existing CacheStore + dispatchRead primitives so
 * `index.ts` stays focused and every branch is unit-testable.
 */

import { cacheKey, hitCacheControl, type CacheStore } from './cache';
import { dispatchRead, jsonResponse, type ResponseValidator } from './dispatch';
import { TIP_SAFETY_DEPTH } from './methods';
import type { Env, HealthSnapshot, NodeHealth } from './types';

export const IMMUTABLE_TTL_SECS = 2_592_000; // 30 days (plan §3.3)
export const OUTPUT_IMMUTABLE_TTL_SECS = 86_400; // 24 hours (plan §3.3)
/** Bound exposure of unverified tx entries until Keccak-256 blob hashing runs at edge. */
export const UNVERIFIED_TX_TTL_SECS = 3_600; // 1 hour
/** monerod caps get_block_headers_range at 1000 headers per call. */
export const MAX_HEADER_RANGE_SPLIT = 1000;

interface CachedTxRecord {
  tx: Record<string, unknown>;
  as_hex?: string;
  as_json?: string;
}

interface GetTxRequest {
  txs_hashes?: unknown;
  decode_as_json?: boolean;
  prune?: boolean;
  split?: boolean;
}

interface GetTxResponse {
  status?: string;
  error?: unknown;
  txs?: Array<Record<string, unknown>>;
  txs_as_hex?: string[];
  txs_as_json?: string[];
  missed_tx?: string[];
  [k: string]: unknown;
}

interface BlockHeaderLike {
  height?: unknown;
  hash?: unknown;
  prev_hash?: unknown;
  [k: string]: unknown;
}

const HEX64_RE = /^[0-9a-fA-F]{64}$/;

/**
 * Per-tx-hash batch cache for `/get_transactions` and `/gettransactions`
 * (plan §3.3):
 *  - Looks up each hash individually under `e<epoch>:tx:<hash>:<flags>`
 *    (flags include `decode_as_json`, `prune`, AND `split`).
 *  - Serves full hits from cache with zero upstream calls and honest
 *    `mnr-verify: none` (tx blob Keccak-256 verification is not run at edge).
 *  - On partial/full misses, fetches ONLY the missed hashes from an on-tip
 *    operator node, passes daemon-side error responses (`status !== 'OK'`)
 *    through unchanged, rejects unrequested hashes or misaligned parallel
 *    arrays, caches confirmed txs with `block_height <= quorum_tip - 10`
 *    and `!in_pool`, and reassembles in caller order.
 *
 * Returns `null` when the request is not eligible for batch splitting,
 * letting the caller fall back to standard single-node dispatch.
 */
export async function dispatchGetTransactionsBatch(opts: {
  env: Env;
  cache: CacheStore;
  snapshot: HealthSnapshot | null;
  ranked: NodeHealth[];
  wirePath: string;
  body: unknown;
  timeoutMs: number;
  waitUntil: (p: Promise<unknown>) => void;
}): Promise<{ response: Response; cacheHit: boolean; status: number } | null> {
  const { env, cache, snapshot, ranked, wirePath, body, timeoutMs, waitUntil } = opts;
  if (!snapshot || snapshot.degraded || snapshot.quorum_tip === null) return null;
  if (!body || typeof body !== 'object' || Array.isArray(body)) return null;

  const req = body as GetTxRequest;
  if (!Array.isArray(req.txs_hashes) || req.txs_hashes.length === 0) return null;
  const hashes: string[] = [];
  for (const h of req.txs_hashes) {
    if (typeof h !== 'string' || !HEX64_RE.test(h)) return null;
    hashes.push(h.toLowerCase());
  }

  const epoch = snapshot.epoch ?? 0;
  const safeHeight = snapshot.quorum_tip - TIP_SAFETY_DEPTH;
  const decodeAsJson = Boolean(req.decode_as_json);
  const prune = Boolean(req.prune);
  const split = Boolean(req.split);
  const flagSuffix = `${decodeAsJson ? 1 : 0}:${prune ? 1 : 0}:${split ? 1 : 0}`;
  const txKey = (hash: string) => cacheKey(epoch, 'tx', `${hash}:${flagSuffix}`);

  // 1. Check cache for every requested tx hash in parallel.
  const cachedByHash = new Map<string, CachedTxRecord>();
  const misses: string[] = [];
  const lookups = await Promise.all(
    hashes.map(async (h) => ({ h, res: await cache.match(txKey(h)) })),
  );
  for (const { h, res } of lookups) {
    if (res) {
      try {
        const rec = (await res.json()) as CachedTxRecord;
        if (rec && typeof rec === 'object' && rec.tx) {
          cachedByHash.set(h, rec);
          continue;
        }
      } catch {
        /* corrupt cache entry → treat as miss */
      }
    }
    misses.push(h);
  }

  // 2. All hashes cached → reassemble with zero upstream calls.
  //    Honest mnr-verify: none because edge does not hash-verify tx blobs.
  if (misses.length === 0) {
    const payload = assembleTxResponse(hashes, cachedByHash, new Set(), decodeAsJson);
    return {
      response: jsonResponse(200, payload, {
        'mnr-cache': 'hit',
        'mnr-verify': 'none',
      }),
      cacheHit: true,
      status: 200,
    };
  }

  // 3. Fetch only the missed hashes from upstream.
  const subBody = { ...req, txs_hashes: misses };
  const outcome = await dispatchRead(
    env,
    ranked,
    wirePath,
    { method: 'POST', body: JSON.stringify(subBody), contentType: 'application/json' },
    timeoutMs,
  );
  const passThroughUpstream = () => {
    const fh = new Headers(outcome.response.headers);
    fh.set('mnr-upstream', outcome.node.id);
    fh.set('mnr-verify', 'none');
    if (outcome.retried) fh.set('mnr-failover', '1');
    return {
      response: new Response(outcome.response.body, {
        status: outcome.response.status,
        statusText: outcome.response.statusText,
        headers: fh,
      }),
      cacheHit: false,
      status: outcome.response.status,
    };
  };
  if (!outcome.response.ok) return passThroughUpstream();

  let parsed: GetTxResponse;
  try {
    parsed = (await outcome.response.clone().json()) as GetTxResponse;
  } catch {
    return passThroughUpstream();
  }

  // monerod reports fatal request errors (e.g. "Too many transactions
  // requested in restricted mode") as HTTP 200 with status !== "OK". Pass
  // those through untouched instead of fabricating missed_tx.
  if (!parsed || typeof parsed !== 'object' || parsed.error !== undefined || parsed.status !== 'OK') {
    return passThroughUpstream();
  }

  const requestedMissSet = new Set(misses);
  const missedSet = new Set<string>(
    Array.isArray(parsed.missed_tx)
      ? parsed.missed_tx
          .filter((h): h is string => typeof h === 'string' && requestedMissSet.has(h.toLowerCase()))
          .map((h) => h.toLowerCase())
      : [],
  );
  const txs = Array.isArray(parsed.txs) ? parsed.txs : [];
  const hexes = Array.isArray(parsed.txs_as_hex) ? parsed.txs_as_hex : [];
  const jsons = Array.isArray(parsed.txs_as_json) ? parsed.txs_as_json : [];

  // Parallel array alignment check: if upstream returned mismatched parallel
  // arrays, refuse to cache and pass the upstream body through untouched.
  const arraysAligned =
    (hexes.length === 0 || hexes.length === txs.length) &&
    (jsons.length === 0 || jsons.length === txs.length);
  if (!arraysAligned) return passThroughUpstream();

  const fetchedByHash = new Map<string, CachedTxRecord>();
  for (let i = 0; i < txs.length; i++) {
    const tx = txs[i];
    const hash = typeof tx?.tx_hash === 'string' ? tx.tx_hash.toLowerCase() : null;
    // Reject unrequested hashes so a faulty upstream cannot poison other keys.
    if (!hash || !requestedMissSet.has(hash)) continue;
    const rec: CachedTxRecord = {
      tx,
      ...(hexes.length === txs.length ? { as_hex: hexes[i] } : {}),
      ...(jsons.length === txs.length ? { as_json: jsons[i] } : {}),
    };
    fetchedByHash.set(hash, rec);

    // Cache only confirmed txs with integer block_height <= safeHeight and !in_pool.
    // Bounded to 1 h (UNVERIFIED_TX_TTL_SECS) until edge performs Keccak-256 blob hashing.
    const blockHeight = typeof tx.block_height === 'number' && Number.isInteger(tx.block_height) ? tx.block_height : null;
    const inPool = tx.in_pool === true;
    if (!inPool && blockHeight !== null && blockHeight > 0 && blockHeight <= safeHeight) {
      const toCache = jsonResponse(200, rec, { 'cache-control': hitCacheControl() });
      waitUntil(cache.put(txKey(hash), toCache, { ttlSeconds: UNVERIFIED_TX_TTL_SECS }).catch(() => undefined));
    }
  }

  const merged = new Map<string, CachedTxRecord>([...cachedByHash, ...fetchedByHash]);
  const payload = assembleTxResponse(hashes, merged, missedSet, decodeAsJson, parsed);
  const extraHeaders: Record<string, string> = {
    'mnr-upstream': outcome.node.id,
    'mnr-verify': 'none',
  };
  if (cachedByHash.size > 0) extraHeaders['mnr-cache'] = 'partial';
  if (outcome.retried) extraHeaders['mnr-failover'] = '1';

  return {
    response: jsonResponse(200, payload, extraHeaders),
    cacheHit: false,
    status: 200,
  };
}

function assembleTxResponse(
  hashes: string[],
  records: Map<string, CachedTxRecord>,
  missedSet: Set<string>,
  decodeAsJson: boolean,
  upstreamBase?: GetTxResponse,
): GetTxResponse {
  const txs: Array<Record<string, unknown>> = [];
  const txsAsHex: string[] = [];
  const txsAsJson: string[] = [];
  const missed: string[] = [];
  let allHaveHex = true;
  let allHaveJson = decodeAsJson;

  for (const h of hashes) {
    const rec = records.get(h);
    if (rec) {
      txs.push(rec.tx);
      if (rec.as_hex !== undefined) txsAsHex.push(rec.as_hex);
      else allHaveHex = false;
      if (decodeAsJson && rec.as_json !== undefined) txsAsJson.push(rec.as_json);
      else allHaveJson = false;
    } else if (missedSet.has(h) || !records.has(h)) {
      missed.push(h);
    }
  }

  const out: GetTxResponse = {
    status: upstreamBase?.status ?? 'OK',
    txs,
    ...(txs.length > 0 && allHaveHex ? { txs_as_hex: txsAsHex } : {}),
    ...(txs.length > 0 && allHaveJson ? { txs_as_json: txsAsJson } : {}),
    ...(missed.length > 0 ? { missed_tx: missed } : {}),
  };
  if (upstreamBase?.top_hash !== undefined) out.top_hash = upstreamBase.top_hash;
  if (upstreamBase?.untrusted !== undefined) out.untrusted = upstreamBase.untrusted;
  return out;
}

/**
 * Validate a contiguous block header slice: exact expected length, monotonic
 * heights `[expectedStart .. expectedEnd]`, well-formed 64-hex `hash` and
 * `prev_hash` (when present on every entry), and strict `prev_hash` linkage
 * across adjacent headers.
 */
function isContiguousHeaderSlice(
  headers: unknown[],
  expectedStart: number,
  expectedEnd: number,
): headers is BlockHeaderLike[] {
  const expectedLen = expectedEnd - expectedStart + 1;
  if (expectedLen <= 0 || headers.length !== expectedLen) return false;
  let prevHash: string | null = null;
  for (let i = 0; i < headers.length; i++) {
    const h = headers[i] as BlockHeaderLike | null;
    if (!h || typeof h !== 'object') return false;
    if (h.height !== expectedStart + i) return false;
    const hash = typeof h.hash === 'string' && HEX64_RE.test(h.hash) ? h.hash.toLowerCase() : null;
    if (!hash) return false;
    if (i > 0) {
      const link = typeof h.prev_hash === 'string' && HEX64_RE.test(h.prev_hash) ? h.prev_hash.toLowerCase() : null;
      if (!link || link !== prevHash) return false;
    }
    prevHash = hash;
  }
  return true;
}

/**
 * Split a `get_block_headers_range` request that straddles `quorum_tip - 10`
 * (plan §3.3): validate & cache the immutable prefix `[start, safeHeight]`
 * for 30 d, fetch `[safeHeight + 1, end]` live uncached (preferring the same
 * upstream node), verify exact contiguity + `prev_hash` chain linkage across
 * the split boundary, and merge `headers`. Falls back to `null` (single-node
 * uncached pass-through) on any validation failure.
 */
export async function dispatchSplitHeaderRange(opts: {
  env: Env;
  cache: CacheStore;
  snapshot: HealthSnapshot;
  ranked: NodeHealth[];
  method: string;
  rpcId: unknown;
  bounds: { start: number; end: number };
  timeoutMs: number;
  validate: ResponseValidator;
  waitUntil: (p: Promise<unknown>) => void;
}): Promise<{ response: Response; status: number } | null> {
  const { env, cache, snapshot, ranked, method, rpcId, bounds, timeoutMs, validate, waitUntil } = opts;
  if (snapshot.degraded || snapshot.quorum_tip === null) return null;
  const safeHeight = snapshot.quorum_tip - TIP_SAFETY_DEPTH;
  if (!(bounds.start >= 0 && bounds.start <= safeHeight && bounds.end > safeHeight)) return null;
  // Cap split to monerod's 1000-header limit so oversized ranges never burn
  // two upstream calls or inflate cache key space.
  if (bounds.end - bounds.start + 1 > MAX_HEADER_RANGE_SPLIT) return null;

  const epoch = snapshot.epoch ?? 0;
  const immKey = cacheKey(epoch, method, `range:${bounds.start}:${safeHeight}`);

  // 1. Immutable prefix [start, safeHeight] — try cache first.
  let immHeaders: BlockHeaderLike[] | null = null;
  let immCacheHit = false;
  const hit = await cache.match(immKey);
  if (hit) {
    try {
      const parsed = (await hit.json()) as { result?: { headers?: unknown[] } };
      if (
        Array.isArray(parsed?.result?.headers) &&
        isContiguousHeaderSlice(parsed.result.headers, bounds.start, safeHeight)
      ) {
        immHeaders = parsed.result.headers;
        immCacheHit = true;
      }
    } catch {
      /* corrupt entry → re-fetch */
    }
  }

  let immNode: NodeHealth | null = null;
  if (immHeaders === null) {
    const immReq = JSON.stringify({
      jsonrpc: '2.0',
      id: rpcId ?? 0,
      method,
      params: { start_height: bounds.start, end_height: safeHeight },
    });
    const immRes = await dispatchRead(
      env,
      ranked,
      '/json_rpc',
      { method: 'POST', body: immReq, contentType: 'application/json' },
      timeoutMs,
      validate,
    );
    if (!immRes.response.ok) return null;
    try {
      const parsed = (await immRes.response.clone().json()) as {
        error?: unknown;
        result?: { headers?: unknown[] };
      };
      if (
        parsed.error ||
        !Array.isArray(parsed.result?.headers) ||
        !isContiguousHeaderSlice(parsed.result.headers, bounds.start, safeHeight)
      ) {
        return null;
      }
      immHeaders = parsed.result.headers;
      immNode = immRes.node;
      const toCache = jsonResponse(200, parsed, { 'cache-control': hitCacheControl() });
      waitUntil(cache.put(immKey, toCache, { ttlSeconds: IMMUTABLE_TTL_SECS }).catch(() => undefined));
    } catch {
      return null;
    }
  }

  // 2. Live suffix [safeHeight + 1, end] — prefer the same upstream node that
  //    served the prefix (when fetched live) so both halves come from one chain.
  const liveRanked = immNode
    ? [immNode, ...ranked.filter((n) => n.id !== immNode!.id)]
    : ranked;
  const liveReq = JSON.stringify({
    jsonrpc: '2.0',
    id: rpcId ?? 0,
    method,
    params: { start_height: safeHeight + 1, end_height: bounds.end },
  });
  const liveRes = await dispatchRead(
    env,
    liveRanked,
    '/json_rpc',
    { method: 'POST', body: liveReq, contentType: 'application/json' },
    timeoutMs,
    validate,
  );
  if (!liveRes.response.ok) return null;

  let liveParsed: { error?: unknown; result?: Record<string, unknown> };
  try {
    liveParsed = (await liveRes.response.clone().json()) as {
      error?: unknown;
      result?: Record<string, unknown>;
    };
  } catch {
    return null;
  }
  if (
    liveParsed.error ||
    !Array.isArray(liveParsed.result?.headers) ||
    !isContiguousHeaderSlice(liveParsed.result.headers, safeHeight + 1, bounds.end)
  ) {
    return null;
  }

  // Boundary chain-linkage check: first live header must link directly to
  // the last immutable prefix header's hash.
  const prefixTailHash = String(immHeaders[immHeaders.length - 1]!.hash).toLowerCase();
  const suffixHeadPrev =
    typeof liveParsed.result.headers[0]!.prev_hash === 'string'
      ? liveParsed.result.headers[0]!.prev_hash.toLowerCase()
      : '';
  if (!HEX64_RE.test(suffixHeadPrev) || suffixHeadPrev !== prefixTailHash) {
    return null;
  }

  const mergedHeaders = [...immHeaders, ...liveParsed.result.headers];
  const mergedBody = {
    jsonrpc: '2.0',
    id: rpcId ?? null,
    result: {
      ...liveParsed.result,
      headers: mergedHeaders,
    },
  };
  const extra: Record<string, string> = {
    'mnr-upstream': liveRes.node.id,
    // Suffix tip-hash validation (if bounds.end === quorum_tip) links back
    // through prev_hash across the whole slice; otherwise keep 'none'.
    'mnr-verify': liveRes.verify === 'ok' && bounds.end === snapshot.quorum_tip ? 'ok' : 'none',
  };
  if (immCacheHit) extra['mnr-cache'] = 'partial';
  if (liveRes.retried) extra['mnr-failover'] = '1';
  return { response: jsonResponse(200, mergedBody, extra), status: 200 };
}
