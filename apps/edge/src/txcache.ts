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
  txs?: Array<Record<string, unknown>>;
  txs_as_hex?: string[];
  txs_as_json?: string[];
  missed_tx?: string[];
  [k: string]: unknown;
}

const TX_HASH_RE = /^[0-9a-fA-F]{64}$/;

/**
 * Per-tx-hash batch cache for `/get_transactions` and `/gettransactions`
 * (plan §3.3):
 *  - Looks up each hash individually under `e<epoch>:tx:<hash>:<flags>`.
 *  - Serves full hits from cache with zero upstream calls.
 *  - On partial/full misses, fetches ONLY the missed hashes from upstream,
 *    caches confirmed txs with `block_height <= quorum_tip - 10` and
 *    `!in_pool` for 30 days, and reassembles the combined response in the
 *    caller's original order.
 *
 * Returns `null` when the request is not eligible for batch splitting (e.g.
 * missing/empty `txs_hashes`, degraded/missing snapshot, or non-JSON body),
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
    if (typeof h !== 'string' || !TX_HASH_RE.test(h)) return null;
    hashes.push(h.toLowerCase());
  }

  const epoch = snapshot.epoch ?? 0;
  const safeHeight = snapshot.quorum_tip - TIP_SAFETY_DEPTH;
  const decodeAsJson = Boolean(req.decode_as_json);
  const prune = Boolean(req.prune);
  const flagSuffix = `${decodeAsJson ? 1 : 0}:${prune ? 1 : 0}`;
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
  if (misses.length === 0) {
    const payload = assembleTxResponse(hashes, cachedByHash, new Set(), decodeAsJson);
    return {
      response: jsonResponse(200, payload, {
        'mnr-cache': 'hit',
        'mnr-verify': 'ok',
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
  if (!outcome.response.ok) {
    const fh = new Headers(outcome.response.headers);
    fh.set('mnr-upstream', outcome.node.id);
    fh.set('mnr-verify', outcome.verify);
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
  }

  let parsed: GetTxResponse;
  try {
    parsed = (await outcome.response.clone().json()) as GetTxResponse;
  } catch {
    const fh = new Headers(outcome.response.headers);
    fh.set('mnr-upstream', outcome.node.id);
    fh.set('mnr-verify', outcome.verify);
    return {
      response: new Response(outcome.response.body, {
        status: outcome.response.status,
        statusText: outcome.response.statusText,
        headers: fh,
      }),
      cacheHit: false,
      status: outcome.response.status,
    };
  }

  const missedSet = new Set<string>(
    Array.isArray(parsed.missed_tx) ? parsed.missed_tx.map((h) => h.toLowerCase()) : [],
  );
  const fetchedByHash = new Map<string, CachedTxRecord>();
  const txs = Array.isArray(parsed.txs) ? parsed.txs : [];
  const hexes = Array.isArray(parsed.txs_as_hex) ? parsed.txs_as_hex : [];
  const jsons = Array.isArray(parsed.txs_as_json) ? parsed.txs_as_json : [];

  for (let i = 0; i < txs.length; i++) {
    const tx = txs[i];
    const hash = typeof tx?.tx_hash === 'string' ? tx.tx_hash.toLowerCase() : null;
    if (!hash) continue;
    const rec: CachedTxRecord = {
      tx,
      ...(hexes[i] !== undefined ? { as_hex: hexes[i] } : {}),
      ...(jsons[i] !== undefined ? { as_json: jsons[i] } : {}),
    };
    fetchedByHash.set(hash, rec);

    // Cache only confirmed txs below tip - 10 (never mempool / young txs).
    const blockHeight = typeof tx.block_height === 'number' ? tx.block_height : null;
    const inPool = tx.in_pool === true;
    if (!inPool && blockHeight !== null && blockHeight > 0 && blockHeight <= safeHeight) {
      const toCache = jsonResponse(200, rec, { 'cache-control': hitCacheControl() });
      waitUntil(cache.put(txKey(hash), toCache, { ttlSeconds: IMMUTABLE_TTL_SECS }).catch(() => undefined));
    }
  }

  const merged = new Map<string, CachedTxRecord>([...cachedByHash, ...fetchedByHash]);
  const payload = assembleTxResponse(hashes, merged, missedSet, decodeAsJson, parsed);
  const extraHeaders: Record<string, string> = {
    'mnr-upstream': outcome.node.id,
    'mnr-verify': outcome.verify,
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

  for (const h of hashes) {
    const rec = records.get(h);
    if (rec) {
      txs.push(rec.tx);
      if (rec.as_hex !== undefined) txsAsHex.push(rec.as_hex);
      if (decodeAsJson && rec.as_json !== undefined) txsAsJson.push(rec.as_json);
    } else if (missedSet.has(h) || !records.has(h)) {
      missed.push(h);
    }
  }

  const out: GetTxResponse = {
    status: upstreamBase?.status ?? 'OK',
    txs,
    ...(txsAsHex.length > 0 ? { txs_as_hex: txsAsHex } : {}),
    ...(decodeAsJson && txsAsJson.length > 0 ? { txs_as_json: txsAsJson } : {}),
    ...(missed.length > 0 ? { missed_tx: missed } : {}),
  };
  if (upstreamBase?.top_hash !== undefined) out.top_hash = upstreamBase.top_hash;
  if (upstreamBase?.untrusted !== undefined) out.untrusted = upstreamBase.untrusted;
  return out;
}

/**
 * Split a `get_block_headers_range` request that straddles `quorum_tip - 10`
 * (plan §3.3): cache the immutable prefix `[start, safeHeight]` for 30 d,
 * fetch `[safeHeight + 1, end]` live uncached, and merge `headers`.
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
  if (!(bounds.start <= safeHeight && bounds.end > safeHeight)) return null;

  const epoch = snapshot.epoch ?? 0;
  const immKey = cacheKey(epoch, method, `range:${bounds.start}:${safeHeight}`);

  // 1. Immutable prefix [start, safeHeight] — try cache first.
  let immHeaders: unknown[] | null = null;
  let immCacheHit = false;
  const hit = await cache.match(immKey);
  if (hit) {
    try {
      const parsed = (await hit.json()) as { result?: { headers?: unknown[] } };
      if (Array.isArray(parsed?.result?.headers)) {
        immHeaders = parsed.result.headers;
        immCacheHit = true;
      }
    } catch {
      /* corrupt entry → re-fetch */
    }
  }

  let immVerify = immCacheHit ? 'ok' : 'none';
  let immUpstream = '';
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
      if (parsed.error || !Array.isArray(parsed.result?.headers)) return null;
      immHeaders = parsed.result.headers;
      immVerify = immRes.verify;
      immUpstream = immRes.node.id;
      const toCache = jsonResponse(200, parsed, { 'cache-control': hitCacheControl() });
      waitUntil(cache.put(immKey, toCache, { ttlSeconds: IMMUTABLE_TTL_SECS }).catch(() => undefined));
    } catch {
      return null;
    }
  }

  // 2. Live suffix [safeHeight + 1, end] — never cached.
  const liveReq = JSON.stringify({
    jsonrpc: '2.0',
    id: rpcId ?? 0,
    method,
    params: { start_height: safeHeight + 1, end_height: bounds.end },
  });
  const liveRes = await dispatchRead(
    env,
    ranked,
    '/json_rpc',
    { method: 'POST', body: liveReq, contentType: 'application/json' },
    timeoutMs,
    validate,
  );
  if (!liveRes.response.ok) {
    const fh = new Headers(liveRes.response.headers);
    fh.set('mnr-upstream', liveRes.node.id);
    fh.set('mnr-verify', liveRes.verify);
    return {
      response: new Response(liveRes.response.body, {
        status: liveRes.response.status,
        statusText: liveRes.response.statusText,
        headers: fh,
      }),
      status: liveRes.response.status,
    };
  }

  let liveParsed: { error?: unknown; result?: Record<string, unknown> };
  try {
    liveParsed = (await liveRes.response.clone().json()) as {
      error?: unknown;
      result?: Record<string, unknown>;
    };
  } catch {
    return null;
  }
  if (liveParsed.error || !Array.isArray(liveParsed.result?.headers)) {
    return {
      response: jsonResponse(200, { ...liveParsed, id: rpcId ?? null }, {
        'mnr-upstream': liveRes.node.id,
        'mnr-verify': liveRes.verify,
      }),
      status: 200,
    };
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
    'mnr-upstream': liveRes.node.id || immUpstream,
    'mnr-verify': liveRes.verify === 'ok' && immVerify === 'ok' ? 'ok' : liveRes.verify,
  };
  if (immCacheHit) extra['mnr-cache'] = 'partial';
  if (liveRes.retried) extra['mnr-failover'] = '1';
  return { response: jsonResponse(200, mergedBody, extra), status: 200 };
}
