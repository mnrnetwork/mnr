/**
 * `dispatch.ts` — node ranking, retry-once failover, header allow-list, and
 * per-method dispatch (plan §3.4).
 *
 * - Ranking: healthy nodes sorted by (on_quorum_tip desc, ema_latency asc).
 * - Reads go to rank 1; on connection error, 5xx or timeout, retry ONCE on
 *  rank 2. No third attempt (bounded latency).
 * - Pruned node-c is eligible only when the request carries prune=true.
 * - Requests carry NO client identity: every header is rebuilt from an
 *  allow-list (no X-Forwarded-For, no CF-Connecting-IP, no client UA).
 * - Health snapshot: read from KV `health:snapshot` (10 s refresh cadence),
 *  else strongly-consistent GatewayState DO, else the ≤60 s stale window;
 *  beyond that the read path 503s with JSON-RPC -32000 "no healthy nodes"
 *  (no round-robin fallback). `fallbackNodes` survives only for the
 *  broadcast/stream paths (index.ts BROADCAST / PassthroughStream handling).
 */

import type { Env, HealthSnapshot, NodeHealth } from './types';
import { KV_KEYS } from './types';
import { GATEWAY_STATE_ID } from './do/HealthProber';
import { SNAPSHOT_MAX_AGE_MS, SNAPSHOT_VERSION } from './do/health/types';

/** KV copy is trusted for 30 s (SNAPSHOT_KV_TRUST_MS); GatewayState DO consulted beyond that. */
export const SNAPSHOT_KV_TRUST_MS = 30_000;

export interface SnapshotSource {
  snapshot: HealthSnapshot | null;
  /** 'kv' | 'do' | 'stale' | 'fallback' — drives the Mnr-Health header. */
  source: 'kv' | 'do' | 'stale' | 'fallback';
}

/**
 * A snapshot is usable only when it declares the schema version the Worker
 * knows (plan §3.5: unknown versions are refused, same as an over-age one)
 * AND is no older than `maxAgeMs`. Age semantics are unchanged from the
 * caller: the KV trust window (30 s) and the 60 s refusal.
 */
function usableSnapshot(
  snap: HealthSnapshot | null | undefined,
  now: number,
  maxAgeMs: number,
): snap is HealthSnapshot {
  if (!snap) return false;
  if (snap.version !== SNAPSHOT_VERSION) return false;
  return now - snap.generated_at <= maxAgeMs;
}

export async function getSnapshot(env: Env, now: number): Promise<SnapshotSource> {
  const kvRaw = await env.MNR_KV.get(KV_KEYS.healthSnapshot);
  if (kvRaw !== null) {
    try {
      const snap = JSON.parse(kvRaw) as HealthSnapshot;
      if (usableSnapshot(snap, now, SNAPSHOT_KV_TRUST_MS)) {
        return { snapshot: snap, source: 'kv' };
      }
      // KV copy untrusted (past window) or an unknown schema version:
      // consult the GatewayState DO, then the ≤60 s stale window.
      const viaDo = await readDoSnapshot(env);
      if (usableSnapshot(viaDo, now, SNAPSHOT_MAX_AGE_MS)) {
        return { snapshot: viaDo, source: 'do' };
      }
      if (usableSnapshot(snap, now, SNAPSHOT_MAX_AGE_MS)) {
        return { snapshot: snap, source: 'stale' };
      }
    } catch {
      /* malformed snapshot → fall through */
    }
  } else {
    const viaDo = await readDoSnapshot(env);
    if (usableSnapshot(viaDo, now, SNAPSHOT_MAX_AGE_MS)) {
      return { snapshot: viaDo, source: 'do' };
    }
  }
  return { snapshot: null, source: 'fallback' };
}

async function readDoSnapshot(env: Env): Promise<HealthSnapshot | null> {
  try {
    const stub = env.HEALTH_STATE.get(env.HEALTH_STATE.idFromName(GATEWAY_STATE_ID));
    const res = await stub.fetch('https://health-state/snapshot');
    if (!res.ok) return null;
    return (await res.json()) as HealthSnapshot;
  } catch {
    return null;
  }
}

/** Round-robin node list; used by the broadcast/stream paths when ranking is empty. */
export function fallbackNodes(env: Env, allowPruned = false): NodeHealth[] {
  const urls = (env.NODE_URLS ?? '').split(',').map((s) => s.trim()).filter(Boolean);
  const prunedIds = new Set(
    (env.NODE_PRUNED_IDS ?? 'c').split(',').map((s) => s.trim()).filter(Boolean),
  );
  const nodes = urls.map((url, i) => {
    const slotId = i < 26 ? String.fromCharCode(97 + i) : `fallback-${i}`;
    return {
      id: `fallback-${i}`,
      url,
      healthy: true,
      pruned: prunedIds.has(slotId),
      height: 0,
      top_block_hash: '',
      on_quorum_tip: true,
      ema_latency_ms: 100,
    };
  });
  return allowPruned ? nodes : nodes.filter((n) => !n.pruned);
}

/**
 * Rank nodes for a request: healthy only; pruned nodes only when the request
 * allows them (prune=true); on-quorum-tip first, then lowest EMA latency.
 * In degraded mode there is no quorum tip, so ranking is by height desc
 * (plan §3.3 degraded behaviour).
 */
export function rankNodes(
  snapshot: HealthSnapshot | null,
  allowPruned: boolean,
): NodeHealth[] {
  if (!snapshot) return [];
  const candidates = snapshot.nodes.filter((n) => n.healthy && (allowPruned || !n.pruned));
  return candidates.sort((a, b) => {
    if (snapshot.degraded || snapshot.quorum_tip === null) {
      return b.height - a.height || a.ema_latency_ms - b.ema_latency_ms;
    }
    if (a.on_quorum_tip !== b.on_quorum_tip) return a.on_quorum_tip ? -1 : 1;
    return a.ema_latency_ms - b.ema_latency_ms;
  });
}

/**
 * Allow-listed headers sent to nodes (plan §3.4): content negotiation plus
 * the Cloudflare Access service token. Client IP, XFF, client UA never go
 * through — the node sees only the tunnel origin.
 */
export function nodeHeaders(env: Env, contentType?: string): Headers {
  const h = new Headers();
  h.set('user-agent', 'mnr-gateway-edge/1.0');
  if (contentType) h.set('content-type', contentType);
  h.set('accept', 'application/json, application/octet-stream');
  if (env.ACCESS_CLIENT_ID) h.set('cf-access-client-id', env.ACCESS_CLIENT_ID);
  if (env.ACCESS_CLIENT_SECRET) h.set('cf-access-client-secret', env.ACCESS_CLIENT_SECRET);
  return h;
}

export interface DispatchOutcome {
  response: Response;
  node: NodeHealth;
  /** true when rank-1 failed and rank-2 answered (retry-once path). */
  retried: boolean;
  /** true when rank-1 failed and rank-2 also failed (502 synthesized). */
  failed: boolean;
  /**
   * Per-response quorum-tip verification outcome for this dispatch
   * (plan §3.3 IMMUTABLE rule, audit gap G2). 'none' when the caller
   * supplied no validator (non-IMMUTABLE classes) or the response could
   * not be compared; surfaced verbatim as the `mnr-verify` header.
   */
  verify: VerifyState;
}

/** Result of comparing one node's response against the quorum tip. */
export type VerifyState = 'ok' | 'mismatch' | 'none';

/**
 * Validates one node's 2xx response before it is accepted (plan §3.3).
 * Returning 'mismatch' excludes that node for THIS request and lets the
 * retry-once loop try the next ranked node.
 */
export type ResponseValidator = (res: Response) => Promise<VerifyState>;

function isRetryable(res: Response): boolean {
  return res.status >= 500 || res.status === 408 || res.status === 504;
}

/**
 * Fetch a node with a per-method timeout. Returns null on connection error
 * or timeout (the two retry-once triggers, together with 5xx).
 */
export async function fetchNode(
  node: NodeHealth,
  path: string,
  init: RequestInit,
  timeoutMs: number,
  extraHeaders?: Headers,
): Promise<Response | null> {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const headers = extraHeaders ?? new Headers();
    const res = await fetch(`${node.url}${path}`, {
      ...init,
      signal: ctrl.signal,
      headers,
    });
    return res;
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Dispatch one read request: rank-1, retry once on rank-2 for connection
 * error / 5xx / timeout, and — when a validator is supplied — once more on
 * the next rank for a quorum-tip mismatch (the mismatched node is excluded
 * for this request only). Never a third attempt.
 */
export async function dispatchRead(
  env: Env,
  ranked: NodeHealth[],
  path: string,
  init: { method: 'POST'; body?: string | ArrayBuffer; contentType?: string },
  timeoutMs: number,
  validate?: ResponseValidator,
): Promise<DispatchOutcome> {
  if (ranked.length === 0) {
    return {
      response: jsonResponse(503, {
        jsonrpc: '2.0',
        error: { code: -32000, message: 'no healthy nodes' },
      }),
      node: {
        id: 'none',
        url: '',
        healthy: false,
        pruned: false,
        height: 0,
        top_block_hash: '',
        on_quorum_tip: false,
        ema_latency_ms: 0,
      },
      retried: false,
      failed: true,
      verify: 'none',
    };
  }
  const headers = nodeHeaders(env, init.contentType);
  const reqInit: RequestInit = { method: init.method, body: init.body };
  let lastFailure: Response | null = null;
  let sawMismatch = false;
  for (let i = 0; i < Math.min(2, ranked.length); i++) {
    const node = ranked[i];
    const res = await fetchNode(node, path, reqInit, timeoutMs, headers);
    if (res === null || isRetryable(res)) {
      if (res !== null) {
        // drain so the connection can be reused/closed cleanly
        await res.text().catch(() => undefined);
      }
      lastFailure = res;
      continue; // retry on the next rank (at most once)
    }
    // Per-response quorum-tip validation (IMMUTABLE classes only): a node
    // that answers with an off-tip block is excluded for this request and
    // the loop moves to the next ranked node — the same bounded single
    // retry as a connection error.
    const verify: VerifyState = validate ? await validate(res) : 'none';
    if (verify === 'mismatch') {
      await res.text().catch(() => undefined);
      sawMismatch = true;
      continue;
    }
    return { response: res, node, retried: i > 0, failed: false, verify };
  }
  // both attempts failed → synthesized upstream error
  void lastFailure;
  if (sawMismatch) {
    // every tried node answered off the quorum chain: no on-tip node
    // available for this request (plan §3.3 IMMUTABLE rule).
    return {
      response: jsonResponse(
        503,
        { jsonrpc: '2.0', error: { code: -32000, message: 'no on-tip nodes' } },
        { 'mnr-verify': 'mismatch' },
      ),
      node: ranked[Math.min(1, ranked.length - 1)],
      retried: ranked.length > 1,
      failed: true,
      verify: 'mismatch',
    };
  }
  return {
    response: jsonResponse(
      502,
      { jsonrpc: '2.0', error: { code: -32603, message: 'upstream error' } },
      { 'mnr-verify': 'none' },
    ),
    node: ranked[Math.min(1, ranked.length - 1)],
    retried: ranked.length > 1,
    failed: true,
    verify: 'none',
  };
}

export function jsonResponse(
  status: number,
  body: unknown,
  extraHeaders?: Record<string, string>,
): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      'content-type': 'application/json',
      'cache-control': 'no-store',
      ...extraHeaders,
    },
  });
}