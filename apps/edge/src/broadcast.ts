/**
 * `broadcast.ts` — send_raw_transaction fan-out (plan §3.3 BROADCAST).
 *
 * Fan out to ALL healthy nodes in parallel (5 s each, 6 s overall budget);
 * success if ≥1 node returns `status: OK`; response carries
 * `Mnr-Relayed: k/n`. If all reject, return the first node's error verbatim
 * (first = best-ranked). No retries — tx is idempotent on-chain.
 */

import { fetchNode, jsonResponse, nodeHeaders } from './dispatch';
import type { VerifyState } from './dispatch';
import type { Env, HealthSnapshot, NodeHealth } from './types';
import { rankNodes } from './dispatch';

const PER_NODE_TIMEOUT_MS = 5000;

/**
 * Verification state for a broadcast (audit gap G2, replaces the hard-coded
 * 'none'): a send_raw_transaction body carries no block reference to
 * compare, so the state reflects the accepting nodes' prober-side
 * `on_quorum_tip` flags — 'ok' when every node that accepted the tx was on
 * the quorum tip, 'mismatch' when an off-tip node accepted it, 'none' when
 * nothing was accepted or the snapshot has no usable quorum tip.
 */
function broadcastVerifyState(snapshot: HealthSnapshot | null, okNodes: NodeHealth[]): VerifyState {
  if (okNodes.length === 0) return 'none';
  if (
    !snapshot ||
    snapshot.degraded ||
    snapshot.quorum_tip === null ||
    typeof snapshot.quorum_tip_hash !== 'string' ||
    snapshot.quorum_tip_hash.length === 0
  ) {
    return 'none';
  }
  return okNodes.every((n) => n.on_quorum_tip) ? 'ok' : 'mismatch';
}

interface MoneroSendResult {
  status?: string;
  // other fields (double-spend, fee, etc.) pass through untouched
  [k: string]: unknown;
}

export interface BroadcastOutcome {
  response: Response;
  relayed: number;
  total: number;
}

export async function broadcastRawTransaction(
  env: Env,
  snapshot: HealthSnapshot | null,
  body: unknown,
  fallbackNodesList: NodeHealth[],
  /** Legacy path the tx write is posted to (monerod serves it there). */
  wirePath = '/send_raw_transaction',
  opts: { legacy?: boolean; rpcId?: unknown } = {},
): Promise<BroadcastOutcome> {
  const ranked = rankNodes(snapshot, false);
  const targets = ranked.length > 0 ? ranked : fallbackNodesList;
  if (targets.length === 0) {
    return {
      response: jsonResponse(503, {
        jsonrpc: '2.0',
        error: { code: -32000, message: 'no healthy nodes' },
      }),
      relayed: 0,
      total: 0,
    };
  }
  const headers = nodeHeaders(env, 'application/json');
  const results = await Promise.allSettled(
    targets.map((node) =>
      fetchNode(
        node,
        wirePath,
        { method: 'POST', body: JSON.stringify(body), headers },
        PER_NODE_TIMEOUT_MS,
        headers,
      ),
    ),
  );

  const okNodes: NodeHealth[] = [];
  let acceptedResult: MoneroSendResult | undefined;
  let firstError: Response | undefined;
  for (let i = 0; i < targets.length; i++) {
    const r = results[i];
    if (r.status !== 'fulfilled' || r.value === null) {
      firstError ??= jsonResponse(502, {
        jsonrpc: '2.0',
        error: { code: -32603, message: 'upstream error' },
      });
      continue;
    }
    const res = r.value;
    let parsed: unknown;
    try {
      parsed = await res.clone().json();
    } catch {
      parsed = undefined;
    }
    // monerod's legacy /send_raw_transaction returns a flat object
    // ({status: "OK", ...}); also accept JSON-RPC wrapped {result: {status: "OK"}}
    // for mocks/proxies that wrap it.
    const obj = parsed && typeof parsed === 'object' ? (parsed as Record<string, unknown>) : undefined;
    const rpcResult: MoneroSendResult | undefined =
      obj && obj.result && typeof obj.result === 'object'
        ? (obj.result as MoneroSendResult)
        : obj && typeof obj.status === 'string'
          ? (obj as MoneroSendResult)
          : undefined;
    if (res.ok && rpcResult?.status === 'OK') {
      okNodes.push(targets[i]);
      acceptedResult ??= rpcResult;
    } else {
      firstError ??= res;
    }
  }

  if (okNodes.length > 0 && acceptedResult) {
    // success: ≥1 node accepted; preserve legacy flat body for legacy callers
    // and JSON-RPC 2.0 envelope for /json_rpc callers.
    const payload = opts.legacy
      ? acceptedResult
      : {
          jsonrpc: '2.0',
          id: opts.rpcId ?? null,
          result: acceptedResult,
        };
    const res = jsonResponse(200, payload, {
      'mnr-relayed': `${okNodes.length}/${targets.length}`,
      'mnr-upstream': okNodes[0].id,
      'mnr-verify': broadcastVerifyState(snapshot, okNodes),
    });
    return { response: res, relayed: okNodes.length, total: targets.length };
  }
  // all rejected → first node's error verbatim (wrapped in JSON-RPC envelope
  // when the client called /json_rpc and the upstream returned flat legacy JSON).
  const base =
    firstError ??
    jsonResponse(502, {
      jsonrpc: '2.0',
      id: opts.rpcId ?? null,
      error: { code: -32603, message: 'upstream error' },
    });
  const headersOut = new Headers(base.headers);
  headersOut.set('mnr-relayed', `0/${targets.length}`);
  headersOut.set('mnr-verify', broadcastVerifyState(snapshot, []));
  if (!opts.legacy) {
    try {
      const parsed = (await base.clone().json()) as Record<string, unknown> | null;
      if (parsed && typeof parsed === 'object' && !('jsonrpc' in parsed)) {
        const wrapped =
          'error' in parsed
            ? { jsonrpc: '2.0', id: opts.rpcId ?? null, error: parsed.error }
            : { jsonrpc: '2.0', id: opts.rpcId ?? null, result: parsed };
        headersOut.set('content-type', 'application/json');
        return {
          response: new Response(JSON.stringify(wrapped), { status: base.status, headers: headersOut }),
          relayed: 0,
          total: targets.length,
        };
      }
    } catch {
      /* non-JSON body: forward verbatim */
    }
  }
  return {
    response: new Response(base.body, { status: base.status, headers: headersOut }),
    relayed: 0,
    total: targets.length,
  };
}