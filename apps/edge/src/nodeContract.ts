/**
 * `nodeContract.ts` — the single source of truth for the OUTBOUND node RPC
 * contract (monerod behind the Cloudflare Access-protected tunnel).
 *
 * Two callers must agree byte for byte, or the mesh silently breaks while the
 * unit tests stay green:
 *
 *   - `dispatch.ts` (request path, plan §3.4): builds `${node.url}${path}` and
 *     sends the allow-listed headers incl. the Access service token
 *     (`nodeHeaders`, dispatch.ts:110).
 *   - `do/health/engine.ts` + `do/HealthProber.ts` (probe loop, plan §3.5):
 *     must POST to the SAME path shape and carry the SAME Access headers, or
 *     the tunnel's Access application rejects the probe (403) and the
 *     node-agent ingress answers 404 — the nodes then look permanently down
 *     even though monerod is up.
 *
 * This module deliberately reads the SAME env var names `dispatch.ts` already
 * uses (`ACCESS_CLIENT_ID` / `ACCESS_CLIENT_SECRET`, `src/types.ts` Env) so a
 * deployment cannot configure the request path and leave the probe unauthenticated.
 */

/** JSON-RPC path monerod serves on; `dispatch.ts` appends the same one. */
export const NODE_JSON_RPC_PATH = '/json_rpc';

/** Env slice carrying the Cloudflare Access service token (secrets). */
export interface NodeAccessEnv {
  ACCESS_CLIENT_ID?: string;
  ACCESS_CLIENT_SECRET?: string;
}

/** What the prober needs from an outbound node RPC call. */
export interface NodeRpcInit {
  body: string;
  signal: AbortSignal;
  /** Wire path; defaults to `NODE_JSON_RPC_PATH` when omitted. */
  path?: string;
  /** Pre-built headers; rebuilt from env when omitted. */
  headers?: Record<string, string>;
}

/** Minimal Response-like result the probe engine consumes. */
export interface NodeRpcResult {
  status: number;
  json(): Promise<unknown>;
}

/** `fetch`-shaped callable the contract helper wraps (injectable for tests). */
export type NodeFetchImpl = (url: string, init: RequestInit) => Promise<Response>;

/**
 * Build the RPC URL for a configured node URL.
 *
 * `wrangler.toml` vars (NODE_A_URL/B/C_URL, NODE_URLS) hold a bare origin, so
 * the JSON-RPC path has to be appended — exactly what `dispatch.ts` does via
 * `fetchNode(node, path, …)`. A configured URL that already carries a path
 * (e.g. a reverse-proxied `/rpc` prefix) is used verbatim, so an operator who
 * pins the full endpoint is not silently doubled.
 */
export function nodeRpcUrl(nodeUrl: string, path: string = NODE_JSON_RPC_PATH): string {
  const trimmed = nodeUrl.trim().replace(/\/+$/, '');
  if (trimmed.length === 0) return trimmed;
  let pathname = '';
  try {
    pathname = new URL(trimmed).pathname;
  } catch {
    // Not a parseable URL (or a bare host): append the path so the request
    // still reaches monerod instead of the tunnel's default route.
    return `${trimmed}${path}`;
  }
  if (pathname.length > 0 && pathname !== '/') return trimmed;
  return `${trimmed}${path}`;
}

/**
 * Headers for a node RPC call, matching `dispatch.ts` `nodeHeaders()`:
 * content type plus the Access service token, and ONLY the token when the
 * corresponding env var is set (never a half-configured pair).
 */
export function nodeRpcHeaders(
  env?: NodeAccessEnv,
  contentType: string = 'application/json',
): Record<string, string> {
  const headers: Record<string, string> = { 'content-type': contentType };
  if (env?.ACCESS_CLIENT_ID) headers['cf-access-client-id'] = env.ACCESS_CLIENT_ID;
  if (env?.ACCESS_CLIENT_SECRET) headers['cf-access-client-secret'] = env.ACCESS_CLIENT_SECRET;
  return headers;
}

/**
 * Build the probe's `deps.fetch` implementation: one POST to the node's JSON-RPC
 * endpoint with the Access headers. `fetchImpl` is injectable so unit tests can
 * record the exact URL and headers the probe emits.
 */
export function createNodeRpcFetch(
  env?: NodeAccessEnv,
  fetchImpl: NodeFetchImpl = (url, init) => fetch(url, init),
): (url: string, init: NodeRpcInit) => Promise<NodeRpcResult> {
  return async (url, init) => {
    const res = await fetchImpl(nodeRpcUrl(url, init.path), {
      method: 'POST',
      headers: init.headers ?? nodeRpcHeaders(env),
      body: init.body,
      signal: init.signal,
    });
    return { status: res.status, json: () => res.json() };
  };
}