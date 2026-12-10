/**
 * `auth.ts` — path-token + Basic-auth authentication (plan §3.1).
 *
 * - Token format: `sub_` + base58(32 random bytes), 256-bit entropy.
 * - Storage of truth: TenantDO; KV `tok:<sha256hex(token)>` is a read cache,
 *   cached in isolate memory for 30 s.
 * - Hashes are compared, never raw tokens; the raw token never reaches KV,
 *   DO state, logs, or error bodies.
 * - Unknown token → 401. Expired/suspended → 403 with a readable
 *   JSON-RPC error body so wallets show a reason.
 * - Rotation: old token keeps a 24 h grace window via `prev_token_hash`.
 */

import { KV_KEYS, type Env, type TenantRecord } from './types';

const TOKEN_PREFIX = 'sub_';
const B58_ALPHABET = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz';
const TOKEN_RE = /^sub_[1-9A-HJ-NP-Za-km-z]{40,60}$/;

/** Isolate-memory auth cache TTL (plan §3.1: 30 s). */
export const AUTH_CACHE_TTL_MS = 30_000;
/** Grace window for the previous token after rotation (plan §3.1: 24 h). */
export const ROTATION_GRACE_MS = 24 * 60 * 60 * 1000;

export function base58Encode(bytes: Uint8Array): string {
  // Count leading zero bytes: each maps to a leading '1' in base58.
  let zeros = 0;
  while (zeros < bytes.length && bytes[zeros] === 0) zeros++;

  // Little-endian base58 digits; classic repeated multiply-and-add.
  const digits: number[] = [];
  for (let i = zeros; i < bytes.length; i++) {
    let carry = bytes[i];
    for (let j = 0; j < digits.length; j++) {
      carry += digits[j] * 256;
      digits[j] = carry % 58;
      carry = Math.floor(carry / 58);
    }
    while (carry > 0) {
      digits.push(carry % 58);
      carry = Math.floor(carry / 58);
    }
  }

  let out = '1'.repeat(zeros);
  for (let i = digits.length - 1; i >= 0; i--) out += B58_ALPHABET[digits[i]];
  return out;
}

/** Generate a fresh tenant token: `sub_` + base58(32 random bytes). */
export function newToken(): string {
  const bytes = crypto.getRandomValues(new Uint8Array(32));
  return TOKEN_PREFIX + base58Encode(bytes);
}

/** Is this string shaped like a tenant token? */
export function isToken(s: string): boolean {
  return TOKEN_RE.test(s);
}

/** SHA-256 hex of a token — the only form that ever leaves the isolate. */
export async function tokenHash(token: string): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(token));
  return [...new Uint8Array(digest)]
    .map((b) => b.toString(16).padStart(2, '0'))
    .join('');
}

/**
 * Basic-auth tenant handle: the 8-char prefix of the token's SHA-256
 * (plan decision 5). Username field is free-form for wallets; password is
 * the token itself.
 */
export async function basicAuthTenantId(token: string): Promise<string> {
  return (await tokenHash(token)).slice(0, 8);
}

interface CacheEntry {
  record: TenantRecord;
  cached_at: number;
}

const authCache = new Map<string, CacheEntry>();

/** Test helper: drop the isolate auth cache. */
export function clearAuthCache(): void {
  authCache.clear();
}

export interface AuthResult {
  ok: true;
  tenant_id: string;
  tier: TenantRecord['tier'];
  valid_until: number;
  /** true when authenticated with the post-rotation grace token */
  via_grace: boolean;
  token_hash: string;
}

export type AuthError =
  | { status: 401; body: { error: { code: number; message: string } } }
  | { status: 403; body: { error: { code: number; message: string } } };

async function kvLookup(env: Env, hash: string, now: number): Promise<CacheEntry | undefined> {
  const hit = authCache.get(hash);
  if (hit && now - hit.cached_at < AUTH_CACHE_TTL_MS) return hit;
  const raw = await env.MNR_KV.get(KV_KEYS.tenantToken(hash));
  if (raw === null) {
    authCache.delete(hash);
    return undefined;
  }
  let parsed: TenantRecord & { grace_until?: number };
  try {
    parsed = JSON.parse(raw) as TenantRecord & { grace_until?: number };
  } catch {
    authCache.delete(hash);
    return undefined;
  }
  const entry: CacheEntry = {
    record: parsed,
    cached_at: now,
  };
  authCache.set(hash, entry);
  return entry;
}

/**
 * Resolve a raw token to a tenant. The rotation grace window is carried on
 * the OLD token's KV record (`grace_until`, written by the rotate endpoint);
 * after it lapses the token is rejected even though the KV entry may linger
 * (bounded over-serve window is already accepted for v1, plan §3.1).
 */
export async function authenticate(env: Env, token: string, now: number): Promise<AuthResult | AuthError> {
  if (!isToken(token)) {
    return { status: 401, body: jsonRpcError(-32001, 'invalid token') };
  }
  const hash = await tokenHash(token);
  const entry = await kvLookup(env, hash, now);
  if (!entry) {
    return { status: 401, body: jsonRpcError(-32001, 'invalid token') };
  }
  const rec = entry.record;
  const viaGrace = rec.grace_until !== undefined && now < rec.grace_until;
  if (rec.status === 'revoked') {
    return { status: 403, body: jsonRpcError(-32001, 'subscription revoked') };
  }
  if (rec.status !== 'active') {
    return { status: 403, body: jsonRpcError(-32001, 'subscription suspended') };
  }
  if (rec.valid_until <= now) {
    return { status: 403, body: jsonRpcError(-32001, 'subscription expired') };
  }
  if (rec.grace_until !== undefined && now >= rec.grace_until) {
    // grace window lapsed → old token is dead
    return { status: 401, body: jsonRpcError(-32001, 'invalid token') };
  }
  return {
    ok: true,
    tenant_id: rec.tenant_id,
    tier: rec.tier,
    valid_until: rec.valid_until,
    via_grace: viaGrace,
    token_hash: hash,
  };
}

/** JSON-RPC error body helper shared by auth and deny paths. */
export function jsonRpcError(code: number, message: string, data?: unknown): {
  jsonrpc: '2.0';
  error: { code: number; message: string; data?: unknown };
} {
  return { jsonrpc: '2.0', error: { code, message, ...(data === undefined ? {} : { data }) } };
}

/** Parse a single parameter value from an HTTP Digest header (`k="v"` or `k=v`). */
function digestParam(params: string, name: string): string | null {
  const re = new RegExp(`(?:^|[,\\s])${name}\\s*=\\s*(?:"([^"]*)"|([^,\\s]+))`, 'i');
  const m = re.exec(params);
  if (!m) return null;
  return (m[1] ?? m[2] ?? '').trim() || null;
}

/**
 * Single WWW-Authenticate challenge for 401 responses: Fetch `Headers`
 * collapses repeated `WWW-Authenticate` values into one comma-joined header
 * line, which Monero's epee Digest parser rejects (`kParseFailure`). Emit
 * exactly one scheme per response: Basic when the caller already sent Basic,
 * and Digest on unauthenticated first contact or Digest retries (stock
 * wallets using `--daemon-login <token>:x` speak Digest only).
 */
export function authChallengeHeaders(authorization?: string | null): Headers {
  const h = new Headers();
  if (authorization && /^Basic\s+/i.test(authorization.trim())) {
    h.set('www-authenticate', 'Basic realm="mnr"');
    return h;
  }
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  const nonce = [...bytes].map((b) => b.toString(16).padStart(2, '0')).join('');
  h.set(
    'www-authenticate',
    `Digest realm="mnr", qop="auth", algorithm=MD5, nonce="${nonce}", opaque="mnr"`,
  );
  return h;
}

/**
 * Extract credentials from path token, HTTP Basic (password OR username), or
 * HTTP Digest (username — stock Monero wallets speak Digest only and carry
 * the token in the username slot because Digest cannot verify against a
 * stored hash).
 */
export function extractToken(url: URL, authorization: string | null): string | null {
  // path form: /v1/<token>/…
  const m = url.pathname.match(/^\/v1\/([^/]+)(?:\/|$)/);
  if (m && isToken(m[1])) return m[1];
  if (!authorization) return null;
  const trimmed = authorization.trim();
  // Basic-auth form: password = token (plan §3.1) or username = token (stock --daemon-login <tok>:x)
  if (/^Basic\s+/i.test(trimmed)) {
    try {
      const decoded = atob(trimmed.replace(/^Basic\s+/i, '').trim());
      const colon = decoded.indexOf(':');
      if (colon >= 0) {
        const user = decoded.slice(0, colon);
        const password = decoded.slice(colon + 1);
        if (isToken(password)) return password;
        if (isToken(user)) return user;
      } else if (isToken(decoded)) {
        return decoded;
      }
    } catch {
      /* malformed base64 → no token */
    }
  }
  // Digest-auth form: stock Monero wallets put the token in username="..."
  if (/^Digest\s+/i.test(trimmed)) {
    const rest = trimmed.replace(/^Digest\s+/i, '');
    const username = digestParam(rest, 'username');
    if (username && isToken(username)) return username;
  }
  return null;
}