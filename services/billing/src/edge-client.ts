import {
  CloudflareProvisioner,
  type KVLike,
  type TenantDOClient,
  type TenantProvisioner,
} from "./provisioning.ts";

/**
 * The §5 "Cloudflare API client" transports: billing runs on a separate
 * VPS ("billing box") and reaches Cloudflare over HTTPS, so the injected
 * `KVLike`/`TenantDOClient` ports of `CloudflareProvisioner` need real
 * HTTP implementations before anything can talk to production:
 *
 *  - `CloudflareKVRest`  — Workers KV REST API (write port).
 *  - `HttpTenantDOClient` — the edge internal Worker route, service-token
 *    protected, forwarding to TenantDO /provision.
 *  - `HttpEdgeReadback`  — the read-back port. It reads through the SAME
 *    internal Worker route as the TenantDO call, so the read is answered
 *    from the same colo that ran provision() (plan §3.1: the KV read-back
 *    must happen "from the same colo"; the global REST API cannot promise
 *    that within the ≤60 s propagation window).
 *
 * Off-request by construction: these classes live in services/billing and
 * are only ever constructed by the billing box process (watcher pass /
 * free-tier provisioning). Nothing in apps/edge imports them and no code
 * here is reachable from the gateway request path.
 *
 * Secrets policy: the API token and the service token are sent only as
 * `Authorization: Bearer …` and never appear in thrown error messages or
 * logs (the plan's "no request logging" policy extends here).
 */

export interface EdgeProvisionerConfig {
  /** Cloudflare API token with `Workers KV:Edit` on the tenant namespace. */
  cfApiToken: string;
  /** Cloudflare account id. */
  cfAccountId: string;
  /** KV namespace id holding `tok:<sha256hex(token)>` records. */
  cfKvNamespaceId: string;
  /** Base URL of the edge internal Worker route (colo-pinned), e.g.
   *  https://internal.rpc.mnr.network — plan §5 service-token route. */
  edgeInternalUrl: string;
  /** Service token protecting the internal Worker route. */
  edgeServiceToken: string;
  /** Cloudflare Access service token client ID/secret for internal.rpc.<domain>. */
  cfAccessClientId?: string;
  cfAccessClientSecret?: string;
  /** Public daemon_address base, e.g. https://rpc.mnr.network. */
  rpcBaseUrl: string;
  /** Override for tests; default the Cloudflare public API. */
  cfApiBaseUrl?: string;
}

/** Cloudflare REST envelope error check: on failure the API answers 200/4xx
 *  with {"success": false, "errors": [...]}; surface the first message. */
async function assertCfOk(res: Response, what: string): Promise<void> {
  if (res.ok) return;
  let detail = `HTTP ${res.status}`;
  try {
    const body = (await res.json()) as { errors?: Array<{ message?: string }> };
    const first = body.errors?.[0]?.message;
    if (first) detail = `HTTP ${res.status}: ${first}`;
  } catch {
    /* keep the status-only detail */
  }
  throw new Error(`${what} failed: ${detail}`);
}

/** Workers KV over the Cloudflare REST API (values endpoint). Implements
 *  the `KVLike` write port for the billing box. */
export class CloudflareKVRest implements KVLike {
  private readonly cfg: EdgeProvisionerConfig;
  constructor(cfg: EdgeProvisionerConfig) {
    this.cfg = cfg;
  }

  private headers(): Record<string, string> {
    return { Authorization: `Bearer ${this.cfg.cfApiToken}` };
  }

  private valueUrl(key: string): string {
    const base = this.cfg.cfApiBaseUrl ?? "https://api.cloudflare.com";
    return `${base}/client/v4/accounts/${encodeURIComponent(this.cfg.cfAccountId)}` +
      `/storage/kv/namespaces/${encodeURIComponent(this.cfg.cfKvNamespaceId)}` +
      `/values/${encodeURIComponent(key)}`;
  }

  async put(key: string, value: string): Promise<void> {
    const res = await fetch(this.valueUrl(key), {
      method: "PUT",
      headers: { ...this.headers(), "Content-Type": "text/plain" },
      body: value,
    });
    await assertCfOk(res, "KV put");
  }

  async get(key: string): Promise<string | null> {
    const res = await fetch(this.valueUrl(key), { method: "GET", headers: this.headers() });
    if (res.status === 404) return null;
    await assertCfOk(res, "KV get");
    return res.text();
  }
}

/** TenantDO provision over the edge internal Worker route (plan §5:
 *  "call TenantDO via an internal Worker route protected by a service
 *  token"). The body is the TenantDO /provision wire contract (snake_case,
 *  valid_until in Unix ms). */
export class HttpTenantDOClient implements TenantDOClient {
  private readonly url: string;
  private readonly serviceToken: string;
  private readonly cfAccessClientId?: string;
  private readonly cfAccessClientSecret?: string;

  constructor(
    url: string,
    serviceToken: string,
    access?: { clientId?: string; clientSecret?: string },
  ) {
    this.url = url;
    this.serviceToken = serviceToken;
    this.cfAccessClientId = access?.clientId;
    this.cfAccessClientSecret = access?.clientSecret;
  }

  async provision(body: {
    tenant_id: string;
    tier: string;
    token_hash: string;
    valid_until: number;
  }): Promise<{ ok: true }> {
    const headers: Record<string, string> = {
      Authorization: `Bearer ${this.serviceToken}`,
      "Content-Type": "application/json",
    };
    if (this.cfAccessClientId && this.cfAccessClientSecret) {
      headers["CF-Access-Client-Id"] = this.cfAccessClientId;
      headers["CF-Access-Client-Secret"] = this.cfAccessClientSecret;
    }
    const res = await fetch(this.url, {
      method: "POST",
      headers,
      body: JSON.stringify(body),
    });
    if (!res.ok) {
      // Fail closed: a non-2xx means the DO did not provision; never
      // proceed to the read-back.
      throw new Error(`TenantDO provision failed: HTTP ${res.status}`);
    }
    return { ok: true };
  }
}

/** Read-back port answering through the edge internal Worker route, i.e.
 *  the same colo that executed TenantDO.provision. Read-only by contract:
 *  `put` always throws, so it can never silently become the write port. */
export class HttpEdgeReadback implements KVLike {
  private readonly internalUrl: string;
  private readonly serviceToken: string;
  private readonly cfAccessClientId?: string;
  private readonly cfAccessClientSecret?: string;

  constructor(
    internalUrl: string,
    serviceToken: string,
    access?: { clientId?: string; clientSecret?: string },
  ) {
    this.internalUrl = internalUrl;
    this.serviceToken = serviceToken;
    this.cfAccessClientId = access?.clientId;
    this.cfAccessClientSecret = access?.clientSecret;
  }

  async put(
    _key: string,
    _value: string,
    _opts?: { expirationTtl?: number },
  ): Promise<void> {
    throw new Error("edge read-back port is read-only");
  }

  async get(key: string): Promise<string | null> {
    const headers: Record<string, string> = {
      Authorization: `Bearer ${this.serviceToken}`,
    };
    if (this.cfAccessClientId && this.cfAccessClientSecret) {
      headers["CF-Access-Client-Id"] = this.cfAccessClientId;
      headers["CF-Access-Client-Secret"] = this.cfAccessClientSecret;
    }
    const res = await fetch(
      `${this.internalUrl}/kv/${encodeURIComponent(key)}`,
      { headers },
    );
    if (res.status === 404) return null;
    if (!res.ok) throw new Error(`edge read-back failed: HTTP ${res.status}`);
    return res.text();
  }
}

/** Compose the production provisioner: KV REST write port, internal-route
 *  DO client, internal-route same-colo read-back port. */
export function createEdgeProvisioner(cfg: EdgeProvisionerConfig): TenantProvisioner {
  const access = { clientId: cfg.cfAccessClientId, clientSecret: cfg.cfAccessClientSecret };
  const base = cfg.edgeInternalUrl.replace(/\/$/, "");
  return new CloudflareProvisioner(
    new CloudflareKVRest(cfg),
    new HttpTenantDOClient(`${base}/provision`, cfg.edgeServiceToken, access),
    cfg.rpcBaseUrl,
    new HttpEdgeReadback(base, cfg.edgeServiceToken, access),
  );
}