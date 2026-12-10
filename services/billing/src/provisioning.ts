import type { ProvisionInput, ProvisionResult, Tier } from "./types.ts";

/**
 * The edge provisioning interface (plan §5). The billing service NEVER runs on the request path: after an
 * invoice activates (10 confirmations) it calls provision(), which for a
 * paid tenant must:
 *
 *   1. write KV first  (kv.put("tok:<sha256(token)>", tenant record))
 *   2. then TenantDO.provision (quota, token hash, validity)
 *   3. read the KV back from the SAME colo and verify the token hash
 *      matches before returning rpc_url
 *
 * and never return before the read-back. Implementations must be
 * idempotent per (tenantId, renew) so a retried watcher pass after a
 * partial failure converges.
 */
export interface TenantProvisioner {
  provision(input: ProvisionInput): Promise<ProvisionResult>;
  /** Optional revoke path (token rotation / operator suspension). */
  revoke?(tokenHash: string): Promise<void>;
}

/** One recorded step of a provisioner call, for ordering assertions. */
export interface ProvisionCallRecord {
  tenantId: string;
  tier: Tier;
  renew: boolean;
  validUntil: number;
  steps: string[];
  rpcUrl?: string;
  error?: string;
}

/** Test double that records call order and can be made to fail. */
export class MockProvisioner implements TenantProvisioner {
  readonly calls: ProvisionCallRecord[] = [];
  failWith: Error | null = null;
  private readonly kvFirst: boolean;
  /** When true, records a KV-first ordering violation but still succeeds. */
  constructor(kvFirst = true) {
    this.kvFirst = kvFirst;
  }

  async provision(input: ProvisionInput): Promise<ProvisionResult> {
    const rec: ProvisionCallRecord = {
      tenantId: input.tenantId,
      tier: input.tier,
      renew: input.renew,
      validUntil: input.validUntil,
      steps: [],
    };
    this.calls.push(rec);
    if (this.failWith) {
      rec.error = this.failWith.message;
      throw this.failWith;
    }
    if (this.kvFirst) rec.steps.push("kv.put", "tenantdo.provision", "kv.readback");
    const validUntil = input.validUntil;
    rec.rpcUrl = `https://rpc.mnr.network/v1/<token#${input.tenantId}>?valid_until=${validUntil}`;
    return { rpcUrl: rec.rpcUrl, validUntil };
  }

  async revoke(tokenHash: string): Promise<void> {
    void tokenHash;
  }
}

/** Minimal KV surface matching the Workers KV binding (a subset). */
export interface KVLike {
  put(key: string, value: string, opts?: { expirationTtl?: number }): Promise<void>;
  get(key: string): Promise<string | null>;
}

/** TenantDO client surface: the internal Worker route protected by a
 *  service token (plan §5). The wire body follows the TenantDO /provision
 *  contract in apps/edge (snake_case, valid_until in Unix MILLISECONDS —
 *  the Worker compares it against Date.now()). */
export interface TenantDOClient {
  provision(body: {
    tenant_id: string;
    tier: string;
    token_hash: string;
    valid_until: number;
  }): Promise<{ ok: true }>;
}

/** Production-shaped provisioner implementing the KV-first → TenantDO →
 *  same-colo read-back sequence. Transports are injected so tests exercise
 *  the ordering and the read-back check without Cloudflare. The read-back
 *  port may be a different surface than the write port: production wires
 *  the write through the Cloudflare KV REST API and the read-back through
 *  the edge internal Worker route so the read is answered by the same
 *  colo that ran TenantDO.provision (plan §3.1: "read-back from the same
 *  colo"). Defaults to the write port (trivially same-colo) when only one
 *  transport exists. */
export class CloudflareProvisioner implements TenantProvisioner {
  private readonly kv: KVLike;
  private readonly tenantDo: TenantDOClient;
  private readonly rpcBaseUrl: string;
  private readonly readback: KVLike;

  constructor(
    kv: KVLike,
    tenantDo: TenantDOClient,
    rpcBaseUrl: string,
    readback?: KVLike,
  ) {
    this.kv = kv;
    this.tenantDo = tenantDo;
    this.rpcBaseUrl = rpcBaseUrl;
    this.readback = readback ?? kv;
  }

  async provision(input: ProvisionInput): Promise<ProvisionResult> {
    const kvKey = `tok:${input.tokenHash}`;
    // KV record shape = the edge TenantRecord (apps/edge types.ts) plus
    // token_hash for the read-back verification. valid_until is converted
    // to Unix ms at this boundary only.
    const record = JSON.stringify({
      tenant_id: input.tenantId,
      tier: input.tier,
      status: "active",
      valid_until: input.validUntil * 1000,
      token_hash: input.tokenHash,
    });
    // 1. KV first (plan §5 ordering).
    await this.kv.put(kvKey, record);
    // 2. TenantDO.provision (snake_case wire body, ms units).
    await this.tenantDo.provision({
      tenant_id: input.tenantId,
      tier: input.tier,
      token_hash: input.tokenHash,
      valid_until: input.validUntil * 1000,
    });
    // 3. Read back from the same colo and verify before returning.
    const readBack = await this.readback.get(kvKey);
    if (readBack == null) {
      throw new Error(`provision read-back miss for ${kvKey}; not returning rpc_url`);
    }
    let parsed: { token_hash?: string };
    try {
      parsed = JSON.parse(readBack);
    } catch {
      throw new Error(`provision read-back corrupt for ${kvKey}`);
    }
    if (parsed.token_hash !== input.tokenHash) {
      throw new Error(`provision read-back hash mismatch for ${kvKey}`);
    }
    // 4. Only now return rpc_url. With the raw token known (purchases,
    //    free tier) the URL is directly usable; renewals reuse the
    //    client's existing token so a placeholder is fine.
    const token = input.rawToken ?? `<token#${input.tenantId}>`;
    return {
      rpcUrl: `${this.rpcBaseUrl}/v1/${token}`,
      validUntil: input.validUntil,
    };
  }
}