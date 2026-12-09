import { describe, expect, it } from "vitest";
import { CloudflareProvisioner, type KVLike, type TenantDOClient } from "../src/provisioning.ts";
import type { ProvisionInput } from "../src/types.ts";

const INPUT: ProvisionInput = {
  tenantId: "t_1",
  tokenHash: "ab12",
  tier: "pro",
  months: 1,
  validUntil: 1_788_700_000,
  renew: false,
};

class FakeKV implements KVLike {
  readonly store = new Map<string, string>();
  readonly events: string[] = [];
  corrupt = false;
  async put(key: string, value: string): Promise<void> {
    this.events.push(`kv.put ${key}`);
    this.store.set(key, this.corrupt ? "not-json" : value);
  }
  async get(key: string): Promise<string | null> {
    this.events.push(`kv.get ${key}`);
    return this.store.get(key) ?? null;
  }
}

function fakeDO(events: string[]): TenantDOClient {
  return {
    async provision() {
      events.push("tenantdo.provision");
      return { ok: true as const };
    },
  };
}

describe("CloudflareProvisioner ordering (KV first → TenantDO → read-back)", () => {
  it("writes KV, provisions the DO, reads back from the same KV and returns rpc_url", async () => {
    const kv = new FakeKV();
    const p = new CloudflareProvisioner(kv, fakeDO(kv.events), "https://rpc.mnr.network");
    const out = await p.provision(INPUT);
    expect(kv.events).toEqual([
      "kv.put tok:ab12",
      "tenantdo.provision",
      "kv.get tok:ab12",
    ]);
    expect(out.validUntil).toBe(INPUT.validUntil);
    expect(out.rpcUrl).toContain("rpc.mnr.network");
    const rec = JSON.parse(kv.store.get("tok:ab12")!);
    expect(rec.token_hash).toBe("ab12");
    expect(rec.tier).toBe("pro");
  });

  it("never returns an rpc_url when the read-back misses, is corrupt or mismatches", async () => {
    // Read-back miss.
    const kv = new FakeKV();
    const p = new CloudflareProvisioner(kv, fakeDO(kv.events), "https://rpc.mnr.network");
    const originalPut = kv.put.bind(kv);
    kv.put = async (key: string, value: string) => {
      await originalPut(key, value);
      kv.store.delete(key); // the write did not stick
    };
    await expect(p.provision(INPUT)).rejects.toThrow(/read-back miss/);

    // Corrupt record.
    const kvC = new FakeKV();
    kvC.corrupt = true;
    const pC = new CloudflareProvisioner(kvC, fakeDO(kvC.events), "https://rpc.mnr.network");
    await expect(pC.provision(INPUT)).rejects.toThrow(/corrupt/);

    // Hash mismatch.
    const kvM = new FakeKV();
    const pM = new CloudflareProvisioner(kvM, fakeDO(kvM.events), "https://rpc.mnr.network");
    const realPut = kvM.put.bind(kvM);
    kvM.put = async (key: string, value: string) => {
      await realPut(key, JSON.stringify({ token_hash: "somebody-elses" }));
      void value;
    };
    await expect(pM.provision(INPUT)).rejects.toThrow(/mismatch/);
  });
});