import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import { InvoiceService } from "../src/invoices.ts";
import { FixedPriceFeed } from "../src/pricing.ts";
import { MockProvisioner } from "../src/provisioning.ts";
import { SqliteBillingStore } from "../src/store.ts";
import { MockWalletRpc } from "../src/wallet.ts";
// @ts-expect-error plain ESM .mjs CLI script tested directly
import { applyStage0Migration, planStage0Migration, seedBillingSqlite } from "../../../tools/migrate-stage0-tokens.mjs";

const NOW = 1_750_000_000;

function makeStage0Db(): { dir: string; dbPath: string } {
  const dir = mkdtempSync(join(tmpdir(), "mnr-s0-mig-"));
  const dbPath = join(dir, "relay.db");
  const db = new DatabaseSync(dbPath);
  db.exec(`
    CREATE TABLE tokens(
      id INTEGER PRIMARY KEY,
      token_hash BLOB UNIQUE NOT NULL,
      prev_token_hash BLOB,
      prev_grace_until INTEGER,
      tier TEXT NOT NULL CHECK(tier IN ('free','pro')),
      status TEXT NOT NULL CHECK(status IN ('active','suspended')),
      valid_until INTEGER,
      created_at INTEGER NOT NULL
    );
  `);
  const insert = db.prepare(
    `INSERT INTO tokens (id, token_hash, prev_token_hash, prev_grace_until, tier, status, valid_until, created_at)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
  );

  // 1. Active Pro token with finite valid_until + active 24 h rotation grace window
  insert.run(
    1,
    Buffer.alloc(32, 0x11),
    Buffer.alloc(32, 0xaa),
    NOW + 3600,
    "pro",
    "active",
    NOW + 30 * 86_400,
    NOW - 86_400,
  );
  // 2. Active Free/donated token with valid_until IS NULL (permanent in Stage 0)
  insert.run(2, Buffer.alloc(32, 0x22), null, null, "free", "active", null, NOW - 86_400);
  // 3. Expired Pro token (skipped from active KV, but included in billingTenants for renewal!)
  insert.run(3, Buffer.alloc(32, 0x33), null, null, "pro", "active", NOW - 10, NOW - 86_400);
  // 4. Suspended token (refused to prevent KV/TenantDO status desync)
  insert.run(4, Buffer.alloc(32, 0x44), null, null, "free", "suspended", null, NOW - 86_400);
  // 5. Active token with LAPSED grace window (primary migrated, old grace skipped)
  insert.run(
    5,
    Buffer.alloc(32, 0x55),
    Buffer.alloc(32, 0xbb),
    NOW - 5,
    "pro",
    "active",
    NOW + 10 * 86_400,
    NOW - 86_400,
  );

  db.close();
  return { dir, dbPath };
}

describe("Stage 0 relay.db -> Stage 1 MNR_KV + TenantDO + billing.sqlite migration tool", () => {
  it("plans primary + grace + billingTenants (including expired Pro for renewal) and drops suspended", () => {
    const { dir, dbPath } = makeStage0Db();
    try {
      const plan = planStage0Migration(dbPath, { nowSecs: NOW, nullValidDays: 3650 });
      expect(plan.totalRows).toBe(5);
      expect(plan.skipped).toEqual({ suspended: 1, expired: 1, invalid: 0 });
      expect(plan.primary).toHaveLength(3);
      expect(plan.grace).toHaveLength(1);
      // 3 active tenants + 1 expired Pro tenant eligible for renewal
      expect(plan.billingTenants).toHaveLength(4);

      const p1 = plan.primary[0];
      expect(p1.tenant_id).toBe("s0_1");
      expect(p1.tier).toBe("pro");
      expect(p1.token_hash).toBe("11".repeat(32));
      expect(p1.valid_until).toBe((NOW + 30 * 86_400) * 1000);
      expect(p1.had_null_valid_until).toBe(false);

      const p2 = plan.primary[1];
      expect(p2.tenant_id).toBe("s0_2");
      expect(p2.tier).toBe("free");
      expect(p2.token_hash).toBe("22".repeat(32));
      expect(p2.valid_until).toBe((NOW + 3650 * 86_400) * 1000);
      expect(p2.had_null_valid_until).toBe(true);

      const g1 = plan.grace[0];
      expect(g1.tenant_id).toBe("s0_1");
      expect(g1.token_hash).toBe("aa".repeat(32));
      expect(g1.grace_until).toBe((NOW + 3600) * 1000);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("H2: allows both active and expired migrated Stage 0 Pro tenants to renew via Stage 1 billing.sqlite", async () => {
    const { dir, dbPath } = makeStage0Db();
    const billingDbPath = join(dir, "billing.sqlite");
    try {
      const plan = planStage0Migration(dbPath, { nowSecs: NOW });
      const { upserted } = seedBillingSqlite(plan, billingDbPath);
      expect(upserted).toBe(4);

      let clock = NOW;
      const store = new SqliteBillingStore(billingDbPath);
      const wallet = new MockWalletRpc();
      const provisioner = new MockProvisioner();
      const service = new InvoiceService({
        store,
        wallet,
        provisioner,
        priceFeed: new FixedPriceFeed(150),
        now: () => clock,
        secret: new Uint8Array(32).fill(7),
      });

      try {
        // 1. Active migrated Pro tenant (s0_1) creates and completes a renewal
        const invActive = await service.createInvoice({ months: 1, renewTokenHash: "11".repeat(32) });
        expect(invActive.renewOf).toBe("s0_1");
        wallet.addTransfer(invActive.subaddrIndex, invActive.amountAtomic, 10, { timestamp: clock + 60 });
        clock += 60;
        await service.runWatcherPass();
        expect(service.getInvoice(invActive.id)?.status).toBe("paid");
        expect(store.getTenant("s0_1")?.validUntil).toBeGreaterThan(NOW + 50 * 86_400);

        // 2. Expired migrated Pro tenant (s0_3) can ALSO renew cleanly
        const invExpired = await service.createInvoice({ months: 1, renewTokenHash: "33".repeat(32) });
        expect(invExpired.renewOf).toBe("s0_3");
        wallet.addTransfer(invExpired.subaddrIndex, invExpired.amountAtomic, 10, { timestamp: clock + 60 });
        clock += 60;
        await service.runWatcherPass();
        expect(service.getInvoice(invExpired.id)?.status).toBe("paid");
        expect(store.getTenant("s0_3")?.validUntil).toBeGreaterThan(clock + 25 * 86_400);
      } finally {
        store.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("executes two-pass KV+DO writes then bulk read-back with backoff and billing.sqlite seed", async () => {
    const { dir, dbPath } = makeStage0Db();
    const billingDbPath = join(dir, "billing.sqlite");
    try {
      const plan = planStage0Migration(dbPath, { nowSecs: NOW });

      // Must fail fast if CF_ACCESS_* is missing for non-loopback EDGE_INTERNAL_URL
      await expect(
        applyStage0Migration(plan, {
          cfApiToken: "cf-tok",
          cfAccountId: "acct",
          cfKvNamespaceId: "ns",
          edgeInternalUrl: "https://internal.rpc.mnr.network",
          edgeServiceToken: "svc-tok",
        }),
      ).rejects.toThrow(/CF_ACCESS_CLIENT_ID/);

      const kvStore = new Map<string, string>();
      const ops: string[] = [];
      let readbackMissesLeft = 1; // Simulate transient global KV propagation lag on 1st readback
      const fakeFetch: typeof fetch = async (input, init) => {
        const url = String(input);
        const headers = new Headers(init?.headers);
        if (url.includes("/storage/kv/namespaces/")) {
          const key = decodeURIComponent(url.split("/values/")[1]!);
          kvStore.set(key, String(init?.body ?? ""));
          ops.push(`kv.put:${key.slice(0, 12)}`);
          return new Response(JSON.stringify({ success: true }), { status: 200 });
        }
        if (url.endsWith("/provision")) {
          expect(headers.get("cf-access-client-id")).toBe("acc-id");
          expect(headers.get("cf-access-client-secret")).toBe("acc-sec");
          expect(headers.get("authorization")).toBe("Bearer svc-tok");
          const body = JSON.parse(String(init?.body)) as { tenant_id: string };
          ops.push(`provision:${body.tenant_id}`);
          return new Response(JSON.stringify({ ok: true }), { status: 200 });
        }
        if (url.includes("/kv/")) {
          expect(headers.get("cf-access-client-id")).toBe("acc-id");
          expect(headers.get("cf-access-client-secret")).toBe("acc-sec");
          if (readbackMissesLeft > 0) {
            readbackMissesLeft -= 1;
            return new Response(null, { status: 404 });
          }
          const key = decodeURIComponent(url.split("/kv/")[1]!);
          const val = kvStore.get(key);
          ops.push(`readback:${key.slice(0, 12)}`);
          return val ? new Response(val, { status: 200 }) : new Response(null, { status: 404 });
        }
        return new Response("unexpected", { status: 404 });
      };

      const res = await applyStage0Migration(plan, {
        cfApiToken: "cf-tok",
        cfAccountId: "acct",
        cfKvNamespaceId: "ns",
        edgeInternalUrl: "https://internal.rpc.mnr.network",
        edgeServiceToken: "svc-tok",
        cfAccessClientId: "acc-id",
        cfAccessClientSecret: "acc-sec",
        billingDbPath,
        fetchImpl: fakeFetch,
        readbackBackoffMs: [0, 0],
      });

      expect(res.errors).toEqual([]);
      expect(res.migratedPrimary).toBe(3);
      expect(res.migratedGrace).toBe(1);
      expect(res.verifiedReadback).toBe(4);
      expect(res.billingUpserted).toBe(4);
      // Pass 1 writes KV-first then /provision before bulk read-back pass starts
      expect(ops.slice(0, 2)).toEqual(["kv.put:tok:11111111", "provision:s0_1"]);
      expect(kvStore.has(`tok:${"aa".repeat(32)}`)).toBe(true);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
