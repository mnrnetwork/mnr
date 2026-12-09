import { describe, expect, it } from "vitest";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { mkdtempSync } from "node:fs";
import { MemoryBillingStore, SqliteBillingStore, type BillingStore } from "../src/store.ts";
import type { Invoice, Tenant } from "../src/types.ts";

function mkInvoice(id: string, quoteLockedUntil: number, renewOf?: string): Invoice {
  return {
    id,
    tier: "pro",
    months: 1,
    renewOf,
    status: "pending",
    address: "8addr" + id,
    subaddrIndex: 1,
    amountAtomic: 60_000_000_000n,
    receivedAtomic: 0n,
    seenAtomic: 0n,
    confirmations: 0,
    createdAt: 1_788_600_000,
    quoteLockedUntil,
    expiresAt: quoteLockedUntil,
    rateUsdPerXmr: 150,
    priceUsd: 9,
    provisioned: false,
  };
}

function mkTenant(id: string, tokenHash: string): Tenant {
  return {
    id,
    tokenHash,
    tier: "pro",
    validUntil: 1_788_700_000,
    status: "active",
    subaddress: "8persist" + id,
    subaddrIndex: 3,
    createdAt: 1_788_600_000,
    updatedAt: 1_788_600_000,
  };
}

/** The same contract every BillingStore implementation must satisfy. */
function runStoreContract(makeStore: () => BillingStore): void {
  it("inserts, reads back and lists open invoices", () => {
    const store = makeStore();
    const inv = mkInvoice("inv_a", 1_788_686_400);
    store.insertInvoice(inv);
    const got = store.getInvoice("inv_a");
    expect(got).toBeDefined();
    expect(got!.amountAtomic).toBe(60_000_000_000n);
    expect(got!.status).toBe("pending");
    expect(store.openInvoices().map((i) => i.id)).toContain("inv_a");
  });

  it("tracks progress and paid/expired transitions without overwriting paid", () => {
    const store = makeStore();
    store.insertInvoice(mkInvoice("inv_b", 1_788_686_400));
    store.updateInvoiceProgress("inv_b", 30_000_000_000n, 45_000_000_000n, 4);
    let got = store.getInvoice("inv_b")!;
    expect(got.receivedAtomic).toBe(30_000_000_000n);
    expect(got.seenAtomic).toBe(45_000_000_000n);
    expect(got.confirmations).toBe(4);
    store.markPaid("inv_b", 1_788_600_100);
    got = store.getInvoice("inv_b")!;
    expect(got.status).toBe("paid");
    expect(got.paidAt).toBe(1_788_600_100);
    // markExpired must not resurrect or touch a paid invoice.
    store.markExpired("inv_b", 1_788_600_200, "quote_expired");
    expect(store.getInvoice("inv_b")!.status).toBe("paid");
    expect(store.openInvoices().map((i) => i.id)).not.toContain("inv_b");
  });

  it("expires quotes at the lock boundary and reports the count", () => {
    const store = makeStore();
    store.insertInvoice(mkInvoice("inv_c", 1_788_686_400));
    store.insertInvoice(mkInvoice("inv_d", 1_788_686_401));
    expect(store.expireQuotes(1_788_686_399)).toBe(0);
    expect(store.getInvoice("inv_c")!.status).toBe("pending");
    // Boundary: quote_locked_until <= now expires (inclusive).
    expect(store.expireQuotes(1_788_686_400)).toBe(1);
    expect(store.getInvoice("inv_c")!.status).toBe("expired");
    expect(store.getInvoice("inv_c")!.expireReason).toBe("quote_expired");
    expect(store.expireQuotes(1_788_686_401)).toBe(1);
    expect(store.getInvoice("inv_d")!.status).toBe("expired");
  });

  it("stores provision errors and provisioned flags", () => {
    const store = makeStore();
    store.insertInvoice(mkInvoice("inv_e", 1_788_686_400));
    store.setProvisionError("inv_e", "kv timeout");
    expect(store.getInvoice("inv_e")!.provisionError).toBe("kv timeout");
    store.setProvisioned("inv_e", "https://rpc.mnr.network/v1/x");
    const got = store.getInvoice("inv_e")!;
    expect(got.provisioned).toBe(true);
    expect(got.provisionError).toBeUndefined();
  });

  it("manages tenants, token-hash lookup and open-renewal exclusion", () => {
    const store = makeStore();
    const t = mkTenant("t_1", "deadbeef");
    store.insertTenant(t);
    expect(store.getTenant("t_1")!.tier).toBe("pro");
    expect(store.getTenantByTokenHash("deadbeef")!.id).toBe("t_1");
    expect(store.getTenantByTokenHash("nobody")?.id).toBeUndefined();
    expect(store.hasOpenInvoiceForTenant("t_1")).toBe(false);
    store.insertInvoice(mkInvoice("inv_f", 1_788_686_400, "t_1"));
    expect(store.hasOpenInvoiceForTenant("t_1")).toBe(true);
    store.markPaid("inv_f", 1_788_600_000);
    expect(store.hasOpenInvoiceForTenant("t_1")).toBe(false);
    store.setTenantValidUntil("t_1", 1_789_000_000, 1_788_600_000);
    expect(store.getTenant("t_1")!.validUntil).toBe(1_789_000_000);
    store.setTenantStatus("t_1", "suspended");
    expect(store.getTenant("t_1")!.status).toBe("suspended");
  });
}

describe("MemoryBillingStore contract", () => {
  runStoreContract(() => new MemoryBillingStore());
});

describe("SqliteBillingStore contract (node:sqlite)", () => {
  runStoreContract(() => {
    const dir = mkdtempSync(join(tmpdir(), "mnr-billing-test-"));
    return new SqliteBillingStore(join(dir, "billing.sqlite"));
  });

  it("persists across re-open (durable on the billing box)", () => {
    const dir = mkdtempSync(join(tmpdir(), "mnr-billing-test-"));
    const path = join(dir, "billing.sqlite");
    const a = new SqliteBillingStore(path);
    a.insertInvoice(mkInvoice("inv_p", 1_788_686_400));
    a.insertTenant(mkTenant("t_p", "cafe"));
    a.close();
    const b = new SqliteBillingStore(path);
    expect(b.getInvoice("inv_p")!.amountAtomic).toBe(60_000_000_000n);
    expect(b.getTenantByTokenHash("cafe")!.id).toBe("t_p");
    b.close();
  });
});