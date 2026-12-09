import { describe, expect, it } from "vitest";
import { localFixtureService, PriceUnavailableError, InvoiceRequestError } from "../src/invoices.ts";
import { MONTH_SECS, QUOTE_LOCK_SECS } from "../src/config.ts";
import { sha256Hex } from "../src/util.ts";

const BASE = 1_788_600_000;
/** $9 at 150 USD/XMR → 0.06 XMR = 60 000 000 000 atomic. */
const AMOUNT = 60_000_000_000n;

function fixture(rate: number | null = 150) {
  let now = BASE;
  const fx = localFixtureService({ now: () => now, rate });
  return { ...fx, advance: (s: number) => (now += s), at: () => now };
}

/** Pay `inv` in the mock wallet: confirmed transfer at depth 10. */
function pay(
  f: ReturnType<typeof fixture>,
  inv: { subaddrIndex: number },
  amount: bigint,
  confirmations = 10,
  opts: { timestamp?: number } = {},
) {
  f.wallet.addTransfer(inv.subaddrIndex, amount, confirmations, {
    timestamp: opts.timestamp ?? f.at(),
    txid: "tx_" + Math.random().toString(36).slice(2),
  });
}

describe("quote lock (30 minutes, plan §5)", () => {
  it("locks the XMR amount at invoice creation even when the rate moves", async () => {
    const fx = fixture();
    const inv = await fx.service.createInvoice({ months: 1 });
    expect(inv.amountAtomic).toBe(AMOUNT);
    expect(inv.quoteLockedUntil).toBe(BASE + QUOTE_LOCK_SECS);
    expect(inv.quoteLockedUntil - inv.createdAt).toBe(1800);
    // Rate doubles: the open invoice must NOT be re-priced.
    fx.feed.set(300);
    fx.advance(60);
    const again = fx.service.getInvoice(inv.id)!;
    expect(again.amountAtomic).toBe(AMOUNT);
    expect(again.rateUsdPerXmr).toBe(150);
    // A NEW invoice quotes the new rate.
    const inv2 = await fx.service.createInvoice({ months: 1 });
    expect(inv2.amountAtomic).toBe(AMOUNT / 2n);
  });

  it("expires the invoice unpaid exactly at the 30-minute boundary, not before", async () => {
    const fx = fixture();
    await fx.service.createInvoice({ months: 1 });
    fx.advance(QUOTE_LOCK_SECS - 1);
    let pass = await fx.service.runWatcherPass();
    expect(pass.expired).toBe(0);
    fx.advance(1);
    pass = await fx.service.runWatcherPass();
    expect(pass.expired).toBe(1);
    const inv = fx.store.invoices.values().next().value!;
    expect(inv.status).toBe("expired");
    expect(inv.expireReason).toBe("quote_expired");
  });

  it("answers 503-style price-unavailable instead of mispricing when the feed has no rate", async () => {
    const fx = fixture(null);
    await expect(fx.service.createInvoice({ months: 1 })).rejects.toBeInstanceOf(PriceUnavailableError);
    expect(fx.store.invoices.size).toBe(0);
  });

  it("rejects nonsense months", async () => {
    const fx = fixture();
    await expect(fx.service.createInvoice({ months: 0 })).rejects.toBeInstanceOf(InvoiceRequestError);
    await expect(fx.service.createInvoice({ months: 1.5 })).rejects.toBeInstanceOf(InvoiceRequestError);
  });
});

describe("underpayment threshold (<2% accepted, plan §5)", () => {
  it("accepts a 1.9% underpayment at 10 confirmations", async () => {
    const fx = fixture();
    const inv = await fx.service.createInvoice({ months: 1 });
    const short = AMOUNT - (AMOUNT * 19n) / 1000n; // 1.9% short
    pay(fx, inv, short);
    const pass = await fx.service.runWatcherPass();
    expect(pass.activated).toEqual([inv.id]);
    const got = fx.service.getInvoice(inv.id)!;
    expect(got.status).toBe("paid");
    expect(got.receivedAtomic).toBe(short);
    expect(got.provisioned).toBe(true);
  });

  it("keeps a 3% underpayment open and shows the remaining amount", async () => {
    const fx = fixture();
    const inv = await fx.service.createInvoice({ months: 1 });
    const short = AMOUNT - (AMOUNT * 3n) / 100n; // 3% short
    pay(fx, inv, short);
    const pass = await fx.service.runWatcherPass();
    expect(pass.activated).toEqual([]);
    const got = fx.service.getInvoice(inv.id)!;
    expect(got.status).toBe("pending");
    expect(got.receivedAtomic).toBe(short);
    expect(AMOUNT - got.receivedAtomic).toBe((AMOUNT * 3n) / 100n);
  });

  it("draws the line strictly below 2%: exactly 2% short is NOT accepted", async () => {
    const fx = fixture();
    const inv = await fx.service.createInvoice({ months: 1 });
    pay(fx, inv, AMOUNT - (AMOUNT * 2n) / 100n); // exactly 2% short
    await fx.service.runWatcherPass();
    expect(fx.service.getInvoice(inv.id)!.status).toBe("pending");
    // 1 atomic unit less short → accepted.
    pay(fx, inv, AMOUNT - (AMOUNT * 2n) / 100n + 1n);
    await fx.service.runWatcherPass();
    expect(fx.service.getInvoice(inv.id)!.status).toBe("paid");
  });

  it("exact and over payments activate (overpayment is a tip)", async () => {
    const fx = fixture();
    const inv = await fx.service.createInvoice({ months: 1 });
    pay(fx, inv, AMOUNT + 1_000_000n);
    await fx.service.runWatcherPass();
    expect(fx.service.getInvoice(inv.id)!.status).toBe("paid");
  });
});

describe("10-confirmation activation gate (plan §5)", () => {
  it("does not activate at 9 confirmations, activates at 10", async () => {
    const fx = fixture();
    const inv = await fx.service.createInvoice({ months: 1 });
    pay(fx, inv, AMOUNT, 9);
    await fx.service.runWatcherPass();
    let got = fx.service.getInvoice(inv.id)!;
    expect(got.status).toBe("pending");
    expect(got.receivedAtomic).toBe(0n); // pool-level money does not count
    expect(got.seenAtomic).toBe(AMOUNT); // ...but it is seen
    expect(fx.provisioner.calls).toHaveLength(0);
    // Depth reaches 10 on the next pass.
    fx.wallet.transfers.get(inv.subaddrIndex)![0]!.confirmations = 10;
    await fx.service.runWatcherPass();
    got = fx.service.getInvoice(inv.id)!;
    expect(got.status).toBe("paid");
    expect(got.confirmations).toBe(10);
    expect(fx.provisioner.calls).toHaveLength(1);
  });

  it("ignores transfers older than the invoice (created-after rule)", async () => {
    const fx = fixture();
    const inv = await fx.service.createInvoice({ months: 1 });
    fx.wallet.addTransfer(inv.subaddrIndex, AMOUNT, 10, {
      timestamp: BASE - 3600, // an hour before creation
    });
    await fx.service.runWatcherPass();
    expect(fx.service.getInvoice(inv.id)!.status).toBe("pending");
  });

  it("fails closed when the wallet is unreachable: never paid on an error", async () => {
    const fx = fixture();
    const inv = await fx.service.createInvoice({ months: 1 });
    pay(fx, inv, AMOUNT, 10);
    fx.wallet.failWith = new Error("wallet-rpc down");
    await fx.service.runWatcherPass();
    expect(fx.service.getInvoice(inv.id)!.status).toBe("pending");
    expect(fx.provisioner.calls).toHaveLength(0);
    fx.wallet.failWith = null;
    await fx.service.runWatcherPass();
    expect(fx.service.getInvoice(inv.id)!.status).toBe("paid");
  });

  it("splits a payment: activation waits for the youngest covering part", async () => {
    const fx = fixture();
    const inv = await fx.service.createInvoice({ months: 1 });
    fx.wallet.addTransfer(inv.subaddrIndex, AMOUNT / 2n, 10, { timestamp: BASE + 1, txid: "t1" });
    fx.wallet.addTransfer(inv.subaddrIndex, AMOUNT / 2n, 10, { timestamp: BASE + 2, txid: "t2" });
    await fx.service.runWatcherPass();
    const got = fx.service.getInvoice(inv.id)!;
    expect(got.status).toBe("paid");
    expect(got.confirmations).toBe(10);
  });
});

describe("activation and tenant provisioning", () => {
  it("provisions the tenant at activation with valid_until = now + 30d × months", async () => {
    const fx = fixture();
    const inv = await fx.service.createInvoice({ months: 2 });
    pay(fx, inv, AMOUNT * 2n, 10);
    fx.advance(120); // paid two minutes after creation
    await fx.service.runWatcherPass();
    const call = fx.provisioner.calls[0]!;
    expect(call.tier).toBe("pro");
    expect(call.renew).toBe(false);
    expect(call.validUntil).toBe(BASE + 120 + MONTH_SECS * 2);
    // KV first, then TenantDO, then read-back (MockProvisioner ordering).
    expect(call.steps).toEqual(["kv.put", "tenantdo.provision", "kv.readback"]);
    const tenant = [...fx.store.tenants.values()][0]!;
    expect(tenant.tier).toBe("pro");
    expect(tenant.status).toBe("active");
    // The invoice's subaddress becomes the tenant's persistent one.
    expect(tenant.subaddress).toBe(inv.address);
    expect(tenant.subaddrIndex).toBe(inv.subaddrIndex);
  });

  it("stays pending and retries when provisioning fails", async () => {
    const fx = fixture();
    const inv = await fx.service.createInvoice({ months: 1 });
    pay(fx, inv, AMOUNT, 10);
    fx.provisioner.failWith = new Error("kv write timeout");
    await fx.service.runWatcherPass();
    expect(fx.service.getInvoice(inv.id)!.status).toBe("pending");
    expect(fx.service.getInvoice(inv.id)!.provisionError).toContain("kv write timeout");
    fx.provisioner.failWith = null;
    await fx.service.runWatcherPass();
    expect(fx.service.getInvoice(inv.id)!.status).toBe("paid");
    expect(fx.provisioner.calls).toHaveLength(2);
  });

  it("shows the derived token only within the 7-day window after payment", async () => {
    const fx = fixture();
    const inv = await fx.service.createInvoice({ months: 1 });
    pay(fx, inv, AMOUNT, 10);
    await fx.service.runWatcherPass();
    const token = fx.service.tokenForInvoice(fx.service.getInvoice(inv.id)!, BASE + 200);
    expect(token).toMatch(/^sub_/);
    expect(fx.service.tokenForInvoice(fx.service.getInvoice(inv.id)!, BASE + 7 * 24 * 3600 + 1)).toBeUndefined();
    // The stored tenant keeps only the hash.
    const tenant = [...fx.store.tenants.values()][0]!;
    expect(tenant.tokenHash).toBe(sha256Hex(token!));
    expect(JSON.stringify(tenant)).not.toContain(token!);
  });
});

describe("free tier (instant, no invoice, plan §5)", () => {
  it("provisions a free tenant instantly and without any invoice", async () => {
    const fx = fixture();
    const before = fx.at();
    const out = await fx.service.provisionFree();
    expect(fx.store.invoices.size).toBe(0); // no invoice at all
    expect(out.token).toMatch(/^sub_/);
    expect(out.tenant.tier).toBe("free");
    expect(out.validUntil).toBe(before + MONTH_SECS);
    expect(fx.provisioner.calls).toHaveLength(1);
    const call = fx.provisioner.calls[0]!;
    expect(call.tier).toBe("free");
    expect(call.steps).toEqual(["kv.put", "tenantdo.provision", "kv.readback"]);
    // The gateway gets its rpc_url straight from provisioning.
    expect(out.rpcUrl).toContain("rpc.mnr.network");
  });
});

describe("renewals (persistent subaddress + max(valid_until, now) + months, plan §5)", () => {
  /** Buy and activate a Pro token; returns its raw token hash. */
  async function buyToken(fx: ReturnType<typeof fixture>): Promise<{ tokenHash: string; address: string; index: number }> {
    const inv = await fx.service.createInvoice({ months: 1 });
    pay(fx, inv, AMOUNT, 10);
    await fx.service.runWatcherPass();
    const token = fx.service.tokenForInvoice(fx.service.getInvoice(inv.id)!, fx.at())!;
    const tenant = [...fx.store.tenants.values()][0]!;
    return { tokenHash: tenant.tokenHash, address: tenant.subaddress!, index: tenant.subaddrIndex! };
  }

  it("reuses the tenant's persistent subaddress and extends validity from the current one", async () => {
    const fx = fixture();
    const bought = await buyToken(fx);
    const createCallsAfterPurchase = fx.wallet.createCalls;

    fx.advance(MONTH_SECS - 10 * 24 * 3600); // 10 days later, token still valid
    const renew = await fx.service.createInvoice({ months: 1, renewTokenHash: bought.tokenHash });
    // Same subaddress: no new create_address call.
    expect(renew.address).toBe(bought.address);
    expect(renew.subaddrIndex).toBe(bought.index);
    expect(fx.wallet.createCalls).toBe(createCallsAfterPurchase);
    expect(renew.renewOf).toBeDefined();

    pay(fx, renew, AMOUNT, 10);
    await fx.service.runWatcherPass();
    const tenant = fx.store.getTenantByTokenHash(bought.tokenHash)!;
    // valid_until = max(valid_until, now) + months: the token was bought
    // at BASE for one month (BASE + MONTH_SECS) and is still valid, so the
    // renewal stacks on the OLD expiry, not on the payment moment.
    expect(tenant.validUntil).toBe(BASE + 2 * MONTH_SECS);
    expect(tenant.validUntil).toBeGreaterThan(fx.at());
    const call = fx.provisioner.calls.at(-1)!;
    expect(call.renew).toBe(true);
  });

  it("renewal of an expired token starts from the payment moment", async () => {
    const fx = fixture();
    const bought = await buyToken(fx);
    fx.advance(MONTH_SECS + 100); // token expired
    const renew = await fx.service.createInvoice({ months: 1, renewTokenHash: bought.tokenHash });
    pay(fx, renew, AMOUNT, 10);
    await fx.service.runWatcherPass();
    const tenant = fx.store.getTenantByTokenHash(bought.tokenHash)!;
    expect(tenant.validUntil).toBe(fx.at() + MONTH_SECS);
    expect(tenant.status).toBe("active");
  });

  it("refuses a second open renewal and renewal of a free token", async () => {
    const fx = fixture();
    const bought = await buyToken(fx);
    await fx.service.createInvoice({ months: 1, renewTokenHash: bought.tokenHash });
    await expect(
      fx.service.createInvoice({ months: 1, renewTokenHash: bought.tokenHash }),
    ).rejects.toBeInstanceOf(InvoiceRequestError);

    const free = await fx.service.provisionFree();
    await expect(
      fx.service.createInvoice({ months: 1, renewTokenHash: sha256Hex(free.token) }),
    ).rejects.toBeInstanceOf(InvoiceRequestError);

    await expect(
      fx.service.createInvoice({ months: 1, renewTokenHash: "nope" }),
    ).rejects.toBeInstanceOf(InvoiceRequestError);
  });
});