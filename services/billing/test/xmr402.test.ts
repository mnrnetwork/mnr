import { describe, expect, it } from "vitest";
import { localFixtureService } from "../src/invoices.ts";
import { atomicToXmr, verifyReceipt, xmr402Challenge } from "../src/xmr402.ts";
import { CONFIRMATIONS_REQUIRED } from "../src/config.ts";
import type { Invoice } from "../src/types.ts";

const BASE = 1_788_600_000;
const AMOUNT = 60_000_000_000n; // $9 at 150 USD/XMR

function pendingInvoice(): Invoice {
  return {
    id: "inv_x",
    tier: "pro",
    months: 1,
    status: "pending",
    address: "8Haddr",
    subaddrIndex: 0,
    amountAtomic: AMOUNT,
    receivedAtomic: 0n,
    seenAtomic: 0n,
    confirmations: 0,
    createdAt: BASE,
    quoteLockedUntil: BASE + 1800,
    expiresAt: BASE + 1800,
    rateUsdPerXmr: 150,
    priceUsd: 9,
    provisioned: false,
  };
}

describe("XMR402 challenge", () => {
  it("formats the atomic amount as XMR and builds the 402 challenge", () => {
    expect(atomicToXmr(AMOUNT)).toBe("0.06");
    expect(atomicToXmr(1_500_000_000_000n)).toBe("1.5");
    expect(atomicToXmr(1n)).toBe("0.000000000001");
    const inv = pendingInvoice();
    const ch = xmr402Challenge(inv);
    expect(ch.status).toBe(402);
    expect(ch.headers["WWW-Authenticate"]).toContain(`invoice_id="${inv.id}"`);
    expect(ch.headers["WWW-Authenticate"]).toContain("amount_xmr=0.06");
    expect(ch.body.xmr402.scheme).toBe("xmr");
    expect(ch.body.xmr402.address).toBe(inv.address);
    expect(ch.body.xmr402.amount_atomic).toBe(AMOUNT.toString());
    expect(ch.body.xmr402.required_confirmations).toBe(CONFIRMATIONS_REQUIRED);
    expect(ch.body.xmr402.payment_uri).toBe(`monero:${inv.address}?tx_amount=0.06`);
  });
});

describe("XMR402 receipt verification (backed by the same invoice table)", () => {
  it("accepts a txid seen in the wallet at the required depth", async () => {
    const fx = localFixtureService({ now: () => BASE });
    const inv = await fx.service.createInvoice({ months: 1 });
    fx.wallet.addTransfer(inv.subaddrIndex, AMOUNT, CONFIRMATIONS_REQUIRED, {
      timestamp: BASE,
      txid: "deadbeef",
    });
    const result = await verifyReceipt(fx.service.receiptDeps(), {
      invoiceId: inv.id,
      txid: "deadbeef",
    });
    expect(result.ok).toBe(true);
    expect(result.status).toBe("pending"); // activation still gated by the watcher
  });

  it("reports unknown invoice, missing transfer and short amounts distinctly", async () => {
    const fx = localFixtureService({ now: () => BASE });
    const inv = await fx.service.createInvoice({ months: 1 });
    const unknown = await verifyReceipt(fx.service.receiptDeps(), { invoiceId: "nope" });
    expect(unknown.ok).toBe(false);
    if (unknown.ok) throw new Error("expected unknown invoice");
    expect(unknown.reason).toBe("unknown invoice");

    const missing = await verifyReceipt(fx.service.receiptDeps(), {
      invoiceId: inv.id,
      txid: "aaaa",
    });
    expect(missing.ok).toBe(false);

    fx.wallet.addTransfer(inv.subaddrIndex, AMOUNT / 2n, CONFIRMATIONS_REQUIRED, {
      timestamp: BASE,
      txid: "short",
    });
    const short = await verifyReceipt(fx.service.receiptDeps(), {
      invoiceId: inv.id,
      txid: "short",
    });
    if (short.ok) throw new Error("expected a failed receipt");
    expect(short.reason).toContain("below invoice");
  });

  it("fails closed when the wallet errors: no receipt is ever accepted on an error", async () => {
    const fx = localFixtureService({ now: () => BASE });
    const inv = await fx.service.createInvoice({ months: 1 });
    fx.wallet.failWith = new Error("wallet down");
    await expect(
      verifyReceipt(fx.service.receiptDeps(), { invoiceId: inv.id }),
    ).rejects.toThrow("wallet down");
  });
});