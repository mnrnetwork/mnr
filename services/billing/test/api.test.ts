import { afterAll, describe, expect, it } from "vitest";
import { localFixtureService } from "../src/invoices.ts";
import { serve } from "../src/api.ts";

const BASE = 1_788_600_000;
const AMOUNT = 60_000_000_000n; // $9 at 150 USD/XMR

let now = BASE;
const fx = localFixtureService({ now: () => now });
const { server, port } = await serve({ service: fx.service, now: () => now });
afterAll(() => server.close());
const base = `http://127.0.0.1:${port}`;

describe("billing-api HTTP surface", () => {
  it("issues a free token instantly", async () => {
    const res = await fetch(`${base}/v1/tokens/free`, { method: "POST" });
    expect(res.status).toBe(200);
    const body = (await res.json()) as Record<string, unknown>;
    expect(body.tier).toBe("free");
    expect(body.token).toMatch(/^sub_/);
    expect(body.daemon_address).toContain("rpc.mnr.network");
  });

  it("creates an invoice, serves its status, and answers 404 for unknown ids", async () => {
    const res = await fetch(`${base}/v1/invoices`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ months: 1 }),
    });
    expect(res.status).toBe(200);
    const inv = (await res.json()) as Record<string, unknown>;
    expect(inv.amount_atomic).toBe("60000000000");
    expect(inv.amount_xmr).toBe("0.06");
    expect(Number(inv.expires_at) - Number(inv.created_at)).toBe(1800);
    expect(res.headers.get("cache-control")).toBe("no-store");

    const status = await fetch(`${base}/v1/invoices/${inv.invoice_id}`);
    expect(status.status).toBe(200);
    const missing = await fetch(`${base}/v1/invoices/nope`);
    expect(missing.status).toBe(404);
  });

  it("runs the XMR402 challenge → pay → receipt flow, then activates via the watcher", async () => {
    const challenge = await fetch(`${base}/v1/xmr402/challenge`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ months: 1 }),
    });
    expect(challenge.status).toBe(402);
    expect(challenge.headers.get("www-authenticate")).toContain("XMR402");
    const ch = (await challenge.json()) as { xmr402: Record<string, unknown> };
    expect(ch.xmr402.amount_xmr).toBe("0.06");

    // The agent pays on chain: a 10-confirmation transfer to the newest
    // invoice's subaddress.
    now += 60;
    const all = [...fx.store.invoices.values()];
    const inv = all[all.length - 1]!;
    fx.wallet.addTransfer(inv.subaddrIndex, AMOUNT, 10, {
      timestamp: now,
      txid: "receipt_tx",
    });
    const receipt = await fetch(`${base}/v1/xmr402/receipt`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ invoice_id: inv.id, txid: "receipt_tx" }),
    });
    expect(receipt.status).toBe(200);
    const body = (await receipt.json()) as Record<string, unknown>;
    expect(body.ok).toBe(true);
    expect(body.confirmations).toBe(10);

    // The watcher then activates it and the status shows the token.
    await fx.service.runWatcherPass();
    const after = await fetch(`${base}/v1/invoices/${inv.id}`);
    const afterBody = (await after.json()) as Record<string, unknown>;
    expect(afterBody.status).toBe("paid");
    expect(afterBody.token).toMatch(/^sub_/);
  });

  it("refuses a renewal against an unknown token with 400", async () => {
    const res = await fetch(`${base}/v1/invoices`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ months: 1, renew: "not-a-known-hash" }),
    });
    expect(res.status).toBe(400);
    const err = (await res.json()) as Record<string, unknown>;
    expect(err.error).toContain("token");
  });
});