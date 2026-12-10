import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { FreeTierThrottle, serve } from "../src/api.ts";
import { localFixtureService } from "../src/invoices.ts";
import { DEFAULT_PRICE_SOURCES, MultiSourcePriceFeed } from "../src/pricing.ts";
import { startBillingServer } from "../src/server.ts";

describe("MultiSourcePriceFeed (plan §5 / storefront median + outlier + staleness)", () => {
  it("computes median across 3 default sources (Kraken, CoinGecko, Bitfinex)", async () => {
    let clock = 1_700_000_000;
    const fakeFetch: typeof fetch = async (input) => {
      const url = String(input);
      if (url.includes("kraken")) {
        return new Response(JSON.stringify({ result: { XXMRZUSD: { c: ["150.00"] } } }), { status: 200 });
      }
      if (url.includes("coingecko")) {
        return new Response(JSON.stringify({ monero: { usd: 152.0 } }), { status: 200 });
      }
      if (url.includes("bitfinex")) {
        return new Response(JSON.stringify([0, 0, 0, 0, 0, 0, 154.0]), { status: 200 });
      }
      return new Response("not found", { status: 404 });
    };

    const feed = new MultiSourcePriceFeed({
      sources: DEFAULT_PRICE_SOURCES,
      fetchImpl: fakeFetch,
      now: () => clock,
    });
    expect(feed.currentRateUsdPerXmr()).toBeNull();
    const rate = await feed.refresh();
    expect(rate).toBe(152);
    expect(feed.currentRateUsdPerXmr()).toBe(152);

    // Staleness guard: fails closed after maxStaleSecs (default 600s)
    clock += 601;
    expect(feed.currentRateUsdPerXmr()).toBeNull();
  });

  it("drops >5% outlier and fails closed when fewer than 2 sources agree", async () => {
    const clock = 1_700_000_000;
    // 2 sources agree around 200, 1 is a 2x outlier (400) → outlier dropped, median of inliers = 201
    const feedWithOutlier = new MultiSourcePriceFeed({
      now: () => clock,
      fetchImpl: async (input) => {
        const url = String(input);
        if (url.includes("kraken")) return new Response(JSON.stringify({ result: { XXMRZUSD: { c: ["200"] } } }));
        if (url.includes("coingecko")) return new Response(JSON.stringify({ monero: { usd: 202 } }));
        return new Response(JSON.stringify([0, 0, 0, 0, 0, 0, 400]));
      },
    });
    expect(await feedWithOutlier.refresh()).toBe(201);

    // Only 1 source succeeds → fewer than minAgreeing (2) → fails closed (null)
    const feedOneSource = new MultiSourcePriceFeed({
      now: () => clock,
      fetchImpl: async (input) => {
        const url = String(input);
        if (url.includes("kraken")) return new Response(JSON.stringify({ result: { XXMRZUSD: { c: ["200"] } } }));
        return new Response("down", { status: 503 });
      },
    });
    expect(await feedOneSource.refresh()).toBeNull();
    expect(feedOneSource.currentRateUsdPerXmr()).toBeNull();
  });
});

describe("Billing API: Free-tier throttle, minimal CSP UI, /healthz, and daemon", () => {
  it("enforces per-client hourly cap and global daily ceiling on POST /v1/tokens/free", async () => {
    let clock = 1_700_000_000;
    const { service } = localFixtureService({ now: () => clock });
    const throttle = new FreeTierThrottle({ maxPerClientPerHour: 2, maxGlobalPerDay: 3 });
    const { server, port } = await serve({ service, now: () => clock, freeThrottle: throttle });
    try {
      const url = `http://127.0.0.1:${port}/v1/tokens/free`;
      const r1 = await fetch(url, { method: "POST" });
      const r2 = await fetch(url, { method: "POST" });
      const r3 = await fetch(url, { method: "POST" });
      expect(r1.status).toBe(200);
      expect(r2.status).toBe(200);
      expect(r3.status).toBe(429);
      expect(Number(r3.headers.get("retry-after"))).toBeGreaterThanOrEqual(60);

      // Advance >1 h: per-client hourly bucket recovers, 3rd mint succeeds, 4th hits global daily cap (3)
      clock += 3601;
      const r4 = await fetch(url, { method: "POST" });
      const r5 = await fetch(url, { method: "POST" });
      expect(r4.status).toBe(200);
      expect(r5.status).toBe(429);
    } finally {
      server.close();
    }
  });

  it("serves self-contained CSP-hardened HTML at GET / and telemetry at GET /healthz", async () => {
    const clock = 1_700_000_000;
    const { service, feed } = localFixtureService({ now: () => clock, rate: 150 });
    const { server, port } = await serve({ service, now: () => clock, rpcBaseUrl: "https://rpc.mnr.network" });
    try {
      const ui = await fetch(`http://127.0.0.1:${port}/`);
      expect(ui.status).toBe(200);
      expect(ui.headers.get("content-type")).toContain("text/html");
      expect(ui.headers.get("content-security-policy")).toContain("default-src 'none'");
      expect(ui.headers.get("referrer-policy")).toBe("no-referrer");
      const html = await ui.text();
      expect(html).toContain("Mint Free Token");
      expect(html).toContain("Create XMR Invoice");
      expect(html).toContain("/v1/tokens/free");
      expect(html).toContain("/v1/invoices");

      const hz1 = await (await fetch(`http://127.0.0.1:${port}/healthz`)).json();
      expect(hz1).toEqual({ ok: true, price_available: true, open_invoices: 0 });

      await service.createInvoice({ months: 1 });
      feed.set(null);
      const hz2 = await (await fetch(`http://127.0.0.1:${port}/healthz`)).json();
      expect(hz2).toEqual({ ok: true, price_available: false, open_invoices: 1 });
    } finally {
      server.close();
    }
  });

  it("boots the runnable billing server daemon cleanly on an ephemeral port", async () => {
    const dir = mkdtempSync(join(tmpdir(), "mnr-billing-srv-"));
    const handle = await startBillingServer({
      BILLING_BIND: "127.0.0.1",
      BILLING_PORT: "0",
      BILLING_DB_PATH: join(dir, "billing.sqlite"),
      BILLING_SECRET_PATH: join(dir, "token.secret"),
      CF_API_TOKEN: "test-cf-token",
      CF_ACCOUNT_ID: "test-acct",
      CF_KV_NAMESPACE_ID: "test-kv",
      EDGE_INTERNAL_URL: "https://internal.rpc.test",
      EDGE_SERVICE_TOKEN: "test-svc-token",
      FIXED_XMR_USD: "150",
      WATCHER_INTERVAL_MS: "60000",
    });
    try {
      const res = await fetch(`http://127.0.0.1:${handle.port}/healthz`);
      expect(res.status).toBe(200);
      expect(await res.json()).toEqual({ ok: true, price_available: true, open_invoices: 0 });
    } finally {
      await handle.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
