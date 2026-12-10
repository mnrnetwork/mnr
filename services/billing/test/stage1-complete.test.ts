import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { describe, expect, it, vi } from "vitest";
import { FreeTierThrottle, serve } from "../src/api.ts";
import { createEdgeProvisioner } from "../src/edge-client.ts";
import { InvoiceService, localFixtureService } from "../src/invoices.ts";
import { DEFAULT_PRICE_SOURCES, FixedPriceFeed, MultiSourcePriceFeed } from "../src/pricing.ts";
import { MockProvisioner } from "../src/provisioning.ts";
import { startBillingServer } from "../src/server.ts";
import { SqliteBillingStore } from "../src/store.ts";
import { sha256Hex } from "../src/util.ts";
import { MockWalletRpc } from "../src/wallet.ts";

describe("MultiSourcePriceFeed (median + outlier + volatility circuit breaker + staleness)", () => {
  it("computes median across 3 default sources and enforces staleness + volatility circuit breaker", async () => {
    let clock = 1_700_000_000;
    let prices = { kraken: "150.00", cg: 152.0, bfx: 154.0 };
    const fakeFetch: typeof fetch = async (input) => {
      const url = String(input);
      if (url.includes("kraken")) {
        return new Response(JSON.stringify({ result: { XXMRZUSD: { c: [prices.kraken] } } }), { status: 200 });
      }
      if (url.includes("coingecko")) {
        return new Response(JSON.stringify({ monero: { usd: prices.cg } }), { status: 200 });
      }
      if (url.includes("bitfinex")) {
        return new Response(JSON.stringify([0, 0, 0, 0, 0, 0, prices.bfx]), { status: 200 });
      }
      return new Response("not found", { status: 404 });
    };

    const feed = new MultiSourcePriceFeed({
      sources: DEFAULT_PRICE_SOURCES,
      fetchImpl: fakeFetch,
      now: () => clock,
    });
    expect(feed.currentRateUsdPerXmr()).toBeNull();
    expect(await feed.refresh()).toBe(152);
    expect(feed.currentRateUsdPerXmr()).toBe(152);

    // Volatility circuit breaker: 1st tick >25% jump is rejected; 2nd confirming tick accepts real move
    clock += 60;
    prices = { kraken: "152.00", cg: 400.0, bfx: 405.0 };
    expect(await feed.refresh()).toBe(152);
    clock += 60;
    expect(await feed.refresh()).toBe(402.5);

    // Staleness guard: fails closed past maxStaleSecs (600s)
    clock += 601;
    expect(feed.currentRateUsdPerXmr()).toBeNull();
  });

  it("drops >5% outlier and fails closed when fewer than 2 sources agree", async () => {
    const clock = 1_700_000_000;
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

describe("Billing SQLite renewal, Access headers, per-client proxy throttling, UI & daemon", () => {
  it("H5: completes a Pro renewal end-to-end on SqliteBillingStore without UNIQUE constraint failure", async () => {
    let clock = 1_700_000_000;
    const store = new SqliteBillingStore(":memory:");
    const wallet = new MockWalletRpc();
    const provisioner = new MockProvisioner();
    const service = new InvoiceService({
      store,
      wallet,
      provisioner,
      priceFeed: new FixedPriceFeed(150),
      now: () => clock,
      secret: new Uint8Array(32).fill(9),
    });
    try {
      // 1. Initial Pro purchase
      const inv1 = await service.createInvoice({ months: 1 });
      wallet.addTransfer(inv1.subaddrIndex, inv1.amountAtomic, 10, { timestamp: clock + 60 });
      clock += 60;
      await service.runWatcherPass();
      const paid1 = service.getInvoice(inv1.id)!;
      expect(paid1.status).toBe("paid");
      const rawTok = service.tokenForInvoice(paid1, clock)!;
      expect(rawTok).toMatch(/^sub_/);

      // 2. Renewal on the SAME tenant in SQLite (previously threw UNIQUE constraint failed)
      const tokHash = sha256Hex(rawTok);
      const inv2 = await service.createInvoice({ months: 2, renewTokenHash: tokHash });
      expect(inv2.renewOf).toBeTruthy();
      wallet.addTransfer(inv2.subaddrIndex, inv2.amountAtomic, 10, { timestamp: clock + 120 });
      clock += 120;
      await service.runWatcherPass();
      const paid2 = service.getInvoice(inv2.id)!;
      expect(paid2.status).toBe("paid");
      expect(paid2.provisionError).toBeUndefined();
      const tenant = store.getTenantByTokenHash(tokHash)!;
      expect(tenant.validUntil).toBeGreaterThan(clock + 60 * 86_400);
    } finally {
      store.close();
    }
  });

  it("H3: sends CF-Access-Client-Id and CF-Access-Client-Secret on internal /provision and /kv/:key", async () => {
    const seen: Array<{ url: string; headers: Record<string, string> }> = [];
    const kvRecord = JSON.stringify({
      tenant_id: "t_access",
      tier: "pro",
      status: "active",
      valid_until: 1_800_000_000_000,
      token_hash: "a".repeat(64),
    });
    const origFetch = globalThis.fetch;
    vi.stubGlobal("fetch", async (input: string | URL | Request, init?: RequestInit) => {
      const url = String(input);
      const h: Record<string, string> = {};
      new Headers(init?.headers).forEach((v, k) => {
        h[k.toLowerCase()] = v;
      });
      seen.push({ url, headers: h });
      if (url.includes("/kv/")) return new Response(kvRecord, { status: 200 });
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    });
    try {
      const prov = createEdgeProvisioner({
        cfApiToken: "cf-tok",
        cfAccountId: "acct",
        cfKvNamespaceId: "ns",
        edgeInternalUrl: "https://internal.rpc.mnr.network",
        edgeServiceToken: "svc-tok",
        cfAccessClientId: "access-id-123",
        cfAccessClientSecret: "access-sec-456",
        rpcBaseUrl: "https://rpc.mnr.network",
      });
      await prov.provision({
        tenantId: "t_access",
        tokenHash: "a".repeat(64),
        tier: "pro",
        months: 1,
        validUntil: 1_800_000_000,
        renew: false,
        rawToken: "sub_dummy",
      });
      const internalCalls = seen.filter((c) => c.url.startsWith("https://internal.rpc.mnr.network"));
      expect(internalCalls).toHaveLength(2);
      for (const call of internalCalls) {
        expect(call.headers["cf-access-client-id"]).toBe("access-id-123");
        expect(call.headers["cf-access-client-secret"]).toBe("access-sec-456");
        expect(call.headers["authorization"]).toBe("Bearer svc-tok");
      }
    } finally {
      vi.stubGlobal("fetch", origFetch);
    }
  });

  it("H6 + M16: keys throttles on CF-Connecting-IP behind loopback proxy and throttles invoice creation", async () => {
    let clock = 1_700_000_000;
    const { service } = localFixtureService({ now: () => clock });
    const freeThrottle = new FreeTierThrottle({ maxPerClientPerHour: 1, maxGlobalPerDay: 5 });
    const invoiceThrottle = new FreeTierThrottle({ maxPerClientPerHour: 2, maxGlobalPerDay: 10 });
    const { server, port } = await serve({ service, now: () => clock, freeThrottle, invoiceThrottle });
    try {
      const freeUrl = `http://127.0.0.1:${port}/v1/tokens/free`;
      // Two distinct end-users behind cloudflared (127.0.0.1) get separate HMAC buckets
      const u1a = await fetch(freeUrl, { method: "POST", headers: { "CF-Connecting-IP": "198.51.100.1" } });
      const u2a = await fetch(freeUrl, { method: "POST", headers: { "CF-Connecting-IP": "198.51.100.2" } });
      const u1b = await fetch(freeUrl, { method: "POST", headers: { "CF-Connecting-IP": "198.51.100.1" } });
      expect(u1a.status).toBe(200);
      expect(u2a.status).toBe(200);
      expect(u1b.status).toBe(429);

      // Invoice creation is also throttled per client
      const invUrl = `http://127.0.0.1:${port}/v1/invoices`;
      const i1 = await fetch(invUrl, { method: "POST", headers: { "CF-Connecting-IP": "203.0.113.9" }, body: "{}" });
      const i2 = await fetch(invUrl, { method: "POST", headers: { "CF-Connecting-IP": "203.0.113.9" }, body: "{}" });
      const i3 = await fetch(invUrl, { method: "POST", headers: { "CF-Connecting-IP": "203.0.113.9" }, body: "{}" });
      expect(i1.status).toBe(200);
      expect(i2.status).toBe(200);
      expect(i3.status).toBe(429);
    } finally {
      server.close();
    }
  });

  it("M20: serves self-contained CSP-hardened HTML with working --daemon-login snippet and /healthz telemetry", async () => {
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
      expect(html).toContain("--daemon-login");
      expect(html).toContain("rpc.mnr.network:443");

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

  it("M-C: fails fast at startup if CF_ACCESS_* is missing for a non-loopback EDGE_INTERNAL_URL", async () => {
    const dir = mkdtempSync(join(tmpdir(), "mnr-billing-mc-"));
    try {
      await expect(
        startBillingServer({
          BILLING_BIND: "127.0.0.1",
          BILLING_PORT: "0",
          BILLING_DB_PATH: join(dir, "billing.sqlite"),
          BILLING_SECRET_PATH: join(dir, "token.secret"),
          CF_API_TOKEN: "test-cf-token",
          CF_ACCOUNT_ID: "test-acct",
          CF_KV_NAMESPACE_ID: "test-kv",
          EDGE_INTERNAL_URL: "https://internal.rpc.mnr.network",
          EDGE_SERVICE_TOKEN: "test-svc-token",
          FIXED_XMR_USD: "150",
        }),
      ).rejects.toThrow(/CF_ACCESS_CLIENT_ID/);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("H2: boots cleanly under plain Node (outside vitest/esbuild) and via startBillingServer()", async () => {
    // 1. Plain Node check: verifies zero strip-incompatible TS syntax in src/server.ts
    const serverTs = resolve(__dirname, "../src/server.ts");
    const out = execFileSync(process.execPath, ["-e", `import(${JSON.stringify(serverTs)}).then(m => console.log(typeof m.startBillingServer))`], {
      encoding: "utf8",
    });
    expect(out.trim()).toBe("function");

    // 2. Runtime daemon start/healthz/close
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
      CF_ACCESS_CLIENT_ID: "test-acc-id",
      CF_ACCESS_CLIENT_SECRET: "test-acc-sec",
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
