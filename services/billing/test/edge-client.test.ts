import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import {
  CloudflareKVRest,
  HttpEdgeReadback,
  HttpTenantDOClient,
  createEdgeProvisioner,
  type EdgeProvisionerConfig,
} from "../src/edge-client.ts";
import { CloudflareProvisioner } from "../src/provisioning.ts";
import { InvoiceService } from "../src/invoices.ts";
import { MemoryBillingStore } from "../src/store.ts";
import { FixedPriceFeed } from "../src/pricing.ts";
import { MockWalletRpc } from "../src/wallet.ts";
import { sha256Hex } from "../src/util.ts";
import type { ProvisionInput } from "../src/types.ts";

/**
 * End-to-end tests for the §5 Cloudflare API client transports: the
 * billing box's provisioning path against a local node:http fake of
 * (a) the Cloudflare KV REST API and (b) the edge internal Worker route.
 * No external network is touched.
 */

const INPUT: ProvisionInput = {
  tenantId: "t_pro_x1",
  tokenHash: "deadbeef",
  tier: "pro",
  months: 1,
  validUntil: 1_788_700_000, // seconds (billing-internal)
  renew: false,
  rawToken: "sub_TokenValue",
};

interface FakeEdge {
  events: string[];
  kvStore: Map<string, string>;
  /** When set, the KV REST PUT answers this status instead of 200. */
  kvPutFailStatus: number | null;
  /** When true the internal /kv route answers 404 (read-back miss). */
  readbackMiss: boolean;
  server: Server;
  port: number;
  baseUrl: string;
}

async function startFakeEdge(): Promise<FakeEdge> {
  const fake: FakeEdge = {
    events: [],
    kvStore: new Map(),
    kvPutFailStatus: null,
    readbackMiss: false,
    server: null as unknown as Server,
    port: 0,
    baseUrl: "",
  };
  const server = createServer((req, res) => {
    const url = new URL(req.url ?? "/", "http://local");
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => {
      const body = Buffer.concat(chunks).toString("utf8");
      const auth = req.headers["authorization"] ?? "";
      const valuesRe =
        /^\/client\/v4\/accounts\/([^/]+)\/storage\/kv\/namespaces\/([^/]+)\/values\/(.+)$/;
      const m = valuesRe.exec(url.pathname);
      if (m && req.method === "PUT") {
        fake.events.push("kv.put");
        fake.kvStore.set(decodeURIComponent(m[3]!), body);
        fake.kvStore.set(`__auth_kv_put__${decodeURIComponent(m[3]!)}`, auth);
        if (fake.kvPutFailStatus != null) {
          res.writeHead(fake.kvPutFailStatus, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ success: false, errors: [{ message: "boom" }] }));
          return;
        }
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ success: true, result: {} }));
        return;
      }
      if (m && req.method === "GET") {
        const key = decodeURIComponent(m[3]!);
        fake.events.push("kv.get");
        const val = fake.kvStore.get(key);
        if (val == null) {
          res.writeHead(404, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ success: false, errors: [{ message: "not found" }] }));
          return;
        }
        res.writeHead(200, { "Content-Type": "text/plain" });
        res.end(val);
        return;
      }
      if (url.pathname === "/internal/provision" && req.method === "POST") {
        fake.events.push("tenantdo.provision");
        fake.kvStore.set("__auth_do__", auth);
        fake.kvStore.set("__body_do__", body);
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ provisioned: true, valid_until: 1 }));
        return;
      }
      if (url.pathname.startsWith("/internal/kv/") && req.method === "GET") {
        fake.events.push("edge.readback");
        fake.kvStore.set("__auth_readback__", auth);
        if (fake.readbackMiss) {
          res.writeHead(404);
          res.end();
          return;
        }
        const key = decodeURIComponent(url.pathname.slice("/internal/kv/".length));
        const val = fake.kvStore.get(key);
        res.writeHead(val == null ? 404 : 200, { "Content-Type": "text/plain" });
        res.end(val ?? "");
        return;
      }
      res.writeHead(404);
      res.end();
    });
  });
  await new Promise<void>((resolve) =>
    server.listen(0, "127.0.0.1", () => resolve()),
  );
  const port = (server.address() as AddressInfo).port;
  fake.server = server;
  fake.port = port;
  fake.baseUrl = `http://127.0.0.1:${port}`;
  return fake;
}

function configFor(edge: FakeEdge): EdgeProvisionerConfig {
  return {
    cfApiToken: "cf-api-token",
    cfAccountId: "acct1",
    cfKvNamespaceId: "ns1",
    cfApiBaseUrl: edge.baseUrl, // point the "Cloudflare API" at the fake
    edgeInternalUrl: `${edge.baseUrl}/internal`,
    edgeServiceToken: "svc-token",
    rpcBaseUrl: "https://rpc.mnr.network",
  };
}

describe("edge-client transports (billing box → Cloudflare/edge over HTTP)", () => {
  let edge: FakeEdge;
  beforeAll(async () => {
    edge = await startFakeEdge();
  });
  afterAll(async () => {
    await new Promise<void>((r) => edge.server.close(() => r()));
  });

  it("provisions end-to-end: KV REST put → internal-route DO provision → internal-route read-back → rpc_url", async () => {
    edge.events.length = 0;
    const p = createEdgeProvisioner(configFor(edge));
    const out = await p.provision(INPUT);
    expect(edge.events).toEqual(["kv.put", "tenantdo.provision", "edge.readback"]);
    // Auth: KV write carries the CF API token, both edge calls the service token.
    expect(edge.kvStore.get("__auth_kv_put__tok:deadbeef")).toBe("Bearer cf-api-token");
    expect(edge.kvStore.get("__auth_do__")).toBe("Bearer svc-token");
    expect(edge.kvStore.get("__auth_readback__")).toBe("Bearer svc-token");
    // The KV record is the edge TenantRecord shape (status present, ms units)
    // plus token_hash for read-back verification.
    const rec = JSON.parse(edge.kvStore.get("tok:deadbeef")!);
    expect(rec).toEqual({
      tenant_id: "t_pro_x1",
      tier: "pro",
      status: "active",
      valid_until: 1_788_700_000 * 1000,
      token_hash: "deadbeef",
    });
    // The DO body is the snake_case wire contract in ms.
    expect(JSON.parse(edge.kvStore.get("__body_do__")!)).toEqual({
      tenant_id: "t_pro_x1",
      tier: "pro",
      token_hash: "deadbeef",
      valid_until: 1_788_700_000 * 1000,
    });
    // rpc_url is directly usable (raw token embedded) and validUntil stays in seconds.
    expect(out.rpcUrl).toBe("https://rpc.mnr.network/v1/sub_TokenValue");
    expect(out.validUntil).toBe(1_788_700_000);
  });

  it("a failing KV REST write stops the sequence before TenantDO", async () => {
    edge.events.length = 0;
    edge.kvPutFailStatus = 500;
    const p = createEdgeProvisioner(configFor(edge));
    await expect(p.provision(INPUT)).rejects.toThrow(/KV put failed: HTTP 500: boom/);
    expect(edge.events).toEqual(["kv.put"]);
    edge.kvPutFailStatus = null;
  });

  it("read-back miss through the internal route never returns rpc_url", async () => {
    edge.events.length = 0;
    edge.readbackMiss = true;
    const p = createEdgeProvisioner(configFor(edge));
    await expect(p.provision(INPUT)).rejects.toThrow(/read-back miss/);
    expect(edge.events).toEqual(["kv.put", "tenantdo.provision", "edge.readback"]);
    edge.readbackMiss = false;
  });

  it("HttpEdgeReadback is read-only by contract", async () => {
    const rb = new HttpEdgeReadback(edge.baseUrl + "/internal", "svc-token");
    await expect(rb.put("k", "v")).rejects.toThrow(/read-only/);
  });

  it("a TenantDO non-2xx fails closed before the read-back", async () => {
    edge.events.length = 0;
    // Point the DO client at a route the fake answers 404 on.
    const client = new HttpTenantDOClient(edge.baseUrl + "/nope", "svc-token");
    await expect(
      client.provision({
        tenant_id: "t",
        tier: "pro",
        token_hash: "h",
        valid_until: 1,
      }),
    ).rejects.toThrow(/TenantDO provision failed: HTTP 404/);
  });

  it("CloudflareKVRest maps a missing key to null on the REST port", async () => {
    const kv = new CloudflareKVRest(configFor(edge));
    await expect(kv.get("tok:nope")).resolves.toBeNull();
  });

  it("the injected read-back port can differ from the write port (same-colo pinning)", async () => {
    edge.events.length = 0;
    const writeKv = new CloudflareKVRest(configFor(edge));
    const readback = new HttpEdgeReadback(edge.baseUrl + "/internal", "svc-token");
    const p = new CloudflareProvisioner(
      writeKv,
      new HttpTenantDOClient(edge.baseUrl + "/internal/provision", "svc-token"),
      "https://rpc.mnr.network",
      readback,
    );
    const out = await p.provision({ ...INPUT, tenantId: "t_split" });
    expect(edge.events).toEqual(["kv.put", "tenantdo.provision", "edge.readback"]);
    expect(out.rpcUrl).toContain("/v1/sub_TokenValue");
  });
});

describe("off-request wiring: provisioning runs only from the watcher, never on the request path", () => {
  const NOW = 1_788_000_000;

  it("invoice creation issues zero edge calls; the 10-conf watcher pass triggers exactly one sequence", async () => {
    const edge = await startFakeEdge();
    try {
      const store = new MemoryBillingStore();
      const wallet = new MockWalletRpc();
      const service = new InvoiceService({
        store,
        wallet,
        provisioner: createEdgeProvisioner(configFor(edge)),
        priceFeed: new FixedPriceFeed(150),
        now: () => NOW,
        secret: new Uint8Array(32).fill(7),
      });

      // Request-path operations: create the invoice, read it back. Zero edge traffic.
      const inv = await service.createInvoice({ months: 1 });
      expect(edge.events).toEqual([]);
      expect(service.getInvoice(inv.id)?.status).toBe("pending");

      // 9 confirmations: still nothing.
      wallet.addTransfer(inv.subaddrIndex, 60_000_000_000n, 9, { timestamp: NOW, txid: "tx1" });
      await service.runWatcherPass();
      expect(edge.events).toEqual([]);

      // The payment reaches 10 confirmations: the watcher pass provisions.
      wallet.addTransfer(inv.subaddrIndex, 60_000_000_000n, 10, { timestamp: NOW, txid: "tx2" });
      const pass = await service.runWatcherPass();
      expect(pass.activated).toEqual([inv.id]);
      expect(edge.events).toEqual(["kv.put", "tenantdo.provision", "edge.readback"]);

      const done = service.getInvoice(inv.id)!;
      expect(done.status).toBe("paid");
      expect(done.provisioned).toBe(true);
      const token = service.tokenForInvoice(done, NOW)!;
      // The KV record the edge will serve from is keyed by sha256(token),
      // carries the derived tenant, and is active with ms validity.
      const key = `tok:${sha256Hex(token)}`;
      const raw = edge.kvStore.get(key);
      expect(raw).not.toBeNull();
      const rec = JSON.parse(raw!);
      expect(rec.status).toBe("active");
      expect(rec.tier).toBe("pro");
      expect(rec.tenant_id).toMatch(/^t_pro_/);
      expect(rec.token_hash).toBe(sha256Hex(token));
      expect(rec.valid_until).toBeGreaterThan(1_788_000_000_000); // ms, post-activation
    } finally {
      await new Promise<void>((r) => edge.server.close(() => r()));
    }
  });
});