/**
 * Probe node-contract tests — Stage 1 plan §3.5 / goal #2249.
 *
 * The HealthProber must reach monerod through the SAME Access-protected tunnel
 * contract the request path uses (dispatch.ts `nodeHeaders` + `/json_rpc`), or
 * criterion (a) passes in vitest while every real node answers 403 (Access
 * application) or 404 (node-agent-only ingress).
 *
 * Asserted through the production adapter (`createNodeRpcFetch`) with a
 * recording `fetch` stub:
 *   1. the probe POSTs to the configured node URL + `/json_rpc` — never to the
 *      bare origin the node-agent ingress 404s on;
 *   2. `cf-access-client-id` / `cf-access-client-secret` appear exactly when the
 *      env carries them and neither appears when it does not;
 *   3. a 403/404 from the stub is recorded as a probe failure and never crashes
 *      the alarm round (the snapshot is still published).
 */

import { describe, expect, it } from "vitest";

import {
  createNodeRpcFetch,
  nodeRpcHeaders,
  nodeRpcUrl,
  NODE_JSON_RPC_PATH,
} from "../src/nodeContract";
import type { NodeAccessEnv } from "../src/nodeContract";
import { type EngineDeps, type EngineStorage, HealthEngine } from "../src/do/health/engine";
import type {
  ProberHealthSnapshot,
  ProberNodeHealth,
} from "../src/do/health/types";

// ---------------------------------------------------------------- harness ---

class FakeStorage implements EngineStorage {
  private data = new Map<string, unknown>();
  private alarm: number | null = null;
  async get<T>(name: string): Promise<T | undefined> {
    return this.data.get(name) as T | undefined;
  }
  async put(name: string, value: unknown): Promise<void> {
    this.data.set(name, value);
  }
  async getAlarm(): Promise<number | null> {
    return this.alarm;
  }
  async setAlarm(alarmTimeMs: number): Promise<void> {
    this.alarm = alarmTimeMs;
  }
}

interface RecordedCall {
  url: string;
  method: string;
  headers: Record<string, string>;
  body: string;
}

const A = "https://node-a.test";
const B = "https://node-b.test";
const TWO_TARGETS = [
  { id: "a", url: A },
  { id: "b", url: B },
];

interface HarnessOpts {
  status?: number;
  env?: NodeAccessEnv;
  targets?: { id: string; url: string }[];
}

/**
 * An engine whose node RPC goes through the production adapter, with the raw
 * `fetch` replaced by a recorder answering a fixed status/body.
 */
function makeProbeHarness(opts: HarnessOpts = {}): {
  engine: HealthEngine;
  calls: RecordedCall[];
  published: ProberHealthSnapshot[];
} {
  const calls: RecordedCall[] = [];
  const published: ProberHealthSnapshot[] = [];
  const storage = new FakeStorage();
  let t = 1_700_000_000_000;

  const fetchImpl = async (url: string, init: RequestInit): Promise<Response> => {
    const headers: Record<string, string> = {};
    new Headers(init.headers).forEach((v, k) => {
      headers[k] = v;
    });
    calls.push({
      url,
      method: init.method ?? "GET",
      headers,
      body: typeof init.body === "string" ? init.body : "",
    });
    const body = {
      jsonrpc: "2.0",
      id: "0",
      result: {
        height: 100,
        status: "OK",
        synchronized: true,
        busy_syncing: false,
        block_header: { hash: "h1", height: 100 },
      },
    };
    return new Response(JSON.stringify(body), { status: opts.status ?? 200 });
  };

  const deps: EngineDeps = {
    targets: opts.targets ?? TWO_TARGETS,
    now: () => (t += 10),
    fetch: createNodeRpcFetch(opts.env, fetchImpl),
    nodeEnv: opts.env,
    storage,
    kvPut: async () => undefined,
    publishGatewayState: async (s) => {
      published.push(s);
    },
  };
  return { engine: new HealthEngine(deps), calls, published };
}

const methodsOf = (calls: RecordedCall[]): string[] =>
  calls.map((c) => JSON.parse(c.body).method as string).sort();

// ----------------------------------------------------------- url building ---

describe("nodeRpcUrl", () => {
  it("appends /json_rpc to a bare configured origin (the wrangler.toml shape)", () => {
    expect(nodeRpcUrl("https://node-a.nodes.internal")).toBe(
      "https://node-a.nodes.internal/json_rpc",
    );
    expect(nodeRpcUrl("https://node-a.nodes.internal/")).toBe(
      "https://node-a.nodes.internal/json_rpc",
    );
  });

  it("leaves a configured URL that already carries a path alone", () => {
    expect(nodeRpcUrl("https://node-a.nodes.internal/rpc")).toBe(
      "https://node-a.nodes.internal/rpc",
    );
    // monerod behind a reverse proxy under a /monerod prefix: no doubling.
    expect(nodeRpcUrl("https://node-a.nodes.internal/monerod")).toBe(
      "https://node-a.nodes.internal/monerod",
    );
    expect(nodeRpcUrl("https://node-a.nodes.internal/monerod/")).toBe(
      "https://node-a.nodes.internal/monerod",
    );
  });

  it("uses the same wire path constant dispatch.ts appends", () => {
    expect(NODE_JSON_RPC_PATH).toBe("/json_rpc");
  });
});

// -------------------------------------------------------------- the probe ---

describe("HealthProber outbound node RPC contract", () => {
  it("POSTs both probe methods to each node's /json_rpc, not the bare origin", async () => {
    const h = makeProbeHarness();
    await h.engine.onAlarm();

    // 2 nodes x 2 methods (get_info + get_last_block_header)
    expect(h.calls).toHaveLength(4);
    expect(h.calls.every((c) => c.method === "POST")).toBe(true);
    expect(h.calls.every((c) => c.url.endsWith("/json_rpc"))).toBe(true);
    expect([...new Set(h.calls.map((c) => c.url))].sort()).toEqual([
      `${A}/json_rpc`,
      `${B}/json_rpc`,
    ]);
    expect(methodsOf(h.calls)).toEqual([
      "get_info",
      "get_info",
      "get_last_block_header",
      "get_last_block_header",
    ]);
    expect(
      h.calls
        .filter((c) => c.url === `${A}/json_rpc`)
        .map((c) => JSON.parse(c.body).method),
    ).toEqual(["get_info", "get_last_block_header"]);
  });

  it("uses a path-carrying configured URL verbatim through the whole probe round", async () => {
    const h = makeProbeHarness({
      targets: [{ id: "a", url: "https://node-a.nodes.internal/monerod" }],
    });
    await h.engine.onAlarm();

    expect(h.calls.length).toBeGreaterThan(0);
    expect(h.calls.every((c) => c.url === "https://node-a.nodes.internal/monerod")).toBe(true);
    expect(h.calls.every((c) => !c.url.includes("/monerod/json_rpc"))).toBe(true);
  });

  it("sends no Access header at all when the env carries no service token", async () => {
    const h = makeProbeHarness();
    await h.engine.onAlarm();
    expect(h.calls.every((c) => !("cf-access-client-id" in c.headers))).toBe(true);
    expect(h.calls.every((c) => !("cf-access-client-secret" in c.headers))).toBe(true);
    expect(h.calls.every((c) => c.headers["content-type"] === "application/json")).toBe(true);
  });

  it("sends both Access headers on every probe when the env is configured", async () => {
    const h = makeProbeHarness({
      env: { ACCESS_CLIENT_ID: "cid-test", ACCESS_CLIENT_SECRET: "csec-test" },
    });
    const snap = await h.engine.onAlarm();
    expect(h.calls).toHaveLength(4);
    expect(h.calls.every((c) => c.headers["cf-access-client-id"] === "cid-test")).toBe(true);
    expect(h.calls.every((c) => c.headers["cf-access-client-secret"] === "csec-test")).toBe(true);
    expect(snap.nodes.every((n) => n.healthy)).toBe(true);
  });

  it("builds the header set independently: each header only with its own var", () => {
    expect(nodeRpcHeaders({ ACCESS_CLIENT_ID: "cid", ACCESS_CLIENT_SECRET: "csec" })).toEqual({
      "content-type": "application/json",
      "cf-access-client-id": "cid",
      "cf-access-client-secret": "csec",
    });
    // Never a half-configured pair, and never a stray header when unset.
    expect(nodeRpcHeaders({ ACCESS_CLIENT_ID: "cid" })["cf-access-client-secret"]).toBeUndefined();
    expect(nodeRpcHeaders({})["cf-access-client-id"]).toBeUndefined();
    expect(nodeRpcHeaders()["cf-access-client-secret"]).toBeUndefined();
    expect(nodeRpcHeaders()["content-type"]).toBe("application/json");
  });

  it("records a 403 as a probe failure and never crashes the alarm round", async () => {
    const h = makeProbeHarness({
      status: 403,
      env: { ACCESS_CLIENT_ID: "cid-test", ACCESS_CLIENT_SECRET: "csec-test" },
    });
    const snap = await h.engine.onAlarm();

    // one get_info per node: the round short-circuits before the second RPC
    expect(h.calls).toHaveLength(2);
    expect(methodsOf(h.calls)).toEqual(["get_info", "get_info"]);
    expect(snap.nodes.every((n) => n.healthy === false)).toBe(true);
    expect(snap.degraded).toBe(true);
    expect(snap.quorum_tip).toBeNull();
    expect(
      ((snap.nodes[0] as ProberNodeHealth).last_error ?? "").startsWith("get_info http 403"),
    ).toBe(true);
    // the round still published a snapshot (KV + GatewayState sinks)
    expect(h.published).toHaveLength(1);
  });

  it("records a 404 (node-agent-only ingress) instead of hanging the round", async () => {
    const h = makeProbeHarness({ status: 404 });
    const snap = await h.engine.onAlarm();
    expect(snap.nodes.every((n) => n.healthy === false)).toBe(true);
    expect(
      ((snap.nodes[1] as ProberNodeHealth).last_error ?? "").startsWith("get_info http 404"),
    ).toBe(true);
  });
});

// ------------------------------------------------- per-call probe timeouts ---

describe("HealthProber per-call probe timeouts", () => {
  it("gives get_last_block_header its OWN 2 s budget when get_info was slow", async () => {
    // The old design created one AbortController/timer before get_info and
    // reused it for get_last_block_header, so the 2 s budget covered the
    // PAIR: a slow get_info starved the header call. Each call must now get
    // a fresh controller and its own full PROBE_TIMEOUT_MS.
    const signals: AbortSignal[] = [];
    const startedAt: number[] = [];
    let headerAbortedAfterMs: number | null = null;
    const storage = new FakeStorage();
    let t = 1_700_000_000_000;

    const deps: EngineDeps = {
      targets: [{ id: "a", url: A }],
      now: () => (t += 10),
      fetch: (url, init) =>
        new Promise((resolve, reject) => {
          const signal = init.signal;
          signals.push(signal);
          startedAt.push(performance.now());
          const method = JSON.parse(init.body).method as string;
          if (method === "get_info") {
            // Slow but successful: eats 500 ms of the OLD shared budget.
            setTimeout(() => {
              resolve({
                status: 200,
                json: async () => ({
                  jsonrpc: "2.0",
                  id: "0",
                  result: { height: 100, status: "OK", synchronized: true, busy_syncing: false },
                }),
              });
            }, 500);
            return;
          }
          // get_last_block_header hangs forever; only an abort settles it.
          signal.addEventListener("abort", () => {
            headerAbortedAfterMs = performance.now() - startedAt[signals.length - 1];
            reject(new Error("aborted"));
          });
        }),
      storage,
      kvPut: async () => undefined,
      publishGatewayState: async () => undefined,
    };

    const snap = await new HealthEngine(deps).onAlarm();

    // Two calls, two DISTINCT signals: a fresh AbortController per call.
    expect(signals).toHaveLength(2);
    expect(signals[0]).not.toBe(signals[1]);

    // The hanging header call still failed the node with the per-call
    // timeout, and the alarm round stayed bounded and published.
    expect(snap.nodes[0].healthy).toBe(false);
    expect(((snap.nodes[0] as ProberNodeHealth).last_error ?? "")).toBe(
      "probe timeout after 2000ms",
    );

    // The header's budget ran from ITS OWN start (~2000 ms), not from the
    // round start: the shared-timer design would have aborted it ~1500 ms
    // after the header began (2000 ms minus the 500 ms slow get_info).
    expect(headerAbortedAfterMs).not.toBeNull();
    expect(headerAbortedAfterMs!).toBeGreaterThanOrEqual(1900);
  });
});