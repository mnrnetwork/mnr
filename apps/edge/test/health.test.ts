/**
 * Health module tests — Stage 1 plan §3.5 / goal #2249.
 *
 * Covers: alarm + cron re-arm behaviour, the 2 s probe timeout, EMA
 * (alpha 0.3), quorum-tip and degraded behaviour, reorg epoch bumps, and
 * versioned snapshot publication + expiry — for both the pure engine and
 * the DO wrappers (HealthProber, GatewayState).
 */

import { afterEach, describe, expect, it, vi } from "vitest";

import type { EngineStorage } from "../src/do/health/engine";
import {
  type EngineDeps,
  EMA_ALPHA,
  PROBE_INTERVAL_MS,
  PROBE_TIMEOUT_MS,
  SNAPSHOT_KV_KEY,
  HealthEngine,
  computeQuorumTip,
  updateEma,
} from "../src/do/health/engine";
import type { HealthTarget } from "../src/do/health/engine";
import type { ProberHealthSnapshot, ProberNodeHealth } from "../src/do/health/types";
import { SNAPSHOT_MAX_AGE_MS, SNAPSHOT_VERSION, isSnapshotFresh } from "../src/do/health/types";
import {
  GATEWAY_STATE_ID,
  HEALTH_PROBER_ID,
  HealthProber,
  parseTargets,
  rearmFromCron,
  type HealthEnv,
} from "../src/do/HealthProber";
import { GatewayState } from "../src/do/GatewayState";

// ---------------------------------------------------------------- harness ---

class FakeStorage implements EngineStorage {
  data = new Map<string, unknown>();
  alarm: number | null = null;
  async get<T>(name: string): Promise<T | undefined> {
    return this.data.get(name) as T | undefined;
  }
  async put(name: string, value: unknown): Promise<void> {
    this.data.set(name, value);
  }
  async getAlarm(): Promise<number | null> {
    return this.alarm;
  }
  async setAlarm(t: number): Promise<void> {
    this.alarm = t;
  }
}

interface NodeState {
  height: number | null;
  hash: string | null;
  /** Simulated one-way latency added on the get_info call. */
  rttMs?: number;
  /** Never resolves; the probe must abort it at 2 s. */
  hang?: boolean;
  status?: number;
}

const A = "https://a.test";
const B = "https://b.test";
const C = "https://c.test";

const DEFAULT_TARGETS: HealthTarget[] = [
  { id: "a", url: A },
  { id: "b", url: B },
  { id: "c", url: C, pruned: true },
];

const T0 = 1_700_000_000_000;

interface Harness {
  engine: HealthEngine;
  storage: FakeStorage;
  kvPuts: { key: string; body: string }[];
  published: ProberHealthSnapshot[];
  bumps: { epoch: number; purgeAbove: number }[];
  states: Record<string, NodeState>;
}

/**
 * Build an engine whose fake node answers from the (mutable) `states` map,
 * so consecutive rounds can change height/hash/latency in place. The fake
 * clock advances only via simulated RTTs, keeping the harness deterministic.
 */
function makeHarness(
  states: Record<string, NodeState>,
  targets: HealthTarget[] = DEFAULT_TARGETS,
): Harness {
  let t = T0;
  const storage = new FakeStorage();
  const kvPuts: Harness["kvPuts"] = [];
  const published: ProberHealthSnapshot[] = [];
  const bumps: Harness["bumps"] = [];

  const fetchImpl = async (url: string, init: { body: string; signal: AbortSignal }) => {
    const body = JSON.parse(init.body) as { method: string };
    const st = states[url];
    if (!st) throw new Error(`no state for ${url}`);
    if (st.hang) {
      return new Promise<never>((_resolve, reject) => {
        init.signal.addEventListener("abort", () => reject(new Error("aborted")));
      });
    }
    if (body.method === "get_info") {
      t += st.rttMs ?? 50;
      return {
        status: st.status ?? 200,
        json: async () => ({
          jsonrpc: "2.0",
          id: "0",
          result: {
            height: st.height,
            status: "OK",
            synchronized: true,
            busy_syncing: false,
          },
        }),
      };
    }
    return {
      status: st.status ?? 200,
      json: async () => ({
        jsonrpc: "2.0",
        id: "1",
        result: { status: "OK", block_header: { hash: st.hash, height: st.height } },
      }),
    };
  };

  const deps: EngineDeps = {
    targets,
    now: () => t,
    fetch: fetchImpl,
    storage,
    kvPut: async (key, body) => {
      kvPuts.push({ key, body });
    },
    publishGatewayState: async (s) => {
      published.push(s);
    },
    onEpochBump: (epoch, purgeAbove) => {
      bumps.push({ epoch, purgeAbove });
    },
  };
  return { engine: new HealthEngine(deps), storage, kvPuts, published, bumps, states };
}

const agree = (height: number, hash: string): Record<string, NodeState> => ({
  [A]: { height, hash, rttMs: 100 },
  [B]: { height, hash, rttMs: 120 },
  [C]: { height, hash, rttMs: 140 },
});

/** Same agreement but zero simulated RTT: the fake clock never advances. */
const agreeNoRtt = (height: number, hash: string): Record<string, NodeState> => ({
  [A]: { height, hash, rttMs: 0 },
  [B]: { height, hash, rttMs: 0 },
  [C]: { height, hash, rttMs: 0 },
});

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

// ----------------------------------------------------------------- quorum ---

describe("computeQuorumTip", () => {
  const r = (id: string, ok: boolean, height: number | null, hash: string | null) => ({
    id,
    ok,
    height,
    top_block_hash: hash,
    synchronized: true,
    busy_syncing: false,
    rtt_ms: ok ? 10 : null,
    last_error: ok ? null : "x",
  });

  it("takes the highest height with >=2/3 agreement", () => {
    const tip = computeQuorumTip([
      r("a", true, 100, "h1"),
      r("b", true, 100, "h1"),
      r("c", true, 99, "h0"),
    ]);
    expect(tip).toEqual({ height: 100, hash: "h1" });
  });

  it("prefers a higher agreeing group over a lower one", () => {
    const tip = computeQuorumTip([
      r("a", true, 100, "h1"),
      r("b", true, 101, "h2"),
      r("c", true, 101, "h2"),
    ]);
    expect(tip).toEqual({ height: 101, hash: "h2" });
  });

  it("returns null when only one node reports each tip (no majority)", () => {
    expect(
      computeQuorumTip([
        r("a", true, 100, "h1"),
        r("b", true, 100, "h2"),
        r("c", true, 99, "h0"),
      ]),
    ).toBeNull();
  });

  it("ignores failed probes when counting agreement", () => {
    const tip = computeQuorumTip([
      r("a", true, 100, "h1"),
      r("b", true, 100, "h1"),
      r("c", false, null, null),
    ]);
    expect(tip).toEqual({ height: 100, hash: "h1" });
  });
});

it("EMA seeds on the first sample and smooths with alpha 0.3 afterwards", () => {
  expect(updateEma(null, 100)).toBe(100);
  expect(updateEma(100, 200)).toBe(EMA_ALPHA * 200 + (1 - EMA_ALPHA) * 100); // 130
});

// ------------------------------------------------------------- runRound ---

describe("HealthEngine.runRound", () => {
  it("publishes a versioned snapshot to DO state, KV and GatewayState on agreement", async () => {
    const h = makeHarness(agree(100, "h1"));
    const snap = await h.engine.runRound();

    expect(snap.version).toBe(SNAPSHOT_VERSION);
    expect(snap.degraded).toBe(false);
    expect(snap.quorum_tip).toBe(100);
    expect(snap.epoch).toBe(0);
    expect(snap.nodes.map((n) => n.on_quorum_tip)).toEqual([true, true, true]);
    expect(snap.nodes.map((n) => n.healthy)).toEqual([true, true, true]);
    // node-c is the pruned node per plan §4
    expect(snap.nodes[2].pruned).toBe(true);

    // all three sinks received the same versioned snapshot
    const stored = await h.storage.get<ProberHealthSnapshot>("snapshot");
    expect(stored).toEqual(snap);
    expect(h.kvPuts).toHaveLength(1);
    expect(h.kvPuts[0].key).toBe(SNAPSHOT_KV_KEY); // "health:snapshot"
    expect(JSON.parse(h.kvPuts[0].body)).toEqual(snap);
    expect(h.published).toEqual([snap]);
  });

  it("marks the round degraded with quorum_tip null when no majority exists", async () => {
    const h = makeHarness({
      [A]: { height: 100, hash: "h1" },
      [B]: { height: 100, hash: "h2" },
      [C]: { height: 99, hash: "h0" },
    });
    const snap = await h.engine.runRound();
    expect(snap.degraded).toBe(true);
    expect(snap.quorum_tip).toBeNull();
    expect(snap.nodes.every((n) => !n.on_quorum_tip)).toBe(true);
  });

  it("records diagnostics on a failed probe (5xx) without breaking the round", async () => {
    const states = agree(100, "h1");
    states[B] = { height: 100, hash: "h1", status: 503 };
    const h = makeHarness(states);
    const snap = await h.engine.runRound();
    expect(snap.nodes[1].healthy).toBe(false);
    expect((snap.nodes[1] as ProberNodeHealth).last_error).toBe("get_info http 503");
    expect(snap.nodes[1].ema_latency_ms).toBe(0);
    // a+c still form the quorum
    expect(snap.degraded).toBe(false);
    expect(snap.quorum_tip).toBe(100);
    expect(snap.nodes[0].on_quorum_tip && snap.nodes[2].on_quorum_tip).toBe(true);
  });

  it("keeps a previously seeded EMA across rounds and smooths with alpha 0.3", async () => {
    // Single-target engine so each probe's measured RTT is exactly the
    // simulated latency (concurrent probes share the fake clock).
    const states: Record<string, NodeState> = {
      [A]: { height: 100, hash: "h1", rttMs: 100 },
    };
    const one: HealthTarget[] = [{ id: "a", url: A, pruned: false }];
    const h = makeHarness(states, one);
    await h.engine.runRound(); // round 1: ema(a) = 100 (first sample seeds)

    // round 2: node-a answers with rtt 200 → ema = 0.3*200 + 0.7*100 = 130
    states[A].rttMs = 200;
    states[A].height = 101;
    states[A].hash = "h2";
    const snap = await h.engine.runRound();
    expect(snap.nodes[0].ema_latency_ms).toBe(130);
  });

  it("aborts a hanging probe at the 2 s timeout and keeps probing the others", async () => {
    vi.useFakeTimers();
    const h = makeHarness({
      [A]: { height: 100, hash: "h1", rttMs: 10 },
      [B]: { hang: true, height: null, hash: null },
      [C]: { height: 100, hash: "h1", rttMs: 10 },
    });
    const round = h.engine.runRound();
    await vi.advanceTimersByTimeAsync(PROBE_TIMEOUT_MS); // 2000 ms
    const snap = await round;

    expect(snap.nodes[1].healthy).toBe(false);
    expect((snap.nodes[1] as ProberNodeHealth).last_error).toBe(`probe timeout after ${PROBE_TIMEOUT_MS}ms`);
    // a+c agreement survives node-b's stall
    expect(snap.quorum_tip).toBe(100);
    expect(snap.nodes[0].on_quorum_tip && snap.nodes[2].on_quorum_tip).toBe(true);
  });

  it("bumps the cache epoch when the tip hash changes at a recorded height (reorg)", async () => {
    const states = agree(100, "h1");
    const h = makeHarness(states);
    await h.engine.runRound(); // records tip_history[100] = h1, epoch stays 0

    // same height, different hash → the chain at 100 changed
    states[A].hash = "h2";
    states[B].hash = "h2";
    states[C].hash = "h2";
    const snap2 = await h.engine.runRound();
    expect(snap2.epoch).toBe(1);
    expect(snap2.degraded).toBe(false);
    expect(h.bumps).toEqual([{ epoch: 1, purgeAbove: 100 - 20 }]);

    // a normal advance to a new height must NOT bump again
    states[A].height = 101;
    states[B].height = 101;
    states[C].height = 101;
    states[A].hash = "h3";
    states[B].hash = "h3";
    states[C].hash = "h3";
    const snap3 = await h.engine.runRound();
    expect(snap3.epoch).toBe(1);
    expect(h.bumps).toHaveLength(1);
  });

  it("survives a KV/GatewayState sink failure (DO storage stays source of truth)", async () => {
    const states = agree(100, "h1");
    const storage = new FakeStorage();
    let t = T0;
    const engine: HealthEngine = new HealthEngine({
      targets: DEFAULT_TARGETS,
      now: () => t,
      fetch: async (url, init) => {
        const body = JSON.parse(init.body) as { method: string };
        const st = states[url];
        if (!st) throw new Error(`no state for ${url}`);
        if (body.method === "get_info") {
          t += st.rttMs ?? 50;
          return {
            status: 200,
            json: async () => ({
              jsonrpc: "2.0",
              id: "0",
              result: { height: st.height, status: "OK", synchronized: true, busy_syncing: false },
            }),
          };
        }
        return {
          status: 200,
          json: async () => ({
            jsonrpc: "2.0",
            id: "1",
            result: { status: "OK", block_header: { hash: st.hash, height: st.height } },
          }),
        };
      },
      storage,
      kvPut: async () => {
        throw new Error("kv down");
      },
      publishGatewayState: async () => {
        throw new Error("gateway state down");
      },
    });
    const err = vi.spyOn(console, "error").mockImplementation(() => {});
    const snap = await engine.runRound();
    expect(snap.version).toBe(SNAPSHOT_VERSION);
    expect(await storage.get<ProberHealthSnapshot>("snapshot")).toEqual(snap);
    expect(err).toHaveBeenCalled();
    err.mockRestore();
  });
});

// ----------------------------------------------------------- alarm / cron ---

describe("HealthEngine alarm + cron re-arm", () => {
  it("onAlarm runs a round and always re-arms at now + 10 s", async () => {
    const h = makeHarness(agreeNoRtt(100, "h1"));
    const snap = await h.engine.onAlarm();
    expect(snap.version).toBe(SNAPSHOT_VERSION);
    expect(h.storage.alarm).toBe(T0 + PROBE_INTERVAL_MS);
  });

  it("onAlarm re-arms even when every probe fails", async () => {
    const h = makeHarness({}); // empty states → every fetch throws
    await h.engine.onAlarm();
    expect(h.storage.alarm).toBe(T0 + PROBE_INTERVAL_MS);
  });

  it("scheduled() is a no-op while the alarm is pending", async () => {
    const h = makeHarness(agreeNoRtt(100, "h1"));
    await h.engine.onAlarm();
    const alarmAfterRound = h.storage.alarm;
    expect(await h.engine.onScheduled()).toBe(false);
    expect(h.storage.alarm).toBe(alarmAfterRound);
  });

  it("scheduled() re-arms when the alarm died (eviction)", async () => {
    const h = makeHarness(agreeNoRtt(100, "h1"));
    h.storage.alarm = null; // alarm lost
    expect(await h.engine.onScheduled()).toBe(true);
    expect(h.storage.alarm).toBe(T0 + PROBE_INTERVAL_MS);
  });
});

// --------------------------------------------------------------- expiry ---

describe("isSnapshotFresh (Worker refuses snapshots older than 60 s)", () => {
  const base: ProberHealthSnapshot = {
    version: SNAPSHOT_VERSION,
    generated_at: 1_000_000,
    epoch: 0,
    degraded: false,
    quorum_tip: 100,
    nodes: [],
  };
  it("accepts fresh snapshots up to exactly 60 s old", () => {
    expect(isSnapshotFresh(base, base.generated_at)).toBe(true);
    expect(isSnapshotFresh(base, base.generated_at + SNAPSHOT_MAX_AGE_MS)).toBe(true);
  });
  it("refuses a 61 s old, unknown-version, or missing snapshot", () => {
    expect(isSnapshotFresh(base, base.generated_at + SNAPSHOT_MAX_AGE_MS + 1)).toBe(false);
    expect(isSnapshotFresh({ ...base, version: 99 }, base.generated_at)).toBe(false);
    expect(isSnapshotFresh(null, base.generated_at)).toBe(false);
  });
});

// ---------------------------------------------------------- DO wrappers ---

function makeEnv(overrides: Partial<HealthEnv> = {}): HealthEnv {
  return {
    MNR_KV: { put: vi.fn(async () => undefined) } as unknown as KVNamespace,
    HEALTH_STATE: {
      idFromName: (name: string) => ({ name, toString: () => name }),
      get: () => ({ fetch: vi.fn(async () => new Response(null, { status: 200 })) }),
    } as unknown as DurableObjectNamespace,
    HEALTH_PROBER: {} as unknown as DurableObjectNamespace,
    NODE_A_URL: A,
    NODE_B_URL: B,
    NODE_C_URL: C,
    NODE_PRUNED_IDS: "c",
    ...overrides,
  } as HealthEnv;
}

describe("parseTargets", () => {
  it("maps env vars to node targets and flags the pruned node", () => {
    const targets = parseTargets(makeEnv());
    expect(targets).toEqual([
      { id: "a", url: A, pruned: false },
      { id: "b", url: B, pruned: false },
      { id: "c", url: C, pruned: true },
    ]);
  });
  it("skips nodes whose URL is not configured", () => {
    const targets = parseTargets(makeEnv({ NODE_C_URL: "" }));
    expect(targets.map((t) => t.id)).toEqual(["a", "b"]);
  });
});

describe("HealthProber DO wrapper", () => {
  function stubNodeFetch(states: Record<string, NodeState>) {
    return vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init: RequestInit) => {
        const body = JSON.parse(String(init.body)) as { method: string };
        // The probe now POSTs to the node's /json_rpc endpoint (nodeContract.ts,
        // same wire path dispatch.ts uses); accept both the bare origin and
        // the RPC path as the same fake node.
        const st = states[url] ?? states[url.replace(/\/json_rpc$/, "")];
        if (!st) throw new Error(`no state for ${url}`);
        if (body.method === "get_info") {
          return new Response(
            JSON.stringify({
              jsonrpc: "2.0",
              id: "0",
              result: { height: st.height, status: "OK", synchronized: true, busy_syncing: false },
            }),
            { status: 200 },
          );
        }
        return new Response(
          JSON.stringify({
            jsonrpc: "2.0",
            id: "1",
            result: { status: "OK", block_header: { hash: st.hash, height: st.height } },
          }),
          { status: 200 },
        );
      }),
    );
  }

  it("alarm() publishes to KV + GatewayState and re-arms; /rearm and /snapshot work", async () => {
    stubNodeFetch(agree(100, "h1"));
    const storage = new FakeStorage();
    const kvPut = vi.fn(async () => undefined);
    const doFetch = vi.fn(async (_req: Request) => new Response(null, { status: 200 }));
    const env = makeEnv({
      MNR_KV: { put: kvPut } as unknown as KVNamespace,
      HEALTH_STATE: {
        idFromName: (name: string) => ({ name, toString: () => name }),
        get: () => ({ fetch: doFetch }),
      } as unknown as DurableObjectNamespace,
    });
    const prober = new HealthProber({ storage } as unknown as DurableObjectState, env);

    await prober.alarm();

    const snap = await storage.get<ProberHealthSnapshot>("snapshot");
    expect(snap?.version).toBe(SNAPSHOT_VERSION);
    expect(snap?.quorum_tip).toBe(100);
    expect(kvPut).toHaveBeenCalledWith("health:snapshot", JSON.stringify(snap));
    expect(doFetch).toHaveBeenCalledTimes(1);
    const publishReq = doFetch.mock.calls[0][0];
    expect(new URL(publishReq.url).pathname).toBe("/publish");
    expect(storage.alarm).toBeGreaterThan(Date.now()); // re-armed ~ +10 s

    // cron re-arm guard: pending alarm → no-op
    let res = await prober.fetch(new Request("https://x/rearm", { method: "POST" }));
    expect(await res.json()).toMatchObject({ rearmed: false });
    // alarm died → re-arm
    storage.alarm = null;
    res = await prober.fetch(new Request("https://x/rearm", { method: "POST" }));
    expect(await res.json()).toMatchObject({ rearmed: true });

    // debug snapshot endpoint
    res = await prober.fetch(new Request("https://x/snapshot"));
    expect(res.status).toBe(200);
    expect(((await res.json()) as ProberHealthSnapshot).version).toBe(SNAPSHOT_VERSION);
    expect(await prober.fetch(new Request("https://x/nope"))).toHaveProperty("status", 404);
  });

  it("rearmFromCron POSTs /rearm to the HealthProber singleton", async () => {
    const doFetch = vi.fn(async (_req: Request) => new Response(JSON.stringify({ rearmed: true })));
    const env = makeEnv({
      HEALTH_PROBER: {
        idFromName: (id: string) => ({ name: id, toString: () => id }),
        get: (id: { name: string }) => {
          expect(id.name).toBe(HEALTH_PROBER_ID);
          return { fetch: doFetch };
        },
      } as unknown as DurableObjectNamespace,
    });
    await rearmFromCron(env);
    expect(doFetch).toHaveBeenCalledTimes(1);
    const req = doFetch.mock.calls[0][0];
    expect(req.method).toBe("POST");
    expect(new URL(req.url).pathname).toBe("/rearm");
  });
});

describe("GatewayState DO wrapper", () => {
  function makeStateDo() {
    const storage = new FakeStorage();
    return {
      storage,
      do: new GatewayState({ storage } as unknown as DurableObjectState, {}),
    };
  }
  const snap: ProberHealthSnapshot = {
    version: SNAPSHOT_VERSION,
    generated_at: 42,
    epoch: 0,
    degraded: false,
    quorum_tip: 100,
    quorum_tip_hash: "h1",
    nodes: [],
  };

  it("404s on an empty state, then round-trips a published snapshot", async () => {
    const { do: stateDo } = makeStateDo();
    const missing = await stateDo.fetch(new Request("https://x/snapshot"));
    expect(missing.status).toBe(404);

    const pub = await stateDo.fetch(
      new Request("https://x/publish", { method: "POST", body: JSON.stringify(snap) }),
    );
    expect(pub.status).toBe(200);
    expect(await pub.json()).toEqual({ ok: true });

    const got = await stateDo.fetch(new Request("https://x/snapshot"));
    expect(await got.json()).toEqual(snap);
  });

  it("rejects unknown snapshot versions and older-than-stored publishes", async () => {
    const { do: stateDo } = makeStateDo();
    await stateDo.fetch(
      new Request("https://x/publish", { method: "POST", body: JSON.stringify(snap) }),
    );
    const bad = await stateDo.fetch(
      new Request("https://x/publish", {
        method: "POST",
        body: JSON.stringify({ ...snap, version: 99, generated_at: 100 }),
      }),
    );
    expect(bad.status).toBe(400);

    const older = await stateDo.fetch(
      new Request("https://x/publish", {
        method: "POST",
        body: JSON.stringify({ ...snap, generated_at: 41 }),
      }),
    );
    expect(older.status).toBe(200);
    expect(await older.json()).toMatchObject({ ok: true, ignored: "older snapshot" });

    const newer = await stateDo.fetch(
      new Request("https://x/publish", {
        method: "POST",
        body: JSON.stringify({ ...snap, generated_at: 43, epoch: 1 }),
      }),
    );
    expect(await newer.json()).toEqual({ ok: true });
    const stored = await stateDo.fetch(new Request("https://x/snapshot"));
    expect(((await stored.json()) as ProberHealthSnapshot).generated_at).toBe(43);
  });

  it("publishes to the same DO id the Worker reads (gateway-state)", () => {
    expect(GATEWAY_STATE_ID).toBe("gateway-state");
  });
});