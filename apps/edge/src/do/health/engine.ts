/**
 * HealthProber engine — Stage 1 plan §3.5.
 *
 * Pure-TS engine so it is unit-testable without the Workers runtime; the
 * DurableObject wrappers in ../HealthProber.ts and ../GatewayState.ts are
 * thin adapters over it. Every clock, fetch, storage and publisher is
 * injected.
 *
 * Per probe round (every 10 s, driven by the DO alarm):
 *   for each node in parallel:
 *     t0; POST /json_rpc get_info (timeout 2 s); get_last_block_header
 *     record rtt, height, top_block_hash, synchronized, busy_syncing
 *   compute quorum_tip (highest height a ≥2/3 majority agrees on),
 *   per-node on_tip, ema_latency (alpha 0.3)
 *   detect reorg: if a previously recorded tip hash at height h is no longer
 *   the hash at h → bump `epoch` (the Worker prefixes IMMUTABLE cache keys
 *   with it; a bump conservatively purges heights > h − REORG_LOOKBACK,
 *   covering every changed depth d in the plan's 1..20 window)
 *   write snapshot → DO state, KV "health:snapshot", GatewayState DO
 *   setAlarm(now + 10 s)
 *
 * A 1-minute Cron Trigger only re-arms the alarm if it ever dies
 * (HealthProber.scheduled → engine.onScheduled).
 *
 * Output schema is the peer-owned contract in src/types.ts: quorum_tip is
 * the agreed HEIGHT (number|null); per-node records carry url/pruned/
 * healthy/on_quorum_tip/ema_latency_ms (plus optional diagnostics).
 */

import {
  type NodeAccessEnv,
  NODE_JSON_RPC_PATH,
  nodeRpcHeaders,
} from "../../nodeContract";
import {
  type ProberHealthSnapshot,
  type ProberNodeHealth,
  SNAPSHOT_VERSION,
} from "./types";

/** Alarm cadence. Plan §3.5: `setAlarm(now + 10 s)`. */
export const PROBE_INTERVAL_MS = 10_000;

/** Per-node probe timeout. Plan §3.5: `get_info (timeout 2 s)`. */
export const PROBE_TIMEOUT_MS = 2_000;

/** EMA smoothing factor. Plan §3.5 / §3.3: alpha 0.3. */
export const EMA_ALPHA = 0.3;

/** Reorg invalidation look-back window. Plan §3.5: depth d = 1..20. */
export const REORG_LOOKBACK = 20;

/** Quorum size: plan §3.3 "majority (≥2 of 3)". */
export const QUORUM_MIN_AGREE = 2;

/** KV key the Worker reads (plan §3.4/§3.5; peer KV_KEYS.healthSnapshot). */
export const SNAPSHOT_KV_KEY = "health:snapshot";

/** Bounded rolling history of observed quorum tips, for reorg detection. */
const TIP_HISTORY_DEPTH = 64;

/** One recorded (height, tip hash) pair inside the rolling history. */
type TipEntry = [number, string];

export interface HealthTarget {
  id: string;
  url: string;
  /** Pruned node: dispatch only routes to it when the request allows. */
  pruned?: boolean;
}

/**
 * Mirror of DurableObjectStorage's relevant surface, so the DO wrapper can
 * hand `ctx.storage` straight in and tests can hand in a Map-backed shim.
 */
export interface EngineStorage {
  get<T = unknown>(name: string): Promise<T | undefined>;
  put(name: string, value: unknown): Promise<void>;
  getAlarm(): Promise<number | null>;
  setAlarm(alarmTimeMs: number): Promise<void>;
}

/** Minimal JSON-RPC fetch shape (Response-like). */
export interface RpcResponse {
  status: number;
  json(): Promise<unknown>;
}

/** 2xx only: a 403 (Access app) or 404 (node-agent-only ingress) is a failure. */
function isSuccess(status: number): boolean {
  return status >= 200 && status < 300;
}

/**
 * Sentinel thrown internally when a per-call AbortController fires; lets
 * probeNode report the timeout identically for either RPC call of the pair.
 */
const PROBE_TIMEOUT_SENTINEL = new Error("probe timeout");

export interface EngineDeps {
  targets: HealthTarget[];
  now(): number;
  /**
   * Outbound node RPC. `init.path` carries the wire path from
   * `nodeContract.ts` and `init.headers` the allow-listed headers incl. the
   * Cloudflare Access service token; both are optional so a test stub that
   * only reads `body`/`signal` keeps working, and the production adapter
   * (`createNodeRpcFetch`) supplies the URL/headers from them.
   */
  fetch(
    url: string,
    init: {
      body: string;
      signal: AbortSignal;
      path?: string;
      headers?: Record<string, string>;
    },
  ): Promise<RpcResponse>;
  /** Access service-token env for the probe headers (see nodeContract.ts). */
  nodeEnv?: NodeAccessEnv;
  storage: EngineStorage;
  /** KV put, e.g. env.MNR_KV.put('health:snapshot', body). */
  kvPut(key: string, body: string): Promise<void>;
  /** GatewayState DO publish (stub fetch POST /publish). */
  publishGatewayState(snapshot: ProberHealthSnapshot): Promise<void>;
  /** Observability hook: fires only when a reorg bumped the epoch. */
  onEpochBump?(epoch: number, purgeAboveHeight: number): void;
}

interface ProbeResult {
  id: string;
  ok: boolean;
  height: number | null;
  top_block_hash: string | null;
  synchronized: boolean;
  busy_syncing: boolean;
  rtt_ms: number | null;
  last_error: string | null;
}

/**
 * Quorum tip: the highest height at which ≥ QUORUM_MIN_AGREE probed nodes
 * agree on top_block_hash. Returns null when no such group exists (→
 * degraded mode, plan §3.3).
 */
export function computeQuorumTip(results: ProbeResult[]): {
  height: number;
  hash: string;
} | null {
  const groups = new Map<string, number>();
  for (const r of results) {
    if (!r.ok || r.height === null || !r.top_block_hash) continue;
    const key = `${r.height}:${r.top_block_hash}`;
    groups.set(key, (groups.get(key) ?? 0) + 1);
  }
  let best: { height: number; hash: string } | null = null;
  for (const [key, count] of groups) {
    if (count < QUORUM_MIN_AGREE) continue;
    const sep = key.indexOf(":");
    const height = Number(key.slice(0, sep));
    const hash = key.slice(sep + 1);
    if (!best || height > best.height) best = { height, hash };
  }
  return best;
}

/** EMA update: first sample seeds, later samples smooth with alpha 0.3. */
export function updateEma(previous: number | null, sample: number): number {
  return previous === null ? sample : EMA_ALPHA * sample + (1 - EMA_ALPHA) * previous;
}

export class HealthEngine {
  private deps: EngineDeps;

  constructor(deps: EngineDeps) {
    this.deps = deps;
  }

  /** One full probe round. Persists the snapshot to all three sinks. */
  async runRound(): Promise<ProberHealthSnapshot> {
    const { targets, storage } = this.deps;
    const results = await Promise.all(
      targets.map((t) => this.probeNode(t.id, t.url)),
    );

    // EMA latency, persisted across rounds.
    const emas = (await storage.get<Record<string, number>>("ema")) ?? {};
    const nodeSnapshots: ProberNodeHealth[] = results.map((r, i) => {
      let ema: number | null = emas[r.id] ?? null;
      if (r.ok && r.rtt_ms !== null) {
        ema = updateEma(ema, r.rtt_ms);
        emas[r.id] = ema;
      }
      return {
        id: r.id,
        url: targets[i].url,
        healthy: r.ok,
        pruned: targets[i].pruned === true,
        height: r.height ?? 0,
        top_block_hash: r.top_block_hash ?? "",
        on_quorum_tip: false,
        ema_latency_ms: ema ?? 0,
        synchronized: r.synchronized,
        busy_syncing: r.busy_syncing,
        last_error: r.last_error,
      };
    });
    await storage.put("ema", emas);

    // Quorum tip + per-node on-tip flags.
    const quorum = computeQuorumTip(results);
    const degraded = quorum === null;
    for (const n of nodeSnapshots) {
      n.on_quorum_tip =
        !degraded &&
        quorum !== null &&
        n.healthy &&
        n.height === quorum.height &&
        n.top_block_hash === quorum.hash;
    }

    // Reorg detection: a height whose recorded tip hash changed.
    let epoch = (await storage.get<number>("epoch")) ?? 0;
    const storedTipHistory = await storage.get<TipEntry[]>("tip_history");
    const history = new Map<number, string>(storedTipHistory ?? []);
    if (quorum) {
      const recorded = history.get(quorum.height);
      if (recorded !== undefined && recorded !== quorum.hash) {
        // The chain at this height changed → reorg; the plan purges heights
        // > h − d for every changed d in 1..20. One epoch bump with a
        // conservative purge marker covers all of them.
        epoch += 1;
        const purgeAbove = quorum.height - REORG_LOOKBACK;
        this.deps.onEpochBump?.(epoch, purgeAbove);
      }
      history.set(quorum.height, quorum.hash);
    }
    const historyArr = [...history.entries()]
      .sort((a, b) => b[0] - a[0])
      .slice(0, TIP_HISTORY_DEPTH);
    await storage.put("tip_history", historyArr);
    await storage.put("epoch", epoch);

    const snapshot: ProberHealthSnapshot = {
      version: SNAPSHOT_VERSION,
      generated_at: this.deps.now(),
      epoch,
      degraded,
      quorum_tip: quorum ? quorum.height : null,
      quorum_tip_hash: quorum ? quorum.hash : null,
      nodes: nodeSnapshots,
    };

    // Fan out to the sinks. A KV/GatewayState failure must not kill the
    // alarm loop; DO storage is the source of truth and is written first.
    await storage.put("snapshot", snapshot);
    const sinkResults = await Promise.allSettled([
      this.deps.kvPut(SNAPSHOT_KV_KEY, JSON.stringify(snapshot)),
      this.deps.publishGatewayState(snapshot),
    ]);
    for (const s of sinkResults) {
      if (s.status === "rejected") {
        console.error("[health] snapshot sink write failed:", String(s.reason));
      }
    }
    return snapshot;
  }

  /** Alarm handler: run a round, then always re-arm (plan §3.5). */
  async onAlarm(): Promise<ProberHealthSnapshot> {
    try {
      return await this.runRound();
    } finally {
      await this.scheduleNext();
    }
  }

  /**
   * Cron Trigger handler (every 1 min): only re-arm if the alarm died.
   * Returns true when it re-armed.
   */
  async onScheduled(): Promise<boolean> {
    const pending = await this.deps.storage.getAlarm();
    if (pending !== null && pending > this.deps.now()) return false;
    await this.scheduleNext();
    return true;
  }

  private async scheduleNext(): Promise<void> {
    await this.deps.storage.setAlarm(this.deps.now() + PROBE_INTERVAL_MS);
  }

  private async probeNode(id: string, url: string): Promise<ProbeResult> {
    const failed = (last_error: string): ProbeResult => ({
      id,
      ok: false,
      height: null,
      top_block_hash: null,
      synchronized: false,
      busy_syncing: false,
      rtt_ms: null,
      last_error,
    });
    const t0 = this.deps.now();
    // One node RPC contract for the whole probe round: same wire path
    // (`/json_rpc`) and same Access service-token headers the request path in
    // dispatch.ts sends, so the tunnel does not 403/404 the probes.
    //
    // EACH RPC call gets its own independent PROBE_TIMEOUT_MS budget (a
    // fresh AbortController + timer per call, cleared when that call
    // settles): a slow get_info must not eat into get_last_block_header's
    // budget. The pair is still bounded at 2 × PROBE_TIMEOUT_MS per node.
    const rpcCall = async (body: string): Promise<RpcResponse> => {
      const ctrl = new AbortController();
      const timer = setTimeout(() => ctrl.abort(), PROBE_TIMEOUT_MS);
      try {
        return await this.deps.fetch(url, {
          body,
          signal: ctrl.signal,
          path: NODE_JSON_RPC_PATH,
          headers: nodeRpcHeaders(this.deps.nodeEnv),
        });
      } catch (err) {
        // Normalise an abort-induced rejection (real fetch rejects on
        // AbortSignal) into the sentinel so the caller can name it.
        if (ctrl.signal.aborted) throw PROBE_TIMEOUT_SENTINEL;
        throw err;
      } finally {
        clearTimeout(timer);
      }
    };
    try {
      const infoRes = await rpcCall(
        JSON.stringify({
          jsonrpc: "2.0",
          id: "0",
          method: "get_info",
          params: { cx: "healthprober" },
        }),
      );
      // Any non-2xx (403 from the Access app, 404 from a node-agent-only
      // ingress, 5xx from monerod) is a probe failure with the status named —
      // never an unhandled rejection that would kill the alarm round.
      if (!isSuccess(infoRes.status)) return failed(`get_info http ${infoRes.status}`);
      const info = (await infoRes.json()) as {
        result?: {
          height?: number;
          status?: string;
          synchronized?: boolean;
          busy_syncing?: boolean;
        };
        error?: unknown;
      };
      if (info.error || !info.result || typeof info.result.height !== "number") {
        return failed("get_info rpc error");
      }
      const headerRes = await rpcCall(
        JSON.stringify({
          jsonrpc: "2.0",
          id: "1",
          method: "get_last_block_header",
          params: {},
        }),
      );
      if (!isSuccess(headerRes.status)) {
        return failed(`get_last_block_header http ${headerRes.status}`);
      }
      const header = (await headerRes.json()) as {
        result?: { status?: string; block_header?: { hash?: string; height?: number } };
        error?: unknown;
      };
      if (header.error || !header.result?.block_header?.hash) {
        return failed("get_last_block_header rpc error");
      }
      const rtt = this.deps.now() - t0;
      return {
        id,
        ok: true,
        height: info.result.height,
        top_block_hash: header.result.block_header.hash,
        synchronized: info.result.synchronized === true,
        busy_syncing: info.result.busy_syncing === true,
        rtt_ms: rtt,
        last_error: null,
      };
    } catch (err) {
      if (err === PROBE_TIMEOUT_SENTINEL) {
        return failed(`probe timeout after ${PROBE_TIMEOUT_MS}ms`);
      }
      return failed(String(err));
    }
  }
}