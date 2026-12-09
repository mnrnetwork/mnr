/**
 * HealthProber Durable Object — Stage 1 plan §3.5.
 *
 * One DO, one alarm loop: every 10 s the alarm handler runs a probe round
 * (engine.onAlarm → runRound → re-arm). A 1-minute Cron Trigger on the
 * Worker entry only re-arms the alarm if it ever died: the Worker's
 * `scheduled()` calls `rearmFromCron(env)` which POSTs /rearm to this DO;
 * the DO then sets an alarm only if none is pending.
 *
 * Binding contract (matches the peer-owned Env in src/types.ts):
 *   - durable_object  HEALTH_PROBER → class HealthProber (singleton, id
 *     `global`; the Worker only re-arms it from cron)
 *   - durable_object  HEALTH_STATE  → class GatewayState (singleton, id
 *     `gateway-state`; dispatch.ts readDoSnapshot fetches /snapshot)
 *   - kv_namespaces   MNR_KV        (snapshot under key `health:snapshot`)
 *   - vars            NODE_A_URL / NODE_B_URL / NODE_C_URL, NODE_PRUNED_IDS
 */

import { DurableObject } from "cloudflare:workers";

import type { Env } from "../types";
import { KV_KEYS } from "../types";
import { createNodeRpcFetch } from "../nodeContract";

import {
  type EngineDeps,
  HealthEngine,
  type HealthTarget,
  SNAPSHOT_KV_KEY,
} from "./health/engine";
import type { HealthSnapshot } from "./health/types";

/** Stable id of the singleton GatewayState DO (dispatch.ts uses the same). */
export const GATEWAY_STATE_ID = "gateway-state";
/** Stable id of the singleton HealthProber DO. */
export const HEALTH_PROBER_ID = "global";

/** Env slice the prober needs; the gateway adds its own bindings. */
export interface HealthEnv extends Env {
  MNR_KV: KVNamespace;
  HEALTH_STATE: DurableObjectNamespace;
  HEALTH_PROBER: DurableObjectNamespace;
  NODE_A_URL: string;
  NODE_B_URL: string;
  NODE_C_URL: string;
  /** Comma-separated pruned node ids (default: "c"). */
  NODE_PRUNED_IDS?: string;
}

export function parseTargets(env: HealthEnv): HealthTarget[] {
  const prunedIds = new Set(
    (env.NODE_PRUNED_IDS ?? "c").split(",").map((s) => s.trim()).filter(Boolean),
  );
  const ids: Array<[string, string]> = [
    ["a", env.NODE_A_URL],
    ["b", env.NODE_B_URL],
    ["c", env.NODE_C_URL],
  ];
  const targets: HealthTarget[] = [];
  for (const [id, url] of ids) {
    if (typeof url === "string" && url.length > 0) {
      targets.push({ id, url, pruned: prunedIds.has(id) });
    }
  }
  return targets;
}

export class HealthProber extends DurableObject {
  private engine: HealthEngine;

  constructor(ctx: DurableObjectState, env: HealthEnv) {
    super(ctx, env);
    const deps: EngineDeps = {
      targets: parseTargets(env),
      now: () => Date.now(),
      // Node RPC contract shared with dispatch.ts (nodeContract.ts): POST to
      // the node's /json_rpc with the Cloudflare Access service-token headers,
      // or the tunnel's Access application rejects every probe (403).
      fetch: createNodeRpcFetch({
        ACCESS_CLIENT_ID: env.ACCESS_CLIENT_ID,
        ACCESS_CLIENT_SECRET: env.ACCESS_CLIENT_SECRET,
      }),
      nodeEnv: {
        ACCESS_CLIENT_ID: env.ACCESS_CLIENT_ID,
        ACCESS_CLIENT_SECRET: env.ACCESS_CLIENT_SECRET,
      },
      // DurableObjectStorage structurally satisfies EngineStorage
      // (get/put/getAlarm/setAlarm), so DO state is the source of truth.
      storage: ctx.storage,
      kvPut: (key, body) => env.MNR_KV.put(key, body),
      publishGatewayState: async (snapshot) => {
        const res = await env.HEALTH_STATE.get(
          env.HEALTH_STATE.idFromName(GATEWAY_STATE_ID),
        ).fetch(
          new Request("https://health-state/publish", {
            method: "POST",
            body: JSON.stringify(snapshot),
          }),
        );
        if (!res.ok) {
          throw new Error(`GatewayState publish failed: ${res.status}`);
        }
      },
      onEpochBump: (epoch, purgeAboveHeight) => {
        // Aggregate error-path log only (logging policy §3.6: no request
        // logs, no tokens). The Worker picks the new epoch up from the next
        // snapshot it reads (dispatch → cache key prefix).
        console.error(
          `[health] reorg detected: cache epoch bumped to ${epoch}, ` +
            `purge IMMUTABLE cache above height ${purgeAboveHeight}`,
        );
      },
    };
    this.engine = new HealthEngine(deps);
  }

  /** DO alarm: run one probe round, then always re-arm (+10 s). */
  async alarm(): Promise<void> {
    await this.engine.onAlarm();
  }

  /**
   * Internal RPC surface (never public):
   *   POST /rearm    — cron guard: set an alarm only if none is pending
   *   GET  /snapshot — last snapshot from DO state (debugging / drills)
   */
  async fetch(req: Request): Promise<Response> {
    const url = new URL(req.url);
    if (req.method === "POST" && url.pathname === "/rearm") {
      const rearmed = await this.engine.onScheduled();
      return Response.json({ rearmed, kv_key: SNAPSHOT_KV_KEY });
    }
    if (req.method === "GET" && url.pathname === "/snapshot") {
      const snap = await this.ctx.storage.get<HealthSnapshot>("snapshot");
      if (!snap) return new Response(null, { status: 404 });
      return Response.json(snap);
    }
    return new Response(null, { status: 404 });
  }
}

/**
 * Called by the Worker entry's `scheduled(controller, env)` (1-minute cron).
 * Re-arms the HealthProber alarm only if it died. This is the ONLY cron
 * behaviour — probes are never cron-driven (Cloudflare's 60 s cron floor is
 * why the alarm loop exists at all, plan §0).
 */
export async function rearmFromCron(env: HealthEnv): Promise<void> {
  if (!env.HEALTH_PROBER) {
    throw new Error("HEALTH_PROBER binding missing from env");
  }
  await env.HEALTH_PROBER.get(env.HEALTH_PROBER.idFromName(HEALTH_PROBER_ID)).fetch(
    new Request("https://health-prober/rearm", { method: "POST" }),
  );
}