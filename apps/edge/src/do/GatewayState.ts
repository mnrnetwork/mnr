/**
 * GatewayState Durable Object — Stage 1 plan §3.4/§3.5.
 *
 * Holds the latest health snapshot with a STRONGLY CONSISTENT read, so the
 * Worker can fall back to it when the KV copy of `health:snapshot` is older
 * than 30 s (KV propagation itself is ≤60 s, plan §3.1). The HealthProber
 * publishes to it after every probe round; the Worker reads:
 *
 *   GET  /snapshot → last published snapshot (404 when none yet)
 *   POST /publish  ← {HealthSnapshot}; rejects unknown versions and
 *                     snapshots older than the stored one (monotonic).
 */

import { DurableObject } from "cloudflare:workers";

import type { HealthSnapshot } from "./health/types";
import { SNAPSHOT_VERSION } from "./health/types";

export class GatewayState extends DurableObject {
  constructor(ctx: DurableObjectState, env: unknown) {
    super(ctx, env as never);
  }

  async fetch(req: Request): Promise<Response> {
    const url = new URL(req.url);

    if (req.method === "POST" && url.pathname === "/publish") {
      let snap: HealthSnapshot;
      try {
        snap = (await req.json()) as HealthSnapshot;
      } catch {
        return json({ ok: false, error: "invalid JSON body" }, 400);
      }
      if (!snap || snap.version !== SNAPSHOT_VERSION) {
        return json({ ok: false, error: "unknown snapshot version" }, 400);
      }
      const existing = await this.ctx.storage.get<HealthSnapshot>("snapshot");
      if (existing && existing.generated_at > snap.generated_at) {
        // Stale publish (e.g. a retried round after eviction): keep newer.
        return json({ ok: true, ignored: "older snapshot" });
      }
      await this.ctx.storage.put("snapshot", snap);
      return json({ ok: true });
    }

    if (req.method === "GET" && url.pathname === "/snapshot") {
      const snap = await this.ctx.storage.get<HealthSnapshot>("snapshot");
      if (!snap) return new Response(null, { status: 404 });
      return Response.json(snap);
    }

    return new Response(null, { status: 404 });
  }
}

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}