#!/usr/bin/env node
/**
 * Stage 0 (relay.db) -> Stage 1 (MNR_KV + TenantDO + billing.sqlite) migration tool.
 *
 * Reads Stage 0's SQLite `tokens` table (`crates/relay/src/store.rs`) in
 * READ-ONLY mode and migrates:
 *   1. Active SHA-256 token hashes -> Cloudflare KV + TenantDO (`/provision`)
 *      followed by a bulk same-colo `/kv/:key` read-back pass with backoff up
 *      to 65 s (covering KV's <=60 s global propagation window).
 *   2. Active tenants AND expired Pro tenants -> Stage 1 `billing.sqlite`
 *      (`--billing-db`), so pre-cutover paying customers can renew via
 *      `POST /v1/invoices {"renew": "<sha256>"}` (Stage 1 mints a fresh
 *      subaddress on its own view-only wallet).
 *
 * Suspended Stage 0 tokens are intentionally NOT migrated so KV and TenantDO
 * can never disagree on status.
 *
 * Security / privacy guarantees:
 *  - Raw tokens are NEVER needed and NEVER exist in `relay.db`.
 *  - Output logs only the 8-char hash prefix (`sha256[:8]`), never full hashes,
 *    credentials, or upstream response bodies.
 *  - Dry-run is the DEFAULT; you must pass `--apply` to write anything.
 *
 * Usage:
 *   # 1. Dry-run (default, zero writes):
 *   node tools/migrate-stage0-tokens.mjs --db /path/to/relay.db
 *
 *   # 2. Apply to Stage 1 edge + billing.sqlite:
 *   CF_API_TOKEN=... CF_ACCOUNT_ID=... CF_KV_NAMESPACE_ID=... \
 *   EDGE_INTERNAL_URL=https://internal.rpc.mnr.network \
 *   EDGE_SERVICE_TOKEN=... \
 *   CF_ACCESS_CLIENT_ID=... CF_ACCESS_CLIENT_SECRET=... \
 *     node tools/migrate-stage0-tokens.mjs \
 *       --db /path/to/relay.db \
 *       --billing-db /var/lib/mnr-billing/billing.sqlite \
 *       --apply
 */

import { DatabaseSync } from "node:sqlite";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const VALID_TIERS = new Set(["free", "pro", "business", "sovereign"]);
const DEFAULT_NULL_VALID_DAYS = 3650; // ~10 years for Stage 0 tokens with valid_until IS NULL

const BILLING_TENANTS_DDL = `
CREATE TABLE IF NOT EXISTS tenants (
  id TEXT PRIMARY KEY,
  token_hash TEXT NOT NULL,
  tier TEXT NOT NULL,
  valid_until INTEGER,
  status TEXT NOT NULL,
  subaddress TEXT,
  subaddr_index INTEGER,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tenants_hash ON tenants(token_hash);
`;

function blobToHex64(val) {
  if (val == null) return null;
  if (val instanceof Uint8Array) {
    if (val.byteLength !== 32) return null;
    return Buffer.from(val.buffer, val.byteOffset, val.byteLength).toString("hex");
  }
  if (typeof val === "string" && /^[0-9a-fA-F]{64}$/.test(val)) {
    return val.toLowerCase();
  }
  return null;
}

/**
 * Inspect Stage 0 `relay.db` (read-only) and build the exact Stage 1 KV,
 * TenantDO, and billing.sqlite migration plan without making any writes.
 */
export function planStage0Migration(dbPath, opts = {}) {
  const nowSecs = opts.nowSecs ?? Math.floor(Date.now() / 1000);
  const nullValidDays = opts.nullValidDays ?? DEFAULT_NULL_VALID_DAYS;
  const nullValidUntilSecs = nowSecs + nullValidDays * 86_400;

  const db = new DatabaseSync(dbPath, { readOnly: true });
  try {
    const rows = db
      .prepare(
        `SELECT id, token_hash, prev_token_hash, prev_grace_until, tier, status, valid_until, created_at
         FROM tokens
         ORDER BY id ASC`,
      )
      .all();

    const primary = [];
    const grace = [];
    const billingTenants = [];
    const skipped = { suspended: 0, expired: 0, invalid: 0 };

    for (const row of rows) {
      const hash = blobToHex64(row.token_hash);
      const tier = typeof row.tier === "string" ? row.tier : "";
      const status = typeof row.status === "string" ? row.status : "";
      if (!hash || !VALID_TIERS.has(tier) || (status !== "active" && status !== "suspended")) {
        skipped.invalid += 1;
        continue;
      }

      // Never migrate suspended rows (keeps KV and TenantDO strictly aligned).
      if (status === "suspended") {
        skipped.suspended += 1;
        continue;
      }

      const tenantId = `s0_${row.id}`;
      const createdAtSecs = Number.isFinite(Number(row.created_at)) ? Math.floor(Number(row.created_at)) : nowSecs;
      const rawValidUntil = row.valid_until == null ? null : Number(row.valid_until);
      if (rawValidUntil !== null && !Number.isFinite(rawValidUntil)) {
        skipped.invalid += 1;
        continue;
      }

      const isExpired = rawValidUntil !== null && rawValidUntil <= nowSecs;
      if (isExpired) {
        skipped.expired += 1;
        // Expired Pro tenants still get a billing.sqlite record so they can
        // renew via POST /v1/invoices {"renew": "<sha256>"}, without being
        // seeded as active in edge KV.
        if (tier === "pro") {
          billingTenants.push({
            id: tenantId,
            token_hash: hash,
            tier,
            valid_until: Math.floor(rawValidUntil),
            status: "active",
            created_at: createdAtSecs,
            updated_at: nowSecs,
            expired_in_stage0: true,
          });
        }
        continue;
      }

      const validUntilSecs = rawValidUntil === null ? nullValidUntilSecs : Math.floor(rawValidUntil);
      const validUntilMs = validUntilSecs * 1000;

      primary.push({
        kvKey: `tok:${hash}`,
        tenant_id: tenantId,
        tier,
        status: "active",
        valid_until: validUntilMs,
        token_hash: hash,
        had_null_valid_until: rawValidUntil === null,
      });

      billingTenants.push({
        id: tenantId,
        token_hash: hash,
        tier,
        valid_until: validUntilSecs,
        status: "active",
        created_at: createdAtSecs,
        updated_at: nowSecs,
        expired_in_stage0: false,
      });

      // Preserve any active 24 h rotation grace window so in-flight wallet rotations survive cutover.
      const prevHash = blobToHex64(row.prev_token_hash);
      const prevGraceSecs = row.prev_grace_until == null ? null : Number(row.prev_grace_until);
      if (prevHash && prevHash !== hash && prevGraceSecs !== null && prevGraceSecs > nowSecs) {
        grace.push({
          kvKey: `tok:${prevHash}`,
          tenant_id: tenantId,
          tier,
          status: "active",
          valid_until: validUntilMs,
          token_hash: prevHash,
          grace_until: Math.floor(prevGraceSecs) * 1000,
        });
      }
    }

    return {
      totalRows: rows.length,
      primary,
      grace,
      billingTenants,
      skipped,
    };
  } finally {
    db.close();
  }
}

/**
 * Upsert migrated tenants into Stage 1 `billing.sqlite` (subaddress left NULL
 * so renewal mints a fresh subaddress on Stage 1's own view-only wallet).
 * Idempotent across re-runs.
 */
export function seedBillingSqlite(plan, billingDbPath) {
  const db = new DatabaseSync(billingDbPath);
  try {
    db.exec(BILLING_TENANTS_DDL);
    const stmt = db.prepare(`
      INSERT INTO tenants (id, token_hash, tier, valid_until, status, subaddress, subaddr_index, created_at, updated_at)
      VALUES (?, ?, ?, ?, ?, NULL, NULL, ?, ?)
      ON CONFLICT(id) DO UPDATE SET
        token_hash = excluded.token_hash,
        tier = excluded.tier,
        valid_until = excluded.valid_until,
        status = excluded.status,
        updated_at = excluded.updated_at
    `);
    let upserted = 0;
    for (const t of plan.billingTenants) {
      stmt.run(t.id, t.token_hash, t.tier, t.valid_until, t.status, t.created_at, t.updated_at);
      upserted += 1;
    }
    return { upserted };
  } finally {
    db.close();
  }
}

function assertOk(res, label) {
  if (res.ok) return;
  // Status-only detail: never echo Cloudflare error bodies (may contain account/namespace IDs).
  throw new Error(`${label} failed (HTTP ${res.status})`);
}

/**
 * Execute a migration plan against Cloudflare KV REST API + Stage 1 edge
 * internal routes (`/provision` and bulk `/kv/:key` same-colo read-back with
 * backoff covering Cloudflare KV's <=60 s global propagation window).
 */
export async function applyStage0Migration(plan, cfg) {
  const fetchImpl = cfg.fetchImpl ?? globalThis.fetch;
  const cfApiBase = (cfg.cfApiBaseUrl ?? "https://api.cloudflare.com").replace(/\/$/, "");
  const edgeBase = cfg.edgeInternalUrl.replace(/\/$/, "");
  const edgeHost = new URL(edgeBase).hostname.toLowerCase();
  const isLocalEdge = edgeHost === "127.0.0.1" || edgeHost === "localhost" || edgeHost === "::1";

  if (!isLocalEdge && !cfg.allowNoCfAccess && (!cfg.cfAccessClientId || !cfg.cfAccessClientSecret)) {
    throw new Error(
      "CF_ACCESS_CLIENT_ID and CF_ACCESS_CLIENT_SECRET are required for non-loopback EDGE_INTERNAL_URL",
    );
  }

  const internalHeaders = (extra = {}) => {
    const h = { Authorization: `Bearer ${cfg.edgeServiceToken}`, ...extra };
    if (cfg.cfAccessClientId && cfg.cfAccessClientSecret) {
      h["CF-Access-Client-Id"] = cfg.cfAccessClientId;
      h["CF-Access-Client-Secret"] = cfg.cfAccessClientSecret;
    }
    return h;
  };

  const kvValueUrl = (key) =>
    `${cfApiBase}/client/v4/accounts/${encodeURIComponent(cfg.cfAccountId)}` +
    `/storage/kv/namespaces/${encodeURIComponent(cfg.cfKvNamespaceId)}` +
    `/values/${encodeURIComponent(key)}`;

  async function writeEntry(entry, callProvision) {
    const record = {
      tenant_id: entry.tenant_id,
      tier: entry.tier,
      status: entry.status,
      valid_until: entry.valid_until,
      token_hash: entry.token_hash,
      ...(entry.grace_until !== undefined ? { grace_until: entry.grace_until } : {}),
    };

    // 1. KV write first (plan §5)
    const putRes = await fetchImpl(kvValueUrl(entry.kvKey), {
      method: "PUT",
      headers: {
        Authorization: `Bearer ${cfg.cfApiToken}`,
        "Content-Type": "text/plain",
      },
      body: JSON.stringify(record),
    });
    assertOk(putRes, `KV put ${entry.tenant_id}`);

    // 2. TenantDO /provision for primary records
    if (callProvision) {
      const provRes = await fetchImpl(`${edgeBase}/provision`, {
        method: "POST",
        headers: internalHeaders({ "Content-Type": "application/json" }),
        body: JSON.stringify({
          tenant_id: entry.tenant_id,
          tier: entry.tier,
          token_hash: entry.token_hash,
          valid_until: entry.valid_until,
        }),
      });
      assertOk(provRes, `TenantDO provision ${entry.tenant_id}`);
    }
  }

  async function verifyEntryReadback(entry) {
    // Exponential backoff across up to ~65 s to accommodate global KV propagation.
    const schedule = cfg.readbackBackoffMs ?? [1000, 2000, 4000, 8000, 15000, 15000, 20000];
    const maxAttempts = schedule.length + 1;
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      const getRes = await fetchImpl(`${edgeBase}/kv/${encodeURIComponent(entry.kvKey)}`, {
        method: "GET",
        headers: internalHeaders(),
      });
      if (getRes.ok) {
        try {
          const seen = JSON.parse(await getRes.text());
          if (
            seen &&
            seen.tenant_id === entry.tenant_id &&
            seen.token_hash === entry.token_hash &&
            seen.valid_until === entry.valid_until
          ) {
            return true;
          }
        } catch {
          /* retry */
        }
      }
      if (attempt < schedule.length && schedule[attempt] > 0) {
        await new Promise((r) => setTimeout(r, schedule[attempt]));
      }
    }
    return false;
  }

  let migratedPrimary = 0;
  let migratedGrace = 0;
  const writtenEntries = [];
  const errors = [];

  // Pass 1: write all KV records + TenantDO provisions first so propagation
  // overlaps across the batch rather than blocking per-row.
  for (const entry of plan.primary) {
    try {
      await writeEntry(entry, true);
      migratedPrimary += 1;
      writtenEntries.push(entry);
    } catch (err) {
      errors.push({ tenant_id: entry.tenant_id, handle: entry.token_hash.slice(0, 8), error: String(err) });
    }
  }

  for (const entry of plan.grace) {
    try {
      await writeEntry(entry, false);
      migratedGrace += 1;
      writtenEntries.push(entry);
    } catch (err) {
      errors.push({ tenant_id: entry.tenant_id, handle: entry.token_hash.slice(0, 8), error: String(err) });
    }
  }

  // Pass 2: bulk same-colo read-back verification (unless skipped)
  let verifiedReadback = 0;
  if (!cfg.skipReadback) {
    for (const entry of writtenEntries) {
      const ok = await verifyEntryReadback(entry);
      if (ok) {
        verifiedReadback += 1;
      } else {
        errors.push({
          tenant_id: entry.tenant_id,
          handle: entry.token_hash.slice(0, 8),
          error: `same-colo read-back did not converge within backoff window`,
        });
      }
    }
  }

  let billingUpserted = 0;
  if (cfg.billingDbPath) {
    billingUpserted = seedBillingSqlite(plan, cfg.billingDbPath).upserted;
  }

  return { migratedPrimary, migratedGrace, verifiedReadback, billingUpserted, errors };
}

function requireEnv(name) {
  const v = process.env[name]?.trim();
  if (!v) throw new Error(`missing required environment variable: ${name}`);
  return v;
}

async function main() {
  const { values } = parseArgs({
    options: {
      db: { type: "string" },
      "billing-db": { type: "string" },
      apply: { type: "boolean", default: false },
      "skip-readback": { type: "boolean", default: false },
      "null-valid-days": { type: "string", default: String(DEFAULT_NULL_VALID_DAYS) },
    },
    strict: true,
  });

  if (!values.db) {
    process.stderr.write(
      "Usage: node tools/migrate-stage0-tokens.mjs --db <path/to/relay.db> [--billing-db <path/to/billing.sqlite>] [--apply] [--skip-readback] [--null-valid-days 3650]\n",
    );
    process.exit(2);
  }

  const nullValidDays = Number(values["null-valid-days"]);
  if (!Number.isFinite(nullValidDays) || nullValidDays <= 0) {
    throw new Error("--null-valid-days must be a positive number");
  }

  const plan = planStage0Migration(values.db, { nullValidDays });

  process.stdout.write(
    `Stage 0 relay.db scan: total=${plan.totalRows}, primary=${plan.primary.length}, grace=${plan.grace.length}, ` +
      `billing_tenants=${plan.billingTenants.length}, skipped(suspended=${plan.skipped.suspended}, expired=${plan.skipped.expired}, invalid=${plan.skipped.invalid})\n`,
  );

  for (const e of plan.primary) {
    const exp = new Date(e.valid_until).toISOString();
    const note = e.had_null_valid_until ? " (was NULL in Stage 0)" : "";
    process.stdout.write(
      `  [primary] ${e.tenant_id} handle=${e.token_hash.slice(0, 8)} tier=${e.tier} valid_until=${exp}${note}\n`,
    );
  }
  for (const e of plan.grace) {
    process.stdout.write(
      `  [grace]   ${e.tenant_id} handle=${e.token_hash.slice(0, 8)} grace_until=${new Date(e.grace_until).toISOString()}\n`,
    );
  }
  for (const b of plan.billingTenants.filter((t) => t.expired_in_stage0)) {
    process.stdout.write(
      `  [billing-renew-only] ${b.id} handle=${b.token_hash.slice(0, 8)} tier=${b.tier} expired_at=${new Date(b.valid_until * 1000).toISOString()}\n`,
    );
  }

  if (!values.apply) {
    process.stdout.write("Dry-run complete (no writes). Re-run with --apply (and --billing-db for renewals) to migrate.\n");
    return;
  }

  const result = await applyStage0Migration(plan, {
    cfApiToken: requireEnv("CF_API_TOKEN"),
    cfAccountId: requireEnv("CF_ACCOUNT_ID"),
    cfKvNamespaceId: requireEnv("CF_KV_NAMESPACE_ID"),
    edgeInternalUrl: requireEnv("EDGE_INTERNAL_URL"),
    edgeServiceToken: requireEnv("EDGE_SERVICE_TOKEN"),
    cfAccessClientId: process.env.CF_ACCESS_CLIENT_ID?.trim() || undefined,
    cfAccessClientSecret: process.env.CF_ACCESS_CLIENT_SECRET?.trim() || undefined,
    allowNoCfAccess: process.env.ALLOW_NO_CF_ACCESS === "1",
    skipReadback: values["skip-readback"],
    billingDbPath: values["billing-db"],
  });

  process.stdout.write(
    `Migration finished: primary=${result.migratedPrimary}/${plan.primary.length}, ` +
      `grace=${result.migratedGrace}/${plan.grace.length}, readback_ok=${result.verifiedReadback}, ` +
      `billing_upserted=${result.billingUpserted}, errors=${result.errors.length}\n`,
  );
  if (result.errors.length > 0) {
    for (const e of result.errors) {
      process.stderr.write(`  ERROR ${e.tenant_id} (${e.handle}): ${e.error}\n`);
    }
    process.exit(1);
  }
}

const isMain =
  typeof process.argv[1] === "string" &&
  import.meta.url === pathToFileURL(process.argv[1]).href;

if (isMain) {
  main().catch((err) => {
    process.stderr.write(`migrate-stage0-tokens failed: ${err instanceof Error ? err.message : String(err)}\n`);
    process.exit(1);
  });
}
