import { DatabaseSync } from "node:sqlite";
import type { Invoice, Tenant } from "./types.ts";

/**
 * Persistence for invoices and tenants (plan §5: Postgres or SQLite).
 * The interface is transport-free so the same contract tests run against
 * the in-memory and the node:sqlite implementations; a Postgres adapter
 * slots in later without touching the lifecycle engine.
 *
 * bigint amounts are stored as decimal strings in SQLite.
 */
export interface BillingStore {
  insertInvoice(inv: Invoice): void;
  getInvoice(id: string): Invoice | undefined;
  /** All invoices not yet paid or expired. */
  openInvoices(): Invoice[];
  updateInvoiceProgress(
    id: string,
    receivedAtomic: bigint,
    seenAtomic: bigint,
    confirmations: number,
  ): void;
  markPaid(id: string, now: number): void;
  markExpired(id: string, now: number, reason: string): void;
  setProvisioned(id: string, rpcUrl: string): void;
  setProvisionError(id: string, message: string): void;
  /** Expire every pending invoice whose quote lock has elapsed; returns
   *  the number expired. */
  expireQuotes(now: number): number;

  insertTenant(t: Tenant): void;
  getTenant(id: string): Tenant | undefined;
  getTenantByTokenHash(tokenHash: string): Tenant | undefined;
  setTenantValidUntil(id: string, validUntil: number, now: number): void;
  setTenantStatus(id: string, status: Tenant["status"]): void;
  /** true if a pending invoice already exists for this tenant. */
  hasOpenInvoiceForTenant(tenantId: string): boolean;
}

function toRow(inv: Invoice) {
  return {
    id: inv.id,
    tier: inv.tier,
    months: inv.months,
    renew_of: inv.renewOf ?? null,
    status: inv.status,
    address: inv.address,
    subaddr_index: inv.subaddrIndex,
    amount_atomic: inv.amountAtomic.toString(),
    received_atomic: inv.receivedAtomic.toString(),
    seen_atomic: inv.seenAtomic.toString(),
    confirmations: inv.confirmations,
    created_at: inv.createdAt,
    quote_locked_until: inv.quoteLockedUntil,
    expires_at: inv.expiresAt,
    rate_usd_per_xmr: inv.rateUsdPerXmr ?? null,
    price_usd: inv.priceUsd ?? null,
    paid_at: inv.paidAt ?? null,
    provisioned: inv.provisioned ? 1 : 0,
    provision_error: inv.provisionError ?? null,
    expire_reason: inv.expireReason ?? null,
  };
}

function fromRow(r: Record<string, unknown>): Invoice {
  return {
    id: String(r.id),
    tier: r.tier as Invoice["tier"],
    months: Number(r.months),
    renewOf: r.renew_of == null ? undefined : String(r.renew_of),
    status: r.status as Invoice["status"],
    address: String(r.address),
    subaddrIndex: Number(r.subaddr_index),
    amountAtomic: BigInt(String(r.amount_atomic)),
    receivedAtomic: BigInt(String(r.received_atomic)),
    seenAtomic: BigInt(String(r.seen_atomic)),
    confirmations: Number(r.confirmations),
    createdAt: Number(r.created_at),
    quoteLockedUntil: Number(r.quote_locked_until),
    expiresAt: Number(r.expires_at),
    rateUsdPerXmr: r.rate_usd_per_xmr == null ? undefined : Number(r.rate_usd_per_xmr),
    priceUsd: r.price_usd == null ? undefined : Number(r.price_usd),
    paidAt: r.paid_at == null ? undefined : Number(r.paid_at),
    provisioned: Number(r.provisioned) === 1,
    provisionError: r.provision_error == null ? undefined : String(r.provision_error),
    expireReason: r.expire_reason == null ? undefined : String(r.expire_reason),
  };
}

/** Pure in-memory store: the reference implementation and test double. */
export class MemoryBillingStore implements BillingStore {
  readonly invoices = new Map<string, Invoice>();
  readonly tenants = new Map<string, Tenant>();

  insertInvoice(inv: Invoice): void {
    this.invoices.set(inv.id, structuredClone(inv));
  }
  getInvoice(id: string): Invoice | undefined {
    const inv = this.invoices.get(id);
    return inv ? structuredClone(inv) : undefined;
  }
  openInvoices(): Invoice[] {
    return [...this.invoices.values()]
      .filter((i) => i.status === "pending")
      .map((i) => structuredClone(i));
  }
  updateInvoiceProgress(id: string, receivedAtomic: bigint, seenAtomic: bigint, confirmations: number): void {
    const inv = this.invoices.get(id);
    if (!inv) return;
    inv.receivedAtomic = receivedAtomic;
    inv.seenAtomic = seenAtomic;
    inv.confirmations = confirmations;
  }
  markPaid(id: string, now: number): void {
    const inv = this.invoices.get(id);
    if (!inv) return;
    inv.status = "paid";
    inv.paidAt = now;
  }
  markExpired(id: string, _now: number, reason: string): void {
    const inv = this.invoices.get(id);
    if (!inv || inv.status !== "pending") return;
    inv.status = "expired";
    inv.expireReason = reason;
  }
  setProvisioned(id: string, rpcUrl: string): void {
    const inv = this.invoices.get(id);
    if (!inv) return;
    inv.provisioned = true;
    inv.provisionError = undefined;
    void rpcUrl; // stored implicitly via tenant; kept for parity
  }
  setProvisionError(id: string, message: string): void {
    const inv = this.invoices.get(id);
    if (!inv) return;
    inv.provisionError = message;
  }
  expireQuotes(now: number): number {
    let n = 0;
    for (const inv of this.invoices.values()) {
      if (inv.status === "pending" && inv.quoteLockedUntil <= now) {
        inv.status = "expired";
        inv.expireReason = "quote_expired";
        n++;
      }
    }
    return n;
  }
  insertTenant(t: Tenant): void {
    this.tenants.set(t.id, structuredClone(t));
  }
  getTenant(id: string): Tenant | undefined {
    const t = this.tenants.get(id);
    return t ? structuredClone(t) : undefined;
  }
  getTenantByTokenHash(tokenHash: string): Tenant | undefined {
    for (const t of this.tenants.values()) if (t.tokenHash === tokenHash) return structuredClone(t);
    return undefined;
  }
  setTenantValidUntil(id: string, validUntil: number, now: number): void {
    const t = this.tenants.get(id);
    if (!t) return;
    t.validUntil = validUntil;
    t.updatedAt = now;
  }
  setTenantStatus(id: string, status: Tenant["status"]): void {
    const t = this.tenants.get(id);
    if (!t) return;
    t.status = status;
  }
  hasOpenInvoiceForTenant(tenantId: string): boolean {
    for (const inv of this.invoices.values()) {
      if (inv.status === "pending" && inv.renewOf === tenantId) return true;
    }
    return false;
  }
}

const SCHEMA = `
CREATE TABLE IF NOT EXISTS invoices (
  id TEXT PRIMARY KEY,
  tier TEXT NOT NULL,
  months INTEGER NOT NULL,
  renew_of TEXT,
  status TEXT NOT NULL,
  address TEXT NOT NULL,
  subaddr_index INTEGER NOT NULL,
  amount_atomic TEXT NOT NULL,
  received_atomic TEXT NOT NULL,
  seen_atomic TEXT NOT NULL,
  confirmations INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  quote_locked_until INTEGER NOT NULL,
  expires_at INTEGER NOT NULL,
  rate_usd_per_xmr REAL,
  price_usd REAL,
  paid_at INTEGER,
  provisioned INTEGER NOT NULL DEFAULT 0,
  provision_error TEXT,
  expire_reason TEXT
);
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
CREATE INDEX IF NOT EXISTS idx_invoices_status ON invoices(status);
CREATE INDEX IF NOT EXISTS idx_tenants_hash ON tenants(token_hash);
`;

/** SQLite store on node:sqlite (built into Node ≥22). Zero dependencies. */
export class SqliteBillingStore implements BillingStore {
  private db: DatabaseSync;

  constructor(pathOrDb: string | DatabaseSync) {
    this.db = typeof pathOrDb === "string" ? new DatabaseSync(pathOrDb) : pathOrDb;
    this.db.exec(SCHEMA);
  }

  insertInvoice(inv: Invoice): void {
    const r = toRow(inv);
    this.db
      .prepare(
        `INSERT INTO invoices (id,tier,months,renew_of,status,address,subaddr_index,amount_atomic,
           received_atomic,seen_atomic,confirmations,created_at,quote_locked_until,expires_at,
           rate_usd_per_xmr,price_usd,paid_at,provisioned,provision_error,expire_reason)
         VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
      )
      .run(
        r.id, r.tier, r.months, r.renew_of, r.status, r.address, r.subaddr_index, r.amount_atomic,
        r.received_atomic, r.seen_atomic, r.confirmations, r.created_at, r.quote_locked_until,
        r.expires_at, r.rate_usd_per_xmr, r.price_usd, r.paid_at, r.provisioned, r.provision_error,
        r.expire_reason,
      );
  }

  getInvoice(id: string): Invoice | undefined {
    const row = this.db.prepare("SELECT * FROM invoices WHERE id = ?").get(id) as
      | Record<string, unknown>
      | undefined;
    return row ? fromRow(row) : undefined;
  }

  openInvoices(): Invoice[] {
    const rows = this.db.prepare("SELECT * FROM invoices WHERE status = 'pending'").all() as Array<
      Record<string, unknown>
    >;
    return rows.map(fromRow);
  }

  updateInvoiceProgress(id: string, receivedAtomic: bigint, seenAtomic: bigint, confirmations: number): void {
    this.db
      .prepare("UPDATE invoices SET received_atomic=?, seen_atomic=?, confirmations=? WHERE id=?")
      .run(receivedAtomic.toString(), seenAtomic.toString(), confirmations, id);
  }

  markPaid(id: string, now: number): void {
    this.db.prepare("UPDATE invoices SET status='paid', paid_at=? WHERE id=?").run(now, id);
  }

  markExpired(id: string, _now: number, reason: string): void {
    this.db
      .prepare("UPDATE invoices SET status='expired', expire_reason=? WHERE id=? AND status='pending'")
      .run(reason, id);
  }

  setProvisioned(id: string, _rpcUrl: string): void {
    this.db.prepare("UPDATE invoices SET provisioned=1, provision_error=NULL WHERE id=?").run(id);
  }

  setProvisionError(id: string, message: string): void {
    this.db.prepare("UPDATE invoices SET provision_error=? WHERE id=?").run(message, id);
  }

  expireQuotes(now: number): number {
    const res = this.db
      .prepare(
        "UPDATE invoices SET status='expired', expire_reason='quote_expired' WHERE status='pending' AND quote_locked_until <= ?",
      )
      .run(now);
    return Number(res.changes);
  }

  insertTenant(t: Tenant): void {
    this.db
      .prepare(
        `INSERT INTO tenants (id,token_hash,tier,valid_until,status,subaddress,subaddr_index,created_at,updated_at)
         VALUES (?,?,?,?,?,?,?,?,?)
         ON CONFLICT(id) DO UPDATE SET
           token_hash=excluded.token_hash,
           tier=excluded.tier,
           valid_until=excluded.valid_until,
           status=excluded.status,
           updated_at=excluded.updated_at`,
      )
      .run(
        t.id, t.tokenHash, t.tier, t.validUntil ?? null, t.status, t.subaddress ?? null,
        t.subaddrIndex ?? null, t.createdAt, t.updatedAt,
      );
  }

  getTenant(id: string): Tenant | undefined {
    const row = this.db.prepare("SELECT * FROM tenants WHERE id = ?").get(id) as
      | Record<string, unknown>
      | undefined;
    return row ? fromTenantRow(row) : undefined;
  }

  getTenantByTokenHash(tokenHash: string): Tenant | undefined {
    const row = this.db.prepare("SELECT * FROM tenants WHERE token_hash = ?").get(tokenHash) as
      | Record<string, unknown>
      | undefined;
    return row ? fromTenantRow(row) : undefined;
  }

  setTenantValidUntil(id: string, validUntil: number, now: number): void {
    this.db.prepare("UPDATE tenants SET valid_until=?, updated_at=? WHERE id=?").run(validUntil, now, id);
  }

  setTenantStatus(id: string, status: Tenant["status"]): void {
    this.db.prepare("UPDATE tenants SET status=? WHERE id=?").run(status, id);
  }

  hasOpenInvoiceForTenant(tenantId: string): boolean {
    const row = this.db
      .prepare("SELECT 1 AS x FROM invoices WHERE status='pending' AND renew_of=? LIMIT 1")
      .get(tenantId) as { x: number } | undefined;
    return row !== undefined;
  }

  close(): void {
    this.db.close();
  }
}

function fromTenantRow(r: Record<string, unknown>): Tenant {
  return {
    id: String(r.id),
    tokenHash: String(r.token_hash),
    tier: r.tier as Tenant["tier"],
    validUntil: r.valid_until == null ? undefined : Number(r.valid_until),
    status: r.status as Tenant["status"],
    subaddress: r.subaddress == null ? undefined : String(r.subaddress),
    subaddrIndex: r.subaddr_index == null ? undefined : Number(r.subaddr_index),
    createdAt: Number(r.created_at),
    updatedAt: Number(r.updated_at),
  };
}