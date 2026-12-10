import {
  CONFIRMATIONS_REQUIRED,
  CREATED_SLACK_SECS,
  MONTH_SECS,
  PRICE_USD_PER_MONTH,
  QUOTE_LOCK_SECS,
  TOKEN_WINDOW_SECS,
  UNDERPAYMENT_TOLERANCE_DEN,
  UNDERPAYMENT_TOLERANCE_NUM,
} from "./config.ts";
import {
  MemoryBillingStore,
  type BillingStore,
} from "./store.ts";
import { amountAtomicFor, FixedPriceFeed, type PriceFeed } from "./pricing.ts";
import { MockProvisioner, type TenantProvisioner } from "./provisioning.ts";
import { MockWalletRpc, type WalletAdapter } from "./wallet.ts";
import { deriveToken, newId, sha256Hex } from "./util.ts";
import type { Invoice, ProvisionInput, Tenant } from "./types.ts";

export class PriceUnavailableError extends Error {
  constructor() {
    super("price unavailable");
    this.name = "PriceUnavailableError";
  }
}

export class InvoiceRequestError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "InvoiceRequestError";
  }
}

export interface InvoiceServiceDeps {
  store: BillingStore;
  wallet: WalletAdapter;
  provisioner: TenantProvisioner;
  priceFeed: PriceFeed;
  /** Injected clock: unix seconds. */
  now: () => number;
  /** 32-byte secret for token derivation (loadOrCreateSecret in prod). */
  secret: Uint8Array;
  /** Free-tier validity window in seconds; the plan time-boxes Free by
   *  quota (Ops §3.1), this is the recorded ceiling. */
  freeTierTtlSecs?: number;
  rpcBaseUrl?: string;
}

/** The invoice lifecycle engine (plan §5). Pure logic over injected
 *  deps; runWatcherPass() is one pass of the wallet watcher. */
export class InvoiceService {
  private readonly store: BillingStore;
  private readonly wallet: WalletAdapter;
  private readonly provisioner: TenantProvisioner;
  private readonly priceFeed: PriceFeed;
  private readonly now: () => number;
  private readonly secret: Uint8Array;
  private readonly freeTierTtlSecs: number;

  constructor(deps: InvoiceServiceDeps) {
    this.store = deps.store;
    this.wallet = deps.wallet;
    this.provisioner = deps.provisioner;
    this.priceFeed = deps.priceFeed;
    this.now = deps.now;
    this.secret = deps.secret;
    this.freeTierTtlSecs = deps.freeTierTtlSecs ?? MONTH_SECS;
  }

  // ── free tier ─────────────────────────────────────────────────────────

  /** Free tier is provisioned instantly, without an invoice (§5). */
  async provisionFree(): Promise<{ tenant: Tenant; token: string; rpcUrl: string; validUntil: number }> {
    const now = this.now();
    const { address, index } = await this.wallet.createSubaddress("mnr-free");
    const tenantId = "t_free_" + newId(6);
    const token = deriveToken(this.secret, tenantId);
    const tokenHash = sha256Hex(token);
    const validUntil = now + this.freeTierTtlSecs;
    const tenant: Tenant = {
      id: tenantId,
      tokenHash,
      tier: "free",
      validUntil,
      status: "active",
      subaddress: address,
      subaddrIndex: index,
      createdAt: now,
      updatedAt: now,
    };
    this.store.insertTenant(tenant);
    const input: ProvisionInput = {
      tenantId,
      tokenHash,
      tier: "free",
      months: 1,
      validUntil,
      renew: false,
      rawToken: token,
    };
    const result = await this.provisioner.provision(input);
    return { tenant, token, rpcUrl: result.rpcUrl, validUntil };
  }

  // ── invoices ───────────────────────────────────────────────────────────

  async createInvoice(opts: {
    months?: number;
    /** Token hash of the tenant being renewed (§5 renewals). */
    renewTokenHash?: string;
  }): Promise<Invoice> {
    const months = opts.months ?? 1;
    if (!Number.isInteger(months) || months < 1 || months > 120) {
      throw new InvoiceRequestError("months must be an integer in 1..120");
    }
    let renewOf: string | undefined;
    let renewTenant: Tenant | undefined;
    if (opts.renewTokenHash) {
      renewTenant = this.store.getTenantByTokenHash(opts.renewTokenHash);
      if (!renewTenant) throw new InvoiceRequestError("unknown token");
      if (renewTenant.tier !== "pro") {
        // A Free token has nothing to extend (§5). A suspended Pro token
        // can be renewed back to life; an expired one is exactly what
        // renewal is for.
        throw new InvoiceRequestError("token cannot be renewed");
      }
      if (this.store.hasOpenInvoiceForTenant(renewTenant.id)) {
        throw new InvoiceRequestError("a renewal is already open for this token");
      }
      renewOf = renewTenant.id;
    }
    const rate = this.priceFeed.currentRateUsdPerXmr();
    if (rate == null || !Number.isFinite(rate) || rate <= 0) {
      throw new PriceUnavailableError();
    }
    const amount = amountAtomicFor(months, rate);
    const now = this.now();
    // Renewals reuse the tenant's persistent subaddress (§5); purchases
    // get a fresh subaddress, one per invoice.
    let address: string;
    let subaddrIndex: number;
    if (renewTenant?.subaddress != null && renewTenant.subaddrIndex != null) {
      address = renewTenant.subaddress;
      subaddrIndex = renewTenant.subaddrIndex;
    } else {
      const created = await this.wallet.createSubaddress(renewOf ? "mnr-renew" : "mnr-pro");
      address = created.address;
      subaddrIndex = created.index;
    }
    const inv: Invoice = {
      id: "inv_" + newId(9),
      tier: "pro",
      months,
      renewOf,
      status: "pending",
      address,
      subaddrIndex,
      amountAtomic: amount,
      receivedAtomic: 0n,
      seenAtomic: 0n,
      confirmations: 0,
      createdAt: now,
      // §5: price locked for 30 minutes; the quote lock is the lifetime.
      quoteLockedUntil: now + QUOTE_LOCK_SECS,
      expiresAt: now + QUOTE_LOCK_SECS,
      rateUsdPerXmr: rate,
      priceUsd: PRICE_USD_PER_MONTH * months,
      provisioned: false,
    };
    this.store.insertInvoice(inv);
    return inv;
  }

  /** One pass of the watcher: expire stale quotes, then reconcile every
   *  open invoice against the wallet. Wallet errors fail closed — an
   *  invoice is never marked paid on an error. */
  async runWatcherPass(): Promise<{ expired: number; activated: string[] }> {
    const now = this.now();
    const expired = this.store.expireQuotes(now);
    const activated: string[] = [];
    for (const inv of this.store.openInvoices()) {
      try {
        const transfers = await this.wallet.getTransfers(inv.subaddrIndex);
        const relevant = transfers.filter(
          (t) => t.timestamp >= inv.createdAt - CREATED_SLACK_SECS,
        );
        let seen = 0n;
        let confirmed = 0n;
        for (const t of relevant) seen += t.amountAtomic;
        for (const t of relevant) {
          if (t.confirmations >= CONFIRMATIONS_REQUIRED) confirmed += t.amountAtomic;
        }
        const covering = coveringConfirmations(relevant, inv.amountAtomic);
        this.store.updateInvoiceProgress(
          inv.id,
          confirmed,
          seen,
          covering ?? 0,
        );
        if (covering != null) {
          // Amount reached at the required depth: activate. Underpayment
          // <2% is accepted in the branch below; exact/over is covering.
          await this.activate(inv, now);
          activated.push(inv.id);
        } else if (isUnderpaymentAccepted(confirmed, inv.amountAtomic)) {
          await this.activate(inv, now);
          activated.push(inv.id);
        }
      } catch {
        // Wallet unreachable: leave the invoice exactly as it was and
        // retry on the next pass. Never mark paid on an error.
        continue;
      }
    }
    return { expired, activated };
  }

  private async activate(inv: Invoice, now: number): Promise<void> {
    const months = inv.months;
    let tenant: Tenant;
    let token: string | undefined;
    let validUntil: number;
    let renew: boolean;
    if (inv.renewOf) {
      const prev = this.store.getTenant(inv.renewOf);
      if (!prev) {
        this.store.setProvisionError(inv.id, "renewal target tenant vanished");
        return;
      }
      // §5: valid_until = max(valid_until, now) + months.
      const base = prev.validUntil != null && prev.validUntil > now ? prev.validUntil : now;
      validUntil = base + MONTH_SECS * months;
      tenant = {
        ...prev,
        validUntil,
        status: "active",
        updatedAt: now,
      };
      renew = true;
    } else {
      validUntil = now + MONTH_SECS * months;
      token = deriveToken(this.secret, inv.id);
      tenant = {
        id: "t_pro_" + newId(6),
        tokenHash: sha256Hex(token),
        tier: "pro",
        validUntil,
        status: "active",
        // The invoice's subaddress becomes the tenant's persistent one,
        // so later renewals reuse it (§5).
        subaddress: inv.address,
        subaddrIndex: inv.subaddrIndex,
        createdAt: now,
        updatedAt: now,
      };
      renew = false;
    }
    const input: ProvisionInput = {
      tenantId: tenant.id,
      tokenHash: tenant.tokenHash,
      tier: tenant.tier,
      months,
      validUntil,
      renew,
      // Purchases: the derived raw token makes the returned rpc_url
      // directly usable. Renewals reuse the client's existing token.
      rawToken: token,
    };
    try {
      const result = await this.provisioner.provision(input);
      if (renew) {
        this.store.setTenantValidUntil(tenant.id, validUntil, now);
      } else {
        this.store.insertTenant(tenant);
      }
      this.store.markPaid(inv.id, now);
      this.store.setProvisioned(inv.id, result.rpcUrl);
    } catch (err) {
      // Fail closed: stay pending, retry provisioning on the next pass.
      this.store.setProvisionError(inv.id, String(err));
    }
  }

  /** Read one invoice (public accessor for the API facade). */
  getInvoice(id: string): Invoice | undefined {
    return this.store.getInvoice(id);
  }

  /** Store + wallet handles for the XMR402 receipt verifier. */
  receiptDeps(): { store: BillingStore; wallet: WalletAdapter } {
    return { store: this.store, wallet: this.wallet };
  }

  /** Health telemetry for GET /healthz (aggregate counts only, no tenant data). */
  priceAvailable(): boolean {
    const rate = this.priceFeed.currentRateUsdPerXmr();
    return rate != null && Number.isFinite(rate) && rate > 0;
  }

  openInvoiceCount(): number {
    return this.store.openInvoices().length;
  }

  /** The raw token for a paid invoice, shown only within TOKEN_WINDOW_SECS
   *  after payment (spec/storefront.md); recomputed from the id, never
   *  stored raw. */
  tokenForInvoice(inv: Invoice, now: number): string | undefined {
    if (inv.status !== "paid" || inv.renewOf || inv.paidAt == null) return undefined;
    if (now > inv.paidAt + TOKEN_WINDOW_SECS) return undefined;
    return deriveToken(this.secret, inv.id);
  }
}

/**
 * Underpayment acceptance (§5): an underpayment strictly below 2% is
 * accepted. Compared with exact integer arithmetic — no float rounding:
 *   (amount - received) / amount < 2/100
 * Over- and exact payments are trivially accepted (shortfall ≤ 0).
 */
export function isUnderpaymentAccepted(received: bigint, amount: bigint): boolean {
  if (received >= amount) return true;
  const shortfall = amount - received;
  return shortfall * UNDERPAYMENT_TOLERANCE_DEN < amount * UNDERPAYMENT_TOLERANCE_NUM;
}

/**
 * The confirmations that matter for the payment that completes the amount:
 * among confirmed (≥10) transfers in arrival order, the minimum depth of
 * the youngest transfer whose prefix reaches the amount. Returns null when
 * the confirmed sum does not reach the amount.
 */
export function coveringConfirmations(
  transfers: Array<{ amountAtomic: bigint; confirmations: number; timestamp: number }>,
  amount: bigint,
): number | null {
  const sorted = [...transfers].sort((a, b) => a.timestamp - b.timestamp);
  let sum = 0n;
  let minConf: number | null = null;
  for (const t of sorted) {
    if (t.confirmations < CONFIRMATIONS_REQUIRED) continue;
    sum += t.amountAtomic;
    minConf = minConf == null ? t.confirmations : Math.min(minConf, t.confirmations);
    if (sum >= amount) return minConf;
  }
  return null;
}

/** Convenience: wire a service with an in-memory store, mock wallet and
 *  mock provisioner — the local-fixture composition used by the tests. */
export function localFixtureService(opts: {
  now: () => number;
  rate?: number | null;
  secret?: Uint8Array;
}): {
  service: InvoiceService;
  store: MemoryBillingStore;
  wallet: MockWalletRpc;
  provisioner: MockProvisioner;
  feed: FixedPriceFeed;
} {
  const store = new MemoryBillingStore();
  const wallet = new MockWalletRpc();
  const provisioner = new MockProvisioner();
  const feed = new FixedPriceFeed(opts.rate === undefined ? 150 : opts.rate);
  const service = new InvoiceService({
    store,
    wallet,
    provisioner,
    priceFeed: feed,
    now: opts.now,
    secret: opts.secret ?? new Uint8Array(32).fill(7),
  });
  return { service, store, wallet, provisioner, feed };
}