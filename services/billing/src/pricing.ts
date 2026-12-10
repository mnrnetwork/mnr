import { ATOMIC, PRICE_USD_PER_MONTH } from "./config.ts";
import type { Invoice } from "./types.ts";

/**
 * XMR price feed. The production feed (spec/storefront.md / plan §5) is the
 * median of >=3 independent public sources with outlier rejection (>5% from
 * median dropped, >=2 agreeing sources required) and staleness fail-closed
 * (>10 min → null → HTTP 503). The billing engine never re-prices an existing
 * invoice — the quote is locked at creation for QUOTE_LOCK_SECS.
 */
export interface PriceFeed {
  /** USD per 1 XMR, or null when no accepted rate (invoice creation then
   *  answers 503 "price unavailable" rather than mispricing). */
  currentRateUsdPerXmr(): number | null;
}

/** A rate feed returning a fixed rate — the local-fixture implementation. */
export class FixedPriceFeed implements PriceFeed {
  private rate: number | null;
  constructor(rate: number | null) {
    this.rate = rate;
  }
  currentRateUsdPerXmr(): number | null {
    return this.rate;
  }
  set(rate: number | null): void {
    this.rate = rate;
  }
}

export interface PriceSource {
  name: string;
  url: string;
  parse(json: unknown): number | null;
}

function asPositiveNumber(v: unknown): number | null {
  const n = typeof v === "number" ? v : typeof v === "string" ? Number(v) : NaN;
  return Number.isFinite(n) && n > 0 ? n : null;
}

/** Default 3 independent public XMR/USD market feeds. */
export const DEFAULT_PRICE_SOURCES: readonly PriceSource[] = [
  {
    name: "kraken",
    url: "https://api.kraken.com/0/public/Ticker?pair=XMRUSD",
    parse(json: unknown): number | null {
      const result = (json as { result?: Record<string, { c?: unknown[] }> } | null)?.result;
      if (!result || typeof result !== "object") return null;
      const first = result.XXMRZUSD ?? Object.values(result)[0];
      return asPositiveNumber(first?.c?.[0]);
    },
  },
  {
    name: "coingecko",
    url: "https://api.coingecko.com/api/v3/simple/price?ids=monero&vs_currencies=usd",
    parse(json: unknown): number | null {
      return asPositiveNumber((json as { monero?: { usd?: unknown } } | null)?.monero?.usd);
    },
  },
  {
    name: "bitfinex",
    url: "https://api-pub.bitfinex.com/v2/ticker/tXMRUSD",
    parse(json: unknown): number | null {
      if (!Array.isArray(json) || json.length < 7) return null;
      return asPositiveNumber(json[6]);
    },
  },
];

function median(values: readonly number[]): number {
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1 ? sorted[mid]! : (sorted[mid - 1]! + sorted[mid]!) / 2;
}

export interface MultiSourcePriceFeedOptions {
  sources?: readonly PriceSource[];
  fetchImpl?: typeof fetch;
  /** Clock returning Unix seconds. */
  now?: () => number;
  /** Fail closed after this many seconds without an accepted refresh (default 600 = 10 min). */
  maxStaleSecs?: number;
  /** Drop sources deviating more than this fraction from the raw median (default 0.05 = 5%). */
  maxDeviationPct?: number;
  /** Minimum agreeing sources after outlier filtering (default 2). */
  minAgreeing?: number;
  /** Per-source HTTP timeout in ms (default 5000). */
  timeoutMs?: number;
  /** Volatility circuit breaker: reject a refresh that moves >25% from a fresh
   *  previous rate (prevents 2 faulty sources from shifting prices arbitrarily). */
  maxStepChangePct?: number;
}

/**
 * Production multi-source XMR/USD price feed: polls independent public
 * markets, drops >5% outliers, requires >=2 agreeing sources, enforces a
 * volatility circuit breaker against the last fresh rate, and fails closed
 * (returns null → HTTP 503) if no accepted rate was obtained within
 * maxStaleSecs.
 */
export class MultiSourcePriceFeed implements PriceFeed {
  private readonly sources: readonly PriceSource[];
  private readonly fetchImpl: typeof fetch;
  private readonly now: () => number;
  private readonly maxStaleSecs: number;
  private readonly maxDeviationPct: number;
  private readonly minAgreeing: number;
  private readonly timeoutMs: number;
  private readonly maxStepChangePct: number;

  private lastRate: number | null = null;
  private lastUpdatedAt = 0;
  private pendingExtremeRate: number | null = null;

  constructor(opts: MultiSourcePriceFeedOptions = {}) {
    this.sources = opts.sources ?? DEFAULT_PRICE_SOURCES;
    this.fetchImpl = opts.fetchImpl ?? globalThis.fetch;
    this.now = opts.now ?? (() => Math.floor(Date.now() / 1000));
    this.maxStaleSecs = opts.maxStaleSecs ?? 600;
    this.maxDeviationPct = opts.maxDeviationPct ?? 0.05;
    this.minAgreeing = opts.minAgreeing ?? 2;
    this.timeoutMs = opts.timeoutMs ?? 5000;
    this.maxStepChangePct = opts.maxStepChangePct ?? 0.25;
  }

  private async fetchOne(source: PriceSource): Promise<number | null> {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), this.timeoutMs);
    try {
      const res = await this.fetchImpl(source.url, {
        method: "GET",
        headers: { Accept: "application/json", "User-Agent": "mnr-billing/0.1" },
        signal: ctrl.signal,
      });
      if (!res.ok) return null;
      const json: unknown = await res.json();
      return source.parse(json);
    } catch {
      return null;
    } finally {
      clearTimeout(timer);
    }
  }

  /** Fetch all sources, filter outliers, and update cached rate if >=minAgreeing agree. */
  async refresh(): Promise<number | null> {
    const settled = await Promise.all(this.sources.map((s) => this.fetchOne(s)));
    const samples = settled.filter((v): v is number => v !== null && Number.isFinite(v) && v > 0);
    if (samples.length < this.minAgreeing) {
      return this.currentRateUsdPerXmr();
    }
    const rawMedian = median(samples);
    const inliers = samples.filter((v) => Math.abs(v - rawMedian) / rawMedian <= this.maxDeviationPct);
    if (inliers.length < this.minAgreeing) {
      return this.currentRateUsdPerXmr();
    }
    const candidate = median(inliers);
    const prevFresh = this.currentRateUsdPerXmr();
    if (prevFresh !== null && Math.abs(candidate - prevFresh) / prevFresh > this.maxStepChangePct) {
      // Volatility circuit breaker: require two consecutive agreeing refreshes
      // before accepting a >25% move, blocking single-tick spikes while
      // allowing genuine large market moves to recover cleanly.
      if (
        this.pendingExtremeRate !== null &&
        Math.abs(candidate - this.pendingExtremeRate) / this.pendingExtremeRate <= this.maxDeviationPct
      ) {
        this.pendingExtremeRate = null;
        this.lastRate = candidate;
        this.lastUpdatedAt = this.now();
        return this.lastRate;
      }
      this.pendingExtremeRate = candidate;
      return prevFresh;
    }
    this.pendingExtremeRate = null;
    this.lastRate = candidate;
    this.lastUpdatedAt = this.now();
    return this.lastRate;
  }

  currentRateUsdPerXmr(): number | null {
    if (this.lastRate === null) return null;
    if (this.now() - this.lastUpdatedAt > this.maxStaleSecs) return null;
    return this.lastRate;
  }
}

/** amount_atomic = ceil($9 × months ÷ rate), rounded UP to the next
 *  atomic unit (0.0001 XMR granularity is coarser than atomic; rounding
 *  up here is the conservative direction for the operator). */
export function amountAtomicFor(months: number, rateUsdPerXmr: number): bigint {
  const usd = PRICE_USD_PER_MONTH * months;
  const xmr = usd / rateUsdPerXmr;
  const atomicFloat = xmr * Number(ATOMIC);
  return BigInt(Math.ceil(atomicFloat));
}

/** The quote is locked for QUOTE_LOCK_SECS from creation; once elapsed the
 *  invoice expires unpaid and a new invoice quotes the current rate. */
export function quoteExpired(inv: Invoice, now: number): boolean {
  return now >= inv.quoteLockedUntil;
}
