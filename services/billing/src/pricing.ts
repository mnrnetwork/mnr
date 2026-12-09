import { ATOMIC, PRICE_USD_PER_MONTH } from "./config.ts";
import type { Invoice } from "./types.ts";

/**
 * XMR price feed. The production feed (spec/storefront.md) is the median of
 * independent public sources with outlier and volatility guards; the
 * billing engine only needs "the current rate, or null when unavailable"
 * and never re-prices an existing invoice — the quote is locked at
 * creation for QUOTE_LOCK_SECS (plan §5).
 */
export interface PriceFeed {
  /** USD per 1 XMR, or null when no accepted rate (invoice creation then
   *  answers 503 "price unavailable" rather than mispricing). */
  currentRateUsdPerXmr(): number | null;
}

/** A rate feed returning a fixed rate — the local-fixture implementation. */
export class FixedPriceFeed implements PriceFeed {
  constructor(private rate: number | null) {}
  currentRateUsdPerXmr(): number | null {
    return this.rate;
  }
  set(rate: number | null): void {
    this.rate = rate;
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