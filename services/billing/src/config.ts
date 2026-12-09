/** Fixed parameters from docs/stage1-gateway-development-plan.md §5 and
 *  spec/storefront.md. These are the numbers the tests pin. */

/** 1 XMR in atomic units. */
export const ATOMIC = 1_000_000_000_000n;

/** Pro tier price in USD per month (plan decision: $9/month). */
export const PRICE_USD_PER_MONTH = 9;

/** The XMR price is locked for 30 minutes from invoice creation (§5). */
export const QUOTE_LOCK_SECS = 30 * 60;

/** Underpayment strictly below this fraction is accepted (§5). */
export const UNDERPAYMENT_TOLERANCE_NUM = 2n;
export const UNDERPAYMENT_TOLERANCE_DEN = 100n;

/** Activation depth for paid tiers (§5: ten confirmations, ~20 min).
 *  0-conf provisioning is NOT done for paid tiers. */
export const CONFIRMATIONS_REQUIRED = 10;

/** A month is 30 days for validity arithmetic (matches Stage 0 relay). */
export const MONTH_SECS = 30 * 24 * 3600;

/** Transfers timestamped up to this far before invoice creation still
 *  count (clock skew between monerod and the billing box). */
export const CREATED_SLACK_SECS = 60;

/** Domain separator for derived tokens (spec/storefront.md). */
export const TOKEN_DOMAIN = "mnr-invoice-token-v1";

/** How long the raw derived token is shown after payment (spec). */
export const TOKEN_WINDOW_SECS = 7 * 24 * 3600;

/** XMR402 protocol version this service speaks. */
export const XMR402_VERSION = 1;