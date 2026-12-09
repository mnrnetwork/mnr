/** Core domain types for the billing service. All money amounts are
 *  atomic units (1 XMR = 10^12 atomic) as `bigint`. */

export type Tier = "free" | "pro";

export type InvoiceStatus = "pending" | "paid" | "expired";

export interface Invoice {
  /** Public id; the only secret for status reads. */
  id: string;
  tier: Tier;
  months: number;
  /** For renewals: the tenant id being extended. Absent for purchases. */
  renewOf?: string;
  status: InvoiceStatus;
  /** Subaddress payments arrive at. */
  address: string;
  subaddrIndex: number;
  /** Locked XMR price at creation (plan §5: quoted at invoice time,
   *  locked for QUOTE_LOCK_SECS). */
  amountAtomic: bigint;
  /** What the wallet has confirmed at >= required confirmations. */
  receivedAtomic: bigint;
  /** Anything seen at any depth, pool included. */
  seenAtomic: bigint;
  /** Confirmations of the transfer(s) that complete the amount. */
  confirmations: number;
  createdAt: number;
  /** Unix seconds; the quote expires then. */
  quoteLockedUntil: number;
  /** Same as quoteLockedUntil in this service: the quote lock IS the
   *  invoice lifetime (Stage 1 §5), unlike Stage 0's 24h. */
  expiresAt: number;
  rateUsdPerXmr?: number;
  priceUsd?: number;
  paidAt?: number;
  provisioned: boolean;
  provisionError?: string;
  /** Set when the invoice expired for a reason other than the quote lock. */
  expireReason?: string;
}

export type TenantStatus = "active" | "suspended";

export interface Tenant {
  id: string;
  /** sha256 of the raw token; the raw token is derived, never stored. */
  tokenHash: string;
  tier: Tier;
  /** Unix seconds; undefined = no expiry (free tier trial is time-boxed
   *  by quota, see Ops doc §3.1 — billing records none here). */
  validUntil?: number;
  status: TenantStatus;
  /** Persistent subaddress; renewals reuse it (plan §5). */
  subaddress?: string;
  subaddrIndex?: number;
  createdAt: number;
  updatedAt: number;
}

export interface ProvisionInput {
  tenantId: string;
  tokenHash: string;
  tier: Tier;
  months: number;
  /** Unix SECONDS (billing-internal unit). The edge KV record and the
   *  TenantDO wire body carry valid_until in Unix MILLISECONDS; the
   *  conversion happens only at the edge boundary (apps/edge auth.ts
   *  compares against Date.now()). */
  validUntil: number;
  /** Renewals extend; purchases create. */
  renew: boolean;
  /** Raw derived token, when the caller holds it (purchases and free
   *  tier). Lets the provisioner return a usable rpc_url
   *  `/v1/<token>`; renewals reuse the client's existing token. */
  rawToken?: string;
}

export interface ProvisionResult {
  /** daemon_address the client connects to, e.g. https://rpc.mnr.network/v1/<token> */
  rpcUrl: string;
  validUntil: number;
}

/** Wallet transfers as normalised by the adapter. */
export interface WalletTransfer {
  amountAtomic: bigint;
  confirmations: number;
  timestamp: number;
  subaddrIndex: number;
  /** true for pool transfers. */
  inPool: boolean;
  txid?: string;
}