import {
  ATOMIC,
  CONFIRMATIONS_REQUIRED,
  XMR402_VERSION,
} from "./config.ts";
import type { BillingStore } from "./store.ts";
import type { WalletAdapter } from "./wallet.ts";
import type { Invoice } from "./types.ts";

/**
 * XMR402 — the payment rail (plan §5): "XMR402 is a payment rail, not a
 * tier feature". The billing API answers paid requests with a 402
 * challenge carrying the invoice's payment requirements, agents pay on
 * chain, then present a receipt (txid) which is verified against the same
 * invoice table and the view-only wallet.
 */

/** The 402 challenge as sent to an agent. */
export interface Xmr402Challenge {
  status: 402;
  headers: Record<string, string>;
  body: {
    error: "payment required";
    xmr402: {
      version: number;
      scheme: "xmr";
      network: "monero" | "stagenet";
      invoice_id: string;
      address: string;
      amount_atomic: string;
      amount_xmr: string;
      currency: "XMR";
      expires_at: number;
      required_confirmations: number;
      payment_uri: string;
    };
  };
}

/** Format atomic units as a decimal XMR string. */
export function atomicToXmr(amount: bigint): string {
  const whole = amount / ATOMIC;
  const frac = (amount % ATOMIC).toString().padStart(12, "0").replace(/0+$/, "");
  return frac.length === 0 ? whole.toString() : `${whole}.${frac}`;
}

/** Build the 402 challenge for an invoice. */
export function xmr402Challenge(
  inv: Invoice,
  opts: { network?: "monero" | "stagenet" } = {},
): Xmr402Challenge {
  const network = opts.network ?? "monero";
  const xmr = atomicToXmr(inv.amountAtomic);
  return {
    status: 402,
    headers: {
      "Cache-Control": "no-store",
      "Content-Type": "application/json",
      "WWW-Authenticate": `XMR402 version=${XMR402_VERSION}, invoice_id="${inv.id}", amount_xmr=${xmr}, expires=${inv.expiresAt}`,
    },
    body: {
      error: "payment required",
      xmr402: {
        version: XMR402_VERSION,
        scheme: "xmr",
        network,
        invoice_id: inv.id,
        address: inv.address,
        amount_atomic: inv.amountAtomic.toString(),
        amount_xmr: xmr,
        currency: "XMR",
        expires_at: inv.expiresAt,
        required_confirmations: CONFIRMATIONS_REQUIRED,
        payment_uri: `monero:${inv.address}?tx_amount=${xmr}`,
      },
    },
  };
}

export type ReceiptResult =
  | { ok: true; status: Invoice["status"]; confirmations: number; amountAtomic: bigint }
  | { ok: false; reason: string; status?: Invoice["status"]; confirmations?: number };

/** Verify a receipt: the txid must name a transfer to the invoice's
 *  subaddress in the wallet, of at least the invoiced amount, backed by
 *  the same invoice table the watcher uses. Read-only: activation still
 *  happens through the watcher's confirmation gate. */
export async function verifyReceipt(
  deps: { store: BillingStore; wallet: WalletAdapter },
  receipt: { invoiceId: string; txid?: string },
): Promise<ReceiptResult> {
  const inv = deps.store.getInvoice(receipt.invoiceId);
  if (!inv) return { ok: false, reason: "unknown invoice" };
  const transfers = await deps.wallet.getTransfers(inv.subaddrIndex);
  const match = transfers.find(
    (t) => (receipt.txid == null || t.txid === receipt.txid) && t.amountAtomic > 0n,
  );
  if (!match) return { ok: false, reason: "no such transfer", status: inv.status };
  if (match.amountAtomic < inv.amountAtomic) {
    // The watcher decides underpayment; a receipt below the invoice's own
    // amount is reported as not yet complete, not rejected outright.
    return {
      ok: false,
      reason: "amount below invoice; remaining shown on the invoice",
      status: inv.status,
      confirmations: match.confirmations,
    };
  }
  return {
    ok: true,
    status: inv.status,
    confirmations: match.confirmations,
    amountAtomic: match.amountAtomic,
  };
}