import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { InvoiceService, PriceUnavailableError, InvoiceRequestError } from "./invoices.ts";
import { verifyReceipt, xmr402Challenge } from "./xmr402.ts";
import { atomicToXmr } from "./xmr402.ts";

/**
 * billing-api: the thin HTTP facade (plan §5). JSON everywhere,
 * Cache-Control: no-store, errors are {"error": "<reason>"} with 400 bad
 * request, 404 unknown invoice/token, 429 too many requests, 503 no price
 * feed / no wallet. No request logging (Ops policy): nothing here logs
 * paths, tokens or client addresses.
 */

interface Ctx {
  service: InvoiceService;
  now: () => number;
}

function send(res: ServerResponse, status: number, body: unknown, extraHeaders: Record<string, string> = {}): void {
  const json = JSON.stringify(body);
  res.writeHead(status, {
    "Content-Type": "application/json",
    "Cache-Control": "no-store",
    ...extraHeaders,
  });
  res.end(json);
}

function invoiceView(ctx: Ctx, inv: NonNullable<ReturnType<Ctx["service"]["getInvoice"]>>) {
  const now = ctx.now();
  const token = ctx.service.tokenForInvoice(inv, now);
  const view: Record<string, unknown> = {
    invoice_id: inv.id,
    status: inv.status,
    address: inv.address,
    amount_atomic: inv.amountAtomic.toString(),
    amount_xmr: atomicToXmr(inv.amountAtomic),
    months: inv.months,
    renewal: inv.renewOf != null,
    received_atomic: inv.receivedAtomic.toString(),
    seen_atomic: inv.seenAtomic.toString(),
    remaining_atomic: inv.amountAtomic > inv.receivedAtomic ? (inv.amountAtomic - inv.receivedAtomic).toString() : "0",
    confirmations: inv.confirmations,
    required_confirmations: 10,
    created_at: inv.createdAt,
    expires_at: inv.expiresAt,
    price_usd: inv.priceUsd,
    rate_usd_per_xmr: inv.rateUsdPerXmr,
    uri: `monero:${inv.address}?tx_amount=${atomicToXmr(inv.amountAtomic)}`,
  };
  if (token) view.token = token;
  if (inv.status === "expired") view.expire_reason = inv.expireReason;
  return view;
}

async function readJson(req: IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  for await (const c of req) chunks.push(c as Buffer);
  if (chunks.length === 0) return {};
  try {
    return JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<string, unknown>;
  } catch {
    return {};
  }
}

export function createBillingApi(ctx: Ctx) {
  return async function handler(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? "/", "http://billing.internal");
    const path = url.pathname;
    try {
      if (req.method === "POST" && path === "/v1/tokens/free") {
        const out = await ctx.service.provisionFree();
        send(res, 200, {
          token: out.token,
          tier: "free",
          valid_until: out.validUntil,
          daemon_address: out.rpcUrl,
        });
        return;
      }
      if (req.method === "POST" && path === "/v1/invoices") {
        const body = await readJson(req);
        const inv = await ctx.service.createInvoice({
          months: typeof body.months === "number" ? body.months : undefined,
          renewTokenHash: typeof body.renew === "string" ? body.renew : undefined,
        });
        send(res, 200, invoiceView(ctx, inv));
        return;
      }
      const m = /^\/v1\/invoices\/([^/]+)$/.exec(path);
      if (req.method === "GET" && m) {
        const inv = ctx.service.getInvoice(decodeURIComponent(m[1]!));
        if (!inv) {
          send(res, 404, { error: "unknown invoice" });
          return;
        }
        send(res, 200, invoiceView(ctx, inv));
        return;
      }
      if (req.method === "POST" && path === "/v1/xmr402/challenge") {
        // Agent flow: create the invoice, answer 402 with its payment
        // requirements. Same invoice table as the human flow.
        const body = await readJson(req);
        const inv = await ctx.service.createInvoice({
          months: typeof body.months === "number" ? body.months : undefined,
        });
        const challenge = xmr402Challenge(inv);
        send(res, challenge.status, challenge.body, challenge.headers);
        return;
      }
      if (req.method === "POST" && path === "/v1/xmr402/receipt") {
        const body = await readJson(req);
        if (typeof body.invoice_id !== "string") {
          send(res, 400, { error: "invoice_id required" });
          return;
        }
        const result = await verifyReceipt(
          ctx.service.receiptDeps(),
          {
            invoiceId: body.invoice_id,
            txid: typeof body.txid === "string" ? body.txid : undefined,
          },
        );
        if (!result.ok) {
          send(res, result.reason === "unknown invoice" ? 404 : 409, {
            ok: false,
            error: result.reason,
            status: result.status,
            confirmations: result.confirmations,
          });
          return;
        }
        send(res, 200, {
          ok: true,
          status: result.status,
          confirmations: result.confirmations,
          amount_xmr: atomicToXmr(result.amountAtomic),
        });
        return;
      }
      send(res, 404, { error: "not found" });
    } catch (err) {
      if (err instanceof PriceUnavailableError) {
        send(res, 503, { error: "price unavailable" });
      } else if (err instanceof InvoiceRequestError) {
        send(res, 400, { error: err.message });
      } else {
        send(res, 500, { error: "internal" });
      }
    }
  };
}

export function serve(ctx: Ctx, port = 0) {
  const server = createServer((req, res) => {
    void createBillingApi(ctx)(req, res);
  });
  return new Promise<{ server: import("node:http").Server; port: number }>((resolve) => {
    server.listen(port, "127.0.0.1", () => {
      const addr = server.address();
      const p = typeof addr === "object" && addr ? addr.port : port;
      resolve({ server, port: p });
    });
  });
}