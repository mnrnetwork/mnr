import { createHmac, randomBytes } from "node:crypto";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { InvoiceService, PriceUnavailableError, InvoiceRequestError } from "./invoices.ts";
import { verifyReceipt, xmr402Challenge, atomicToXmr } from "./xmr402.ts";

/**
 * billing-api: the thin HTTP facade (plan §5). JSON on `/v1/*`, minimal
 * self-contained HTML UI on `/`, health check on `/healthz`,
 * Cache-Control: no-store, errors are {"error": "<reason>"} with 400 bad
 * request, 404 unknown invoice/token, 429 too many requests, 503 no price
 * feed / no wallet. No request logging (Ops policy): nothing here logs
 * paths, tokens or client addresses.
 */

export interface ThrottleOptions {
  /** Max requests per client key per rolling hour. */
  maxPerClientPerHour?: number;
  /** Global daily ceiling across all clients. */
  maxGlobalPerDay?: number;
}

export type FreeTierThrottleOptions = ThrottleOptions;

/**
 * Privacy-preserving keyed-hash throttle (Ops §3):
 *  - Client key is HMAC-SHA256(ephemeral_process_key, client_ip) truncated
 *    to 16 hex chars, kept in memory only and rotated on restart.
 *  - Enforces a per-client rolling 1 h cap AND a global 24 h ceiling.
 */
export class FreeTierThrottle {
  private readonly hmacKey: Buffer;
  private readonly maxPerHour: number;
  private readonly maxGlobalPerDay: number;
  private readonly perClient = new Map<string, number[]>();
  private globalHits: number[] = [];

  constructor(opts: ThrottleOptions = {}) {
    this.hmacKey = randomBytes(32);
    this.maxPerHour = opts.maxPerClientPerHour ?? 3;
    this.maxGlobalPerDay = opts.maxGlobalPerDay ?? 500;
  }

  checkAndRecord(clientAddr: string, nowSecs: number): { allowed: true } | { allowed: false; retryAfterSecs: number } {
    const dayCutoff = nowSecs - 86_400;
    this.globalHits = this.globalHits.filter((t) => t > dayCutoff);
    if (this.globalHits.length >= this.maxGlobalPerDay) {
      const oldest = this.globalHits[0] ?? nowSecs;
      return { allowed: false, retryAfterSecs: Math.max(60, oldest + 86_400 - nowSecs) };
    }

    const bucketKey = createHmac("sha256", this.hmacKey).update(clientAddr).digest("hex").slice(0, 16);
    const hourCutoff = nowSecs - 3600;
    const prev = (this.perClient.get(bucketKey) ?? []).filter((t) => t > hourCutoff);
    if (prev.length >= this.maxPerHour) {
      this.perClient.set(bucketKey, prev);
      const oldest = prev[0] ?? nowSecs;
      return { allowed: false, retryAfterSecs: Math.max(60, oldest + 3600 - nowSecs) };
    }

    prev.push(nowSecs);
    this.perClient.set(bucketKey, prev);
    this.globalHits.push(nowSecs);

    // Opportunistic sweep to bound map size under high unique-client load.
    if (this.perClient.size > 4096) {
      for (const [k, stamps] of this.perClient) {
        const fresh = stamps.filter((t) => t > hourCutoff);
        if (fresh.length === 0) this.perClient.delete(k);
        else this.perClient.set(k, fresh);
      }
    }
    return { allowed: true };
  }
}

function isLoopbackAddr(addr: string): boolean {
  return addr === "127.0.0.1" || addr === "::1" || addr === "::ffff:127.0.0.1";
}

/**
 * Derive the client address for keyed-hash throttling (never stored or logged):
 * when the API is fronted by cloudflared / local reverse proxy on loopback,
 * trust CF-Connecting-IP (or the rightmost X-Forwarded-For entry); otherwise
 * use req.socket.remoteAddress directly so untrusted peers cannot spoof it.
 */
export function resolveClientAddress(req: IncomingMessage): string {
  const remote = req.socket?.remoteAddress ?? "127.0.0.1";
  if (isLoopbackAddr(remote)) {
    const cf = req.headers["cf-connecting-ip"];
    const cfVal = Array.isArray(cf) ? cf[0] : cf;
    if (cfVal && cfVal.trim().length > 0) return cfVal.trim();
    const xff = req.headers["x-forwarded-for"];
    const xffVal = Array.isArray(xff) ? xff[xff.length - 1] : xff;
    if (xffVal && xffVal.trim().length > 0) {
      const parts = xffVal.split(",").map((s) => s.trim()).filter(Boolean);
      const rightmost = parts[parts.length - 1];
      if (rightmost) return rightmost;
    }
  }
  return remote;
}

export interface BillingApiCtx {
  service: InvoiceService;
  now: () => number;
  /** Free-tier throttle; defaults to 3/hour/client and 500/day global. */
  freeThrottle?: FreeTierThrottle;
  /** Invoice creation + XMR402 challenge throttle; defaults to 10/hour/client and 2000/day global. */
  invoiceThrottle?: FreeTierThrottle;
  /** XMR402 receipt verification throttle; defaults to 60/hour/client and 10000/day global. */
  receiptThrottle?: FreeTierThrottle;
  /** Public RPC base URL displayed on the minimal UI (default https://rpc.mnr.network). */
  rpcBaseUrl?: string;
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

function sendHtml(res: ServerResponse, html: string): void {
  res.writeHead(200, {
    "Content-Type": "text/html; charset=utf-8",
    "Cache-Control": "no-store",
    "Content-Security-Policy":
      "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
  });
  res.end(html);
}

function walletHostPort(rpcBaseUrl: string): string {
  try {
    const u = new URL(rpcBaseUrl);
    const port = u.port || (u.protocol === "https:" ? "443" : "80");
    return `${u.hostname}:${port}`;
  } catch {
    return "rpc.mnr.network:443";
  }
}

function renderSelfServePage(rpcBaseUrl: string): string {
  const safeBase = rpcBaseUrl.replace(/[<>"'&]/g, "");
  const safeHostPort = walletHostPort(rpcBaseUrl).replace(/[<>"'&]/g, "");
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>mnr — get a daemon RPC token</title>
<style>
  :root { color-scheme: dark; }
  body { font: 15px/1.55 ui-monospace, SFMono-Regular, Menlo, monospace; background: #0c0d10; color: #e6e8ee; margin: 0; padding: 2rem 1rem; }
  main { max-width: 720px; margin: 0 auto; }
  h1, h2 { font-weight: 600; margin: 0 0 .75rem; }
  h1 { font-size: 1.35rem; color: #ff6600; }
  h2 { font-size: 1.05rem; margin-top: 2rem; border-bottom: 1px solid #232630; padding-bottom: .35rem; }
  p, label { color: #b7bcc8; }
  .card { background: #14161c; border: 1px solid #262a35; border-radius: 6px; padding: 1rem 1.2rem; margin: 1rem 0; }
  button { background: #ff6600; color: #0c0d10; border: 0; border-radius: 4px; padding: .55rem 1rem; font: inherit; font-weight: 600; cursor: pointer; }
  button:disabled { opacity: .5; cursor: not-allowed; }
  input, select { background: #0c0d10; color: #e6e8ee; border: 1px solid #303545; border-radius: 4px; padding: .45rem .6rem; font: inherit; }
  .row { display: flex; gap: .75rem; flex-wrap: wrap; align-items: center; margin: .75rem 0; }
  pre, code { background: #090a0d; border: 1px solid #222632; border-radius: 4px; padding: .6rem .8rem; overflow-x: auto; display: block; color: #f1f3f8; word-break: break-all; white-space: pre-wrap; }
  .err { color: #ff6b6b; }
  .ok { color: #6ee7b7; }
  .muted { color: #8c93a4; font-size: .88rem; }
</style>
</head>
<body>
<main>
  <h1>mnr — Monero RPC Gateway</h1>
  <p>No accounts, no email, no KYC, no cookies. Your token is your only credential — save it once shown.</p>

  <h2>Free Tier (instant)</h2>
  <div class="card">
    <p>10,000 requests/day · 2 req/s burst · 1 concurrent sync stream. No payment required.</p>
    <button id="btn-free" type="button">Mint Free Token</button>
    <div id="free-out"></div>
  </div>

  <h2>Pro Tier ($9/month, paid in XMR)</h2>
  <div class="card">
    <p>500,000 requests/day · 10 req/s burst · 3 concurrent sync streams · activates at 10 confirmations.</p>
    <div class="row">
      <label for="months">Months:</label>
      <select id="months">
        <option value="1">1 month ($9)</option>
        <option value="3">3 months ($27)</option>
        <option value="6">6 months ($54)</option>
        <option value="12">12 months ($108)</option>
      </select>
    </div>
    <div class="row">
      <label for="renew">Renew existing token SHA-256 (optional):</label>
      <input id="renew" type="text" placeholder="64-char hex sha256(token)" size="42">
    </div>
    <button id="btn-pro" type="button">Create XMR Invoice</button>
    <div id="pro-out"></div>
  </div>

  <p class="muted">Daemon host: ${safeHostPort} · API base: ${safeBase} · Method policy: daemon RPC only (never wallet-rpc).</p>
</main>
<script>
(function () {
  var RPC_HOST = "${safeHostPort}";
  var RPC_BASE = "${safeBase}";
  var freeBtn = document.getElementById("btn-free");
  var freeOut = document.getElementById("free-out");
  var proBtn = document.getElementById("btn-pro");
  var proOut = document.getElementById("pro-out");
  var pollTimer = null;

  function esc(s) {
    return String(s).replace(/[&<>"']/g, function (c) {
      return ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c];
    });
  }

  function renderConnectSnippets(token) {
    return (
      "<p class='muted'>Stock Monero wallet (CLI / GUI / Cake / Feather — Digest auth):</p>" +
      "<pre>monero-wallet-cli --daemon-address " + esc(RPC_HOST) + " --daemon-login " + esc(token) + ":x</pre>" +
      "<p class='muted'>HTTP / curl path-token form:</p>" +
      "<pre>" + esc(RPC_BASE) + "/v1/" + esc(token) + "/json_rpc</pre>"
    );
  }

  freeBtn.addEventListener("click", function () {
    freeBtn.disabled = true;
    freeOut.innerHTML = "<p class='muted'>Provisioning…</p>";
    fetch("/v1/tokens/free", { method: "POST" })
      .then(function (r) { return r.json().then(function (j) { return { ok: r.ok, j: j }; }); })
      .then(function (res) {
        if (!res.ok) {
          freeOut.innerHTML = "<p class='err'>" + esc(res.j.error || "failed") + "</p>";
          return;
        }
        var d = res.j;
        freeOut.innerHTML =
          "<p class='ok'>Token provisioned (shown once):</p>" +
          "<pre>" + esc(d.token) + "</pre>" +
          renderConnectSnippets(d.token);
      })
      .catch(function () { freeOut.innerHTML = "<p class='err'>network error</p>"; })
      .finally(function () { freeBtn.disabled = false; });
  });

  function renderInvoice(inv) {
    var html =
      "<p>Invoice <strong>" + esc(inv.invoice_id) + "</strong> · status: <strong>" + esc(inv.status) + "</strong>" +
      " (" + esc(inv.confirmations) + "/" + esc(inv.required_confirmations) + " confirmations)</p>" +
      "<p>Send exactly <strong>" + esc(inv.amount_xmr) + " XMR</strong> ($" + esc(inv.price_usd) + " @ $" + esc(inv.rate_usd_per_xmr) + "/XMR) to:</p>" +
      "<pre>" + esc(inv.address) + "</pre>" +
      "<p class='muted'>URI:</p><pre>" + esc(inv.uri) + "</pre>";
    if (inv.token) {
      html +=
        "<p class='ok'>Pro token active (save now — shown once for 24 h):</p><pre>" + esc(inv.token) + "</pre>" +
        renderConnectSnippets(inv.token);
    } else if (inv.status === "paid" && inv.renewal) {
      html += "<p class='ok'>Renewal confirmed. Existing token validity extended.</p>";
    } else if (inv.status === "expired") {
      html += "<p class='err'>Invoice expired (" + esc(inv.expire_reason || "timeout") + "). Create a new invoice.</p>";
    }
    proOut.innerHTML = html;
  }

  function pollInvoice(id) {
    if (pollTimer) clearInterval(pollTimer);
    pollTimer = setInterval(function () {
      fetch("/v1/invoices/" + encodeURIComponent(id))
        .then(function (r) { return r.json(); })
        .then(function (inv) {
          renderInvoice(inv);
          if (inv.status === "paid" || inv.status === "expired") {
            clearInterval(pollTimer);
            pollTimer = null;
          }
        })
        .catch(function () {});
    }, 5000);
  }

  proBtn.addEventListener("click", function () {
    proBtn.disabled = true;
    proOut.innerHTML = "<p class='muted'>Creating invoice…</p>";
    var months = Number(document.getElementById("months").value) || 1;
    var renew = document.getElementById("renew").value.trim();
    var payload = { months: months };
    if (renew) payload.renew = renew;
    fetch("/v1/invoices", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    })
      .then(function (r) { return r.json().then(function (j) { return { ok: r.ok, j: j }; }); })
      .then(function (res) {
        if (!res.ok) {
          proOut.innerHTML = "<p class='err'>" + esc(res.j.error || "failed") + "</p>";
          return;
        }
        renderInvoice(res.j);
        pollInvoice(res.j.invoice_id);
      })
      .catch(function () { proOut.innerHTML = "<p class='err'>network error</p>"; })
      .finally(function () { proBtn.disabled = false; });
  });
})();
</script>
</body>
</html>`;
}

function invoiceView(ctx: BillingApiCtx, inv: NonNullable<ReturnType<BillingApiCtx["service"]["getInvoice"]>>) {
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

const MAX_BODY_BYTES = 64 * 1024;

async function readJson(req: IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const c of req) {
    const buf = c as Buffer;
    total += buf.byteLength;
    if (total > MAX_BODY_BYTES) throw new InvoiceRequestError("request body too large");
    chunks.push(buf);
  }
  if (chunks.length === 0) return {};
  try {
    return JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<string, unknown>;
  } catch {
    return {};
  }
}

export function createBillingApi(ctx: BillingApiCtx) {
  const freeThrottle = ctx.freeThrottle ?? new FreeTierThrottle({ maxPerClientPerHour: 3, maxGlobalPerDay: 500 });
  const invoiceThrottle =
    ctx.invoiceThrottle ?? new FreeTierThrottle({ maxPerClientPerHour: 10, maxGlobalPerDay: 2000 });
  const receiptThrottle =
    ctx.receiptThrottle ?? new FreeTierThrottle({ maxPerClientPerHour: 60, maxGlobalPerDay: 10_000 });
  const rpcBaseUrl = ctx.rpcBaseUrl ?? "https://rpc.mnr.network";

  return async function handler(req: IncomingMessage, res: ServerResponse): Promise<void> {
    try {
      let url: URL;
      try {
        url = new URL(req.url ?? "/", "http://billing.internal");
      } catch {
        send(res, 400, { error: "malformed request url" });
        return;
      }
      const path = url.pathname;
      const clientAddr = resolveClientAddress(req);

      if (req.method === "GET" && (path === "/" || path === "/index.html")) {
        sendHtml(res, renderSelfServePage(rpcBaseUrl));
        return;
      }
      if (req.method === "GET" && path === "/healthz") {
        send(res, 200, {
          ok: true,
          price_available: ctx.service.priceAvailable(),
          open_invoices: ctx.service.openInvoiceCount(),
        });
        return;
      }
      if (req.method === "POST" && path === "/v1/tokens/free") {
        const verdict = freeThrottle.checkAndRecord(clientAddr, ctx.now());
        if (!verdict.allowed) {
          send(
            res,
            429,
            { error: "free tier issuance rate limit exceeded; try again later" },
            { "Retry-After": String(verdict.retryAfterSecs) },
          );
          return;
        }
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
        const verdict = invoiceThrottle.checkAndRecord(clientAddr, ctx.now());
        if (!verdict.allowed) {
          send(
            res,
            429,
            { error: "invoice creation rate limit exceeded; try again later" },
            { "Retry-After": String(verdict.retryAfterSecs) },
          );
          return;
        }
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
        const verdict = invoiceThrottle.checkAndRecord(clientAddr, ctx.now());
        if (!verdict.allowed) {
          send(
            res,
            429,
            { error: "invoice creation rate limit exceeded; try again later" },
            { "Retry-After": String(verdict.retryAfterSecs) },
          );
          return;
        }
        const body = await readJson(req);
        const inv = await ctx.service.createInvoice({
          months: typeof body.months === "number" ? body.months : undefined,
        });
        const challenge = xmr402Challenge(inv);
        send(res, challenge.status, challenge.body, challenge.headers);
        return;
      }
      if (req.method === "POST" && path === "/v1/xmr402/receipt") {
        const verdict = receiptThrottle.checkAndRecord(clientAddr, ctx.now());
        if (!verdict.allowed) {
          send(
            res,
            429,
            { error: "receipt check rate limit exceeded; try again later" },
            { "Retry-After": String(verdict.retryAfterSecs) },
          );
          return;
        }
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

export function serve(ctx: BillingApiCtx, port = 0, host = "127.0.0.1") {
  const handler = createBillingApi(ctx);
  const server = createServer((req, res) => {
    void handler(req, res).catch(() => {
      if (!res.headersSent) {
        send(res, 500, { error: "internal" });
      }
    });
  });
  return new Promise<{ server: import("node:http").Server; port: number }>((resolve) => {
    server.listen(port, host, () => {
      const addr = server.address();
      const p = typeof addr === "object" && addr ? addr.port : port;
      resolve({ server, port: p });
    });
  });
}
