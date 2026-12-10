import { randomBytes } from "node:crypto";
import { mkdirSync } from "node:fs";
import { dirname } from "node:path";
import { pathToFileURL } from "node:url";
import { FreeTierThrottle, serve } from "./api.ts";
import { createEdgeProvisioner } from "./edge-client.ts";
import { InvoiceService } from "./invoices.ts";
import { FixedPriceFeed, MultiSourcePriceFeed, type PriceFeed } from "./pricing.ts";
import { SqliteBillingStore } from "./store.ts";
import { loadOrCreateSecret } from "./util.ts";
import { HttpWalletRpc } from "./wallet.ts";

/**
 * Runnable billing-api + wallet-watcher daemon entrypoint (plan §5).
 *
 * Strictly zero console.* and zero request/token/IP logging: lifecycle
 * notices go to stdout/stderr with bind address and aggregate status only.
 */

export interface BillingServerHandle {
  port: number;
  close(): Promise<void>;
}

function requireEnv(env: NodeJS.ProcessEnv, name: string): string {
  const v = env[name]?.trim();
  if (!v) throw new Error(`missing required environment variable: ${name}`);
  return v;
}

function intEnv(env: NodeJS.ProcessEnv, name: string, fallback: number): number {
  const raw = env[name];
  if (!raw) return fallback;
  const n = Number(raw);
  return Number.isFinite(n) && n >= 0 ? Math.floor(n) : fallback;
}

export async function startBillingServer(
  env: NodeJS.ProcessEnv = process.env,
): Promise<BillingServerHandle> {
  const bindHost = env.BILLING_BIND?.trim() || "127.0.0.1";
  const bindPort = intEnv(env, "BILLING_PORT", 8090);
  const dbPath = env.BILLING_DB_PATH?.trim() || "/var/lib/mnr-billing/billing.sqlite";
  const secretPath = env.BILLING_SECRET_PATH?.trim() || "/var/lib/mnr-billing/token.secret";
  const rpcBaseUrl = env.RPC_BASE_URL?.trim() || "https://rpc.mnr.network";

  if (dbPath !== ":memory:") {
    mkdirSync(dirname(dbPath), { recursive: true });
  }
  const store = new SqliteBillingStore(dbPath);
  const derivationKey = loadOrCreateSecret(secretPath, () => new Uint8Array(randomBytes(32)));

  const walletUrl = env.WALLET_RPC_URL?.trim() || "http://127.0.0.1:18083/json_rpc";
  const walletUser = env.WALLET_RPC_USER?.trim() || "";
  const walletPass = env.WALLET_RPC_PASS?.trim() || "";
  const wallet = new HttpWalletRpc(walletUrl, walletUser, walletPass);

  const edgeInternalUrl = requireEnv(env, "EDGE_INTERNAL_URL");
  const cfAccessClientId = env.CF_ACCESS_CLIENT_ID?.trim() || undefined;
  const cfAccessClientSecret = env.CF_ACCESS_CLIENT_SECRET?.trim() || undefined;
  const edgeHost = new URL(edgeInternalUrl).hostname.toLowerCase();
  const isLocalEdge = edgeHost === "127.0.0.1" || edgeHost === "localhost" || edgeHost === "::1";
  if (!isLocalEdge && env.ALLOW_NO_CF_ACCESS !== "1" && (!cfAccessClientId || !cfAccessClientSecret)) {
    throw new Error(
      "CF_ACCESS_CLIENT_ID and CF_ACCESS_CLIENT_SECRET are required for non-loopback EDGE_INTERNAL_URL",
    );
  }

  const provisioner = createEdgeProvisioner({
    cfApiToken: requireEnv(env, "CF_API_TOKEN"),
    cfAccountId: requireEnv(env, "CF_ACCOUNT_ID"),
    cfKvNamespaceId: requireEnv(env, "CF_KV_NAMESPACE_ID"),
    edgeInternalUrl,
    edgeServiceToken: requireEnv(env, "EDGE_SERVICE_TOKEN"),
    cfAccessClientId,
    cfAccessClientSecret,
    rpcBaseUrl,
  });

  const now = () => Math.floor(Date.now() / 1000);
  let priceFeed: PriceFeed;
  let refreshPrice: (() => Promise<void>) | null = null;
  if (env.FIXED_XMR_USD && Number(env.FIXED_XMR_USD) > 0) {
    priceFeed = new FixedPriceFeed(Number(env.FIXED_XMR_USD));
  } else {
    const multi = new MultiSourcePriceFeed({ now });
    priceFeed = multi;
    refreshPrice = async () => {
      await multi.refresh();
    };
    await multi.refresh();
  }

  const service = new InvoiceService({
    store,
    wallet,
    provisioner,
    priceFeed,
    now,
    secret: derivationKey,
    rpcBaseUrl,
  });

  const freeThrottle = new FreeTierThrottle({
    maxPerClientPerHour: intEnv(env, "FREE_MAX_PER_HOUR", 3),
    maxGlobalPerDay: intEnv(env, "FREE_MAX_PER_DAY", 500),
  });
  const invoiceThrottle = new FreeTierThrottle({
    maxPerClientPerHour: intEnv(env, "INVOICE_MAX_PER_HOUR", 10),
    maxGlobalPerDay: intEnv(env, "INVOICE_MAX_PER_DAY", 2000),
  });

  const { server, port } = await serve(
    { service, now, freeThrottle, invoiceThrottle, rpcBaseUrl },
    bindPort,
    bindHost,
  );

  const watcherMs = Math.max(1000, intEnv(env, "WATCHER_INTERVAL_MS", 10_000));
  const priceMs = Math.max(10_000, intEnv(env, "PRICE_INTERVAL_MS", 60_000));
  let inFlightWatcher: Promise<void> | null = null;
  let inFlightPrice: Promise<void> | null = null;
  let closing = false;

  const watcherTimer = setInterval(() => {
    if (closing || inFlightWatcher) return;
    inFlightWatcher = service
      .runWatcherPass()
      .then(() => undefined)
      .catch(() => {
        process.stderr.write("mnr-billing watcher pass error\n");
      })
      .finally(() => {
        inFlightWatcher = null;
      });
  }, watcherMs);

  const priceTimer = refreshPrice
    ? setInterval(() => {
        if (closing || inFlightPrice) return;
        inFlightPrice = refreshPrice()
          .catch(() => {
            process.stderr.write("mnr-billing price refresh error\n");
          })
          .finally(() => {
            inFlightPrice = null;
          });
      }, priceMs)
    : null;

  process.stdout.write(`mnr-billing listening on http://${bindHost}:${port}\n`);

  let closed = false;
  return {
    port,
    async close() {
      if (closed) return;
      closed = true;
      closing = true;
      clearInterval(watcherTimer);
      if (priceTimer) clearInterval(priceTimer);
      // Close idle keep-alive sockets immediately so shutdown never hangs.
      if (typeof server.closeIdleConnections === "function") {
        server.closeIdleConnections();
      }
      await new Promise<void>((resolve) => server.close(() => resolve()));
      // Wait for any in-flight watcher / price refresh before closing DB.
      if (inFlightWatcher) await inFlightWatcher;
      if (inFlightPrice) await inFlightPrice;
      await wallet.close();
      store.close();
    },
  };
}

const isMain =
  typeof process.argv[1] === "string" &&
  import.meta.url === pathToFileURL(process.argv[1]).href;

if (isMain) {
  startBillingServer()
    .then((handle) => {
      const shutdown = () => {
        void handle.close().finally(() => process.exit(0));
      };
      process.once("SIGTERM", shutdown);
      process.once("SIGINT", shutdown);
    })
    .catch((err) => {
      process.stderr.write(`mnr-billing startup failed: ${err instanceof Error ? err.message : String(err)}\n`);
      process.exit(1);
    });
}
