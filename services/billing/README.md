# mnr-billing — Stage 1 billing & provisioning service (foundation)

TypeScript implementation of the billing box from
`docs/stage1-gateway-development-plan.md` §5. Stage 1 ships this as a
standalone service that never runs on the gateway request path; the edge
Worker (intent #2248) and the health layer (#2249) consume what it writes.

## Run & test

```sh
cd services/billing
npm install
npm test          # vitest — 40 tests, mocked/local fixtures only, no network
npm run typecheck # tsc --noEmit (Node ≥22 runs the .ts sources directly)
```

Node ≥ 22 is required (`node:sqlite` is used for the SQLite store; no
native dependencies are installed).

## Modules

| module | role |
|---|---|
| `src/config.ts` | the pinned numbers: $9/month, **30-min quote lock**, **<2% underpayment**, **10 confirmations**, 30-day months, token domain |
| `src/types.ts` | `Invoice`, `Tenant`, `ProvisionInput/Result`, `WalletTransfer` (amounts are `bigint` atomic) |
| `src/store.ts` | `BillingStore` interface + `MemoryBillingStore` + `SqliteBillingStore` (`node:sqlite`, zero deps). Same contract test suite runs against both; a Postgres adapter slots in later without touching the engine |
| `src/wallet.ts` | `WalletAdapter` for the view-only `monero-wallet-rpc`: `HttpWalletRpc` (JSON-RPC over fetch) and `MockWalletRpc` with failure injection |
| `src/pricing.ts` | `PriceFeed` (production: median of public sources, storefront.md) + `amountAtomicFor` = ceil($9 × months ÷ rate); the quote is **locked at creation**, an existing invoice is never re-priced |
| `src/invoices.ts` | the lifecycle engine: `createInvoice`, `runWatcherPass`, activation, renewals, `provisionFree`, derived-token window |
| `src/xmr402.ts` | the 402-challenge / receipt payment rail (a rail, not a tier feature), backed by the same invoice table |
| `src/provisioning.ts` | **the edge integration interface** (below) |
| `src/api.ts` | thin `node:http` facade: `POST /v1/tokens/free`, `POST /v1/invoices`, `GET /v1/invoices/:id`, `POST /v1/xmr402/challenge`, `POST /v1/xmr402/receipt`. JSON, `Cache-Control: no-store`, no request logging |

## Pinned behaviours (plan §5, all under test)

1. **30-minute quote lock** — `quoteLockedUntil = createdAt + 1800`; the
   amount and rate are frozen at creation; a rate feed move re-prices only
   *new* invoices; at the boundary the invoice expires unpaid
   (`expire_reason: quote_expired`).
2. **Underpayment <2%** — accepted with exact bigint arithmetic
   (`shortfall × 100 < amount × 2`, strict); exactly 2% short stays open
   showing `remaining_atomic`; overpayment is a tip.
3. **Renewals** — reuse the tenant's **persistent subaddress** (no new
   `create_address` call), one open renewal per token, free tokens cannot
   renew; validity `= max(valid_until, now) + months`.
4. **Free tier** — provisioned instantly, no invoice row at all.
5. **10-confirmation gate** — 0-conf does not activate paid tiers; the
   watcher sums confirmed (≥10) transfers created after the invoice,
   activation waits for the youngest covering part of a split payment, and
   **a wallet error never marks an invoice paid** (fail closed, retried).
6. Provisioning failure keeps the invoice pending with `provision_error`
   and retries on the next pass (the provisioner must be idempotent).

## The KV + TenantDO integration interface (for the edge owner)

`TenantProvisioner` (`src/provisioning.ts`) is what the later Cloudflare
integration plugs in. Contract, in order:

1. **KV first**: `kv.put("tok:<sha256(token)>", {tenant_id, tier, status, valid_until, token_hash})`
   — the record is the edge `TenantRecord` shape (`status: "active"`,
   `valid_until` in Unix **ms**, per `apps/edge/src/types.ts`/`auth.ts`
   which compare against `Date.now()`), plus `token_hash` for the
   read-back verification. The seconds→ms conversion happens at this
   boundary only; billing stores seconds internally.
2. **then `TenantDO.provision`** — snake_case wire body
   `{tenant_id, tier, token_hash, valid_until(ms)}` matching the
   TenantDO `/provision` contract in `apps/edge/src/do/TenantDO.ts`,
   delivered over the internal Worker route protected by a service token.
3. **read the KV back from the same colo** (through the *same* internal
   Worker route that served step 2, not the global REST API, so the read
   is answered by the colo that ran provision) and verify `token_hash`
   matches
4. only then return `rpc_url` — never return on a read-back miss. With
   the raw token known (purchases, free tier) the URL is directly usable
   `/v1/<token>`; renewals reuse the client's existing token.

`CloudflareProvisioner` implements exactly this over injected `KVLike` +
`TenantDOClient` surfaces plus an optional separate read-back port;
`MockProvisioner` records step ordering for the tests. The billing box
calls `provision()` only from `runWatcherPass()` (activation) and
`provisionFree()` — never from the gateway request path.

## The §5 Cloudflare API client (off-request transports)

`src/edge-client.ts` is the production transport layer for the billing
box (a separate VPS — nothing here is imported by `apps/edge` and no code
here is reachable from the gateway request path):

| piece | role |
|---|---|
| `CloudflareKVRest` | the **write port**: Workers KV values endpoint over REST (`PUT/GET /client/v4/accounts/:acct/storage/kv/namespaces/:ns/values/:key`, `Bearer` API token; missing key → `null`) |
| `HttpTenantDOClient` | the **DO port**: `POST <edgeInternalUrl>/provision` with the service token; a non-2xx fails closed before the read-back |
| `HttpEdgeReadback` | the **same-colo read-back port**: `GET <edgeInternalUrl>/kv/:key` answered by the same colo that ran provision; read-only by contract (`put` throws) |
| `createEdgeProvisioner(cfg)` | composes the three into a `TenantProvisioner` from an `EdgeProvisionerConfig` (CF API token, account/namespace ids, internal route URL + service token, `rpcBaseUrl`) |

Tokens are sent only as `Authorization: Bearer …` and never appear in
error messages or logs. `test/edge-client.test.ts` runs the full sequence
against a local `node:http` fake of both endpoints — no external network —
and proves the off-request property: invoice creation issues **zero** edge
calls; the 10-confirmation watcher pass triggers exactly one
`kv.put → tenantdo.provision → edge.readback` sequence.

Tokens follow the Stage 0 derivation (`spec/storefront.md`):
`sub_ + base58(SHA-256(secret ‖ "mnr-invoice-token-v1" ‖ invoice_id))`;
only the hash is stored, the raw token is recomputed on demand and shown
for 7 days after payment.

## Differences from Stage 0 (`crates/relay/src/billing.rs`)

Stage 0 bills from inside the relay: 24 h invoices, tiered confirmations
(1/2/5/10 by USD value), no provisioning. Stage 1 §5 moves billing to its
own box with a uniform 30-min quote lock, a flat <2% underpayment rule, a
uniform 10-confirmation gate, and KV/TenantDO provisioning. The watcher
semantics (created-after rule, pool included in `seen_atomic`, fail-closed
errors, split-payment confirmation depth) are deliberately carried over.