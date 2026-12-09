# Monero RPC Gateway — Stage 1 Operations (public)

| | |
|---|---|
| **Status** | Public operations document for the Stage 1 gateway. Companion to `stage1-gateway-development-plan.md`; the section numbers below are the ones that plan cross-references (§4 availability commitment, §5 consistency window, §7 incidents and degraded mode). |
| **Date** | 2026-12-09 |
| **What this page is** | The operational numbers the service commits to and how it behaves under failure. The canonical private business-operations document holds pricing detail, treasury procedures and the full tier table; this page does not restate them and must not drift from them. |

---

## 1. Scope boundary (stated on the website and in the ToS)

- **In scope:** the `monerod` daemon RPC — `/json_rpc`, the legacy `/get_*` endpoints, and the epee binary endpoints `/get_blocks.bin`, `/get_blocks_by_height.bin`, `/get_hashes.bin`, `/get_outs.bin`, `/get_o_indexes.bin`, `/get_transactions`, `/send_raw_transaction`, and the rest of the daemon allow-list in the method policy table (Development Plan §3.3).
- **Out of scope, permanently:** `monero-wallet-rpc`. It is stateful, holds view/spend keys, and cannot be multiplexed at an edge. Wallet-rpc methods (`check_tx_key`, `check_tx_proof`, `check_spend_proof`, `check_reserve_proof`, and every other non-daemon method) are not provided: the gateway answers them with `-32601 method not found` and a hint pointing at the customer's own wallet software. Customers run their own wallet (CLI/GUI/`monero-wallet-rpc`/`monero-lws`) and point it at the gateway as its daemon.

## 2. Logging policy

The phrase used everywhere — website, ToS, docs — verbatim:

> **No application-level request logging, no accounts, no KYC.**

Not "zero-log", not "zero-knowledge". The defined policy behind the phrase (Development Plan §3.6):

| Data | Retained? | Notes |
|---|---|---|
| Request path (contains the token) | Never | Logpush is not enabled; the Worker URL never reaches `console.log`. Error paths log only `sha256(token)[:8]` as a tenant handle. |
| Client IP | Not written by the gateway | Cloudflare's own edge metadata is outside our control and is disclosed as such on the privacy page. |
| Per-request records | No | — |
| Aggregate metrics | Planned, not shipped in Stage 1 | The design is counts, latency histograms, cache hit ratio, per-tenant quota usage, per-method counts (90 d retention), with tenant id in quota metrics for billing, never with IP or payload. No metrics are collected today: `metrics.ts` writes only when the optional `ANALYTICS` Analytics Engine binding is configured, and `wrangler.toml` does not configure it. |
| Error samples | Planned, not shipped in Stage 1 | The design is 1% sampled error bodies with token-hash prefix, method and upstream status (7 d retention). There is no sampling code in `apps/edge/src` today, so no error bodies are retained. |
| Node side | — | `monerod` log level 0; `cloudflared` access logs off; nodes see only the tunnel origin, never client IPs. |

## 3. No-account model and Free-tier abuse

There are no accounts and no identity collection; the token is the only credential. Because there is no KYC, Free-tier abuse is limited by quota, not identity: issuance is throttled per client and a relay-wide daily ceiling bounds the total. If abuse appears at the M6 review, the Free tier falls back to a zero-amount 7-day trial (§3.1 fallback).

## 4. Availability commitment (SLA)

| Tier | Commitment |
|---|---|
| Free | none |
| Pro | 99.5% monthly measured availability, service credits |
| Business | **99.9%** monthly measured availability, service credits |
| Sovereign | 99.9%+ negotiated per contract, dedicated prober |

Platform target: 99.9% measured monthly availability, reviewed monthly. A 99.99% figure is not credible with three nodes and one edge and is not offered; the 99.9% cap exists because Cloudflare is the single vendor on the request path and we own that number (Cloudflare outages are not excluded — see below).

**Measurement (as it runs today):** the shipped availability measurement is `mnr.network/src/status.ts` — a per-minute Cloudflare Cron Trigger from a **single** edge vantage point (the `cf-ray` colo is recorded) that calls only `/get_height` and `/healthz`, with an 8 s timeout (`TIMEOUT_MS = 8000`) and one 5 s retry (`RETRY_DELAY_MS = 5000`). A minute counts as available when the state is `up`, `degraded` or `stale`; availability = (up + degraded + stale) / (up + degraded + stale + down). There is no 3 s latency threshold in this measurement.

**Probe design and credits — planned, not implemented in Stage 1:** the 30 s / three-region (EU, NA, APAC) probe calling `get_height`, `get_block_header_by_height` (tip − 20) and a `send_raw_transaction` dry run, and the automatic service-credit table below, are the committed design for a later stage. Neither is present in Stage 1: no 3-region prober exists and `services/billing/src` contains no credit logic.

**Exclusions:** announced maintenance (≤ 4 h/month, announced ≥ 48 h ahead), customer-side over-quota responses (429), and Monero network events (hard forks, chain-wide reorgs, RandomX changes) for the duration of the event. Cloudflare outages are **not** excluded.

**Service credits** are automatic extensions of `valid_until` (no claim needed), applied in the first week of the following month:

| Monthly availability | Pro (target 99.5%) | Business (target 99.9%) |
|---|---|---|
| < target but ≥ 99.0% | +7 days service | +7 days service |
| < 99.0% but ≥ 95.0% | +15 days | +1 month |
| < 95.0% | +1 month | +2 months |

## 5. Data freshness and consistency windows

**Consensus-state staleness bounds (published as such):** `get_info`, `get_height` (JSON-RPC and legacy), `get_block_count` (JSON-RPC `get_block_count` and legacy `getblockcount`), `get_last_block_header`, `get_fee_estimate`, `hard_fork_info` and `get_version` are served under `Cache-Control: max-age=1, stale-while-revalidate=5, stale-if-error=15`. The resulting bounds are **at most 6 s old in normal operation and at most 15 s during an upstream error**. Marketing says "at most 6 s old (15 s during upstream errors)" — never "real-time", never "zero stale data".

**KV consistency window:** Cloudflare KV propagation is ≤ 60 s, and the Worker adds an isolate-memory auth cache of 30 s on top (`apps/edge/src/auth.ts` `AUTH_CACHE_TTL_MS = 30_000`, honoured in `kvLookup` at auth.ts:106). Consequence, stated here and in the ToS: a revoked or expired tenant may be served for **up to ~90 s** after the change takes effect in the source of truth — ≤ 60 s KV propagation plus the 30 s isolate auth cache. Accepted for v1. Provisioning latency is hidden by having the billing service write KV first and return the `rpc_url` only after a read-back succeeds from the same colo, so the window applies to revocation, not to activation.

## 6. Support

| Tier | First response |
|---|---|
| Free | docs + community; none committed |
| Pro | email, 2 business days |
| Business | email, 8 business hours; incident webhooks (phase 2) |
| Sovereign | direct channel, named contact; 2 h, 24/7 for incidents |

Customers are identified by token-hash prefix (first 8 characters of `sha256(token)`) or invoice id, never by the full token. Support cannot see request contents, because there are none (§2).

## 7. Incidents and degraded mode

**Quorum tip** = the highest height reported by a majority (≥ 2 of 3) of nodes whose `top_block_hash` agrees at that height, computed by the HealthProber alarm loop (Development Plan §3.5).

**Degraded mode.** If no majority exists, the gateway enters degraded mode:

- SWR and IMMUTABLE classes are served from the node with the highest reported height;
- IMMUTABLE cache writes are suspended (the cache may only serve entries written while quorum held);
- an incident is opened — operate this as a runbook step: the operator checks first against Monero network news (fork? attack?) and pages at Sev-1 when all three nodes disagree. No code path opens an incident: `apps/edge/src` and `services/billing/src` contain no incident, PagerDuty or webhook hook (Development Plan §2 lists PagerDuty as deliberately absent in v1), so opening, paging and closing the incident are manual;
- once resolution is confirmed, the cache epoch is bumped once by the operator and a post-mortem is written. There is no automatic epoch bump on resolution — the only epoch bump in code is the prober's reorg path (depth ≤ 20, Development Plan §3.5); a resolution bump is a manual `GatewayState` epoch write.

**Node loss.** With one node offline the mesh runs on two nodes; the prober then requires those two to agree, and if they do not, highest height wins with cache writes suspended. A node showing unexplained behaviour is rebuilt from snapshot rather than debugged in place.

**Reorgs.** The prober auto-purges cached data for reorgs up to depth 20 by epoch bump; a reorg deeper than that is handled by a manual global epoch bump plus an announcement.

**Snapshot expiry.** The Worker refuses health snapshots older than 60 s. When no fresh snapshot exists the read classes — SWR, IMMUTABLE, IMMUTABLE-CONDITIONAL and PASSTHROUGH — return HTTP 503 with JSON-RPC error `-32000 "no healthy nodes"` until the prober writes a fresh snapshot (`dispatch.ts:55` `getSnapshot` returns a `fallback` source, `dispatch.ts:94` `rankNodes` returns an empty list, `index.ts:290-295` synthesises the 503). There is **no round-robin read fallback**: round-robin over the configured node list (`fallbackNodes()`) applies only to PASSTHROUGH-STREAM and BROADCAST. There is also no "loud metric" today — `metrics.ts` writes only when the optional `ANALYTICS` binding exists, and `wrangler.toml` does not configure it — so a dead prober means reads fail closed with 503 and are visible to clients, not alerted.

**Pruned node.** node-c (pruned) participates only in PASSTHROUGH-STREAM routing, and only when the request carries `prune=true` (`wantsPruned`, `index.ts:389-391`). It never participates in reads or broadcast: `rankNodes` is called with `allowPruned=false` for every read class (`index.ts:228`) and for broadcast (`broadcast.ts:34`).

**Severity and post-mortems.** Sev-1: gateway unusable for most tenants or data-integrity risk (page immediately, notice ≤ 15 min, hourly updates). Sev-2: degraded — elevated errors, single-node loss with failover working, billing down (acknowledge ≤ 30 min in business hours). Sev-3: minor, fixed in the next release. Every Sev-1 and every Sev-2 lasting over 1 h gets a written post-mortem within 5 business days, published with tenant identifiers and topology details removed.

## 9. Published vs shipped (Stage 1)

The figures above and on the marketing site are the committed design. This table lists the gaps between what is published and what the shipped Stage 1 code actually does. No published price or allowance figure is changed here — this is where they differ from the code.

| Item | Published | Shipped in Stage 1 | Where |
|---|---|---|---|
| Free burst | 5 req/s nominal | 2 req/s (`DEFAULT_TIERS`) | `apps/edge/src/types.ts:31-36`; no `TIERS` override in `apps/edge/wrangler.toml` |
| Pro burst | 25 req/s nominal | 10 req/s | same |
| Business / Sovereign burst | not named in the published tier table | business 50 req/s, sovereign 100 req/s | same |
| Free allowance | 500k work units / month | 10,000 requests / day, request-counted (no WU) | `apps/edge/src/types.ts:32` |
| Pro allowance | 10M work units / month | 500,000 requests / day, request-counted (no WU) | `apps/edge/src/types.ts:33` |
| WU metering | 1 light request = 1 WU, 20 WU per MB of stream | Not implemented: no work-unit accounting in `apps/edge` or `services/billing` | grep `work.unit|work_unit|WU` over both trees is empty |
| Stream concurrency | Free 1, Pro 3 concurrent sync streams | Not enforced: no per-tenant stream counter in the Worker | `apps/edge/src/index.ts` `dispatchStream` (no gate) |
| Legacy `/get_height` | in the in-scope daemon set | absent from the method table; falls to `DENY_FALLBACK` | `apps/edge/src/methods.ts:223-228` (table registers `get_height` legacy only as un-prefixed; legacy dispatch names it `'/get_height'`) |
| Legacy `/getinfo` | in the in-scope daemon set | absent from the table; falls to `DENY_FALLBACK` | same |
| Aggregate metrics | 90 d retention | Not collected: `ANALYTICS` binding unset | `apps/edge/src/metrics.ts`; `wrangler.toml:60` |
| Error samples | 1% sampled, 7 d | Not collected: no sampling code | `apps/edge/src` (no sampler) |
| Availability measurement | 30 s / 3 regions / 3 calls, 3 s threshold | per-minute / 1 vantage, `/get_height` + `/healthz`, 8 s timeout + one 5 s retry, up+degraded+stale counted available | `mnr.network/src/status.ts` |
| Service credits | automatic `valid_until` extension | Not implemented | `services/billing/src` (no credit logic) |
