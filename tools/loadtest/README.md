# tools/loadtest — Stage 1 k6 Load & Resilience Suite (plan §8)

Three k6 scenarios matching `docs/stage1-gateway-development-plan.md` §8:

| Script | Profile | What it verifies |
|---|---|---|
| `get-info-storm.js` | 2,000 req/s `get_info` SWR storm with incrementing JSON-RPC `id`s | Cache hit ratio (`mnr-cache: hit`), zero 5xx, `id` echo fidelity, p95 latency |
| `wallet-sync-replay.js` | 20 concurrent wallet-sync VUs (`get_blocks.bin`, `get_block_headers_range`) | Zero 5xx + binary payload integrity under concurrent streaming (use Sovereign token for 20 VUs or `MNR_SYNC_VUS=3` for Pro) |
| `mixed-tenant.js` | Mixed Free + Pro tenant profile (3× steady-state + Free burst 429 check) | No cross-tenant interference, Free burst trips HTTP 429 + JSON-RPC `-32005` |

## Usage

```bash
export MNR_BASE_URL="https://rpc.mnr.network"   # or http://127.0.0.1:8787
export MNR_TOKEN="sub_..."                      # Pro/Business/Sovereign token for high RPS
export MNR_FREE_TOKEN="sub_..."                 # Free token for 429 burst check (mixed-tenant.js)

k6 run tools/loadtest/get-info-storm.js
k6 run tools/loadtest/wallet-sync-replay.js
k6 run tools/loadtest/mixed-tenant.js
```

Tune target rate or duration without editing scripts:
```bash
MNR_TARGET_RPS=500 MNR_DURATION=30s k6 run tools/loadtest/get-info-storm.js
```
