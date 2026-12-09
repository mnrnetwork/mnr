# Recorded monerod fixtures

Real monerod RPC responses used by the Stage 1 test suites (goal #2252,
plan §8). No fixture here was hand-written or synthesised; each one is a
verbatim response body captured from a running daemon.

## `stagenet/`

Recorded 2026-12-08 from a **task-local** monerod on the loopback interface
only — no external RPC host was contacted. The daemon was the official
SHA-256-verified mac/arm64 v0.18.5.5 binary running:

```
monerod --stagenet --offline --restricted-rpc \
        --rpc-bind-ip 127.0.0.1 --rpc-bind-port 18091
```

- Node version: `Monero 'Fluorine Fermi' (v0.18.5.5-release)`
- Binary SHA-256: `677be0ab6a985811fac2612d076d1fa491a418679f979e8959a8c58c0a55d39d`
- Network: `stagenet`, offline, restricted RPC
- Chain: genesis-only (`top_block_hash`
  `76ee3cc98646292206cd3e86f74d88b4dcc1d937088645e9b0cbca84b7ce74eb`,
  `get_block_count` 1)

Layout: `json_rpc/<key>.{request.json,response.json,http.status,http.headers}`
and the same under `legacy/` for legacy endpoints (`*.response.bin` when the
endpoint is binary). `capture.sh` is the exact capture script;
`meta.json` records node identity, capture method and the sample gaps with
their recovery conditions. Re-run with:

```
BASE=http://127.0.0.1:18091 bash tests/fixtures/stagenet/capture.sh
```

### Known gaps (see `stagenet/meta.json` for the full evidence)

- The legacy epee binary streams `/get_blocks.bin`, `/get_hashes.bin`,
  `/get_outs.bin`, `/get_o_indexes.bin` returned HTTP 400 with an empty body
  from this daemon (reproduced restricted and unrestricted, JSON and minimal
  epee-binary request bodies). Their method *classification* is still
  replayed; a successful binary sample needs a synced node with
  wallet-generated requests.
- `get_output_distribution` returns `-5 Failed to get output distribution`
  on the genesis-only chain.
- No non-coinbase transactions or mempool exist offline, so there are no
  `/get_transactions` or `/send_raw_transaction` stagenet samples.

## `../crates/core/fixtures/mainnet/` (reused, not duplicated)

The repo already carries provenance-documented mainnet captures from
2026-09-04 (`xmr-node.cakewallet.com:18081`, see that directory's README):
`get_info`, `get_last_block_header`, `get_fee_estimate`, `get_block` and
`get_transactions` samples used by `mnr-core::wire` / `mnr-core::hash` tests
and by the nightly integration fixture node. The gateway replay suite reads
those files in place rather than copying them, so there is one source of
truth and one provenance record.

## Consumers

- `apps/edge/test/fixtures.replay.test.ts` — replay suite: method
  classification over the captured methods, `get_info` normalisation on the
  mainnet + stagenet payloads, quorum-tip computation over the recorded tip
  hashes, and a reorg epoch bump replayed through `HealthEngine` with the
  real probe responses.
- `apps/edge/test/gateway.test.ts` and `health.test.ts` — behavioural suites
  for the same modules (auth, buckets, cache, dispatch, alarm/re-arm).
