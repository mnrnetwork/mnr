/**
 * `methods.ts` — the Stage 1 method policy table (plan §3.3).
 *
 * TypeScript mirror of the canonical Rust table in `crates/core/src/policy.rs`
 * (which is verified against monerod's endpoint registry). Same classes, same
 * labels, same tip-safety depth, same deny-by-default allow-list property.
 * The Rust table stays canonical for the relay; this one drives the Worker.
 *
 * Stage 0 overrides that also apply here (CLAUDE.md / policy.rs header):
 *  - Response headers are `Mnr-*`, not the plan's `X-Gateway-*`
 *    (`Mnr-Relayed: k/n`, `Mnr-Verify: none`, `Mnr-Upstream: <id>`).
 */

export enum Class {
  Immutable = 'IMMUTABLE',
  ImmutableConditional = 'IMMUTABLE-CONDITIONAL',
  Swr = 'SWR',
  PassthroughStream = 'PASSTHROUGH-STREAM',
  Passthrough = 'PASSTHROUGH',
  Broadcast = 'BROADCAST',
  NotDaemon = 'NOT-DAEMON',
  Deny = 'DENY',
}

export type Transport = 'json-rpc' | 'legacy';

/** Distance from the quorum tip inside which data is never cached (plan §3.3). */
export const TIP_SAFETY_DEPTH = 10;

/** SWR response headers: staleness bound <=6 s normal, <=15 s on error. */
export const SWR_CACHE_CONTROL =
  'max-age=1, stale-while-revalidate=5, stale-if-error=15';

/** get_info fields that are node-specific and normalised away (plan §3.3). */
export const SWR_NORMALIZE_FIELDS: readonly string[] = [
  'incoming_connections_count',
  'outgoing_connections_count',
  'white_peerlist_size',
  'update_available',
  'start_time',
];

export interface Policy {
  method: string;
  transport: Transport;
  class: Class;
  /** Per-node dispatch timeout in ms; 0 = never dispatched. */
  timeout_ms: number;
  /** Wallet-RPC hint returned with -32601 for NOT-DAEMON methods. */
  hint?: string;
}

const WALLET_HINT =
  'wallet-rpc method, not a daemon method; run monero-wallet-rpc locally and point it at this gateway';

const immutable = (method: string, transport: Transport = 'json-rpc'): Policy => ({
  method,
  transport,
  class: Class.Immutable,
  timeout_ms: 3000,
});

const swr = (method: string, transport: Transport = 'json-rpc'): Policy => ({
  method,
  transport,
  class: Class.Swr,
  timeout_ms: 1500,
});

const txConditional = (method: string, transport: Transport): Policy => ({
  method,
  transport,
  class: Class.ImmutableConditional,
  timeout_ms: 5000,
});

const outputsConditional = (method: string, transport: Transport): Policy => ({
  method,
  transport,
  class: Class.ImmutableConditional,
  timeout_ms: 10_000,
});

const stream = (method: string): Policy => ({
  method,
  transport: 'legacy',
  class: Class.PassthroughStream,
  timeout_ms: 60_000,
});

const passthrough = (method: string, transport: Transport): Policy => ({
  method,
  transport,
  class: Class.Passthrough,
  timeout_ms: 3000,
});

const broadcast = (method: string, transport: Transport): Policy => ({
  method,
  transport,
  class: Class.Broadcast,
  timeout_ms: 5000,
});

const deny = (method: string, transport: Transport): Policy => ({
  method,
  transport,
  class: Class.Deny,
  timeout_ms: 0,
});

const notDaemon = (method: string): Policy => ({
  method,
  transport: 'json-rpc',
  class: Class.NotDaemon,
  timeout_ms: 0,
  hint: WALLET_HINT,
});

/**
 * The allow-list. Order follows plan §3.3: immutable, immutable-conditional,
 * SWR, passthrough-stream, passthrough, broadcast, not-daemon, deny.
 * Anything not listed is DENIED (allow-list only).
 */
export const TABLE: readonly Policy[] = [
  // ── IMMUTABLE (hash-verified, cacheable below the tip safety line) ──
  immutable('get_block'),
  immutable('get_block_header_by_height'),
  immutable('get_block_header_by_hash'),
  immutable('get_block_headers_range'),
  immutable('on_get_block_hash'),
  immutable('getblock'),
  immutable('getblockheaderbyhash'),
  immutable('getblockheaderbyheight'),
  immutable('getblockheadersrange'),
  immutable('on_getblockhash'),
  // ── SWR (consensus state; staleness <=6 s normal / <=15 s error) ──
  swr('get_info'),
  swr('/get_info', 'legacy'),
  swr('/getinfo', 'legacy'),
  swr('/get_height', 'legacy'),
  swr('/getheight', 'legacy'),
  swr('get_height'),
  swr('get_block_count'),
  swr('getblockcount'),
  swr('get_last_block_header'),
  swr('getlastblockheader'),
  swr('get_fee_estimate'),
  swr('hard_fork_info'),
  swr('get_version'),
  // ── IMMUTABLE-CONDITIONAL (txs / outputs) ──
  txConditional('/get_transactions', 'legacy'),
  txConditional('/gettransactions', 'legacy'),
  outputsConditional('/get_outs.bin', 'legacy'),
  outputsConditional('/get_outs', 'legacy'),
  outputsConditional('/get_o_indexes.bin', 'legacy'),
  outputsConditional('/get_output_distribution.bin', 'legacy'),
  outputsConditional('get_output_distribution', 'json-rpc'),
  outputsConditional('get_output_histogram', 'json-rpc'),
  // ── PASSTHROUGH-STREAM (epee binary; streamed body-through) ──
  stream('/get_blocks.bin'),
  stream('/getblocks.bin'),
  stream('/get_blocks_by_height.bin'),
  stream('/getblocks_by_height.bin'),
  stream('/get_hashes.bin'),
  stream('/gethashes.bin'),
  // ── PASSTHROUGH (mempool & friends; annotated, never cached) ──
  // monerod registers /get_transaction_pool only as a legacy path (and gates
  // it on !m_restricted); the relay serves it from public nodes, so the edge
  // passes it through uncached like its hash siblings.
  passthrough('/get_transaction_pool', 'legacy'),
  passthrough('/get_transaction_pool_hashes.bin', 'legacy'),
  passthrough('/get_transaction_pool_hashes', 'legacy'),
  passthrough('/get_transaction_pool_stats', 'legacy'),
  passthrough('/is_key_image_spent', 'legacy'),
  passthrough('/get_public_nodes', 'legacy'),
  passthrough('/get_limit', 'legacy'),
  passthrough('get_txpool_backlog', 'json-rpc'),
  passthrough('get_txids_loose', 'json-rpc'),
  // ── BROADCAST (writes fan out; >=1 OK wins; Mnr-Relayed: k/n) ──
  broadcast('/send_raw_transaction', 'legacy'),
  broadcast('/sendrawtransaction', 'legacy'),
  broadcast('send_raw_transaction', 'json-rpc'),
  // ── NOT-DAEMON (wallet-RPC methods: -32601 + hint) ──
  notDaemon('check_tx_key'),
  notDaemon('check_tx_proof'),
  notDaemon('check_spend_proof'),
  notDaemon('check_reserve_proof'),
  // ── DENY (admin / mining / logging / restricted-gated) ──
  // relay_tx is DENY, not BROADCAST: plan §3.3 withdrew the earlier BROADCAST
  // draft row and docs/method-policy.md lists it restricted-gated. monerod
  // registers it behind !m_restricted, so no node in the --restricted-rpc mesh
  // can serve it; raw-tx submission goes through send_raw_transaction instead.
  deny('relay_tx', 'json-rpc'),
  deny('/get_alt_blocks_hashes', 'legacy'),
  deny('/start_mining', 'legacy'),
  deny('/stop_mining', 'legacy'),
  deny('/mining_status', 'legacy'),
  deny('/save_bc', 'legacy'),
  deny('/get_peer_list', 'legacy'),
  deny('/set_log_hash_rate', 'legacy'),
  deny('/set_log_level', 'legacy'),
  deny('/set_log_categories', 'legacy'),
  deny('/stop_daemon', 'legacy'),
  deny('/get_net_stats', 'legacy'),
  deny('/set_limit', 'legacy'),
  deny('/out_peers', 'legacy'),
  deny('/in_peers', 'legacy'),
  deny('/update', 'legacy'),
  deny('/pop_blocks', 'legacy'),
  deny('get_connections', 'json-rpc'),
  deny('get_bans', 'json-rpc'),
  deny('set_bans', 'json-rpc'),
  deny('banned', 'json-rpc'),
  deny('flush_txpool', 'json-rpc'),
  deny('sync_info', 'json-rpc'),
  deny('prune_blockchain', 'json-rpc'),
  deny('get_coinbase_tx_sum', 'json-rpc'),
  deny('get_alternate_chains', 'json-rpc'),
  deny('flush_cache', 'json-rpc'),
  deny('get_block_template', 'json-rpc'),
  deny('getblocktemplate', 'json-rpc'),
  deny('get_miner_data', 'json-rpc'),
  deny('calc_pow', 'json-rpc'),
  deny('add_aux_pow', 'json-rpc'),
  deny('submit_block', 'json-rpc'),
  deny('submitblock', 'json-rpc'),
  deny('generateblocks', 'json-rpc'),
];

const BY_METHOD = new Map(TABLE.map((p) => [p.method, p]));

export const DENY_FALLBACK: Policy = {
  method: '<unknown>',
  transport: 'json-rpc',
  class: Class.Deny,
  timeout_ms: 0,
};

/** Look up a method; `undefined` means "not on the allow-list" → deny. */
export function lookup(method: string): Policy | undefined {
  return BY_METHOD.get(method);
}

/** Look up a method, defaulting to the deny fallback for anything unknown. */
export function lookupOrDeny(method: string): Policy {
  return BY_METHOD.get(method) ?? DENY_FALLBACK;
}

/**
 * Normalise node-specific fields out of a normalised SWR JSON-RPC result
 * (get_info and friends). Pure; unit-tested.
 */
export function normalizeSwrResult<T extends Record<string, unknown>>(result: T): T {
  const out = { ...result };
  for (const f of SWR_NORMALIZE_FIELDS) delete out[f];
  return out;
}