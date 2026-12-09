#!/usr/bin/env node
// Recorded-fixture monerod stand-in for the nightly fallback.
//
// When the stagenet chain has not synced within the nightly budget, the
// integration job serves the *recorded* mainnet fixtures already committed
// under crates/core/fixtures/mainnet/ from three local ports, so the Worker
// (miniflare) still exercises auth → policy → cache → quorum → dispatch.
//
// This is explicitly a recorded-mainnet fixture, NOT a fresh stagenet
// recording; a live nightly uploads genuine stagenet get_info /
// get_last_block_header responses as an artifact for the unit suite.
//
// WIRE CONTRACT (mirrors what production actually sends, fact #2665):
//   * every json-rpc method arrives as POST /json_rpc with a JSON-RPC body
//     (index.ts:297,302) and every legacy method arrives as POST on the
//     legacy wire path (wirePath = '/' + first path segment), so the legacy
//     endpoints answer on BOTH POST and GET (GET stays for manual probing and
//     for mnr.network/src/status.ts, which probes GET /get_height + /healthz).
//   * monerod answers POST / (bare host, no path) with 404 — reproduced here;
//     anything unknown is a 404 too.
//   * .bin endpoints answer application/octet-stream like monerod's epee
//     binary endpoints (an empty 4-byte count blob).
//   * GET /healthz answers the node-agent success shape
//     (infra/ansible/roles/node_agent/files/healthz.py) — the prober surface.
//
// Usage: node fixture-node.mjs --port 18081 --id a
//   env MNR_FIXTURE_LOG=/path/headers.jsonl   (append one line per request)
//   env MNR_FIXTURE_ACCESS=1                  (require the Cloudflare Access
//                                              service-token pair on every RPC
//                                              path; 403 without it)
//   env MNR_FIXTURE_ACCESS_ID / _SECRET       (optional: require exact values
//                                              instead of mere presence)

import { createServer } from 'node:http';
import { appendFileSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const fixtures = join(here, '..', '..', 'crates', 'core', 'fixtures', 'mainnet');

const arg = (name, fallback) => {
  const i = process.argv.indexOf(`--${name}`);
  return i > 0 && process.argv[i + 1] ? process.argv[i + 1] : fallback;
};

const PORT = Number(arg('port', process.env.MNR_FIXTURE_PORT || '18081'));
const NODE_ID = arg('id', process.env.MNR_FIXTURE_ID || 'a');
const LOG = process.env.MNR_FIXTURE_LOG || '';
const ACCESS = process.env.MNR_FIXTURE_ACCESS === '1';
const ACCESS_ID = process.env.MNR_FIXTURE_ACCESS_ID || 'fixture-client-id';
const ACCESS_SECRET = process.env.MNR_FIXTURE_ACCESS_SECRET || 'fixture-client-secret';

const readJson = (name) => JSON.parse(readFileSync(join(fixtures, name), 'utf8'));
const getInfoDoc = readJson('get_info.json');
const lastHeaderDoc = readJson('get_last_block_header.json');
const feeDoc = readJson('get_fee_estimate.json');
const txsDoc = readJson('txs-mempool.json');
const block0 = readJson('block-0.json');
const block1 = readJson('block-1.json');

const info = getInfoDoc.result ?? getInfoDoc;
const lastHeader = lastHeaderDoc.result ?? lastHeaderDoc;
const mempool = txsDoc.result ?? txsDoc;
const height = Number(info.height || lastHeader.block_header?.height || 0);

// Legacy JSON endpoints, answering on POST (production) and GET (probing).
const LEGACY_JSON = new Set([
  '/get_info',
  '/getheight',
  '/get_height',
  '/getblockcount',
  '/get_block_count',
  '/getlastblockheader',
  '/get_last_block_header',
  '/get_fee_estimate',
  '/hard_fork_info',
  '/get_version',
  '/gettransactions',
  '/get_transactions',
  '/is_key_image_spent',
  '/get_public_nodes',
  '/get_limit',
  '/send_raw_transaction',
  '/sendrawtransaction',
  '/get_transaction_pool',
  '/get_transaction_pool_hashes',
  '/get_transaction_pool_stats',
]);

// Legacy epee-binary endpoints (same bodies on POST and GET).
const LEGACY_BIN = new Set([
  '/get_blocks.bin',
  '/getblocks.bin',
  '/get_blocks_by_height.bin',
  '/getblocks_by_height.bin',
  '/get_hashes.bin',
  '/gethashes.bin',
  '/get_outs.bin',
  '/get_outs',
  '/get_o_indexes.bin',
  '/get_output_distribution.bin',
  '/get_transaction_pool_hashes.bin',
]);

/** monerod answers an unknown path with 404; so does this stand-in. */
const RPC_PATHS = new Set(['/json_rpc', ...LEGACY_JSON, ...LEGACY_BIN]);

function logRequest(kind, headers) {
  if (!LOG) return;
  appendFileSync(
    LOG,
    JSON.stringify({ ts: Date.now(), node: NODE_ID, kind, headers }) + '\n',
  );
}

function send(res, status, payload) {
  const body = JSON.stringify(payload);
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(body);
}

function sendBinary(res, buf) {
  res.writeHead(200, {
    'content-type': 'application/octet-stream',
    'content-length': buf.length,
  });
  res.end(buf);
}

function rpcResult(id, result) {
  return { id: id ?? '0', jsonrpc: '2.0', result };
}

function legacyBody() {
  // monerod's legacy GET /get_info returns the result fields at top level.
  return { ...info };
}

/** Empty epee blob: a 4-byte little-endian count of zero entries. */
const EMPTY_BLOB = Buffer.from([0x00, 0x00, 0x00, 0x00]);

function poolStats() {
  // Stand-in for monerod's get_transaction_pool / _stats result. The recorded
  // fixture set carries no pool recording, so the counts stay empty.
  return {
    status: 'OK',
    untrusted: false,
    start_height: Math.max(0, height - 1),
    end_height: height,
    top_status: 'OK',
    returned_height: height,
    input_indexing: false,
    output_indexing: false,
    ranked: false,
    txs_total: 0,
    txs_bytes: 0,
    txs_hashes: [],
    pruned: false,
    outputs: [],
  };
}

function jsonRpc(body) {
  const id = body?.id;
  const params = body?.params ?? {};
  switch (body?.method) {
    case 'get_info':
      return rpcResult(id, info);
    case 'get_last_block_header':
      return rpcResult(id, lastHeader);
    case 'get_block_count':
      return rpcResult(id, { count: height, status: 'OK' });
    case 'get_transaction_pool':
      return rpcResult(id, poolStats());
    case 'get_block': {
      const h = Number(params.height ?? params.block_height ?? 1);
      if (h === 0) return rpcResult(id, block0.result);
      if (h === 1) return rpcResult(id, block1.result);
      return {
        id: id ?? '0',
        jsonrpc: '2.0',
        error: { code: -32602, message: `fixture has no block ${h}` },
      };
    }
    case 'get_block_header_by_height': {
      const h = Number(params.height ?? 1);
      const doc = h === 0 ? block0 : block1;
      const bh = doc.result?.block_header;
      return bh
        ? rpcResult(id, { block_header: bh, status: 'OK' })
        : { id, jsonrpc: '2.0', error: { code: -32602, message: 'no header' } };
    }
    case 'get_version':
      // not recorded; constant from monerod v0.18.5.5
      return rpcResult(id, { release: true, status: 'OK', version: 196613 });
    case 'get_fee_estimate':
      return rpcResult(id, feeDoc.result ?? feeDoc);
    default:
      return {
        id: id ?? '0',
        jsonrpc: '2.0',
        error: { code: -32601, message: 'Method not found' },
      };
  }
}

/** Legacy wire body for a path, in the shape monerod returns on that path. */
function legacyResponse(path) {
  if (LEGACY_BIN.has(path)) return { binary: EMPTY_BLOB };
  switch (path) {
    case '/get_info':
      return { json: legacyBody() };
    case '/getheight':
    case '/get_height':
      return { json: { height, status: 'OK' } };
    case '/getblockcount':
    case '/get_block_count':
      return { json: { count: height, status: 'OK' } };
    case '/getlastblockheader':
    case '/get_last_block_header':
      return { json: lastHeader };
    case '/get_fee_estimate':
      return { json: feeDoc.result ?? feeDoc };
    case '/hard_fork_info':
      return { json: { version: 196613, enabled: true, window: 339, state: 'in_progress', vote: 'failed' } };
    case '/get_version':
      return { json: { release: true, status: 'OK', version: 196613 } };
    case '/gettransactions':
    case '/get_transactions':
      return {
        json: {
          status: mempool.status ?? 'OK',
          txs: mempool.txs ?? [],
          txs_as_json: mempool.txs_as_json ?? [],
          untrusted: mempool.untrusted ?? false,
        },
      };
    case '/is_key_image_spent':
      return { json: { status: 'OK', spent_keys: [] } };
    case '/get_public_nodes':
      return { json: { nodes: [] } };
    case '/get_limit':
      return { json: { status: 'OK', limit_up: 100, limit_down: 100 } };
    case '/send_raw_transaction':
    case '/sendrawtransaction':
      // stand-in tx hash; the fixture never validates the blob.
      return { json: { status: 'OK', tx_hash: 'f'.repeat(64) } };
    case '/get_transaction_pool_hashes':
      return { json: [] };
    case '/get_transaction_pool':
    case '/get_transaction_pool_stats':
      return { json: poolStats() };
    default:
      return null;
  }
}

const server = createServer((req, res) => {
  const url = new URL(req.url, `http://127.0.0.1:${PORT}`);
  const headers = { ...req.headers };
  let raw = '';
  req.on('data', (c) => (raw += c));
  req.on('end', () => {
    logRequest(`${req.method} ${url.pathname}`, headers);
    try {
      // node-agent probe surface: always reachable, never Access-gated.
      if (url.pathname === '/healthz') {
        if (req.method !== 'GET') {
          send(res, 405, { status: 'ERROR', error: 'method not allowed' });
          return;
        }
        send(res, 200, {
          status: 'ok',
          healthy: true,
          monerod: true,
          monerod_detail: {
            height,
            synchronized: true,
            status: 'OK',
          },
          disk_free_pct: 99.0,
        });
        return;
      }

      if (!RPC_PATHS.has(url.pathname)) {
        send(res, 404, { status: 'ERROR', error: 'fixture: unknown path' });
        return;
      }

      // Cloudflare Access in front of the tunnel (fact #2665 dimension (c)):
      // every RPC path requires the service-token pair when MNR_FIXTURE_ACCESS=1.
      if (ACCESS) {
        const id = headers['cf-access-client-id'];
        const secret = headers['cf-access-client-secret'];
        const idOk = id ? (process.env.MNR_FIXTURE_ACCESS_ID ? id === ACCESS_ID : true) : false;
        const secretOk = secret
          ? process.env.MNR_FIXTURE_ACCESS_SECRET
            ? secret === ACCESS_SECRET
            : true
          : false;
        if (!idOk || !secretOk) {
          send(res, 403, {
            status: 'ERROR',
            error: 'cf-access: missing service token headers',
          });
          return;
        }
      }

      if (req.method === 'POST' && url.pathname === '/json_rpc') {
        const body = raw ? JSON.parse(raw) : {};
        send(res, 200, jsonRpc(body));
        return;
      }

      // Legacy endpoints answer on any method monerod accepts (POST from the
      // Worker, GET from status.ts and manual probing).
      const legacy = legacyResponse(url.pathname);
      if (legacy) {
        if (legacy.binary) sendBinary(res, legacy.binary);
        else send(res, 200, legacy.json);
        return;
      }
      send(res, 404, { status: 'ERROR', error: 'fixture: unknown path' });
    } catch (err) {
      send(res, 500, { status: 'ERROR', error: String(err) });
    }
  });
});

server.listen(PORT, '127.0.0.1', () => {
  console.log(
    `fixture node ${NODE_ID} on 127.0.0.1:${PORT} height=${height} ` +
      `access=${ACCESS ? 'required' : 'off'} ` +
      `(recorded mainnet fixture: crates/core/fixtures/mainnet)`,
  );
});