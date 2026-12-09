#!/usr/bin/env node
// Forked-chain monerod stand-in for the stale-snapshot fork chaos test.
//
// Two of these replace tunnel-a/tunnel-b, so 2 of 3 nodes agree on a tip
// `--height` blocks behind the real chain (and on a different hash). The
// HealthProber must then treat the forked tip as the quorum tip, detect the
// reorg and bump the cache epoch (plan §3.5). Node-c keeps the real chain.
//
// Usage: node fork-sim.mjs --port 18091 --height 12345 --hash <64 hex>

import { createServer } from 'node:http';

const arg = (name, fallback) => {
  const i = process.argv.indexOf(`--${name}`);
  return i > 0 && process.argv[i + 1] ? process.argv[i + 1] : fallback;
};

const PORT = Number(arg('port', '18091'));
const HEIGHT = Number(arg('height', '1'));
const HASH = arg('hash', 'f'.repeat(64));
const ID = arg('id', `fork-${PORT}`);

const info = {
  adjusted_time: Math.floor(Date.now() / 1000),
  alt_blocks_count: 1,
  busy_syncing: false,
  height: HEIGHT,
  mainnet: false,
  nettype: 'stagenet',
  offline: false,
  restricted: true,
  stagenet: true,
  status: 'OK',
  synchronized: true,
  target_height: 0,
  top_block_hash: HASH,
};

const header = {
  block_header: {
    depth: 0,
    difficulty: 1,
    hash: HASH,
    height: HEIGHT,
    major_version: 16,
    minor_version: 16,
    nonce: 0,
    prev_hash: 'e'.repeat(64),
    reward: 0,
    timestamp: Math.floor(Date.now() / 1000),
  },
  status: 'OK',
  untrusted: false,
};

const send = (res, status, body) => {
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(JSON.stringify(body));
};

const server = createServer((req, res) => {
  let raw = '';
  req.on('data', (c) => (raw += c));
  req.on('end', () => {
    if (req.method === 'POST' && new URL(req.url, 'http://x').pathname === '/json_rpc') {
      let body = {};
      try {
        body = raw ? JSON.parse(raw) : {};
      } catch {
        /* ignore */
      }
      if (body.method === 'get_info') return send(res, 200, { id: body.id ?? '0', jsonrpc: '2.0', result: info });
      if (body.method === 'get_last_block_header') {
        return send(res, 200, { id: body.id ?? '0', jsonrpc: '2.0', result: header });
      }
      return send(res, 200, { id: body.id ?? '0', jsonrpc: '2.0', error: { code: -32601, message: 'fork-sim' } });
    }
    const path = new URL(req.url, 'http://x').pathname;
    if (path === '/get_info') return send(res, 200, info);
    if (path === '/getheight' || path === '/get_height') return send(res, 200, { height: HEIGHT, status: 'OK' });
    return send(res, 404, { status: 'ERROR', error: 'fork-sim: unknown path' });
  });
});

server.listen(PORT, '127.0.0.1', () => {
  console.log(`fork-sim ${ID} on 127.0.0.1:${PORT} height=${HEIGHT} hash=${HASH.slice(0, 16)}…`);
});
