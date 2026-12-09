#!/usr/bin/env node
// Fixed-latency HTTP proxy ("proxy shim" for the 2 s latency chaos test).
//
// Sits where cloudflared (tunnel-a) would be and delays every request by
// --delay-ms before forwarding it to the real monerod. This is the portable
// alternative to `tc netem`; tests/chaos/latency-2s.sh chooses it by default
// and uses tc only when MNR_LATENCY_MODE=tc.
//
// Usage: node delay-proxy.mjs --listen 18091 --target http://127.0.0.1:18081 --delay-ms 2000

import { createServer, request as httpRequest } from 'node:http';

const arg = (name, fallback) => {
  const i = process.argv.indexOf(`--${name}`);
  return i > 0 && process.argv[i + 1] ? process.argv[i + 1] : fallback;
};

const LISTEN = Number(arg('listen', '18091'));
const TARGET = new URL(arg('target', 'http://127.0.0.1:18081'));
const DELAY_MS = Number(arg('delay-ms', '2000'));

const server = createServer((req, res) => {
  let body = '';
  req.on('data', (c) => (body += c));
  req.on('end', () => {
    setTimeout(() => {
      const upstream = httpRequest(
        {
          hostname: TARGET.hostname,
          port: TARGET.port,
          path: req.url,
          method: req.method,
          headers: { ...req.headers, host: TARGET.host },
        },
        (up) => {
          res.writeHead(up.statusCode || 502, up.headers);
          up.pipe(res);
        },
      );
      upstream.on('error', (err) => {
        res.writeHead(502, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ status: 'ERROR', error: `delay-proxy: ${err.message}` }));
      });
      if (body) upstream.write(body);
      upstream.end();
    }, DELAY_MS);
  });
});

server.listen(LISTEN, '127.0.0.1', () => {
  console.log(`delay-proxy: 127.0.0.1:${LISTEN} -> ${TARGET.href} (+${DELAY_MS}ms)`);
});
