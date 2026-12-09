#!/usr/bin/env node
// tests/chaos/tunnel-standin.mjs — hermetic stand-in for the socat/cloudflared
// tunnels used by the chaos scenarios (goal #2252 §8, fact #3450 plan).
// A raw TCP forwarder: accepts connections on a local listen port and pipes
// bytes to the fixture node's direct RPC port. No docker image, no Cloudflare
// credentials. Started/killed by tests/chaos/_lib.sh (chaos_tunnel_start /
// chaos_stop); pidfile under $MNR_RUN_DIR via start_helper.
const args = process.argv.slice(2);
const argOf = (name) => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 ? args[i + 1] : undefined;
};
const listenPort = Number(argOf('listen'));
const target = argOf('target') || '';
const m = /^https?:\/\/([^:/]+):(\d+)/.exec(target);
if (!Number.isInteger(listenPort) || listenPort <= 0 || !m) {
  console.error('usage: tunnel-standin.mjs --listen <port> --target http://host:port');
  process.exit(2);
}
const { createServer, connect } = await import('node:net');
const server = createServer((client) => {
  const upstream = connect(Number(m[2]), m[1]);
  client.pipe(upstream);
  upstream.pipe(client);
  const done = () => { client.destroy(); upstream.destroy(); };
  client.on('error', done);
  upstream.on('error', done);
  upstream.on('close', () => client.end());
});
server.on('error', (err) => {
  console.error(`tunnel-standin: ${err.message}`);
  process.exit(1);
});
server.listen(listenPort, m[1], () => {
  console.log(`tunnel-standin: ${m[1]}:${listenPort} -> ${target}`);
});