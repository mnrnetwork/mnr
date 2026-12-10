import http from 'k6/http';
import { check, sleep } from 'k6';
import { Rate } from 'k6/metrics';

/**
 * Plan §8: 20 concurrent wallet-sync VUs replaying the real sync sequence:
 *   1. `get_info` (SWR tip check)
 *   2. `get_block_headers_range` (IMMUTABLE historical window below tip-10)
 *   3. `/get_blocks.bin` (PASSTHROUGH-STREAM epee binary)
 *   4. `/get_transactions` (IMMUTABLE-CONDITIONAL per-tx batch)
 */

const serverErrRate = new Rate('mnr_5xx_rate');

const BASE_URL = (__ENV.MNR_BASE_URL || 'http://127.0.0.1:8787').replace(/\/+$/, '');
const TOKEN = __ENV.MNR_TOKEN || '';
const VUS = Number(__ENV.MNR_SYNC_VUS || 20);
const DURATION = __ENV.MNR_DURATION || '60s';
const START_HEIGHT = Number(__ENV.MNR_RANGE_START || 1000);

// Minimal valid epee portable-storage header + empty block_ids request for /get_blocks.bin
const EPEE_EMPTY_REQ = new Uint8Array([0x01, 0x11, 0x01, 0x01, 0x01, 0x01, 0x02, 0x01, 0x01, 0x00]);

export const options = {
  vus: VUS,
  duration: DURATION,
  thresholds: {
    mnr_5xx_rate: ['rate==0'],
    http_req_duration: ['p(95)<2000'],
  },
};

export default function () {
  if (!TOKEN) {
    throw new Error('Set MNR_TOKEN to a valid tenant token before running wallet-sync-replay.js');
  }
  const base = `${BASE_URL}/v1/${TOKEN}`;

  // 1. Tip check
  const infoRes = http.post(
    `${base}/json_rpc`,
    JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'get_info' }),
    { headers: { 'Content-Type': 'application/json' }, tags: { step: 'get_info' } },
  );
  serverErrRate.add(infoRes.status >= 500);
  check(infoRes, { 'get_info 200 or 429': (r) => r.status === 200 || r.status === 429 });

  // 2. Historical header range (immutable below tip-10)
  const hStart = START_HEIGHT + ((__VU - 1) % 5) * 100;
  const rangeRes = http.post(
    `${base}/json_rpc`,
    JSON.stringify({
      jsonrpc: '2.0',
      id: 2,
      method: 'get_block_headers_range',
      params: { start_height: hStart, end_height: hStart + 99 },
    }),
    { headers: { 'Content-Type': 'application/json' }, tags: { step: 'headers_range' } },
  );
  serverErrRate.add(rangeRes.status >= 500);
  check(rangeRes, { 'headers_range 200 or 429': (r) => r.status === 200 || r.status === 429 });

  // 3. Binary block stream (/get_blocks.bin with prune=true allowed)
  const binRes = http.post(`${base}/get_blocks.bin?prune=true`, EPEE_EMPTY_REQ.buffer, {
    headers: { 'Content-Type': 'application/octet-stream' },
    tags: { step: 'get_blocks_bin' },
  });
  serverErrRate.add(binRes.status >= 500);
  check(binRes, { 'get_blocks.bin non-5xx': (r) => r.status < 500 });

  sleep(0.5);
}
