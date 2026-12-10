import http from 'k6/http';
import { check, sleep } from 'k6';
import { Rate } from 'k6/metrics';

/**
 * Plan §8: 20 concurrent wallet-sync VUs replaying the real sync sequence:
 *   1. `get_info` (SWR tip check)
 *   2. `get_block_headers_range` (IMMUTABLE historical window below tip-10)
 *   3. `/get_blocks.bin` (PASSTHROUGH-STREAM epee binary)
 *
 * NOTE: A single Pro token has `stream_concurrency: 3`; running 20 concurrent
 * VUs without 429s requires a Sovereign token (`stream_concurrency: 50`) or
 * setting `MNR_SYNC_VUS=3` for a single Pro token.
 */

const serverErrRate = new Rate('mnr_5xx_rate');
const streamOkRate = new Rate('mnr_stream_200_rate');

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
    mnr_stream_200_rate: ['rate>=0.95'],
    http_req_duration: ['p(95)<2000'],
  },
};

export default function () {
  if (!TOKEN) {
    throw new Error('Set MNR_TOKEN (Sovereign for 20 VUs, or set MNR_SYNC_VUS=3 for Pro)');
  }
  const base = `${BASE_URL}/v1/${TOKEN}`;

  // 1. Tip check
  const infoRes = http.post(
    `${base}/json_rpc`,
    JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'get_info' }),
    { headers: { 'Content-Type': 'application/json' }, tags: { step: 'get_info' } },
  );
  serverErrRate.add(infoRes.status >= 500);
  check(infoRes, { 'get_info 200': (r) => r.status === 200 });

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
  check(rangeRes, { 'headers_range 200': (r) => r.status === 200 });

  // 3. Binary block stream (/get_blocks.bin with prune=true allowed, binary response)
  const binRes = http.post(`${base}/get_blocks.bin?prune=true`, EPEE_EMPTY_REQ.buffer, {
    headers: { 'Content-Type': 'application/octet-stream' },
    responseType: 'binary',
    tags: { step: 'get_blocks_bin' },
  });
  serverErrRate.add(binRes.status >= 500);
  const ct = String(binRes.headers['Content-Type'] || binRes.headers['content-type'] || '').toLowerCase();
  const isOkBin = binRes.status === 200 && !ct.includes('application/json') && binRes.body && binRes.body.byteLength > 0;
  streamOkRate.add(isOkBin);
  check(binRes, {
    'get_blocks.bin 200': (r) => r.status === 200,
    'get_blocks.bin returned binary payload': () => Boolean(isOkBin),
  });

  sleep(0.5);
}
