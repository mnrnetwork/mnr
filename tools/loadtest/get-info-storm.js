import http from 'k6/http';
import { check } from 'k6';
import { Rate } from 'k6/metrics';

/**
 * Plan §8: 2,000 req/s `get_info` SWR storm with incrementing JSON-RPC ids.
 * Verifies edge caching absorbs the storm while echoing each caller's `id`.
 */

const cacheHitRate = new Rate('mnr_cache_hit_rate');
const serverErrRate = new Rate('mnr_5xx_rate');

const BASE_URL = (__ENV.MNR_BASE_URL || 'http://127.0.0.1:8787').replace(/\/+$/, '');
const TOKEN = __ENV.MNR_TOKEN || '';
const TARGET_RPS = Number(__ENV.MNR_TARGET_RPS || 2000);
const DURATION = __ENV.MNR_DURATION || '60s';

export const options = {
  scenarios: {
    get_info_storm: {
      executor: 'constant-arrival-rate',
      rate: TARGET_RPS,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.min(200, Math.max(20, Math.ceil(TARGET_RPS / 10))),
      maxVUs: Math.min(600, Math.max(50, Math.ceil(TARGET_RPS / 3))),
    },
  },
  thresholds: {
    mnr_5xx_rate: ['rate==0'],
    mnr_cache_hit_rate: ['rate>=0.90'],
    http_req_duration: ['p(95)<250'],
  },
};

let seq = 0;

export default function () {
  if (!TOKEN) {
    throw new Error('Set MNR_TOKEN to a valid tenant token before running get-info-storm.js');
  }
  const reqId = `${__VU}-${++seq}`;
  const res = http.post(
    `${BASE_URL}/v1/${TOKEN}/json_rpc`,
    JSON.stringify({ jsonrpc: '2.0', id: reqId, method: 'get_info' }),
    { headers: { 'Content-Type': 'application/json' }, tags: { method: 'get_info' } },
  );

  serverErrRate.add(res.status >= 500);
  cacheHitRate.add(String(res.headers['Mnr-Cache'] || res.headers['mnr-cache'] || '') === 'hit');

  let parsed = null;
  try {
    parsed = res.json();
  } catch {
    parsed = null;
  }

  check(res, {
    'status is 200': (r) => r.status === 200,
    'echoes incrementing JSON-RPC id': () => parsed !== null && parsed.id === reqId,
    'SWR Cache-Control header present': (r) =>
      String(r.headers['Cache-Control'] || r.headers['cache-control'] || '').includes('stale-while-revalidate=5'),
  });
}
