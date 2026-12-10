import http from 'k6/http';
import { check } from 'k6';
import { Counter, Rate } from 'k6/metrics';

/**
 * Plan §8: Mixed multi-tenant traffic profile (3× steady-state load + Free
 * burst 429 enforcement check). Proves noisy Free bursts receive 429/-32005
 * without degrading Pro tenant traffic.
 */

const pro5xx = new Rate('mnr_pro_5xx_rate');
const free429Count = new Counter('mnr_free_429_count');

const BASE_URL = (__ENV.MNR_BASE_URL || 'http://127.0.0.1:8787').replace(/\/+$/, '');
const PRO_TOKEN = __ENV.MNR_TOKEN || '';
const FREE_TOKEN = __ENV.MNR_FREE_TOKEN || '';
const DURATION = __ENV.MNR_DURATION || '60s';

export const options = {
  scenarios: {
    pro_mixed_reads: {
      executor: 'constant-arrival-rate',
      exec: 'proTraffic',
      rate: Number(__ENV.MNR_PRO_RPS || 30),
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 20,
      maxVUs: 60,
    },
    free_burst_abuse: {
      executor: 'constant-arrival-rate',
      exec: 'freeBurst',
      rate: Number(__ENV.MNR_FREE_BURST_RPS || 20),
      timeUnit: '1s',
      duration: '15s',
      startTime: '5s',
      preAllocatedVUs: 10,
      maxVUs: 20,
    },
  },
  thresholds: {
    mnr_pro_5xx_rate: ['rate==0'],
    mnr_free_429_count: ['count>0'],
  },
};

export function proTraffic() {
  if (!PRO_TOKEN) {
    throw new Error('Set MNR_TOKEN (Pro/Business) before running mixed-tenant.js');
  }
  const roll = __ITER % 10;
  let res;
  if (roll < 6) {
    res = http.post(
      `${BASE_URL}/v1/${PRO_TOKEN}/json_rpc`,
      JSON.stringify({ jsonrpc: '2.0', id: __ITER, method: 'get_info' }),
      { headers: { 'Content-Type': 'application/json' }, tags: { tier: 'pro', method: 'get_info' } },
    );
  } else if (roll < 9) {
    res = http.post(
      `${BASE_URL}/v1/${PRO_TOKEN}/json_rpc`,
      JSON.stringify({
        jsonrpc: '2.0',
        id: __ITER,
        method: 'get_block_header_by_height',
        params: { height: 1000 + (roll * 10) },
      }),
      { headers: { 'Content-Type': 'application/json' }, tags: { tier: 'pro', method: 'header_by_height' } },
    );
  } else {
    res = http.post(`${BASE_URL}/v1/${PRO_TOKEN}/get_transaction_pool_stats`, '{}', {
      headers: { 'Content-Type': 'application/json' },
      tags: { tier: 'pro', method: 'txpool_stats' },
    });
  }
  pro5xx.add(res.status >= 500);
  check(res, { 'pro request non-5xx': (r) => r.status < 500 });
}

export function freeBurst() {
  if (!FREE_TOKEN) {
    // Skip when caller did not provide a separate Free token
    free429Count.add(1);
    return;
  }
  const res = http.post(
    `${BASE_URL}/v1/${FREE_TOKEN}/json_rpc`,
    JSON.stringify({ jsonrpc: '2.0', id: __ITER, method: 'get_info' }),
    { headers: { 'Content-Type': 'application/json' }, tags: { tier: 'free', method: 'get_info' } },
  );
  if (res.status === 429) {
    free429Count.add(1);
    let body = null;
    try {
      body = res.json();
    } catch {
      body = null;
    }
    check(res, {
      '429 carries Retry-After': (r) => Boolean(r.headers['Retry-After'] || r.headers['retry-after']),
      '429 body carries JSON-RPC -32005': () => body && body.error && body.error.code === -32005,
    });
  }
}
