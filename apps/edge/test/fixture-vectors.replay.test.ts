/**
 * fixture-vectors.replay.test.ts — recorded-vector replay tests closing the
 * last two PARTIAL fixture areas of goal #2252 / Stage 1 plan §8: "token
 * parse/hash" and "bucket math" (fact #3320 rows 2-3 — fixtures.replay.test.ts
 * exercised both only against inline-generated data).
 *
 * Unlike the monerod HTTP captures, the vectors here are derived OFFLINE in
 * python, independent of the TypeScript implementation:
 *   - tests/fixtures/auth/token-vectors.json: digests via python3 hashlib;
 *   - tests/fixtures/ratelimit/bucket-vectors.json: simulated from the
 *     documented formula (capacity = 2 x burst_rps, continuous refill at
 *     burst_rps tokens/s, consume fails when the bucket cannot cover the
 *     request). Each file records its derivation in `_provenance`.
 *
 * Every case replays through the same public APIs with the same fixed
 * timestamp clock injection fixtures.replay.test.ts uses (tryConsume(now)).
 * The suite fails closed: a missing/corrupt fixture file throws at load, and
 * an unrecognised case kind (switch default) throws instead of being skipped.
 */

import { readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { describe, expect, it } from 'vitest';

import { isToken, tokenHash } from '../src/auth';
import { QUOTA_FLUSH_BATCH, TokenBucket } from '../src/ratelimit';
import { KV_KEYS } from '../src/types';

const HERE = path.dirname(fileURLToPath(import.meta.url));
// Same resolution style as fixtures.replay.test.ts:51-53 (HERE/../../../tests/fixtures).
const FIXTURES = path.join(HERE, '../../../tests/fixtures');

/** Fail-closed loader: a missing or corrupt fixture file throws. */
function loadJson<T>(rel: string): T {
  return JSON.parse(readFileSync(path.join(FIXTURES, rel), 'utf8')) as T;
}

interface TokenCase {
  name: string;
  token: string;
  expected_is_token: boolean;
  expected_sha256?: string;
  expected_kv_key?: string;
}

interface BucketStep {
  t_ms: number;
  requested: number;
  expected_granted: number;
  expected_remaining: number;
}

interface BucketScenario {
  name: string;
  burst_rps: number;
  capacity: number;
  sharded: boolean;
  quota_flush_batch?: number;
  shard_count?: number;
  steps: BucketStep[];
  final_drain: { expected_drained: number };
}

// ------------------------------------------------ token parse/hash vectors ---

describe('recorded token vectors replay (python hashlib provenance)', () => {
  const doc = loadJson<{ _provenance: string; cases: TokenCase[] }>(
    'auth/token-vectors.json',
  );

  it('fixture declares provenance and covers well-formed + malformed cases', () => {
    expect(doc._provenance.length).toBeGreaterThan(0);
    expect(doc.cases.length).toBeGreaterThanOrEqual(6);
    expect(doc.cases.length).toBeLessThanOrEqual(8);
    const good = doc.cases.filter((c) => c.expected_is_token === true);
    const bad = doc.cases.filter((c) => c.expected_is_token === false);
    expect(good.length).toBeGreaterThanOrEqual(3);
    expect(bad.length).toBe(4);
    expect(good.length + bad.length).toBe(doc.cases.length);
  });

  it('every recorded token case replays through isToken / tokenHash / KV_KEYS', async () => {
    for (const c of doc.cases) {
      switch (c.expected_is_token) {
        case true: {
          expect(c.expected_sha256, c.name).toMatch(/^[0-9a-f]{64}$/);
          expect(c.expected_kv_key, c.name).toBe(`tok:${c.expected_sha256}`);
          expect(isToken(c.token), c.name).toBe(true);
          const hash = await tokenHash(c.token);
          expect(hash, c.name).toBe(c.expected_sha256);
          // Only the hash reaches KV: key shape tok:<sha256hex>, raw token
          // never appears in the key.
          expect(KV_KEYS.tenantToken(hash), c.name).toBe(c.expected_kv_key);
          expect(KV_KEYS.tenantToken(hash), c.name).not.toContain(c.token);
          break;
        }
        case false: {
          // Malformed shape: rejected by isToken, no hash recorded.
          expect(c.expected_sha256, c.name).toBeUndefined();
          expect(c.expected_kv_key, c.name).toBeUndefined();
          expect(isToken(c.token), c.name).toBe(false);
          break;
        }
        default:
          throw new Error(`unhandled token case kind in fixture: ${c.name}`);
      }
    }
  });
});

// ------------------------------------------------------ bucket math vectors ---

describe('recorded bucket vectors replay (python-derived formula)', () => {
  const doc = loadJson<{
    _provenance: string;
    _formula: string;
    scenarios: BucketScenario[];
  }>('ratelimit/bucket-vectors.json');

  it('fixture declares provenance/formula and covers 3-4 scenarios', () => {
    expect(doc._provenance.length).toBeGreaterThan(0);
    expect(doc._formula.length).toBeGreaterThan(0);
    expect(doc.scenarios.length).toBeGreaterThanOrEqual(3);
    expect(doc.scenarios.length).toBeLessThanOrEqual(4);
  });

  it('every recorded scenario replays through TokenBucket with fixed timestamps', () => {
    for (const s of doc.scenarios) {
      expect(s.steps.length, s.name).toBeGreaterThanOrEqual(3);
      // Capacity invariant from the documented formula: 2 x burst_rps.
      expect(2 * s.burst_rps, s.name).toBe(s.capacity);

      switch (s.sharded) {
        case true:
          // Sovereign sharded quota path: QUOTA_FLUSH_BATCH=100 is the
          // count-driven flush boundary; shards = ceil(burst_rps/100).
          expect(s.quota_flush_batch, s.name).toBe(QUOTA_FLUSH_BATCH);
          expect(
            Math.max(1, Math.ceil(s.burst_rps / QUOTA_FLUSH_BATCH)),
            s.name,
          ).toBe(s.shard_count);
          break;
        case false:
          expect(s.quota_flush_batch, s.name).toBeUndefined();
          expect(s.shard_count, s.name).toBeUndefined();
          break;
        default:
          throw new Error(`unhandled scenario sharding kind in fixture: ${s.name}`);
      }

      // Same clock injection as fixtures.replay.test.ts: fixed timestamps
      // fed straight into tryConsume(now); the bucket starts full.
      const bucket = new TokenBucket(s.capacity, s.burst_rps, s.steps[0].t_ms);
      let prevRemaining = s.capacity;
      let prevT = s.steps[0].t_ms;
      for (const st of s.steps) {
        let granted = 0;
        for (let i = 0; i < st.requested; i++) {
          if (bucket.tryConsume(st.t_ms)) granted++;
        }
        expect(granted, `${s.name} @${st.t_ms} granted`).toBe(st.expected_granted);
        // The recorded expected_remaining must stay consistent with the
        // documented refill formula applied to the previous recorded state.
        const refilled = Math.min(
          s.capacity,
          prevRemaining + ((st.t_ms - prevT) / 1000) * s.burst_rps,
        );
        expect(
          refilled - st.expected_granted,
          `${s.name} @${st.t_ms} remaining consistency`,
        ).toBeCloseTo(st.expected_remaining, 6);
        prevRemaining = st.expected_remaining;
        prevT = st.t_ms;
      }

      // Final drain at the last recorded timestamp proves the recorded
      // remaining: exactly expected_drained requests are still grantable.
      for (let i = 0; i < s.final_drain.expected_drained; i++) {
        expect(bucket.tryConsume(prevT), `${s.name} final drain #${i}`).toBe(true);
      }
      expect(
        bucket.tryConsume(prevT),
        `${s.name} final drain exhausted`,
      ).toBe(false);
    }
  });
});