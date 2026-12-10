/**
 * `metrics.ts` — aggregate metrics only (plan §3.6): counts, per-method
 * counts, per-tenant quota usage. Tenant handle is the 8-char token-hash
 * prefix; never the raw token, never the IP, never the path.
 */

import type { Env } from './types';

export interface MetricsSample {
  method: string;
  tenant_handle?: string;
  outcome: 'hit' | 'miss' | 'deny' | 'error' | 'ratelimited' | 'relay';
  /** Streamed response bytes (PASSTHROUGH-STREAM capacity metering, plan §3.3). */
  bytes?: number;
}

export function recordMetrics(env: Env, sample: MetricsSample): void {
  const ds = env.ANALYTICS;
  if (!ds) return;
  try {
    ds.writeDataPoint({
      blobs: [sample.method, sample.outcome],
      doubles: [1, sample.bytes ?? 0],
      indexes: sample.tenant_handle ? [sample.tenant_handle] : undefined,
    });
  } catch {
    /* metrics are best-effort, never on the critical path */
  }
}