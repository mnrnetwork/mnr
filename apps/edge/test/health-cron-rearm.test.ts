/**
 * Focused regression for the HealthProber singleton-id defect (fact 2379):
 * the Worker entry's scheduled() cron re-arm and do/HealthProber.ts's
 * rearmFromCron() must address the SAME Durable Object instance. They used
 * to disagree ('health-prober' vs 'global'), so the 1-minute cron could
 * re-arm a different (empty) DO while the alarm loop lived on another.
 *
 * Both call sites are exercised with a stub namespace that records the
 * idFromName() argument and the fetched path; the test asserts they match
 * and that both resolve to the exported HEALTH_PROBER_ID constant.
 */
import { describe, expect, it } from 'vitest';

import worker from '../src/index';
import { HEALTH_PROBER_ID, rearmFromCron } from '../src/do/HealthProber';
import type { Env } from '../src/types';

interface Call {
  id: string;
  path: string;
  method: string;
}

function stubEnv(calls: Call[]): Env {
  const namespace = {
    idFromName: (name: string) => name,
    get: (id: string) => ({
      fetch: (input: RequestInfo | URL, init?: RequestInit) => {
        const req = input instanceof Request ? input : new Request(String(input), init);
        calls.push({ id, path: new URL(req.url).pathname, method: req.method });
        return Promise.resolve(new Response('ok'));
      },
    }),
  } as unknown as DurableObjectNamespace;
  return { HEALTH_PROBER: namespace } as unknown as Env;
}

describe('HealthProber cron re-arm addresses one singleton (fact 2379)', () => {
  it('scheduled() and rearmFromCron() resolve the same DO id and POST /rearm', async () => {
    const calls: Call[] = [];
    const env = stubEnv(calls);

    // Call site 1: the Worker entry's cron handler.
    await worker.scheduled(
      { cron: '* * * * *' } as ScheduledEvent,
      env,
      {} as ExecutionContext,
    );
    // Call site 2: the helper the entry's scheduled() delegates to.
    await rearmFromCron(env as never);

    expect(calls).toHaveLength(2);
    const [fromEntry, fromHelper] = calls;
    // The defect: these ids used to differ ('health-prober' vs 'global').
    expect(fromEntry.id).toBe(fromHelper.id);
    expect(fromEntry.id).toBe(HEALTH_PROBER_ID);
    expect(fromEntry).toEqual({ id: HEALTH_PROBER_ID, path: '/rearm', method: 'POST' });
    expect(fromHelper).toEqual({ id: HEALTH_PROBER_ID, path: '/rearm', method: 'POST' });
  });

  it('scheduled() is a no-op when the HEALTH_PROBER binding is absent', async () => {
    const env = {} as unknown as Env;
    await expect(
      worker.scheduled({ cron: '* * * * *' } as ScheduledEvent, env, {} as ExecutionContext),
    ).resolves.toBeUndefined();
  });
});