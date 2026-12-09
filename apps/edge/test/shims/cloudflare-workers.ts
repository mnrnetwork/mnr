/**
 * Test shim for the `cloudflare:workers` module, aliased in
 * vitest.config.ts so the DO wrappers can be imported in a plain Node
 * vitest environment. workerd provides the real module in production.
 *
 * The shim mirrors the constructor shape of the real DurableObject base:
 * `constructor(ctx, env)` with the ctx stored on `this.ctx`, so DO wrappers
 * that use the inherited `this.ctx` work unchanged. Only the constructor
 * shape and fetch/alarm plumbing are exercised by the tests.
 */
export class DurableObject {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  protected ctx: any;
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  protected env: any;

  constructor(state?: unknown, env?: unknown) {
    this.ctx = state;
    this.env = env;
  }
}

export class WorkerEntrypoint {
  constructor(public ctx?: unknown) {}
}