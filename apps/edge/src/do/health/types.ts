/**
 * Versioned health snapshot schema — Stage 1 plan §3.5.
 *
 * The snapshot contract is the one declared by the gateway request path in
 * `src/types.ts` (peer-owned): `HealthSnapshot` + `NodeHealth`, published to
 * KV key `health:snapshot` and mirrored into the `GatewayState` DO. This
 * module adds the producer-side constants and the freshness rule:
 *
 *   - the Worker refuses snapshots older than SNAPSHOT_MAX_AGE_MS (60 s)
 *     and falls back to round-robin over NODE_URLS with a loud header
 *     (dispatch.ts `getSnapshot`, plan §3.4/§3.5),
 *   - unknown schema versions are refused the same way.
 *
 * Bump SNAPSHOT_VERSION on any breaking change to the producer schema.
 */

import type { HealthSnapshot, NodeHealth } from "../../types";

export type { HealthSnapshot, NodeHealth };

/** Current snapshot schema version produced by HealthProber. */
export const SNAPSHOT_VERSION = 1;

/** A Worker refuses a snapshot older than this (plan §3.5: 60 s). */
export const SNAPSHOT_MAX_AGE_MS = 60_000;

/**
 * Producer-side diagnostic extras carried on each node record. Optional, so
 * the object stays structurally assignable to the peer's `NodeHealth`.
 */
export interface NodeDiagnostics {
  /** monerod `synchronized` flag from get_info. */
  synchronized?: boolean;
  /** monerod `busy_syncing` flag from get_info. */
  busy_syncing?: boolean;
  /** Last probe error (timeout / 5xx / rpc error), absent when healthy. */
  last_error?: string | null;
}

export type ProberNodeHealth = NodeHealth & NodeDiagnostics;

/** Snapshot as produced by HealthProber (adds the tip hash for ops). */
export interface ProberHealthSnapshot extends HealthSnapshot {
  /** Hash of the quorum tip (diagnostics; the contract only needs height). */
  quorum_tip_hash?: string | null;
}

/**
 * True when a Worker may use this snapshot: known version and no older than
 * SNAPSHOT_MAX_AGE_MS. Older/unknown → refuse, fall back (plan §3.5).
 * NOTE: the live production read gate is dispatch.ts `usableSnapshot()`
 * (same version+age rule, age parameterised); this export is kept as the
 * DO-side freshness contract and is asserted by test/health.test.ts.
 */
export function isSnapshotFresh(
  snapshot: HealthSnapshot | null | undefined,
  now: number,
): boolean {
  if (!snapshot) return false;
  if (snapshot.version !== SNAPSHOT_VERSION) return false;
  return now - snapshot.generated_at <= SNAPSHOT_MAX_AGE_MS;
}