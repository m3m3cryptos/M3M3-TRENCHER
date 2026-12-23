import type { RunState } from './status';

/** A LIVE run's data older than this is shown as STALE even if nothing failed (three poll periods). */
export const LIVE_MAX_AGE_MS = 30_000;

export type Freshness = 'NONE' | 'CURRENT' | 'STALE' | 'OFFLINE';

export interface FreshnessInput {
  /** Connection state machine status (ONLINE, DEGRADED, OFFLINE, ...). */
  connection: string;
  /** Epoch ms of the last successful response for this data, null when never loaded. */
  fetchedAt: number | null;
  /** The most recent attempt for this data failed (the previous data is still shown). */
  lastAttemptFailed: boolean;
  runState: RunState | string | null;
  now: number;
  maxLiveAgeMs?: number;
}

/**
 * Cached data is never presented as current when it may not be:
 *  - no data yet -> NONE
 *  - connection OFFLINE -> OFFLINE
 *  - connection DEGRADED, or the last refresh failed -> STALE
 *  - LIVE run and older than 30 s (polling paused, e.g. tab not focused) -> STALE
 *  - otherwise CURRENT. The "último dato hh:mm:ss" line is shown in every case.
 */
export function computeFreshness(input: FreshnessInput): Freshness {
  if (input.fetchedAt === null) return 'NONE';
  if (input.connection === 'OFFLINE') return 'OFFLINE';
  if (input.connection === 'DEGRADED' || input.lastAttemptFailed) return 'STALE';
  const max = input.maxLiveAgeMs ?? LIVE_MAX_AGE_MS;
  if (input.runState === 'LIVE' && input.now - input.fetchedAt > max) return 'STALE';
  return 'CURRENT';
}

const SEVERITY: Record<Freshness, number> = { CURRENT: 0, NONE: 1, STALE: 2, OFFLINE: 3 };

/** Worst freshness of several datasets (a screen built from several endpoints). Empty -> NONE. */
export function combineFreshness(parts: Freshness[]): Freshness {
  if (parts.length === 0) return 'NONE';
  return parts.reduce((worst, next) => (SEVERITY[next] > SEVERITY[worst] ? next : worst));
}
