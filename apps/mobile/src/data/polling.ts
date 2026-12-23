import type { RunState } from './status';

/** Foreground refresh period for a LIVE run (same as the web dashboard's LIVE_REFRESH_MS). */
export const POLL_INTERVAL_MS = 10_000;

export interface PollContext {
  /** React Native AppState: 'active' | 'background' | 'inactive' | 'unknown' | 'extension'. */
  appState: string;
  /** The screen is the focused one in its navigator (and every parent). */
  focused: boolean;
  /** Lifecycle classification of the selected run; null when no run is selected. */
  runState: RunState | string | null;
}

/**
 * Polling policy: every 10 s only while the app is in the foreground AND the selected run is LIVE AND
 * the screen is focused. In every other case data is refreshed manually only. There is no background polling.
 */
export function shouldPoll({ appState, focused, runState }: PollContext): boolean {
  return appState === 'active' && focused === true && runState === 'LIVE';
}
