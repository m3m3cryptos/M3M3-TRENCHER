import { useIsFocused } from 'expo-router';
import { useCallback, useEffect, useRef, useState } from 'react';
import { AppState, type AppStateStatus } from 'react-native';

import type { ApiErrorCode } from '../api/errors';
import { computeFreshness, type Freshness } from '../data/freshness';
import { POLL_INTERVAL_MS, shouldPoll } from '../data/polling';
import { useConnection } from './ConnectionProvider';
import { useRunContext, useRunSnapshot } from './RunProvider';

export function useAppState(): AppStateStatus {
  const [state, setState] = useState<AppStateStatus>(() => (AppState.currentState ?? 'active') as AppStateStatus);
  useEffect(() => {
    const subscription = AppState.addEventListener('change', setState);
    return () => subscription.remove();
  }, []);
  return state;
}

/** Re-renders every `intervalMs` while `active`, so "hace 12 s" and the STALE marker keep up. UI only, no network. */
export function useNow(active: boolean, intervalMs = 5000): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    if (!active) return;
    const first = setTimeout(() => setNow(Date.now()), 0); // refresh the clock as soon as the screen is active again
    const id = setInterval(() => setNow(Date.now()), intervalMs);
    return () => {
      clearTimeout(first);
      clearInterval(id);
    };
  }, [active, intervalMs]);
  return now;
}

export interface EndpointSpec<T> {
  /** Cache key (unique per endpoint + parameters; the cache is cleared on every run switch). */
  key: string;
  path: string;
  /** Extra query parameters. `run_id` is added automatically from the selected run. */
  query?: Record<string, string | number | undefined>;
  parse: (raw: unknown) => T;
  enabled?: boolean;
}

export interface EndpointResult<T> {
  data: T | null;
  fetchedAt: number | null;
  error: ApiErrorCode | null;
  freshness: Freshness;
  now: number;
  /** No data and no error yet for a selected run. */
  loading: boolean;
  refresh: () => Promise<void>;
}

/**
 * Cached, run-scoped GET through ConnectionController.request(). Loads on first focus; later refreshes come
 * from usePolling (LIVE runs, foreground, focused) or from the user. Keeps the previous data on failure.
 */
export function useEndpoint<T>(spec: EndpointSpec<T>): EndpointResult<T> {
  const { store, controller } = useRunContext();
  const snapshot = useRunSnapshot();
  const { state } = useConnection();
  const focused = useIsFocused();
  const appState = useAppState();
  const now = useNow(focused && appState === 'active');
  const enabled = spec.enabled !== false;

  const specRef = useRef(spec);
  useEffect(() => {
    specRef.current = spec;
  });

  const key = spec.key;
  const refresh = useCallback(
    () =>
      store.load(key, async (ticket) => {
        const current = specRef.current;
        const raw = await controller.request(current.path, {
          query: { ...current.query, run_id: ticket.runId },
          signal: ticket.signal,
        });
        return current.parse(raw);
      }),
    [store, controller, key],
  );

  const runId = snapshot.selectedRunId;
  useEffect(() => {
    if (!enabled || !focused || runId === null) return;
    if (store.getEntry(key) === undefined) void refresh();
  }, [enabled, focused, runId, snapshot.epoch, key, store, refresh]);

  const entry = runId === null ? undefined : store.getEntry(key);
  const data = (entry?.data ?? null) as T | null;
  const fetchedAt = entry?.fetchedAt ?? null;
  return {
    data,
    fetchedAt,
    error: entry?.error ?? null,
    freshness: computeFreshness({
      connection: state.status,
      fetchedAt,
      lastAttemptFailed: entry?.error != null,
      runState: snapshot.runState,
      now,
    }),
    now,
    loading: runId !== null && entry === undefined,
    refresh,
  };
}

/**
 * Calls `tick` every POLL_INTERVAL_MS while shouldPoll() holds (foreground + focused + LIVE run), and once
 * when polling (re)starts. Never runs in the background and never for CLOSED/HISTORICAL/UNKNOWN runs.
 */
export function usePolling(tick: () => unknown): void {
  const appState = useAppState();
  const focused = useIsFocused();
  const { runState } = useRunSnapshot();
  const tickRef = useRef(tick);
  useEffect(() => {
    tickRef.current = tick;
  });
  const active = shouldPoll({ appState, focused, runState });
  useEffect(() => {
    if (!active) return;
    const run = (): void => {
      void tickRef.current();
    };
    run();
    const id = setInterval(run, POLL_INTERVAL_MS);
    return () => clearInterval(id);
  }, [active]);
}
