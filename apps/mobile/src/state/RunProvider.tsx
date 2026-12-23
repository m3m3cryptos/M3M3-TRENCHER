import React, { createContext, useCallback, useContext, useEffect, useMemo, useState, useSyncExternalStore } from 'react';
import { AppState } from 'react-native';

import { DATA_ROUTES } from '../api/types';
import { isSignedIn } from '../connection/machine';
import { parseRuns } from '../data/parsers';
import { RunStore, type StoreSnapshot } from '../data/runStore';
import { useConnection } from './ConnectionProvider';
import type { ConnectionController } from '../connection/controller';

interface RunContextValue {
  store: RunStore;
  controller: ConnectionController;
  /** Reloads the run index (`/runs`). Shared in-flight, so callers may fire it freely. */
  refreshRuns: () => Promise<void>;
}

const RunContext = createContext<RunContextValue | null>(null);

/**
 * Owns the run context for the signed-in session: the run index, the selected run and the in-memory cache.
 * Everything is dropped when the session ends. The run list is loaded when the session starts and when the
 * app returns to the foreground; while a run is LIVE the focused data screen refreshes it with its poll tick.
 */
export function RunProvider({ children }: { children: React.ReactNode }): React.JSX.Element {
  const { controller, state } = useConnection();
  const [store] = useState(() => new RunStore());
  const signedIn = isSignedIn(state);

  const refreshRuns = useCallback(
    () =>
      store.loadRuns(async (signal) => parseRuns(await controller.request(DATA_ROUTES.runs, { signal }))),
    [store, controller],
  );

  useEffect(() => {
    if (!signedIn) {
      store.reset();
      return;
    }
    void refreshRuns();
  }, [signedIn, store, refreshRuns]);

  useEffect(() => {
    if (!signedIn) return;
    const subscription = AppState.addEventListener('change', (next) => {
      if (next === 'active') void refreshRuns();
    });
    return () => subscription.remove();
  }, [signedIn, refreshRuns]);

  const value = useMemo(() => ({ store, controller, refreshRuns }), [store, controller, refreshRuns]);
  return <RunContext.Provider value={value}>{children}</RunContext.Provider>;
}

export function useRunContext(): RunContextValue {
  const value = useContext(RunContext);
  if (!value) throw new Error('useRunContext outside RunProvider');
  return value;
}

export function useRunSnapshot(): StoreSnapshot {
  const { store } = useRunContext();
  return useSyncExternalStore(store.subscribe, store.getSnapshot, store.getSnapshot);
}
