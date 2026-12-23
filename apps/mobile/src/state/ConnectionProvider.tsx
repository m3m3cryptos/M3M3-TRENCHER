import React, { createContext, useContext, useEffect, useState, useSyncExternalStore } from 'react';
import { AppState } from 'react-native';

import { ConnectionController } from '../connection/controller';
import { isSignedIn, type ConnectionState } from '../connection/machine';
import { createSecureSessionStorage } from '../storage/secureStorage';

interface ConnectionContextValue {
  controller: ConnectionController;
  state: ConnectionState;
  ready: boolean;
}

const ConnectionContext = createContext<ConnectionContextValue | null>(null);

const DEFAULT_RETRY_SECONDS = 15;
const MIN_RETRY_SECONDS = 5;

export function ConnectionProvider({ children }: { children: React.ReactNode }): React.JSX.Element {
  const [controller] = useState(() => new ConnectionController({ storage: createSecureSessionStorage() }));

  const state = useSyncExternalStore(controller.subscribe, controller.getState, controller.getState);
  const ready = useSyncExternalStore(controller.subscribe, controller.isReady, controller.isReady);

  useEffect(() => {
    void controller.init();
  }, [controller]);

  // Back-off retry for DEGRADED / OFFLINE (honours Retry-After). A failed LOGIN has no password
  // to replay, so those states wait for the user instead (see machine.ts, RETRY).
  useEffect(() => {
    if (state.status !== 'DEGRADED' && state.status !== 'OFFLINE') return;
    if (state.from === 'AUTHENTICATING') return;
    const seconds = Math.max(
      MIN_RETRY_SECONDS,
      state.status === 'DEGRADED' ? (state.retryAfterSeconds ?? DEFAULT_RETRY_SECONDS) : DEFAULT_RETRY_SECONDS,
    );
    const timer = setTimeout(() => void controller.retry(), seconds * 1000);
    return () => clearTimeout(timer);
  }, [controller, state]);

  // Coming back to the foreground: re-check that we still talk to the same instance.
  useEffect(() => {
    const subscription = AppState.addEventListener('change', (next) => {
      if (next === 'active' && isSignedIn(controller.getState())) void controller.verifyInstance();
    });
    return () => subscription.remove();
  }, [controller]);

  return <ConnectionContext.Provider value={{ controller, state, ready }}>{children}</ConnectionContext.Provider>;
}

export function useConnection(): ConnectionContextValue {
  const value = useContext(ConnectionContext);
  if (!value) throw new Error('useConnection outside ConnectionProvider');
  return value;
}
