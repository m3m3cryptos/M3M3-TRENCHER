import Constants from 'expo-constants';
import React, { createContext, useContext, useEffect, useState, useSyncExternalStore } from 'react';
import { AppState } from 'react-native';

import { getUpdaterNative } from '../../modules/m3m3-updater/src';
import { isSignedIn } from '../connection/machine';
import { UpdateController, type UpdateSnapshot } from '../update/controller';
import { updatesApplyTo } from '../update/parse';
import { useConnection } from './ConnectionProvider';

interface UpdateContextValue {
  controller: UpdateController;
  snapshot: UpdateSnapshot;
  /** false in a dev build: no check at all, automatic or manual (a release APK can never replace it). */
  enabled: boolean;
}

const UpdateContext = createContext<UpdateContextValue | null>(null);

function ownVersionCode(): number | null {
  const extra = Constants.expoConfig?.extra as { versionCode?: number } | undefined;
  const code = Constants.expoConfig?.android?.versionCode ?? extra?.versionCode;
  return typeof code === 'number' && Number.isSafeInteger(code) && code > 0 ? code : null;
}

function ownPackage(): unknown {
  const extra = Constants.expoConfig?.extra as { androidPackage?: unknown } | undefined;
  return Constants.expoConfig?.android?.package ?? extra?.androidPackage;
}

/**
 * Owns the UpdateController. Checks once when the session becomes signed in (login or restore), and again when
 * the app returns to the foreground if the last check is older than 6 h (throttle lives in the controller).
 */
export function UpdateProvider({ children }: { children: React.ReactNode }): React.JSX.Element {
  const { controller: connection, state } = useConnection();
  const updatable = updatesApplyTo(ownPackage());
  const [controller] = useState(
    () =>
      new UpdateController({
        getJson: (path, options) => connection.request(path, options),
        authorizeDownload: (path, stale) => connection.authorizeDownload(path, stale),
        native: getUpdaterNative(),
        // null makes every check (automatic or the manual button) a no-op: see UpdateController.check.
        currentVersionCode: updatable ? ownVersionCode() : null,
        log: (message, detail) => {
          if (__DEV__) console.log(`[update] ${message}`, detail ?? '');
        },
      }),
  );
  const snapshot = useSyncExternalStore(controller.subscribe, controller.getSnapshot, controller.getSnapshot);
  const signedIn = isSignedIn(state);

  useEffect(() => {
    if (signedIn && updatable) void controller.check('connect');
    else controller.reset();
  }, [signedIn, updatable, controller]);

  useEffect(() => {
    const subscription = AppState.addEventListener('change', (next) => {
      if (next === 'active' && updatable && isSignedIn(connection.getState())) void controller.onForeground();
    });
    return () => subscription.remove();
  }, [controller, connection, updatable]);

  return <UpdateContext.Provider value={{ controller, snapshot, enabled: updatable }}>{children}</UpdateContext.Provider>;
}

export function useUpdate(): UpdateContextValue {
  const value = useContext(UpdateContext);
  if (!value) throw new Error('useUpdate outside UpdateProvider');
  return value;
}
