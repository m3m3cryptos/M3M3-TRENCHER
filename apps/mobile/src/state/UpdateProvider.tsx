import Constants from 'expo-constants';
import React, { createContext, useContext, useEffect, useState, useSyncExternalStore } from 'react';
import { AppState } from 'react-native';

import { getUpdaterNative } from '../../modules/m3m3-updater/src';
import { isSignedIn } from '../connection/machine';
import { UpdateController, type UpdateSnapshot } from '../update/controller';
import { useConnection } from './ConnectionProvider';

interface UpdateContextValue {
  controller: UpdateController;
  snapshot: UpdateSnapshot;
}

const UpdateContext = createContext<UpdateContextValue | null>(null);

function ownVersionCode(): number | null {
  const extra = Constants.expoConfig?.extra as { versionCode?: number } | undefined;
  const code = Constants.expoConfig?.android?.versionCode ?? extra?.versionCode;
  return typeof code === 'number' && Number.isSafeInteger(code) && code > 0 ? code : null;
}

/**
 * Owns the UpdateController. Checks once when the session becomes signed in (login or restore), and again when
 * the app returns to the foreground if the last check is older than 6 h (throttle lives in the controller).
 */
export function UpdateProvider({ children }: { children: React.ReactNode }): React.JSX.Element {
  const { controller: connection, state } = useConnection();
  const [controller] = useState(
    () =>
      new UpdateController({
        getJson: (path, options) => connection.request(path, options),
        authorizeDownload: (path, stale) => connection.authorizeDownload(path, stale),
        native: getUpdaterNative(),
        currentVersionCode: ownVersionCode(),
        log: (message, detail) => {
          if (__DEV__) console.log(`[update] ${message}`, detail ?? '');
        },
      }),
  );
  const snapshot = useSyncExternalStore(controller.subscribe, controller.getSnapshot, controller.getSnapshot);
  const signedIn = isSignedIn(state);

  useEffect(() => {
    if (signedIn) void controller.check('connect');
    else controller.reset();
  }, [signedIn, controller]);

  useEffect(() => {
    const subscription = AppState.addEventListener('change', (next) => {
      if (next === 'active' && isSignedIn(connection.getState())) void controller.onForeground();
    });
    return () => subscription.remove();
  }, [controller, connection]);

  return <UpdateContext.Provider value={{ controller, snapshot }}>{children}</UpdateContext.Provider>;
}

export function useUpdate(): UpdateContextValue {
  const value = useContext(UpdateContext);
  if (!value) throw new Error('useUpdate outside UpdateProvider');
  return value;
}
