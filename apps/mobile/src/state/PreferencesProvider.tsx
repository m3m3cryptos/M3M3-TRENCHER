import * as SecureStore from 'expo-secure-store';
import React, { createContext, useCallback, useContext, useEffect, useMemo, useState } from 'react';

import { STORAGE_KEYS } from '../storage/secureStorage';
import { parseBoolPref, serializeBoolPref } from './preferences';

interface PreferencesValue {
  /** "Animación del núcleo": the nucleus clock may run (also toggled by the panel's pause/resume button). */
  animation: boolean;
  setAnimation: (value: boolean) => void;
  /** "Cargar logos de tokens": when off, only initials are shown and nothing is fetched from image hosts. */
  logos: boolean;
  setLogos: (value: boolean) => void;
}

const PreferencesContext = createContext<PreferencesValue | null>(null);

function usePersistedBool(key: string): [boolean, (value: boolean) => void] {
  const [value, setValue] = useState(true);
  useEffect(() => {
    let cancelled = false;
    SecureStore.getItemAsync(key)
      .then((stored) => {
        if (!cancelled) setValue(parseBoolPref(stored, true));
      })
      .catch(() => undefined); // storage unavailable: keep the default
    return () => {
      cancelled = true;
    };
  }, [key]);
  const set = useCallback(
    (next: boolean) => {
      setValue(next);
      SecureStore.setItemAsync(key, serializeBoolPref(next)).catch(() => undefined);
    },
    [key],
  );
  return [value, set];
}

export function PreferencesProvider({ children }: { children: React.ReactNode }): React.JSX.Element {
  const [animation, setAnimation] = usePersistedBool(STORAGE_KEYS.nucleusAnimation);
  const [logos, setLogos] = usePersistedBool(STORAGE_KEYS.tokenLogos);
  const value = useMemo(() => ({ animation, setAnimation, logos, setLogos }), [animation, setAnimation, logos, setLogos]);
  return <PreferencesContext.Provider value={value}>{children}</PreferencesContext.Provider>;
}

export function usePreferences(): PreferencesValue {
  const value = useContext(PreferencesContext);
  if (!value) throw new Error('usePreferences outside PreferencesProvider');
  return value;
}
