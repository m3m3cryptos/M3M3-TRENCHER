import React, { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState } from 'react';
import { ScrollView, useWindowDimensions, View, type ScrollViewProps } from 'react-native';

import { isOnScreen } from './animation';

type Listener = () => void;
const ViewportContext = createContext<{ subscribe: (listener: Listener) => () => void } | null>(null);

/** ScrollView that tells interested children (the nucleus) when it scrolled, so they can re-check their visibility. */
export function ViewportScrollView({ onScroll, ...props }: ScrollViewProps): React.JSX.Element {
  const listeners = useRef(new Set<Listener>());
  const value = useMemo(
    () => ({
      subscribe: (listener: Listener) => {
        listeners.current.add(listener);
        return () => {
          listeners.current.delete(listener);
        };
      },
    }),
    [],
  );
  return (
    <ViewportContext.Provider value={value}>
      <ScrollView
        scrollEventThrottle={100}
        {...props}
        onScroll={(event) => {
          listeners.current.forEach((listener) => listener());
          onScroll?.(event);
        }}
      />
    </ViewportContext.Provider>
  );
}

/**
 * Whether the referenced view intersects the window. Re-measured on layout and on every (throttled) scroll of the
 * enclosing ViewportScrollView; outside one it is always true. Pure decision: `isOnScreen`.
 */
export function useOnScreen(): { ref: React.RefObject<React.ComponentRef<typeof View> | null>; onLayout: () => void; onScreen: boolean } {
  const ref = useRef<React.ComponentRef<typeof View>>(null);
  const { height: windowHeight } = useWindowDimensions();
  const context = useContext(ViewportContext);
  const [onScreen, setOnScreen] = useState(true);
  const check = useCallback(() => {
    ref.current?.measureInWindow((_x, y, _w, h) => setOnScreen(isOnScreen(y, h, windowHeight)));
  }, [windowHeight]);
  useEffect(() => {
    if (!context) return;
    return context.subscribe(check);
  }, [context, check]);
  return { ref, onLayout: check, onScreen: context ? onScreen : true };
}
