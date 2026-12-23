/** When the nucleus clock may run. Every condition must hold; anything else draws one static frame. */
export interface AnimationConditions {
  /** Persisted "Animación del núcleo" setting (also toggled by the panel button). */
  preferenceOn: boolean;
  /** The system asks for reduced motion. */
  reducedMotion: boolean;
  /** AppState is "active". */
  appActive: boolean;
  /** The screen is the focused one. */
  focused: boolean;
  /** The panel is (at least partly) inside the viewport. */
  onScreen: boolean;
}

export type BlockReason = 'reduced-motion' | 'preference' | 'background' | 'unfocused' | 'offscreen';

export function shouldAnimate(c: AnimationConditions): boolean {
  return c.preferenceOn && !c.reducedMotion && c.appActive && c.focused && c.onScreen;
}

/** First reason the clock is stopped, in the order the user can act on it; null while it runs. */
export function blockReason(c: AnimationConditions): BlockReason | null {
  if (c.reducedMotion) return 'reduced-motion';
  if (!c.preferenceOn) return 'preference';
  if (!c.appActive) return 'background';
  if (!c.focused) return 'unfocused';
  if (!c.onScreen) return 'offscreen';
  return null;
}

/** True when a box at `top` (window coordinates) with `height` intersects [0, windowHeight]. */
export function isOnScreen(top: number, height: number, windowHeight: number): boolean {
  return height > 0 && top < windowHeight && top + height > 0;
}

/** Clock step like the mockup: at most one update per 25 ms, and never more than 85 ms of animation time per step. */
export const FRAME_MIN_MS = 25;
export const FRAME_MAX_STEP_S = 0.085;
