import { isSignedIn, type ConnectionState } from '../connection/machine';

export type SafeEdge = 'top' | 'left' | 'right' | 'bottom';

/** The OFFLINE / DEGRADED banner is shown above the navigator for a signed-in session. */
export function isBannerVisible(state: ConnectionState): boolean {
  return isSignedIn(state) && (state.status === 'OFFLINE' || state.status === 'DEGRADED');
}

/**
 * Safe-area edges a screen must pad itself. The banner already consumes the status-bar (top) inset when it
 * is visible, so the screen below it must not add it again (A3 issue: the inset was applied twice).
 */
export function screenEdges(bannerVisible: boolean): SafeEdge[] {
  return bannerVisible ? ['left', 'right'] : ['top', 'left', 'right'];
}
