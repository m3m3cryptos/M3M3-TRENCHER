import { blockReason, isOnScreen, shouldAnimate, type AnimationConditions } from '../src/ui/nucleus/animation';
import { parseBoolPref, serializeBoolPref } from '../src/state/preferences';

const ALL_ON: AnimationConditions = { preferenceOn: true, reducedMotion: false, appActive: true, focused: true, onScreen: true };

describe('animation run conditions', () => {
  it('truth table: runs only when the setting is on, no reduced motion, app active, screen focused and panel on screen', () => {
    for (let bits = 0; bits < 32; bits++) {
      const c: AnimationConditions = {
        preferenceOn: !!(bits & 1),
        reducedMotion: !!(bits & 2),
        appActive: !!(bits & 4),
        focused: !!(bits & 8),
        onScreen: !!(bits & 16),
      };
      const expected = c.preferenceOn && !c.reducedMotion && c.appActive && c.focused && c.onScreen;
      expect({ c, run: shouldAnimate(c) }).toEqual({ c, run: expected });
      expect({ c, stopped: blockReason(c) === null }).toEqual({ c, stopped: expected });
    }
  });

  it('names the reason, system reduced motion first', () => {
    expect(blockReason(ALL_ON)).toBeNull();
    expect(blockReason({ ...ALL_ON, reducedMotion: true, preferenceOn: false })).toBe('reduced-motion');
    expect(blockReason({ ...ALL_ON, preferenceOn: false })).toBe('preference');
    expect(blockReason({ ...ALL_ON, appActive: false })).toBe('background');
    expect(blockReason({ ...ALL_ON, focused: false })).toBe('unfocused');
    expect(blockReason({ ...ALL_ON, onScreen: false })).toBe('offscreen');
  });

  it('on-screen test: intersects the window, empty boxes never count', () => {
    expect(isOnScreen(100, 300, 800)).toBe(true);
    expect(isOnScreen(-250, 300, 800)).toBe(true);
    expect(isOnScreen(-300, 300, 800)).toBe(false);
    expect(isOnScreen(800, 300, 800)).toBe(false);
    expect(isOnScreen(799, 300, 800)).toBe(true);
    expect(isOnScreen(0, 0, 800)).toBe(false);
  });
});

describe('persisted display preferences', () => {
  it('defaults to on and round-trips', () => {
    expect(parseBoolPref(null, true)).toBe(true);
    expect(parseBoolPref(undefined, true)).toBe(true);
    expect(parseBoolPref('garbage', true)).toBe(true);
    expect(parseBoolPref(serializeBoolPref(false), true)).toBe(false);
    expect(parseBoolPref(serializeBoolPref(true), false)).toBe(true);
  });
});
