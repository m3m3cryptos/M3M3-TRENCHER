import { POLL_INTERVAL_MS, shouldPoll } from '../src/data/polling';

describe('shouldPoll truth table', () => {
  const appStates = ['active', 'background', 'inactive', 'unknown'];
  const runStates = ['LIVE', 'CLOSED', 'HISTORICAL', 'UNKNOWN', null];

  for (const appState of appStates) {
    for (const focused of [true, false]) {
      for (const runState of runStates) {
        const expected = appState === 'active' && focused && runState === 'LIVE';
        it(`app=${appState} focused=${focused} run=${String(runState)} -> ${expected}`, () => {
          expect(shouldPoll({ appState, focused, runState })).toBe(expected);
        });
      }
    }
  }

  it('polls exactly once combination out of 40', () => {
    let count = 0;
    for (const appState of appStates) for (const focused of [true, false]) for (const runState of runStates) if (shouldPoll({ appState, focused, runState })) count += 1;
    expect(count).toBe(1);
  });

  it('uses the web dashboard period', () => {
    expect(POLL_INTERVAL_MS).toBe(10_000);
  });
});
