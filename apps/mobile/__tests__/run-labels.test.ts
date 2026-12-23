import { runChainTag, runSummaryLine, splitRunId } from '../src/data/runLabels';

const ROOT = 'calibration-24h-20261112T090000Z';

describe('splitRunId / runChainTag', () => {
  it('derives the chain from the suffix', () => {
    expect(splitRunId(`${ROOT}-robinhood`)).toEqual({ root: ROOT, chain: 'robinhood' });
    expect(splitRunId(`${ROOT}-SOLANA`)).toEqual({ root: ROOT, chain: 'solana' });
    expect(splitRunId(ROOT)).toEqual({ root: ROOT, chain: null });
    expect(splitRunId('-robinhood')).toEqual({ root: '-robinhood', chain: null });
  });

  it('labels the unsuffixed root "main" only when chain siblings exist', () => {
    const all = [ROOT, `${ROOT}-robinhood`, `${ROOT}-solana`];
    expect(runChainTag(ROOT, all)).toBe('main');
    expect(runChainTag(`${ROOT}-robinhood`, all)).toBe('robinhood');
    expect(runChainTag(`${ROOT}-solana`, all)).toBe('solana');
  });

  it('standalone runs and unrelated roots get no tag', () => {
    expect(runChainTag('fixture-live-v1', ['fixture-live-v1', 'fixture-closed-v1'])).toBeNull();
    expect(runChainTag('other-root', [ROOT, `${ROOT}-solana`, 'other-root'])).toBeNull();
  });
});

describe('runSummaryLine', () => {
  const labels = { lastActivity: 'Última actividad', decisions: 'decisiones' };
  const now = new Date(2026, 10, 13, 12, 0, 0).getTime();

  it('prints both fragments when present', () => {
    const line = runSummaryLine({ lastActivityAt: new Date(2026, 10, 12, 10, 0, 0).toISOString(), decisionCount: 42 }, labels, now);
    expect(line).toBe('Última actividad 12/11 10:00:00 · 42 decisiones');
  });

  it('omits the decisions fragment instead of printing MISSING', () => {
    const line = runSummaryLine({ lastActivityAt: new Date(2026, 10, 13, 10, 0, 0).toISOString(), decisionCount: null }, labels, now);
    expect(line).toBe('Última actividad 10:00:00');
    expect(line).not.toMatch(/MISSING/);
  });

  it('omits the time fragment and returns null when nothing is known', () => {
    expect(runSummaryLine({ lastActivityAt: null, decisionCount: 3 }, labels, now)).toBe('3 decisiones');
    expect(runSummaryLine({ lastActivityAt: null, decisionCount: null }, labels, now)).toBeNull();
    expect(runSummaryLine({ lastActivityAt: 'garbage', decisionCount: null }, labels, now)).toBeNull();
  });

  it('keeps a real zero', () => {
    expect(runSummaryLine({ lastActivityAt: null, decisionCount: 0 }, labels, now)).toBe('0 decisiones');
  });
});
