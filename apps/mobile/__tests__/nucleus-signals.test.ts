import { parseToken, parseTokens } from '../src/data/parsers';
import { absentCoreSignals, beamTone, defaultSelection, SIGNAL_KEYS, SIGNAL_LABELS, signalsFromDetail, signalsFromListToken, statusText, type SignalData } from '../src/ui/nucleus/signals';
import { apiFixture, rootFixture } from './fixturesLoader';

describe('beam tone (state -> visual tone)', () => {
  it('AVAILABLE is solid', () => {
    expect(beamTone('AVAILABLE')).toBe('solid');
    expect(beamTone('available')).toBe('solid');
    expect(beamTone('VALUE')).toBe('solid');
  });

  it('PARTIAL, DEGRADED, PENDING and STALE are dashed', () => {
    for (const s of ['PARTIAL', 'DEGRADED', 'PENDING', 'STALE']) expect(beamTone(s)).toBe('dashed');
  });

  it('MISSING, UNAVAILABLE, unknown text and absent status are dotted', () => {
    for (const s of ['MISSING', 'UNAVAILABLE', 'SOMETHING_NEW', '', 'ERROR']) expect(beamTone(s)).toBe('dotted');
    expect(beamTone(null)).toBe('dotted');
  });

  it('never relabels: the shown text is the real status', () => {
    expect(statusText('DEGRADED')).toBe('DEGRADED');
    expect(statusText('PENDING')).toBe('PENDING');
    expect(statusText('STALE')).toBe('STALE');
    expect(statusText(null)).toBe('MISSING');
    expect(statusText('SOMETHING_NEW')).toBe('SOMETHING_NEW');
    for (const text of ['Parcial', 'Disponible', 'Sin datos']) expect(statusText('PARTIAL')).not.toBe(text);
  });
});

describe('signals', () => {
  it('has the eight signals with Spanish labels', () => {
    expect([...SIGNAL_KEYS]).toEqual(['market', 'activity', 'holder', 'wallet', 'developer', 'lineage', 'migration', 'security']);
    expect(SIGNAL_KEYS.map((k) => SIGNAL_LABELS[k])).toEqual(['Mercado', 'Actividad', 'Holders', 'Wallets', 'Developer', 'Lineage', 'Migración', 'Seguridad']);
  });

  it('builds the statuses of a full token payload from its panels, keeping MISSING as MISSING', () => {
    const signals = signalsFromDetail(parseToken(apiFixture.live.token));
    const by = Object.fromEntries(signals.map((s) => [s.key, s]));
    expect(signals.map((s) => s.key)).toEqual([...SIGNAL_KEYS]);
    expect(by.market).toMatchObject({ status: 'AVAILABLE', tone: 'solid' });
    expect(by.wallet).toMatchObject({ status: 'PARTIAL', tone: 'dashed' });
    expect(by.lineage).toMatchObject({ status: 'MISSING', tone: 'dotted' });
    expect(by.security).toMatchObject({ status: 'AVAILABLE', tone: 'solid' });
    expect(by.security!.detail).toMatchObject({ provider: 'gmgn+solana_rpc' });
  });

  it('a component the payload does not carry is not invented as a node: it is reported as absent', () => {
    const signals = signalsFromDetail(parseToken(rootFixture.token_details[0]));
    expect(signals.find((s) => s.key === 'wallet')).toBeUndefined();
    expect(absentCoreSignals(signals)).toContain('wallet');
    expect(signals.find((s) => s.key === 'market')).toBeDefined();
  });

  it('builds signals from a tokens-list row without detail', () => {
    const list = parseTokens({ tokens: [{ id: 'A', address: 'A', component_statuses: { wallet: 'PARTIAL', holder: 'DEGRADED' }, market: { price_usd: 1 } }] });
    const signals = signalsFromListToken(list.tokens![0]!);
    const by = Object.fromEntries(signals.map((s) => [s.key, s]));
    expect(by.market).toMatchObject({ status: 'AVAILABLE', detail: null });
    expect(by.wallet).toMatchObject({ status: 'PARTIAL', tone: 'dashed', detail: null });
    expect(by.holder).toMatchObject({ status: 'DEGRADED', tone: 'dashed' });
    expect(by.security).toBeUndefined(); // the row carries no security status: not drawn, listed as absent
    expect(absentCoreSignals(signals)).toEqual(['activity', 'developer', 'lineage', 'migration', 'security']);
  });

  it('a list row without any market value has a MISSING market signal', () => {
    const list = parseTokens({ tokens: [{ id: 'A', address: 'A' }] });
    expect(signalsFromListToken(list.tokens![0]!).find((s) => s.key === 'market')).toMatchObject({ status: null, tone: 'dotted' });
  });
});

describe('default selection', () => {
  const make = (statuses: Partial<Record<(typeof SIGNAL_KEYS)[number], string | null>>): SignalData[] =>
    SIGNAL_KEYS.map((key) => {
      const status = statuses[key] === undefined ? 'AVAILABLE' : (statuses[key] as string | null);
      return { key, label: SIGNAL_LABELS[key], status, tone: beamTone(status), detail: null };
    });

  it('is the first signal that is not AVAILABLE, in ring order', () => {
    expect(defaultSelection(make({ holder: 'PARTIAL', security: 'MISSING' }))).toBe('holder');
    expect(defaultSelection(make({ market: 'PENDING' }))).toBe('market');
    expect(defaultSelection(make({ lineage: null }))).toBe('lineage');
  });

  it('is market when everything is AVAILABLE', () => {
    expect(defaultSelection(make({}))).toBe('market');
  });
});
