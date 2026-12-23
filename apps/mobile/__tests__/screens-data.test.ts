import { ALL, applyFilter, countByCategory, filterOptions } from '../src/data/activityFilter';
import { buildComponentCards, COMPONENT_ORDER } from '../src/data/components';
import { parseActivity, parseToken, parseTokens } from '../src/data/parsers';
import { componentStatusCounts, filterTokens, tokenTitle, uniqueTokens } from '../src/data/tokenSummary';
import { componentColor, componentTokenName, darkTokens } from '../src/theme/tokens';
import { isBannerVisible, screenEdges } from '../src/ui/insets';
import { INITIAL_STATE, type ConnectionState } from '../src/connection/machine';
import { apiFixture, rootFixture } from './fixturesLoader';

describe('component cards', () => {
  it('has the twelve cards of the web graph in order, and each has a colour mapping', () => {
    expect(COMPONENT_ORDER).toEqual(['market', 'liquidity', 'activity', 'holder', 'wallet', 'developer', 'lineage', 'migration', 'security', 'fusion', 'decision', 'risk']);
    for (const name of COMPONENT_ORDER) expect(componentColor(darkTokens, name)).toBe(darkTokens[componentTokenName[name]]);
  });

  it('builds cards from a detail with component_panels', () => {
    const cards = buildComponentCards(parseToken(apiFixture.live.token));
    expect(cards.map((c) => c.key)).toEqual([...COMPONENT_ORDER]);
    const by = Object.fromEntries(cards.map((c) => [c.key, c]));
    expect(by.market).toMatchObject({ status: 'AVAILABLE', provider: 'fixture_market', quality: 1 });
    expect(by.security).toMatchObject({ status: 'AVAILABLE', provider: 'gmgn+solana_rpc', quality: 0.8 });
    expect(by.wallet!.status).toBe('PARTIAL');
    expect(by.lineage!.status).toBe('MISSING');
    expect(by.decision).toMatchObject({ status: 'WATCH', value: 'score MISSING · conf 0.00' });
    expect(by.risk!.status).toBe('BLOCK');
    expect(by.fusion).toMatchObject({ status: 'AVAILABLE', value: 'versión m3m3-fusion/v1' });
  });

  it('liquidity comes from signal_components when there is no panel', () => {
    const cards = buildComponentCards(parseToken(rootFixture.token_details[0]));
    const liquidity = cards.find((c) => c.key === 'liquidity')!;
    expect(liquidity).toMatchObject({ status: 'AVAILABLE', value: '$68.2K' });
  });

  it('a component the payload does not carry is MISSING with EVIDENCE_NOT_AVAILABLE, never blank', () => {
    const cards = buildComponentCards(parseToken(rootFixture.token_details[0]));
    const wallet = cards.find((c) => c.key === 'wallet')!;
    expect(wallet).toMatchObject({ status: null, value: null, provider: null, reasons: ['EVIDENCE_NOT_AVAILABLE'] });
  });

  it('a token without any market data has a MISSING market card; an UNAVAILABLE fusion keeps its status', () => {
    const detail = parseToken({ id: 'x', fusion: { status: 'UNAVAILABLE' } });
    const cards = Object.fromEntries(buildComponentCards(detail).map((c) => [c.key, c]));
    expect(cards.market!.status).toBeNull();
    expect(cards.fusion!.status).toBe('UNAVAILABLE');
    expect(cards.decision!.status).toBeNull();
    expect(cards.risk!.status).toBeNull();
  });
});

describe('activity filters', () => {
  const view = parseActivity(apiFixture.live.activity);

  it('uses the payload filter list, ALL first', () => {
    expect(filterOptions(view)).toEqual(['ALL', 'DISCOVERY', 'EVIDENCE', 'PROVIDER', 'DECISION', 'RISK', 'OUTCOME', 'SYSTEM', 'ERROR']);
  });

  it('derives chips from the events when the payload has no list, and adds unlisted categories', () => {
    expect(filterOptions({ status: null, filters: null, events: view.events })).toEqual(['ALL', 'DECISION', 'EVIDENCE', 'DISCOVERY', 'PROVIDER', 'SYSTEM']);
    expect(filterOptions({ status: null, filters: ['ALL', 'RISK'], events: view.events! })).toContain('PROVIDER');
    expect(filterOptions({ status: null, filters: null, events: null })).toEqual(['ALL']);
  });

  it('filters and counts by category', () => {
    const events = view.events!;
    expect(applyFilter(events, ALL)).toHaveLength(8);
    expect(applyFilter(events, 'EVIDENCE')).toHaveLength(3);
    expect(applyFilter(events, 'ERROR')).toHaveLength(0);
    expect(countByCategory(events)).toMatchObject({ ALL: 8, EVIDENCE: 3, PROVIDER: 2, DECISION: 1, DISCOVERY: 1, SYSTEM: 1 });
  });

  it('only events with a token can open a token detail', () => {
    const withToken = view.events!.filter((e) => e.token !== null).map((e) => e.category);
    expect(new Set(withToken)).toEqual(new Set(['DECISION', 'EVIDENCE', 'DISCOVERY']));
  });
});

describe('token list helpers', () => {
  const tokens = parseTokens(apiFixture.live.tokens).tokens!;

  it('searches symbol, name and address, client side', () => {
    expect(filterTokens(tokens, 'fix').map((t) => t.id)).toHaveLength(1);
    expect(filterTokens(tokens, 'synthetic')).toHaveLength(1);
    expect(filterTokens(tokens, 'so1111')).toHaveLength(1);
    expect(filterTokens(tokens, '0x1234')).toHaveLength(1);
    expect(filterTokens(tokens, 'nothing-like-this')).toHaveLength(0);
    expect(filterTokens(tokens, '')).toHaveLength(2);
  });

  it('title falls back to name, then null', () => {
    expect(tokenTitle(tokens[0]!)).toBe('FIX');
    expect(tokenTitle(tokens[1]!)).toBeNull();
  });

  it('summarises component statuses in a stable order, null when absent', () => {
    expect(componentStatusCounts(tokens[0]!)).toEqual([
      { status: 'AVAILABLE', count: 1 },
      { status: 'PARTIAL', count: 4 },
      { status: 'MISSING', count: 2 },
    ]);
    expect(componentStatusCounts(parseTokens(rootFixture.tokens).tokens![0]!)).toBeNull();
  });

  it('keeps the newest evaluation per token', () => {
    const rows = parseTokens({ tokens: [{ id: 'a', timestamp: '2' }, { id: 'b' }, { id: 'a', timestamp: '1' }] }).tokens!;
    expect(uniqueTokens(rows).map((t) => [t.id, t.timestamp])).toEqual([['a', '2'], ['b', null]]);
  });
});

describe('top safe-area inset (A3 known issue: banner doubled it)', () => {
  it('a screen under the banner does not pad the top again', () => {
    expect(screenEdges(true)).toEqual(['left', 'right']);
    expect(screenEdges(false)).toEqual(['top', 'left', 'right']);
  });

  const profile = { server: 'h:1', ssl: false, username: 'u', expectedInstanceId: 'i' };
  const instance = { server: 'M3M3 Trencher', apiVersion: 'v1', instanceId: 'i', tls: false };
  const states: [ConnectionState, boolean][] = [
    [INITIAL_STATE, false],
    [{ status: 'ONLINE', profile, instance, lastOkAt: 1 }, false],
    [{ status: 'OFFLINE', profile, instance, from: 'ONLINE', reason: 'NETWORK', lastOkAt: 1 }, true],
    [{ status: 'DEGRADED', profile, instance, from: 'ONLINE', reason: 'BUSY', retryAfterSeconds: 5, lastOkAt: 1 }, true],
    // a failed login is not a signed-in session: the connect screen shows its own message, no banner
    [{ status: 'DEGRADED', profile, instance, from: 'AUTHENTICATING', reason: 'BUSY', retryAfterSeconds: 5, lastOkAt: null }, false],
    [{ status: 'SESSION_EXPIRED', profile, instance, reason: 'UNAUTHORIZED' }, false],
  ];
  it.each(states)('banner visibility for %j', (state, expected) => {
    expect(isBannerVisible(state)).toBe(expected);
  });
});
