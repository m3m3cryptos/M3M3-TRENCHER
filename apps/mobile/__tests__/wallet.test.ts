import { readFileSync, readdirSync } from 'fs';
import { join } from 'path';

import { curvePoints, looksLikeSolanaAddress, parseWallet, periodChange, shortAddress } from '../src/data/wallet';
import { chartPath } from '../src/ui/WalletChart';

const load = (name: string): any => JSON.parse(readFileSync(join(__dirname, 'fixtures', 'wallet', `${name}.json`), 'utf8'));

describe('wallet view (read-only snapshot)', () => {
  it('parses a complete snapshot with its history curve', () => {
    const view = parseWallet(load('complete'));
    if (view.status !== 'AVAILABLE') throw new Error('expected AVAILABLE');
    expect(view.snapshotStatus).toBe('COMPLETE');
    const [wallet] = view.wallets;
    expect(wallet!.totalValueUsd).toBeCloseTo(54.831, 3);
    expect(wallet!.cashUsd).toBeCloseTo(0.831, 3);
    expect(periodChange(wallet!, 'all')).toBeCloseTo(-773.29, 2);
    expect(curvePoints(wallet!.history)).toHaveLength(3);
    expect(wallet!.activity[0]!.type).toBe('buy');
  });

  it('a partial snapshot keeps unknown values null, never 0', () => {
    const view = parseWallet(load('partial'));
    if (view.status !== 'AVAILABLE') throw new Error('expected AVAILABLE');
    expect(view.snapshotStatus).toBe('PARTIAL');
    const wallet = view.wallets[0]!;
    expect(wallet.totalValueUsd).toBeNull();
    expect(wallet.positions.find((p) => p.valueUsd === null)).toBeDefined();
    expect(wallet.stats['7d']).toBeNull();
    expect(wallet.errors.some((e) => e.includes('GMGN_RATE_LIMITED'))).toBe(true);
    expect(curvePoints(wallet.history)).toEqual([]);
  });

  it('before any collection the tab says so', () => {
    expect(parseWallet(load('../v1/v1-running/wallet'))).toEqual({ status: 'UNAVAILABLE', reason: 'NOT_COLLECTED', watchlist: [], watchlistError: null });
    expect(parseWallet({})).toEqual({ status: 'UNAVAILABLE', reason: null, watchlist: [], watchlistError: null });
    expect(parseWallet({ status: 'UNAVAILABLE', reason: 'NOT_COLLECTED', watchlist: ['A', 3] })).toEqual({
      status: 'UNAVAILABLE',
      reason: 'NOT_COLLECTED',
      watchlist: ['A'],
      watchlistError: null,
    });
  });

  it('an unreadable stored list is reported, not shown as empty', () => {
    const view = parseWallet({ status: 'UNAVAILABLE', reason: 'NOT_COLLECTED', watchlist: [], watchlist_error: 'WATCHLIST_UNREADABLE' });
    expect(view.watchlistError).toBe('WATCHLIST_UNREADABLE');
  });

  it('unknown token accounts leave the positions subtotal unknown, not zero', () => {
    const raw = load('complete');
    const w = { ...raw.wallets[0], positions: [], positions_value_usd: null, total_value_usd: null };
    const view = parseWallet({ ...raw, wallets: [w] });
    if (view.status !== 'AVAILABLE') throw new Error('expected AVAILABLE');
    expect(view.wallets[0]!.positionsValueUsd).toBeNull();
    expect(view.wallets[0]!.totalValueUsd).toBeNull();
  });

  it('ignores malformed values instead of inventing them', () => {
    const raw = load('complete');
    raw.wallets[0].total_value_usd = 'NaN';
    raw.wallets[0].positions.push({ symbol: 'NOMINT' });
    raw.history[raw.wallets[0].address].push(['not a date', 10]);
    const view = parseWallet(raw);
    if (view.status !== 'AVAILABLE') throw new Error('expected AVAILABLE');
    expect(view.wallets[0]!.totalValueUsd).toBeNull();
    expect(view.wallets[0]!.positions.every((p) => p.mint.length > 0)).toBe(true);
    expect(view.wallets[0]!.history).toHaveLength(3);
  });

  it('accepts a public address shape and rejects keys, phrases and EVM addresses before sending', () => {
    expect(looksLikeSolanaAddress('USxhdMQhkMoYC52vEK6giwuQeu2F5SWuXeqS3EeyidB')).toBe(true);
    expect(looksLikeSolanaAddress(' USxhdMQhkMoYC52vEK6giwuQeu2F5SWuXeqS3EeyidB ')).toBe(true);
    expect(looksLikeSolanaAddress('5'.repeat(88))).toBe(false);
    expect(looksLikeSolanaAddress('word '.repeat(12))).toBe(false);
    expect(looksLikeSolanaAddress('0x' + 'a'.repeat(40))).toBe(false);
    expect(looksLikeSolanaAddress('0OIl'.repeat(10))).toBe(false);
  });

  it('shortens addresses as first 4 ... last 4', () => {
    expect(shortAddress('7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU')).toBe('7xKX...gAsU');
  });
});

describe('wallet chart geometry', () => {
  it('needs two points and stays inside the box', () => {
    expect(chartPath([[1, 5]], 300, 140)).toBeNull();
    const path = chartPath([[0, 10], [1, 20], [2, 15]], 300, 140)!;
    const numbers = path.line.match(/-?\d+(\.\d+)?/g)!.map(Number);
    expect(numbers.every((n) => n >= 0 && n <= 300)).toBe(true);
    expect(path.area.endsWith('Z')).toBe(true);
  });

  it('a flat series is drawn in the middle, not at an edge', () => {
    const path = chartPath([[0, 5], [1, 5]], 200, 100)!;
    expect(path.line).toBe('M0.0,50.0 L200.0,50.0');
  });
});

describe('wallet screen boundaries (static)', () => {
  const source = readFileSync(join(__dirname, '..', 'app', '(tabs)', 'wallet.tsx'), 'utf8');
  it('has no deposit, swap, send or order actions and calls only GET /api/v1/wallet', () => {
    expect(source).not.toMatch(/\b(swap|deposit|depositar|withdraw|sendTransaction|order|buy|sell)\b/i);
    expect(source).not.toMatch(/method:\s*'(POST|PUT|DELETE)'/);
    expect(source).toContain('DATA_ROUTES.wallet');
  });

  it('the fixtures were generated, not hand-written', () => {
    expect(readdirSync(join(__dirname, 'fixtures', 'wallet')).sort()).toEqual(['_meta.json', 'complete.json', 'partial.json']);
    expect(load('_meta').synthetic).toBe(true);
  });
});
