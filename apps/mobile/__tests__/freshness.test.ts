import { combineFreshness, computeFreshness, LIVE_MAX_AGE_MS } from '../src/data/freshness';
import { asEpoch, formatAge, formatClock, formatDateTime, formatNumber, formatRatioPct, formatScalar, formatUsd, matchesQuery, MISSING, parseTimestamp } from '../src/data/format';

const base = { connection: 'ONLINE', fetchedAt: 100_000, lastAttemptFailed: false, runState: 'LIVE', now: 105_000 };

describe('computeFreshness (stale marker logic)', () => {
  it('no data -> NONE, whatever the connection says', () => {
    for (const connection of ['ONLINE', 'OFFLINE', 'DEGRADED']) {
      expect(computeFreshness({ ...base, connection, fetchedAt: null })).toBe('NONE');
    }
  });

  it('OFFLINE connection -> OFFLINE marker, even for a closed run', () => {
    expect(computeFreshness({ ...base, connection: 'OFFLINE' })).toBe('OFFLINE');
    expect(computeFreshness({ ...base, connection: 'OFFLINE', runState: 'CLOSED' })).toBe('OFFLINE');
  });

  it('DEGRADED connection or a failed last refresh -> STALE', () => {
    expect(computeFreshness({ ...base, connection: 'DEGRADED' })).toBe('STALE');
    expect(computeFreshness({ ...base, lastAttemptFailed: true })).toBe('STALE');
    expect(computeFreshness({ ...base, lastAttemptFailed: true, runState: 'CLOSED' })).toBe('STALE');
  });

  it('LIVE data older than 30 s is STALE (polling paused), exactly at the limit it is still current', () => {
    expect(computeFreshness({ ...base, now: base.fetchedAt + LIVE_MAX_AGE_MS })).toBe('CURRENT');
    expect(computeFreshness({ ...base, now: base.fetchedAt + LIVE_MAX_AGE_MS + 1 })).toBe('STALE');
  });

  it('non-LIVE runs do not age out', () => {
    for (const runState of ['CLOSED', 'HISTORICAL', 'UNKNOWN', null]) {
      expect(computeFreshness({ ...base, runState, now: base.fetchedAt + 3_600_000 })).toBe('CURRENT');
    }
  });

  it('fresh data on a healthy connection is CURRENT', () => {
    expect(computeFreshness(base)).toBe('CURRENT');
  });

  it('combineFreshness takes the worst, empty is NONE', () => {
    expect(combineFreshness([])).toBe('NONE');
    expect(combineFreshness(['CURRENT', 'CURRENT'])).toBe('CURRENT');
    expect(combineFreshness(['CURRENT', 'STALE'])).toBe('STALE');
    expect(combineFreshness(['STALE', 'OFFLINE', 'CURRENT'])).toBe('OFFLINE');
    expect(combineFreshness(['CURRENT', 'NONE'])).toBe('NONE');
  });
});

describe('format helpers: absent values are MISSING', () => {
  it('numbers, ratios, money, text, scalars', () => {
    for (const bad of [null, undefined, NaN, Infinity]) {
      expect(formatNumber(bad as number)).toBe(MISSING);
      expect(formatRatioPct(bad as number)).toBe(MISSING);
      expect(formatUsd(bad as number)).toBe(MISSING);
    }
    expect(formatNumber(0)).toBe('0');
    expect(formatRatioPct(0)).toBe('0.0%');
    expect(formatRatioPct(0.384)).toBe('38.4%');
    expect(formatUsd(0)).toBe('$0');
    expect(formatUsd(0.0042)).toBe('$0.0042');
    expect(formatUsd(68240)).toBe('$68.2K');
    expect(formatUsd(420000)).toBe('$420.0K');
    expect(formatUsd(1_250_000)).toBe('$1.3M');
    expect(formatUsd(12.4)).toBe('$12.40');
    expect(formatScalar(null)).toBe(MISSING);
    expect(formatScalar('')).toBe(MISSING);
    expect(formatScalar(true)).toBe('sí');
    expect(formatScalar(0.31)).toBe('0.31');
  });

  it('timestamps', () => {
    expect(parseTimestamp(null)).toBeNull();
    expect(parseTimestamp('garbage')).toBeNull();
    expect(parseTimestamp('2026-10-23T12:00:00.000000Z')).toBe(Date.UTC(2026, 9, 23, 12, 0, 0));
    expect(parseTimestamp('2026-10-23T12:00:00.5Z')).toBe(Date.UTC(2026, 9, 23, 12, 0, 0, 500));
    expect(asEpoch(5)).toBe(5);
    expect(formatClock(null)).toBe(MISSING);
    expect(formatDateTime('nope')).toBe(MISSING);
    const local = new Date(2026, 9, 23, 7, 5, 9).getTime();
    expect(formatClock(local)).toBe('07:05:09');
    expect(formatDateTime(local)).toBe('23/10 07:05:09');
  });

  it('relative age', () => {
    const now = 1_000_000_000;
    expect(formatAge(null, now)).toBe(MISSING);
    expect(formatAge(now - 1000, now)).toBe('ahora');
    expect(formatAge(now + 60_000, now)).toBe('ahora'); // clock skew
    expect(formatAge(now - 12_000, now)).toBe('hace 12 s');
    expect(formatAge(now - 5 * 60_000, now)).toBe('hace 5 min');
    expect(formatAge(now - 3 * 3_600_000, now)).toBe('hace 3 h');
    expect(formatAge(now - 2 * 86_400_000, now)).toBe('hace 2 d');
  });

  it('search is case-insensitive over any field and empty matches all', () => {
    expect(matchesQuery(['FIX', null], 'fix')).toBe(true);
    expect(matchesQuery([null, 'So1111'], '  so11 ')).toBe(true);
    expect(matchesQuery(['abc'], 'zzz')).toBe(false);
    expect(matchesQuery([], '')).toBe(true);
  });
});
