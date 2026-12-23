import { formatSmartTime, MISSING } from '../src/data/format';

describe('formatSmartTime', () => {
  const now = new Date(2026, 10, 13, 15, 30, 0).getTime(); // 13/11/2026 15:30 local

  it('shows hh:mm:ss only for today (local day)', () => {
    expect(formatSmartTime(new Date(2026, 10, 13, 0, 0, 1).getTime(), now)).toBe('00:00:01');
    expect(formatSmartTime(new Date(2026, 10, 13, 23, 59, 59).getTime(), now)).toBe('23:59:59');
  });

  it('adds dd/mm when the event is not from today', () => {
    expect(formatSmartTime(new Date(2026, 10, 12, 23, 59, 59).getTime(), now)).toBe('12/11 23:59:59');
    expect(formatSmartTime(new Date(2026, 9, 3, 9, 5, 7).getTime(), now)).toBe('03/10 09:05:07');
  });

  it('same day-of-month in another month or year is not "today"', () => {
    expect(formatSmartTime(new Date(2026, 9, 13, 10, 0, 0).getTime(), now)).toBe('13/10 10:00:00');
    expect(formatSmartTime(new Date(2025, 10, 13, 10, 0, 0).getTime(), now)).toBe('13/11 10:00:00');
  });

  it('accepts ISO strings and epoch numbers; garbage is MISSING', () => {
    const iso = new Date(2026, 10, 13, 8, 1, 2).toISOString();
    expect(formatSmartTime(iso, now)).toBe('08:01:02');
    expect(formatSmartTime(null, now)).toBe(MISSING);
    expect(formatSmartTime('nope', now)).toBe(MISSING);
  });
});
