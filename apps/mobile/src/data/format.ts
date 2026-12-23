/** Pure display helpers. A null/undefined/invalid value is rendered as `MISSING`, never as 0 or blank. */

export const MISSING = 'MISSING';

const pad = (n: number): string => (n < 10 ? `0${n}` : String(n));

/**
 * Parses an ISO-8601 timestamp (the API sends `...Z` with 0, 3 or 6 fractional digits).
 * Fractions are normalised to milliseconds first because not every JS engine accepts 6 digits.
 */
export function parseTimestamp(value: unknown): number | null {
  if (typeof value !== 'string') return null;
  const text = value.trim();
  if (text === '') return null;
  const normalised = text.replace(/\.(\d+)/, (_m, digits: string) => `.${digits.slice(0, 3).padEnd(3, '0')}`);
  const ms = Date.parse(normalised);
  return Number.isFinite(ms) ? ms : null;
}

export function asEpoch(value: unknown): number | null {
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  return parseTimestamp(value);
}

/** hh:mm:ss in the device's local time. */
export function formatClock(value: unknown): string {
  const ms = asEpoch(value);
  if (ms === null) return MISSING;
  const d = new Date(ms);
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

/**
 * Timestamp for lists and "Último dato": `hh:mm:ss` when the instant falls on today's local calendar day,
 * `dd/mm hh:mm:ss` otherwise. `now` is injectable for tests.
 */
export function formatSmartTime(value: unknown, now: number = Date.now()): string {
  const ms = asEpoch(value);
  if (ms === null) return MISSING;
  const d = new Date(ms);
  const today = new Date(now);
  const sameDay =
    d.getFullYear() === today.getFullYear() && d.getMonth() === today.getMonth() && d.getDate() === today.getDate();
  return sameDay ? formatClock(ms) : formatDateTime(ms);
}

/** dd/mm hh:mm:ss in local time. */
export function formatDateTime(value: unknown): string {
  const ms = asEpoch(value);
  if (ms === null) return MISSING;
  const d = new Date(ms);
  return `${pad(d.getDate())}/${pad(d.getMonth() + 1)} ${formatClock(ms)}`;
}

/** "hace 5 s / 3 min / 2 h / 4 d". Negative ages (clock skew) are shown as "ahora". */
export function formatAge(fromMs: unknown, nowMs: number): string {
  const from = asEpoch(fromMs);
  if (from === null) return MISSING;
  const seconds = Math.round((nowMs - from) / 1000);
  if (seconds < 5) return 'ahora';
  if (seconds < 60) return `hace ${seconds} s`;
  if (seconds < 3600) return `hace ${Math.floor(seconds / 60)} min`;
  if (seconds < 86400) return `hace ${Math.floor(seconds / 3600)} h`;
  return `hace ${Math.floor(seconds / 86400)} d`;
}

export function formatNumber(value: number | null | undefined, digits = 0): string {
  if (typeof value !== 'number' || !Number.isFinite(value)) return MISSING;
  if (Number.isInteger(value) && digits === 0) return String(value);
  return value.toFixed(digits);
}

export function formatRatioPct(value: number | null | undefined): string {
  if (typeof value !== 'number' || !Number.isFinite(value)) return MISSING;
  return `${(value * 100).toFixed(1)}%`;
}

/** Compact USD: $1.2M, $68.2K, $12.40, $0.0042. */
export function formatUsd(value: number | null | undefined): string {
  if (typeof value !== 'number' || !Number.isFinite(value)) return MISSING;
  const abs = Math.abs(value);
  if (abs >= 1e9) return `$${(value / 1e9).toFixed(1)}B`;
  if (abs >= 1e6) return `$${(value / 1e6).toFixed(1)}M`;
  if (abs >= 1e3) return `$${(value / 1e3).toFixed(1)}K`;
  if (abs >= 1) return `$${value.toFixed(2)}`;
  if (abs === 0) return '$0';
  return `$${Number(value.toPrecision(3))}`;
}

export function formatText(value: string | null | undefined): string {
  return typeof value === 'string' && value.trim() !== '' ? value : MISSING;
}

/** Any scalar for key/value rows. */
export function formatScalar(value: unknown): string {
  if (value === null || value === undefined) return MISSING;
  if (typeof value === 'number') return Number.isFinite(value) ? (Number.isInteger(value) ? String(value) : String(Number(value.toPrecision(4)))) : MISSING;
  if (typeof value === 'boolean') return value ? 'sí' : 'no';
  if (typeof value === 'string') return value.trim() === '' ? MISSING : value;
  return MISSING;
}

/** Substring search used by the Tokens list (case-insensitive). */
export function matchesQuery(haystacks: (string | null | undefined)[], query: string): boolean {
  const q = query.trim().toLowerCase();
  if (q === '') return true;
  return haystacks.some((h) => typeof h === 'string' && h.toLowerCase().includes(q));
}
