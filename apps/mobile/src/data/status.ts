import type { TokenName } from '../theme/tokens';

/**
 * Status vocabulary shared by every data screen.
 *
 * Tone follows the web dashboard's `tone()` (src/m3m3/dashboard/static/app.js): bad > warn > good >
 * neutral, matched by substring so compound values such as "STOPPED · RUN CLOSED" still classify.
 * On top of colour every status carries a glyph (the non-colour cue) and its own text, so
 * MISSING / PARTIAL / DEGRADED / PENDING / UNAVAILABLE are never conveyed by colour alone.
 */

export type StatusKey = string;

export interface StatusInfo {
  /** Canonical upper-case text shown in the chip. `MISSING` for absent values, `UNKNOWN` for unrecognised ones. */
  label: string;
  /** Theme colour token. */
  tone: TokenName;
  /** Non-colour cue (a glyph). */
  cue: string;
  /** Spanish description for screen readers. */
  description: string;
  /** True for the five "data quality" states that must always be shown literally. */
  isDataGap: boolean;
  /** The original text when it was not recognised (label is then `UNKNOWN`). */
  raw: string | null;
}

// Order matters (bad > warn > good, matched by substring), so a word that contains a good one is listed before it:
// INCOMPLETE contains COMPLETE, INVALID contains VALID, MISMATCH contains MATCH, UNAVAILABLE contains AVAILABLE.
const BAD = /FAIL|BLOCK|MISSING|DIVERGED|ERROR|UNAVAILABLE|OFFLINE|INVALID|ABORTED|MISMATCH/;
const WARN = /INCOMPLETE|NOT_READY|NOT_STARTED|NOT_PUBLISHED|UNKNOWN|HISTORICAL|CLOSED|DEGRADED|PARTIAL|WATCH|DEFER|STOPPED|DISABLED|STALE|WARNING/;
const GOOD = /LIVE|VALID|MATCH|VERIFIED|HEALTHY|AVAILABLE|COMPLETE|RECOVERED|RUNNING|ONLINE|VALUE/;

/** Words the app knows; anything else is shown as UNKNOWN (the raw text is kept in `raw`). */
const KNOWN: ReadonlySet<string> = new Set([
  'LIVE', 'CLOSED', 'HISTORICAL', 'UNKNOWN',
  'AVAILABLE', 'VALUE', 'PARTIAL', 'MISSING', 'DEGRADED', 'PENDING', 'UNAVAILABLE', 'DISABLED',
  'HEALTHY', 'COMPLETE', 'RECOVERED', 'RUNNING', 'ONLINE', 'OFFLINE', 'STALE', 'VALID', 'MATCH',
  'VERIFIED', 'STOPPED', 'FAILED', 'FAIL', 'ERROR', 'WARNING', 'DIVERGED',
  'ENTER', 'WATCH', 'REJECT', 'ALLOW', 'DEFER', 'BLOCK',
  'READY', 'NOT_READY', 'CANDIDATE', 'EVIDENCE_ONLY', 'NOT_IMPLEMENTED', 'MISSING_INPUT',
  'FINAL_FROZEN', 'PUBLISHED', 'CLEAN',
  // V1 provenance campaigns: lifecycle, classification, close and replay states, shown literally.
  'INCOMPLETE', 'INVALID', 'ABORTED', 'NOT_STARTED', 'DIGEST_MISMATCH', 'STOPPING', 'STARTING', 'NOT_PUBLISHED',
  'ADMITTED', 'FILTERED',
]);

const GLYPH: Record<string, { cue: string; description: string }> = {
  MISSING: { cue: '∅', description: 'dato faltante' },
  PARTIAL: { cue: '◐', description: 'datos parciales' },
  DEGRADED: { cue: '▼', description: 'degradado' },
  PENDING: { cue: '…', description: 'pendiente' },
  UNAVAILABLE: { cue: '⊘', description: 'no disponible' },
  UNKNOWN: { cue: '?', description: 'estado desconocido' },
  MISSING_INPUT: { cue: '∅', description: 'entrada faltante' },
  STALE: { cue: '⏱', description: 'dato obsoleto' },
  INCOMPLETE: { cue: '◐', description: 'incompleto' },
  INVALID: { cue: '✕', description: 'inválido' },
  ABORTED: { cue: '✕', description: 'abortado' },
  OFFLINE: { cue: '⊗', description: 'sin conexión' },
};

const DATA_GAPS: ReadonlySet<string> = new Set(['MISSING', 'PARTIAL', 'DEGRADED', 'PENDING', 'UNAVAILABLE', 'INCOMPLETE']);

export function toneOf(text: string): TokenName {
  const s = text.toUpperCase();
  if (BAD.test(s)) return 'red';
  if (WARN.test(s)) return 'amber';
  if (GOOD.test(s)) return 'green';
  return 'muted';
}

const TONE_CUE: Record<string, string> = { red: '✕', amber: '▲', green: '●', muted: '○' };

function resolveKey(text: string): string | null {
  if (KNOWN.has(text)) return text;
  const underscored = text.replace(/\s+/g, '_');
  if (KNOWN.has(underscored)) return underscored;
  // "STOPPED · RUN CLOSED": the leading word carries the state.
  const lead = text.split(/\s+/)[0] ?? '';
  return KNOWN.has(lead) ? lead : null;
}

export function describeStatus(value: unknown): StatusInfo {
  if (typeof value !== 'string' || value.trim() === '') {
    const g = GLYPH.MISSING!;
    return { label: 'MISSING', tone: 'red', cue: g.cue, description: g.description, isDataGap: true, raw: null };
  }
  const key = resolveKey(value.trim().toUpperCase());
  if (key === null) {
    const g = GLYPH.UNKNOWN!;
    return { label: 'UNKNOWN', tone: 'amber', cue: g.cue, description: g.description, isDataGap: false, raw: value.trim() };
  }
  const tone = toneOf(key);
  const glyph = GLYPH[key];
  return {
    label: key,
    tone,
    cue: glyph?.cue ?? TONE_CUE[tone] ?? '○',
    description: glyph?.description ?? key.toLowerCase().replace(/_/g, ' '),
    isDataGap: DATA_GAPS.has(key),
    raw: null,
  };
}

export type RunState = 'LIVE' | 'CLOSED' | 'HISTORICAL' | 'UNKNOWN';

/** Run lifecycle classification of the dashboard; anything else is UNKNOWN. */
export function toRunState(value: unknown): RunState {
  if (typeof value !== 'string') return 'UNKNOWN';
  const s = value.trim().toUpperCase();
  return s === 'LIVE' || s === 'CLOSED' || s === 'HISTORICAL' ? s : 'UNKNOWN';
}
