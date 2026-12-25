import { buildComponentCards, type ComponentCard } from '../../data/components';
import type { TokenDetailView, TokenView } from '../../data/model';
import { describeStatus } from '../../data/status';
/**
 * The signals on the nucleus ring come from the payload, not from a constant: the keys the server sent
 * (component panels, evidence, list statuses) plus `market` (always synthesised from the market data).
 * A server with 8, 9 or fewer components draws 8, 9 or fewer nodes; a component the app has never heard of
 * is drawn and labelled with its own name, never dropped. At most MAX_RING_NODES are placed on the ring; the
 * rest stay in the list under the panel (`overflowSignals`).
 *
 * `CORE_SIGNAL_KEYS` is only the display order of the components known to date (the backend's seven
 * `FEATURE_COMPONENTS` plus `market`) and the fallback when a payload names no component at all.
 */
export const CORE_SIGNAL_KEYS = ['market', 'activity', 'holder', 'wallet', 'developer', 'lineage', 'migration', 'security'] as const;
export const SIGNAL_KEYS = CORE_SIGNAL_KEYS;
export type CoreSignalKey = (typeof CORE_SIGNAL_KEYS)[number];
export type SignalKey = string;

export const MAX_RING_NODES = 10;

export const SIGNAL_LABELS: Readonly<Record<CoreSignalKey, string>> = {
  market: 'Mercado',
  activity: 'Actividad',
  holder: 'Holders',
  wallet: 'Wallets',
  developer: 'Developer',
  lineage: 'Lineage',
  migration: 'Migración',
  security: 'Seguridad',
};

/** Label of a component: the Spanish one when known, else its own name made readable (`price_feed` -> `Price feed`). */
export function labelOfSignal(key: string): string {
  const known = (SIGNAL_LABELS as Readonly<Record<string, string | undefined>>)[key];
  if (known !== undefined) return known;
  const text = key.replace(/[_\-.]+/g, ' ').trim();
  return text === '' ? key : text.charAt(0).toUpperCase() + text.slice(1);
}

/** Known components first (in CORE order), then unknown ones in the order the payload listed them. Deduplicated. */
export function orderSignalKeys(keys: Iterable<string>): string[] {
  const seen = new Set<string>();
  const unknown: string[] = [];
  for (const key of keys) {
    if (key === '' || seen.has(key)) continue;
    seen.add(key);
    if (!(CORE_SIGNAL_KEYS as readonly string[]).includes(key)) unknown.push(key);
  }
  return [...CORE_SIGNAL_KEYS.filter((key) => seen.has(key)), ...unknown];
}

/** Core components the payload did not carry (shown as text: MISSING from the server, not drawn as nodes). */
export function absentCoreSignals(signals: readonly { key: string }[]): string[] {
  const present = new Set(signals.map((s) => s.key));
  return CORE_SIGNAL_KEYS.filter((key) => !present.has(key));
}

/** Signals beyond the ring capacity, kept in a list. */
export function splitRing<T>(signals: readonly T[]): { ring: T[]; overflow: T[] } {
  return { ring: signals.slice(0, MAX_RING_NODES), overflow: signals.slice(MAX_RING_NODES) };
}

/** Pipeline stages that are never component signals even if a payload carries a panel with that name. */
const PIPELINE_STAGES: ReadonlySet<string> = new Set(['fusion', 'decision', 'risk']);

/** How a beam / node is drawn. Together with the status text this is the non-colour cue. */
export type BeamTone = 'solid' | 'dashed' | 'dotted';

const SOLID = new Set(['AVAILABLE', 'VALUE']);
const DASHED = new Set(['PARTIAL', 'DEGRADED', 'PENDING', 'STALE']);

/**
 * AVAILABLE -> solid; PARTIAL / DEGRADED / PENDING / STALE -> dashed; everything else (MISSING, UNAVAILABLE, a status the
 * app does not know, no status at all) -> dotted. The status text itself is never rewritten.
 */
export function beamTone(status: string | null): BeamTone {
  const label = describeStatus(status).label;
  if (SOLID.has(label)) return 'solid';
  if (DASHED.has(label)) return 'dashed';
  return 'dotted';
}

/** The real status text to show ("MISSING" when absent, the raw text when the app does not recognise it). */
export function statusText(status: string | null): string {
  const info = describeStatus(status);
  return info.label === 'UNKNOWN' && info.raw !== null ? info.raw : info.label;
}

/** Detail that only a full token payload carries; `null` on a signal built from the tokens list. */
export interface SignalDetail {
  coverage: number | null;
  freshness: string | null;
  provider: string | null;
  reasons: string[] | null;
}

export interface SignalData {
  key: SignalKey;
  label: string;
  /** Raw status, `null` when the payload carries none. */
  status: string | null;
  tone: BeamTone;
  detail: SignalDetail | null;
}

function make(key: SignalKey, status: string | null, detail: SignalDetail | null): SignalData {
  return { key, label: labelOfSignal(key), status, tone: beamTone(status), detail };
}

/** Signals of a full token payload (Detalle de token): status, coverage, freshness, provider and reason codes. */
export function signalsFromDetail(detail: TokenDetailView): SignalData[] {
  const cards = new Map<string, ComponentCard>(buildComponentCards(detail).map((card) => [card.key, card]));
  const keys = orderSignalKeys(['market', ...Object.keys(detail.panels), ...Object.keys(detail.evidence)].filter((key) => !PIPELINE_STAGES.has(key)));
  return keys.map((key) => {
    const card = cards.get(key);
    const panel = detail.panels[key] ?? detail.evidence[key];
    return make(key, card?.status ?? null, {
      coverage: panel?.coverage ?? null,
      freshness: panel?.freshness ?? card?.observedAt ?? null,
      provider: card?.provider ?? null,
      reasons: card?.reasons ?? null,
    });
  });
}

/**
 * Signals of a tokens-list row (Inicio): only `component_statuses` and the market block are there, so the detail stays
 * `null` and the card says that the rest is in the token detail. Market follows the same rule as the component cards.
 */
export function signalsFromListToken(token: TokenView): SignalData[] {
  const m = token.market;
  const marketAny = [m.priceUsd, m.liquidityUsd, m.marketCapUsd, m.volume24hUsd].some((v) => v !== null);
  const keys = orderSignalKeys(['market', ...Object.keys(token.componentStatuses ?? {})].filter((key) => !PIPELINE_STAGES.has(key)));
  return keys.map((key) => {
    const status = key === 'market' ? (marketAny ? 'AVAILABLE' : null) : (token.componentStatuses?.[key] ?? null);
    return make(key, status, null);
  });
}

/** First signal that is not AVAILABLE (the one that needs attention), else market. */
export function defaultSelection(signals: readonly SignalData[]): SignalKey {
  return signals.find((s) => s.tone !== 'solid')?.key ?? 'market';
}
