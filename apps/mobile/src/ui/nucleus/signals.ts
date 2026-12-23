import { buildComponentCards } from '../../data/components';
import type { TokenDetailView, TokenView } from '../../data/model';
import { describeStatus } from '../../data/status';
import type { ComponentName } from '../../theme/tokens';

/**
 * The eight signals on the nucleus ring: the seven `FEATURE_COMPONENTS` of the backend plus `market`
 * (liquidity is part of the market data, it is not a separate component). Order = clockwise from the top right.
 */
export const SIGNAL_KEYS = ['market', 'activity', 'holder', 'wallet', 'developer', 'lineage', 'migration', 'security'] as const satisfies readonly ComponentName[];
export type SignalKey = (typeof SIGNAL_KEYS)[number];

export const SIGNAL_LABELS: Record<SignalKey, string> = {
  market: 'Mercado',
  activity: 'Actividad',
  holder: 'Holders',
  wallet: 'Wallets',
  developer: 'Developer',
  lineage: 'Lineage',
  migration: 'Migración',
  security: 'Seguridad',
};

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
  return { key, label: SIGNAL_LABELS[key], status, tone: beamTone(status), detail };
}

/** Signals of a full token payload (Detalle de token): status, coverage, freshness, provider and reason codes. */
export function signalsFromDetail(detail: TokenDetailView): SignalData[] {
  const cards = new Map(buildComponentCards(detail).map((card) => [card.key, card]));
  return SIGNAL_KEYS.map((key) => {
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
  return SIGNAL_KEYS.map((key) => {
    const status = key === 'market' ? (marketAny ? 'AVAILABLE' : null) : (token.componentStatuses?.[key] ?? null);
    return make(key, status, null);
  });
}

/** First signal that is not AVAILABLE (the one that needs attention), else market. */
export function defaultSelection(signals: readonly SignalData[]): SignalKey {
  return signals.find((s) => s.tone !== 'solid')?.key ?? 'market';
}
