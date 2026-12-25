import type { ComponentName } from '../theme/tokens';
import { asEpoch, formatNumber, formatScalar, formatUsd } from './format';
import type { PanelView, TokenDetailView } from './model';
import { labelOfSignal } from '../ui/nucleus/signals';

/** Card order of the web's orbital graph (PIPELINE in app.js), rendered as a single-column list. */
export const COMPONENT_ORDER: readonly ComponentName[] = [
  'market',
  'liquidity',
  'activity',
  'holder',
  'wallet',
  'developer',
  'lineage',
  'migration',
  'security',
  'fusion',
  'decision',
  'risk',
] as const;

export const COMPONENT_LABELS: Record<ComponentName, string> = {
  market: 'Mercado',
  liquidity: 'Liquidez',
  activity: 'Actividad',
  holder: 'Holders',
  wallet: 'Wallets',
  developer: 'Developer',
  lineage: 'Linaje',
  migration: 'Migración',
  security: 'Seguridad',
  fusion: 'Fusión',
  decision: 'Decisión',
  risk: 'Riesgo',
};

export interface ComponentCard {
  /** A known component name, or the name an unknown component came with. */
  key: string;
  label: string;
  /** Raw status text; `null` means the payload carries nothing for this component (MISSING). */
  status: string | null;
  /** Main value, or null when the payload gives none (rendered as MISSING). */
  value: string | null;
  provider: string | null;
  quality: number | null;
  reasons: string[] | null;
  observedAt: string | null;
}

/**
 * A component's `freshness` as sent: a timestamp (older payloads), a state word (V1, e.g. FRESH / STALE), or nothing.
 * The read model sends the literal MISSING when the component carries no freshness: that is "not reported", not
 * evidence that the component is absent, stale or excluded by policy.
 */
export type ComponentFreshness = { kind: 'unreported' } | { kind: 'time'; at: string } | { kind: 'state'; state: string };

export function componentFreshness(value: string | null | undefined): ComponentFreshness {
  if (value === null || value === undefined || value.trim() === '' || value.trim().toUpperCase() === 'MISSING') return { kind: 'unreported' };
  return asEpoch(value) !== null ? { kind: 'time', at: value } : { kind: 'state', state: value };
}

function firstFeature(panel: PanelView): string | null {
  const entry = panel.features?.find(([, value]) => value !== 'MISSING');
  return entry ? `${entry[0]} ${entry[1]}` : null;
}

/** Same precedence as the web's `nodeValue`: value, score, quality, first feature. */
function panelValue(panel: PanelView): string | null {
  if (panel.score !== null) return `score ${formatNumber(panel.score, 3)}`;
  if (panel.quality !== null) return `q ${formatNumber(panel.quality, 2)}`;
  return firstFeature(panel);
}

function fromPanel(key: string, panel: PanelView, label?: string): ComponentCard {
  return {
    key,
    label: label ?? (COMPONENT_LABELS as Record<string, string>)[key] ?? key,
    status: panel.status ?? panel.evidenceStatus,
    value: panelValue(panel),
    provider: panel.provider ?? panel.source,
    quality: panel.quality,
    reasons: panel.reasons,
    // `freshness` is a state word in V1 payloads; only a real timestamp can stand in for the observation time.
    observedAt: panel.observedAt ?? (componentFreshness(panel.freshness).kind === 'time' ? panel.freshness : null),
  };
}

/**
 * Builds the component cards from a token detail, following the web's `nodePayload` semantics
 * (market/liquidity/fusion/decision/risk are synthesised from the token; the rest come from
 * `component_panels`, then `evidence`). A component the payload does not carry is a MISSING card.
 */
export function buildComponentCards(detail: TokenDetailView): ComponentCard[] {
  const known: ComponentCard[] = COMPONENT_ORDER.map((key): ComponentCard => {
    const panel = detail.panels[key] ?? detail.evidence[key];
    const market = detail.market;
    switch (key) {
      case 'market': {
        if (detail.panels.market) return fromPanel(key, detail.panels.market);
        const values = [market.priceUsd, market.liquidityUsd, market.marketCapUsd, market.volume24hUsd];
        const any = values.some((v) => v !== null);
        return {
          key,
          label: COMPONENT_LABELS[key],
          status: any ? 'AVAILABLE' : null,
          value: market.marketCapUsd !== null ? `mcap ${formatUsd(market.marketCapUsd)}` : market.priceUsd !== null ? `precio ${formatUsd(market.priceUsd)}` : null,
          provider: detail.providers?.join(', ') ?? null,
          quality: null,
          reasons: null,
          observedAt: detail.freshness,
        };
      }
      case 'liquidity': {
        if (panel) return fromPanel(key, panel);
        const signal = detail.signals.liquidity;
        if (signal) {
          const status = signal.status === 'VALUE' ? 'AVAILABLE' : signal.status;
          return {
            key,
            label: COMPONENT_LABELS[key],
            status,
            value: signal.value !== null ? `${formatUsd(signal.value)}${signal.unit && signal.unit !== 'USD' ? ` ${signal.unit}` : ''}` : null,
            provider: 'signal_components',
            quality: null,
            reasons: null,
            observedAt: detail.timestamp,
          };
        }
        return {
          key,
          label: COMPONENT_LABELS[key],
          status: market.liquidityUsd !== null ? 'AVAILABLE' : null,
          value: market.liquidityUsd !== null ? formatUsd(market.liquidityUsd) : null,
          provider: detail.providers?.join(', ') ?? null,
          quality: null,
          reasons: null,
          observedAt: detail.freshness,
        };
      }
      case 'fusion': {
        const entries = detail.fusion;
        const explicit = entries?.find(([k]) => k === 'status')?.[1] ?? null;
        const version = entries?.find(([k]) => k === 'fusion_version')?.[1] ?? null;
        const present = entries !== null && entries.length > 0;
        return {
          key,
          label: COMPONENT_LABELS[key],
          status: explicit ?? (present ? 'AVAILABLE' : null),
          value: version !== null ? `versión ${version}` : null,
          provider: 'fusion',
          quality: null,
          reasons: null,
          observedAt: detail.timestamp,
        };
      }
      case 'decision':
        return {
          key,
          label: COMPONENT_LABELS[key],
          status: detail.decision,
          value: `score ${formatNumber(detail.aggregateScore, 2)} · conf ${formatNumber(detail.confidence, 2)}`,
          provider: 'decision_policy',
          quality: null,
          reasons: detail.reasonCodes,
          observedAt: detail.timestamp,
        };
      case 'risk':
        return {
          key,
          label: COMPONENT_LABELS[key],
          status: detail.risk,
          value: null,
          provider: 'risk_policy',
          quality: null,
          reasons: detail.reasonCodes,
          observedAt: detail.timestamp,
        };
      default:
        if (panel) return fromPanel(key, panel);
        return {
          key,
          label: COMPONENT_LABELS[key],
          status: null,
          value: null,
          provider: null,
          quality: null,
          reasons: ['EVIDENCE_NOT_AVAILABLE'],
          observedAt: null,
        };
    }
  });
  // Components the app has never heard of are listed after the known ones, never dropped.
  const knownKeys = new Set<string>(COMPONENT_ORDER);
  const extra = [...new Set([...Object.keys(detail.panels), ...Object.keys(detail.evidence)])].filter((key) => !knownKeys.has(key));
  return [
    ...known,
    ...extra.map((key) => fromPanel(key, (detail.panels[key] ?? detail.evidence[key]) as PanelView, labelOfSignal(key))),
  ];
}

export function cardValueText(card: ComponentCard): string {
  return card.value ?? formatScalar(null);
}
