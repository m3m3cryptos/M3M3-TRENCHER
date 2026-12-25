import { ApiError } from '../api/errors';
import { extractLinks } from './links';
import { allowedLogoUrl } from './logo';
import { formatScalar } from './format';
import type {
  ActivityView,
  AdmissionMarketView,
  ComponentHealthView,
  CoverageRow,
  EventView,
  GapRow,
  MarketView,
  OutcomeView,
  PanelView,
  ProviderView,
  ProvidersView,
  ReadinessView,
  RunsView,
  RunView,
  SignalView,
  StatusView,
  TokenDetailView,
  TokensView,
  TokenView,
} from './model';
import { toRunState } from './status';

/**
 * Lenient payload parsers. Contract:
 *  - a payload that is not a JSON object is rejected with INVALID_RESPONSE;
 *  - unknown fields are ignored;
 *  - a missing or ill-typed field becomes `null` (MISSING). It is never turned into 0, '' or [].
 */

type Rec = Record<string, unknown>;

export const isRec = (value: unknown): value is Rec => typeof value === 'object' && value !== null && !Array.isArray(value);

export const str = (value: unknown): string | null => (typeof value === 'string' && value.trim() !== '' ? value : null);

/**
 * A server verdict field. Absent means "not reported" (null). A field that is present (JSON null included) but not a
 * non-blank string is damage, never absence: it becomes INVALID_VALUE, which is not PASS and disagrees with any
 * other copy, so a damaged second copy can never be dropped before the two copies are compared.
 */
export const INVALID_VALUE = 'INVALID_VALUE';
export const verdict = (record: Record<string, unknown>, key: string): string | null => {
  // The server omits the field when there is no certification; it never sends null. A present null is damage.
  if (!(key in record) || record[key] === undefined) return null;
  return str(record[key]) ?? INVALID_VALUE;
};

export const num = (value: unknown): number | null => {
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (typeof value === 'string' && value.trim() !== '' && Number.isFinite(Number(value))) return Number(value);
  return null;
};

export const bool = (value: unknown): boolean | null => (typeof value === 'boolean' ? value : null);

export const arr = (value: unknown): unknown[] | null => (Array.isArray(value) ? value : null);

export function strList(value: unknown): string[] | null {
  const list = arr(value);
  if (list === null) return null;
  return list.filter((v): v is string | number => typeof v === 'string' || typeof v === 'number').map(String);
}

/** A string, or a list of strings joined with ", " (provider fields are either). */
function joined(value: unknown): string | null {
  if (typeof value === 'string') return str(value);
  const list = strList(value);
  return list !== null && list.length > 0 ? list.join(', ') : null;
}

export function object(raw: unknown): Rec {
  if (!isRec(raw)) throw new ApiError('INVALID_RESPONSE', { message: 'payload is not an object' });
  return raw;
}

function mapOf<T>(value: unknown, parse: (entry: Rec) => T): Record<string, T> {
  const out: Record<string, T> = {};
  if (!isRec(value)) return out;
  for (const [key, entry] of Object.entries(value)) {
    if (isRec(entry)) out[key] = parse(entry);
  }
  return out;
}

const MAX_ENTRIES = 60;
const MAX_TEXT = 160;

function clip(text: string): string {
  return text.length > MAX_TEXT ? `${text.slice(0, MAX_TEXT - 1)}…` : text;
}

/** Flattens nested objects to `a.b.c -> scalar` rows (arrays of scalars are comma-joined). Bounded. */
export function flattenEntries(value: unknown, prefix = '', depth = 0, out: [string, string][] = []): [string, string][] {
  if (out.length >= MAX_ENTRIES) return out;
  if (isRec(value)) {
    for (const [key, entry] of Object.entries(value)) {
      const path = prefix === '' ? key : `${prefix}.${key}`;
      if (isRec(entry)) {
        if (depth < 3) flattenEntries(entry, path, depth + 1, out);
      } else if (Array.isArray(entry)) {
        out.push([path, clip(entry.map((v) => (isRec(v) ? '{…}' : formatScalar(v))).join(', ') || '[]')]);
      } else {
        out.push([path, clip(formatScalar(entry))]);
      }
      if (out.length >= MAX_ENTRIES) break;
    }
  }
  return out;
}

function scalarEntries(value: unknown, limit = 24): [string, string][] | null {
  if (!isRec(value)) return null;
  const out: [string, string][] = [];
  for (const [key, entry] of Object.entries(value)) {
    if (isRec(entry) || Array.isArray(entry)) continue;
    out.push([key, clip(formatScalar(entry))]);
    if (out.length >= limit) break;
  }
  return out;
}

// ---- runs -----------------------------------------------------------------------------------

function parseRun(r: Rec): RunView | null {
  const runId = str(r.run_id);
  if (runId === null) return null;
  return {
    runId,
    state: toRunState(r.status),
    createdAt: str(r.created_at),
    lastActivityAt: str(r.last_activity_at),
    decisionCount: num(r.decision_count),
    pendingCount: num(r.pending_count),
    failedCount: num(r.failed_count),
    readinessVerdict: str(r.readiness_verdict),
    replayStatus: str(r.replay_status),
    ledgerStatus: str(r.ledger_status),
  };
}

export function parseRuns(raw: unknown): RunsView {
  const r = object(raw);
  const runs = (arr(r.runs) ?? []).flatMap((entry) => (isRec(entry) ? [parseRun(entry)] : [])).filter((x): x is RunView => x !== null);
  const selected = str(r.selected_run_id);
  return { selectedRunId: selected !== null && runs.some((run) => run.runId === selected) ? selected : null, runs };
}

// ---- status (pulse) -------------------------------------------------------------------------

function parseComponentHealth(r: Rec): ComponentHealthView | null {
  const name = str(r.name);
  if (name === null) return null;
  return {
    name,
    status: str(r.status),
    displayStatus: str(r.display_status),
    lastUpdate: str(r.last_update),
    failures: num(r.failures),
    lag: num(r.lag),
  };
}

export function parseStatus(raw: unknown): StatusView {
  const r = object(raw);
  const counts = isRec(r.counts) ? r.counts : {};
  const frontier = isRec(r.frontier) ? r.frontier : {};
  const components = arr(r.components);
  const lifecycle = isRec(r.campaign_lifecycle) ? r.campaign_lifecycle : null;
  const provenance = isRec(r.evidence_provenance) ? r.evidence_provenance : null;
  const heads = provenance !== null && isRec(provenance.journal_heads) ? provenance.journal_heads : null;
  const availability = isRec(r.counts_availability) ? r.counts_availability : null;
  return {
    runId: str(r.run_id),
    isV1: lifecycle !== null,
    chainScope: strList(r.chain_scope),
    campaign:
      lifecycle === null
        ? null
        : {
            state: str(lifecycle.state),
            classification: str(lifecycle.classification),
            finalizationStatus: str(lifecycle.finalization_status),
            admissionClosed: bool(lifecycle.admission_closed),
            reasonCodes: strList(lifecycle.reason_codes),
            updatedAt: str(lifecycle.updated_at_utc),
            certificationVerdict: verdict(lifecycle, 'certification_verdict'),
          },
    certificationVerdict: verdict(r, 'certification_verdict'),
    independentReplay: verdict(r, 'independent_replay'),
    certificationSummary: str(r.certification_summary),
    certificationCause: str(r.certification_cause),
    provenance:
      provenance === null
        ? null
        : {
            lastPrefixStatus: str(provenance.last_prefix_status),
            journalHeads:
              heads === null
                ? null
                : Object.entries(heads).map(([owner, head]) => ({
                    owner,
                    sequence: isRec(head) ? num(head.sequence) : null,
                    hasDigest: isRec(head) && str(head.digest) !== null,
                  })),
          },
    runClassificationReasons: strList(r.run_classification_reasons),
    countsAvailability:
      availability === null
        ? null
        : Object.fromEntries(Object.entries(availability).flatMap(([k, v]) => (typeof v === 'string' ? [[k, v]] : []))),
    runState: typeof r.run_status === 'string' ? toRunState(r.run_status) : null,
    systemStatus: str(r.system_status),
    runtimeState: str(r.runtime_state),
    executionEnabled: bool(r.execution_enabled),
    shadowOnly: bool(r.shadow_only),
    counts: {
      marketObservations: num(counts.market_observations),
      fusedSnapshots: num(counts.fused_snapshots),
      decisions: num(counts.decisions),
      failed: num(counts.failed),
      pending: num(counts.pending),
    },
    frontier: {
      generation: num(frontier.generation),
      lifecycleState: str(frontier.lifecycle_state),
      finalFrozen: bool(frontier.final_frozen),
    },
    ledgerStatus: str(r.ledger_status),
    replayStatus: str(r.replay_status),
    readinessVerdict: str(r.readiness_verdict),
    blockerCount: num(r.blocker_count),
    providerStatus: str(r.provider_status),
    createdAt: str(r.run_created_at),
    lastActivityAt: str(r.run_last_activity_at),
    components:
      components === null
        ? null
        : components.flatMap((c) => (isRec(c) ? [parseComponentHealth(c)] : [])).filter((c): c is ComponentHealthView => c !== null),
  };
}

// ---- readiness ------------------------------------------------------------------------------

/** Mirrors CAMPAIGN_READINESS_SCHEMA in the web app: such a report is campaign progress, not a verdict. */
export const CAMPAIGN_READINESS_SCHEMA = 'm3m3-prospective-calibration-readiness/v1';

function blockerText(entry: unknown): string | null {
  if (typeof entry === 'string') return str(entry);
  if (typeof entry === 'number') return String(entry);
  if (isRec(entry)) {
    for (const key of ['code', 'name', 'criterion', 'reason', 'message']) {
      const text = str(entry[key]);
      if (text !== null) return text;
    }
    return clip(JSON.stringify(entry));
  }
  return null;
}

function parseCoverage(value: unknown): CoverageRow[] | null {
  if (!isRec(value)) return null;
  return Object.entries(value).flatMap(([component, entry]) => {
    if (!isRec(entry)) return [];
    const counts = Object.entries(entry)
      .filter(([key]) => /^[A-Z_]+$/.test(key))
      .flatMap(([status, count]) => {
        const n = num(count);
        return n === null ? [] : [{ status, count: n }];
      });
    return [{ component, ratio: num(entry.coverage_ratio), counts }];
  });
}

function parseGap(r: Rec): GapRow | null {
  const criterion = str(r.criterion);
  if (criterion === null) return null;
  return {
    criterion,
    current: num(r.current),
    target: num(r.target),
    direction: str(r.direction),
    gap: num(r.gap),
    met: bool(r.met),
  };
}

export function parseReadiness(raw: unknown): ReadinessView {
  const r = object(raw);
  const sourceSchema = str(r.source_schema_version);
  const blockers = arr(r.blockers);
  const feature = isRec(r.feature) ? r.feature : {};
  const sufficiency = arr(r.data_sufficiency);
  return {
    status: str(r.status),
    verdict: str(r.verdict),
    source: sourceSchema === null ? 'none' : sourceSchema === CAMPAIGN_READINESS_SCHEMA ? 'campaign' : 'reassessment',
    blockers: blockers === null ? null : blockers.map(blockerText).filter((b): b is string => b !== null),
    blockerCount: num(r.blocker_count),
    coverage: parseCoverage(feature.coverage),
    gaps:
      sufficiency === null
        ? null
        : sufficiency.flatMap((g) => (isRec(g) ? [parseGap(g)] : [])).filter((g): g is GapRow => g !== null),
    lastReassessment: str(r.last_reassessment),
  };
}

// ---- providers ------------------------------------------------------------------------------

function parseProvider(r: Rec): ProviderView | null {
  const name = str(r.provider_name);
  if (name === null) return null;
  const attempts = num(r.attempts) ?? num(r.requests);
  const successes = num(r.successes);
  return {
    name,
    status: str(r.status),
    attempts,
    successes,
    failures: num(r.failures),
    rateLimits: num(r.rate_limits),
    observations: num(r.observations),
    consecutiveFailures: num(r.consecutive_failures),
    successRatio:
      attempts !== null && attempts > 0 && successes !== null ? Math.max(0, Math.min(1, successes / attempts)) : null,
    lastSuccessAt: str(r.last_success_at_utc),
    latencyP50Seconds: num(r.latency_p50_seconds),
    enabled: bool(r.enabled),
  };
}

export function parseProviders(raw: unknown): ProvidersView {
  const r = object(raw);
  const providers = arr(r.providers);
  const queue = isRec(r.evidence_queue) ? r.evidence_queue : null;
  return {
    status: str(r.status),
    providers:
      providers === null
        ? null
        : providers.flatMap((p) => (isRec(p) ? [parseProvider(p)] : [])).filter((p): p is ProviderView => p !== null),
    queue: queue === null ? null : { pending: num(queue.pending), attempts: num(queue.acquisition_attempts) },
  };
}

// ---- activity -------------------------------------------------------------------------------

export function parseActivity(raw: unknown): ActivityView {
  const r = object(raw);
  const events = arr(r.events);
  return {
    status: str(r.status),
    filters: strList(r.filters),
    events:
      events === null
        ? null
        : events.flatMap((entry, index): EventView[] => {
            if (!isRec(entry)) return [];
            const timestamp = str(entry.timestamp);
            return [
              {
                id: str(entry.event_id) ?? `${timestamp ?? 'no-time'}#${index}`,
                timestamp,
                type: str(entry.type),
                category: str(entry.category)?.toUpperCase() ?? null,
                component: str(entry.component),
                token: str(entry.token),
                status: str(entry.status),
                reasons: strList(entry.reason_codes),
                source: str(entry.source),
              },
            ];
          }),
  };
}

// ---- tokens ---------------------------------------------------------------------------------

function parseMarket(value: unknown, holderFallback: number | null): MarketView {
  const m = isRec(value) ? value : {};
  return {
    priceUsd: num(m.price_usd),
    liquidityUsd: num(m.liquidity_usd),
    marketCapUsd: num(m.market_cap_usd),
    fdvUsd: num(m.fdv_usd),
    fdvBasis: str(m.fdv_basis),
    marketCapBasis: str(m.market_cap_basis),
    liquidityBasis: str(m.liquidity_basis),
    poolAgeSeconds: num(m.pool_age_seconds),
    poolAddress: str(m.pool_address),
    marketObservedAt: str(m.observed_at_utc),
    volume24hUsd: num(m.volume_24h_usd),
    holderCount: num(m.holder_count) ?? holderFallback,
    buyCount24h: num(m.buy_count_24h),
    sellCount24h: num(m.sell_count_24h),
    swapCount24h: num(m.swap_count_24h),
  };
}

export function parseAdmissionMarket(value: unknown): AdmissionMarketView | null {
  if (!isRec(value)) return null;
  return {
    fdvUsd: num(value.fdv_usd),
    fdvBasis: str(value.fdv_basis),
    marketCapUsd: num(value.market_cap_usd),
    marketCapBasis: str(value.market_cap_basis),
    liquidityUsd: num(value.main_pool_liquidity_usd),
    liquidityBasis: str(value.liquidity_basis),
    poolAgeSeconds: num(value.pool_age_seconds),
    poolAddress: str(value.pool_address),
    poolCreatedAt: str(value.pool_created_at),
    sourceObservedAt: str(value.source_observed_at),
  };
}

function parseStatusMap(value: unknown): Record<string, string> | null {
  if (!isRec(value)) return null;
  const out: Record<string, string> = {};
  for (const [key, entry] of Object.entries(value)) {
    const s = str(entry);
    if (s !== null) out[key] = s;
  }
  return out;
}

function parseTokenBase(r: Rec): TokenView | null {
  const address = str(r.address);
  const id = str(r.id) ?? address;
  if (id === null) return null;
  const insights = isRec(r.insights) ? r.insights : null;
  return {
    id,
    address,
    shortAddress: str(r.token),
    chain: str(r.chain),
    network: str(r.network),
    symbol: str(r.symbol),
    name: str(r.name),
    logoUrl: allowedLogoUrl(r.logo_url),
    timestamp: str(r.timestamp),
    poolCreatedAt: str(r.pool_created_at),
    dex: str(r.dex),
    decision: str(r.analytical_decision),
    risk: str(r.risk_verdict),
    aggregateScore: num(r.aggregate_score),
    confidence: num(r.confidence),
    probability: num(r.probability),
    probabilityKind: str(r.probability_kind),
    coverage: num(r.coverage),
    availability: str(r.availability),
    freshness: str(r.freshness),
    reasonCodes: strList(r.reason_codes),
    providers: strList(r.provider),
    componentStatuses: parseStatusMap(r.component_statuses),
    market: parseMarket(r.market, insights ? num(insights.holder_count) : null),
    admissionMarket: parseAdmissionMarket(r.admission_market),
    insights: scalarEntries(insights),
    gmgnEnriched: bool(r.gmgn_enriched),
    fixtureSynthetic: r.fixture_synthetic === true,
    links: extractLinks(r),
  };
}

export function parseTokens(raw: unknown): TokensView {
  const r = object(raw);
  const tokens = arr(r.tokens);
  return {
    status: str(r.status),
    tokens:
      tokens === null
        ? null
        : tokens.flatMap((t) => (isRec(t) ? [parseTokenBase(t)] : [])).filter((t): t is TokenView => t !== null),
  };
}

function parsePanel(r: Rec): PanelView {
  return {
    materializedAt: str(r.materialized_at) ?? str(r.last_update),
    snapshotId: str(r.snapshot_id),
    status: str(r.status),
    evidenceStatus: str(r.evidence_status),
    score: num(r.score),
    confidence: num(r.confidence),
    quality: num(r.quality),
    coverage: num(r.coverage),
    provider: joined(r.provider),
    source: joined(r.source),
    observedAt: str(r.observed_at),
    sourceCutoff: str(r.source_cutoff),
    lastUpdate: str(r.last_update),
    freshness: str(r.freshness),
    reasons: strList(r.why) ?? strList(r.reason_codes),
    features: scalarEntries(r.feature_values),
  };
}

function parseSignal(r: Rec): SignalView {
  return { status: str(r.status), value: num(r.value), unit: str(r.unit) };
}

function parseOutcome(r: Rec): OutcomeView {
  return {
    horizonSeconds: num(r.horizon_seconds),
    status: str(r.status),
    reasons: strList(r.reason_codes),
    targetLagSeconds: num(r.target_lag_seconds),
    derived: scalarEntries(r.derived),
  };
}

export function parseToken(raw: unknown): TokenDetailView {
  const r = object(raw);
  const base = parseTokenBase(r);
  if (base === null) throw new ApiError('INVALID_RESPONSE', { message: 'token without id' });
  const readiness = isRec(r.readiness) ? r.readiness : {};
  const outcomes = arr(r.outcomes);
  return {
    ...base,
    evaluationId: str(r.evaluation_id),
    ledgerEntryId: str(r.ledger_entry_id),
    panels: mapOf(r.component_panels, parsePanel),
    evidence: mapOf(r.evidence, parsePanel),
    signals: mapOf(r.signal_components, parseSignal),
    fusion: isRec(r.fusion) ? flattenEntries(r.fusion) : null,
    provenance: isRec(r.provenance) ? flattenEntries(r.provenance) : null,
    outcomes: outcomes === null ? null : outcomes.flatMap((o) => (isRec(o) ? [parseOutcome(o)] : [])),
    missingRequired: strList(readiness.missing_required),
    optionalMissing: strList(readiness.optional_missing),
    futurePanels: isRec(r.future_panels) ? scalarEntries(r.future_panels) : null,
  };
}
