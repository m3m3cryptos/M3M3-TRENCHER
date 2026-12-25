import type { RunState } from './status';

/**
 * View models produced by src/data/parsers.ts. Convention: `null` means MISSING (absent or ill-typed in
 * the payload). It is never coerced to 0, '' or []. An empty array means "the payload says there are none".
 */

export interface RunView {
  runId: string;
  state: RunState;
  createdAt: string | null;
  lastActivityAt: string | null;
  decisionCount: number | null;
  pendingCount: number | null;
  failedCount: number | null;
  readinessVerdict: string | null;
  replayStatus: string | null;
  ledgerStatus: string | null;
}

export interface RunsView {
  /** The server's preferred run (LIVE first, then CLOSED, HISTORICAL, UNKNOWN). Null when there are no runs. */
  selectedRunId: string | null;
  runs: RunView[];
}

export interface ComponentHealthView {
  name: string;
  status: string | null;
  displayStatus: string | null;
  lastUpdate: string | null;
  failures: number | null;
  lag: number | null;
}

/** `campaign_lifecycle` of a V1 provenance campaign's status (absent for legacy runs). */
export interface CampaignLifecycleView {
  state: string | null;
  classification: string | null;
  finalizationStatus: string | null;
  admissionClosed: boolean | null;
  reasonCodes: string[] | null;
  updatedAt: string | null;
  /** B07 close certification as projected inside `campaign_lifecycle`; null when the campaign has none. */
  certificationVerdict: string | null;
}

export interface JournalHeadView {
  owner: string;
  sequence: number | null;
  hasDigest: boolean;
}

export interface StatusView {
  runId: string | null;
  /** True when the status payload carries V1 provenance fields (`campaign_lifecycle`). Legacy runs: false. */
  isV1: boolean;
  /** `chain_scope` of the payload (e.g. ["solana"]); null when the payload has none. */
  chainScope: string[] | null;
  campaign: CampaignLifecycleView | null;
  /** B07 close certification (`certification_verdict`, PENDING / PASS / FAIL) from the shared read model; null when absent. */
  certificationVerdict: string | null;
  /** Independent offline replay of the close (`pending` / `MATCH` / `ERROR`), linked by the server; null when absent. */
  independentReplay: string | null;
  /** Server's one-line certification summary and, on FAIL, its cause code. */
  certificationSummary: string | null;
  certificationCause: string | null;
  /** Evidence-provenance proof status and journal heads (V1). */
  provenance: { lastPrefixStatus: string | null; journalHeads: JournalHeadView[] | null } | null;
  runClassificationReasons: string[] | null;
  /** Per count: AVAILABLE (a real number, 0 included) or UNAVAILABLE (null). Null when the payload has no map. */
  countsAvailability: Record<string, string> | null;
  /** `run_status` of the payload; null when absent. */
  runState: RunState | null;
  systemStatus: string | null;
  runtimeState: string | null;
  executionEnabled: boolean | null;
  shadowOnly: boolean | null;
  counts: {
    marketObservations: number | null;
    fusedSnapshots: number | null;
    decisions: number | null;
    failed: number | null;
    pending: number | null;
  };
  frontier: { generation: number | null; lifecycleState: string | null; finalFrozen: boolean | null };
  ledgerStatus: string | null;
  replayStatus: string | null;
  readinessVerdict: string | null;
  blockerCount: number | null;
  providerStatus: string | null;
  createdAt: string | null;
  lastActivityAt: string | null;
  components: ComponentHealthView[] | null;
}

export interface CoverageRow {
  component: string;
  ratio: number | null;
  counts: { status: string; count: number }[];
}

export interface GapRow {
  criterion: string;
  current: number | null;
  target: number | null;
  direction: string | null;
  gap: number | null;
  met: boolean | null;
}

export interface ReadinessView {
  status: string | null;
  verdict: string | null;
  /**
   * `campaign`: the payload is campaign progress, NOT a calibration verdict (the web labels it the same way).
   * `reassessment`: a readiness reassessment. `none`: the payload names no source schema.
   */
  source: 'campaign' | 'reassessment' | 'none';
  blockers: string[] | null;
  blockerCount: number | null;
  coverage: CoverageRow[] | null;
  gaps: GapRow[] | null;
  lastReassessment: string | null;
}

export interface ProviderView {
  name: string;
  status: string | null;
  attempts: number | null;
  successes: number | null;
  failures: number | null;
  rateLimits: number | null;
  observations: number | null;
  consecutiveFailures: number | null;
  /** successes / attempts, null when attempts is missing or 0. */
  successRatio: number | null;
  lastSuccessAt: string | null;
  latencyP50Seconds: number | null;
  enabled: boolean | null;
}

export interface ProvidersView {
  status: string | null;
  providers: ProviderView[] | null;
  queue: { pending: number | null; attempts: number | null } | null;
}

export interface EventView {
  id: string;
  timestamp: string | null;
  type: string | null;
  category: string | null;
  component: string | null;
  /** Token id (address) when the event references a token. */
  token: string | null;
  status: string | null;
  reasons: string[] | null;
  source: string | null;
}

export interface ActivityView {
  status: string | null;
  filters: string[] | null;
  events: EventView[] | null;
}

export interface ExternalLink {
  kind: 'website' | 'telegram' | 'x' | 'gmgn';
  url: string;
}

export interface MarketView {
  priceUsd: number | null;
  liquidityUsd: number | null;
  marketCapUsd: number | null;
  /** Fully diluted valuation. A different quantity from market cap: never shown as one or the other. */
  fdvUsd: number | null;
  fdvBasis: string | null;
  marketCapBasis: string | null;
  liquidityBasis: string | null;
  poolAgeSeconds: number | null;
  poolAddress: string | null;
  marketObservedAt: string | null;
  volume24hUsd: number | null;
  holderCount: number | null;
  buyCount24h: number | null;
  sellCount24h: number | null;
  swapCount24h: number | null;
}

export interface PanelView {
  /** `materialized_at` (V1 evidence): when the evidence snapshot was written. */
  materializedAt: string | null;
  snapshotId: string | null;
  status: string | null;
  evidenceStatus: string | null;
  score: number | null;
  confidence: number | null;
  quality: number | null;
  coverage: number | null;
  provider: string | null;
  source: string | null;
  observedAt: string | null;
  sourceCutoff: string | null;
  lastUpdate: string | null;
  freshness: string | null;
  reasons: string[] | null;
  /** Primitive feature values, formatted as strings; null when `feature_values` is absent. */
  features: [string, string][] | null;
}

export interface SignalView {
  status: string | null;
  value: number | null;
  unit: string | null;
}

export interface OutcomeView {
  horizonSeconds: number | null;
  status: string | null;
  reasons: string[] | null;
  targetLagSeconds: number | null;
  derived: [string, string][] | null;
}

export interface AdmissionMarketView {
  fdvUsd: number | null;
  fdvBasis: string | null;
  marketCapUsd: number | null;
  marketCapBasis: string | null;
  liquidityUsd: number | null;
  liquidityBasis: string | null;
  poolAgeSeconds: number | null;
  poolAddress: string | null;
  poolCreatedAt: string | null;
  sourceObservedAt: string | null;
}

export interface TokenView {
  /** Identifier used in `/tokens/{id}` (the address). */
  id: string;
  address: string | null;
  /** The server's shortened address; displayed as sent. */
  shortAddress: string | null;
  chain: string | null;
  network: string | null;
  symbol: string | null;
  name: string | null;
  /** https URL of the token logo, only when it is on an allow-listed host (see ui/avatar.ts); null otherwise. */
  logoUrl: string | null;
  timestamp: string | null;
  poolCreatedAt: string | null;
  dex: string | null;
  decision: string | null;
  risk: string | null;
  aggregateScore: number | null;
  confidence: number | null;
  probability: number | null;
  probabilityKind: string | null;
  coverage: number | null;
  availability: string | null;
  freshness: string | null;
  reasonCodes: string[] | null;
  providers: string[] | null;
  componentStatuses: Record<string, string> | null;
  market: MarketView;
  /** V1: market facts frozen at admission (MC, FDV, liquidity, pool age with their bases). Null when absent. */
  admissionMarket: AdmissionMarketView | null;
  insights: [string, string][] | null;
  gmgnEnriched: boolean | null;
  fixtureSynthetic: boolean;
  links: ExternalLink[];
}

export interface TokensView {
  status: string | null;
  tokens: TokenView[] | null;
}

export interface TokenDetailView extends TokenView {
  evaluationId: string | null;
  ledgerEntryId: string | null;
  panels: Record<string, PanelView>;
  evidence: Record<string, PanelView>;
  signals: Record<string, SignalView>;
  fusion: [string, string][] | null;
  provenance: [string, string][] | null;
  outcomes: OutcomeView[] | null;
  missingRequired: string[] | null;
  optionalMissing: string[] | null;
  futurePanels: [string, string][] | null;
}
