/**
 * View models of the V1 provenance routes (Solana scope). Convention as in model.ts: `null` = MISSING
 * (absent or ill-typed); an empty list = the payload says there are none. Counts that the server did not
 * send stay `null`, they are never turned into 0.
 */

export interface AdmissionRowView {
  chain: string | null;
  network: string | null;
  address: string;
  /** The server's shortened address, shown as sent. */
  shortAddress: string | null;
  symbol: string | null;
  admittedAt: string | null;
  marketSnapshotId: string | null;
  /** `reason_code` of the admission verdict (a reason code, not a score). */
  reasonCode: string | null;
  /** `launch_curve`, `dex`, `unknown`, or whatever a newer server sends (shown literally). */
  marketState: string | null;
  venue: string | null;
  venueClass: string | null;
  launchCurvePolicy: string | null;
  /** Fully diluted valuation: a different quantity from market cap. */
  fdvUsd: number | null;
  fdvBasis: string | null;
  fdvSupplyObservedAt: string | null;
  marketCapUsd: number | null;
  marketCapBasis: string | null;
  liquidityUsd: number | null;
  liquidityBasis: string | null;
  poolAgeSeconds: number | null;
  poolAddress: string | null;
  poolCreatedAt: string | null;
  sourceObservedAt: string | null;
}

export interface AdmissionsView {
  status: string | null;
  chainScope: string[] | null;
  /** Per chain read status (AVAILABLE / UNAVAILABLE). */
  chains: Record<string, string> | null;
  rows: AdmissionRowView[] | null;
  hasMore: boolean | null;
}

export interface ReasonCount {
  reason: string;
  count: number;
}

export interface FunnelView {
  /** Events (a token seen twice counts twice). */
  discoveredEvents: number | null;
  candidateEvents: number | null;
  admittedEvents: number | null;
  discardedByReason: ReasonCount[] | null;
  /** Unique tokens (one per token; the first admission / discard assigns state and primary reason). */
  uniqueDiscovered: number | null;
  uniqueCandidates: number | null;
  uniqueAdmitted: number | null;
  admittedByState: ReasonCount[] | null;
  discardedByPrimaryReason: ReasonCount[] | null;
}

export interface RegisterView {
  /** COMPLETE only after a clean close; INCOMPLETE while live or when anything was dropped. */
  status: string | null;
  dataStatus: string | null;
  droppedWrites: number | null;
  chainScope: string[] | null;
  /** The Solana funnel; null when the payload has none. */
  solana: FunnelView | null;
  hours: { hour: string; funnel: FunnelView }[] | null;
  hoursTruncated: boolean | null;
}

export interface CohortReferenceView {
  /** `admitted`, `decided`, `discard_sample` or a newer cohort name, shown literally. */
  cohort: string;
  eligible: number | null;
  /** Entry and exit marks both AVAILABLE. Not one of the three coverage metrics. */
  evaluable: number | null;
  missingByCause: ReasonCount[] | null;
}

export interface HorizonReferenceView {
  seconds: number;
  cohorts: CohortReferenceView[];
}

export interface OutcomeReferenceView {
  status: string | null;
  asOf: string | null;
  chains: string[] | null;
  horizons: HorizonReferenceView[] | null;
  discardSample: { status: string | null; strata: number | null } | null;
}

export interface CoverageMetricView {
  covered: number | null;
  unknown: number | null;
  /** covered + unknown, when both are present: must equal the row's `matured`. */
  denominator: number | null;
  fraction: number | null;
}

export interface CoverageRowView {
  cohort: string;
  horizonMinutes: number | null;
  origins: number | null;
  /** Exits whose horizon had matured at the cutoff: the denominator shared by the three metrics. */
  matured: number | null;
  notMatured: number | null;
  /** A captured exit price, a verified loss or a verified funded alternative. */
  knownOutcome: CoverageMetricView | null;
  /** A captured positive exit price. */
  price: CoverageMetricView | null;
  /** A captured entry and (a captured positive exit or a verified terminal loss). */
  economic: CoverageMetricView | null;
  knownRiskOutcomes: number | null;
  knownNonLossOutcomes: number | null;
  measuredReturnPairs: number | null;
  exitReasons: ReasonCount[] | null;
  entryReasons: ReasonCount[] | null;
  economicReasons: ReasonCount[] | null;
  /** Server-side check of the producer's identities. INVALID rows keep their values (null where unusable), never zeroed. */
  consistency: 'VALID' | 'INVALID' | null;
  invalidReasons: string[];
}

export interface ReferenceCoverageView {
  /** COMPLETE, INCOMPLETE (with `reason`) or UNAVAILABLE (not published yet, e.g. a run still live). */
  status: string | null;
  reason: string | null;
  cutoff: string | null;
  rows: CoverageRowView[] | null;
  invalidRows: number | null;
}

/**
 * The sealed close replay (global and per chain). Certification and the independent offline replay come from
 * `status` (`certificationVerdict`, `independentReplay`); nothing here is a certification or a PASS.
 */
export interface ReplayEvidenceView {
  closeReplay: { status: string | null; reason: string | null; chains: { chain: string; status: string | null }[] } | null;
}

export interface CycleRecordView {
  kind: string;
  seq: number | null;
  endedAt: string | null;
  outcome: string | null;
  durationSeconds: number | null;
  stages: { name: string; seconds: number | null }[] | null;
}

export interface CycleProfileView {
  status: string | null;
  cycle: CycleRecordView | null;
  checkpoint: CycleRecordView | null;
}

export interface AdmissionRuleView {
  field: string;
  enabled: boolean | null;
  min: number | null;
  max: number | null;
  missingPolicy: string | null;
  pendingTtlSeconds: number | null;
}

export interface AdmissionProfileView {
  status: string | null;
  /** `<name> v<version>`; null when the payload has no name. */
  id: string | null;
  name: string | null;
  version: number | null;
  digest: string | null;
  digestVerified: boolean | null;
  staleMaxAgeSeconds: number | null;
  launchCurvePolicy: string | null;
  filters: AdmissionRuleView[] | null;
  stateRules: { state: string; rules: AdmissionRuleView[] }[] | null;
}
