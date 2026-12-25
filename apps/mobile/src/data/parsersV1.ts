import type {
  AdmissionProfileView,
  AdmissionRowView,
  AdmissionRuleView,
  AdmissionsView,
  CohortReferenceView,
  CoverageMetricView,
  CoverageRowView,
  CycleProfileView,
  CycleRecordView,
  FunnelView,
  OutcomeReferenceView,
  ReasonCount,
  ReferenceCoverageView,
  ReplayEvidenceView,
  RegisterView,
} from './modelV1';
import { arr, bool, isRec, num, object, str, strList } from './parsers';

/** Lenient parsers of the V1 provenance routes: same contract as parsers.ts (unknown fields ignored, MISSING = null). */

type Rec = Record<string, unknown>;

/** `{reason: count}` -> rows sorted by count (desc) then name. Entries that are not counts are dropped, not zeroed. */
function reasonCounts(value: unknown): ReasonCount[] | null {
  if (!isRec(value)) return null;
  return Object.entries(value)
    .flatMap(([reason, count]) => {
      const n = num(count);
      return n === null ? [] : [{ reason, count: n }];
    })
    .sort((a, b) => b.count - a.count || a.reason.localeCompare(b.reason));
}

/** A non-negative whole number; anything else is MISSING. */
function count(value: unknown): number | null {
  const n = num(value);
  return n !== null && Number.isInteger(n) && n >= 0 ? n : null;
}

// ---- admissions ---------------------------------------------------------------------------------

function parseAdmission(r: Rec): AdmissionRowView | null {
  const address = str(r.address);
  if (address === null) return null;
  return {
    chain: str(r.chain),
    network: str(r.network),
    address,
    shortAddress: str(r.token),
    symbol: str(r.symbol),
    admittedAt: str(r.admitted_at_utc),
    marketSnapshotId: str(r.market_snapshot_id),
    reasonCode: str(r.reason_code),
    marketState: str(r.market_state),
    venue: str(r.venue),
    venueClass: str(r.venue_class),
    launchCurvePolicy: str(r.launch_curve_policy),
    fdvUsd: num(r.fdv_usd),
    fdvBasis: str(r.fdv_basis),
    fdvSupplyObservedAt: str(r.fdv_supply_observed_at_utc),
    marketCapUsd: num(r.market_cap_usd),
    marketCapBasis: str(r.market_cap_basis),
    liquidityUsd: num(r.main_pool_liquidity_usd),
    liquidityBasis: str(r.liquidity_basis),
    poolAgeSeconds: num(r.pool_age_seconds),
    poolAddress: str(r.pool_address),
    poolCreatedAt: str(r.pool_created_at),
    sourceObservedAt: str(r.source_observed_at),
  };
}

function statusMap(value: unknown): Record<string, string> | null {
  if (!isRec(value)) return null;
  return Object.fromEntries(Object.entries(value).flatMap(([k, v]) => (typeof v === 'string' ? [[k, v]] : [])));
}

export function parseAdmissions(raw: unknown): AdmissionsView {
  const r = object(raw);
  const rows = arr(r.admissions);
  return {
    status: str(r.status),
    chainScope: strList(r.chain_scope),
    chains: statusMap(r.chains),
    rows: rows === null ? null : rows.flatMap((row) => (isRec(row) ? [parseAdmission(row)] : [])).filter((x): x is AdmissionRowView => x !== null),
    hasMore: bool(r.has_more),
  };
}

// ---- candidate register ---------------------------------------------------------------------------

function parseFunnel(value: unknown): FunnelView | null {
  if (!isRec(value)) return null;
  const unique = isRec(value.unique_tokens) ? value.unique_tokens : null;
  return {
    discoveredEvents: count(value.discovered),
    candidateEvents: count(value.candidates),
    admittedEvents: count(value.admitted),
    discardedByReason: reasonCounts(value.discarded_by_reason),
    uniqueDiscovered: unique === null ? null : count(unique.discovered),
    uniqueCandidates: unique === null ? null : count(unique.candidates),
    uniqueAdmitted: unique === null ? null : count(unique.admitted),
    admittedByState: unique === null ? null : reasonCounts(unique.admitted_by_state),
    discardedByPrimaryReason: unique === null ? null : reasonCounts(unique.discarded_by_primary_reason),
  };
}

export function parseRegister(raw: unknown): RegisterView {
  const r = object(raw);
  const chains = isRec(r.chains) ? r.chains : null;
  const hours = isRec(r.hours) ? r.hours : null;
  return {
    status: str(r.status),
    dataStatus: str(r.data_status),
    droppedWrites: count(r.dropped_writes),
    chainScope: strList(r.chain_scope),
    solana: chains === null ? null : parseFunnel(chains.solana),
    hours:
      hours === null
        ? null
        : Object.keys(hours)
            .sort()
            .flatMap((hour) => {
              const row = hours[hour];
              const funnel = isRec(row) ? parseFunnel(row.solana) : null;
              return funnel === null ? [] : [{ hour, funnel }];
            }),
    hoursTruncated: bool(r.hours_truncated),
  };
}

// ---- outcome reference ----------------------------------------------------------------------------

function parseCohort(cohort: string, value: Rec): CohortReferenceView {
  return {
    cohort,
    eligible: count(value.eligible),
    evaluable: count(value.evaluable),
    missingByCause: reasonCounts(value.missing_by_cause),
  };
}

export function parseOutcomeReference(raw: unknown): OutcomeReferenceView {
  const r = object(raw);
  const horizons = isRec(r.horizons) ? r.horizons : null;
  const sample = isRec(r.discard_sample) ? r.discard_sample : null;
  return {
    status: str(r.status),
    asOf: str(r.as_of_utc),
    chains: strList(r.chains),
    horizons:
      horizons === null
        ? null
        : Object.entries(horizons)
            .flatMap(([key, cohorts]) => {
              const seconds = num(key);
              if (seconds === null || !isRec(cohorts)) return [];
              return [{
                seconds,
                cohorts: Object.entries(cohorts).flatMap(([name, value]) => (isRec(value) ? [parseCohort(name, value)] : [])),
              }];
            })
            .sort((a, b) => a.seconds - b.seconds),
    discardSample: sample === null ? null : { status: str(sample.status), strata: arr(sample.strata)?.length ?? null },
  };
}

// ---- reference coverage (the three metrics) ----------------------------------------------------------

function parseMetric(value: unknown): CoverageMetricView | null {
  if (!isRec(value)) return null;
  const covered = count(value.covered);
  const unknown = count(value.unknown);
  return {
    covered,
    unknown,
    denominator: covered !== null && unknown !== null ? covered + unknown : null,
    fraction: num(value.fraction),
  };
}

/** Breakdown maps holding a value that is not a count (e.g. a negative): named, never silently dropped. */
function badBreakdowns(r: Rec): string[] {
  return (['exit_reason_counts', 'entry_reason_counts', 'economic_reason_counts'] as const).filter(
    (key) => isRec(r[key]) && Object.values(r[key] as Rec).some((v) => count(v) === null),
  ).map((key) => `${key}:NOT_A_COUNT`);
}

function parseCoverageRow(r: Rec): CoverageRowView | null {
  const cohort = str(r.cohort);
  if (cohort === null) return null;
  const serverReasons = strList(r.invalid_reasons) ?? [];
  const clientReasons = badBreakdowns(r).filter((reason) => !serverReasons.includes(reason));
  const invalidReasons = [...serverReasons, ...clientReasons];
  return {
    cohort,
    horizonMinutes: num(r.horizon_minutes),
    origins: count(r.origins),
    matured: count(r.matured),
    notMatured: count(r.not_matured),
    knownOutcome: parseMetric(r.known_outcome_coverage),
    price: parseMetric(r.price_coverage),
    economic: parseMetric(r.economic_coverage),
    knownRiskOutcomes: count(r.known_risk_outcomes),
    knownNonLossOutcomes: count(r.known_non_loss_outcomes),
    measuredReturnPairs: count(r.measured_return_pairs),
    exitReasons: invalidReasons.includes('exit_reason_counts:NOT_A_COUNT') ? null : reasonCounts(r.exit_reason_counts),
    entryReasons: invalidReasons.includes('entry_reason_counts:NOT_A_COUNT') ? null : reasonCounts(r.entry_reason_counts),
    economicReasons: invalidReasons.includes('economic_reason_counts:NOT_A_COUNT') ? null : reasonCounts(r.economic_reason_counts),
    consistency: invalidReasons.length > 0 || r.consistency === 'INVALID' ? 'INVALID' : r.consistency === 'VALID' ? 'VALID' : null,
    invalidReasons,
  };
}

export function parseReferenceCoverage(raw: unknown): ReferenceCoverageView {
  const r = object(raw);
  const rows = arr(r.rows);
  return {
    status: str(r.status),
    reason: str(r.reason),
    cutoff: str(r.cutoff_utc),
    rows: rows === null ? null : rows.flatMap((row) => (isRec(row) ? [parseCoverageRow(row)] : [])).filter((x): x is CoverageRowView => x !== null),
    invalidRows: count(r.invalid_rows),
  };
}

// ---- replay evidence (close replay, offline replay) ----------------------------------------

export function parseReplayEvidence(raw: unknown): ReplayEvidenceView {
  const r = object(raw);
  const close = isRec(r.close_replay) ? r.close_replay : null;
  const chains = close === null ? null : arr(close.chains);
  return {
    closeReplay:
      close === null
        ? null
        : {
            status: str(close.status),
            reason: str(close.reason),
            chains: (chains ?? []).flatMap((c) => (isRec(c) && str(c.chain) !== null ? [{ chain: str(c.chain) as string, status: str(c.status) }] : [])),
          },
  };
}

// ---- cycle profile --------------------------------------------------------------------------------------

function parseCycle(kind: string, value: unknown): CycleRecordView | null {
  if (!isRec(value)) return null;
  const stages = isRec(value.stages) ? value.stages : null;
  return {
    kind,
    seq: count(value.seq),
    endedAt: str(value.t1),
    outcome: str(value.outcome),
    durationSeconds: num(value.mono_s),
    stages: stages === null ? null : Object.entries(stages).map(([name, seconds]) => ({ name, seconds: num(seconds) })),
  };
}

export function parseCycleProfile(raw: unknown): CycleProfileView {
  const r = object(raw);
  return { status: str(r.status), cycle: parseCycle('cycle', r.cycle), checkpoint: parseCycle('checkpoint', r.checkpoint) };
}

// ---- admission profile ------------------------------------------------------------------------------------

function parseRule(value: unknown): AdmissionRuleView | null {
  if (!isRec(value)) return null;
  const field = str(value.field);
  if (field === null) return null;
  return {
    field,
    enabled: bool(value.enabled),
    min: num(value.min),
    max: num(value.max),
    missingPolicy: str(value.missing_policy),
    pendingTtlSeconds: num(value.pending_ttl_seconds),
  };
}

function parseRules(value: unknown): AdmissionRuleView[] | null {
  const list = arr(value);
  return list === null ? null : list.flatMap((rule) => parseRule(rule) ?? []);
}

export function parseAdmissionProfile(raw: unknown): AdmissionProfileView {
  const r = object(raw);
  const profile = isRec(r.profile) ? r.profile : null;
  const name = profile === null ? null : str(profile.name);
  const version = profile === null ? null : num(profile.version);
  const stateRules = profile !== null && isRec(profile.state_rules) ? profile.state_rules : null;
  return {
    status: str(r.status),
    id: name === null ? null : version === null ? name : `${name} v${version}`,
    name,
    version,
    digest: profile === null ? null : str(profile.digest),
    digestVerified: profile === null ? null : bool(profile.digest_verified),
    staleMaxAgeSeconds: profile === null ? null : num(profile.stale_max_age_seconds),
    launchCurvePolicy: profile === null ? null : str(profile.launch_curve_policy),
    filters: profile === null ? null : parseRules(profile.filters),
    stateRules: stateRules === null ? null : Object.entries(stateRules).map(([state, rules]) => ({ state, rules: parseRules(rules) ?? [] })),
  };
}
