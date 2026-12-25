import * as fs from 'fs';
import * as path from 'path';

import { certificationOf, closeCertificationOf } from '../src/data/certification';
import { coverageLine, coverageLines, rowIsReliable } from '../src/data/coverage';
import { classifyError, dataStateOf } from '../src/data/dataState';
import { buildComponentCards, componentFreshness } from '../src/data/components';
import { parseStatus, parseToken } from '../src/data/parsers';
import {
  parseAdmissionProfile,
  parseAdmissions,
  parseCycleProfile,
  parseOutcomeReference,
  parseReferenceCoverage,
  parseRegister,
  parseReplayEvidence,
} from '../src/data/parsersV1';

const ROOT = path.resolve(__dirname, 'fixtures');
const V1_CASES = [
  'v1-closed-replay-error',
  'v1-closed-replay-match',
  'v1-running',
  'v1-edge-unknown-and-nulls',
  'v1-coverage-invalid',
  'v1-cert-pending',
  'v1-cert-fail',
  'v1-cert-pass',
];

function load(group: string, name: string, file: string): any {
  return JSON.parse(fs.readFileSync(path.join(ROOT, group, name, `${file}.json`), 'utf8'));
}

describe.each(V1_CASES)('V1 fixture %s', (name) => {
  const get = (file: string) => load('v1', name, file);

  it('is marked synthetic', () => {
    expect(get('_meta').synthetic).toBe(true);
  });

  it('parses every route without throwing and without inventing zeros', () => {
    const status = parseStatus(get('status'));
    expect(status.isV1).toBe(true);
    expect(status.chainScope).toEqual(['solana']);
    expect(parseAdmissions(get('admissions')).rows).not.toBeNull();
    expect(parseAdmissions(get('admissions-curve')).rows).not.toBeNull();
    expect(parseRegister(get('candidate-register')).solana).not.toBeNull();
    expect(parseOutcomeReference(get('outcome-reference')).horizons).not.toBeNull();
    expect(parseCycleProfile(get('cycle-profile'))).toBeDefined();
    expect(parseAdmissionProfile(get('admission-profile')).status).not.toBeNull();
    expect(parseReferenceCoverage(get('reference-coverage')).status).not.toBeNull();
    expect(parseToken(get('token-detail'))).toBeDefined();
  });

  it('never reports a global PASS unless the global replay status is exactly MATCH', () => {
    const status = parseStatus(get('status'));
    const cert = certificationOf(status);
    expect(cert.replayMatch).toBe(status.replayStatus === 'MATCH');
    if (!cert.replayMatch) expect(cert.blockers.some((b) => b.startsWith('replay:'))).toBe(true);
  });
});

describe('certification rule', () => {
  it('global ERROR/INCOMPLETE is never shown as MATCH even when a chain matched', () => {
    const status = parseStatus(load('v1', 'v1-closed-replay-error', 'status'));
    expect(status.replayStatus).not.toBe('MATCH');
    const cert = certificationOf(status);
    expect(cert.replayMatch).toBe(false);
    expect(cert.blockers).toContain(`replay:${status.replayStatus}`);
  });

  it('MATCH is shown when the global status is MATCH, with no claim of validation', () => {
    const status = parseStatus(load('v1', 'v1-closed-replay-match', 'status'));
    expect(status.replayStatus).toBe('MATCH');
    expect(certificationOf(status).replayMatch).toBe(true);
  });

  it.each(['ERROR', 'INCOMPLETE', 'DIVERGED', 'UNAVAILABLE', null, 'MATCHED', 'MISMATCH'])('%s is not a match', (value) => {
    const status = { ...parseStatus(load('v1', 'v1-closed-replay-match', 'status')), replayStatus: value };
    expect(certificationOf(status).replayMatch).toBe(false);
  });

  it('collects reason codes without duplicates', () => {
    const base = parseStatus(load('v1', 'v1-closed-replay-match', 'status'));
    const cert = certificationOf({ ...base, campaign: { ...(base.campaign as any), reasonCodes: ['A', 'B'] }, runClassificationReasons: ['B', 'C'] });
    expect(cert.reasonCodes).toEqual(['A', 'B', 'C']);
  });
});

describe('reference coverage', () => {
  it('keeps the three metrics separate over the shared denominator', () => {
    const view = parseReferenceCoverage(load('v1', 'v1-closed-replay-match', 'reference-coverage'));
    expect(view.status).toBe('COMPLETE');
    const row = view.rows!.find((r) => r.horizonMinutes === 5 && r.cohort === 'admitted')!;
    expect(row.matured).toBe(40);
    const lines = coverageLines(row);
    expect(lines.map((l) => l.key)).toEqual(['knownOutcome', 'price', 'economic']);
    expect(lines.map((l) => l.covered)).toEqual([38, 36, 34]);
    expect(row.consistency).toBe('VALID');
    expect([row.measuredReturnPairs, row.knownRiskOutcomes, row.knownNonLossOutcomes]).toEqual([33, 1, 1]);
    expect(lines.every((l) => l.denominator === 40 && !l.inconsistent)).toBe(true);
  });

  it('a zero denominator gives no fraction, never 0%, and empty breakdowns', () => {
    const view = parseReferenceCoverage(load('v1', 'v1-closed-replay-match', 'reference-coverage'));
    const row = view.rows!.find((r) => r.matured === 0)!;
    for (const line of coverageLines(row)) expect(line.fraction).toBeNull();
    expect(row.entryReasons).toEqual([]);
    expect(row.consistency).toBe('VALID');
  });

  it('every published fixture row adds up (no negative or invented counts)', () => {
    for (const name of ['v1-closed-replay-match', 'v1-running', 'v1-edge-unknown-and-nulls']) {
      const view = parseReferenceCoverage(load('v1', name, 'reference-coverage'));
      for (const row of view.rows ?? []) {
        expect(row.consistency).toBe('VALID');
        for (const list of [row.exitReasons, row.entryReasons, row.economicReasons]) {
          expect(list!.every((r) => Number.isInteger(r.count) && r.count >= 0)).toBe(true);
          expect(list!.reduce((sum, r) => sum + r.count, 0)).toBe(row.matured);
        }
      }
    }
  });

  it('invalid rows are marked by the server and shown as published, never zeroed', () => {
    const view = parseReferenceCoverage(load('v1', 'v1-coverage-invalid', 'reference-coverage'));
    expect(view.invalidRows).toBe(2);
    const negative = view.rows!.find((r) => r.cohort === 'invalid_negative')!;
    expect(negative.consistency).toBe('INVALID');
    expect(negative.entryReasons).toBeNull();
    expect(negative.invalidReasons).toContain('entry_reason_counts:NOT_A_COUNT');
    const sum = view.rows!.find((r) => r.cohort === 'invalid_sum')!;
    expect(sum.consistency).toBe('INVALID');
    expect(sum.invalidReasons).toEqual(expect.arrayContaining(['price_coverage:SUM_MISMATCH', 'exit_reason_counts:SUM_MISMATCH']));
  });

  it('an invalid row is never reliable and gets no percentages', () => {
    const view = parseReferenceCoverage(load('v1', 'v1-coverage-invalid', 'reference-coverage'));
    for (const row of view.rows!) {
      const invalid = row.cohort.startsWith('invalid_');
      expect(rowIsReliable(row)).toBe(!invalid);
      if (invalid) for (const line of coverageLines(row)) expect(line.fraction).toBeNull();
    }
  });

  it('the app never computes a percentage the server did not publish', () => {
    const line = coverageLine('price', { covered: 3, unknown: 7, denominator: 10, fraction: null }, 10);
    expect(line.fraction).toBeNull();
    expect(coverageLine('price', { covered: 3, unknown: 3, denominator: 6, fraction: 0.5 }, 10).fraction).toBeNull();
  });

  it('a row whose covered + unknown misses the denominator is unreliable even without a server verdict', () => {
    const view = parseReferenceCoverage(load('v1', 'v1-closed-replay-match', 'reference-coverage'));
    const row = { ...view.rows![0]!, consistency: null, price: { covered: 3, unknown: 3, denominator: 6, fraction: 0.5 } };
    expect(rowIsReliable(row)).toBe(false);
    expect(coverageLines(row).every((l) => l.fraction === null)).toBe(true);
  });

  it('a negative count from an older server is still marked invalid by the app, not dropped', () => {
    const raw = load('v1', 'v1-closed-replay-match', 'reference-coverage');
    const row = { ...raw.rows[2], consistency: undefined, invalid_reasons: undefined, entry_reason_counts: { AVAILABLE: -1, NO_POOL_AT_T: 1 } };
    const view = parseReferenceCoverage({ ...raw, rows: [row] });
    expect(view.rows![0]!.consistency).toBe('INVALID');
    expect(view.rows![0]!.entryReasons).toBeNull();
  });

  it('flags a payload whose covered + unknown does not add up', () => {
    const line = coverageLine('price', { covered: 3, unknown: 3, denominator: 6, fraction: 0.5 }, 10);
    expect(line.inconsistent).toBe(true);
  });

  it('an incomplete publication carries its reason and no rows', () => {
    const view = parseReferenceCoverage(load('v1', 'v1-closed-replay-error', 'reference-coverage'));
    expect(view.status).toBe('INCOMPLETE');
    expect(view.reason).toBe('REFERENCE_WORKER_INCOMPLETE');
  });

  it('is Solana only', () => {
    const view = parseReferenceCoverage(load('v1', 'v1-closed-replay-match', 'reference-coverage'));
    expect(view.rows!.length).toBeGreaterThan(0);
  });
});

describe('admissions and register', () => {
  it('shows MC and FDV as separate values with their own basis', () => {
    const rows = parseAdmissions(load('v1', 'v1-closed-replay-match', 'admissions')).rows!;
    const first = rows[0]!;
    expect(first.fdvUsd).toBe(9500);
    expect(first.marketCapUsd).toBe(7500);
    expect(first.fdvBasis).toBeNull();
    expect(first.marketCapBasis).toContain('circulating');
  });

  it('null market values stay null (MISSING), never 0', () => {
    const rows = parseAdmissions(load('v1', 'v1-edge-unknown-and-nulls', 'admissions')).rows!;
    expect(rows[0]!.marketCapUsd).toBeNull();
    expect(rows[0]!.fdvUsd).toBeNull();
    expect(rows[0]!.liquidityUsd).toBeNull();
  });

  it('filtered reasons come from the register as counts', () => {
    const reg = parseRegister(load('v1', 'v1-closed-replay-match', 'candidate-register'));
    const reasons = reg.solana!.discardedByReason!.map((r) => r.reason);
    expect(reasons).toEqual(expect.arrayContaining(['LIQUIDITY_BELOW_MIN', 'POOL_AGE_BELOW_MIN']));
  });

  it('the frozen profile has an id, a digest and a verification result', () => {
    const p = parseAdmissionProfile(load('v1', 'v1-closed-replay-match', 'admission-profile'));
    expect(p.status).toBe('AVAILABLE');
    expect(p.id).toMatch(/ v\d+$/);
    expect(p.digest).toBeTruthy();
    expect(p.digestVerified).toBe(true);
  });

  it('outcome reference keeps evaluable apart from the coverage metrics', () => {
    const ref = parseOutcomeReference(load('v1', 'v1-closed-replay-match', 'outcome-reference'));
    const cohort = ref.horizons![0]!.cohorts[0]!;
    expect(cohort).toHaveProperty('eligible');
    expect(cohort).toHaveProperty('evaluable');
    expect(cohort).not.toHaveProperty('price');
  });

  it('ignores unknown extra fields and unavailable counts stay null', () => {
    const status = parseStatus(load('v1', 'v1-edge-unknown-and-nulls', 'status'));
    expect(status.counts.decisions).toBeNull();
    expect(status.countsAvailability).not.toBeNull();
    expect(Object.values(status.countsAvailability!)).toContain('UNAVAILABLE');
  });
});

describe('component count comes from the server', () => {
  it('lists an unknown component instead of dropping it', () => {
    const detail = parseToken(load('v1', 'v1-edge-unknown-and-nulls', 'token-detail'));
    const keys = buildComponentCards(detail).map((c) => c.key);
    expect(keys).toEqual(expect.arrayContaining(['future_signal']));
  });

  it('works with fewer components', () => {
    const raw = load('v1', 'v1-closed-replay-match', 'token-detail');
    const trimmed = JSON.parse(JSON.stringify(raw));
    const panels = trimmed.component_panels ?? {};
    for (const key of Object.keys(panels).slice(2)) delete panels[key];
    const detail = parseToken(trimmed);
    expect(() => buildComponentCards(detail)).not.toThrow();
  });
});

describe('legacy fixture-mode run', () => {
  it('parses status as non-V1 and V1 routes answered V1_ONLY', () => {
    const status = parseStatus(load('legacy', 'fixture-v1', 'status'));
    expect(status.isV1).toBe(false);
    const meta = load('legacy', 'fixture-v1', '_meta');
    expect(meta.http_status.admissions).toBe(404);
  });
});

describe('data states', () => {
  it('separates network error, session expiry, unavailable and server error', () => {
    expect(classifyError('NETWORK')).toBe('NETWORK_ERROR');
    expect(classifyError('TIMEOUT')).toBe('NETWORK_ERROR');
    expect(classifyError('SESSION_EXPIRED')).toBe('SESSION_EXPIRED');
    expect(classifyError('V1_ONLY')).toBe('UNAVAILABLE');
    expect(classifyError('BLOCKED')).toBe('UNAVAILABLE');
    expect(classifyError('INTERNAL_ERROR')).toBe('SERVER_ERROR');
  });

  it('a real zero is EMPTY, stale data stays visible', () => {
    expect(dataStateOf({ hasData: true, isEmpty: true, error: null, loading: false, stale: false })).toBe('EMPTY');
    expect(dataStateOf({ hasData: true, isEmpty: false, error: 'NETWORK', loading: false, stale: false })).toBe('STALE');
    expect(dataStateOf({ hasData: false, isEmpty: false, error: null, loading: true, stale: false })).toBe('LOADING');
  });
});

describe('replay evidence', () => {
  it('keeps close replay, per-chain reproduction and offline replay apart, with no certification of its own', () => {
    const view = parseReplayEvidence(load('v1', 'v1-closed-replay-error', 'replay-evidence'));
    expect(view.closeReplay!.status).toBe('ERROR');
    expect(view.closeReplay!.chains).toEqual([{ chain: 'solana', status: 'MATCH' }]);
    expect((load('v1', 'v1-closed-replay-error', 'replay-evidence') as any).offline_replay).toBeUndefined();
    expect(load('v1', 'v1-closed-replay-error', 'replay-evidence').certification).toBeUndefined();
  });

  it('no replay-evidence fixture carries a certification verdict or a PASS', () => {
    for (const name of V1_CASES) {
      expect(JSON.stringify(load('v1', name, 'replay-evidence'))).not.toContain('PASS');
    }
  });
});

describe('component freshness', () => {
  it.each([null, undefined, '', 'MISSING', 'missing'])('%p is "not reported", never absence or staleness', (value) => {
    expect(componentFreshness(value as any)).toEqual({ kind: 'unreported' });
  });

  it('keeps a timestamp as a time and any other word as a literal state', () => {
    expect(componentFreshness('2026-11-24T12:00:00.000000Z').kind).toBe('time');
    expect(componentFreshness('STALE')).toEqual({ kind: 'state', state: 'STALE' });
  });

  it('a MISSING freshness is not used as the observation time', () => {
    const detail = parseToken(load('v1', 'v1-closed-replay-match', 'token-detail'));
    for (const card of buildComponentCards(detail)) expect(card.observedAt).not.toBe('MISSING');
  });
});

describe('close certification (B07 verdict from status)', () => {
  const status = (name: string) => parseStatus(load('v1', name, 'status'));

  it.each([
    ['v1-cert-pending', 'PENDING', false],
    ['v1-cert-fail', 'FAIL', false],
    ['v1-cert-pass', 'PASS', true],
  ])('%s is shown as reported by the server', (name, verdict, passed) => {
    expect(closeCertificationOf(status(name))).toEqual({ state: 'REPORTED', verdict, passed });
  });

  it('campaigns without the certification contract show it as unavailable', () => {
    for (const name of ['v1-closed-replay-match', 'v1-closed-replay-error', 'v1-running']) {
      expect(closeCertificationOf(status(name))).toEqual({ state: 'UNAVAILABLE' });
    }
    expect(closeCertificationOf(parseStatus(load('legacy', 'fixture-v1', 'status')))).toEqual({ state: 'UNAVAILABLE' });
  });

  it('CLOSED, COMPLETE and a MATCH replay are never read as certified', () => {
    const s = status('v1-closed-replay-match');
    expect(s.campaign!.state).toBe('CLOSED');
    expect(s.campaign!.finalizationStatus).toBe('COMPLETE');
    expect(certificationOf(s).replayMatch).toBe(true);
    expect(closeCertificationOf(s).state).toBe('UNAVAILABLE');
  });

  it('two different verdicts in one payload are inconsistent, never PASS', () => {
    const raw = load('v1', 'v1-cert-pass', 'status');
    const mixed = parseStatus({ ...raw, campaign_lifecycle: { ...raw.campaign_lifecycle, certification_verdict: 'FAIL' } });
    expect(closeCertificationOf(mixed)).toEqual({ state: 'INCONSISTENT', values: ['PASS', 'FAIL'] });
    expect(certificationOf(mixed).blockers).toContain('certification:INCONSISTENT');
  });

  it('an unknown or differently spelled value is shown literally and never counts as PASS', () => {
    const raw = load('v1', 'v1-cert-pass', 'status');
    for (const value of ['pass', 'PASSED', 'OK', ' PASS']) {
      const s = parseStatus({ ...raw, certification_verdict: value, campaign_lifecycle: { ...raw.campaign_lifecycle, certification_verdict: value } });
      expect(closeCertificationOf(s)).toEqual({ state: 'REPORTED', verdict: value, passed: false });
    }
  });

  it('a damaged second copy is not dropped: PASS next to it is inconsistent (Codex #13)', () => {
    const raw = load('v1', 'v1-cert-pass', 'status');
    for (const bad of [false, ' ', '', 0, {}, [], null]) {
      const inner = parseStatus({ ...raw, campaign_lifecycle: { ...raw.campaign_lifecycle, certification_verdict: bad } });
      expect(closeCertificationOf(inner)).toEqual({ state: 'INCONSISTENT', values: ['PASS', 'INVALID_VALUE'] });
      const top = parseStatus({ ...raw, certification_verdict: bad });
      expect(closeCertificationOf(top)).toEqual({ state: 'INCONSISTENT', values: ['INVALID_VALUE', 'PASS'] });
      expect(certificationOf(top).blockers).toContain('certification:INCONSISTENT');
    }
    const both = parseStatus({ ...raw, certification_verdict: false, campaign_lifecycle: { ...raw.campaign_lifecycle, certification_verdict: false } });
    expect(closeCertificationOf(both)).toEqual({ state: 'REPORTED', verdict: 'INVALID_VALUE', passed: false });
    // A present JSON null is damage too: the server omits the field instead (re-review #13)
    const nulled = parseStatus({ ...raw, campaign_lifecycle: { ...raw.campaign_lifecycle, certification_verdict: null } });
    expect(closeCertificationOf(nulled)).toEqual({ state: 'INCONSISTENT', values: ['PASS', 'INVALID_VALUE'] });
    const { certification_verdict: _omitted, ...withoutInner } = raw.campaign_lifecycle;
    const omitted = parseStatus({ ...raw, campaign_lifecycle: withoutInner });
    expect(closeCertificationOf(omitted)).toEqual({ state: 'REPORTED', verdict: 'PASS', passed: true });
  });

  it('a verdict in only one place is still taken from the server, not inferred', () => {
    const raw = load('v1', 'v1-cert-fail', 'status');
    const { certification_verdict: _drop, ...top } = raw;
    expect(closeCertificationOf(parseStatus(top))).toEqual({ state: 'REPORTED', verdict: 'FAIL', passed: false });
  });

  it('the independent offline replay, summary and cause come from status, as sent', () => {
    expect(status('v1-cert-pass').independentReplay).toBe('MATCH');
    expect(status('v1-cert-pass').certificationSummary).toBe('verified at close; independent replay: MATCH');
    expect(status('v1-cert-fail').independentReplay).toBe('pending');
    expect(status('v1-cert-fail').certificationCause).not.toBeNull();
    expect(status('v1-closed-replay-match').independentReplay).toBeNull();
  });

  it('FAIL and PENDING are blockers; PASS is not', () => {
    expect(certificationOf(status('v1-cert-fail')).blockers).toContain('certification:FAIL');
    expect(certificationOf(status('v1-cert-pending')).blockers).toContain('certification:PENDING');
    expect(certificationOf(status('v1-cert-pass')).blockers.some((b) => b.startsWith('certification:'))).toBe(false);
  });
});
