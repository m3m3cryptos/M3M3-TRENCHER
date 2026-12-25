import type { CoverageMetricView, CoverageRowView } from './modelV1';

/** The three coverage metrics, always separate. They share one denominator: `matured`. */
export type CoverageMetricKey = 'knownOutcome' | 'price' | 'economic';
export const COVERAGE_METRICS: readonly CoverageMetricKey[] = ['knownOutcome', 'price', 'economic'];

export interface CoverageLine {
  key: CoverageMetricKey;
  covered: number | null;
  unknown: number | null;
  /** The row's shared `matured` count. */
  denominator: number | null;
  /** 0..1 exactly as published by the server; null when the denominator is 0 / missing or the payload is inconsistent. Never computed by the app. */
  fraction: number | null;
  /** covered + unknown differs from the denominator (the payload is inconsistent): shown, not corrected. */
  inconsistent: boolean;
}

export function coverageLine(key: CoverageMetricKey, metric: CoverageMetricView | null, matured: number | null): CoverageLine {
  if (metric === null) return { key, covered: null, unknown: null, denominator: matured, fraction: null, inconsistent: false };
  const inconsistent = metric.denominator !== null && matured !== null && metric.denominator !== matured;
  const fraction = matured === 0 || inconsistent ? null : metric.fraction;
  return { key, covered: metric.covered, unknown: metric.unknown, denominator: matured, fraction, inconsistent };
}

/** The row's three metrics. An unreliable row (see `rowIsReliable`) gets no fractions at all. */
export function coverageLines(row: CoverageRowView): CoverageLine[] {
  const lines = [
    coverageLine('knownOutcome', row.knownOutcome, row.matured),
    coverageLine('price', row.price, row.matured),
    coverageLine('economic', row.economic, row.matured),
  ];
  return rowIsReliable(row) ? lines : lines.map((line) => ({ ...line, fraction: null }));
}

/**
 * False when the server marked the row INVALID or the app finds covered + unknown != matured. Such a row is never
 * presented as a result: the screen shows the warning and its reasons, and the published values only under
 * "Diagnóstico", without percentages.
 */
export function rowIsReliable(row: CoverageRowView): boolean {
  if (row.consistency === 'INVALID') return false;
  return [row.knownOutcome, row.price, row.economic].every(
    (m) => m === null || m.denominator === null || row.matured === null || m.denominator === row.matured,
  );
}
