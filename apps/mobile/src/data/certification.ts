import type { StatusView } from './model';

/**
 * Close evidence as the server reports it, shown literally. The app never computes a PASS: CLAUDE.md forbids
 * inventing scientific PASS criteria and "TECHNICAL PASS is not CALIBRATION READINESS". `replay_status` is a
 * single value (the dashboard forces INCOMPLETE for a closed Solana-only run whose global replay is not MATCH),
 * so a chain-level MATCH can never promote a global ERROR / INCOMPLETE.
 */
export interface CertificationView {
  replay: string | null;
  ledger: string | null;
  finalization: string | null;
  lifecycle: string | null;
  classification: string | null;
  admissionClosed: boolean | null;
  /** True only when the global replay status is exactly MATCH. It is evidence of reproducibility, not a validation. */
  replayMatch: boolean;
  /** Statuses that block any "all good" reading: replay not MATCH, finalization not COMPLETE, ledger not OK-like. */
  blockers: string[];
  /** Reason codes sent by the server (campaign lifecycle + run classification), deduplicated, in payload order. */
  reasonCodes: string[];
  /** B07 close certification, read from the server and never derived from CLOSED / COMPLETE / MATCH. */
  closeCertification: CloseCertification;
}

/**
 * - UNAVAILABLE: the payload carries no verdict (older campaigns, legacy runs, older servers).
 * - INCONSISTENT: the two copies in one status payload disagree; shown as such, never as PASS.
 * - REPORTED: one verdict, shown literally. `passed` is true only for the exact string PASS.
 */
export type CloseCertification =
  | { state: 'UNAVAILABLE' }
  | { state: 'INCONSISTENT'; values: string[] }
  | { state: 'REPORTED'; verdict: string; passed: boolean };

export function closeCertificationOf(status: StatusView): CloseCertification {
  const top = status.certificationVerdict;
  const inner = status.campaign?.certificationVerdict ?? null;
  const values = [top, inner].filter((v): v is string => v !== null);
  if (values.length === 0) return { state: 'UNAVAILABLE' };
  if (values.length === 2 && values[0] !== values[1]) return { state: 'INCONSISTENT', values };
  const verdict = values[0]!;
  return { state: 'REPORTED', verdict, passed: verdict === 'PASS' };
}

const GOOD_LEDGER = new Set(['OK', 'MATCH', 'VERIFIED', 'COMPLETE']);

function norm(value: string | null): string | null {
  return value === null ? null : value.trim().toUpperCase();
}

export function certificationOf(status: StatusView): CertificationView {
  const replay = status.replayStatus;
  const ledger = status.ledgerStatus;
  const finalization = status.campaign?.finalizationStatus ?? null;
  const replayMatch = norm(replay) === 'MATCH';
  const blockers: string[] = [];
  if (!replayMatch) blockers.push(`replay:${replay ?? 'MISSING'}`);
  if (status.campaign !== null) {
    if (norm(finalization) !== 'COMPLETE') blockers.push(`finalization:${finalization ?? 'MISSING'}`);
  }
  const l = norm(ledger);
  if (l === null || !GOOD_LEDGER.has(l)) blockers.push(`ledger:${ledger ?? 'MISSING'}`);
  const closeCertification = closeCertificationOf(status);
  if (closeCertification.state === 'INCONSISTENT') blockers.push('certification:INCONSISTENT');
  else if (closeCertification.state === 'REPORTED' && !closeCertification.passed) blockers.push(`certification:${closeCertification.verdict}`);
  const reasonCodes = [...(status.campaign?.reasonCodes ?? []), ...(status.runClassificationReasons ?? [])].filter(
    (code, index, all) => all.indexOf(code) === index,
  );
  return {
    replay,
    ledger,
    finalization,
    lifecycle: status.campaign?.state ?? null,
    classification: status.campaign?.classification ?? null,
    admissionClosed: status.campaign?.admissionClosed ?? null,
    replayMatch,
    blockers,
    reasonCodes,
    closeCertification,
  };
}
