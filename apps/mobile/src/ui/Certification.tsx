import React from 'react';

import { certificationOf } from '../data/certification';
import type { StatusView } from '../data/model';
import type { ReplayEvidenceView } from '../data/modelV1';
import { es } from '../i18n/es';
import { AppText, Chip } from './components';
import { ChipRow, CodeChips, Metric, StatusMetric } from './data';

/** "solana" -> "Solana" for the per-chain replay line. */
function chainLabel(chain: string): string {
  return chain.length === 0 ? chain : chain[0]!.toUpperCase() + chain.slice(1);
}

/**
 * Close evidence, shown literally and kept apart: the close certification (only the server's B07 verdict; never
 * derived), lifecycle and finalization, the close replay (global and per chain), the offline replay and readiness
 * (on its own screen). A chain MATCH never promotes a global ERROR, and CLOSED / COMPLETE / MATCH are never read as
 * certified.
 */
export function CertificationPanel({ status, replay = null }: { status: StatusView; replay?: ReplayEvidenceView | null }): React.JSX.Element {
  const cert = certificationOf(status);
  const close = cert.closeCertification;
  const tone = close.state !== 'REPORTED' ? 'amber' : close.passed ? 'green' : close.verdict === 'FAIL' ? 'red' : 'amber';
  const label =
    close.state === 'UNAVAILABLE'
      ? es.admission.certUnavailable
      : close.state === 'INCONSISTENT'
        ? es.admission.certInconsistent
        : `${es.admission.certStatus}: ${close.verdict}`;
  const note =
    close.state === 'UNAVAILABLE'
      ? es.admission.certUnavailableNote
      : close.state === 'INCONSISTENT'
        ? `${es.admission.certInconsistentNote} (${close.values.join(' / ')})`
        : close.verdict === 'PENDING'
          ? es.admission.certPending
          : es.admission.certNotReadiness;
  return (
    <>
      <ChipRow>
        <Chip label={label} tone={tone} />
      </ChipRow>
      <AppText variant="small" tone="muted">
        {note}
      </AppText>
      <StatusMetric label={es.admission.lifecycle} status={cert.lifecycle} />
      <StatusMetric label={es.admission.finalization} status={cert.finalization} />
      <StatusMetric label={es.admission.classification} status={cert.classification} />
      <Metric label={es.admission.admissionClosed} value={cert.admissionClosed === null ? null : cert.admissionClosed ? es.data.yes : es.data.no} />
      {replay?.closeReplay ? (
        <>
          <StatusMetric label={es.admission.closeReplay} status={replay.closeReplay.status ?? replay.closeReplay.reason} />
          {replay.closeReplay.chains.map((c) => (
            <StatusMetric key={c.chain} label={`${es.admission.chainReplay} ${chainLabel(c.chain)}`} status={c.status} />
          ))}
        </>
      ) : null}
      {status.independentReplay === null ? (
        <Metric label={es.admission.offlineReplay} value={es.admission.offlineUnavailable} />
      ) : (
        <StatusMetric
          label={es.admission.offlineReplay}
          status={status.independentReplay === 'pending' ? es.admission.offlinePending : status.independentReplay}
        />
      )}
      {status.certificationCause !== null ? <CodeChips codes={[status.certificationCause]} empty={es.admission.noReasons} /> : null}
      {status.certificationSummary !== null ? (
        <AppText variant="small" tone="muted">
          {es.admission.certSummary}: {status.certificationSummary}
        </AppText>
      ) : null}
      <StatusMetric label={es.admission.replay} status={cert.replay} />
      <StatusMetric label={es.admission.ledger} status={cert.ledger} />
      <AppText variant="label" tone="muted">
        {es.admission.reasons}
      </AppText>
      <CodeChips codes={cert.reasonCodes} empty={es.admission.noReasons} />
      <AppText variant="small" tone="faint">
        {es.admission.certNote}
      </AppText>
    </>
  );
}
