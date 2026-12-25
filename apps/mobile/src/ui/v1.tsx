import React from 'react';
import { View } from 'react-native';

import { formatNumber, formatSmartTime, formatUsd } from '../data/format';
import type { AdmissionRowView } from '../data/modelV1';
import { es } from '../i18n/es';
import { useTheme } from '../theme/ThemeProvider';
import { AppText, Chip } from './components';
import { ChipRow, Metric, StatusChip } from './data';

/** Seconds as a compact age ("3 h 12 min"); null stays MISSING. */
export function formatPoolAge(seconds: number | null): string | null {
  if (seconds === null || !Number.isFinite(seconds) || seconds < 0) return null;
  if (seconds < 120) return `${Math.round(seconds)} s`;
  if (seconds < 7200) return `${Math.round(seconds / 60)} min`;
  if (seconds < 172800) return `${(seconds / 3600).toFixed(1)} h`;
  return `${(seconds / 86400).toFixed(1)} d`;
}

function withBasis(value: string | null, basis: string | null): string | null {
  if (value === null) return null;
  return basis === null ? value : `${value} · ${es.admission.basis} ${basis}`;
}

/** MC and FDV are separate rows, each with its own basis. A null value shows the MISSING chip, never 0. */
export function MarketMetrics({
  marketCapUsd,
  marketCapBasis,
  fdvUsd,
  fdvBasis,
  liquidityUsd,
  liquidityBasis,
  poolAgeSeconds,
}: {
  marketCapUsd: number | null;
  marketCapBasis: string | null;
  fdvUsd: number | null;
  fdvBasis: string | null;
  liquidityUsd: number | null;
  liquidityBasis: string | null;
  poolAgeSeconds: number | null;
}): React.JSX.Element {
  return (
    <>
      <Metric label={es.admission.mc} value={withBasis(marketCapUsd === null ? null : formatUsd(marketCapUsd), marketCapBasis)} />
      <Metric label={es.admission.fdv} value={withBasis(fdvUsd === null ? null : formatUsd(fdvUsd), fdvBasis)} />
      <Metric label={es.admission.liquidity} value={withBasis(liquidityUsd === null ? null : formatUsd(liquidityUsd), liquidityBasis)} />
      <Metric label={es.admission.poolAge} value={formatPoolAge(poolAgeSeconds)} />
    </>
  );
}

export function AdmissionCard({ row, onOpen }: { row: AdmissionRowView; onOpen?: (id: string) => void }): React.JSX.Element {
  const { colors } = useTheme();
  const title = `${row.symbol ?? '—'} ${row.shortAddress ?? row.address}`;
  return (
    <View
      accessible={false}
      style={{ gap: 4, padding: 10, borderWidth: 1, borderRadius: 4, borderColor: colors.line, backgroundColor: colors.panel2 }}
    >
      <AppText variant="heading" onPress={onOpen ? () => onOpen(row.address) : undefined} accessibilityRole={onOpen ? 'button' : undefined}>
        {title}
      </AppText>
      <ChipRow>
        <StatusChip status="ADMITTED" />
        {row.marketState ? <Chip label={`${es.admission.state} ${row.marketState}`} tone="cyan" /> : null}
        {row.venue ? <Chip label={`${es.admission.venue} ${row.venue}`} tone="muted" /> : null}
      </ChipRow>
      <Metric label={es.admission.reasonCode} value={row.reasonCode} />
      <MarketMetrics
        marketCapUsd={row.marketCapUsd}
        marketCapBasis={row.marketCapBasis}
        fdvUsd={row.fdvUsd}
        fdvBasis={row.fdvBasis}
        liquidityUsd={row.liquidityUsd}
        liquidityBasis={row.liquidityBasis}
        poolAgeSeconds={row.poolAgeSeconds}
      />
      <Metric label={es.admission.admittedAt} value={row.admittedAt === null ? null : formatSmartTime(row.admittedAt)} />
      <Metric label={es.admission.snapshot} value={row.marketSnapshotId} />
    </View>
  );
}

export function count(value: number | null): string | null {
  return value === null ? null : formatNumber(value);
}
