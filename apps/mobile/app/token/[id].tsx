import { useLocalSearchParams, useRouter } from 'expo-router';
import React, { useCallback, useMemo, useState } from 'react';
import { Linking, Pressable, RefreshControl, View } from 'react-native';

import { tokenRoute } from '../../src/api/types';
import { buildComponentCards, cardValueText, componentFreshness, type ComponentCard } from '../../src/data/components';
import {
  formatDateTime,
  formatSmartTime,
  formatNumber,
  formatRatioPct,
  formatUsd,
  MISSING,
} from '../../src/data/format';
import type { ExternalLink, TokenDetailView } from '../../src/data/model';
import { parseToken } from '../../src/data/parsers';
import { groupProvenance } from '../../src/data/provenance';
import { es } from '../../src/i18n/es';
import { useEndpoint, usePolling } from '../../src/state/dataHooks';
import { useRunContext, useRunSnapshot } from '../../src/state/RunProvider';
import { useTheme } from '../../src/theme/ThemeProvider';
import { componentColorName, layout } from '../../src/theme/tokens';
import { ScreenHeader } from '../../src/ui/BrandHeader';
import { AppText, Button, Chip, Panel, Screen } from '../../src/ui/components';
import { MarketMetrics } from '../../src/ui/v1';
import { NucleusPanel } from '../../src/ui/nucleus/NucleusPanel';
import { signalsFromDetail } from '../../src/ui/nucleus/signals';
import { ViewportScrollView } from '../../src/ui/nucleus/viewport';
import {
  ChipRow,
  CodeChips,
  Collapsible,
  ErrorBlock,
  LoadingBlock,
  Metric,
  MissingText,
  RunBar,
  StatusChip,
  StatusMetric,
} from '../../src/ui/data';

function Card({ card }: { card: ComponentCard }): React.JSX.Element {
  const { colors } = useTheme();
  const accent = colors[componentColorName(card.key)];
  const value = cardValueText(card);
  return (
    <View
      style={{
        borderWidth: 1,
        borderLeftWidth: 4,
        borderColor: colors.line,
        borderLeftColor: accent,
        borderRadius: layout.radius,
        backgroundColor: colors.panel,
        padding: 10,
        gap: 6,
      }}
    >
      <View style={{ flexDirection: 'row', justifyContent: 'space-between', alignItems: 'center', gap: 8 }}>
        <AppText variant="heading" style={{ color: accent }} accessibilityRole="header">
          {card.label}
        </AppText>
        <StatusChip status={card.status} prefix={card.label} />
      </View>
      {value === MISSING ? <MissingText /> : <AppText>{value}</AppText>}
      <AppText variant="small" tone="muted">
        {es.token.provider}: {card.provider ?? MISSING} · {es.token.quality}: {card.quality === null ? MISSING : formatNumber(card.quality, 2)}
        {card.observedAt ? ` · ${es.token.observed} ${formatSmartTime(card.observedAt)}` : ''}
      </AppText>
      {card.reasons && card.reasons.length > 0 ? <CodeChips codes={card.reasons} empty="" /> : null}
    </View>
  );
}

function LinkButtons({ links }: { links: ExternalLink[] }): React.JSX.Element {
  const { colors } = useTheme();
  if (links.length === 0) {
    return (
      <AppText variant="small" tone="muted">
        {es.token.linksNone}
      </AppText>
    );
  }
  return (
    <View style={{ gap: 8 }}>
      {links.map((link) => (
        <Pressable
          key={link.kind}
          accessibilityRole="link"
          accessibilityLabel={es.token.linkLabels[link.kind] ?? link.kind}
          accessibilityHint={es.token.linkHint}
          onPress={() => void Linking.openURL(link.url).catch(() => undefined)}
          style={{ minHeight: layout.minTouch, justifyContent: 'center', paddingHorizontal: 12, borderWidth: 1, borderRadius: layout.radius, borderColor: colors.blue }}
        >
          <AppText tone="blue" importantForAccessibility="no">
            {es.token.linkLabels[link.kind] ?? link.kind} ↗
          </AppText>
          <AppText variant="small" tone="faint" numberOfLines={1} ellipsizeMode="middle" importantForAccessibility="no">
            {link.url}
          </AppText>
        </Pressable>
      ))}
    </View>
  );
}

function isV1Detail(detail: TokenDetailView): boolean {
  return detail.admissionMarket !== null || Object.values({ ...detail.evidence, ...detail.panels }).some((p) => p.materializedAt !== null || p.snapshotId !== null);
}

/** V1 provenance per component: where each datum came from, when it was fetched and when the source made it available. */
function V1Provenance({ detail }: { detail: TokenDetailView }): React.JSX.Element {
  const entries = Object.entries({ ...detail.evidence, ...detail.panels });
  return (
    <>
      {entries.length === 0 ? <MissingText /> : null}
      {entries.map(([name, panel]) => {
        // A MISSING freshness means "not reported"; it is not evidence that the component is missing.
        const missing = panel.status === 'MISSING' || panel.evidenceStatus === 'MISSING';
        const freshness = componentFreshness(panel.freshness);
        return (
          <View key={name} style={{ gap: 2, paddingVertical: 4 }}>
            <View style={{ flexDirection: 'row', flexWrap: 'wrap', alignItems: 'center', gap: 8 }}>
              <AppText variant="heading">{name}</AppText>
              {missing ? <StatusChip status="MISSING" /> : <StatusChip status={panel.evidenceStatus ?? panel.status} />}
            </View>
            <AppText variant="small" tone="muted">
              {es.token.v1Sources}: {panel.provider ?? panel.source ?? es.token.v1NoSource}
            </AppText>
            <AppText variant="small" tone="muted">
              {es.token.v1Freshness}:{' '}
              {freshness.kind === 'unreported' ? es.token.v1FreshnessUnreported : freshness.kind === 'time' ? formatDateTime(freshness.at) : freshness.state}
            </AppText>
            <AppText variant="small" tone="muted">
              {es.token.v1Fetched} {panel.observedAt ? formatDateTime(panel.observedAt) : MISSING} · {es.token.v1Available} {panel.sourceCutoff ? formatDateTime(panel.sourceCutoff) : MISSING}
            </AppText>
            <AppText variant="small" tone="faint">
              {es.token.v1Materialized} {panel.materializedAt ? formatDateTime(panel.materializedAt) : MISSING} · {es.token.v1Snapshot} {panel.snapshotId ?? MISSING}
            </AppText>
            {missing || (panel.reasons && panel.reasons.length > 0) ? (
              <>
                <AppText variant="small" tone="amber">
                  {es.token.v1Cause}
                </AppText>
                <CodeChips codes={panel.reasons ?? []} empty={MISSING} />
              </>
            ) : null}
          </View>
        );
      })}
    </>
  );
}

function Provenance({ detail }: { detail: TokenDetailView }): React.JSX.Element {
  const times = Object.entries({ ...detail.evidence, ...detail.panels }).filter(([, panel]) => panel.observedAt || panel.sourceCutoff || panel.lastUpdate);
  return (
    <>
      <AppText variant="label" tone="muted">
        {es.token.temporal}
      </AppText>
      {times.length === 0 ? (
        <MissingText />
      ) : (
        times.map(([name, panel]) => (
          <AppText key={name} variant="small" tone="muted">
            {name}: {es.token.observedAt} {panel.observedAt ? formatDateTime(panel.observedAt) : MISSING} · {es.token.cutoff} {panel.sourceCutoff ? formatDateTime(panel.sourceCutoff) : MISSING}
          </AppText>
        ))
      )}
      <AppText variant="label" tone="muted">
        {es.token.fusion}
      </AppText>
      {detail.fusion === null ? <MissingText /> : detail.fusion.map(([k, v]) => <Metric key={k} label={k} value={v} />)}
      <AppText variant="label" tone="muted">
        {es.token.provenanceEntries}
      </AppText>
      {detail.provenance === null ? (
        <MissingText />
      ) : (
        groupProvenance(detail.provenance).map((group) => (
          <View key={group.id} style={{ gap: 4 }}>
            <AppText variant="label" tone="cyan">
              {es.token.provenanceGroups[group.id]}
            </AppText>
            {group.items.map((item) => (
              <Metric key={item.fullKey} label={item.label} value={item.value} fullKey={item.fullKey} />
            ))}
          </View>
        ))
      )}
      <AppText variant="label" tone="muted">
        {es.token.outcomes}
      </AppText>
      <AppText variant="small" tone="faint">
        {es.token.outcomesNote}
      </AppText>
      {detail.outcomes === null ? (
        <MissingText />
      ) : (
        detail.outcomes.map((o, index) => (
          <View key={`${o.horizonSeconds ?? 'h'}-${index}`} style={{ gap: 2 }}>
            <View style={{ flexDirection: 'row', justifyContent: 'space-between', alignItems: 'center' }}>
              <AppText variant="small">
                {es.token.horizon} {o.horizonSeconds === null ? MISSING : `${o.horizonSeconds} s`}
              </AppText>
              <StatusChip status={o.status} />
            </View>
            <AppText variant="small" tone="muted">
              {es.token.lag} {o.targetLagSeconds === null ? MISSING : `${formatNumber(o.targetLagSeconds)} s`}
              {o.derived && o.derived.length > 0 ? ` · ${o.derived.map(([k, v]) => `${k} ${v}`).join(' · ')}` : ''}
            </AppText>
          </View>
        ))
      )}
      <AppText variant="label" tone="muted">
        {es.token.missingRequired}
      </AppText>
      <CodeChips codes={detail.missingRequired} empty={es.data.none} />
      <AppText variant="label" tone="muted">
        {es.token.optionalMissing}
      </AppText>
      <CodeChips codes={detail.optionalMissing} empty={es.data.none} />
      {detail.futurePanels && detail.futurePanels.length > 0 ? (
        <>
          <AppText variant="label" tone="muted">
            {es.token.futurePanels}
          </AppText>
          {detail.futurePanels.map(([k, v]) => (
            <StatusMetric key={k} label={k} status={v} />
          ))}
        </>
      ) : null}
    </>
  );
}

function Detail({ detail, runId }: { detail: TokenDetailView; runId: string | null }): React.JSX.Element {
  const cards = useMemo(() => buildComponentCards(detail), [detail]);
  const signals = useMemo(() => signalsFromDetail(detail), [detail]);
  const m = detail.market;
  return (
    <>
      <NucleusPanel
        heading={es.nucleus.title}
        identity={{ id: detail.id, symbol: detail.symbol, name: detail.name, chain: detail.chain, network: detail.network, logoUrl: detail.logoUrl }}
        signals={signals}
        decision={detail.decision}
        risk={detail.risk}
        coverage={detail.coverage}
      />

      <Panel title={es.token.identity}>
        <ChipRow>
          {detail.chain ? <Chip label={detail.chain} /> : <MissingText />}
          {detail.network ? <Chip label={detail.network} /> : null}
          {detail.gmgnEnriched ? <Chip label={es.token.gmgn} tone="violet" /> : null}
          {detail.fixtureSynthetic ? <Chip label={es.data.fixtureSynthetic} tone="amber" /> : null}
        </ChipRow>
        <Metric label={es.token.shortAddress} value={detail.shortAddress} />
        <Metric label={es.token.address} value={detail.address} />
        <Metric label={es.token.dex} value={detail.dex} />
        <Metric label={es.token.poolCreated} value={detail.poolCreatedAt === null ? null : formatDateTime(detail.poolCreatedAt)} />
      </Panel>

      <Panel title={es.token.evaluation} accent="amber">
        <Metric label={es.token.run} value={runId} />
        <Metric label={es.token.evaluationTime} value={detail.timestamp === null ? null : formatDateTime(detail.timestamp)} />
        <Metric label={es.token.evaluationId} value={detail.evaluationId} />
        <Metric label={es.token.ledgerEntry} value={detail.ledgerEntryId} />
        <StatusMetric label={es.token.decision} status={detail.decision} />
        <StatusMetric label={es.token.risk} status={detail.risk} />
        <StatusMetric label={es.token.availability} status={detail.availability} />
        <Metric label={es.token.score} value={detail.aggregateScore === null ? null : formatNumber(detail.aggregateScore, 3)} />
        <Metric label={es.token.confidence} value={detail.confidence === null ? null : formatNumber(detail.confidence, 3)} />
        <Metric label={`${es.token.probability}${detail.probabilityKind ? ` (${detail.probabilityKind})` : ''}`} value={detail.probability === null ? null : formatNumber(detail.probability, 3)} />
        <Metric label={es.token.coverage} value={detail.coverage === null ? null : formatRatioPct(detail.coverage)} />
        <Metric label={es.token.freshness} value={detail.freshness === null ? null : formatDateTime(detail.freshness)} />
      </Panel>

      <Panel title={es.token.why} accent="cyan">
        <CodeChips codes={detail.reasonCodes} empty={es.token.reasonsEmpty} />
      </Panel>

      {detail.admissionMarket ? (
        <Panel title={es.token.admissionMarket} accent="violet">
          <MarketMetrics
            marketCapUsd={detail.admissionMarket.marketCapUsd}
            marketCapBasis={detail.admissionMarket.marketCapBasis}
            fdvUsd={detail.admissionMarket.fdvUsd}
            fdvBasis={detail.admissionMarket.fdvBasis}
            liquidityUsd={detail.admissionMarket.liquidityUsd}
            liquidityBasis={detail.admissionMarket.liquidityBasis}
            poolAgeSeconds={detail.admissionMarket.poolAgeSeconds}
          />
          <AppText variant="small" tone="faint">
            {es.token.mcFdvNote}
          </AppText>
        </Panel>
      ) : null}

      <Panel title={es.token.market} accent="green">
        <Metric label={es.token.price} value={m.priceUsd === null ? null : formatUsd(m.priceUsd)} />
        <Metric label={es.token.marketCap} value={m.marketCapUsd === null ? null : `${formatUsd(m.marketCapUsd)}${m.marketCapBasis ? ` · ${es.token.basis} ${m.marketCapBasis}` : ''}`} />
        {m.fdvUsd !== null || m.fdvBasis !== null ? <Metric label={es.token.fdv} value={m.fdvUsd === null ? null : `${formatUsd(m.fdvUsd)}${m.fdvBasis ? ` · ${es.token.basis} ${m.fdvBasis}` : ''}`} /> : null}
        <Metric label={es.token.liquidity} value={m.liquidityUsd === null ? null : formatUsd(m.liquidityUsd)} />
        <Metric label={es.token.volume} value={m.volume24hUsd === null ? null : formatUsd(m.volume24hUsd)} />
        <Metric label={es.token.holders} value={m.holderCount === null ? null : formatNumber(m.holderCount)} />
        <Metric label={es.token.buys} value={m.buyCount24h === null ? null : formatNumber(m.buyCount24h)} />
        <Metric label={es.token.sells} value={m.sellCount24h === null ? null : formatNumber(m.sellCount24h)} />
        <Metric label={es.token.swaps} value={m.swapCount24h === null ? null : formatNumber(m.swapCount24h)} />
        {detail.insights ? (
          <>
            <AppText variant="label" tone="muted">
              {es.token.insights}
            </AppText>
            {detail.insights.map(([k, v]) => (
              <Metric key={k} label={k} value={v} />
            ))}
          </>
        ) : null}
      </Panel>

      <AppText variant="heading" accessibilityRole="header">
        {es.token.cards}
      </AppText>
      {cards.map((card) => (
        <Card key={card.key} card={card} />
      ))}

      {isV1Detail(detail) ? (
        <Collapsible title={es.token.v1Provenance}>
          <V1Provenance detail={detail} />
        </Collapsible>
      ) : null}
      <Collapsible title={es.token.provenance}>
        <Provenance detail={detail} />
      </Collapsible>

      <Panel title={es.token.links} accent="blue">
        <LinkButtons links={detail.links} />
      </Panel>
    </>
  );
}

export default function TokenDetailScreen(): React.JSX.Element {
  const params = useLocalSearchParams<{ id?: string | string[] }>();
  const id = Array.isArray(params.id) ? params.id[0] : params.id;
  const router = useRouter();
  const { colors } = useTheme();
  const { refreshRuns } = useRunContext();
  const snapshot = useRunSnapshot();
  const [refreshing, setRefreshing] = useState(false);
  const detail = useEndpoint({
    key: `token:${id ?? ''}`,
    path: tokenRoute(id ?? ''),
    parse: parseToken,
    enabled: !!id,
  });

  const refreshAll = useCallback(() => Promise.all([refreshRuns(), detail.refresh()]), [refreshRuns, detail]);
  usePolling(refreshAll);

  const back = (): void => {
    if (router.canGoBack()) router.back();
    else router.replace('/');
  };

  return (
    <Screen>
      <ViewportScrollView
        contentContainerStyle={{ padding: layout.gutter, gap: 12 }}
        refreshControl={
          <RefreshControl
            refreshing={refreshing}
            onRefresh={() => {
              setRefreshing(true);
              void refreshAll().finally(() => setRefreshing(false));
            }}
            colors={[colors.cyan]}
            progressBackgroundColor={colors.panel}
            tintColor={colors.cyan}
          />
        }
      >
        <View style={{ alignItems: 'flex-start' }}>
          <Button label={`‹ ${es.data.back}`} kind="secondary" onPress={back} />
        </View>
        <ScreenHeader title={es.token.title} />
        <RunBar freshness={detail.freshness} fetchedAt={detail.fetchedAt} />
        {snapshot.selectedRunId === null ? null : detail.data ? (
          <Detail detail={detail.data} runId={snapshot.selectedRunId} />
        ) : detail.error ? (
          <ErrorBlock code={detail.error} onRetry={() => void detail.refresh()} />
        ) : (
          <LoadingBlock />
        )}
      </ViewportScrollView>
    </Screen>
  );
}
