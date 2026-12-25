import { useRouter } from 'expo-router';
import React, { useCallback, useMemo, useState } from 'react';
import { RefreshControl, View } from 'react-native';

import { DATA_ROUTES } from '../../src/api/types';
import { formatSmartTime, formatNumber, MISSING } from '../../src/data/format';
import type { ProviderView, ReadinessView, StatusView } from '../../src/data/model';
import { parseProviders, parseReadiness, parseStatus } from '../../src/data/parsers';
import { uniqueTokens } from '../../src/data/tokenSummary';
import { es } from '../../src/i18n/es';
import { useEndpoint, usePolling } from '../../src/state/dataHooks';
import { useRunContext, useRunSnapshot } from '../../src/state/RunProvider';
import { useTokenList } from '../../src/state/tokenList';
import { useTheme } from '../../src/theme/ThemeProvider';
import { layout } from '../../src/theme/tokens';
import { ScreenHeader } from '../../src/ui/BrandHeader';
import { AppText, Chip, Panel, Screen } from '../../src/ui/components';
import { CertificationPanel } from '../../src/ui/Certification';
import { NucleusPanel } from '../../src/ui/nucleus/NucleusPanel';
import { signalsFromListToken } from '../../src/ui/nucleus/signals';
import { ViewportScrollView } from '../../src/ui/nucleus/viewport';
import {
  aggregateFreshness,
  ChipRow,
  CodeChips,
  EndpointBody,
  ErrorBlock,
  LoadingBlock,
  MissingText,
  Metric,
  RatioBar,
  RunBar,
  StatusChip,
  StatusMetric,
} from '../../src/ui/data';

function PulsePanel({ status, runState }: { status: StatusView; runState: string | null }): React.JSX.Element {
  const exec =
    status.executionEnabled === null ? (
      <StatusChip status={null} prefix={es.home.executionMissing} />
    ) : status.executionEnabled ? (
      <Chip label={es.home.executionOn} tone="red" />
    ) : (
      <Chip label={es.home.executionOff} tone="green" />
    );
  return (
    <>
      <ChipRow>
        <StatusChip status={status.runState ?? runState} prefix={es.home.runState} />
        {status.shadowOnly === true ? <Chip label={es.home.shadow} tone="green" /> : status.shadowOnly === false ? <Chip label="NO SHADOW" tone="red" /> : <StatusChip status={null} prefix={es.home.shadowOnly} />}
        <Chip label={es.home.readOnly} tone="cyan" />
        {exec}
      </ChipRow>
      <StatusMetric label={es.home.system} status={status.systemStatus} />
      <StatusMetric label={es.home.runtime} status={status.runtimeState} />
      <Metric label={es.home.lastActivity} value={status.lastActivityAt === null ? null : formatSmartTime(status.lastActivityAt)} />
      <AppText variant="label" tone="muted">
        {es.home.counts}
      </AppText>
      <Metric label={es.home.observations} value={status.counts.marketObservations === null ? null : formatNumber(status.counts.marketObservations)} />
      <Metric label={es.home.snapshots} value={status.counts.fusedSnapshots === null ? null : formatNumber(status.counts.fusedSnapshots)} />
      <Metric label={es.home.decisions} value={status.counts.decisions === null ? null : formatNumber(status.counts.decisions)} />
      <Metric label={es.home.pending} value={status.counts.pending === null ? null : formatNumber(status.counts.pending)} />
      <Metric label={es.home.failed} value={status.counts.failed === null ? null : formatNumber(status.counts.failed)} tone={status.counts.failed ? 'red' : undefined} />
      <StatusMetric label={es.home.ledger} status={status.ledgerStatus} />
      <StatusMetric label={es.home.replay} status={status.replayStatus} />
      <AppText variant="label" tone="muted">
        {es.home.frontier}
      </AppText>
      <Metric label={es.home.generation} value={status.frontier.generation === null ? null : formatNumber(status.frontier.generation)} />
      <StatusMetric label={es.home.lifecycle} status={status.frontier.lifecycleState} />
      <Metric label={es.home.finalFrozen} value={status.frontier.finalFrozen === null ? null : status.frontier.finalFrozen ? es.data.yes : es.data.no} />
      <AppText variant="label" tone="muted">
        {es.home.components}
      </AppText>
      {status.components === null ? (
        <MissingText />
      ) : (
        status.components.map((component) => (
          <View key={component.name} style={{ gap: 4, minHeight: layout.minTouch - 8 }}>
            <View style={{ flexDirection: 'row', justifyContent: 'space-between', alignItems: 'center', gap: 8 }}>
              <AppText style={{ flexShrink: 1 }}>{component.name}</AppText>
              <StatusChip status={component.displayStatus ?? component.status} prefix={component.name} />
            </View>
            <AppText variant="small" tone="muted">
              {es.home.updated} {component.lastUpdate === null ? MISSING : formatSmartTime(component.lastUpdate)} · {es.home.failures} {formatNumber(component.failures)} · {es.home.lag} {formatNumber(component.lag)}
            </AppText>
          </View>
        ))
      )}
    </>
  );
}

function ReadinessPanel({ readiness }: { readiness: ReadinessView }): React.JSX.Element {
  const campaign = readiness.source === 'campaign';
  const gaps = readiness.gaps?.filter((g) => g.met !== true) ?? null;
  const blockerCount = readiness.blockerCount ?? readiness.blockers?.length ?? null;
  return (
    <>
      <StatusMetric label={es.home.state} status={readiness.status} />
      {readiness.status === 'UNAVAILABLE' ? (
        <AppText tone="muted">{es.home.sectionUnavailable}</AppText>
      ) : (
        <>
          {campaign ? (
            <AppText variant="small" tone="amber">
              {es.home.campaignProgress}
            </AppText>
          ) : null}
          <View style={{ flexDirection: 'row', justifyContent: 'space-between', alignItems: 'center', gap: 12, minHeight: 32 }}>
            <AppText variant="small" tone="muted">
              {es.home.verdict}
            </AppText>
            {readiness.verdict === null ? <MissingText /> : campaign ? <Chip label={readiness.verdict} tone="muted" /> : <StatusChip status={readiness.verdict} prefix={es.home.verdict} />}
          </View>
          <Metric label={es.home.blockers} value={blockerCount === null ? null : formatNumber(blockerCount)} tone={blockerCount ? 'amber' : undefined} />
          {readiness.blockers === null ? null : readiness.blockers.length === 0 ? (
            <AppText variant="small" tone="muted">
              {es.home.noBlockers}
            </AppText>
          ) : (
            <CodeChips codes={readiness.blockers} empty={es.home.noBlockers} />
          )}
          {gaps !== null ? (
            <>
              <AppText variant="label" tone="muted">
                {es.home.gaps}
              </AppText>
              {gaps.length === 0 ? (
                <AppText variant="small" tone="muted">
                  {es.home.gapNone}
                </AppText>
              ) : (
                gaps.map((gap) => (
                  <View key={gap.criterion} accessible accessibilityLabel={`${gap.criterion}: ${es.home.gapCurrent} ${formatNumber(gap.current, 2)}, ${es.home.gapTarget} ${formatNumber(gap.target, 2)}, ${es.home.gapGap} ${formatNumber(gap.gap, 2)}`} style={{ gap: 2 }}>
                    <AppText variant="small" tone="amber" importantForAccessibility="no">
                      ▲ {gap.criterion}
                    </AppText>
                    <AppText variant="small" tone="muted" importantForAccessibility="no">
                      {es.home.gapCurrent} {formatNumber(gap.current, 2)} · {es.home.gapTarget} {gap.direction === 'maximum' ? '≤' : '≥'} {formatNumber(gap.target, 2)} · {es.home.gapGap} {formatNumber(gap.gap, 2)}
                    </AppText>
                  </View>
                ))
              )}
            </>
          ) : null}
          {readiness.coverage && readiness.coverage.length > 0 ? (
            <>
              <AppText variant="label" tone="muted">
                {es.home.coverage}
              </AppText>
              {readiness.coverage.map((row) => (
                <View key={row.component} style={{ gap: 2 }}>
                  <RatioBar ratio={row.ratio} label={row.component} />
                  {row.counts.length > 0 ? (
                    <AppText variant="small" tone="faint">
                      {row.counts.map((c) => `${c.status} ${c.count}`).join(' · ')}
                    </AppText>
                  ) : null}
                </View>
              ))}
            </>
          ) : null}
          <Metric label={es.home.lastReassessment} value={readiness.lastReassessment === null ? null : formatSmartTime(readiness.lastReassessment)} />
        </>
      )}
    </>
  );
}

function ProviderRow({ provider }: { provider: ProviderView }): React.JSX.Element {
  return (
    <View style={{ gap: 4, paddingVertical: 4 }}>
      <View style={{ flexDirection: 'row', justifyContent: 'space-between', alignItems: 'center', gap: 8 }}>
        <AppText variant="heading" style={{ flexShrink: 1 }}>
          {provider.name}
        </AppText>
        <StatusChip status={provider.status} prefix={provider.name} />
      </View>
      <RatioBar ratio={provider.successRatio} label={es.home.successRatio} />
      <AppText variant="small" tone="muted">
        {es.home.attempts} {formatNumber(provider.attempts)} · ok {formatNumber(provider.successes)} · {es.home.failuresLabel} {formatNumber(provider.failures)} · {es.home.rateLimits} {formatNumber(provider.rateLimits)}
      </AppText>
      <AppText variant="small" tone="muted">
        {es.home.contribution}: {provider.observations === null ? MISSING : `${formatNumber(provider.observations)} ${es.home.observationsShort}`} · {es.home.lastSuccess} {provider.lastSuccessAt === null ? MISSING : formatSmartTime(provider.lastSuccessAt)} · {es.home.latency} {provider.latencyP50Seconds === null ? MISSING : `${formatNumber(provider.latencyP50Seconds * 1000)} ms`}
      </AppText>
    </View>
  );
}

/** "Último token evaluado": the newest token of the selected run (tokens list), drawn as a decision nucleus; opens the detail. */
function LatestTokenNucleus(): React.JSX.Element {
  const router = useRouter();
  const tokens = useTokenList();
  const latest = useMemo(() => (tokens.data?.tokens ? (uniqueTokens(tokens.data.tokens)[0] ?? null) : null), [tokens.data]);
  const signals = useMemo(() => (latest === null ? [] : signalsFromListToken(latest)), [latest]);
  if (tokens.data === null) {
    return tokens.error ? <ErrorBlock code={tokens.error} onRetry={() => void tokens.refresh()} /> : <LoadingBlock />;
  }
  if (tokens.data.tokens === null) return <MissingText />;
  if (latest === null) {
    return (
      <Panel title={es.nucleus.latestTitle}>
        <AppText tone="muted">{es.nucleus.empty}</AppText>
      </Panel>
    );
  }
  return (
    <NucleusPanel
      heading={es.nucleus.latestTitle}
      identity={{ id: latest.id, symbol: latest.symbol, name: latest.name, chain: latest.chain, network: latest.network, logoUrl: latest.logoUrl }}
      signals={signals}
      decision={latest.decision}
      risk={latest.risk}
      coverage={latest.coverage}
      onOpen={() => router.push({ pathname: '/token/[id]', params: { id: latest.id } })}
    />
  );
}

export default function HomeScreen(): React.JSX.Element {
  const { refreshRuns } = useRunContext();
  const snapshot = useRunSnapshot();
  const { colors } = useTheme();
  const status = useEndpoint({ key: 'status', path: DATA_ROUTES.status, parse: parseStatus });
  const readiness = useEndpoint({ key: 'readiness', path: DATA_ROUTES.readiness, parse: parseReadiness });
  const providers = useEndpoint({ key: 'providers', path: DATA_ROUTES.providers, parse: parseProviders });
  const tokens = useTokenList();
  const [refreshing, setRefreshing] = useState(false);

  const refreshAll = useCallback(
    () => Promise.all([refreshRuns(), status.refresh(), readiness.refresh(), providers.refresh(), tokens.refresh()]),
    [refreshRuns, status, readiness, providers, tokens],
  );
  usePolling(refreshAll);

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    try {
      await refreshAll();
    } finally {
      setRefreshing(false);
    }
  }, [refreshAll]);

  const combined = aggregateFreshness([status, readiness, providers, tokens]);
  const noRun = snapshot.selectedRunId === null;

  return (
    <Screen>
      <ViewportScrollView
        contentContainerStyle={{ padding: layout.gutter, gap: 12 }}
        refreshControl={<RefreshControl refreshing={refreshing} onRefresh={() => void onRefresh()} colors={[colors.cyan]} progressBackgroundColor={colors.panel} tintColor={colors.cyan} />}
      >
        <ScreenHeader title={es.home.title} />
        <RunBar freshness={combined.freshness} fetchedAt={combined.fetchedAt} />
        {noRun ? null : (
          <>
            <LatestTokenNucleus />
            <Panel title={es.home.pulse}>
              <EndpointBody data={status.data} error={status.error} onRetry={() => void status.refresh()}>
                {(data) => <PulsePanel status={data} runState={snapshot.runState} />}
              </EndpointBody>
            </Panel>
            {status.data?.isV1 ? (
              <Panel title={es.admission.certification} accent="amber">
                <ChipRow>
                  <Chip label={es.admission.scope} tone="cyan" />
                </ChipRow>
                <CertificationPanel status={status.data} />
              </Panel>
            ) : null}
            <Panel title={es.home.readiness} accent="amber">
              <EndpointBody data={readiness.data} error={readiness.error} onRetry={() => void readiness.refresh()}>
                {(data) => <ReadinessPanel readiness={data} />}
              </EndpointBody>
            </Panel>
            <Panel title={es.home.providers} accent="blue">
              <EndpointBody data={providers.data} error={providers.error} onRetry={() => void providers.refresh()}>
                {(data) => (
                  <>
                    <StatusMetric label={es.home.providers} status={data.status} />
                    {data.providers === null ? <MissingText /> : data.providers.length === 0 ? <AppText tone="muted">{es.home.noProviders}</AppText> : data.providers.map((p) => <ProviderRow key={p.name} provider={p} />)}
                    {data.queue ? (
                      <AppText variant="small" tone="muted">
                        {es.home.queue}: {es.home.queuePending} {formatNumber(data.queue.pending)} · {es.home.queueAttempts} {formatNumber(data.queue.attempts)}
                      </AppText>
                    ) : null}
                  </>
                )}
              </EndpointBody>
            </Panel>
          </>
        )}
      </ViewportScrollView>
    </Screen>
  );
}
