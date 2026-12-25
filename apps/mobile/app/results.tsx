import { useRouter } from 'expo-router';
import React, { useCallback, useState } from 'react';
import { RefreshControl, View } from 'react-native';

import { DATA_ROUTES } from '../src/api/types';
import { coverageLines, rowIsReliable, type CoverageLine } from '../src/data/coverage';
import { formatDateTime, formatNumber, formatRatioPct, MISSING } from '../src/data/format';
import type { CoverageRowView, OutcomeReferenceView, ReasonCount, ReferenceCoverageView } from '../src/data/modelV1';
import { parseStatus } from '../src/data/parsers';
import { parseOutcomeReference, parseReferenceCoverage } from '../src/data/parsersV1';
import { es } from '../src/i18n/es';
import { useEndpoint, usePolling } from '../src/state/dataHooks';
import { useRunContext, useRunSnapshot } from '../src/state/RunProvider';
import { useTheme } from '../src/theme/ThemeProvider';
import { layout } from '../src/theme/tokens';
import { ScreenHeader } from '../src/ui/BrandHeader';
import { AppText, Button, Chip, Panel, Screen } from '../src/ui/components';
import { ViewportScrollView } from '../src/ui/nucleus/viewport';
import { aggregateFreshness, CodeChips, Collapsible, EndpointBody, Metric, MissingText, RunBar, StatusMetric } from '../src/ui/data';
import { count } from '../src/ui/v1';

function Reasons({ title, list }: { title: string; list: ReasonCount[] | null }): React.JSX.Element | null {
  if (list === null || list.length === 0) return null;
  return (
    <>
      <AppText variant="label" tone="muted">
        {title}
      </AppText>
      {list.map((r) => (
        <Metric key={r.reason} label={r.reason} value={formatNumber(r.count)} />
      ))}
    </>
  );
}

function MetricBlock({
  line,
  pairs,
  losses,
  alternatives,
}: {
  line: CoverageLine;
  pairs: number | null;
  losses: number | null;
  alternatives: number | null;
}): React.JSX.Element {
  const label = es.results.metrics[line.key];
  const fraction = line.fraction === null ? null : formatRatioPct(line.fraction);
  return (
    <View style={{ gap: 2 }}>
      <AppText variant="heading">{label}</AppText>
      <AppText variant="small" tone="faint">
        {es.results.metricHelp[line.key]}
      </AppText>
      <Metric
        label={`${es.results.covered} ${es.results.ofMatured} ${line.denominator === null ? '—' : formatNumber(line.denominator)}`}
        value={line.covered === null ? null : `${formatNumber(line.covered)}${fraction ? ` · ${fraction}` : ''}`}
      />
      <Metric label={es.results.unknown} value={count(line.unknown)} />
      {line.key === 'economic' ? (
        <>
          <Metric label={es.results.pairs} value={count(pairs)} />
          <Metric label={es.results.losses} value={count(losses)} />
          <Metric label={es.results.alternatives} value={count(alternatives)} />
        </>
      ) : null}
    </View>
  );
}

/** Published values of an unreliable row: plain counts, no percentages, under a closed "Diagnóstico" section. */
function Diagnostics({ row }: { row: CoverageRowView }): React.JSX.Element {
  return (
    <Collapsible title={es.results.diagnostics}>
      <AppText variant="small" tone="amber">
        {es.results.diagnosticsNote}
      </AppText>
      <Metric label={es.results.origins} value={count(row.origins)} />
      <Metric label={es.results.matured} value={count(row.matured)} />
      <Metric label={es.results.notMatured} value={count(row.notMatured)} />
      {coverageLines(row).map((line) => (
        <Metric
          key={line.key}
          label={es.results.metrics[line.key]}
          value={`${es.results.covered} ${line.covered === null ? MISSING : formatNumber(line.covered)} · ${es.results.unknown} ${line.unknown === null ? MISSING : formatNumber(line.unknown)}`}
        />
      ))}
      <Metric label={es.results.pairs} value={count(row.measuredReturnPairs)} />
      <Metric label={es.results.losses} value={count(row.knownRiskOutcomes)} />
      <Metric label={es.results.alternatives} value={count(row.knownNonLossOutcomes)} />
      <Reasons title={`${es.results.reasons}: ${es.results.exitReasons}`} list={row.exitReasons} />
      <Reasons title={`${es.results.reasons}: ${es.results.entryReasons}`} list={row.entryReasons} />
      <Reasons title={`${es.results.reasons}: ${es.results.economicReasons}`} list={row.economicReasons} />
    </Collapsible>
  );
}

function CoverageRow({ row }: { row: CoverageRowView }): React.JSX.Element {
  const title = `${es.results.cohort} ${row.cohort} · ${es.results.horizon} ${row.horizonMinutes === null ? '—' : `${formatNumber(row.horizonMinutes)} ${es.results.minutes}`}`;
  if (!rowIsReliable(row)) {
    return (
      <View style={{ gap: 8, paddingVertical: 6 }}>
        <AppText variant="heading">{title}</AppText>
        <AppText variant="small" tone="amber">
          {es.results.invalidRow}
        </AppText>
        <CodeChips codes={row.invalidReasons.length > 0 ? row.invalidReasons : [es.results.inconsistent]} empty={MISSING} />
        <Diagnostics row={row} />
      </View>
    );
  }
  return (
    <View style={{ gap: 8, paddingVertical: 6 }}>
      <AppText variant="heading">{title}</AppText>
      <Metric label={es.results.origins} value={count(row.origins)} />
      <Metric label={es.results.matured} value={count(row.matured)} />
      <AppText variant="small" tone="faint">
        {es.results.maturedHelp}
      </AppText>
      <Metric label={es.results.notMatured} value={count(row.notMatured)} />
      {row.matured === 0 ? (
        <AppText variant="small" tone="muted">
          {es.results.noDenominator}
        </AppText>
      ) : (
        coverageLines(row).map((line) => (
          <MetricBlock
            key={line.key}
            line={line}
            pairs={row.measuredReturnPairs}
            losses={row.knownRiskOutcomes}
            alternatives={row.knownNonLossOutcomes}
          />
        ))
      )}
      <Reasons title={`${es.results.reasons}: ${es.results.exitReasons}`} list={row.exitReasons} />
      <Reasons title={`${es.results.reasons}: ${es.results.entryReasons}`} list={row.entryReasons} />
      <Reasons title={`${es.results.reasons}: ${es.results.economicReasons}`} list={row.economicReasons} />
    </View>
  );
}

function CoveragePanel({ view }: { view: ReferenceCoverageView }): React.JSX.Element {
  if (view.status === 'UNAVAILABLE') return <AppText tone="muted">{es.results.unavailable}</AppText>;
  return (
    <>
      <StatusMetric label={es.results.title} status={view.status} />
      {view.status === 'INCOMPLETE' ? (
        <>
          <AppText variant="small" tone="amber">
            {es.results.incomplete}
          </AppText>
          <Metric label={es.admission.reasonCode} value={view.reason} />
        </>
      ) : null}
      <Metric label={es.results.cutoff} value={view.cutoff === null ? null : formatDateTime(view.cutoff)} />
      {view.invalidRows !== null && view.invalidRows > 0 ? (
        <AppText variant="small" tone="amber">
          {formatNumber(view.invalidRows)} {es.results.invalidRows}
        </AppText>
      ) : null}
      {view.rows === null ? <MissingText /> : view.rows.map((row) => <CoverageRow key={`${row.cohort}-${row.horizonMinutes}`} row={row} />)}
    </>
  );
}

function ReferencePanel({ view }: { view: OutcomeReferenceView }): React.JSX.Element {
  return (
    <>
      <StatusMetric label={es.results.reference} status={view.status} />
      <AppText variant="small" tone="faint">
        {es.results.referenceNote} {es.results.labelsNote}
      </AppText>
      {view.horizons === null ? (
        <MissingText />
      ) : (
        view.horizons.map((h) => (
          <View key={h.seconds} style={{ gap: 4 }}>
            <AppText variant="heading">
              {es.results.horizonSeconds} {formatNumber(h.seconds)} s
            </AppText>
            {h.cohorts.map((c) => (
              <View key={c.cohort} style={{ gap: 2 }}>
                <Chip label={c.cohort} tone="cyan" />
                <Metric label={es.results.eligible} value={count(c.eligible)} />
                <Metric label={es.results.evaluable} value={count(c.evaluable)} />
                <Reasons title={es.results.missingByCause} list={c.missingByCause} />
              </View>
            ))}
          </View>
        ))
      )}
    </>
  );
}

export default function ResultsScreen(): React.JSX.Element {
  const router = useRouter();
  const { colors } = useTheme();
  const { refreshRuns } = useRunContext();
  const snapshot = useRunSnapshot();
  const status = useEndpoint({ key: 'status', path: DATA_ROUTES.status, parse: parseStatus });
  const v1 = status.data?.isV1 === true;
  const coverage = useEndpoint({ key: 'reference-coverage', path: DATA_ROUTES.referenceCoverage, parse: parseReferenceCoverage, enabled: v1 });
  const reference = useEndpoint({ key: 'outcome-reference', path: DATA_ROUTES.outcomeReference, parse: parseOutcomeReference, enabled: v1 });
  const [refreshing, setRefreshing] = useState(false);
  const refreshAll = useCallback(
    () => Promise.all([refreshRuns(), status.refresh(), ...(v1 ? [coverage.refresh(), reference.refresh()] : [])]),
    [refreshRuns, status, v1, coverage, reference],
  );
  usePolling(refreshAll);
  const combined = aggregateFreshness(v1 ? [status, coverage, reference] : [status]);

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
        <ScreenHeader title={es.results.title} />
        <Button label={es.data.back} kind="secondary" onPress={() => router.back()} />
        <RunBar freshness={combined.freshness} fetchedAt={combined.fetchedAt} />
        {snapshot.selectedRunId === null ? null : (
          <EndpointBody data={status.data} error={status.error} onRetry={() => void status.refresh()}>
            {(s) =>
              !s.isV1 ? (
                <AppText tone="muted">{es.admission.v1Only}</AppText>
              ) : (
                <>
                  <Chip label={es.results.scope} tone="cyan" />
                  <AppText variant="small" tone="muted">
                    {es.results.note}
                  </AppText>
                  <Panel title={es.results.title} accent="green">
                    <EndpointBody data={coverage.data} error={coverage.error} onRetry={() => void coverage.refresh()}>
                      {(c) => <CoveragePanel view={c} />}
                    </EndpointBody>
                  </Panel>
                  <Panel title={es.results.reference} accent="blue">
                    <EndpointBody data={reference.data} error={reference.error} onRetry={() => void reference.refresh()}>
                      {(r) => <ReferencePanel view={r} />}
                    </EndpointBody>
                  </Panel>
                </>
              )
            }
          </EndpointBody>
        )}
      </ViewportScrollView>
    </Screen>
  );
}
