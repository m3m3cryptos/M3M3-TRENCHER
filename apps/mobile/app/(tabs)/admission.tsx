import { useRouter } from 'expo-router';
import React, { useCallback, useState } from 'react';
import { RefreshControl, View } from 'react-native';

import { DATA_ROUTES, LIMITS } from '../../src/api/types';
import { formatNumber } from '../../src/data/format';
import type { AdmissionProfileView, AdmissionsView, CycleProfileView, RegisterView } from '../../src/data/modelV1';
import { parseStatus } from '../../src/data/parsers';
import { parseAdmissionProfile, parseAdmissions, parseCycleProfile, parseRegister, parseReplayEvidence } from '../../src/data/parsersV1';
import { es } from '../../src/i18n/es';
import { useEndpoint, usePolling } from '../../src/state/dataHooks';
import { useRunContext, useRunSnapshot } from '../../src/state/RunProvider';
import { useTheme } from '../../src/theme/ThemeProvider';
import { layout } from '../../src/theme/tokens';
import { ScreenHeader } from '../../src/ui/BrandHeader';
import { AppText, Button, Chip, Panel, Screen } from '../../src/ui/components';
import { ViewportScrollView } from '../../src/ui/nucleus/viewport';
import { CertificationPanel } from '../../src/ui/Certification';
import { AdmissionCard, count } from '../../src/ui/v1';
import {
  aggregateFreshness,
  ChipRow,
  EndpointBody,
  Metric,
  MissingText,
  RunBar,
  StatusChip,
  StatusMetric,
} from '../../src/ui/data';

function ProfilePanel({ profile }: { profile: AdmissionProfileView }): React.JSX.Element {
  if (profile.status === 'UNAVAILABLE') return <AppText tone="muted">{es.admission.profileUnavailable}</AppText>;
  return (
    <>
      <StatusMetric label={es.admission.profileId} status={profile.status} />
      <Metric label={es.admission.profileId} value={profile.id} />
      <Metric label={es.admission.profileDigest} value={profile.digest} />
      {profile.digestVerified === true ? (
        <Chip label={es.admission.digestOk} tone="green" />
      ) : profile.digestVerified === false ? (
        <Chip label={es.admission.digestBad} tone="red" />
      ) : (
        <Chip label={es.admission.digestUnknown} tone="muted" />
      )}
      <Metric label={es.admission.staleMax} value={profile.staleMaxAgeSeconds === null ? null : `${formatNumber(profile.staleMaxAgeSeconds)} s`} />
      <Metric label={es.admission.curvePolicy} value={profile.launchCurvePolicy} />
      <AppText variant="label" tone="muted">
        {es.admission.filters}
      </AppText>
      {profile.filters === null ? (
        <MissingText />
      ) : (
        profile.filters.map((rule) => (
          <AppText key={rule.field} variant="small" tone="muted">
            {es.admission.filterRule(rule.field, rule.min === null ? '—' : formatNumber(rule.min, 2), rule.max === null ? '—' : formatNumber(rule.max, 2))}
            {rule.enabled === false ? ' (off)' : ''}
          </AppText>
        ))
      )}
    </>
  );
}

function FunnelPanel({ register }: { register: RegisterView }): React.JSX.Element {
  const f = register.solana;
  if (f === null) return <MissingText />;
  return (
    <>
      {register.status !== 'COMPLETE' ? (
        <AppText variant="small" tone="amber">
          {es.admission.registerIncomplete}
        </AppText>
      ) : null}
      <StatusMetric label={es.admission.funnel} status={register.status} />
      <Metric label={es.admission.discovered} value={count(f.uniqueDiscovered)} />
      <Metric label={es.admission.candidates} value={count(f.uniqueCandidates)} />
      <Metric label={es.admission.admitted} value={count(f.uniqueAdmitted)} />
      <Metric label={`${es.admission.funnelEvents}: ${es.admission.admitted}`} value={count(f.admittedEvents)} />
      <Metric label={es.admission.dropped} value={count(register.droppedWrites)} />
      <AppText variant="label" tone="muted">
        {es.admission.filtered}
      </AppText>
      {f.discardedByPrimaryReason === null ? (
        <MissingText />
      ) : f.discardedByPrimaryReason.length === 0 ? (
        <AppText variant="small" tone="muted">
          {es.data.none}
        </AppText>
      ) : (
        f.discardedByPrimaryReason.map((r) => <Metric key={r.reason} label={r.reason} value={formatNumber(r.count)} />)
      )}
      <AppText variant="small" tone="faint">
        {es.admission.filteredNote}
      </AppText>
      <AppText variant="label" tone="muted">
        {es.admission.admittedByState}
      </AppText>
      {f.admittedByState === null ? <MissingText /> : f.admittedByState.map((r) => <Metric key={r.reason} label={r.reason} value={formatNumber(r.count)} />)}
    </>
  );
}

function CyclePanel({ cycle }: { cycle: CycleProfileView }): React.JSX.Element {
  const c = cycle.cycle;
  return (
    <>
      <StatusMetric label={es.admission.cycle} status={cycle.status} />
      {c === null ? (
        <MissingText />
      ) : (
        <>
          <Metric label={es.admission.cycleOutcome} value={c.outcome} />
          <Metric label={es.admission.cycleDuration} value={c.durationSeconds === null ? null : `${formatNumber(c.durationSeconds, 1)} s`} />
          {c.stages?.map((s) => <Metric key={s.name} label={s.name} value={s.seconds === null ? null : `${formatNumber(s.seconds, 2)} s`} />)}
        </>
      )}
    </>
  );
}

function AdmittedList({ data, offset, onPage }: { data: AdmissionsView; offset: number; onPage: (offset: number) => void }): React.JSX.Element {
  const router = useRouter();
  const open = useCallback((id: string) => router.push({ pathname: '/token/[id]', params: { id } }), [router]);
  const limit = LIMITS.admissions.default;
  if (data.rows === null) return <MissingText />;
  return (
    <>
      <ChipRow>
        <StatusChip status={data.status} />
        <Chip label={`${es.admission.page} ${offset + 1}-${offset + data.rows.length}`} tone="muted" />
      </ChipRow>
      {data.rows.length === 0 ? <AppText tone="muted">{es.admission.emptyList}</AppText> : data.rows.map((row) => <AdmissionCard key={row.address} row={row} onOpen={open} />)}
      <View style={{ flexDirection: 'row', gap: 8 }}>
        {offset > 0 ? <Button label={es.admission.previous} kind="secondary" onPress={() => onPage(Math.max(0, offset - limit))} /> : null}
        {data.hasMore === true ? <Button label={es.admission.more} kind="secondary" onPress={() => onPage(offset + limit)} /> : null}
      </View>
    </>
  );
}

export default function AdmissionScreen(): React.JSX.Element {
  const router = useRouter();
  const { colors } = useTheme();
  const { refreshRuns } = useRunContext();
  const snapshot = useRunSnapshot();
  const [offset, setOffset] = useState(0);
  const status = useEndpoint({ key: 'status', path: DATA_ROUTES.status, parse: parseStatus });
  const v1 = status.data?.isV1 === true;
  // V1 routes answer 404 V1_ONLY for a legacy run: they are only requested once the status says the run is V1.
  const admissions = useEndpoint({
    key: `admissions:${offset}`,
    path: DATA_ROUTES.admissions,
    query: { limit: LIMITS.admissions.default, offset },
    parse: parseAdmissions,
    enabled: v1,
  });
  const register = useEndpoint({ key: 'candidate-register', path: DATA_ROUTES.candidateRegister, parse: parseRegister, enabled: v1 });
  const profile = useEndpoint({ key: 'admission-profile', path: DATA_ROUTES.admissionProfile, parse: parseAdmissionProfile, enabled: v1 });
  const cycle = useEndpoint({ key: 'cycle-profile', path: DATA_ROUTES.cycleProfile, parse: parseCycleProfile, enabled: v1 });
  // Older servers lack this route: the panel then shows the offline replay and certification as unavailable.
  const replay = useEndpoint({ key: 'replay-evidence', path: DATA_ROUTES.replayEvidence, parse: parseReplayEvidence, enabled: v1 });
  const [refreshing, setRefreshing] = useState(false);

  const refreshAll = useCallback(
    () => Promise.all([refreshRuns(), status.refresh(), ...(v1 ? [admissions.refresh(), register.refresh(), profile.refresh(), cycle.refresh(), replay.refresh()] : [])]),
    [refreshRuns, status, v1, admissions, register, profile, cycle, replay],
  );
  usePolling(refreshAll);
  const combined = aggregateFreshness(v1 ? [status, admissions, register] : [status]);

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
        <ScreenHeader title={es.admission.title} />
        <RunBar freshness={combined.freshness} fetchedAt={combined.fetchedAt} />
        {snapshot.selectedRunId === null ? null : (
          <EndpointBody data={status.data} error={status.error} onRetry={() => void status.refresh()}>
            {(s) =>
              !s.isV1 ? (
                <Panel title={es.admission.title}>
                  <AppText tone="muted">{es.admission.v1Only}</AppText>
                </Panel>
              ) : (
                <>
                  <Chip label={es.admission.scope} tone="cyan" />
                  <Panel title={es.admission.certification} accent="amber">
                    <CertificationPanel status={s} replay={replay.data ?? null} />
                  </Panel>
                  <Panel title={es.admission.profile} accent="violet">
                    <EndpointBody data={profile.data} error={profile.error} onRetry={() => void profile.refresh()}>
                      {(p) => <ProfilePanel profile={p} />}
                    </EndpointBody>
                  </Panel>
                  <Panel title={es.admission.funnel} accent="blue">
                    <EndpointBody data={register.data} error={register.error} onRetry={() => void register.refresh()}>
                      {(r) => <FunnelPanel register={r} />}
                    </EndpointBody>
                  </Panel>
                  <Panel title={es.admission.list} accent="green">
                    <EndpointBody data={admissions.data} error={admissions.error} onRetry={() => void admissions.refresh()}>
                      {(a) => <AdmittedList data={a} offset={offset} onPage={setOffset} />}
                    </EndpointBody>
                  </Panel>
                  <Button label={es.admission.openResults} kind="secondary" onPress={() => router.push('/results')} />
                  <Panel title={es.admission.cycle} accent="muted">
                    <EndpointBody data={cycle.data} error={cycle.error} onRetry={() => void cycle.refresh()}>
                      {(c) => <CyclePanel cycle={c} />}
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
