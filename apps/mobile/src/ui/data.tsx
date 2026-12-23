import React, { useState } from 'react';
import { FlatList, Modal, Pressable, View } from 'react-native';
import { useSafeAreaInsets } from 'react-native-safe-area-context';

import { errorMessage, es } from '../i18n/es';
import type { ApiErrorCode } from '../api/errors';
import { combineFreshness, type Freshness } from '../data/freshness';
import { formatSmartTime, formatRatioPct, MISSING } from '../data/format';
import { runChainTag, runSummaryLine, type RunChainTag } from '../data/runLabels';
import { looksLikeHash } from '../data/provenance';
import { describeStatus } from '../data/status';
import { useRunContext, useRunSnapshot } from '../state/RunProvider';
import { useReducedMotion, useTheme } from '../theme/ThemeProvider';
import { layout, type TokenName } from '../theme/tokens';
import { AppText, Button, Chip, Panel, Row } from './components';

/** Status chip: colour + glyph + the literal status text (MISSING / PARTIAL / ... are never colour-only). */
export function StatusChip({
  status,
  prefix,
}: {
  status: unknown;
  /** Spoken before the description, e.g. "Decisión". */
  prefix?: string;
}): React.JSX.Element {
  const { colors } = useTheme();
  const info = describeStatus(status);
  const spoken = `${prefix ? `${prefix}: ` : ''}${info.label}, ${info.description}${info.raw ? `, ${es.data.rawLabel} ${info.raw}` : ''}`;
  return (
    <View
      accessible
      accessibilityLabel={spoken}
      style={{
        flexDirection: 'row',
        alignItems: 'center',
        gap: 4,
        alignSelf: 'flex-start',
        borderWidth: 1,
        borderRadius: 3,
        paddingHorizontal: 8,
        paddingVertical: 4,
        borderColor: colors[info.tone],
        backgroundColor: colors.panel2,
        borderStyle: info.isDataGap ? 'dashed' : 'solid',
      }}
    >
      <AppText variant="small" tone={info.tone} importantForAccessibility="no">
        {info.cue}
      </AppText>
      <AppText variant="small" tone={info.tone} importantForAccessibility="no">
        {info.label}
        {info.raw ? ` · ${info.raw}` : ''}
      </AppText>
    </View>
  );
}

/** A literal MISSING marker for absent values (never blank, never 0). */
export function MissingText(): React.JSX.Element {
  return <StatusChip status={null} />;
}

export function ValueText({ value, tone = 'text' }: { value: string | null; tone?: TokenName }): React.JSX.Element {
  return value === null || value === MISSING ? <MissingText /> : <AppText tone={tone}>{value}</AppText>;
}

/** label: value row; a value of null or "MISSING" renders the MISSING chip. */
export function Metric({
  label,
  value,
  tone,
  fullKey,
}: {
  label: string;
  value: string | null;
  tone?: TokenName;
  /** Full technical key; shown on long-press and read as the accessibility hint. */
  fullKey?: string;
}): React.JSX.Element {
  const missing = value === null || value === MISSING;
  const [showKey, setShowKey] = useState(false);
  const row = (
    <Row
      label={label}
      value={missing ? undefined : value}
      valueNode={missing ? <MissingText /> : undefined}
      valueLength={missing ? MISSING.length + 2 : undefined}
      spokenValue={missing ? 'MISSING, dato faltante' : undefined}
      tone={tone}
      hash={!missing && looksLikeHash(value)}
      accessibilityHint={fullKey ? `${es.data.fullKeyHint}: ${fullKey}` : undefined}
      onLongPress={fullKey ? () => setShowKey((v) => !v) : undefined}
    />
  );
  if (!fullKey) return row;
  return (
    <View>
      {row}
      {showKey ? (
        <AppText variant="small" tone="faint" selectable>
          {fullKey}
        </AppText>
      ) : null}
    </View>
  );
}

function spokenStatus(status: unknown): string {
  const info = describeStatus(status);
  return `${info.label}, ${info.description}`;
}

/** label + status chip row. */
export function StatusMetric({ label, status }: { label: string; status: unknown }): React.JSX.Element {
  return <Row label={label} valueNode={<StatusChip status={status} prefix={label} />} valueLength={14} spokenValue={spokenStatus(status)} />;
}

export function ChipRow({ children }: { children: React.ReactNode }): React.JSX.Element {
  return <View style={{ flexDirection: 'row', flexWrap: 'wrap', gap: 6 }}>{children}</View>;
}

/** Reason codes etc. as plain chips (text carries the meaning). */
export function CodeChips({ codes, empty }: { codes: string[] | null; empty: string }): React.JSX.Element {
  const { colors } = useTheme();
  if (codes === null) return <MissingText />;
  if (codes.length === 0) {
    return (
      <AppText variant="small" tone="muted">
        {empty}
      </AppText>
    );
  }
  return (
    <ChipRow>
      {codes.map((code, index) => (
        <View
          key={`${code}-${index}`}
          accessible
          accessibilityLabel={code}
          style={{ borderWidth: 1, borderColor: colors.lineBright, borderRadius: 3, paddingHorizontal: 8, paddingVertical: 4, backgroundColor: colors.panel2 }}
        >
          <AppText variant="small" tone="cyan">
            {code}
          </AppText>
        </View>
      ))}
    </ChipRow>
  );
}

export function RatioBar({ ratio, label }: { ratio: number | null; label: string }): React.JSX.Element {
  const { colors } = useTheme();
  const text = formatRatioPct(ratio);
  const clamped = ratio === null ? 0 : Math.max(0, Math.min(1, ratio));
  return (
    <View accessible accessibilityLabel={`${label}: ${text}`} style={{ gap: 4 }}>
      <View style={{ flexDirection: 'row', justifyContent: 'space-between' }} importantForAccessibility="no-hide-descendants">
        <AppText variant="small" tone="muted">
          {label}
        </AppText>
        <AppText variant="small" tone={ratio === null ? 'red' : 'text'}>
          {ratio === null ? `∅ ${MISSING}` : text}
        </AppText>
      </View>
      <View style={{ height: 6, backgroundColor: colors.panel3, borderRadius: 3, overflow: 'hidden' }} importantForAccessibility="no-hide-descendants">
        <View style={{ width: `${clamped * 100}%`, height: 6, backgroundColor: ratio === null ? colors.faint : colors.cyan }} />
      </View>
    </View>
  );
}

// ---- freshness ---------------------------------------------------------------------------------

export function FreshnessLine({ freshness, fetchedAt }: { freshness: Freshness; fetchedAt: number | null }): React.JSX.Element {
  const marker = freshness === 'OFFLINE' ? es.data.offlineMarker : freshness === 'STALE' ? es.data.staleMarker : null;
  const time = fetchedAt === null ? es.data.noDataYet : `${es.data.lastData} ${formatSmartTime(fetchedAt)}`;
  return (
    <View
      accessibilityLiveRegion="polite"
      accessible
      accessibilityLabel={marker ? `${es.data.notCurrent}. ${marker}. ${time}` : time}
      style={{ flexDirection: 'row', alignItems: 'center', flexWrap: 'wrap', gap: 8, minHeight: 28 }}
    >
      {marker ? <StatusChip status={marker} /> : null}
      <AppText variant="small" tone={marker ? 'amber' : 'muted'} importantForAccessibility="no">
        {time}
        {marker ? ` · ${freshness === 'OFFLINE' ? es.data.offlineHint : es.data.staleHint}` : ''}
      </AppText>
    </View>
  );
}

export function aggregateFreshness(parts: { freshness: Freshness; fetchedAt: number | null }[]): {
  freshness: Freshness;
  fetchedAt: number | null;
} {
  const times = parts.map((p) => p.fetchedAt).filter((t): t is number => t !== null);
  return { freshness: combineFreshness(parts.map((p) => p.freshness)), fetchedAt: times.length ? Math.min(...times) : null };
}

// ---- states ------------------------------------------------------------------------------------

export function LoadingBlock({ label = es.data.loading }: { label?: string }): React.JSX.Element {
  return (
    <AppText tone="muted" accessibilityLiveRegion="polite">
      {label}
    </AppText>
  );
}

export function ErrorBlock({ code, onRetry }: { code: ApiErrorCode; onRetry: () => void }): React.JSX.Element {
  return (
    <View style={{ gap: 8 }}>
      <AppText tone="red" accessibilityRole="alert">
        {errorMessage(code)}
      </AppText>
      <Button label={es.data.retry} kind="secondary" onPress={onRetry} />
    </View>
  );
}

/** Loading / error / data switch for one endpoint inside a panel. */
export function EndpointBody<T>({
  data,
  error,
  onRetry,
  children,
}: {
  data: T | null;
  error: ApiErrorCode | null;
  onRetry: () => void;
  children: (data: T) => React.ReactNode;
}): React.JSX.Element {
  if (data !== null) return <>{children(data)}</>;
  if (error !== null) return <ErrorBlock code={error} onRetry={onRetry} />;
  return <LoadingBlock />;
}

export function Collapsible({
  title,
  children,
  initiallyOpen = false,
}: {
  title: string;
  children: React.ReactNode;
  initiallyOpen?: boolean;
}): React.JSX.Element {
  const { colors } = useTheme();
  const [open, setOpen] = useState(initiallyOpen);
  return (
    <View style={{ borderWidth: 1, borderColor: colors.line, borderRadius: layout.radius, backgroundColor: colors.panel, overflow: 'hidden' }}>
      <Pressable
        accessibilityRole="button"
        accessibilityLabel={title}
        accessibilityState={{ expanded: open }}
        onPress={() => setOpen((v) => !v)}
        style={{ minHeight: layout.minTouch, flexDirection: 'row', alignItems: 'center', justifyContent: 'space-between', paddingHorizontal: 12, backgroundColor: colors.panel2 }}
      >
        <AppText variant="heading" importantForAccessibility="no">
          {title}
        </AppText>
        <AppText tone="cyan" importantForAccessibility="no">
          {open ? '▲' : '▼'}
        </AppText>
      </Pressable>
      {open ? <View style={{ padding: 12, gap: 10 }}>{children}</View> : null}
    </View>
  );
}

// ---- run context bar ---------------------------------------------------------------------------

function chainText(tag: RunChainTag | null): string {
  return tag === null ? '' : `, ${es.runs.chain[tag]}`;
}

function ChainChip({ tag }: { tag: RunChainTag | null }): React.JSX.Element | null {
  if (tag === null) return null;
  return <Chip label={es.runs.chain[tag]} tone={tag === 'main' ? 'muted' : 'violet'} />;
}

export function RunBar({ freshness, fetchedAt }: { freshness: Freshness; fetchedAt: number | null }): React.JSX.Element {
  const { colors } = useTheme();
  const snapshot = useRunSnapshot();
  const { refreshRuns } = useRunContext();
  const [open, setOpen] = useState(false);
  const state = snapshot.runState ?? 'UNKNOWN';
  const tag = snapshot.selectedRunId === null ? null : runChainTag(snapshot.selectedRunId, snapshot.runs.map((r) => r.runId));

  let body: React.ReactNode;
  if (snapshot.selectedRunId === null) {
    body = !snapshot.runsLoaded ? (
      snapshot.runsError ? (
        <ErrorBlock code={snapshot.runsError} onRetry={() => void refreshRuns()} />
      ) : (
        <LoadingBlock label={es.runs.loading} />
      )
    ) : (
      <AppText tone="muted">{snapshot.runs.length === 0 ? es.runs.none : es.runs.noneSelected}</AppText>
    );
  } else {
    body = (
      <Pressable
        accessibilityRole="button"
        accessibilityLabel={`${es.runs.run} ${snapshot.selectedRunId}${chainText(tag)}, ${es.runs.states[state]}. ${es.runs.change}`}
        accessibilityHint={es.runs.changeHint}
        onPress={() => setOpen(true)}
        style={{ minHeight: layout.minTouch, paddingVertical: 6, gap: 4 }}
      >
        <View style={{ flexDirection: 'row', alignItems: 'center', flexWrap: 'wrap', gap: 8 }} importantForAccessibility="no-hide-descendants">
          <StatusChip status={state} prefix={es.runs.run} />
          <ChainChip tag={tag} />
          <View style={{ flex: 1 }} />
          <AppText variant="small" tone="cyan">
            {es.runs.change} ▾
          </AppText>
        </View>
        <AppText numberOfLines={2} ellipsizeMode="tail" importantForAccessibility="no">
          {snapshot.selectedRunId}
        </AppText>
      </Pressable>
    );
  }

  return (
    <View style={{ borderWidth: 1, borderColor: colors.line, borderRadius: layout.radius, backgroundColor: colors.panel, paddingHorizontal: 12, paddingVertical: 4, gap: 2 }}>
      {body}
      {snapshot.selectedRunId !== null ? <FreshnessLine freshness={freshness} fetchedAt={fetchedAt} /> : null}
      <RunSelector visible={open} onClose={() => setOpen(false)} />
    </View>
  );
}

function RunSelector({ visible, onClose }: { visible: boolean; onClose: () => void }): React.JSX.Element {
  const { colors } = useTheme();
  const insets = useSafeAreaInsets();
  const reduceMotion = useReducedMotion();
  const snapshot = useRunSnapshot();
  const { store, refreshRuns } = useRunContext();
  const allIds = snapshot.runs.map((r) => r.runId);
  return (
    <Modal
      visible={visible}
      transparent
      animationType={reduceMotion ? 'none' : 'slide'}
      onRequestClose={onClose}
      statusBarTranslucent
      onShow={() => void refreshRuns()}
    >
      <View style={{ flex: 1, justifyContent: 'flex-end', backgroundColor: '#00000099' }}>
        <Pressable accessibilityRole="button" accessibilityLabel={es.runs.close} style={{ flex: 1 }} onPress={onClose} />
        <View
          accessibilityViewIsModal
          style={{
            maxHeight: '75%',
            backgroundColor: colors.panel,
            borderTopWidth: 1,
            borderColor: colors.lineBright,
            paddingBottom: insets.bottom + 8,
          }}
        >
          <View style={{ flexDirection: 'row', alignItems: 'center', justifyContent: 'space-between', paddingHorizontal: layout.gutter, minHeight: layout.minTouch }}>
            <AppText variant="heading" accessibilityRole="header">
              {es.runs.selectTitle}
            </AppText>
            <Pressable accessibilityRole="button" accessibilityLabel={es.runs.close} onPress={onClose} style={{ minHeight: layout.minTouch, minWidth: layout.minTouch, alignItems: 'center', justifyContent: 'center' }}>
              <AppText tone="cyan">{es.runs.close}</AppText>
            </Pressable>
          </View>
          {snapshot.runsError ? (
            <View style={{ paddingHorizontal: layout.gutter }}>
              <AppText variant="small" tone="amber">
                {es.runs.error} {errorMessage(snapshot.runsError)}
              </AppText>
            </View>
          ) : null}
          <FlatList
            data={snapshot.runs}
            keyExtractor={(run) => run.runId}
            contentContainerStyle={{ paddingHorizontal: layout.gutter, gap: 8, paddingVertical: 8 }}
            ListEmptyComponent={<AppText tone="muted">{es.runs.none}</AppText>}
            renderItem={({ item }) => {
              const selected = item.runId === snapshot.selectedRunId;
              const preferred = item.runId === snapshot.serverPreferredRunId;
              const itemTag = runChainTag(item.runId, allIds);
              const summary = runSummaryLine(item, { lastActivity: es.runs.lastActivity, decisions: es.runs.decisions });
              return (
                <Pressable
                  accessibilityRole="radio"
                  accessibilityState={{ selected }}
                  accessibilityLabel={`${item.runId}${chainText(itemTag)}, ${es.runs.states[item.state]}${preferred ? `, ${es.runs.serverDefault}` : ''}`}
                  onPress={() => {
                    store.select(item.runId);
                    onClose();
                  }}
                  style={{
                    minHeight: layout.minTouch,
                    padding: 10,
                    gap: 6,
                    borderWidth: 1,
                    borderRadius: layout.radius,
                    borderColor: selected ? colors.cyan : colors.line,
                    backgroundColor: selected ? colors.panel3 : colors.panel2,
                  }}
                >
                  <View style={{ flexDirection: 'row', flexWrap: 'wrap', gap: 8, alignItems: 'center' }} importantForAccessibility="no-hide-descendants">
                    <StatusChip status={item.state} />
                    <ChainChip tag={itemTag} />
                    {preferred ? (
                      <AppText variant="small" tone="muted">
                        {es.runs.serverDefault}
                      </AppText>
                    ) : null}
                    {selected ? (
                      <AppText variant="small" tone="cyan">
                        ✓ {es.runs.selected}
                      </AppText>
                    ) : null}
                  </View>
                  <AppText numberOfLines={2} ellipsizeMode="tail" importantForAccessibility="no">
                    {item.runId}
                  </AppText>
                  {summary === null ? null : (
                    <AppText variant="small" tone="muted" importantForAccessibility="no">
                      {summary}
                    </AppText>
                  )}
                </Pressable>
              );
            }}
          />
        </View>
      </View>
    </Modal>
  );
}

export { Panel };
