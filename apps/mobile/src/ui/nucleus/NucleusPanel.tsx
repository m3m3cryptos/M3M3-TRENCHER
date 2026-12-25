import { useIsFocused } from 'expo-router';
import { Orbit, Pause, Play } from 'lucide-react-native';
import React, { useMemo, useState } from 'react';
import { Pressable, useWindowDimensions, View } from 'react-native';

import { componentFreshness } from '../../data/components';
import { formatDateTime, formatRatioPct, MISSING } from '../../data/format';
import { describeStatus } from '../../data/status';
import { es } from '../../i18n/es';
import { useAppState } from '../../state/dataHooks';
import { usePreferences } from '../../state/PreferencesProvider';
import { useReducedMotion, useTheme } from '../../theme/ThemeProvider';
import { componentColorName, fontFamily, layout, type ColorTokens } from '../../theme/tokens';
import { avatarTone, coreLabel } from '../avatar';
import { AppText, Button, Chip } from '../components';
import { TokenAvatar } from '../TokenAvatar';
import { blockReason, shouldAnimate } from './animation';
import { hexToRgb, mixRgb, type Rgb } from './colors';
import type { PaintModel, PaintPalette } from './draw';
import { iconOfSignal } from './icons';
import { buildLinks } from './geometry';
import { CANVAS, fieldHeight, fieldWidthFor, NODE, nodeRects } from './layout';
import { NucleusCanvas } from './NucleusCanvas';
import { absentCoreSignals, defaultSelection, labelOfSignal, splitRing, statusText, type BeamTone, type SignalData, type SignalKey } from './signals';
import { useOnScreen } from './viewport';

export interface NucleusIdentity {
  id: string;
  symbol: string | null;
  name: string | null;
  chain: string | null;
  network: string | null;
  logoUrl: string | null;
}

/** A component's freshness: "not reported" for MISSING / none, a time for a timestamp, the state word otherwise. */
function freshnessText(value: string | null): string {
  const f = componentFreshness(value);
  return f.kind === 'unreported' ? es.nucleus.freshnessUnreported : f.kind === 'time' ? formatDateTime(f.at) : f.state;
}

function rgbOf(colors: ColorTokens, name: keyof ColorTokens): Rgb {
  return hexToRgb(colors[name]);
}

/** Mockup colours mapped to the web palette: mint/aqua/lavender/amber/slate -> cyan/blue/violet/amber/muted, "ice" -> text. */
export function buildPalette(colors: ColorTokens): PaintPalette {
  const panel3 = rgbOf(colors, 'panel3');
  const cyan = rgbOf(colors, 'cyan');
  return {
    cyan,
    blue: rgbOf(colors, 'blue'),
    violet: rgbOf(colors, 'violet'),
    amber: rgbOf(colors, 'amber'),
    muted: rgbOf(colors, 'muted'),
    text: rgbOf(colors, 'text'),
    sphere: [mixRgb(panel3, cyan, 0.25), mixRgb(panel3, cyan, 0.12), rgbOf(colors, 'panel2'), rgbOf(colors, 'panel'), mixRgb(panel3, rgbOf(colors, 'lineBright'), 0.7)],
  };
}

const ACCENT_TONES = ['cyan', 'blue', 'violet', 'green'] as const;

const BORDER_STYLE: Record<BeamTone, 'solid' | 'dashed' | 'dotted'> = { solid: 'solid', dashed: 'dashed', dotted: 'dotted' };

function toneColor(colors: ColorTokens, tone: BeamTone): string {
  return tone === 'solid' ? colors.cyan : tone === 'dashed' ? colors.amber : colors.muted;
}

function NodeButton({
  signal,
  rect,
  selected,
  onSelect,
}: {
  signal: SignalData;
  rect: { left: number; top: number; width: number; height: number };
  selected: boolean;
  onSelect: (key: SignalKey) => void;
}): React.JSX.Element {
  const { colors } = useTheme();
  const info = describeStatus(signal.status);
  const color = toneColor(colors, signal.tone);
  const identity = colors[componentColorName(signal.key)];
  const status = statusText(signal.status);
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={`${signal.label}, ${status}`}
      accessibilityState={{ selected }}
      onPress={() => onSelect(signal.key)}
      style={{ position: 'absolute', left: rect.left, top: rect.top, width: rect.width, height: rect.height, alignItems: 'center', gap: NODE.gap }}
    >
      <View
        importantForAccessibility="no-hide-descendants"
        style={{
          width: NODE.mark,
          height: NODE.mark,
          borderRadius: NODE.mark / 2,
          borderWidth: selected ? 2 : 1,
          borderStyle: BORDER_STYLE[signal.tone],
          borderColor: color,
          backgroundColor: colors.panel2,
          alignItems: 'center',
          justifyContent: 'center',
        }}
      >
        {React.createElement(iconOfSignal(signal.key), { size: 16, color: identity, strokeWidth: 1.8 })}
        <View
          style={{
            position: 'absolute',
            right: -6,
            top: -6,
            minWidth: 14,
            height: 14,
            borderRadius: 7,
            borderWidth: 1,
            borderColor: color,
            backgroundColor: colors.panel,
            alignItems: 'center',
            justifyContent: 'center',
          }}
        >
          <AppText allowFontScaling={false} style={{ fontSize: 8, lineHeight: 10, color }}>
            {info.cue}
          </AppText>
        </View>
      </View>
      <AppText
        importantForAccessibility="no"
        numberOfLines={1}
        maxFontSizeMultiplier={NODE.maxFontScale}
        style={{ fontSize: NODE.labelFont, lineHeight: NODE.labelFont * NODE.labelLineHeight, color: selected ? color : colors.text, fontFamily: selected ? fontFamily.bold : fontFamily.regular }}
      >
        {signal.label}
      </AppText>
    </Pressable>
  );
}

function SignalCard({ signal }: { signal: SignalData }): React.JSX.Element {
  const { colors } = useTheme();
  const info = describeStatus(signal.status);
  const color = toneColor(colors, signal.tone);
  const accent = colors[componentColorName(signal.key)];
  const detail = signal.detail;
  const status = statusText(signal.status);
  return (
    <View
      accessible
      accessibilityLabel={`${es.nucleus.signalDetail}: ${signal.label}, ${status}`}
      accessibilityLiveRegion="polite"
      style={{
        borderWidth: 1,
        borderLeftWidth: 3,
        borderColor: colors.line,
        borderLeftColor: accent,
        borderRadius: layout.radius,
        backgroundColor: colors.panel2,
        padding: 10,
        gap: 6,
      }}
    >
      <View style={{ flexDirection: 'row', justifyContent: 'space-between', alignItems: 'baseline', gap: 8 }} importantForAccessibility="no-hide-descendants">
        <AppText variant="heading" style={{ color: accent, flexShrink: 1 }}>
          {signal.label}
        </AppText>
        <AppText variant="small" style={{ color }}>
          {info.cue} {status}
        </AppText>
      </View>
      <View style={{ gap: 4 }} importantForAccessibility="no-hide-descendants">
        {detail === null ? (
          <AppText variant="small" tone="muted">
            {es.nucleus.listOnly}
          </AppText>
        ) : (
          <>
            <AppText variant="small" tone="muted">
              {es.nucleus.coverage}: {formatRatioPct(detail.coverage)} · {es.nucleus.freshness}: {freshnessText(detail.freshness)}
            </AppText>
            <AppText variant="small" tone="muted">
              {es.nucleus.provider}: {detail.provider ?? es.nucleus.noSource}
            </AppText>
            <AppText variant="small" tone="muted">
              {es.nucleus.reasons}: {detail.reasons && detail.reasons.length > 0 ? detail.reasons.slice(0, 4).join(' · ') + (detail.reasons.length > 4 ? ` · +${detail.reasons.length - 4}` : '') : es.nucleus.noReasons}
            </AppText>
          </>
        )}
      </View>
    </View>
  );
}

function Metric({ label, value, tone, cue }: { label: string; value: string; tone?: ColorTokens[keyof ColorTokens]; cue?: string }): React.JSX.Element {
  const { colors } = useTheme();
  return (
    <View accessible accessibilityLabel={`${label}: ${value}`} style={{ minWidth: 0, paddingHorizontal: 8, gap: 2 }}>
      <AppText variant="small" tone="muted" importantForAccessibility="no">
        {label}
      </AppText>
      <AppText variant="heading" numberOfLines={1} adjustsFontSizeToFit minimumFontScale={0.7} style={{ color: tone ?? colors.text }} importantForAccessibility="no">
        {cue ? `${cue} ` : ''}
        {value}
      </AppText>
    </View>
  );
}

function StatusMetric({ label, status }: { label: string; status: string | null }): React.JSX.Element {
  const { colors } = useTheme();
  const info = describeStatus(status);
  return (
    <View style={{ flex: 1, minWidth: 0 }}>
      <Metric label={label} value={statusText(status)} tone={colors[info.tone]} cue={info.cue} />
    </View>
  );
}

/**
 * The "decision nucleus": eight signals around a sphere that shows the token logo (or its symbol), animated beams and orbits,
 * the Decisión / Riesgo / Cobertura strip and the detail of the selected signal. Statuses are the real ones from the payload.
 */
export function NucleusPanel({
  heading,
  identity,
  signals,
  decision,
  risk,
  coverage,
  onOpen,
}: {
  heading: string;
  identity: NucleusIdentity;
  signals: readonly SignalData[];
  decision: string | null;
  risk: string | null;
  coverage: number | null;
  /** Shown as a button under the card (Inicio); the token detail itself passes nothing. */
  onOpen?: () => void;
}): React.JSX.Element {
  const { colors } = useTheme();
  const window = useWindowDimensions();
  const fontScale = window.fontScale || 1;
  const { animation, setAnimation } = usePreferences();
  const reducedMotion = useReducedMotion();
  const appState = useAppState();
  const focused = useIsFocused();
  const { ref, onLayout, onScreen } = useOnScreen();

  const conditions = { preferenceOn: animation, reducedMotion, appActive: appState === 'active', focused, onScreen };
  const running = shouldAnimate(conditions);
  const reason = blockReason(conditions);

  const [measured, setMeasured] = useState<number | null>(null);
  const width = measured ?? fieldWidthFor(window.width);
  const { ring, overflow } = useMemo(() => splitRing(signals), [signals]);
  const ringKeys = useMemo(() => ring.map((s) => s.key), [ring]);
  const absent = useMemo(() => absentCoreSignals(signals), [signals]);
  const height = fieldHeight(width, fontScale, ringKeys);
  const rects = useMemo(() => nodeRects(width, fontScale, ringKeys), [width, fontScale, ringKeys]);
  const links = useMemo(() => buildLinks(ringKeys), [ringKeys]);

  const [picked, setPicked] = useState<{ id: string; key: SignalKey } | null>(null);
  const selected: SignalKey = picked !== null && picked.id === identity.id ? picked.key : defaultSelection(signals);
  const byKey = useMemo(() => new Map(signals.map((s) => [s.key, s])), [signals]);
  const selectedSignal = byKey.get(selected) ?? (signals[0] as SignalData);

  const palette = useMemo(() => buildPalette(colors), [colors]);
  const accentTone = avatarTone(identity.symbol, identity.name);
  const accent = hexToRgb(colors[(ACCENT_TONES as readonly string[]).includes(accentTone) ? accentTone : 'cyan']);
  const model: PaintModel = useMemo(
    () => ({ palette, accent, animating: running, nodes: ringKeys.map((key) => ({ tone: byKey.get(key)?.tone ?? 'dotted', selected: key === selected })), links }),
    [palette, accent, running, byKey, selected, ringKeys, links],
  );

  const title = coreLabel(identity.symbol, identity.name);
  const chain = identity.chain ? `${identity.chain}${identity.network ? `/${identity.network}` : ''}` : null;
  const scale = width / CANVAS.width;
  const logoSize = Math.round(62 * scale);
  const coverageRatio = coverage === null ? 0 : Math.max(0, Math.min(1, coverage));

  const toggleLabel = running ? es.nucleus.pause : es.nucleus.resume;
  const toggleDisabled = reducedMotion;

  return (
    <View
      ref={ref}
      onLayout={onLayout}
      style={{ borderWidth: 1, borderColor: colors.line, borderRadius: layout.radius, backgroundColor: colors.panel, overflow: 'hidden' }}
    >
      <View style={{ position: 'absolute', left: 0, top: 0, width: 28, height: 2, backgroundColor: colors.cyan, zIndex: 1 }} />
      <View style={{ paddingHorizontal: 12, paddingTop: 12, gap: 6 }}>
        <AppText variant="label" tone="muted" accessibilityRole="header">
          {heading}
        </AppText>
        <View style={{ flexDirection: 'row', alignItems: 'center', gap: 10 }}>
          <TokenAvatar symbol={identity.symbol} name={identity.name} logoUrl={identity.logoUrl} size={36} round />
          <View style={{ flex: 1, minWidth: 0 }}>
            <AppText variant="title" numberOfLines={1} adjustsFontSizeToFit minimumFontScale={0.6} accessibilityRole="header">
              {title}
            </AppText>
            {identity.symbol && identity.name ? (
              <AppText variant="small" tone="muted" numberOfLines={1}>
                {identity.name}
              </AppText>
            ) : null}
          </View>
          {chain ? <Chip label={chain} /> : null}
        </View>
      </View>

      <View style={{ flexDirection: 'row', alignItems: 'center', justifyContent: 'space-between', gap: 8, paddingLeft: 12, paddingRight: 4, minHeight: layout.minTouch }}>
        <View style={{ flexDirection: 'row', alignItems: 'center', gap: 6, flexShrink: 1 }}>
          <Orbit size={14} color={colors.cyan} />
          <AppText variant="small" tone="muted">
            {es.nucleus.panel}
          </AppText>
        </View>
        <Pressable
          accessibilityRole="button"
          accessibilityLabel={toggleLabel}
          accessibilityHint={toggleDisabled ? es.nucleus.blocked['reduced-motion'] : running ? es.nucleus.pauseHint : es.nucleus.resumeHint}
          accessibilityState={{ disabled: toggleDisabled }}
          disabled={toggleDisabled}
          onPress={() => setAnimation(!animation)}
          style={{
            minHeight: layout.minTouch,
            minWidth: layout.minTouch,
            flexDirection: 'row',
            alignItems: 'center',
            justifyContent: 'center',
            gap: 6,
            paddingHorizontal: 10,
            opacity: toggleDisabled ? 0.5 : 1,
          }}
        >
          {running ? <Pause size={14} color={colors.cyan} /> : <Play size={14} color={colors.cyan} />}
          <AppText variant="small" tone="cyan" importantForAccessibility="no">
            {toggleLabel}
          </AppText>
        </Pressable>
      </View>
      {reason !== null && reason !== 'preference' ? (
        <AppText variant="small" tone="faint" style={{ paddingHorizontal: 12 }}>
          {es.nucleus.blocked[reason]}
        </AppText>
      ) : null}

      <View onLayout={(e) => setMeasured(e.nativeEvent.layout.width)} style={{ width: '100%', height, backgroundColor: colors.canvas }} accessibilityLabel={es.nucleus.signals}>
        <NucleusCanvas width={width} height={(width * CANVAS.height) / CANVAS.width} model={model} running={running} resetKey={identity.id} />
        <View
          accessible
          accessibilityLabel={`${title}${chain ? `, ${chain}` : ''}`}
          pointerEvents="none"
          style={{ position: 'absolute', left: CANVAS.cx * scale - 42 * scale, top: CANVAS.cy * scale - 42 * scale, width: 84 * scale, height: 84 * scale, alignItems: 'center', justifyContent: 'center', gap: 2 }}
        >
          {identity.logoUrl !== null ? (
            <TokenAvatar symbol={identity.symbol} name={identity.name} logoUrl={identity.logoUrl} size={logoSize} round />
          ) : (
            <>
              <AppText numberOfLines={1} adjustsFontSizeToFit minimumFontScale={0.5} maxFontSizeMultiplier={NODE.maxFontScale} style={{ fontFamily: fontFamily.bold, fontSize: Math.round(Math.min(23, Math.max(16, width * 0.05))), textAlign: 'center', width: '100%' }}>
                {title}
              </AppText>
              {chain ? (
                <AppText numberOfLines={1} maxFontSizeMultiplier={NODE.maxFontScale} style={{ fontSize: 10, lineHeight: 12, color: colors.muted, textAlign: 'center', width: '100%' }}>
                  {chain}
                </AppText>
              ) : null}
            </>
          )}
        </View>
        {ringKeys.map((key) => {
          const signal = byKey.get(key);
          const rect = rects[key];
          return signal && rect ? <NodeButton key={key} signal={signal} rect={rect} selected={key === selected} onSelect={(next) => setPicked({ id: identity.id, key: next })} /> : null;
        })}
      </View>

      {overflow.length > 0 || absent.length > 0 ? (
        <View style={{ paddingHorizontal: 12, paddingTop: 8, gap: 4 }}>
          {overflow.length > 0 ? (
            <AppText variant="small" tone="muted">
              {`${es.nucleus.moreSignals} ${overflow.map((s) => `${s.label} ${statusText(s.status)}`).join(' · ')}`}
            </AppText>
          ) : null}
          {absent.length > 0 ? (
            <AppText variant="small" tone="muted">
              {`${es.nucleus.notSent} ${absent.map(labelOfSignal).join(', ')} (MISSING)`}
            </AppText>
          ) : null}
        </View>
      ) : null}

      <View
        accessibilityLabel={es.nucleus.title}
        style={{ flexDirection: 'row', paddingVertical: 8, marginHorizontal: 12, borderTopWidth: 1, borderBottomWidth: 1, borderColor: colors.line }}
      >
        <StatusMetric label={es.nucleus.decision} status={decision} />
        <StatusMetric label={es.nucleus.risk} status={risk} />
        <View style={{ flex: 1, minWidth: 0, gap: 4 }}>
          <Metric label={es.nucleus.coverage} value={coverage === null ? MISSING : formatRatioPct(coverage)} tone={coverage === null ? colors.red : undefined} cue={coverage === null ? '∅' : undefined} />
          <View accessibilityElementsHidden importantForAccessibility="no-hide-descendants" style={{ height: 3, marginHorizontal: 8, borderRadius: 2, backgroundColor: colors.line, overflow: 'hidden' }}>
            <View style={{ width: `${coverageRatio * 100}%`, height: 3, backgroundColor: colors.cyan }} />
          </View>
        </View>
      </View>

      <View style={{ padding: 12, gap: 10 }}>
        <SignalCard signal={selectedSignal} />
        {onOpen ? <Button label={es.nucleus.openDetail} kind="secondary" onPress={onOpen} /> : null}
      </View>
    </View>
  );
}
