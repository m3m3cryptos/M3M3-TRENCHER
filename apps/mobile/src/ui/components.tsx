import React, { createContext, useContext, useState } from 'react';
import {
  Pressable,
  StyleSheet,
  Text,
  TextInput,
  useWindowDimensions,
  View,
  type StyleProp,
  type TextInputProps,
  type TextProps,
  type TextStyle,
  type ViewStyle,
} from 'react-native';
import { SafeAreaView } from 'react-native-safe-area-context';

import { useTheme } from '../theme/ThemeProvider';
import { fontFamily, layout, type TokenName } from '../theme/tokens';
import { screenEdges } from './insets';
import { chooseRowLayout, longestWord } from './rowLayout';

type Variant = 'body' | 'small' | 'label' | 'title' | 'heading';

const VARIANT_STYLE: Record<Variant, TextStyle> = {
  body: { fontSize: layout.font.md, lineHeight: 22 },
  small: { fontSize: layout.font.xs, lineHeight: 17 },
  label: { fontSize: layout.font.xs, lineHeight: 16, letterSpacing: 0.6, textTransform: 'uppercase' },
  title: { fontSize: layout.font.xl, lineHeight: 28, fontFamily: fontFamily.bold },
  heading: { fontSize: layout.font.md, lineHeight: 20, fontFamily: fontFamily.bold },
};

export interface AppTextProps extends TextProps {
  variant?: Variant;
  tone?: TokenName;
}

/** Monospace text that follows system font scaling (capped so layouts survive). */
export function AppText({ variant = 'body', tone = 'text', style, ...rest }: AppTextProps): React.JSX.Element {
  const { colors } = useTheme();
  return (
    <Text
      maxFontSizeMultiplier={layout.maxFontScale}
      {...rest}
      style={[{ fontFamily: fontFamily.regular, color: colors[tone] }, VARIANT_STYLE[variant], style]}
    />
  );
}

/** True while the connection banner is rendered above the navigator (it then owns the top safe-area inset). */
export const BannerInsetContext = createContext(false);

export function Screen({
  children,
  style,
}: {
  children: React.ReactNode;
  style?: StyleProp<ViewStyle>;
}): React.JSX.Element {
  const { colors } = useTheme();
  const bannerVisible = useContext(BannerInsetContext);
  return (
    <SafeAreaView style={[{ flex: 1, backgroundColor: colors.canvas }, style]} edges={screenEdges(bannerVisible)}>
      {children}
    </SafeAreaView>
  );
}

/** Dashboard-style panel: bordered, with the short cyan accent line at the top-left corner. */
export function Panel({
  title,
  children,
  accent = 'cyan',
  style,
}: {
  title?: string;
  children: React.ReactNode;
  accent?: TokenName;
  style?: StyleProp<ViewStyle>;
}): React.JSX.Element {
  const { colors } = useTheme();
  return (
    <View
      style={[
        styles.panel,
        { backgroundColor: colors.panel, borderColor: colors.line, borderRadius: layout.radius },
        style,
      ]}
    >
      <View style={[styles.accent, { backgroundColor: colors[accent] }]} />
      {title ? (
        <View style={[styles.panelHeading, { borderBottomColor: colors.line, backgroundColor: colors.panel2 }]}>
          <AppText variant="heading" accessibilityRole="header">
            {title}
          </AppText>
        </View>
      ) : null}
      <View style={styles.panelBody}>{children}</View>
    </View>
  );
}

export function Chip({
  label,
  tone = 'muted',
  accessibilityLabel,
}: {
  label: string;
  tone?: TokenName;
  accessibilityLabel?: string;
}): React.JSX.Element {
  const { colors } = useTheme();
  return (
    <View
      accessible
      accessibilityLabel={accessibilityLabel ?? label}
      style={[styles.chip, { borderColor: colors[tone], backgroundColor: colors.panel2 }]}
    >
      <AppText variant="small" tone={tone}>
        {label}
      </AppText>
    </View>
  );
}

export function Button({
  label,
  onPress,
  disabled,
  kind = 'primary',
  accessibilityHint,
}: {
  label: string;
  onPress: () => void;
  disabled?: boolean;
  kind?: 'primary' | 'secondary' | 'danger';
  accessibilityHint?: string;
}): React.JSX.Element {
  const { colors } = useTheme();
  const tone: TokenName = kind === 'danger' ? 'red' : 'cyan';
  const filled = kind === 'primary';
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={label}
      accessibilityHint={accessibilityHint}
      accessibilityState={{ disabled: !!disabled }}
      disabled={disabled}
      onPress={onPress}
      style={({ pressed }) => [
        styles.button,
        {
          borderColor: colors[tone],
          backgroundColor: filled ? colors[tone] : 'transparent',
          opacity: disabled ? 0.45 : pressed ? 0.75 : 1,
        },
      ]}
    >
      <AppText variant="heading" style={{ color: filled ? colors.canvas : colors[tone] }}>
        {label}
      </AppText>
    </Pressable>
  );
}

export function Field({
  label,
  error,
  hint,
  ...input
}: TextInputProps & { label: string; error?: string | null; hint?: string }): React.JSX.Element {
  const { colors } = useTheme();
  return (
    <View style={styles.field}>
      <AppText variant="label" tone="muted" nativeID={`label-${label}`}>
        {label}
      </AppText>
      <TextInput
        accessibilityLabel={label}
        accessibilityHint={hint}
        placeholderTextColor={colors.faint}
        maxFontSizeMultiplier={layout.maxFontScale}
        autoCapitalize="none"
        autoCorrect={false}
        {...input}
        style={[
          styles.input,
          {
            fontFamily: fontFamily.regular,
            color: colors.text,
            backgroundColor: colors.panel2,
            borderColor: error ? colors.red : colors.line,
          },
        ]}
      />
      {error ? (
        <AppText variant="small" tone="red" accessibilityLiveRegion="polite">
          {error}
        </AppText>
      ) : hint ? (
        <AppText variant="small" tone="faint">
          {hint}
        </AppText>
      ) : null}
    </View>
  );
}

export interface RowProps {
  label: string;
  /** Plain text value. Ignored when `valueNode` is given. */
  value?: string;
  /** Custom value (chip, ...). Pass `valueLength` so the layout can decide. */
  valueNode?: React.ReactNode;
  valueLength?: number;
  tone?: TokenName;
  /** Spoken value; defaults to `value`. */
  spokenValue?: string;
  /** Hash-like value: wraps anywhere, simple break strategy. */
  hash?: boolean;
  accessibilityHint?: string;
  onLongPress?: () => void;
}

/**
 * Shared label/value row. Label left / value right while both fit; otherwise label above value, so a label is
 * never broken inside a word. Stacked when the value is long (addresses, hashes, ids, run names) or the font scale is large.
 */
export function Row({
  label,
  value,
  valueNode,
  valueLength,
  tone,
  spokenValue,
  hash,
  accessibilityHint,
  onLongPress,
}: RowProps): React.JSX.Element {
  const window = useWindowDimensions();
  const fontScale = Math.min(Math.max(window.fontScale || 1, 1), layout.maxFontScale);
  // Panel border + padding on both sides until the real width is measured.
  const [width, setWidth] = useState(window.width - 2 * layout.gutter - 26);
  const text = value ?? '';
  const length = valueLength ?? text.length;
  const decision = chooseRowLayout({
    label,
    valueLength: length,
    valueLongestWord: valueNode !== undefined ? length : longestWord(text),
    width,
    fontScale,
    labelFontSize: VARIANT_STYLE.small.fontSize ?? layout.font.xs,
    valueFontSize: VARIANT_STYLE.body.fontSize ?? layout.font.md,
  });
  const valueView =
    valueNode !== undefined ? (
      valueNode
    ) : (
      <AppText
        selectable
        tone={tone}
        textBreakStrategy={hash ? 'simple' : 'highQuality'}
        style={decision.mode === 'inline' ? { textAlign: 'right' } : undefined}
      >
        {text}
      </AppText>
    );
  const body =
    decision.mode === 'inline' ? (
      <View style={styles.rowInline}>
        <AppText variant="small" tone="muted" style={{ width: decision.labelWidth }} importantForAccessibility="no">
          {label}
        </AppText>
        <View style={styles.rowValueInline} importantForAccessibility="no-hide-descendants">
          {valueView}
        </View>
      </View>
    ) : (
      <View style={styles.rowStacked}>
        <AppText variant="small" tone="muted" importantForAccessibility="no">
          {label}
        </AppText>
        <View importantForAccessibility="no-hide-descendants">{valueView}</View>
      </View>
    );
  const spoken = `${label}: ${spokenValue ?? text}`;
  if (onLongPress) {
    return (
      <Pressable
        onLayout={(e) => setWidth(e.nativeEvent.layout.width)}
        onLongPress={onLongPress}
        accessible
        accessibilityLabel={spoken}
        accessibilityHint={accessibilityHint}
      >
        {body}
      </Pressable>
    );
  }
  return (
    <View onLayout={(e) => setWidth(e.nativeEvent.layout.width)} accessible accessibilityLabel={spoken} accessibilityHint={accessibilityHint}>
      {body}
    </View>
  );
}

export function KeyValue({ label, value }: { label: string; value: string }): React.JSX.Element {
  return <Row label={label} value={value} />;
}

const styles = StyleSheet.create({
  panel: { borderWidth: 1, overflow: 'hidden' },
  accent: { position: 'absolute', left: 0, top: 0, width: 28, height: 2, zIndex: 1 },
  panelHeading: { minHeight: 44, justifyContent: 'center', paddingHorizontal: 12, borderBottomWidth: 1 },
  panelBody: { padding: 12, gap: 10 },
  chip: { borderWidth: 1, borderRadius: 3, paddingHorizontal: 8, paddingVertical: 4, alignSelf: 'flex-start' },
  button: {
    minHeight: layout.minTouch,
    borderWidth: 1,
    borderRadius: layout.radius,
    paddingHorizontal: 16,
    alignItems: 'center',
    justifyContent: 'center',
  },
  field: { gap: 6 },
  input: {
    minHeight: layout.minTouch,
    borderWidth: 1,
    borderRadius: layout.radius,
    paddingHorizontal: 12,
    fontSize: layout.font.md,
  },
  rowInline: { flexDirection: 'row', alignItems: 'center', gap: 12, minHeight: 32 },
  rowValueInline: { flex: 1, alignItems: 'flex-end' },
  rowStacked: { gap: 2, minHeight: 32, justifyContent: 'center' },
});
