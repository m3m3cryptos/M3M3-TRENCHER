import { LockKeyhole } from 'lucide-react-native';
import React from 'react';
import { View } from 'react-native';
import Svg, { Defs, LinearGradient, Path, Stop } from 'react-native-svg';

import { es } from '../i18n/es';
import { useTheme } from '../theme/ThemeProvider';
import { AppText } from './components';

/** The mockup's "M" mark (polygon of a 29x26 box) filled with a cyan -> blue -> violet gradient from the web palette. */
export function BrandMark({ width = 29 }: { width?: number }): React.JSX.Element {
  const { colors } = useTheme();
  return (
    <Svg width={width} height={(width * 26) / 29} viewBox="0 0 29 26" accessible={false} importantForAccessibility="no-hide-descendants">
      <Defs>
        <LinearGradient id="m3m3-mark" x1="0" y1="0" x2="1" y2="1">
          <Stop offset="0" stopColor={colors.cyan} />
          <Stop offset="0.55" stopColor={colors.blue} />
          <Stop offset="1" stopColor={colors.violet} />
        </LinearGradient>
      </Defs>
      <Path d="M0 26V2.08H4.35L14.5 15.86L24.65 2.08H29V26H23.49V10.92L14.5 23.14L5.51 10.92V26Z" fill="url(#m3m3-mark)" />
    </Svg>
  );
}

/** "Solo lectura" with a lock: text + icon, so the state is not conveyed by colour. */
export function ReadOnlyBadge(): React.JSX.Element {
  const { colors } = useTheme();
  return (
    <View
      accessible
      accessibilityLabel={`${es.readOnly}: ${es.readOnlyHint}`}
      style={{
        flexDirection: 'row',
        alignItems: 'center',
        gap: 6,
        borderWidth: 1,
        borderColor: colors.cyan,
        backgroundColor: colors.panel2,
        borderRadius: 4,
        paddingHorizontal: 8,
        paddingVertical: 5,
      }}
    >
      <LockKeyhole size={14} color={colors.cyan} strokeWidth={2} />
      <AppText variant="small" tone="cyan" importantForAccessibility="no">
        {es.readOnly}
      </AppText>
    </View>
  );
}

/** Top of every screen: brand mark, "Solo lectura", the SHADOW eyebrow and the screen title. */
export function ScreenHeader({ title }: { title: string }): React.JSX.Element {
  const { colors } = useTheme();
  return (
    <View style={{ gap: 10 }}>
      <View style={{ flexDirection: 'row', justifyContent: 'space-between', alignItems: 'center', gap: 8 }}>
        <View style={{ flexDirection: 'row', alignItems: 'center', gap: 10, flexShrink: 1 }} accessible accessibilityLabel={`${es.appName} ${es.nucleus.brand}`}>
          <BrandMark />
          <View importantForAccessibility="no-hide-descendants">
            <AppText variant="heading" style={{ letterSpacing: 1.2 }}>
              {es.appName}
            </AppText>
            <AppText variant="small" tone="muted" style={{ letterSpacing: 1.4, fontSize: 10, lineHeight: 12 }}>
              {es.nucleus.brand}
            </AppText>
          </View>
        </View>
        <ReadOnlyBadge />
      </View>
      <View style={{ gap: 4 }}>
        <View style={{ flexDirection: 'row', alignItems: 'center', gap: 6 }} accessible accessibilityLabel={`Modo ${es.nucleus.shadow}`}>
          <View style={{ width: 6, height: 6, borderWidth: 1, borderColor: colors.cyan, transform: [{ rotate: '45deg' }] }} />
          <AppText variant="small" tone="cyan" style={{ letterSpacing: 1.6 }} importantForAccessibility="no">
            {es.nucleus.shadow}
          </AppText>
        </View>
        <AppText variant="title" accessibilityRole="header">
          {title}
        </AppText>
      </View>
    </View>
  );
}
