import { Image } from 'expo-image';
import React, { useState } from 'react';
import { Text, View } from 'react-native';

import { logoToLoad } from '../data/logo';
import { avatarInitial, avatarTone } from './avatar';
import { usePreferences } from '../state/PreferencesProvider';
import { useReducedMotion, useTheme } from '../theme/ThemeProvider';
import { fontFamily } from '../theme/tokens';

/**
 * Token logo with a deterministic lettered fallback (the mockup's tile). The image is fetched by the phone straight from the
 * allow-listed CDN (see avatar.ts); a missing URL, a disallowed host, the "Cargar logos de tokens" switch off, a load error or
 * the time before the image arrives all show the initial badge. Decorative: the parent carries the accessible name.
 */
export function TokenAvatar({
  symbol,
  name,
  logoUrl,
  size = 32,
  round = false,
}: {
  symbol: string | null;
  name: string | null;
  logoUrl: string | null;
  size?: number;
  round?: boolean;
}): React.JSX.Element {
  const { colors } = useTheme();
  const { logos } = usePreferences();
  const reduced = useReducedMotion();
  const uri = logoToLoad(logoUrl, logos);
  // The result is remembered together with the URL it belongs to, so a new URL starts again from 'loading'.
  const [state, setState] = useState<{ uri: string | null; status: 'loading' | 'loaded' | 'failed' }>({ uri, status: 'loading' });
  const status = state.uri === uri ? state.status : 'loading';
  const tone = avatarTone(symbol, name);
  const radius = round ? size / 2 : Math.round(size * 0.3);
  return (
    <View
      accessible={false}
      importantForAccessibility="no-hide-descendants"
      style={{
        width: size,
        height: size,
        borderRadius: radius,
        borderWidth: 1,
        borderColor: colors[tone],
        backgroundColor: colors.panel3,
        alignItems: 'center',
        justifyContent: 'center',
        overflow: 'hidden',
      }}
    >
      {/* A plain Text, not AppText: the badge must not grow with the system font scale. */}
      <Text allowFontScaling={false} style={{ fontFamily: fontFamily.bold, fontSize: Math.round(size * 0.46), color: colors[tone] }}>
        {avatarInitial(symbol, name)}
      </Text>
      {uri !== null && status !== 'failed' ? (
        <Image
          source={{ uri }}
          style={{ position: 'absolute', left: 0, top: 0, width: size - 2, height: size - 2, opacity: status === 'loaded' ? 1 : 0 }}
          contentFit="cover"
          transition={reduced ? 0 : 150}
          cachePolicy="memory-disk"
          recyclingKey={uri}
          accessible={false}
          onLoad={() => setState({ uri, status: 'loaded' })}
          onError={() => setState({ uri, status: 'failed' })}
        />
      ) : null}
    </View>
  );
}
