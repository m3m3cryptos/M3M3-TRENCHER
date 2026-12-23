import React from 'react';
import { View } from 'react-native';
import { SafeAreaView } from 'react-native-safe-area-context';

import { lastOkAtOf } from '../connection/machine';
import { errorMessage, es } from '../i18n/es';
import { useConnection } from '../state/ConnectionProvider';
import { useTheme } from '../theme/ThemeProvider';
import { AppText, Button } from './components';
import { isBannerVisible } from './insets';

function formatTime(epochMs: number): string {
  return new Date(epochMs).toLocaleTimeString('es-ES', { hour: '2-digit', minute: '2-digit', second: '2-digit' });
}

/** Always-visible connection status above the tabs. Cached data is never shown as current. */
export function ConnectionBanner(): React.JSX.Element | null {
  const { state, controller } = useConnection();
  const { colors } = useTheme();
  if (!isBannerVisible(state) || (state.status !== 'OFFLINE' && state.status !== 'DEGRADED')) return null;

  const tone = state.status === 'OFFLINE' ? 'red' : 'amber';
  const lastOk = lastOkAtOf(state);
  const title = state.status === 'OFFLINE' ? es.banner.offline : es.banner.degraded;
  const detail =
    state.status === 'DEGRADED' && state.retryAfterSeconds
      ? `${errorMessage(state.reason, state.retryAfterSeconds)} ${es.banner.retryIn} ${state.retryAfterSeconds}${es.banner.seconds}.`
      : errorMessage(state.reason);
  return (
    <SafeAreaView edges={['top']} style={{ backgroundColor: colors.panel2 }}>
      <View
        accessibilityRole="alert"
        accessibilityLiveRegion="polite"
        style={{ borderBottomWidth: 1, borderBottomColor: colors[tone], padding: 12, gap: 6 }}
      >
        <AppText variant="heading" tone={tone}>
          {title}
        </AppText>
        <AppText variant="small" tone="muted">
          {detail}
          {lastOk !== null ? ` ${es.banner.offlineLast} ${formatTime(lastOk)}.` : ''}
        </AppText>
        <Button label={es.banner.retry} kind="secondary" onPress={() => void controller.retry()} />
      </View>
    </SafeAreaView>
  );
}
