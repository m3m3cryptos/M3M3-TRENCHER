import { useFonts } from 'expo-font';
import { Stack, useRouter } from 'expo-router';
import { StatusBar } from 'expo-status-bar';
import React from 'react';
import { View } from 'react-native';
import { SafeAreaProvider } from 'react-native-safe-area-context';

import { isSignedIn } from '../src/connection/machine';
import { ConnectionProvider, useConnection } from '../src/state/ConnectionProvider';
import { PreferencesProvider } from '../src/state/PreferencesProvider';
import { RunProvider } from '../src/state/RunProvider';
import { UpdateProvider, useUpdate } from '../src/state/UpdateProvider';
import { ThemeProvider, useTheme } from '../src/theme/ThemeProvider';
import { fontFamily } from '../src/theme/tokens';
import { BannerInsetContext } from '../src/ui/components';
import { ConnectionBanner } from '../src/ui/ConnectionBanner';
import { isBannerVisible } from '../src/ui/insets';
import { isUpdateBannerVisible, MandatoryUpdateScreen, UpdateBanner } from '../src/ui/UpdateUi';

function Root(): React.JSX.Element {
  const { colors, mode } = useTheme();
  const { state, ready } = useConnection();
  const { snapshot: update } = useUpdate();
  const router = useRouter();
  const [fontsLoaded, fontError] = useFonts({
    [fontFamily.regular]: require('../assets/fonts/JetBrainsMono-Regular.ttf'),
    [fontFamily.bold]: require('../assets/fonts/JetBrainsMono-Bold.ttf'),
  });

  if (!ready || (!fontsLoaded && !fontError)) {
    return <View style={{ flex: 1, backgroundColor: colors.canvas }} />;
  }
  const signedIn = isSignedIn(state);
  const blocked = signedIn && update.mandatory && update.info !== null;
  const connectionBanner = isBannerVisible(state);
  const updateBanner = signedIn && !blocked && isUpdateBannerVisible(update.info !== null, update.mandatory, update.bannerDismissed);
  return (
    <RunProvider>
      <BannerInsetContext.Provider value={connectionBanner || updateBanner}>
        <View style={{ flex: 1, backgroundColor: colors.canvas }}>
          <StatusBar style={mode === 'dark' ? 'light' : 'dark'} />
          <ConnectionBanner />
          {updateBanner ? <UpdateBanner topInset={!connectionBanner} onOpen={() => router.navigate('/settings')} /> : null}
          {blocked ? (
            <MandatoryUpdateScreen />
          ) : (
            <Stack screenOptions={{ headerShown: false, contentStyle: { backgroundColor: colors.canvas } }}>
              <Stack.Protected guard={signedIn}>
                <Stack.Screen name="(tabs)" />
                <Stack.Screen name="token/[id]" />
                <Stack.Screen name="results" />
              </Stack.Protected>
              <Stack.Protected guard={!signedIn}>
                <Stack.Screen name="connect" />
              </Stack.Protected>
            </Stack>
          )}
        </View>
      </BannerInsetContext.Provider>
    </RunProvider>
  );
}

export default function RootLayout(): React.JSX.Element {
  return (
    <SafeAreaProvider>
      <ThemeProvider>
        <ConnectionProvider>
          <UpdateProvider>
            <PreferencesProvider>
              <Root />
            </PreferencesProvider>
          </UpdateProvider>
        </ConnectionProvider>
      </ThemeProvider>
    </SafeAreaProvider>
  );
}
