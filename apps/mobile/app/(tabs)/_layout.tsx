import { Tabs } from 'expo-router';
import { Activity, ClipboardCheck, House, Layers3, Settings2, Wallet, type LucideIcon } from 'lucide-react-native';
import React from 'react';
import type { ColorValue } from 'react-native';
import { View } from 'react-native';
import { useSafeAreaInsets } from 'react-native-safe-area-context';

import { es } from '../../src/i18n/es';
import { useTheme } from '../../src/theme/ThemeProvider';
import { fontFamily, layout } from '../../src/theme/tokens';

/** The label stays visible under every icon, so the icon is a redundant cue. */
function TabIcon({ Icon, color }: { Icon: LucideIcon; color: ColorValue }): React.JSX.Element {
  return <Icon size={20} color={color as string} strokeWidth={1.8} />;
}

export default function TabsLayout(): React.JSX.Element {
  const { colors } = useTheme();
  const insets = useSafeAreaInsets();
  return (
    <View style={{ flex: 1, backgroundColor: colors.canvas }}>
      <Tabs
        screenOptions={{
          headerShown: false,
          tabBarActiveTintColor: colors.cyan,
          tabBarInactiveTintColor: colors.muted,
          tabBarAllowFontScaling: true,
          tabBarLabelStyle: { fontFamily: fontFamily.regular, fontSize: layout.font.xs },
          tabBarStyle: {
            backgroundColor: colors.panel,
            borderTopColor: colors.line,
            minHeight: 56 + insets.bottom,
          },
          tabBarItemStyle: { minHeight: layout.minTouch, justifyContent: 'center' },
          sceneStyle: { backgroundColor: colors.canvas },
        }}
      >
        <Tabs.Screen name="index" options={{ tabBarIcon: ({ color }) => <TabIcon Icon={House} color={color} />, title: es.tabs.home, tabBarAccessibilityLabel: es.tabs.home }} />
        <Tabs.Screen name="admission" options={{ tabBarIcon: ({ color }) => <TabIcon Icon={ClipboardCheck} color={color} />, title: es.tabs.admission, tabBarAccessibilityLabel: es.tabs.admission }} />
        <Tabs.Screen name="activity" options={{ tabBarIcon: ({ color }) => <TabIcon Icon={Activity} color={color} />, title: es.tabs.activity, tabBarAccessibilityLabel: es.tabs.activity }} />
        <Tabs.Screen name="tokens" options={{ tabBarIcon: ({ color }) => <TabIcon Icon={Layers3} color={color} />, title: es.tabs.tokens, tabBarAccessibilityLabel: es.tabs.tokens }} />
        <Tabs.Screen name="wallet" options={{ tabBarIcon: ({ color }) => <TabIcon Icon={Wallet} color={color} />, title: es.tabs.wallet, tabBarAccessibilityLabel: es.tabs.wallet }} />
        <Tabs.Screen name="settings" options={{ tabBarIcon: ({ color }) => <TabIcon Icon={Settings2} color={color} />, title: es.tabs.settings, tabBarAccessibilityLabel: es.tabs.settings }} />
      </Tabs>
    </View>
  );
}
