import Constants from 'expo-constants';
import React, { useState } from 'react';
import { Pressable, ScrollView, Switch, View } from 'react-native';

import { es } from '../../src/i18n/es';
import { baseUrlOf } from '../../src/connection/profile';
import { useConnection } from '../../src/state/ConnectionProvider';
import { usePreferences } from '../../src/state/PreferencesProvider';
import { useTheme } from '../../src/theme/ThemeProvider';
import { layout, type ThemePreference } from '../../src/theme/tokens';
import { ScreenHeader } from '../../src/ui/BrandHeader';
import { AppText, Button, KeyValue, Panel, Screen } from '../../src/ui/components';
import { UpdateCard } from '../../src/ui/UpdateUi';

const THEME_OPTIONS: { value: ThemePreference; label: string }[] = [
  { value: 'dark', label: es.settings.themeDark },
  { value: 'light', label: es.settings.themeLight },
  { value: 'system', label: es.settings.themeSystem },
];

function SwitchRow({ label, hint, value, onChange }: { label: string; hint: string; value: boolean; onChange: (value: boolean) => void }): React.JSX.Element {
  const { colors } = useTheme();
  const state = value ? es.settings.on : es.settings.off;
  return (
    <Pressable
      accessibilityRole="switch"
      accessibilityLabel={label}
      accessibilityHint={hint}
      accessibilityState={{ checked: value }}
      onPress={() => onChange(!value)}
      style={{ minHeight: layout.minTouch, gap: 4, paddingVertical: 6 }}
    >
      <View style={{ flexDirection: 'row', alignItems: 'center', justifyContent: 'space-between', gap: 12 }} importantForAccessibility="no-hide-descendants">
        <AppText style={{ flexShrink: 1 }}>{label}</AppText>
        <View style={{ flexDirection: 'row', alignItems: 'center', gap: 8 }}>
          <AppText variant="small" tone={value ? 'cyan' : 'muted'}>
            {state}
          </AppText>
          <Switch
            value={value}
            onValueChange={onChange}
            trackColor={{ false: colors.line, true: colors.cyan }}
            thumbColor={value ? colors.text : colors.muted}
            style={{ minHeight: layout.minTouch - 8 }}
          />
        </View>
      </View>
      <AppText variant="small" tone="faint" importantForAccessibility="no">
        {hint}
      </AppText>
    </Pressable>
  );
}

export default function SettingsScreen(): React.JSX.Element {
  const { state, controller } = useConnection();
  const { colors, preference, setPreference } = useTheme();
  const { animation, setAnimation, logos, setLogos } = usePreferences();
  const [loggingOut, setLoggingOut] = useState(false);
  const [logoutFailed, setLogoutFailed] = useState(false);

  const instance = 'instance' in state ? state.instance : null;
  const extra = Constants.expoConfig?.extra as { gitCommit?: string; versionCode?: number } | undefined;
  const appVersion = Constants.expoConfig?.version ?? '?';
  const commit = extra?.gitCommit ?? 'dev';
  const versionCode = Constants.expoConfig?.android?.versionCode ?? extra?.versionCode;

  async function logout(): Promise<void> {
    setLoggingOut(true);
    setLogoutFailed(false);
    try {
      await controller.logout();
    } catch {
      setLogoutFailed(true);
      setLoggingOut(false);
    }
  }

  return (
    <Screen>
      <ScrollView contentContainerStyle={{ padding: layout.gutter, gap: 12 }}>
        <ScreenHeader title={es.settings.title} />

        <Panel title={es.settings.connection}>
          <KeyValue label={es.settings.server} value={baseUrlOf(state.profile ?? { server: '—', ssl: false })} />
          <KeyValue label={es.settings.instanceId} value={instance?.instanceId ?? '—'} />
          <KeyValue label={es.settings.apiVersion} value={instance?.apiVersion ?? '—'} />
          <KeyValue label={es.settings.status} value={es.states[state.status]} />
        </Panel>

        <Panel title={es.settings.app}>
          <KeyValue label={es.settings.version} value={versionCode !== undefined ? `${appVersion} (${versionCode})` : appVersion} />
          <KeyValue label={es.settings.commit} value={commit} />
        </Panel>

        <UpdateCard />

        <Panel title={es.settings.appearance}>
          <AppText variant="label" tone="muted">
            {es.settings.theme}
          </AppText>
          <View accessibilityRole="radiogroup" style={{ gap: 8 }}>
            {THEME_OPTIONS.map((option) => {
              const selected = preference === option.value;
              return (
                <Pressable
                  key={option.value}
                  accessibilityRole="radio"
                  accessibilityLabel={option.label}
                  accessibilityState={{ selected }}
                  onPress={() => setPreference(option.value)}
                  style={{
                    minHeight: layout.minTouch,
                    justifyContent: 'center',
                    paddingHorizontal: 12,
                    borderWidth: 1,
                    borderRadius: layout.radius,
                    borderColor: selected ? colors.cyan : colors.line,
                    backgroundColor: selected ? colors.panel3 : colors.panel2,
                  }}
                >
                  <AppText tone={selected ? 'cyan' : 'text'}>{option.label}</AppText>
                </Pressable>
              );
            })}
          </View>
        </Panel>

        <Panel title={es.settings.display} accent="blue">
          <SwitchRow label={es.settings.animation} hint={es.settings.animationHint} value={animation} onChange={setAnimation} />
          <SwitchRow label={es.settings.logos} hint={es.settings.logosHint} value={logos} onChange={setLogos} />
        </Panel>

        <Panel title={es.settings.session} accent="red">
          <AppText variant="small" tone="muted">
            {es.readOnlyHint}
          </AppText>
          {logoutFailed ? (
            <AppText variant="small" tone="red" accessibilityLiveRegion="polite">
              {es.settings.logoutError}
            </AppText>
          ) : null}
          <Button
            label={loggingOut ? es.settings.loggingOut : es.settings.logout}
            kind="danger"
            disabled={loggingOut}
            onPress={() => void logout()}
          />
        </Panel>
      </ScrollView>
    </Screen>
  );
}
