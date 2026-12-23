import React, { useEffect, useRef, useState } from 'react';
import { ActivityIndicator, Pressable, ScrollView, Switch, View } from 'react-native';

import { errorMessage, es, serverInputMessage } from '../src/i18n/es';
import { validateConnectInput } from '../src/connection/controller';
import { parseServerInput } from '../src/api/url';
import { type ConnectionState } from '../src/connection/machine';
import { useConnection } from '../src/state/ConnectionProvider';
import { useReducedMotion, useTheme } from '../src/theme/ThemeProvider';
import { layout } from '../src/theme/tokens';
import { AppText, Button, Chip, Field, KeyValue, Panel, Screen } from '../src/ui/components';

type FieldErrors = { server?: string; username?: string; password?: string };

function statusMessage(state: ConnectionState): string | null {
  switch (state.status) {
    case 'UNCONFIGURED':
      return state.notice ? es.notices[state.notice] : null;
    case 'SESSION_EXPIRED':
      return errorMessage(state.reason);
    case 'DEGRADED':
      return errorMessage(state.reason, state.retryAfterSeconds);
    case 'OFFLINE':
      return errorMessage(state.reason);
    default:
      return null;
  }
}

export default function ConnectScreen(): React.JSX.Element {
  const { state, controller } = useConnection();
  const { colors } = useTheme();
  const reducedMotion = useReducedMotion();

  // Fields start from the stored profile (also after logout / trust) until the user edits them.
  const [serverEdit, setServer] = useState<string | null>(null);
  const [sslEdit, setSsl] = useState<boolean | null>(null);
  const [usernameEdit, setUsername] = useState<string | null>(null);
  const server = serverEdit ?? state.profile?.server ?? '';
  const ssl = sslEdit ?? state.profile?.ssl ?? false;
  const username = usernameEdit ?? state.profile?.username ?? '';
  const [password, setPassword] = useState('');
  const [errors, setErrors] = useState<FieldErrors>({});
  const mounted = useRef(true);
  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
    };
  }, []);

  async function submit(): Promise<void> {
    const input = { server, ssl, username, password };
    const validation = validateConnectInput(input);
    if (!validation.ok) {
      const next: FieldErrors = {};
      if (validation.errors.server) next.server = serverInputMessage(validation.errors.server);
      if (validation.errors.username) next.username = es.validation.usernameInvalid;
      if (validation.errors.password) next.password = es.validation.passwordEmpty;
      setErrors(next);
      return;
    }
    setErrors({});
    try {
      await controller.connect(input);
    } finally {
      // The password never outlives the attempt.
      if (mounted.current) setPassword('');
    }
  }

  if (state.status === 'INSTANCE_MISMATCH') {
    return (
      <Screen>
        <ScrollView contentContainerStyle={{ padding: layout.gutter, gap: 12 }}>
          <Panel title={es.mismatch.title} accent="red">
            <AppText tone="red" accessibilityRole="alert">
              {es.mismatch.body}
            </AppText>
            <KeyValue label={es.mismatch.expected} value={state.expected} />
            <KeyValue label={es.mismatch.actual} value={state.actual.instanceId} />
            <KeyValue label={es.connect.server} value={state.profile.server} />
            <AppText variant="small" tone="muted">
              {es.mismatch.trustHint}
            </AppText>
            <Button label={es.mismatch.trust} kind="danger" onPress={() => void controller.trustNewInstance()} />
            <Button label={es.mismatch.cancel} kind="secondary" onPress={() => void controller.logout()} />
          </Panel>
        </ScrollView>
      </Screen>
    );
  }

  if (state.status === 'INCOMPATIBLE') {
    return (
      <Screen>
        <ScrollView contentContainerStyle={{ padding: layout.gutter, gap: 12 }}>
          <Panel title={es.incompatible.title} accent="red">
            <AppText tone="red" accessibilityRole="alert">
              {es.incompatible.reasons[state.reason]}
            </AppText>
            <KeyValue label={es.connect.server} value={state.profile.server} />
            {state.instance ? (
              <>
                <KeyValue label={es.connect.serverName} value={state.instance.server} />
                <KeyValue label={es.connect.apiVersion} value={state.instance.apiVersion} />
              </>
            ) : null}
            <Button label={es.incompatible.retry} onPress={() => void controller.retry()} />
            <Button label={es.connect.title} kind="secondary" onPress={() => void controller.logout()} />
          </Panel>
        </ScrollView>
      </Screen>
    );
  }

  const inProgress = state.status === 'VERIFYING_INSTANCE' || state.status === 'AUTHENTICATING';
  const message = statusMessage(state);
  const parsed = parseServerInput(server, ssl);
  const preview = parsed.ok ? parsed.baseUrl : null;
  const instance = 'instance' in state ? state.instance : null;

  return (
    <Screen>
      <ScrollView contentContainerStyle={{ padding: layout.gutter, gap: 12 }} keyboardShouldPersistTaps="handled">
        <View style={{ flexDirection: 'row', justifyContent: 'space-between', alignItems: 'center', gap: 8 }}>
          <AppText variant="title" accessibilityRole="header">
            {es.appName}
          </AppText>
          <Chip label={es.readOnly} tone="cyan" accessibilityLabel={`${es.readOnly}: ${es.readOnlyHint}`} />
        </View>

        <Panel title={es.connect.title}>
          <Field
            label={es.connect.server}
            value={server}
            onChangeText={setServer}
            placeholder={es.connect.serverPlaceholder}
            keyboardType="url"
            textContentType="URL"
            editable={!inProgress}
            error={errors.server}
            hint={preview ?? es.connect.serverHint}
          />
          <Field
            label={es.connect.username}
            value={username}
            onChangeText={setUsername}
            textContentType="username"
            autoComplete="username"
            editable={!inProgress}
            error={errors.username}
          />
          <Field
            label={es.connect.password}
            value={password}
            onChangeText={setPassword}
            secureTextEntry
            textContentType="password"
            autoComplete="password"
            editable={!inProgress}
            error={errors.password}
            onSubmitEditing={() => void submit()}
          />
          <Pressable
            accessibilityRole="switch"
            accessibilityLabel={es.connect.ssl}
            accessibilityState={{ checked: ssl, disabled: inProgress }}
            disabled={inProgress}
            onPress={() => setSsl(!ssl)}
            style={{ minHeight: layout.minTouch, flexDirection: 'row', alignItems: 'center', gap: 12 }}
          >
            <Switch
              value={ssl}
              onValueChange={setSsl}
              disabled={inProgress}
              trackColor={{ false: colors.line, true: colors.cyan }}
              thumbColor={colors.text}
              accessible={false}
            />
            <View style={{ flex: 1 }}>
              <AppText>{es.connect.ssl}</AppText>
              <AppText variant="small" tone={ssl ? 'muted' : 'amber'}>
                {ssl ? es.connect.sslHintOn : es.connect.sslHintOff}
              </AppText>
            </View>
          </Pressable>

          {message ? (
            <AppText variant="small" tone={state.status === 'UNCONFIGURED' ? 'muted' : 'red'} accessibilityLiveRegion="polite">
              {message}
            </AppText>
          ) : null}

          {inProgress ? (
            <View style={{ flexDirection: 'row', alignItems: 'center', gap: 10, minHeight: layout.minTouch }}>
              {reducedMotion ? null : <ActivityIndicator color={colors.cyan} />}
              <AppText tone="muted" accessibilityLiveRegion="polite">
                {state.status === 'VERIFYING_INSTANCE' ? es.connect.verifying : es.connect.authenticating}
              </AppText>
            </View>
          ) : (
            <Button label={es.connect.submit} onPress={() => void submit()} />
          )}
        </Panel>

        {instance ? (
          <Panel title={es.connect.serverInfo} accent="green">
            <KeyValue label={es.connect.serverName} value={instance.server} />
            <KeyValue label={es.connect.apiVersion} value={instance.apiVersion} />
            <KeyValue label={es.connect.instanceId} value={instance.instanceId} />
            <KeyValue label={es.connect.tls} value={instance.tls ? es.connect.yes : es.connect.no} />
          </Panel>
        ) : null}
      </ScrollView>
    </Screen>
  );
}
