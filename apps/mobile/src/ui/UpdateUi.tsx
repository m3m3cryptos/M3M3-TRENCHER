import React from 'react';
import { Pressable, View } from 'react-native';
import { SafeAreaView } from 'react-native-safe-area-context';

import { formatSmartTime } from '../data/format';
import { es } from '../i18n/es';
import { useConnection } from '../state/ConnectionProvider';
import { useUpdate } from '../state/UpdateProvider';
import { isBusy } from '../update/downloadMachine';
import { downloadPercent, formatMegabytes, mobileDataNote, type UpdateInfo } from '../update/parse';
import { useTheme } from '../theme/ThemeProvider';
import { layout } from '../theme/tokens';
import { AppText, Button, Panel, Row, Screen } from './components';

function ProgressBar({ percent }: { percent: number }): React.JSX.Element {
  const { colors } = useTheme();
  return (
    <View
      accessible
      accessibilityRole="progressbar"
      accessibilityLabel={es.update.downloading}
      accessibilityValue={{ min: 0, max: 100, now: percent }}
      style={{ height: 8, backgroundColor: colors.panel3, borderRadius: 4, overflow: 'hidden' }}
    >
      <View style={{ width: `${percent}%`, height: 8, backgroundColor: colors.cyan }} />
    </View>
  );
}

/** Notes, size, mobile-data note, progress and the action buttons. Shared by the Ajustes card and the blocking screen. */
export function UpdateBody({ info, mandatory }: { info: UpdateInfo; mandatory: boolean }): React.JSX.Element {
  const { controller, snapshot } = useUpdate();
  const d = snapshot.download;
  const busy = isBusy(d);
  const percent = downloadPercent(d.downloaded, d.total || info.sizeBytes);
  const note = mobileDataNote(snapshot.metered, info.sizeBytes);
  const startLabel = mandatory ? es.update.updateNow : es.update.download;
  const label = d.phase === 'failed' ? es.update.retry : d.resumable && d.downloaded > 0 ? es.update.resume : startLabel;

  return (
    <View style={{ gap: 10 }}>
      <Row label={es.update.size} value={formatMegabytes(info.sizeBytes)} />
      {info.publishedAtUtc ? <Row label={es.update.published} value={formatSmartTime(info.publishedAtUtc)} /> : null}
      <AppText variant="label" tone="muted">
        {es.update.notes}
      </AppText>
      <AppText variant="small">{info.releaseNotes ?? es.update.noNotes}</AppText>
      {note ? (
        <AppText variant="small" tone="amber" accessibilityLiveRegion="polite">
          {note}
        </AppText>
      ) : null}

      {d.phase === 'needs_permission' ? (
        <View style={{ gap: 8 }} accessibilityLiveRegion="polite">
          <AppText variant="heading" tone="amber">
            {es.update.permissionTitle}
          </AppText>
          <AppText variant="small">{es.update.permissionBody}</AppText>
          <Button label={es.update.permissionOpen} onPress={() => controller.openPermissionSettings()} />
        </View>
      ) : null}

      {d.phase === 'downloading' ? (
        <View style={{ gap: 6 }}>
          <ProgressBar percent={percent} />
          <AppText variant="small" tone="muted" accessibilityLiveRegion="polite">
            {es.update.downloading} {es.update.progress(percent)} · {formatMegabytes(d.downloaded)} / {formatMegabytes(d.total || info.sizeBytes)}
          </AppText>
          <Button label={es.update.cancel} kind="secondary" onPress={() => controller.cancel()} />
        </View>
      ) : null}
      {d.phase === 'verifying' ? (
        <AppText variant="small" tone="muted" accessibilityLiveRegion="polite">
          {es.update.verifying}
        </AppText>
      ) : null}
      {d.phase === 'installing' ? (
        <AppText variant="small" tone="cyan" accessibilityLiveRegion="polite">
          {d.awaitingConfirmation ? es.update.confirmInstall : es.update.installing}
        </AppText>
      ) : null}
      {d.phase === 'installing' && d.awaitingConfirmation ? (
        <View style={{ gap: 8 }}>
          <Button label={es.update.openConfirmation} onPress={() => void controller.reopenConfirmation()} />
          <Button label={es.update.retry} kind="secondary" onPress={() => void controller.retryInstall()} />
        </View>
      ) : null}
      {d.phase === 'done' ? (
        <AppText variant="small" tone="green" accessibilityLiveRegion="polite">
          {es.update.done}
        </AppText>
      ) : null}
      {d.phase === 'failed' && d.error ? (
        <AppText variant="small" tone="red" accessibilityRole="alert">
          {es.update.errors[d.error] ?? es.update.errors.UNKNOWN}
        </AppText>
      ) : null}

      {d.phase === 'idle' || d.phase === 'failed' || d.phase === 'needs_permission' ? (
        <Button label={label} disabled={busy} onPress={() => void controller.start()} />
      ) : null}
    </View>
  );
}

/** Ajustes: update status and, when a newer release exists, notes and the download button. */
export function UpdateCard(): React.JSX.Element {
  const { controller, snapshot, enabled } = useUpdate();
  const info = snapshot.info;
  return (
    <Panel title={es.update.cardTitle} accent="amber">
      {!enabled ? (
        <AppText variant="small" tone="muted">
          {es.update.devBuild}
        </AppText>
      ) : info === null ? (
        <>
          <AppText variant="small" tone="muted" accessibilityLiveRegion="polite">
            {snapshot.checking ? es.update.checking : es.update.upToDate}
          </AppText>
          <Button label={es.update.checkNow} kind="secondary" disabled={snapshot.checking} onPress={() => void controller.check('connect')} />
        </>
      ) : (
        <>
          <AppText variant="heading" tone="amber">
            {es.update.availableTitle(info.versionName)}
          </AppText>
          <UpdateBody info={info} mandatory={snapshot.mandatory} />
        </>
      )}
    </Panel>
  );
}

/** Dismissible banner above the navigator for a non-mandatory update. `onOpen` jumps to Ajustes. */
export function UpdateBanner({ onOpen, topInset }: { onOpen: () => void; topInset: boolean }): React.JSX.Element | null {
  const { controller, snapshot } = useUpdate();
  const { colors } = useTheme();
  const info = snapshot.info;
  if (!isUpdateBannerVisible(snapshot.info !== null, snapshot.mandatory, snapshot.bannerDismissed) || info === null) return null;
  return (
    <SafeAreaView edges={topInset ? ['top'] : []} style={{ backgroundColor: colors.panel2 }}>
      <View
        accessibilityLiveRegion="polite"
        style={{ flexDirection: 'row', alignItems: 'center', gap: 8, paddingLeft: 12, borderBottomWidth: 1, borderBottomColor: colors.amber }}
      >
        <Pressable
          accessibilityRole="button"
          accessibilityLabel={`${es.update.bannerTitle(info.versionName)}. ${es.update.bannerView}`}
          onPress={onOpen}
          style={{ flex: 1, minHeight: layout.minTouch, justifyContent: 'center' }}
        >
          <AppText variant="small" tone="amber" importantForAccessibility="no">
            {es.update.bannerTitle(info.versionName)} · {es.update.bannerView} ›
          </AppText>
        </Pressable>
        <Pressable
          accessibilityRole="button"
          accessibilityLabel={es.update.bannerDismiss}
          onPress={() => controller.dismissBanner()}
          style={{ minHeight: layout.minTouch, minWidth: layout.minTouch, alignItems: 'center', justifyContent: 'center' }}
        >
          <AppText tone="muted" importantForAccessibility="no">
            ✕
          </AppText>
        </Pressable>
      </View>
    </SafeAreaView>
  );
}

export function isUpdateBannerVisible(hasInfo: boolean, mandatory: boolean, dismissed: boolean): boolean {
  return hasInfo && !mandatory && !dismissed;
}

/** Blocking screen for a mandatory update: data screens are not mounted while it shows. */
export function MandatoryUpdateScreen(): React.JSX.Element {
  const { snapshot } = useUpdate();
  const { controller: connection } = useConnection();
  const info = snapshot.info;
  const [loggingOut, setLoggingOut] = React.useState(false);
  return (
    <Screen>
      <View style={{ flex: 1, padding: layout.gutter, gap: 12, justifyContent: 'center' }}>
        <Panel title={es.update.mandatoryTitle} accent="red">
          <AppText variant="small">{es.update.mandatoryBody}</AppText>
          {info ? (
            <>
              <AppText variant="heading" tone="amber">
                {es.update.availableTitle(info.versionName)}
              </AppText>
              <UpdateBody info={info} mandatory />
            </>
          ) : null}
          <Button
            label={es.update.logout}
            kind="danger"
            disabled={loggingOut}
            onPress={() => {
              setLoggingOut(true);
              void connection.logout().catch(() => setLoggingOut(false));
            }}
          />
        </Panel>
      </View>
    </Screen>
  );
}
