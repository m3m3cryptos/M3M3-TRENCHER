import React, { useCallback, useState } from 'react';
import { Pressable, RefreshControl, View } from 'react-native';

import { isApiError } from '../../src/api/errors';

import { DATA_ROUTES } from '../../src/api/types';
import { formatDateTime, formatNumber, formatRatioPct, formatUsd, MISSING } from '../../src/data/format';
import {
  curvePoints,
  looksLikeSolanaAddress,
  parseWallet,
  periodChange,
  PNL_PERIODS,
  shortAddress,
  STATS_PERIODS,
  type PnlPeriod,
  type WalletAccount,
  type WalletView,
} from '../../src/data/wallet';
import { es } from '../../src/i18n/es';
import { useConnection } from '../../src/state/ConnectionProvider';
import { useEndpoint, usePolling } from '../../src/state/dataHooks';
import { useTheme } from '../../src/theme/ThemeProvider';
import { layout } from '../../src/theme/tokens';
import { ScreenHeader } from '../../src/ui/BrandHeader';
import { AppText, Button, Chip, Field, Panel, Screen } from '../../src/ui/components';
import { CodeChips, Collapsible, EndpointBody, FreshnessLine, Metric } from '../../src/ui/data';
import { ViewportScrollView } from '../../src/ui/nucleus/viewport';
import { WalletChart } from '../../src/ui/WalletChart';

type Section = 'positions' | 'activity' | 'stats';

function Segment<T extends string>({ items, value, onChange }: { items: { key: T; label: string }[]; value: T; onChange: (key: T) => void }): React.JSX.Element {
  const { colors } = useTheme();
  return (
    <View style={{ flexDirection: 'row', flexWrap: 'wrap', gap: 8 }} accessibilityRole="tablist">
      {items.map((item) => {
        const active = item.key === value;
        return (
          <Pressable
            key={item.key}
            onPress={() => onChange(item.key)}
            accessibilityRole="tab"
            accessibilityState={{ selected: active }}
            style={{
              minHeight: layout.minTouch,
              paddingHorizontal: 14,
              justifyContent: 'center',
              borderRadius: layout.radius,
              borderWidth: 1,
              borderColor: active ? colors.cyan : colors.line,
              backgroundColor: active ? colors.panel3 : colors.panel2,
            }}
          >
            <AppText variant="small" tone={active ? 'cyan' : 'muted'}>
              {item.label}
            </AppText>
          </Pressable>
        );
      })}
    </View>
  );
}

function signedUsd(value: number | null): string {
  if (value === null) return MISSING;
  return `${value > 0 ? '+' : value < 0 ? '-' : ''}${formatUsd(Math.abs(value))}`;
}

function toneOf(value: number | null): 'green' | 'red' | 'muted' {
  return value === null || value === 0 ? 'muted' : value > 0 ? 'green' : 'red';
}

function Hero({ wallet, period, onPeriod }: { wallet: WalletAccount; period: PnlPeriod; onPeriod: (p: PnlPeriod) => void }): React.JSX.Element {
  const change = periodChange(wallet, period);
  return (
    <Panel accent={toneOf(change) === 'muted' ? 'cyan' : toneOf(change)}>
      <AppText variant="label" tone="muted">
        {es.wallet.totalValue}
      </AppText>
      <AppText variant="title" style={{ fontSize: 34, lineHeight: 40 }} accessibilityLabel={`${es.wallet.totalValue} ${formatUsd(wallet.totalValueUsd)}`}>
        {wallet.totalValueUsd === null ? MISSING : formatUsd(wallet.totalValueUsd)}
      </AppText>
      {wallet.totalValueUsd === null ? (
        <AppText variant="small" tone="amber">
          {es.wallet.totalUnknown}
        </AppText>
      ) : null}
      <AppText tone={toneOf(change)}>
        {signedUsd(change)} <AppText tone="muted">{es.wallet.periodLabel[period]}</AppText>
      </AppText>
      <Segment items={PNL_PERIODS.map((p) => ({ key: p, label: es.wallet.periods[p] }))} value={period} onChange={onPeriod} />
      <WalletChart points={curvePoints(wallet.history)} tone={toneOf(change) === 'muted' ? 'cyan' : toneOf(change)} />
      <AppText variant="small" tone="faint">
        {es.wallet.curveNote}
      </AppText>
    </Panel>
  );
}

function Cash({ wallet }: { wallet: WalletAccount }): React.JSX.Element {
  return (
    <Panel title={es.wallet.cash} accent="blue">
      <AppText variant="title">{formatUsd(wallet.cashUsd)}</AppText>
      <Metric label={es.wallet.sol} value={wallet.solBalance === null ? null : `${formatNumber(wallet.solBalance)} SOL`} />
      <Metric label={es.wallet.solPrice} value={wallet.solPriceUsd === null ? null : formatUsd(wallet.solPriceUsd)} />
    </Panel>
  );
}

function Positions({ wallet }: { wallet: WalletAccount }): React.JSX.Element {
  if (wallet.positions.length === 0) {
    // No rows and no subtotal: the token-account lookup failed, so "no positions" would be invented.
    const unknown = wallet.positionsValueUsd === null;
    return (
      <AppText tone={unknown ? 'amber' : 'muted'} variant="small">
        {unknown ? es.wallet.positionsUnknown : es.wallet.noPositions}
      </AppText>
    );
  }
  return (
    <>
      {wallet.positions.map((p) => (
        <View key={p.mint} style={{ flexDirection: 'row', justifyContent: 'space-between', gap: 12, paddingVertical: 6 }}>
          <View style={{ flex: 1, gap: 2 }}>
            <AppText variant="heading">{p.symbol ?? shortAddress(p.mint)}</AppText>
            <AppText variant="small" tone="muted">
              {p.amount === null ? MISSING : formatNumber(p.amount)} {p.symbol ?? ''} · {shortAddress(p.mint)}
            </AppText>
          </View>
          <View style={{ alignItems: 'flex-end', gap: 2 }}>
            <AppText>{p.valueUsd === null ? MISSING : formatUsd(p.valueUsd)}</AppText>
            <AppText variant="small" tone={p.priceUsd === null ? 'amber' : 'muted'}>
              {p.priceUsd === null ? (p.priced ? es.wallet.noPrice : es.wallet.notPriced) : `${es.wallet.price} ${formatUsd(p.priceUsd)}`}
            </AppText>
          </View>
        </View>
      ))}
      <AppText variant="small" tone="faint">
        {es.wallet.positionsNote}
      </AppText>
    </>
  );
}

function Activity({ wallet }: { wallet: WalletAccount }): React.JSX.Element {
  if (wallet.activity.length === 0) {
    return (
      <AppText tone="muted" variant="small">
        {es.wallet.noActivity}
      </AppText>
    );
  }
  return (
    <>
      {wallet.activity.map((a, index) => (
        <View key={`${a.txHash ?? 'tx'}-${index}`} style={{ flexDirection: 'row', justifyContent: 'space-between', gap: 12, paddingVertical: 6 }}>
          <View style={{ flex: 1, gap: 2 }}>
            <AppText variant="heading">
              {es.wallet.activityType[a.type ?? ''] ?? a.type ?? MISSING} · {a.symbol ?? (a.mint ? shortAddress(a.mint) : MISSING)}
            </AppText>
            <AppText variant="small" tone="muted">
              {a.at === null ? MISSING : formatDateTime(a.at)}
            </AppText>
          </View>
          <View style={{ alignItems: 'flex-end', gap: 2 }}>
            <AppText>{a.costUsd === null ? MISSING : formatUsd(a.costUsd)}</AppText>
            <AppText variant="small" tone="muted">
              {a.tokenAmount === null ? MISSING : formatNumber(a.tokenAmount)}
            </AppText>
          </View>
        </View>
      ))}
    </>
  );
}

function Stats({ wallet }: { wallet: WalletAccount }): React.JSX.Element {
  return (
    <>
      {STATS_PERIODS.map((period) => {
        const s = wallet.stats[period];
        return (
          <View key={period} style={{ gap: 2, paddingVertical: 4 }}>
            <AppText variant="heading">{es.wallet.periodLabel[period]}</AppText>
            {s === null ? (
              <AppText variant="small" tone="muted">
                {es.wallet.notCollected}
              </AppText>
            ) : (
              <>
                <Metric label={es.wallet.winrate} value={s.winrate === null ? null : formatRatioPct(s.winrate)} />
                <Metric label={es.wallet.realized} value={s.realizedUsd === null ? null : signedUsd(s.realizedUsd)} />
                <Metric label={es.wallet.unrealized} value={s.unrealizedUsd === null ? null : signedUsd(s.unrealizedUsd)} />
                <Metric label={es.wallet.buysSells} value={s.buys === null && s.sells === null ? null : `${s.buys === null ? MISSING : formatNumber(s.buys)} / ${s.sells === null ? MISSING : formatNumber(s.sells)}`} />
              </>
            )}
          </View>
        );
      })}
      <AppText variant="small" tone="faint">
        {es.wallet.statsNote}
      </AppText>
    </>
  );
}

/**
 * Public addresses followed in this tab. Adding or removing one only edits that list on the server; the collector
 * picks it up on its next run outside campaigns. Never a private key or seed phrase (the server rejects them).
 */
function Watchlist({
  addresses,
  listError,
  onChanged,
}: {
  addresses: string[];
  listError: string | null;
  onChanged: () => Promise<void>;
}): React.JSX.Element {
  const { controller } = useConnection();
  const [draft, setDraft] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const change = async (action: 'add' | 'remove', address: string): Promise<void> => {
    setBusy(true);
    setError(null);
    try {
      await controller.changeWalletWatchlist(action, address);
      if (action === 'add') setDraft('');
      await onChanged();
    } catch (e) {
      const code = isApiError(e) ? e.code : null;
      setError(code !== null && code in es.wallet.watchErrors ? es.wallet.watchErrors[code as keyof typeof es.wallet.watchErrors] : es.wallet.watchFailed);
    } finally {
      setBusy(false);
    }
  };
  const valid = looksLikeSolanaAddress(draft);
  return (
    <Panel title={es.wallet.watchTitle} accent="blue">
      {listError !== null ? (
        <AppText variant="small" tone="amber">
          {listError in es.wallet.watchErrors ? es.wallet.watchErrors[listError as keyof typeof es.wallet.watchErrors] : listError}
        </AppText>
      ) : addresses.length === 0 ? (
        <AppText variant="small" tone="muted">
          {es.wallet.watchEmpty}
        </AppText>
      ) : (
        addresses.map((address) => (
          <View key={address} style={{ flexDirection: 'row', alignItems: 'center', justifyContent: 'space-between', gap: 8 }}>
            <AppText accessibilityLabel={address}>{shortAddress(address)}</AppText>
            <Button label={es.wallet.watchRemove} kind="secondary" disabled={busy} onPress={() => void change('remove', address)} />
          </View>
        ))
      )}
      <Field
        label={es.wallet.watchAdd}
        value={draft}
        onChangeText={setDraft}
        autoCapitalize="none"
        autoCorrect={false}
        placeholder={es.wallet.watchPlaceholder}
        error={draft.length > 0 && !valid ? es.wallet.watchErrors.INVALID_ADDRESS : error}
        hint={es.wallet.watchHint}
      />
      <Button label={es.wallet.watchAddButton} disabled={busy || !valid} onPress={() => void change('add', draft.trim())} />
    </Panel>
  );
}

function WalletBody({ view, onChanged }: { view: WalletView; onChanged: () => Promise<void> }): React.JSX.Element {
  const [selected, setSelected] = useState(0);
  const [period, setPeriod] = useState<PnlPeriod>('all');
  const [section, setSection] = useState<Section>('positions');
  if (view.status === 'UNAVAILABLE') {
    return (
      <>
        <Panel title={es.wallet.title} accent="amber">
          <AppText tone="muted">{view.reason === 'NOT_COLLECTED' ? es.wallet.notCollectedYet : es.wallet.invalidSnapshot}</AppText>
        </Panel>
        <Watchlist addresses={view.watchlist} listError={view.watchlistError} onChanged={onChanged} />
      </>
    );
  }
  if (view.wallets.length === 0) {
    return (
      <>
        <Panel title={es.wallet.title} accent="amber">
          <AppText tone="muted">{es.wallet.noWallets}</AppText>
          <CodeChips codes={view.errors} empty={MISSING} />
        </Panel>
        <Watchlist addresses={view.watchlist} listError={view.watchlistError} onChanged={onChanged} />
      </>
    );
  }
  const wallet = view.wallets[Math.min(selected, view.wallets.length - 1)]!;
  const warnings = [...view.errors, ...wallet.errors];
  return (
    <>
      {view.wallets.length > 1 ? (
        <Segment items={view.wallets.map((w, i) => ({ key: String(i), label: shortAddress(w.address) }))} value={String(selected)} onChange={(k) => setSelected(Number(k))} />
      ) : (
        <Chip label={`${es.wallet.address} ${shortAddress(wallet.address)}`} tone="cyan" accessibilityLabel={`${es.wallet.address} ${wallet.address}`} />
      )}
      <AppText variant="small" tone={view.snapshotStatus === 'COMPLETE' ? 'muted' : 'amber'}>
        {es.wallet.snapshot} {view.collectedAt === null ? MISSING : formatDateTime(view.collectedAt)}
        {view.snapshotStatus === 'COMPLETE' ? '' : ` · ${es.wallet.partial}`}
      </AppText>
      <Hero wallet={wallet} period={period} onPeriod={setPeriod} />
      <Cash wallet={wallet} />
      <Segment
        items={[
          { key: 'positions' as Section, label: `${es.wallet.positions} (${wallet.positions.length})` },
          { key: 'activity' as Section, label: es.wallet.activity },
          { key: 'stats' as Section, label: es.wallet.stats },
        ]}
        value={section}
        onChange={setSection}
      />
      <Panel accent="violet">
        {section === 'positions' ? <Positions wallet={wallet} /> : section === 'activity' ? <Activity wallet={wallet} /> : <Stats wallet={wallet} />}
      </Panel>
      {warnings.length > 0 ? (
        <Collapsible title={`${es.wallet.warnings} (${warnings.length})`}>
          <CodeChips codes={warnings} empty={MISSING} />
        </Collapsible>
      ) : null}
      <Watchlist addresses={view.watchlist} listError={view.watchlistError} onChanged={onChanged} />
      <AppText variant="small" tone="faint">
        {es.wallet.readOnlyNote}
      </AppText>
    </>
  );
}

export default function WalletScreen(): React.JSX.Element {
  const { colors } = useTheme();
  const wallet = useEndpoint({ key: 'wallet', path: DATA_ROUTES.wallet, parse: parseWallet });
  const [refreshing, setRefreshing] = useState(false);
  const refresh = useCallback(() => wallet.refresh(), [wallet]);
  usePolling(refresh);
  return (
    <Screen>
      <ViewportScrollView
        contentContainerStyle={{ padding: layout.gutter, gap: 12 }}
        refreshControl={
          <RefreshControl
            refreshing={refreshing}
            onRefresh={() => {
              setRefreshing(true);
              void refresh().finally(() => setRefreshing(false));
            }}
            colors={[colors.cyan]}
            progressBackgroundColor={colors.panel}
            tintColor={colors.cyan}
          />
        }
      >
        <ScreenHeader title={es.wallet.title} />
        <FreshnessLine freshness={wallet.freshness} fetchedAt={wallet.fetchedAt} />
        <EndpointBody data={wallet.data} error={wallet.error} onRetry={() => void wallet.refresh()}>
          {(view) => <WalletBody view={view} onChanged={refresh} />}
        </EndpointBody>
      </ViewportScrollView>
    </Screen>
  );
}
