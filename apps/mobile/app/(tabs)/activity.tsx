import { useRouter } from 'expo-router';
import React, { useCallback, useMemo, useState } from 'react';
import { FlatList, Pressable, RefreshControl, View } from 'react-native';

import { DATA_ROUTES, LIMITS } from '../../src/api/types';
import { ALL, applyFilter, countByCategory, filterOptions } from '../../src/data/activityFilter';
import { formatSmartTime, MISSING } from '../../src/data/format';
import type { EventView, TokenView } from '../../src/data/model';
import { parseActivity } from '../../src/data/parsers';
import { es } from '../../src/i18n/es';
import { useEndpoint, usePolling } from '../../src/state/dataHooks';
import { useRunContext, useRunSnapshot } from '../../src/state/RunProvider';
import { useTokenList } from '../../src/state/tokenList';
import { useTheme } from '../../src/theme/ThemeProvider';
import { layout } from '../../src/theme/tokens';
import { ScreenHeader } from '../../src/ui/BrandHeader';
import { AppText, Screen } from '../../src/ui/components';
import { TokenAvatar } from '../../src/ui/TokenAvatar';
import { ErrorBlock, LoadingBlock, MissingText, RunBar, StatusChip } from '../../src/ui/data';

const EventRow = React.memo(function EventRow({ event, meta, onOpen }: { event: EventView; meta: TokenView | undefined; onOpen: (token: string) => void }): React.JSX.Element {
  const { colors } = useTheme();
  const token = event.token;
  const icon = es.activity.icons[event.category ?? ''] ?? '·';
  const reasons = event.reasons?.slice(0, 2).join(' · ');
  const label = `${event.type ?? es.activity.noType}, ${event.status ?? MISSING}, ${event.component ?? ''} ${formatSmartTime(event.timestamp)}`;
  const body = (
    <View style={{ flexDirection: 'row', gap: 10 }} importantForAccessibility="no-hide-descendants">
      <AppText tone="cyan" style={{ width: 20, textAlign: 'center' }}>
        {icon}
      </AppText>
      <View style={{ flex: 1, gap: 4 }}>
        <View style={{ flexDirection: 'row', flexWrap: 'wrap', alignItems: 'center', gap: 8 }}>
          <AppText variant="heading">{event.type ?? es.activity.noType}</AppText>
          <StatusChip status={event.status} />
        </View>
        <AppText variant="small" tone="muted">
          {event.component ?? event.source ?? 'system'} · {formatSmartTime(event.timestamp)}
        </AppText>
        {token ? (
          <View style={{ flexDirection: 'row', alignItems: 'center', gap: 6 }}>
            <TokenAvatar symbol={meta?.symbol ?? null} name={meta?.name ?? null} logoUrl={meta?.logoUrl ?? null} size={22} />
            <AppText variant="small" tone="cyan" numberOfLines={1} ellipsizeMode="middle" style={{ flexShrink: 1 }}>
              {meta?.symbol ? `${meta.symbol} · ${token}` : token}
            </AppText>
          </View>
        ) : null}
        {reasons ? (
          <AppText variant="small" tone="faint">
            {reasons}
          </AppText>
        ) : null}
      </View>
    </View>
  );
  const style = { minHeight: layout.minTouch, padding: 10, borderWidth: 1, borderRadius: layout.radius, borderColor: colors.line, backgroundColor: colors.panel } as const;
  if (!token) {
    return (
      <View accessible accessibilityLabel={label} style={style}>
        {body}
      </View>
    );
  }
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={`${label}. ${es.activity.openToken}`}
      accessibilityHint={es.activity.openToken}
      onPress={() => onOpen(token)}
      style={({ pressed }) => [style, { opacity: pressed ? 0.75 : 1 }]}
    >
      {body}
    </Pressable>
  );
});

export default function ActivityScreen(): React.JSX.Element {
  const router = useRouter();
  const { colors } = useTheme();
  const { refreshRuns } = useRunContext();
  const snapshot = useRunSnapshot();
  const activity = useEndpoint({
    key: 'activity',
    path: DATA_ROUTES.activity,
    query: { limit: LIMITS.activity.default },
    parse: parseActivity,
  });
  // Logos/symbols of the tokens that events mention come from the shared tokens-list cache (the newest evaluation per token).
  const tokenList = useTokenList();
  const tokenMeta = useMemo(() => new Map((tokenList.data?.tokens ?? []).flatMap((t) => (t.address !== null ? [[t.address, t] as const, [t.id, t] as const] : [[t.id, t] as const]))), [tokenList.data]);
  const [filter, setFilter] = useState<string>(ALL);
  const [refreshing, setRefreshing] = useState(false);

  const refreshAll = useCallback(() => Promise.all([refreshRuns(), activity.refresh()]), [refreshRuns, activity]);
  usePolling(refreshAll);

  const events = activity.data?.events ?? null;
  const options = useMemo(() => (activity.data ? filterOptions(activity.data) : [ALL]), [activity.data]);
  const counts = useMemo(() => countByCategory(events ?? []), [events]);
  const visible = useMemo(() => applyFilter(events ?? [], options.includes(filter) ? filter : ALL), [events, filter, options]);

  const openToken = useCallback(
    (id: string) => router.push({ pathname: '/token/[id]', params: { id } }),
    [router],
  );

  const header = (
    <View style={{ gap: 12, paddingBottom: 12 }}>
      <ScreenHeader title={es.activity.title} />
      <RunBar freshness={activity.freshness} fetchedAt={activity.fetchedAt} />
      {activity.data ? (
        <View accessibilityRole="radiogroup" accessibilityLabel={es.activity.filters} style={{ flexDirection: 'row', flexWrap: 'wrap', gap: 6 }}>
          {options.map((option) => {
            const selected = (options.includes(filter) ? filter : ALL) === option;
            const name = es.activity.categories[option] ?? option;
            const count = counts[option] ?? 0;
            return (
              <Pressable
                key={option}
                accessibilityRole="radio"
                accessibilityState={{ selected }}
                accessibilityLabel={`${name}, ${count} ${es.activity.count}`}
                onPress={() => setFilter(option)}
                style={{
                  minHeight: 44,
                  paddingHorizontal: 12,
                  justifyContent: 'center',
                  borderWidth: 1,
                  borderRadius: layout.radius,
                  borderColor: selected ? colors.cyan : colors.line,
                  backgroundColor: selected ? colors.panel3 : colors.panel2,
                }}
              >
                <AppText variant="small" tone={selected ? 'cyan' : 'text'} importantForAccessibility="no">
                  {selected ? '✓ ' : ''}
                  {name} {count}
                </AppText>
              </Pressable>
            );
          })}
        </View>
      ) : null}
    </View>
  );

  let empty: React.ReactNode = null;
  if (snapshot.selectedRunId !== null) {
    if (activity.data === null) {
      empty = activity.error ? <ErrorBlock code={activity.error} onRetry={() => void activity.refresh()} /> : <LoadingBlock />;
    } else if (events === null) {
      empty = <MissingText />;
    } else {
      empty = <AppText tone="muted">{events.length === 0 ? es.activity.emptyRun : es.activity.empty}</AppText>;
    }
  }

  return (
    <Screen>
      <FlatList
        data={visible}
        keyExtractor={(event) => event.id}
        renderItem={({ item }) => <EventRow event={item} meta={item.token === null ? undefined : tokenMeta.get(item.token)} onOpen={openToken} />}
        ItemSeparatorComponent={() => <View style={{ height: 8 }} />}
        ListHeaderComponent={header}
        ListEmptyComponent={empty ? <>{empty}</> : undefined}
        contentContainerStyle={{ padding: layout.gutter }}
        initialNumToRender={12}
        windowSize={7}
        refreshControl={
          <RefreshControl
            refreshing={refreshing}
            onRefresh={() => {
              setRefreshing(true);
              void refreshAll().finally(() => setRefreshing(false));
            }}
            colors={[colors.cyan]}
            progressBackgroundColor={colors.panel}
            tintColor={colors.cyan}
          />
        }
      />
    </Screen>
  );
}
