import { useRouter } from 'expo-router';
import React, { useCallback, useMemo, useState } from 'react';
import { FlatList, Pressable, RefreshControl, View } from 'react-native';

import { formatAge, formatSmartTime, formatRatioPct, MISSING } from '../../src/data/format';
import type { TokenView } from '../../src/data/model';
import { componentStatusCounts, filterTokens, tokenTitle, uniqueTokens } from '../../src/data/tokenSummary';
import { es } from '../../src/i18n/es';
import { usePolling } from '../../src/state/dataHooks';
import { useRunContext, useRunSnapshot } from '../../src/state/RunProvider';
import { TOKENS_LIMIT, useTokenList } from '../../src/state/tokenList';
import { useTheme } from '../../src/theme/ThemeProvider';
import { layout } from '../../src/theme/tokens';
import { ScreenHeader } from '../../src/ui/BrandHeader';
import { AppText, Chip, Field, Screen } from '../../src/ui/components';
import { TokenAvatar } from '../../src/ui/TokenAvatar';
import { ChipRow, ErrorBlock, LoadingBlock, MissingText, RunBar, StatusChip } from '../../src/ui/data';

const TokenRow = React.memo(function TokenRow({ token, now, onOpen }: { token: TokenView; now: number; onOpen: (id: string) => void }): React.JSX.Element {
  const { colors } = useTheme();
  const title = tokenTitle(token);
  const counts = componentStatusCounts(token);
  const age = token.freshness === null ? MISSING : `${formatAge(token.freshness, now)} (${formatSmartTime(token.freshness)})`;
  const label = `${title ?? es.tokens.noSymbol} ${token.shortAddress ?? ''}, ${token.chain ?? ''}`;
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={`${label}. ${es.tokens.openDetail}`}
      onPress={() => onOpen(token.id)}
      style={({ pressed }) => ({
        minHeight: layout.minTouch,
        padding: 10,
        gap: 6,
        borderWidth: 1,
        borderRadius: layout.radius,
        borderColor: colors.line,
        backgroundColor: colors.panel,
        opacity: pressed ? 0.75 : 1,
      })}
    >
      <View style={{ flexDirection: 'row', gap: 10 }} importantForAccessibility="no-hide-descendants">
        <TokenAvatar symbol={token.symbol} name={token.name} logoUrl={token.logoUrl} size={36} />
        <View style={{ flex: 1, minWidth: 0, gap: 6 }}>
          <View style={{ flexDirection: 'row', justifyContent: 'space-between', alignItems: 'baseline', gap: 8 }}>
            <AppText variant="heading" tone={title ? 'text' : 'faint'} numberOfLines={1} style={{ flexShrink: 1 }}>
              {title ?? es.tokens.noSymbol}
            </AppText>
            {token.shortAddress ? (
              <AppText variant="small" tone="cyan">
                {token.shortAddress}
              </AppText>
            ) : (
              <MissingText />
            )}
          </View>
          <ChipRow>
            <Chip label={token.chain ? `${token.chain}${token.network ? `/${token.network}` : ''}` : MISSING} tone={token.chain ? 'muted' : 'red'} />
            <StatusChip status={token.decision} prefix={es.tokens.decision} />
            <StatusChip status={token.risk} prefix={es.tokens.risk} />
          </ChipRow>
          <AppText variant="small" tone="muted">
            {es.tokens.evidence}: {formatRatioPct(token.coverage)}
            {counts === null ? ` · ${MISSING}` : ` · ${counts.map((c) => `${c.status} ${c.count}`).join(' · ')}`}
          </AppText>
          <AppText variant="small" tone="muted">
            {es.tokens.freshness}: {age}
          </AppText>
        </View>
      </View>
    </Pressable>
  );
});

export default function TokensScreen(): React.JSX.Element {
  const router = useRouter();
  const { colors } = useTheme();
  const { refreshRuns } = useRunContext();
  const snapshot = useRunSnapshot();
  const tokens = useTokenList();
  const [query, setQuery] = useState('');
  const [refreshing, setRefreshing] = useState(false);

  const refreshAll = useCallback(() => Promise.all([refreshRuns(), tokens.refresh()]), [refreshRuns, tokens]);
  usePolling(refreshAll);

  const loaded = tokens.data?.tokens ?? null;
  const all = useMemo(() => (loaded === null ? null : uniqueTokens(loaded)), [loaded]);
  const shown = useMemo(() => (all === null ? [] : filterTokens(all, query)), [all, query]);
  const openToken = useCallback(
    (id: string) => router.push({ pathname: '/token/[id]', params: { id } }),
    [router],
  );

  const header = (
    <View style={{ gap: 12, paddingBottom: 12 }}>
      <ScreenHeader title={es.tokens.title} />
      <RunBar freshness={tokens.freshness} fetchedAt={tokens.fetchedAt} />
      {all !== null ? (
        <>
          <Field
            label={es.tokens.search}
            hint={es.tokens.searchHint}
            placeholder={es.tokens.searchPlaceholder}
            value={query}
            onChangeText={setQuery}
            returnKeyType="search"
            clearButtonMode="while-editing"
          />
          <AppText variant="small" tone="muted" accessibilityLiveRegion="polite">
            {shown.length} {es.tokens.shown} {all.length} · {es.tokens.limitNote} {TOKENS_LIMIT} {es.tokens.limitNote2}
          </AppText>
        </>
      ) : null}
    </View>
  );

  let empty: React.ReactNode = null;
  if (snapshot.selectedRunId !== null) {
    if (tokens.data === null) {
      empty = tokens.error ? <ErrorBlock code={tokens.error} onRetry={() => void tokens.refresh()} /> : <LoadingBlock />;
    } else if (all === null) {
      empty = <MissingText />;
    } else {
      empty = <AppText tone="muted">{all.length === 0 ? es.tokens.empty : es.tokens.noResults}</AppText>;
    }
  }

  return (
    <Screen>
      <FlatList
        data={shown}
        keyExtractor={(token) => token.id}
        renderItem={({ item }) => <TokenRow token={item} now={tokens.now} onOpen={openToken} />}
        ItemSeparatorComponent={() => <View style={{ height: 8 }} />}
        ListHeaderComponent={header}
        ListEmptyComponent={empty ? <>{empty}</> : undefined}
        contentContainerStyle={{ padding: layout.gutter }}
        keyboardShouldPersistTaps="handled"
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
