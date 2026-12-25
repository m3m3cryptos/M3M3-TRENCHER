/**
 * Wallet tab: the owner's wallets bound to the GMGN API key, as the last collector snapshot (read-only).
 * Values the server leaves null stay null: an unpriced position or a missing period is never shown as 0.
 */
import { asEpoch } from './format';

type Rec = Record<string, unknown>;
const isRec = (v: unknown): v is Rec => typeof v === 'object' && v !== null && !Array.isArray(v);
const num = (v: unknown): number | null => (typeof v === 'number' && Number.isFinite(v) ? v : null);
const str = (v: unknown): string | null => (typeof v === 'string' && v.trim() !== '' ? v : null);

export const PNL_PERIODS = ['1d', '7d', '30d', 'all'] as const;
export type PnlPeriod = (typeof PNL_PERIODS)[number];
export const STATS_PERIODS = ['7d', '30d'] as const;
export type StatsPeriod = (typeof STATS_PERIODS)[number];

export interface WalletPnl {
  realizedUsd: number | null;
  unrealizedUsd: number | null;
  totalUsd: number | null;
  costUsd: number | null;
}

export interface WalletStats {
  realizedUsd: number | null;
  unrealizedUsd: number | null;
  winrate: number | null;
  costUsd: number | null;
  buys: number | null;
  sells: number | null;
}

export interface WalletPosition {
  mint: string;
  symbol: string | null;
  amount: number | null;
  priceUsd: number | null;
  valueUsd: number | null;
  /** False when the token was past the pricing cap: no price was requested. */
  priced: boolean;
}

export interface WalletActivity {
  txHash: string | null;
  type: string | null;
  mint: string | null;
  symbol: string | null;
  tokenAmount: number | null;
  costUsd: number | null;
  at: string | null;
}

export interface WalletAccount {
  address: string;
  solBalance: number | null;
  solPriceUsd: number | null;
  cashUsd: number | null;
  positions: WalletPosition[];
  positionsValueUsd: number | null;
  /** Null when any part (cash or a position) is unpriced: a partial sum is never the wallet's value. */
  totalValueUsd: number | null;
  pnl: Record<PnlPeriod, WalletPnl | null>;
  stats: Record<StatsPeriod, WalletStats | null>;
  activity: WalletActivity[];
  errors: string[];
  /** [epoch ms, total value or null] from oldest to newest. */
  history: [number, number | null][];
}

export type WalletView =
  | { status: 'UNAVAILABLE'; reason: string | null; watchlist: string[]; watchlistError: string | null }
  | {
      status: 'AVAILABLE';
      /** This account's public addresses added from the app (the collector includes them from its next run). */
      watchlist: string[];
      /** Set when the server could not read the stored list (then `watchlist` is empty, not "nothing added"). */
      watchlistError: string | null;
      snapshotStatus: string | null;
      collectedAt: string | null;
      ageSeconds: number | null;
      errors: string[];
      wallets: WalletAccount[];
    };

function strings(v: unknown): string[] {
  return Array.isArray(v) ? v.filter((x): x is string => typeof x === 'string') : [];
}

function pnl(v: unknown): WalletPnl | null {
  return isRec(v)
    ? { realizedUsd: num(v.realized_usd), unrealizedUsd: num(v.unrealized_usd), totalUsd: num(v.total_usd), costUsd: num(v.cost_usd) }
    : null;
}

function stats(v: unknown): WalletStats | null {
  if (!isRec(v)) return null;
  const winrate = num(v.winrate);
  return {
    realizedUsd: num(v.realized_usd),
    unrealizedUsd: num(v.unrealized_usd),
    winrate: winrate !== null && winrate >= 0 && winrate <= 1 ? winrate : null,
    costUsd: num(v.cost_usd),
    buys: num(v.buys),
    sells: num(v.sells),
  };
}

function account(v: Rec, history: unknown): WalletAccount | null {
  const address = str(v.address);
  if (address === null) return null;
  const pnlRec = isRec(v.pnl) ? v.pnl : {};
  const statsRec = isRec(v.stats) ? v.stats : {};
  const points = Array.isArray(history)
    ? history.flatMap((p): [number, number | null][] => {
        if (!Array.isArray(p)) return [];
        const at = asEpoch(p[0]);
        return at === null ? [] : [[at, num(p[1])]];
      })
    : [];
  return {
    address,
    solBalance: num(v.sol_balance),
    solPriceUsd: num(v.sol_price_usd),
    cashUsd: num(v.cash_usd),
    positions: (Array.isArray(v.positions) ? v.positions : []).flatMap((p): WalletPosition[] =>
      isRec(p) && str(p.mint) !== null
        ? [{ mint: str(p.mint) as string, symbol: str(p.symbol), amount: num(p.amount), priceUsd: num(p.price_usd), valueUsd: num(p.value_usd), priced: p.priced !== false }]
        : [],
    ),
    positionsValueUsd: num(v.positions_value_usd),
    totalValueUsd: num(v.total_value_usd),
    pnl: { '1d': pnl(pnlRec['1d']), '7d': pnl(pnlRec['7d']), '30d': pnl(pnlRec['30d']), all: pnl(pnlRec.all) },
    stats: { '7d': stats(statsRec['7d']), '30d': stats(statsRec['30d']) },
    activity: (Array.isArray(v.activity) ? v.activity : []).flatMap((a): WalletActivity[] =>
      isRec(a)
        ? [{ txHash: str(a.tx_hash), type: str(a.type), mint: str(a.mint), symbol: str(a.symbol), tokenAmount: num(a.token_amount), costUsd: num(a.cost_usd), at: str(a.at_utc) }]
        : [],
    ),
    errors: strings(v.errors),
    history: points.sort((a, b) => a[0] - b[0]),
  };
}

export function parseWallet(raw: unknown): WalletView {
  const r = isRec(raw) ? raw : {};
  const watchlist = strings(r.watchlist);
  const watchlistError = str(r.watchlist_error);
  if (r.status !== 'AVAILABLE') return { status: 'UNAVAILABLE', reason: str(r.reason), watchlist, watchlistError };
  const history = isRec(r.history) ? r.history : {};
  const wallets = (Array.isArray(r.wallets) ? r.wallets : []).flatMap((w) => {
    if (!isRec(w)) return [];
    const parsed = account(w, history[str(w.address) ?? '']);
    return parsed === null ? [] : [parsed];
  });
  return {
    status: 'AVAILABLE',
    watchlist,
    watchlistError,
    snapshotStatus: str(r.snapshot_status),
    collectedAt: str(r.collected_at_utc),
    ageSeconds: num(r.age_seconds),
    errors: strings(r.errors),
    wallets,
  };
}

const BASE58 = /^[1-9A-HJ-NP-Za-km-z]{32,44}$/;

/**
 * Quick client-side check before sending: base58, 32-44 characters (a public key). The server decodes and accepts
 * only 32-byte addresses, so a private key (64 bytes, ~88 chars) or a seed phrase is always rejected.
 */
export function looksLikeSolanaAddress(value: string): boolean {
  return BASE58.test(value.trim());
}

/** Solana address as first 4 + ... + last 4 (project display convention). */
export function shortAddress(address: string): string {
  return address.length > 12 ? `${address.slice(0, 4)}...${address.slice(-4)}` : address;
}

/** History points usable for the curve: only known values. Fewer than two means "no curve yet". */
export function curvePoints(history: [number, number | null][]): [number, number][] {
  return history.filter((p): p is [number, number] => p[1] !== null);
}

/** Change over the period from the profits endpoint; null when the period was not collected. */
export function periodChange(wallet: WalletAccount, period: PnlPeriod): number | null {
  return wallet.pnl[period]?.totalUsd ?? null;
}
