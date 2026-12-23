import { matchesQuery } from './format';
import type { TokenView } from './model';

const ORDER = ['AVAILABLE', 'PARTIAL', 'PENDING', 'DEGRADED', 'MISSING', 'UNAVAILABLE'];

/** "AVAILABLE 1 · PARTIAL 4 · MISSING 2" from `component_statuses`; null when the payload has none. */
export function componentStatusCounts(token: TokenView): { status: string; count: number }[] | null {
  if (token.componentStatuses === null) return null;
  const counts = new Map<string, number>();
  for (const status of Object.values(token.componentStatuses)) {
    const key = status.toUpperCase();
    counts.set(key, (counts.get(key) ?? 0) + 1);
  }
  return [...counts.entries()]
    .sort(([a], [b]) => {
      const ia = ORDER.indexOf(a);
      const ib = ORDER.indexOf(b);
      return (ia === -1 ? 99 : ia) - (ib === -1 ? 99 : ib) || a.localeCompare(b);
    })
    .map(([status, count]) => ({ status, count }));
}

/** Primary title of a token row: symbol, else name, else null (the UI then shows its "no symbol" marker). */
export function tokenTitle(token: TokenView): string | null {
  return token.symbol ?? token.name;
}

/** Client-side search over the loaded list: symbol, name, address, the server's short address and the id. */
export function filterTokens(tokens: TokenView[], query: string): TokenView[] {
  return tokens.filter((t) => matchesQuery([t.symbol, t.name, t.address, t.shortAddress, t.id], query));
}

/**
 * `/tokens` lists ledger evaluations newest first, so one token can appear several times. The detail endpoint
 * always returns the latest evaluation of a token, so the list keeps only the first (newest) row per id.
 */
export function uniqueTokens(tokens: TokenView[]): TokenView[] {
  const seen = new Set<string>();
  const out: TokenView[] = [];
  for (const token of tokens) {
    if (seen.has(token.id)) continue;
    seen.add(token.id);
    out.push(token);
  }
  return out;
}
