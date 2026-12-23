import { DATA_ROUTES } from '../api/types';
import { parseTokens } from '../data/parsers';
import { useEndpoint, type EndpointResult } from './dataHooks';
import type { TokensView } from '../data/model';

/** The API caps `limit` at 200. 100 keeps polled payloads small while leaving room to search. */
export const TOKENS_LIMIT = 100;

/**
 * The tokens list of the selected run. Tokens, Inicio ("Último token evaluado") and Actividad (logos of the tokens that events
 * mention) share one cache entry, so opening several of them costs one request per refresh.
 */
export function useTokenList(): EndpointResult<TokensView> {
  return useEndpoint({
    key: 'tokens',
    path: DATA_ROUTES.tokens,
    query: { limit: TOKENS_LIMIT },
    parse: parseTokens,
  });
}
