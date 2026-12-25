import { ApiError, isApiError, mapHttpError, parseRetryAfter } from './errors';
import {
  POST_PATHS,
  ROUTES,
  isCapabilities,
  isTokenPair,
  type Capabilities,
  type TokenPair,
} from './types';

/**
 * Typed fetch wrapper for the M3M3 mobile API.
 *
 * Rules enforced here (and by __tests__/no-writes.static.test.ts):
 *  - The only HTTP methods are GET and POST, and POST is only allowed for auth/login,
 *    auth/refresh, auth/logout and the Wallet watchlist (a list of public addresses; never keys,
 *    never funds). Everything else is a read.
 *  - The access token lives in memory only. The refresh token lives in secure storage.
 *  - Refresh is single-flight: at most ONE refresh request is ever in flight. The server treats
 *    two parallel refreshes with the same token as token theft and revokes the whole session.
 *  - The new refresh token is persisted before the new access token is used.
 */

type HttpMethod = 'GET' | 'POST';

export interface RefreshTokenStore {
  get(): Promise<string | null>;
  set(token: string): Promise<void>;
  clear(): Promise<void>;
}

export interface ApiClientOptions {
  baseUrl: string;
  tokenStore: RefreshTokenStore;
  fetchImpl?: typeof fetch;
  /** Per-request timeout. Default 10 s. */
  timeoutMs?: number;
  /** Injectable for tests. */
  sleep?: (ms: number) => Promise<void>;
  /** Automatic retries for BUSY / RATE_LIMITED on idempotent calls (GET, login). Default 2. */
  maxAutoRetries?: number;
  /** Longest Retry-After (seconds) that is waited out automatically. Longer ones are surfaced. Default 10. */
  maxAutoRetryWaitSeconds?: number;
  /** Called once when the session is definitively gone (refresh rejected or no refresh token). */
  onSessionExpired?: () => void;
}

export interface GetOptions {
  query?: Record<string, string | number | undefined>;
  signal?: AbortSignal;
}

interface SendOptions {
  token?: string | null;
  body?: unknown;
  query?: Record<string, string | number | undefined>;
  signal?: AbortSignal;
  autoRetry?: boolean;
}

const defaultSleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

export function assertRequestAllowed(method: string, path: string): asserts method is HttpMethod {
  if (!path.startsWith('/api/v1/') || path.includes('..') || path.includes('//') || path.includes('?')) {
    throw new ApiError('FORBIDDEN_REQUEST', { message: 'path outside /api/v1' });
  }
  if (method === 'GET') return;
  if (method === 'POST' && POST_PATHS.includes(path)) return;
  throw new ApiError('FORBIDDEN_REQUEST', { message: `${method} ${path} is not allowed` });
}

function buildQuery(query: SendOptions['query']): string {
  if (!query) return '';
  const parts: string[] = [];
  for (const [key, value] of Object.entries(query)) {
    if (value === undefined) continue;
    parts.push(`${encodeURIComponent(key)}=${encodeURIComponent(String(value))}`);
  }
  return parts.length > 0 ? `?${parts.join('&')}` : '';
}

export class ApiClient {
  readonly baseUrl: string;
  private readonly tokenStore: RefreshTokenStore;
  private readonly fetchImpl: typeof fetch;
  private readonly timeoutMs: number;
  private readonly sleep: (ms: number) => Promise<void>;
  private readonly maxAutoRetries: number;
  private readonly maxAutoRetryWaitSeconds: number;
  private readonly onSessionExpired?: () => void;

  /** Access token: memory only, never persisted. */
  private accessToken: string | null = null;
  /** Newest refresh token seen this process (mirror of secure storage, used if a write fails). */
  private refreshToken: string | null = null;
  private refreshInFlight: Promise<void> | null = null;

  constructor(options: ApiClientOptions) {
    this.baseUrl = options.baseUrl.replace(/\/+$/, '');
    this.tokenStore = options.tokenStore;
    this.fetchImpl = options.fetchImpl ?? ((input, init) => fetch(input, init));
    this.timeoutMs = options.timeoutMs ?? 10_000;
    this.sleep = options.sleep ?? defaultSleep;
    this.maxAutoRetries = options.maxAutoRetries ?? 2;
    this.maxAutoRetryWaitSeconds = options.maxAutoRetryWaitSeconds ?? 10;
    this.onSessionExpired = options.onSessionExpired;
  }

  get hasAccessToken(): boolean {
    return this.accessToken !== null;
  }

  // ---- public, unauthenticated -------------------------------------------------------------

  async capabilities(signal?: AbortSignal): Promise<Capabilities> {
    const body = await this.sendWithBackoff('GET', ROUTES.capabilities, { signal, autoRetry: true });
    if (!isCapabilities(body)) throw new ApiError('INVALID_RESPONSE', { message: 'capabilities shape' });
    return body;
  }

  // ---- auth --------------------------------------------------------------------------------

  /** Exchanges credentials for a session. The password is only held by the caller's stack frame. */
  async login(username: string, password: string): Promise<void> {
    const body = await this.sendWithBackoff('POST', ROUTES.login, {
      body: { username, password },
      autoRetry: true,
    });
    await this.adoptPair(body);
  }

  /**
   * Restores a session from the stored refresh token (app start). Uses the same single-flight
   * path as 401-triggered refreshes.
   */
  async restoreSession(): Promise<void> {
    await this.refresh();
  }

  /**
   * Revokes the server session (best effort) and ALWAYS wipes local session material.
   */
  async logout(): Promise<void> {
    try {
      await this.serverLogout();
    } catch {
      // Network down, session already gone, server busy: the local wipe below still happens.
    } finally {
      this.accessToken = null;
      this.refreshToken = null;
    }
    try {
      await this.tokenStore.clear();
    } catch {
      throw new ApiError('STORAGE_ERROR', { message: 'could not clear stored session' });
    }
  }

  private async serverLogout(): Promise<void> {
    const attempt = (token: string): Promise<unknown> =>
      this.send('POST', ROUTES.logout, { token, autoRetry: false });
    if (this.accessToken) {
      try {
        await attempt(this.accessToken);
        return;
      } catch (error) {
        if (!(isApiError(error) && error.code === 'UNAUTHORIZED')) throw error;
      }
    }
    // Access token missing or expired: refresh once (single-flight), then revoke for real.
    await this.refresh();
    if (this.accessToken) await attempt(this.accessToken);
  }

  // ---- authenticated reads -----------------------------------------------------------------

  async get<T = unknown>(path: string, options: GetOptions = {}): Promise<T> {
    const sendOptions = { query: options.query, signal: options.signal, autoRetry: true };
    let tokenUsed = this.accessToken;
    if (tokenUsed === null) {
      await this.refresh();
      tokenUsed = this.accessToken;
      if (tokenUsed === null) throw new ApiError('SESSION_EXPIRED');
    }
    try {
      return (await this.sendWithBackoff('GET', path, { ...sendOptions, token: tokenUsed })) as T;
    } catch (error) {
      if (!(isApiError(error) && error.code === 'UNAUTHORIZED')) throw error;
      // Another request may already have refreshed while ours was in flight: then just retry.
      if (this.accessToken === null || this.accessToken === tokenUsed) {
        await this.refresh();
      }
      const fresh = this.accessToken;
      if (fresh === null) throw new ApiError('SESSION_EXPIRED');
      try {
        return (await this.sendWithBackoff('GET', path, { ...sendOptions, token: fresh })) as T;
      } catch (second) {
        if (isApiError(second) && second.code === 'UNAUTHORIZED') {
          // A just-refreshed token was rejected: the session was revoked server-side.
          await this.expireSession();
          throw new ApiError('SESSION_EXPIRED', { status: 401 });
        }
        throw second;
      }
    }
  }

  /**
   * Add or remove one public Solana address in the Wallet watchlist. Not retried automatically (it is a write);
   * one refresh-and-retry on an expired access token, like `get`.
   */
  async changeWalletWatchlist(action: 'add' | 'remove', address: string): Promise<unknown> {
    const options = { body: { action, address }, autoRetry: false };
    if (this.accessToken === null) await this.refresh();
    const tokenUsed = this.accessToken;
    if (tokenUsed === null) throw new ApiError('SESSION_EXPIRED');
    try {
      return await this.sendWithBackoff('POST', ROUTES.walletWatchlist, { ...options, token: tokenUsed });
    } catch (error) {
      if (!(isApiError(error) && error.code === 'UNAUTHORIZED')) throw error;
      if (this.accessToken === null || this.accessToken === tokenUsed) await this.refresh();
      const fresh = this.accessToken;
      if (fresh === null) throw new ApiError('SESSION_EXPIRED');
      return await this.sendWithBackoff('POST', ROUTES.walletWatchlist, { ...options, token: fresh });
    }
  }

  /**
   * Bearer token for the APK download (the one non-JSON transfer; the native updater performs it).
   * Reuses the single-flight refresh: when there is no access token, or the caller says the one it used was
   * rejected (`staleToken`) and nobody refreshed since, it refreshes once; otherwise it returns the current token.
   */
  async accessTokenForDownload(staleToken: string | null = null): Promise<string> {
    if (this.accessToken === null || (staleToken !== null && this.accessToken === staleToken)) {
      await this.refresh();
    }
    if (this.accessToken === null) throw new ApiError('SESSION_EXPIRED');
    return this.accessToken;
  }

  // ---- single-flight refresh ---------------------------------------------------------------

  private refresh(): Promise<void> {
    if (this.refreshInFlight === null) {
      this.refreshInFlight = this.performRefresh().finally(() => {
        this.refreshInFlight = null;
      });
    }
    return this.refreshInFlight;
  }

  private async performRefresh(): Promise<void> {
    const refreshToken = this.refreshToken ?? (await this.tokenStore.get());
    if (!refreshToken) {
      await this.expireSession();
      throw new ApiError('SESSION_EXPIRED');
    }
    let body: unknown;
    try {
      // autoRetry is off on purpose: a refresh may have rotated the token before failing.
      body = await this.send('POST', ROUTES.refresh, { body: { refresh_token: refreshToken }, autoRetry: false });
    } catch (error) {
      if (isApiError(error) && error.code === 'INVALID_REFRESH_TOKEN') {
        await this.expireSession();
        throw new ApiError('SESSION_EXPIRED', { status: error.status });
      }
      throw error; // transport / BUSY / RATE_LIMITED: session is kept, caller decides
    }
    if (!isTokenPair(body)) {
      // The server may have rotated the token already; we cannot trust our copy any more.
      await this.expireSession();
      throw new ApiError('INVALID_RESPONSE', { message: 'refresh shape' });
    }
    await this.adoptPair(body);
  }

  /** Persists the new refresh token BEFORE the new access token becomes usable. */
  private async adoptPair(body: unknown): Promise<void> {
    if (!isTokenPair(body)) throw new ApiError('INVALID_RESPONSE', { message: 'token pair shape' });
    const pair: TokenPair = body;
    this.refreshToken = pair.refresh_token;
    try {
      await this.tokenStore.set(pair.refresh_token);
    } catch {
      throw new ApiError('STORAGE_ERROR', { message: 'could not persist refresh token' });
    }
    this.accessToken = pair.access_token;
  }

  private async expireSession(): Promise<void> {
    this.accessToken = null;
    this.refreshToken = null;
    try {
      await this.tokenStore.clear();
    } catch {
      // Memory is already clear; a stale stored token is rejected by the server anyway.
    }
    this.onSessionExpired?.();
  }

  // ---- transport ---------------------------------------------------------------------------

  private async sendWithBackoff(method: string, path: string, options: SendOptions): Promise<unknown> {
    let attempt = 0;
    for (;;) {
      try {
        return await this.send(method, path, options);
      } catch (error) {
        const retryable =
          options.autoRetry === true &&
          isApiError(error) &&
          error.isBackpressure &&
          attempt < this.maxAutoRetries &&
          (error.retryAfterSeconds ?? 1) <= this.maxAutoRetryWaitSeconds;
        if (!retryable) throw error;
        attempt += 1;
        await this.sleep((isApiError(error) ? (error.retryAfterSeconds ?? 1) : 1) * 1000);
      }
    }
  }

  private async send(method: string, path: string, options: SendOptions): Promise<unknown> {
    assertRequestAllowed(method, path);
    const url = `${this.baseUrl}${path}${buildQuery(options.query)}`;
    const headers: Record<string, string> = { Accept: 'application/json' };
    if (options.token) headers.Authorization = `Bearer ${options.token}`;
    let body: string | undefined;
    if (method === 'POST') {
      headers['Content-Type'] = 'application/json';
      body = JSON.stringify(options.body ?? {});
    }

    const controller = new AbortController();
    let timedOut = false;
    const timer = setTimeout(() => {
      timedOut = true;
      controller.abort();
    }, this.timeoutMs);
    const onExternalAbort = (): void => controller.abort();
    if (options.signal) {
      if (options.signal.aborted) {
        clearTimeout(timer);
        throw new ApiError('ABORTED');
      }
      options.signal.addEventListener('abort', onExternalAbort, { once: true });
    }

    try {
      let response: Response;
      let text: string;
      try {
        response = await this.fetchImpl(url, { method, headers, body, signal: controller.signal });
        text = await response.text();
      } catch (error) {
        if (timedOut) throw new ApiError('TIMEOUT');
        if (options.signal?.aborted) throw new ApiError('ABORTED');
        if (isApiError(error)) throw error;
        throw new ApiError('NETWORK');
      }
      let parsed: unknown = null;
      if (text.length > 0) {
        try {
          parsed = JSON.parse(text);
        } catch {
          parsed = undefined; // not JSON
        }
      }
      if (!response.ok) {
        throw mapHttpError(response.status, parsed, parseRetryAfter(response.headers.get('Retry-After')));
      }
      if (parsed === undefined || parsed === null) {
        throw new ApiError('INVALID_RESPONSE', { status: response.status });
      }
      return parsed;
    } finally {
      clearTimeout(timer);
      options.signal?.removeEventListener('abort', onExternalAbort);
    }
  }
}
