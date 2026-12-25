import { ApiClient, type GetOptions } from '../api/client';
import { ApiError, isApiError, type ApiErrorCode } from '../api/errors';
import { isValidUsername, parseServerInput, type ServerInputError } from '../api/url';
import { isApkDownloadPath } from '../update/parse';
import type { SessionStorage } from '../storage/secureStorage';
import {
  INITIAL_STATE,
  isSignedIn,
  isUnverified,
  reduce,
  type ConnectionEvent,
  type ConnectionState,
  type Failure,
} from './machine';
import { baseUrlOf, type ConnectionProfile } from './profile';

/**
 * Orchestrates the connection flow around the pure state machine and owns the ApiClient.
 * No React in here: the UI subscribes through ConnectionProvider.
 *
 * Password handling: it is a parameter of `connect()` only. It is passed to `client.login()` and
 * never assigned to a field, to state, or to storage.
 */

export interface ConnectInput {
  server: string;
  ssl: boolean;
  username: string;
  password: string;
}

export type ConnectValidation =
  | { ok: true }
  | { ok: false; errors: { server?: ServerInputError; username?: 'INVALID'; password?: 'EMPTY' } };

export interface ControllerDeps {
  storage: SessionStorage;
  createClient?: (baseUrl: string, storage: SessionStorage) => ApiClient;
  now?: () => number;
}

function toFailure(error: unknown): Failure {
  if (isApiError(error)) return { code: error.code, retryAfterSeconds: error.retryAfterSeconds };
  return { code: 'UNKNOWN' satisfies ApiErrorCode, retryAfterSeconds: null };
}

export function validateConnectInput(input: ConnectInput): ConnectValidation {
  const errors: { server?: ServerInputError; username?: 'INVALID'; password?: 'EMPTY' } = {};
  const parsed = parseServerInput(input.server, input.ssl);
  if (!parsed.ok) errors.server = parsed.error;
  if (!isValidUsername(input.username)) errors.username = 'INVALID';
  if (input.password.length === 0) errors.password = 'EMPTY';
  return Object.keys(errors).length === 0 ? { ok: true } : { ok: false, errors };
}

export class ConnectionController {
  private state: ConnectionState = INITIAL_STATE;
  private ready = false;
  private client: ApiClient | null = null;
  private busy = false;
  private readonly listeners = new Set<() => void>();
  private readonly storage: SessionStorage;
  private readonly createClient: (baseUrl: string, storage: SessionStorage) => ApiClient;
  private readonly now: () => number;

  constructor(deps: ControllerDeps) {
    this.storage = deps.storage;
    this.createClient =
      deps.createClient ?? ((baseUrl, storage) => new ApiClient({ baseUrl, tokenStore: storage.refreshTokens }));
    this.now = deps.now ?? (() => Date.now());
  }

  // ---- observable state -----------------------------------------------------------------------

  getState = (): ConnectionState => this.state;
  isReady = (): boolean => this.ready;

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  private dispatch(event: ConnectionEvent): void {
    const next = reduce(this.state, event);
    if (next !== this.state) {
      this.state = next;
      this.notify();
    }
  }

  private notify(): void {
    for (const listener of [...this.listeners]) listener();
  }

  // ---- lifecycle ------------------------------------------------------------------------------

  /** App start: load the stored profile and, if there is one, verify the instance and restore the session. */
  async init(): Promise<void> {
    if (this.ready) return;
    const profile = await this.storage.loadProfile();
    let restoring = false;
    if (profile !== null) {
      try {
        restoring = (await this.storage.refreshTokens.get()) !== null;
      } catch {
        restoring = false; // unreadable secure storage: no session to protect
      }
    }
    this.dispatch({ type: 'START', profile, restoring });
    this.ready = true;
    this.notify();
    if (this.state.status === 'VERIFYING_INSTANCE') {
      this.client = this.createClient(baseUrlOf(this.state.profile), this.storage);
      await this.runFlow(this.client, null);
    }
  }

  async connect(input: ConnectInput): Promise<ConnectValidation> {
    const validation = validateConnectInput(input);
    if (!validation.ok) return validation;
    if (this.busy || this.state.status === 'INSTANCE_MISMATCH') return { ok: true };
    const parsed = parseServerInput(input.server, input.ssl);
    if (!parsed.ok) return { ok: false, errors: { server: parsed.error } }; // unreachable after validation
    this.busy = true;
    try {
      const previous = this.state.profile;
      const sameServer = previous !== null && previous.server === parsed.display;
      if (!sameServer) await this.storage.clearSession().catch(() => undefined);
      const profile: ConnectionProfile = {
        server: parsed.display,
        ssl: input.ssl,
        username: input.username.trim().toLowerCase(),
        expectedInstanceId: sameServer ? previous.expectedInstanceId : null,
      };
      this.dispatch({ type: 'CONNECT', profile });
      if (this.state.status !== 'VERIFYING_INSTANCE') return { ok: true };
      this.client = this.createClient(parsed.baseUrl, this.storage);
      await this.runFlow(this.client, { username: profile.username, password: input.password });
      return { ok: true };
    } finally {
      this.busy = false;
    }
  }

  /** Probe -> (verify instance) -> authenticate with the password if given, else with the stored refresh token. */
  private async runFlow(
    client: ApiClient,
    credentials: { username: string; password: string } | null,
  ): Promise<void> {
    try {
      const capabilities = await client.capabilities();
      this.dispatch({ type: 'CAPABILITIES_OK', capabilities, at: this.now() });
    } catch (error) {
      this.dispatch({ type: 'CAPABILITIES_FAILED', error: toFailure(error) });
      return;
    }
    const state = this.state;
    if (state.status !== 'AUTHENTICATING') return; // INCOMPATIBLE or INSTANCE_MISMATCH: stop here
    try {
      if (credentials) {
        await client.login(credentials.username, credentials.password);
      } else {
        await client.restoreSession();
      }
      const profile: ConnectionProfile = { ...state.profile, expectedInstanceId: state.instance.instanceId };
      try {
        await this.storage.saveProfile(profile);
      } catch {
        // A restored session already has its profile stored; only a fresh login depends on this write.
        if (credentials) {
          await client.logout().catch(() => undefined);
          throw new ApiError('STORAGE_ERROR');
        }
      }
      this.dispatch({ type: 'AUTH_OK', at: this.now() });
    } catch (error) {
      this.dispatch({ type: 'AUTH_FAILED', error: toFailure(error) });
    }
  }

  /** Re-checks capabilities of the current server (instance_id / version can change under us). */
  async verifyInstance(): Promise<void> {
    if (!this.client || !isSignedIn(this.state)) return;
    try {
      const capabilities = await this.client.capabilities();
      this.dispatch({ type: 'CAPABILITIES_OK', capabilities, at: this.now() });
    } catch (error) {
      this.dispatch({ type: 'CAPABILITIES_FAILED', error: toFailure(error) });
    }
  }

  /** Called by the UI when a DEGRADED/OFFLINE back-off elapses or the user taps "Reintentar". */
  async retry(): Promise<void> {
    if (this.busy) return;
    this.dispatch({ type: 'RETRY' });
    if (this.state.status === 'VERIFYING_INSTANCE') {
      this.client = this.createClient(baseUrlOf(this.state.profile), this.storage);
      await this.runFlow(this.client, null);
    } else if (isSignedIn(this.state)) {
      await this.verifyInstance();
    }
  }

  /** Authenticated read. The only entry point screens use; feeds the outcome back into the state machine. */
  async request<T = unknown>(path: string, options: GetOptions = {}): Promise<T> {
    if (!this.client || !isSignedIn(this.state) || isUnverified(this.state)) throw new ApiError('BLOCKED');
    try {
      const result = await this.client.get<T>(path, options);
      this.dispatch({ type: 'REQUEST_OK', at: this.now() });
      return result;
    } catch (error) {
      this.dispatch({ type: 'REQUEST_FAILED', error: toFailure(error) });
      throw error;
    }
  }

  /** Add or remove a public address in the Wallet watchlist; failures feed the state machine like `request()`. */
  async changeWalletWatchlist(action: 'add' | 'remove', address: string): Promise<unknown> {
    if (!this.client || !isSignedIn(this.state) || isUnverified(this.state)) throw new ApiError('BLOCKED');
    try {
      const result = await this.client.changeWalletWatchlist(action, address);
      this.dispatch({ type: 'REQUEST_OK', at: this.now() });
      return result;
    } catch (error) {
      this.dispatch({ type: 'REQUEST_FAILED', error: toFailure(error) });
      throw error;
    }
  }

  /**
   * Credentials for the self-update APK download, which the native updater performs (GET only, see
   * __tests__/updater.static.test.ts). Only `/api/v1/mobile/android/apk/<code>` is accepted. Failures feed the
   * state machine exactly like `request()` does.
   */
  async authorizeDownload(path: string, staleToken: string | null = null): Promise<{ url: string; token: string }> {
    if (!this.client || !isSignedIn(this.state) || isUnverified(this.state)) throw new ApiError('BLOCKED');
    if (!isApkDownloadPath(path)) throw new ApiError('FORBIDDEN_REQUEST');
    try {
      const token = await this.client.accessTokenForDownload(staleToken);
      return { url: `${this.client.baseUrl}${path}`, token };
    } catch (error) {
      this.dispatch({ type: 'REQUEST_FAILED', error: toFailure(error) });
      throw error;
    }
  }

  /** Explicit user confirmation after INSTANCE_MISMATCH: drop the session, adopt the new instance_id. */
  async trustNewInstance(): Promise<void> {
    if (this.state.status !== 'INSTANCE_MISMATCH') return;
    const adopted: ConnectionProfile = { ...this.state.profile, expectedInstanceId: this.state.actual.instanceId };
    await this.storage.clearSession();
    await this.storage.saveProfile(adopted);
    this.client = null;
    this.dispatch({ type: 'TRUST_NEW_INSTANCE' });
  }

  /** Revokes the server session (best effort) and wipes the stored session. The profile is kept. */
  async logout(): Promise<void> {
    const client = this.client;
    this.client = null;
    try {
      await client?.logout();
    } finally {
      await this.storage.clearSession().catch(() => undefined);
      this.dispatch({ type: 'LOGOUT' });
    }
  }
}
