import type { Capabilities } from '../src/api/types';
import {
  INITIAL_STATE,
  checkCompatibility,
  isBlocked,
  isSignedIn,
  reduce,
  toInstanceInfo,
  type ConnectionEvent,
  type ConnectionState,
} from '../src/connection/machine';
import type { ConnectionProfile } from '../src/connection/profile';
import { CAPS } from './helpers';

const caps = (over: Partial<Capabilities> = {}): Capabilities => ({ ...CAPS, ...over }) as Capabilities;
const profile = (over: Partial<ConnectionProfile> = {}): ConnectionProfile => ({
  server: '192.0.2.20:8766',
  ssl: false,
  username: 'tester',
  expectedInstanceId: null,
  ...over,
});
const run = (start: ConnectionState, ...events: ConnectionEvent[]): ConnectionState =>
  events.reduce(reduce, start);
const failure = (code: string, retryAfterSeconds: number | null = null) => ({
  code: code as never,
  retryAfterSeconds,
});

const verifying = (p = profile()): ConnectionState => run(INITIAL_STATE, { type: 'CONNECT', profile: p });
const authenticating = (p = profile()): ConnectionState =>
  run(verifying(p), { type: 'CAPABILITIES_OK', capabilities: caps(), at: 1 });
const online = (p = profile()): ConnectionState => run(authenticating(p), { type: 'AUTH_OK', at: 2 });

describe('happy path', () => {
  it('UNCONFIGURED -> VERIFYING_INSTANCE -> AUTHENTICATING -> ONLINE', () => {
    expect(INITIAL_STATE.status).toBe('UNCONFIGURED');
    const s1 = reduce(INITIAL_STATE, { type: 'CONNECT', profile: profile() });
    expect(s1.status).toBe('VERIFYING_INSTANCE');
    const s2 = reduce(s1, { type: 'CAPABILITIES_OK', capabilities: caps(), at: 1 });
    expect(s2.status).toBe('AUTHENTICATING');
    const s3 = reduce(s2, { type: 'AUTH_OK', at: 5 });
    expect(s3).toMatchObject({ status: 'ONLINE', lastOkAt: 5 });
    expect(isSignedIn(s3)).toBe(true);
  });

  it('records the instance_id at first login (trust on first use)', () => {
    const s = online();
    expect(s.status === 'ONLINE' && s.profile.expectedInstanceId).toBe(CAPS.instance_id);
  });

  it('START with a stored profile verifies the instance; without one it stays unconfigured', () => {
    expect(reduce(INITIAL_STATE, { type: 'START', profile: profile() }).status).toBe('VERIFYING_INSTANCE');
    expect(reduce(INITIAL_STATE, { type: 'START', profile: null }).status).toBe('UNCONFIGURED');
    // START is only valid once, from the initial state
    expect(reduce(online(), { type: 'START', profile: null }).status).toBe('ONLINE');
  });

  it('a matching stored instance_id passes', () => {
    const s = run(verifying(profile({ expectedInstanceId: CAPS.instance_id })), {
      type: 'CAPABILITIES_OK',
      capabilities: caps(),
      at: 1,
    });
    expect(s.status).toBe('AUTHENTICATING');
  });
});

describe('INCOMPATIBLE', () => {
  it('api_version other than v1', () => {
    const s = run(verifying(), { type: 'CAPABILITIES_OK', capabilities: caps({ api_version: 'v2' }), at: 1 });
    expect(s).toMatchObject({ status: 'INCOMPATIBLE', reason: 'API_VERSION' });
  });
  it('server name other than "M3M3 Trencher"', () => {
    const s = run(verifying(), { type: 'CAPABILITIES_OK', capabilities: caps({ server: 'Other' }), at: 1 });
    expect(s).toMatchObject({ status: 'INCOMPATIBLE', reason: 'SERVER_NAME' });
  });
  it('incompatibility wins over an instance mismatch', () => {
    const s = run(verifying(profile({ expectedInstanceId: 'm3m3-other' })), {
      type: 'CAPABILITIES_OK',
      capabilities: caps({ api_version: 'v2' }),
      at: 1,
    });
    expect(s.status).toBe('INCOMPATIBLE');
  });
  it('a server that is not an M3M3 API (404 / 405 / garbage) is INCOMPATIBLE', () => {
    for (const code of ['NOT_FOUND', 'METHOD_NOT_ALLOWED', 'INVALID_RESPONSE']) {
      const s = run(verifying(), { type: 'CAPABILITIES_FAILED', error: failure(code) });
      expect(s).toMatchObject({ status: 'INCOMPATIBLE', reason: 'NOT_M3M3' });
    }
  });
  it('a malformed login response is INCOMPATIBLE (fail closed)', () => {
    const s = run(authenticating(), { type: 'AUTH_FAILED', error: failure('INVALID_RESPONSE') });
    expect(s.status).toBe('INCOMPATIBLE');
  });
  it('is detected on a later re-probe while ONLINE and blocks data access', () => {
    const s = run(online(), { type: 'CAPABILITIES_OK', capabilities: caps({ api_version: 'v2' }), at: 9 });
    expect(s.status).toBe('INCOMPATIBLE');
    expect(isSignedIn(s)).toBe(false);
    expect(isBlocked(s)).toBe(true);
  });
  it('RETRY re-verifies', () => {
    const s = run(
      verifying(),
      { type: 'CAPABILITIES_OK', capabilities: caps({ server: 'x' }), at: 1 },
      { type: 'RETRY' },
    );
    expect(s.status).toBe('VERIFYING_INSTANCE');
  });
});

describe('INSTANCE_MISMATCH', () => {
  const stored = profile({ expectedInstanceId: 'm3m3-aaaaaaaaaaaaaaaa' });
  const mismatch = (): ConnectionState =>
    run(verifying(stored), { type: 'CAPABILITIES_OK', capabilities: caps(), at: 1 });

  it('a different instance_id blocks before any login', () => {
    const s = mismatch();
    expect(s).toMatchObject({ status: 'INSTANCE_MISMATCH', expected: 'm3m3-aaaaaaaaaaaaaaaa' });
    expect(isBlocked(s)).toBe(true);
    expect(isSignedIn(s)).toBe(false);
  });

  it('ignores everything except TRUST_NEW_INSTANCE and LOGOUT', () => {
    const s = mismatch();
    const events: ConnectionEvent[] = [
      { type: 'CONNECT', profile: stored },
      { type: 'RETRY' },
      { type: 'AUTH_OK', at: 3 },
      { type: 'REQUEST_OK', at: 3 },
      { type: 'REQUEST_FAILED', error: failure('NETWORK') },
      { type: 'CAPABILITIES_FAILED', error: failure('NETWORK') },
      { type: 'AUTH_FAILED', error: failure('INVALID_CREDENTIALS') },
      { type: 'START', profile: stored },
    ];
    for (const event of events) expect(reduce(s, event)).toBe(s);
  });

  it('TRUST_NEW_INSTANCE adopts the new id and requires a fresh login', () => {
    const s = reduce(mismatch(), { type: 'TRUST_NEW_INSTANCE' });
    expect(s).toMatchObject({
      status: 'UNCONFIGURED',
      notice: 'INSTANCE_TRUSTED',
      profile: { expectedInstanceId: CAPS.instance_id },
    });
    const again = run(s, { type: 'CONNECT', profile: (s as { profile: ConnectionProfile }).profile }, {
      type: 'CAPABILITIES_OK',
      capabilities: caps(),
      at: 5,
    });
    expect(again.status).toBe('AUTHENTICATING');
  });

  it('TRUST_NEW_INSTANCE does nothing outside a mismatch', () => {
    const s = online();
    expect(reduce(s, { type: 'TRUST_NEW_INSTANCE' })).toBe(s);
  });

  it('is detected on a re-probe while ONLINE', () => {
    const s = run(online(), {
      type: 'CAPABILITIES_OK',
      capabilities: caps({ instance_id: 'm3m3-ffffffffffffffff' }),
      at: 9,
    });
    expect(s).toMatchObject({ status: 'INSTANCE_MISMATCH', expected: CAPS.instance_id });
  });

  it('is detected on a re-probe while OFFLINE after being online', () => {
    const s = run(
      online(),
      { type: 'REQUEST_FAILED', error: failure('NETWORK') },
      { type: 'CAPABILITIES_OK', capabilities: caps({ instance_id: 'm3m3-ffffffffffffffff' }), at: 9 },
    );
    expect(s.status).toBe('INSTANCE_MISMATCH');
  });

  it('LOGOUT leaves the block without trusting', () => {
    const s = reduce(mismatch(), { type: 'LOGOUT' });
    expect(s).toMatchObject({ status: 'UNCONFIGURED', profile: { expectedInstanceId: 'm3m3-aaaaaaaaaaaaaaaa' } });
  });
});

describe('transport and back-pressure', () => {
  it('transport errors while verifying -> OFFLINE; RETRY goes back to verifying', () => {
    for (const code of ['NETWORK', 'TIMEOUT']) {
      const s = run(verifying(), { type: 'CAPABILITIES_FAILED', error: failure(code) });
      expect(s).toMatchObject({ status: 'OFFLINE', from: 'VERIFYING_INSTANCE', reason: code });
      expect(reduce(s, { type: 'RETRY' }).status).toBe('VERIFYING_INSTANCE');
    }
  });

  it('BUSY / RATE_LIMITED while verifying -> DEGRADED with the Retry-After', () => {
    for (const code of ['BUSY', 'RATE_LIMITED']) {
      const s = run(verifying(), { type: 'CAPABILITIES_FAILED', error: failure(code, 7) });
      expect(s).toMatchObject({ status: 'DEGRADED', reason: code, retryAfterSeconds: 7 });
      expect(reduce(s, { type: 'RETRY' }).status).toBe('VERIFYING_INSTANCE');
    }
  });

  it('transport error during login -> OFFLINE; BUSY -> DEGRADED; LOGIN_LOCKED -> DEGRADED(900s)', () => {
    expect(run(authenticating(), { type: 'AUTH_FAILED', error: failure('NETWORK') }).status).toBe('OFFLINE');
    expect(run(authenticating(), { type: 'AUTH_FAILED', error: failure('BUSY', 1) }).status).toBe('DEGRADED');
    expect(run(authenticating(), { type: 'AUTH_FAILED', error: failure('LOGIN_LOCKED', 900) })).toMatchObject({
      status: 'DEGRADED',
      reason: 'LOGIN_LOCKED',
      retryAfterSeconds: 900,
    });
  });

  it('a failed login cannot be replayed by RETRY (the password is gone); the user resubmits', () => {
    const s = run(authenticating(), { type: 'AUTH_FAILED', error: failure('NETWORK') });
    expect(reduce(s, { type: 'RETRY' })).toBe(s);
    expect(reduce(s, { type: 'CONNECT', profile: profile() }).status).toBe('VERIFYING_INSTANCE');
  });

  it('ONLINE -> OFFLINE on transport errors, keeping the last good time', () => {
    for (const code of ['NETWORK', 'TIMEOUT']) {
      const s = run(online(), { type: 'REQUEST_FAILED', error: failure(code) });
      expect(s).toMatchObject({ status: 'OFFLINE', from: 'ONLINE', lastOkAt: 2 });
      expect(isSignedIn(s)).toBe(true); // stale data may stay visible, but flagged by the banner
    }
  });

  it('ONLINE -> DEGRADED on 503 BUSY and 429 RATE_LIMITED, with retry-after', () => {
    for (const code of ['BUSY', 'RATE_LIMITED']) {
      const s = run(online(), { type: 'REQUEST_FAILED', error: failure(code, 3) });
      expect(s).toMatchObject({ status: 'DEGRADED', from: 'ONLINE', reason: code, retryAfterSeconds: 3, lastOkAt: 2 });
    }
  });

  it('other server failures degrade too (never stay ONLINE silently)', () => {
    for (const code of ['INTERNAL_ERROR', 'INVALID_RESPONSE', 'UNKNOWN', 'STORAGE_ERROR']) {
      expect(run(online(), { type: 'REQUEST_FAILED', error: failure(code) }).status).toBe('DEGRADED');
    }
  });

  it('recovers: DEGRADED/OFFLINE -> ONLINE on a good request, and on a good probe', () => {
    const degraded = run(online(), { type: 'REQUEST_FAILED', error: failure('BUSY', 1) });
    expect(reduce(degraded, { type: 'REQUEST_OK', at: 10 })).toMatchObject({ status: 'ONLINE', lastOkAt: 10 });
    const offline = run(online(), { type: 'REQUEST_FAILED', error: failure('NETWORK') });
    expect(reduce(offline, { type: 'CAPABILITIES_OK', capabilities: caps(), at: 11 })).toMatchObject({
      status: 'ONLINE',
      lastOkAt: 11,
    });
  });

  it('caller-level errors (bad run id, token not found, aborted...) do not change the connection state', () => {
    const s = online();
    for (const code of ['INVALID_RUN_ID', 'RUN_NOT_FOUND', 'INVALID_LIMIT', 'TOKEN_NOT_FOUND', 'ABORTED', 'BLOCKED']) {
      expect(reduce(s, { type: 'REQUEST_FAILED', error: failure(code) })).toBe(s);
    }
  });
});

describe('SESSION_EXPIRED', () => {
  it('auth failures from ONLINE', () => {
    for (const code of ['UNAUTHORIZED', 'INVALID_REFRESH_TOKEN', 'SESSION_EXPIRED']) {
      const s = run(online(), { type: 'REQUEST_FAILED', error: failure(code) });
      expect(s).toMatchObject({ status: 'SESSION_EXPIRED', reason: code });
      expect(isSignedIn(s)).toBe(false);
    }
  });
  it('also from DEGRADED/OFFLINE that came from ONLINE', () => {
    const s = run(
      online(),
      { type: 'REQUEST_FAILED', error: failure('NETWORK') },
      { type: 'REQUEST_FAILED', error: failure('SESSION_EXPIRED') },
    );
    expect(s.status).toBe('SESSION_EXPIRED');
  });
  it('wrong credentials / expired restore while authenticating', () => {
    for (const code of ['INVALID_CREDENTIALS', 'SESSION_EXPIRED', 'INVALID_REFRESH_TOKEN', 'UNAUTHORIZED']) {
      expect(run(authenticating(), { type: 'AUTH_FAILED', error: failure(code) })).toMatchObject({
        status: 'SESSION_EXPIRED',
        reason: code,
      });
    }
  });
  it('a new CONNECT leaves SESSION_EXPIRED', () => {
    const s = run(online(), { type: 'REQUEST_FAILED', error: failure('SESSION_EXPIRED') });
    expect(reduce(s, { type: 'CONNECT', profile: profile() }).status).toBe('VERIFYING_INSTANCE');
  });
  it('late request results cannot resurrect an expired session', () => {
    const s = run(online(), { type: 'REQUEST_FAILED', error: failure('SESSION_EXPIRED') });
    expect(reduce(s, { type: 'REQUEST_OK', at: 99 })).toBe(s);
  });
});

describe('LOGOUT', () => {
  it('returns to UNCONFIGURED keeping the profile for pre-fill', () => {
    const s = reduce(online(), { type: 'LOGOUT' });
    expect(s).toMatchObject({ status: 'UNCONFIGURED', notice: 'LOGGED_OUT', profile: { username: 'tester' } });
  });
});

describe('helpers', () => {
  it('checkCompatibility', () => {
    expect(checkCompatibility(caps())).toBeNull();
    expect(checkCompatibility(caps({ server: 'x' }))).toBe('SERVER_NAME');
    expect(checkCompatibility(caps({ api_version: 'V1' }))).toBe('API_VERSION');
  });
  it('toInstanceInfo', () => {
    expect(toInstanceInfo(caps())).toEqual({
      server: 'M3M3 Trencher',
      apiVersion: 'v1',
      instanceId: CAPS.instance_id,
      tls: false,
    });
  });
});
