import { ApiClient } from '../src/api/client';
import { ConnectionController, validateConnectInput } from '../src/connection/controller';
import { isSignedIn, type ConnectionState } from '../src/connection/machine';
import { createSecureSessionStorage, STORAGE_KEYS } from '../src/storage/secureStorage';
import { CAPS, createFakeFetch, pair, type Handler } from './helpers';

jest.mock('expo-secure-store', () => {
  const store = new Map<string, string>();
  const writes: { key: string; value: string }[] = [];
  return {
    WHEN_UNLOCKED_THIS_DEVICE_ONLY: 6,
    getItemAsync: jest.fn(async (key: string) => store.get(key) ?? null),
    setItemAsync: jest.fn(async (key: string, value: string) => {
      writes.push({ key, value });
      store.set(key, value);
    }),
    deleteItemAsync: jest.fn(async (key: string) => {
      store.delete(key);
    }),
    __store: store,
    __writes: writes,
  };
});

const mockStore = jest.requireMock('expo-secure-store') as {
  __store: Map<string, string>;
  __writes: { key: string; value: string }[];
};

const PASSWORD = 'S3cret-Pa55word!';
const INPUT = { server: '192.0.2.20:8766', ssl: false, username: 'Tester', password: PASSWORD };

function build(handler: Handler, now = () => 1_000) {
  const { fetch, requests } = createFakeFetch(handler);
  const storage = createSecureSessionStorage();
  const controller = new ConnectionController({
    storage,
    now,
    createClient: (baseUrl, s) =>
      new ApiClient({ baseUrl, tokenStore: s.refreshTokens, fetchImpl: fetch, timeoutMs: 500, maxAutoRetries: 0, sleep: async () => undefined }),
  });
  const seen: string[] = [];
  controller.subscribe(() => seen.push(controller.getState().status));
  return { controller, requests, seen, storage };
}

const okHandler =
  (caps: object = CAPS): Handler =>
  (r) => {
    if (r.path === '/api/v1/capabilities') return { body: caps };
    if (r.path === '/api/v1/auth/login') return { body: pair(1) };
    if (r.path === '/api/v1/auth/refresh') return { body: pair(2) };
    if (r.path === '/api/v1/auth/logout') return { body: { status: 'LOGGED_OUT' } };
    return r.headers.Authorization ? { body: { ok: true } } : { status: 401, body: { error: 'UNAUTHORIZED' } };
  };

beforeEach(() => {
  mockStore.__store.clear();
  mockStore.__writes.length = 0;
});

const statusOf = (c: ConnectionController): ConnectionState['status'] => c.getState().status;

describe('validateConnectInput', () => {
  it('reports every invalid field and makes no request', async () => {
    expect(validateConnectInput({ server: '', ssl: false, username: '', password: '' })).toEqual({
      ok: false,
      errors: { server: 'EMPTY', username: 'INVALID', password: 'EMPTY' },
    });
    const { controller, requests } = build(okHandler());
    await controller.init();
    const result = await controller.connect({ ...INPUT, server: 'http://x' });
    expect(result.ok).toBe(false);
    expect(requests).toHaveLength(0);
    expect(statusOf(controller)).toBe('UNCONFIGURED');
  });
});

describe('connect flow', () => {
  it('UNCONFIGURED -> VERIFYING_INSTANCE -> AUTHENTICATING -> ONLINE and persists session + profile', async () => {
    const { controller, seen, requests } = build(okHandler());
    await controller.init();
    expect(controller.isReady()).toBe(true);
    expect(statusOf(controller)).toBe('UNCONFIGURED');
    seen.length = 0;
    await controller.connect(INPUT);
    expect(seen).toEqual(['VERIFYING_INSTANCE', 'AUTHENTICATING', 'ONLINE']);
    expect(requests.map((r) => r.path)).toEqual(['/api/v1/capabilities', '/api/v1/auth/login']);
    expect(requests[1]?.url.startsWith('http://192.0.2.20:8766')).toBe(true);
    expect(JSON.parse(mockStore.__store.get(STORAGE_KEYS.profile) as string)).toEqual({
      server: '192.0.2.20:8766',
      ssl: false,
      username: 'tester',
      expectedInstanceId: CAPS.instance_id,
    });
    expect(mockStore.__store.get(STORAGE_KEYS.refreshToken)).toBe('refresh-1');
  });

  it('uses https when the SSL switch is on', async () => {
    const { controller, requests } = build(okHandler());
    await controller.init();
    await controller.connect({ ...INPUT, ssl: true, server: 'pc.example.com:8443' });
    expect(requests[0]?.url).toBe('https://pc.example.com:8443/api/v1/capabilities');
    expect(statusOf(controller)).toBe('ONLINE');
  });

  it('NEVER writes the password to secure storage (keys, values, profile)', async () => {
    const { controller } = build(okHandler());
    await controller.init();
    await controller.connect(INPUT);
    expect(statusOf(controller)).toBe('ONLINE');
    expect(mockStore.__writes.length).toBeGreaterThan(0);
    for (const { key, value } of mockStore.__writes) {
      expect(key).not.toContain(PASSWORD);
      expect(value).not.toContain(PASSWORD);
      expect(value.toLowerCase()).not.toContain('password');
    }
    expect([...mockStore.__store.keys()].sort()).toEqual([STORAGE_KEYS.profile, STORAGE_KEYS.refreshToken].sort());
    // and not the access token either
    for (const { value } of mockStore.__writes) expect(value).not.toContain('access-1');
  });

  it('the password is not kept in controller state', async () => {
    const { controller } = build(okHandler());
    await controller.init();
    await controller.connect(INPUT);
    expect(JSON.stringify(controller.getState())).not.toContain(PASSWORD);
    expect(JSON.stringify(Object.entries(controller))).not.toContain(PASSWORD);
  });

  it('wrong password -> SESSION_EXPIRED(INVALID_CREDENTIALS) and nothing stored', async () => {
    const { controller } = build((r) =>
      r.path === '/api/v1/capabilities' ? { body: CAPS } : { status: 401, body: { error: 'INVALID_CREDENTIALS' } },
    );
    await controller.init();
    await controller.connect(INPUT);
    expect(controller.getState()).toMatchObject({ status: 'SESSION_EXPIRED', reason: 'INVALID_CREDENTIALS' });
    expect(mockStore.__store.has(STORAGE_KEYS.refreshToken)).toBe(false);
    expect(mockStore.__store.has(STORAGE_KEYS.profile)).toBe(false);
  });

  it('LOGIN_LOCKED -> DEGRADED with the 15 minute Retry-After', async () => {
    const { controller } = build((r) =>
      r.path === '/api/v1/capabilities'
        ? { body: CAPS }
        : { status: 429, body: { error: 'LOGIN_LOCKED' }, headers: { 'Retry-After': '900' } },
    );
    await controller.init();
    await controller.connect(INPUT);
    expect(controller.getState()).toMatchObject({ status: 'DEGRADED', reason: 'LOGIN_LOCKED', retryAfterSeconds: 900 });
  });

  it('server unreachable -> OFFLINE; BUSY -> DEGRADED', async () => {
    const down = build(() => {
      throw new TypeError('offline');
    });
    await down.controller.init();
    await down.controller.connect(INPUT);
    expect(controller(down).getState()).toMatchObject({ status: 'OFFLINE', reason: 'NETWORK' });

    const busy = build(() => ({ status: 503, body: { error: 'BUSY' }, headers: { 'Retry-After': '4' } }));
    await busy.controller.init();
    await busy.controller.connect(INPUT);
    expect(busy.controller.getState()).toMatchObject({ status: 'DEGRADED', reason: 'BUSY', retryAfterSeconds: 4 });
  });

  it('incompatible server: no login is attempted', async () => {
    for (const caps of [{ ...CAPS, api_version: 'v2' }, { ...CAPS, server: 'Something else' }]) {
      const { controller, requests } = build(okHandler(caps));
      await controller.init();
      await controller.connect(INPUT);
      expect(statusOf(controller)).toBe('INCOMPATIBLE');
      expect(requests.map((r) => r.path)).toEqual(['/api/v1/capabilities']);
      expect(mockStore.__writes).toHaveLength(0);
    }
  });

  it('a 404 on capabilities (some other web server) is INCOMPATIBLE', async () => {
    const { controller, requests } = build(() => ({ status: 404, body: { error: 'NOT_FOUND' } }));
    await controller.init();
    await controller.connect(INPUT);
    expect(controller.getState()).toMatchObject({ status: 'INCOMPATIBLE', reason: 'NOT_M3M3' });
    expect(requests).toHaveLength(1);
  });
});

function controller(b: { controller: ConnectionController }): ConnectionController {
  return b.controller;
}

describe('instance identity', () => {
  const seedProfile = (expected: string | null) => {
    mockStore.__store.set(
      STORAGE_KEYS.profile,
      JSON.stringify({ server: '192.0.2.20:8766', ssl: false, username: 'tester', expectedInstanceId: expected }),
    );
    mockStore.__store.set(STORAGE_KEYS.refreshToken, 'refresh-0');
  };

  it('startup with the same instance restores the session from the refresh token', async () => {
    seedProfile(CAPS.instance_id);
    const { controller, seen, requests } = build(okHandler());
    await controller.init();
    expect(seen.at(-1)).toBe('ONLINE');
    expect(requests.map((r) => r.path)).toEqual(['/api/v1/capabilities', '/api/v1/auth/refresh']);
    expect(requests[1]?.body).toEqual({ refresh_token: 'refresh-0' });
    expect(mockStore.__store.get(STORAGE_KEYS.refreshToken)).toBe('refresh-2');
  });

  it('a different instance_id BLOCKS: no refresh/login is sent, requests are refused', async () => {
    seedProfile('m3m3-aaaaaaaaaaaaaaaa');
    const { controller, requests } = build(okHandler());
    await controller.init();
    expect(controller.getState()).toMatchObject({
      status: 'INSTANCE_MISMATCH',
      expected: 'm3m3-aaaaaaaaaaaaaaaa',
    });
    expect(requests.map((r) => r.path)).toEqual(['/api/v1/capabilities']);
    await expect(controller.request('/api/v1/status')).rejects.toMatchObject({ code: 'BLOCKED' });
    // connecting again does not bypass the block either (same server)
    await controller.connect(INPUT);
    expect(statusOf(controller)).toBe('INSTANCE_MISMATCH');
    expect(requests.map((r) => r.path)).toEqual(['/api/v1/capabilities']);
    expect(mockStore.__store.get(STORAGE_KEYS.refreshToken)).toBe('refresh-0'); // untouched, never sent
  });

  it('trusting the new instance clears the session, adopts the id, and requires a new login', async () => {
    seedProfile('m3m3-aaaaaaaaaaaaaaaa');
    const { controller, requests } = build(okHandler());
    await controller.init();
    await controller.trustNewInstance();
    expect(controller.getState()).toMatchObject({ status: 'UNCONFIGURED', notice: 'INSTANCE_TRUSTED' });
    expect(mockStore.__store.has(STORAGE_KEYS.refreshToken)).toBe(false);
    expect(JSON.parse(mockStore.__store.get(STORAGE_KEYS.profile) as string).expectedInstanceId).toBe(CAPS.instance_id);
    await controller.connect(INPUT);
    expect(statusOf(controller)).toBe('ONLINE');
    expect(requests.map((r) => r.path)).toEqual([
      '/api/v1/capabilities',
      '/api/v1/capabilities',
      '/api/v1/auth/login',
    ]);
  });

  it('declining (disconnect) keeps the old expected id and drops the session', async () => {
    seedProfile('m3m3-aaaaaaaaaaaaaaaa');
    const { controller } = build(okHandler());
    await controller.init();
    await controller.logout();
    expect(statusOf(controller)).toBe('UNCONFIGURED');
    expect(mockStore.__store.has(STORAGE_KEYS.refreshToken)).toBe(false);
    expect(JSON.parse(mockStore.__store.get(STORAGE_KEYS.profile) as string).expectedInstanceId).toBe('m3m3-aaaaaaaaaaaaaaaa');
  });

  it('instance changes under a running session: verifyInstance() -> INSTANCE_MISMATCH', async () => {
    let caps: object = CAPS;
    const { controller } = build((r) => (r.path === '/api/v1/capabilities' ? { body: caps } : okHandler()(r)));
    await controller.init();
    await controller.connect(INPUT);
    expect(statusOf(controller)).toBe('ONLINE');
    caps = { ...CAPS, instance_id: 'm3m3-ffffffffffffffff' };
    await controller.verifyInstance();
    expect(statusOf(controller)).toBe('INSTANCE_MISMATCH');
    await expect(controller.request('/api/v1/status')).rejects.toMatchObject({ code: 'BLOCKED' });
  });

  it('typing a different server forgets the old expected id and session (first use of a new server)', async () => {
    seedProfile(CAPS.instance_id);
    const { controller } = build(okHandler({ ...CAPS, instance_id: 'm3m3-bbbbbbbbbbbbbbbb' }));
    await controller.init(); // same server -> mismatch
    expect(statusOf(controller)).toBe('INSTANCE_MISMATCH');
    await controller.logout(); // back to the form
    await controller.connect({ ...INPUT, server: '192.0.2.99:8766' });
    expect(statusOf(controller)).toBe('ONLINE');
    expect(JSON.parse(mockStore.__store.get(STORAGE_KEYS.profile) as string)).toMatchObject({
      server: '192.0.2.99:8766',
      expectedInstanceId: 'm3m3-bbbbbbbbbbbbbbbb',
    });
  });
});

describe('startup restore failures', () => {
  it('rejected refresh token -> SESSION_EXPIRED and the stored token is wiped', async () => {
    mockStore.__store.set(
      STORAGE_KEYS.profile,
      JSON.stringify({ server: '192.0.2.20:8766', ssl: false, username: 'tester', expectedInstanceId: CAPS.instance_id }),
    );
    mockStore.__store.set(STORAGE_KEYS.refreshToken, 'refresh-old');
    const { controller } = build((r) =>
      r.path === '/api/v1/capabilities' ? { body: CAPS } : { status: 401, body: { error: 'INVALID_REFRESH_TOKEN' } },
    );
    await controller.init();
    expect(controller.getState()).toMatchObject({ status: 'SESSION_EXPIRED', reason: 'SESSION_EXPIRED' });
    expect(mockStore.__store.has(STORAGE_KEYS.refreshToken)).toBe(false);
  });

  it('profile without a refresh token -> SESSION_EXPIRED without any auth request', async () => {
    mockStore.__store.set(
      STORAGE_KEYS.profile,
      JSON.stringify({ server: '192.0.2.20:8766', ssl: false, username: 'tester', expectedInstanceId: CAPS.instance_id }),
    );
    const { controller, requests } = build(okHandler());
    await controller.init();
    expect(statusOf(controller)).toBe('SESSION_EXPIRED');
    expect(requests.map((r) => r.path)).toEqual(['/api/v1/capabilities']);
  });

  it('a corrupt stored profile is ignored (UNCONFIGURED)', async () => {
    mockStore.__store.set(STORAGE_KEYS.profile, '{not json');
    const { controller } = build(okHandler());
    await controller.init();
    expect(statusOf(controller)).toBe('UNCONFIGURED');
    mockStore.__store.set(STORAGE_KEYS.profile, JSON.stringify({ server: 5 }));
  });

  const STORED_PROFILE = JSON.stringify({
    server: '192.0.2.20:8766', ssl: false, username: 'tester', expectedInstanceId: CAPS.instance_id,
  });

  it('offline at startup with a stored session stays signed in (OFFLINE, session kept); RETRY re-verifies', async () => {
    mockStore.__store.set(STORAGE_KEYS.profile, STORED_PROFILE);
    mockStore.__store.set(STORAGE_KEYS.refreshToken, 'refresh-0');
    let down = true;
    const { controller, requests } = build((r) => {
      if (down) throw new TypeError('offline');
      return okHandler()(r);
    });
    await controller.init();
    expect(controller.getState()).toMatchObject({ status: 'OFFLINE', from: 'ONLINE', instance: null, reason: 'NETWORK' });
    expect(isSignedIn(controller.getState())).toBe(true); // the UI keeps the app, never the login screen
    expect(mockStore.__store.get(STORAGE_KEYS.refreshToken)).toBe('refresh-0');
    // The instance is unverified: nothing is sent, in particular no refresh token.
    const before = requests.length;
    await expect(controller.request('/api/v1/status')).rejects.toMatchObject({ code: 'BLOCKED' });
    expect(requests).toHaveLength(before);
    expect(statusOf(controller)).toBe('OFFLINE');
    down = false;
    await controller.retry();
    expect(statusOf(controller)).toBe('ONLINE');
    await controller.request('/api/v1/status');
    expect(requests.some((r) => r.path === '/api/v1/auth/refresh')).toBe(true);
    expect(statusOf(controller)).toBe('ONLINE');
  });

  it('startup without a stored session and an unreachable server goes to the login screen state', async () => {
    mockStore.__store.set(STORAGE_KEYS.profile, STORED_PROFILE);
    const { controller } = build(() => {
      throw new TypeError('offline');
    });
    await controller.init();
    expect(controller.getState()).toMatchObject({ status: 'OFFLINE', from: 'VERIFYING_INSTANCE' });
    expect(isSignedIn(controller.getState())).toBe(false);
  });

  it('probe ok but the refresh cannot reach the server -> OFFLINE and signed in, token kept', async () => {
    mockStore.__store.set(STORAGE_KEYS.profile, STORED_PROFILE);
    mockStore.__store.set(STORAGE_KEYS.refreshToken, 'refresh-0');
    const { controller } = build((r) => {
      if (r.path === '/api/v1/auth/refresh') throw new TypeError('offline');
      return okHandler()(r);
    });
    await controller.init();
    expect(controller.getState()).toMatchObject({ status: 'OFFLINE', from: 'ONLINE', reason: 'NETWORK' });
    expect(isSignedIn(controller.getState())).toBe(true);
    expect(mockStore.__store.get(STORAGE_KEYS.refreshToken)).toBe('refresh-0');
  });

  it('probe ok but the refresh gets BUSY or 5xx -> DEGRADED and signed in, token kept', async () => {
    for (const reply of [{ status: 503, body: { error: 'BUSY' }, headers: { 'Retry-After': '3' } }, { status: 500, body: { error: 'INTERNAL_ERROR' } }]) {
      mockStore.__store.set(STORAGE_KEYS.profile, STORED_PROFILE);
      mockStore.__store.set(STORAGE_KEYS.refreshToken, 'refresh-0');
      const { controller } = build((r) => (r.path === '/api/v1/auth/refresh' ? reply : okHandler()(r)));
      await controller.init();
      expect(controller.getState()).toMatchObject({ status: 'DEGRADED', from: 'ONLINE' });
      expect(isSignedIn(controller.getState())).toBe(true);
      expect(mockStore.__store.get(STORAGE_KEYS.refreshToken)).toBe('refresh-0');
    }
  });

  it('only an authentication failure ends the restored session (rejected refresh token)', async () => {
    mockStore.__store.set(STORAGE_KEYS.profile, STORED_PROFILE);
    mockStore.__store.set(STORAGE_KEYS.refreshToken, 'refresh-0');
    const { controller } = build((r) =>
      r.path === '/api/v1/auth/refresh' ? { status: 401, body: { error: 'INVALID_REFRESH_TOKEN' } } : okHandler()(r),
    );
    await controller.init();
    expect(statusOf(controller)).toBe('SESSION_EXPIRED');
    expect(isSignedIn(controller.getState())).toBe(false);
    expect(mockStore.__store.has(STORAGE_KEYS.refreshToken)).toBe(false);
  });

  it('a different instance at startup is still refused (INSTANCE_MISMATCH), the session untouched', async () => {
    mockStore.__store.set(STORAGE_KEYS.profile, STORED_PROFILE);
    mockStore.__store.set(STORAGE_KEYS.refreshToken, 'refresh-0');
    const { controller, requests } = build(okHandler({ ...CAPS, instance_id: 'm3m3-ffffffffffffffff' }));
    await controller.init();
    expect(statusOf(controller)).toBe('INSTANCE_MISMATCH');
    expect(requests.every((r) => r.path === '/api/v1/capabilities')).toBe(true);
  });
});

describe('requests through the controller', () => {
  async function online(handler: Handler = okHandler()) {
    const b = build(handler);
    await b.controller.init();
    await b.controller.connect(INPUT);
    expect(statusOf(b.controller)).toBe('ONLINE');
    return b;
  }

  it('success keeps ONLINE and refreshes lastOkAt', async () => {
    let t = 1_000;
    const b = build(okHandler(), () => t);
    await b.controller.init();
    await b.controller.connect(INPUT);
    t = 5_000;
    await b.controller.request('/api/v1/status');
    expect(b.controller.getState()).toMatchObject({ status: 'ONLINE', lastOkAt: 5_000 });
  });

  it('network failure -> OFFLINE (last time kept); a later good probe -> ONLINE', async () => {
    let down = false;
    const b = await online((r) => {
      if (down && r.path === '/api/v1/status') throw new TypeError('offline');
      return okHandler()(r);
    });
    down = true;
    await expect(b.controller.request('/api/v1/status')).rejects.toMatchObject({ code: 'NETWORK' });
    expect(b.controller.getState()).toMatchObject({ status: 'OFFLINE', from: 'ONLINE', lastOkAt: 1_000 });
    down = false;
    await b.controller.retry();
    expect(statusOf(b.controller)).toBe('ONLINE');
  });

  it('503 BUSY -> DEGRADED with retry-after', async () => {
    const b = await online((r) =>
      r.path === '/api/v1/status' ? { status: 503, body: { error: 'BUSY' }, headers: { 'Retry-After': '2' } } : okHandler()(r),
    );
    await expect(b.controller.request('/api/v1/status')).rejects.toMatchObject({ code: 'BUSY' });
    expect(b.controller.getState()).toMatchObject({ status: 'DEGRADED', retryAfterSeconds: 2 });
  });

  it('401 + failed refresh -> SESSION_EXPIRED and storage wiped', async () => {
    const b = await online((r) => {
      if (r.path === '/api/v1/auth/refresh') return { status: 401, body: { error: 'INVALID_REFRESH_TOKEN' } };
      if (r.path === '/api/v1/status') return { status: 401, body: { error: 'UNAUTHORIZED' } };
      return okHandler()(r);
    });
    await expect(b.controller.request('/api/v1/status')).rejects.toMatchObject({ code: 'SESSION_EXPIRED' });
    expect(statusOf(b.controller)).toBe('SESSION_EXPIRED');
    expect(mockStore.__store.has(STORAGE_KEYS.refreshToken)).toBe(false);
  });

  it('a bad run id is the caller\'s problem: state stays ONLINE', async () => {
    const b = await online((r) =>
      r.path === '/api/v1/status' ? { status: 404, body: { error: 'RUN_NOT_FOUND' } } : okHandler()(r),
    );
    await expect(b.controller.request('/api/v1/status', { query: { run_id: 'x' } })).rejects.toMatchObject({ code: 'RUN_NOT_FOUND' });
    expect(statusOf(b.controller)).toBe('ONLINE');
  });

  it('requests are refused unless signed in', async () => {
    const { controller } = build(okHandler());
    await controller.init();
    await expect(controller.request('/api/v1/status')).rejects.toMatchObject({ code: 'BLOCKED' });
  });
});

describe('logout', () => {
  it('revokes on the server, wipes the refresh token, keeps the profile, returns to the form', async () => {
    const { controller, requests } = build(okHandler());
    await controller.init();
    await controller.connect(INPUT);
    await controller.logout();
    expect(requests.at(-1)?.path).toBe('/api/v1/auth/logout');
    expect(controller.getState()).toMatchObject({
      status: 'UNCONFIGURED',
      notice: 'LOGGED_OUT',
      profile: { username: 'tester', server: '192.0.2.20:8766' },
    });
    expect(mockStore.__store.has(STORAGE_KEYS.refreshToken)).toBe(false);
    expect(mockStore.__store.has(STORAGE_KEYS.profile)).toBe(true);
  });

  it('works offline', async () => {
    let down = false;
    const { controller } = build((r) => {
      if (down) throw new TypeError('offline');
      return okHandler()(r);
    });
    await controller.init();
    await controller.connect(INPUT);
    down = true;
    await controller.logout();
    expect(statusOf(controller)).toBe('UNCONFIGURED');
    expect(mockStore.__store.has(STORAGE_KEYS.refreshToken)).toBe(false);
  });
});
