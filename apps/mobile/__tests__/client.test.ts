import { ApiClient, assertRequestAllowed } from '../src/api/client';
import { ApiError, mapHttpError, parseRetryAfter } from '../src/api/errors';
import { CAPS, createFakeFetch, createMemoryTokenStore, pair, type Handler } from './helpers';

function setup(handler: Handler, opts: { stored?: string | null; timeoutMs?: number; maxAutoRetries?: number } = {}) {
  const { fetch, requests } = createFakeFetch(handler);
  const tokenStore = createMemoryTokenStore(opts.stored ?? null);
  const sleeps: number[] = [];
  const onSessionExpired = jest.fn();
  const client = new ApiClient({
    baseUrl: 'http://192.0.2.20:8766/',
    tokenStore,
    fetchImpl: fetch,
    timeoutMs: opts.timeoutMs ?? 1000,
    maxAutoRetries: opts.maxAutoRetries,
    sleep: async (ms) => {
      sleeps.push(ms);
    },
    onSessionExpired,
  });
  return { client, requests, tokenStore, sleeps, onSessionExpired };
}

const err = async (promise: Promise<unknown>): Promise<ApiError> => {
  try {
    await promise;
  } catch (error) {
    if (error instanceof ApiError) return error;
    throw error;
  }
  throw new Error('expected rejection');
};

describe('capabilities', () => {
  it('GETs without Authorization and validates the shape', async () => {
    const { client, requests } = setup(() => ({ body: CAPS }));
    const caps = await client.capabilities();
    expect(caps.instance_id).toBe(CAPS.instance_id);
    expect(requests).toHaveLength(1);
    expect(requests[0]).toMatchObject({ method: 'GET', url: 'http://192.0.2.20:8766/api/v1/capabilities' });
    expect(requests[0]?.headers.Authorization).toBeUndefined();
  });
  it('rejects a malformed body as INVALID_RESPONSE', async () => {
    const { client } = setup(() => ({ body: { hello: 'world' } }));
    expect((await err(client.capabilities())).code).toBe('INVALID_RESPONSE');
  });
  it('rejects a non-JSON 200 as INVALID_RESPONSE', async () => {
    const { client } = setup(() => ({ text: '<html>nope</html>' }));
    expect((await err(client.capabilities())).code).toBe('INVALID_RESPONSE');
  });
});

describe('login', () => {
  it('POSTs credentials, keeps the access token in memory and persists only the refresh token', async () => {
    const { client, requests, tokenStore } = setup(() => ({ body: pair(1) }));
    await client.login('tester', 'correct horse battery');
    expect(requests[0]).toMatchObject({
      method: 'POST',
      path: '/api/v1/auth/login',
      body: { username: 'tester', password: 'correct horse battery' },
    });
    expect(requests[0]?.headers['Content-Type']).toBe('application/json');
    expect(client.hasAccessToken).toBe(true);
    expect(tokenStore.writes).toEqual(['refresh-1']);
    expect(JSON.stringify(tokenStore.writes)).not.toContain('access-1');
    expect(JSON.stringify(tokenStore.writes)).not.toContain('correct horse');
  });
  it('maps INVALID_CREDENTIALS and does not store anything', async () => {
    const { client, tokenStore } = setup(() => ({ status: 401, body: { error: 'INVALID_CREDENTIALS' } }));
    const e = await err(client.login('a', 'b'));
    expect(e.code).toBe('INVALID_CREDENTIALS');
    expect(e.status).toBe(401);
    expect(tokenStore.writes).toEqual([]);
    expect(client.hasAccessToken).toBe(false);
  });
  it('LOGIN_LOCKED is surfaced with its Retry-After and never retried automatically', async () => {
    const { client, requests, sleeps } = setup(() => ({
      status: 429,
      body: { error: 'LOGIN_LOCKED' },
      headers: { 'Retry-After': '900' },
    }));
    const e = await err(client.login('a', 'b'));
    expect(e).toMatchObject({ code: 'LOGIN_LOCKED', retryAfterSeconds: 900 });
    expect(requests).toHaveLength(1);
    expect(sleeps).toEqual([]);
  });
});

describe('error mapping', () => {
  it('uses the server error code', () => {
    for (const code of [
      'INVALID_CREDENTIALS',
      'LOGIN_LOCKED',
      'RATE_LIMITED',
      'BUSY',
      'UNAUTHORIZED',
      'INVALID_REFRESH_TOKEN',
      'INVALID_RUN_ID',
      'RUN_NOT_FOUND',
      'INVALID_LIMIT',
      'TOKEN_NOT_FOUND',
    ]) {
      expect(mapHttpError(400, { error: code }, null).code).toBe(code);
    }
  });
  it('falls back to the status when the body is not an API error', () => {
    expect(mapHttpError(401, null, null).code).toBe('UNAUTHORIZED');
    expect(mapHttpError(429, undefined, 3)).toMatchObject({ code: 'RATE_LIMITED', retryAfterSeconds: 3 });
    expect(mapHttpError(503, 'x', null).code).toBe('BUSY');
    expect(mapHttpError(404, {}, null).code).toBe('NOT_FOUND');
    expect(mapHttpError(405, {}, null).code).toBe('METHOD_NOT_ALLOWED');
    expect(mapHttpError(500, {}, null).code).toBe('INTERNAL_ERROR');
    expect(mapHttpError(418, {}, null).code).toBe('UNKNOWN');
    expect(mapHttpError(400, { error: 'SOMETHING_NEW' }, null).code).toBe('INVALID_REQUEST');
  });
  it('parseRetryAfter accepts delta-seconds only and clamps', () => {
    expect(parseRetryAfter('5')).toBe(5);
    expect(parseRetryAfter(' 900 ')).toBe(900);
    expect(parseRetryAfter('99999999')).toBeNull();
    expect(parseRetryAfter('9999999')).toBe(3600);
    expect(parseRetryAfter('Wed, 21 Oct 2026 07:28:00 GMT')).toBeNull();
    expect(parseRetryAfter(null)).toBeNull();
    expect(parseRetryAfter('-1')).toBeNull();
  });
  it('maps over the wire', async () => {
    const { client } = setup(() => ({ status: 404, body: { error: 'RUN_NOT_FOUND' } }));
    await client.login('a', 'b').catch(() => undefined);
    const s2 = setup((r) =>
      r.path === '/api/v1/auth/login' ? { body: pair(1) } : { status: 404, body: { error: 'RUN_NOT_FOUND' } },
    );
    await s2.client.login('a', 'b');
    expect((await err(s2.client.get('/api/v1/status', { query: { run_id: 'x' } }))).code).toBe('RUN_NOT_FOUND');
    expect(s2.requests.at(-1)?.url).toContain('/api/v1/status?run_id=x');
  });
});

describe('transport', () => {
  it('a hung server times out -> TIMEOUT (transport => OFFLINE in the state machine)', async () => {
    const { client } = setup(() => new Promise(() => undefined), { timeoutMs: 30 });
    const e = await err(client.capabilities());
    expect(e.code).toBe('TIMEOUT');
    expect(e.isTransport).toBe(true);
  });
  it('a rejected fetch -> NETWORK', async () => {
    const { client } = setup(() => {
      throw new TypeError('Network request failed');
    });
    const e = await err(client.capabilities());
    expect(e.code).toBe('NETWORK');
    expect(e.isTransport).toBe(true);
  });
  it('an external abort -> ABORTED (not OFFLINE)', async () => {
    const { client } = setup(() => new Promise(() => undefined), { timeoutMs: 5000 });
    const controller = new AbortController();
    const pending = err(client.capabilities(controller.signal));
    controller.abort();
    expect((await pending).code).toBe('ABORTED');
  });
});

describe('Retry-After', () => {
  it('BUSY with Retry-After is waited out (injected sleep) and retried for GETs', async () => {
    let calls = 0;
    const { client, sleeps, requests } = setup(() => {
      calls += 1;
      return calls === 1
        ? { status: 503, body: { error: 'BUSY' }, headers: { 'Retry-After': '2' } }
        : { body: CAPS };
    });
    await client.capabilities();
    expect(sleeps).toEqual([2000]);
    expect(requests).toHaveLength(2);
  });
  it('RATE_LIMITED too, up to maxAutoRetries, then the error is surfaced with its delay', async () => {
    const { client, sleeps, requests } = setup(
      () => ({ status: 429, body: { error: 'RATE_LIMITED' }, headers: { 'Retry-After': '3' } }),
      { maxAutoRetries: 2 },
    );
    const e = await err(client.capabilities());
    expect(e).toMatchObject({ code: 'RATE_LIMITED', retryAfterSeconds: 3 });
    expect(sleeps).toEqual([3000, 3000]);
    expect(requests).toHaveLength(3);
  });
  it('a long Retry-After is not waited out; it is surfaced for the DEGRADED back-off', async () => {
    const { client, sleeps, requests } = setup(() => ({
      status: 503,
      body: { error: 'BUSY' },
      headers: { 'Retry-After': '60' },
    }));
    const e = await err(client.capabilities());
    expect(e).toMatchObject({ code: 'BUSY', retryAfterSeconds: 60 });
    expect(sleeps).toEqual([]);
    expect(requests).toHaveLength(1);
  });
});

describe('single-flight refresh', () => {
  const sessionHandler = (state: { refreshCalls: number; refreshDelay?: number; refreshReply?: () => object }): Handler =>
    async (r) => {
      if (r.path === '/api/v1/auth/login') return { body: pair(1) };
      if (r.path === '/api/v1/auth/refresh') {
        state.refreshCalls += 1;
        if (state.refreshReply) return { status: 401, body: state.refreshReply(), delayMs: state.refreshDelay ?? 20 };
        return { body: pair(2), delayMs: state.refreshDelay ?? 20 };
      }
      // data route: only the second access token is accepted
      return r.headers.Authorization === 'Bearer access-2'
        ? { body: { ok: true, path: r.path } }
        : { status: 401, body: { error: 'UNAUTHORIZED' } };
    };

  it('5 concurrent requests that all get 401 trigger exactly ONE refresh', async () => {
    const state = { refreshCalls: 0 };
    const { client, requests, tokenStore } = setup(sessionHandler(state));
    await client.login('tester', 'pw');
    const results = await Promise.all(
      ['status', 'readiness', 'providers', 'activity', 'tokens'].map((p) => client.get(`/api/v1/${p}`)),
    );
    expect(results).toHaveLength(5);
    expect(state.refreshCalls).toBe(1);
    expect(requests.filter((r) => r.path === '/api/v1/auth/refresh')).toHaveLength(1);
    // refresh sent the stored token, and the rotated token replaced it
    expect(requests.find((r) => r.path === '/api/v1/auth/refresh')?.body).toEqual({ refresh_token: 'refresh-1' });
    expect(tokenStore.value()).toBe('refresh-2');
  });

  it('the rotated refresh token is persisted before any request uses the new access token', async () => {
    const state = { refreshCalls: 0 };
    const base = sessionHandler(state);
    const { client, tokenStore } = setup(async (r) => {
      if (r.headers.Authorization === 'Bearer access-2') expect(tokenStore.value()).toBe('refresh-2');
      return base(r);
    });
    await client.login('tester', 'pw');
    await Promise.all([client.get('/api/v1/status'), client.get('/api/v1/runs')]);
    expect(state.refreshCalls).toBe(1);
  });

  it('a late 401 carrying the OLD token after the refresh finished does not refresh again', async () => {
    const state = { refreshCalls: 0 };
    const { client } = setup(sessionHandler(state));
    await client.login('tester', 'pw');
    await client.get('/api/v1/status'); // refresh #1 happens here
    expect(state.refreshCalls).toBe(1);
    await client.get('/api/v1/readiness'); // already on access-2
    expect(state.refreshCalls).toBe(1);
  });

  it('refresh rejected with INVALID_REFRESH_TOKEN -> SESSION_EXPIRED for every waiter, one refresh call, storage wiped', async () => {
    const state = { refreshCalls: 0, refreshReply: () => ({ error: 'INVALID_REFRESH_TOKEN' }) };
    const { client, tokenStore, onSessionExpired } = setup(sessionHandler(state));
    await client.login('tester', 'pw');
    const outcomes = await Promise.allSettled(
      [1, 2, 3, 4, 5].map((n) => client.get(`/api/v1/status`, { query: { n } })),
    );
    expect(outcomes.every((o) => o.status === 'rejected')).toBe(true);
    for (const o of outcomes) {
      expect((o as PromiseRejectedResult).reason).toMatchObject({ code: 'SESSION_EXPIRED' });
    }
    expect(state.refreshCalls).toBe(1);
    expect(tokenStore.value()).toBeNull();
    expect(client.hasAccessToken).toBe(false);
    expect(onSessionExpired).toHaveBeenCalledTimes(1);
  });

  it('refresh failing for a transport/BUSY reason keeps the session (stored token untouched)', async () => {
    let refreshing = false;
    const { client, tokenStore, onSessionExpired } = setup((r) => {
      if (r.path === '/api/v1/auth/login') return { body: pair(1) };
      if (r.path === '/api/v1/auth/refresh') {
        refreshing = true;
        return { status: 503, body: { error: 'BUSY' }, headers: { 'Retry-After': '1' } };
      }
      return { status: 401, body: { error: 'UNAUTHORIZED' } };
    });
    await client.login('tester', 'pw');
    const e = await err(client.get('/api/v1/status'));
    expect(refreshing).toBe(true);
    expect(e.code).toBe('BUSY');
    expect(tokenStore.value()).toBe('refresh-1');
    expect(onSessionExpired).not.toHaveBeenCalled();
  });

  it('refresh is never auto-retried (a rotated token must not be replayed)', async () => {
    const { client, requests } = setup((r) => {
      if (r.path === '/api/v1/auth/login') return { body: pair(1) };
      if (r.path === '/api/v1/auth/refresh') return { status: 429, body: { error: 'RATE_LIMITED' }, headers: { 'Retry-After': '1' } };
      return { status: 401, body: { error: 'UNAUTHORIZED' } };
    });
    await client.login('tester', 'pw');
    await err(client.get('/api/v1/status'));
    expect(requests.filter((r) => r.path === '/api/v1/auth/refresh')).toHaveLength(1);
  });

  it('a fresh token that is still rejected means the session was revoked -> SESSION_EXPIRED', async () => {
    const { client, tokenStore } = setup((r) => {
      if (r.path === '/api/v1/auth/login') return { body: pair(1) };
      if (r.path === '/api/v1/auth/refresh') return { body: pair(2) };
      return { status: 401, body: { error: 'UNAUTHORIZED' } };
    });
    await client.login('tester', 'pw');
    expect((await err(client.get('/api/v1/status'))).code).toBe('SESSION_EXPIRED');
    expect(tokenStore.value()).toBeNull();
  });

  it('restoreSession uses the stored refresh token; without one the session is expired', async () => {
    const ok = setup(() => ({ body: pair(7) }), { stored: 'refresh-6' });
    await ok.client.restoreSession();
    expect(ok.requests[0]?.body).toEqual({ refresh_token: 'refresh-6' });
    expect(ok.tokenStore.value()).toBe('refresh-7');
    expect(ok.client.hasAccessToken).toBe(true);

    const none = setup(() => ({ body: pair(7) }), { stored: null });
    expect((await err(none.client.restoreSession())).code).toBe('SESSION_EXPIRED');
    expect(none.requests).toHaveLength(0);
  });

  it('concurrent restoreSession + 401 share the same single refresh', async () => {
    let refreshCalls = 0;
    const { client } = setup(
      async (r) => {
        if (r.path === '/api/v1/auth/refresh') {
          refreshCalls += 1;
          return { body: pair(2), delayMs: 20 };
        }
        return r.headers.Authorization === 'Bearer access-2' ? { body: { ok: 1 } } : { status: 401, body: { error: 'UNAUTHORIZED' } };
      },
      { stored: 'refresh-1' },
    );
    await Promise.all([client.restoreSession(), client.get('/api/v1/status'), client.get('/api/v1/runs')]);
    expect(refreshCalls).toBe(1);
  });
});

describe('logout', () => {
  it('revokes on the server and wipes the stored session', async () => {
    const { client, requests, tokenStore } = setup((r) =>
      r.path === '/api/v1/auth/login' ? { body: pair(1) } : { body: { status: 'LOGGED_OUT' } },
    );
    await client.login('a', 'b');
    expect(tokenStore.value()).toBe('refresh-1');
    await client.logout();
    expect(requests.at(-1)).toMatchObject({ method: 'POST', path: '/api/v1/auth/logout' });
    expect(requests.at(-1)?.headers.Authorization).toBe('Bearer access-1');
    expect(tokenStore.value()).toBeNull();
    expect(client.hasAccessToken).toBe(false);
  });
  it('wipes locally even if the server is unreachable', async () => {
    let down = false;
    const { client, tokenStore } = setup((r) => {
      if (down) throw new TypeError('offline');
      return { body: pair(1) };
    });
    await client.login('a', 'b');
    down = true;
    await client.logout();
    expect(tokenStore.value()).toBeNull();
    expect(client.hasAccessToken).toBe(false);
  });
  it('with an expired access token it refreshes once and then revokes for real', async () => {
    const paths: string[] = [];
    const { client, tokenStore } = setup((r) => {
      paths.push(r.path);
      if (r.path === '/api/v1/auth/login') return { body: pair(1) };
      if (r.path === '/api/v1/auth/refresh') return { body: pair(2) };
      return r.headers.Authorization === 'Bearer access-2'
        ? { body: { status: 'LOGGED_OUT' } }
        : { status: 401, body: { error: 'UNAUTHORIZED' } };
    });
    await client.login('a', 'b');
    await client.logout();
    expect(paths).toEqual([
      '/api/v1/auth/login',
      '/api/v1/auth/logout',
      '/api/v1/auth/refresh',
      '/api/v1/auth/logout',
    ]);
    expect(tokenStore.value()).toBeNull();
  });
});

describe('request guard', () => {
  it('only GET anywhere and POST on the three auth paths', () => {
    expect(() => assertRequestAllowed('GET', '/api/v1/status')).not.toThrow();
    for (const p of ['login', 'refresh', 'logout']) {
      expect(() => assertRequestAllowed('POST', `/api/v1/auth/${p}`)).not.toThrow();
    }
    for (const method of ['PUT', 'PATCH', 'DELETE', 'HEAD', 'OPTIONS']) {
      expect(() => assertRequestAllowed(method, '/api/v1/status')).toThrow(ApiError);
    }
    expect(() => assertRequestAllowed('POST', '/api/v1/tokens')).toThrow(ApiError);
    expect(() => assertRequestAllowed('POST', '/api/v1/wallet/watchlist')).not.toThrow();
    expect(() => assertRequestAllowed('POST', '/api/v1/wallet')).toThrow(ApiError);
    expect(() => assertRequestAllowed('POST', '/api/v1/auth/login/../../tokens')).toThrow(ApiError);
    expect(() => assertRequestAllowed('GET', '/other')).toThrow(ApiError);
    expect(() => assertRequestAllowed('GET', '/api/v1/status?x=1')).toThrow(ApiError);
  });
  it('get() refuses paths outside /api/v1 without touching the network', async () => {
    const { client, requests } = setup(() => ({ body: pair(1) }));
    await client.login('a', 'b');
    const before = requests.length;
    expect((await err(client.get('/etc/passwd'))).code).toBe('FORBIDDEN_REQUEST');
    expect(requests).toHaveLength(before);
  });
});

describe('wallet watchlist (the only non-auth POST)', () => {
  it('posts {action, address} with the bearer and is never retried automatically', async () => {
    let calls = 0;
    const { client, requests } = setup((r) => {
      if (r.path === '/api/v1/auth/login') return { body: pair(1) };
      calls += 1;
      return { status: 503, body: { error: 'BUSY' }, headers: { 'Retry-After': '1' } };
    });
    await client.login('tester', 'pw');
    expect((await err(client.changeWalletWatchlist('add', 'USxhdMQhkMoYC52vEK6giwuQeu2F5SWuXeqS3EeyidB'))).code).toBe('BUSY');
    expect(calls).toBe(1);
    const post = requests.find((r) => r.path === '/api/v1/wallet/watchlist');
    expect(post).toMatchObject({ method: 'POST', body: { action: 'add', address: 'USxhdMQhkMoYC52vEK6giwuQeu2F5SWuXeqS3EeyidB' } });
    expect(post?.headers.Authorization).toBe('Bearer access-1');
  });

  it('after a 401 it refreshes and resends exactly once (the server rejects before any change)', async () => {
    let posts = 0;
    let refreshed = 0;
    const { client } = setup((r) => {
      if (r.path === '/api/v1/auth/login') return { body: pair(1) };
      if (r.path === '/api/v1/auth/refresh') {
        refreshed += 1;
        return { body: pair(2) };
      }
      posts += 1;
      return { status: 401, body: { error: 'UNAUTHORIZED' } };
    });
    await client.login('tester', 'pw');
    const failure = await err(client.changeWalletWatchlist('add', 'USxhdMQhkMoYC52vEK6giwuQeu2F5SWuXeqS3EeyidB'));
    expect(posts).toBe(2);
    expect(refreshed).toBe(1);
    expect(['UNAUTHORIZED', 'SESSION_EXPIRED']).toContain(failure.code);
  });

  it('maps the server rejection codes', async () => {
    const { client } = setup((r) => (r.path === '/api/v1/auth/login' ? { body: pair(1) } : { status: 400, body: { error: 'WATCHLIST_FULL' } }));
    await client.login('tester', 'pw');
    expect((await err(client.changeWalletWatchlist('add', 'x'))).code).toBe('WATCHLIST_FULL');
  });
});
