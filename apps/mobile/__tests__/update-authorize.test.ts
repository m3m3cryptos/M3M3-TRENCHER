import { ApiClient } from '../src/api/client';
import { ConnectionController } from '../src/connection/controller';
import { createSecureSessionStorage } from '../src/storage/secureStorage';
import { CAPS, createFakeFetch, pair, type Handler } from './helpers';

jest.mock('expo-secure-store', () => {
  const store = new Map<string, string>();
  return {
    WHEN_UNLOCKED_THIS_DEVICE_ONLY: 6,
    getItemAsync: jest.fn(async (key: string) => store.get(key) ?? null),
    setItemAsync: jest.fn(async (key: string, value: string) => {
      store.set(key, value);
    }),
    deleteItemAsync: jest.fn(async (key: string) => {
      store.delete(key);
    }),
    __store: store,
  };
});

beforeEach(() => {
  (jest.requireMock('expo-secure-store') as { __store: Map<string, string> }).__store.clear();
});

async function signedIn(handler?: Handler) {
  const { fetch, requests } = createFakeFetch(
    handler ??
      ((r) => {
        if (r.path === '/api/v1/capabilities') return { body: CAPS };
        if (r.path === '/api/v1/auth/login') return { body: pair(1) };
        if (r.path === '/api/v1/auth/refresh') return { body: pair(2) };
        return { body: {} };
      }),
  );
  const controller = new ConnectionController({
    storage: createSecureSessionStorage(),
    createClient: (baseUrl, s) => new ApiClient({ baseUrl, tokenStore: s.refreshTokens, fetchImpl: fetch, sleep: async () => undefined }),
  });
  await controller.init();
  await controller.connect({ server: '192.0.2.20:8766', ssl: false, username: 'tester', password: 'pw' });
  return { controller, requests };
}

describe('ConnectionController.authorizeDownload', () => {
  it('returns the absolute APK url and the Bearer token for the one allowed route', async () => {
    const { controller } = await signedIn();
    const auth = await controller.authorizeDownload('/api/v1/mobile/android/apk/200');
    expect(auth).toEqual({ url: 'http://192.0.2.20:8766/api/v1/mobile/android/apk/200', token: 'access-1' });
  });

  it('refuses every other path before touching the token', async () => {
    const { controller, requests } = await signedIn();
    const before = requests.length;
    for (const path of ['/api/v1/status', '/api/v1/auth/logout', '/api/v1/mobile/android/update', 'http://evil/api/v1/mobile/android/apk/2', '/api/v1/mobile/android/apk/2?x']) {
      await expect(controller.authorizeDownload(path)).rejects.toMatchObject({ code: 'FORBIDDEN_REQUEST' });
    }
    expect(requests.length).toBe(before);
  });

  it('is blocked when not signed in', async () => {
    const controller = new ConnectionController({ storage: createSecureSessionStorage() });
    await expect(controller.authorizeDownload('/api/v1/mobile/android/apk/200')).rejects.toMatchObject({ code: 'BLOCKED' });
  });

  it('a stale token forces one single-flight refresh and feeds failures into the state machine', async () => {
    const { controller, requests } = await signedIn();
    const auth = await controller.authorizeDownload('/api/v1/mobile/android/apk/200', 'access-1');
    expect(auth.token).toBe('access-2');
    expect(requests.filter((r) => r.path === '/api/v1/auth/refresh')).toHaveLength(1);
  });

  it('a revoked session ends in SESSION_EXPIRED', async () => {
    const { controller } = await signedIn((r) => {
      if (r.path === '/api/v1/capabilities') return { body: CAPS };
      if (r.path === '/api/v1/auth/login') return { body: pair(1) };
      if (r.path === '/api/v1/auth/refresh') return { status: 401, body: { error: 'INVALID_REFRESH_TOKEN' } };
      return { body: {} };
    });
    await expect(controller.authorizeDownload('/api/v1/mobile/android/apk/200', 'access-1')).rejects.toBeDefined();
    expect(controller.getState().status).toBe('SESSION_EXPIRED');
  });
});
