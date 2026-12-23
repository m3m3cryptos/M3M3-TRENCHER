import { ApiClient } from '../src/api/client';
import { createFakeFetch, createMemoryTokenStore, pair } from './helpers';

function setup(stored: string | null = 'refresh-0') {
  const { fetch, requests } = createFakeFetch((r) => {
    if (r.path === '/api/v1/auth/refresh') return { body: pair(requests.filter((x) => x.path === '/api/v1/auth/refresh').length) };
    return { body: {} };
  });
  const client = new ApiClient({ baseUrl: 'http://192.0.2.20:8766', tokenStore: createMemoryTokenStore(stored), fetchImpl: fetch, sleep: async () => undefined });
  return { client, requests };
}

describe('ApiClient.accessTokenForDownload', () => {
  it('refreshes when there is no access token, once even for concurrent callers', async () => {
    const { client, requests } = setup();
    const [a, b] = await Promise.all([client.accessTokenForDownload(), client.accessTokenForDownload()]);
    expect(a).toBe('access-1');
    expect(b).toBe('access-1');
    expect(requests.filter((r) => r.path === '/api/v1/auth/refresh')).toHaveLength(1);
  });

  it('reuses the current token without a request', async () => {
    const { client, requests } = setup();
    await client.accessTokenForDownload();
    await client.accessTokenForDownload();
    expect(requests).toHaveLength(1);
  });

  it('refreshes when the caller reports its token as stale, but not if somebody already refreshed', async () => {
    const { client, requests } = setup();
    const first = await client.accessTokenForDownload();
    const second = await client.accessTokenForDownload(first);
    expect(second).toBe('access-2');
    const third = await client.accessTokenForDownload(first); // `first` is no longer the current token
    expect(third).toBe('access-2');
    expect(requests.filter((r) => r.path === '/api/v1/auth/refresh')).toHaveLength(2);
  });

  it('without any session it fails with SESSION_EXPIRED', async () => {
    const { client } = setup(null);
    await expect(client.accessTokenForDownload()).rejects.toMatchObject({ code: 'SESSION_EXPIRED' });
  });
});
