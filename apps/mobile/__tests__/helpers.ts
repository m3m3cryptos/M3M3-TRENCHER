import type { RefreshTokenStore } from '../src/api/client';

export interface RecordedRequest {
  url: string;
  path: string;
  method: string;
  headers: Record<string, string>;
  body: unknown;
}

export interface FakeReply {
  status?: number;
  body?: unknown;
  headers?: Record<string, string>;
  /** Raw text body, overrides `body`. */
  text?: string;
  delayMs?: number;
}

export type Handler = (request: RecordedRequest) => FakeReply | Promise<FakeReply>;

export function createFakeFetch(handler: Handler): { fetch: typeof fetch; requests: RecordedRequest[] } {
  const requests: RecordedRequest[] = [];
  const fakeFetch = (async (input: string | URL | Request, init?: RequestInit) => {
    const url = String(input);
    const parsed = new URL(url);
    const headers = (init?.headers ?? {}) as Record<string, string>;
    const rawBody = typeof init?.body === 'string' ? init.body : undefined;
    const request: RecordedRequest = {
      url,
      path: parsed.pathname,
      method: init?.method ?? 'GET',
      headers,
      body: rawBody ? JSON.parse(rawBody) : undefined,
    };
    requests.push(request);
    const signal = init?.signal ?? null;
    const reply = await new Promise<FakeReply>((resolve, reject) => {
      const onAbort = (): void => reject(Object.assign(new Error('aborted'), { name: 'AbortError' }));
      if (signal?.aborted) return onAbort();
      signal?.addEventListener('abort', onAbort, { once: true });
      Promise.resolve(handler(request)).then(
        (value) => {
          if (value.delayMs) setTimeout(() => resolve(value), value.delayMs);
          else resolve(value);
        },
        reject,
      );
    });
    const status = reply.status ?? 200;
    const responseHeaders = reply.headers ?? {};
    return {
      ok: status >= 200 && status < 300,
      status,
      headers: {
        get: (name: string) =>
          Object.entries(responseHeaders).find(([k]) => k.toLowerCase() === name.toLowerCase())?.[1] ?? null,
      },
      text: async () => reply.text ?? (reply.body === undefined ? '' : JSON.stringify(reply.body)),
    } as unknown as Response;
  }) as typeof fetch;
  return { fetch: fakeFetch, requests };
}

export function createMemoryTokenStore(initial: string | null = null): RefreshTokenStore & {
  value: () => string | null;
  writes: string[];
} {
  let current = initial;
  const writes: string[] = [];
  return {
    get: async () => current,
    set: async (token) => {
      writes.push(token);
      current = token;
    },
    clear: async () => {
      current = null;
    },
    value: () => current,
    writes,
  };
}

export const CAPS = {
  server: 'M3M3 Trencher',
  api_version: 'v1',
  instance_id: 'm3m3-0123456789abcdef',
  tls: false,
  capabilities: { runs: 'READ_ONLY', execution: 'DISABLED' },
  auth: { type: 'password' },
};

export const pair = (n: number) => ({
  access_token: `access-${n}`,
  access_expires_in: 900,
  refresh_token: `refresh-${n}`,
  refresh_expires_in: 2592000,
  token_type: 'Bearer',
});
