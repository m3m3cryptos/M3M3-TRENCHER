/** Error codes the M3M3 mobile API returns (docs/architecture/MOBILE_API_V1.md) plus client-side ones. */
export const SERVER_ERROR_CODES = [
  'INVALID_CREDENTIALS',
  'LOGIN_LOCKED',
  'RATE_LIMITED',
  'BUSY',
  'UNAUTHORIZED',
  'INVALID_REFRESH_TOKEN',
  'INVALID_REQUEST',
  'INVALID_RUN_ID',
  'RUN_NOT_FOUND',
  'INVALID_LIMIT',
  'INVALID_OFFSET',
  'INVALID_STATE',
  'V1_ONLY', // the route exists but the selected run is not a V1 provenance campaign
  'TOKEN_NOT_FOUND',
  'NOT_FOUND',
  'METHOD_NOT_ALLOWED',
  'INTERNAL_ERROR',
  // Wallet watchlist (POST /api/v1/wallet/watchlist)
  'INVALID_ADDRESS',
  'INVALID_ACTION',
  'WATCHLIST_FULL',
  'WATCHLIST_BUSY',
  'WATCHLIST_UNREADABLE',
] as const;

export type ServerErrorCode = (typeof SERVER_ERROR_CODES)[number];

export type ClientErrorCode =
  | 'SESSION_EXPIRED' // refresh failed with INVALID_REFRESH_TOKEN (or no refresh token at all)
  | 'NETWORK' // fetch rejected: no route, DNS, refused, TLS failure
  | 'TIMEOUT' // AbortController fired
  | 'INVALID_RESPONSE' // 2xx with a body that is not the expected JSON
  | 'STORAGE_ERROR' // secure storage refused a write
  | 'BLOCKED' // request refused locally (instance mismatch, incompatible server, no session)
  | 'FORBIDDEN_REQUEST' // local guard: only GET and auth/* POSTs are allowed
  | 'ABORTED' // caller cancelled (e.g. run switched)
  | 'UNKNOWN';

export type ApiErrorCode = ServerErrorCode | ClientErrorCode;

const SERVER_CODES: ReadonlySet<string> = new Set(SERVER_ERROR_CODES);

export function isServerErrorCode(value: unknown): value is ServerErrorCode {
  return typeof value === 'string' && SERVER_CODES.has(value);
}

export class ApiError extends Error {
  readonly code: ApiErrorCode;
  readonly status: number | null;
  /** Seconds from the Retry-After header (clamped), when the server sent one. */
  readonly retryAfterSeconds: number | null;

  constructor(
    code: ApiErrorCode,
    options: { status?: number | null; retryAfterSeconds?: number | null; message?: string } = {},
  ) {
    super(options.message ?? code);
    this.name = 'ApiError';
    this.code = code;
    this.status = options.status ?? null;
    this.retryAfterSeconds = options.retryAfterSeconds ?? null;
  }

  /** The request never produced an HTTP answer. */
  get isTransport(): boolean {
    return this.code === 'NETWORK' || this.code === 'TIMEOUT';
  }

  /** The server asked us to slow down or come back later. */
  get isBackpressure(): boolean {
    return this.code === 'BUSY' || this.code === 'RATE_LIMITED';
  }
}

export function isApiError(value: unknown): value is ApiError {
  return value instanceof ApiError;
}

const MAX_RETRY_AFTER_SECONDS = 3600;

/** Parses a Retry-After header given in delta-seconds. HTTP-date form is not used by the server. */
export function parseRetryAfter(raw: string | null | undefined): number | null {
  if (raw === null || raw === undefined) return null;
  const trimmed = raw.trim();
  if (!/^\d{1,7}$/.test(trimmed)) return null;
  return Math.min(Number(trimmed), MAX_RETRY_AFTER_SECONDS);
}

/** Maps an HTTP failure to a typed error: prefer the server's `error` code, else derive from status. */
export function mapHttpError(status: number, body: unknown, retryAfterSeconds: number | null): ApiError {
  const bodyCode =
    typeof body === 'object' && body !== null && 'error' in body ? (body as { error: unknown }).error : null;
  let code: ApiErrorCode;
  if (isServerErrorCode(bodyCode)) {
    code = bodyCode;
  } else if (status === 401) {
    code = 'UNAUTHORIZED';
  } else if (status === 429) {
    code = 'RATE_LIMITED';
  } else if (status === 503) {
    code = 'BUSY';
  } else if (status === 404) {
    code = 'NOT_FOUND';
  } else if (status === 405) {
    code = 'METHOD_NOT_ALLOWED';
  } else if (status === 400) {
    code = 'INVALID_REQUEST';
  } else if (status >= 500) {
    code = 'INTERNAL_ERROR';
  } else {
    code = 'UNKNOWN';
  }
  return new ApiError(code, { status, retryAfterSeconds });
}
