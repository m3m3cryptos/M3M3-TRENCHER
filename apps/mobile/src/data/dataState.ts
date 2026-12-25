import type { ApiErrorCode } from '../api/errors';

/**
 * Why a screen has (or has not) data. Distinguishes failures that look alike to the user:
 * a real zero is DATA/EMPTY, never UNAVAILABLE; a network failure is never a session expiry.
 */
export type DataState =
  | 'LOADING'
  | 'NETWORK_ERROR' // the server could not be reached
  | 'SESSION_EXPIRED'
  | 'UNAVAILABLE' // the server answered but has no such data (V1_ONLY on a legacy run, 404, blocked)
  | 'SERVER_ERROR'
  | 'STALE' // data is shown but the last refresh failed or is old
  | 'EMPTY' // answered, real zero rows
  | 'DATA';

export function classifyError(code: ApiErrorCode): DataState {
  switch (code) {
    case 'NETWORK':
    case 'TIMEOUT':
      return 'NETWORK_ERROR';
    case 'SESSION_EXPIRED':
    case 'UNAUTHORIZED':
    case 'INVALID_REFRESH_TOKEN':
      return 'SESSION_EXPIRED';
    case 'V1_ONLY':
    case 'NOT_FOUND':
    case 'RUN_NOT_FOUND':
    case 'BLOCKED':
      return 'UNAVAILABLE';
    default:
      return 'SERVER_ERROR';
  }
}

export function dataStateOf(input: {
  hasData: boolean;
  isEmpty: boolean;
  error: ApiErrorCode | null;
  loading: boolean;
  stale: boolean;
}): DataState {
  if (input.hasData) {
    if (input.error !== null || input.stale) return 'STALE';
    return input.isEmpty ? 'EMPTY' : 'DATA';
  }
  if (input.error !== null) return classifyError(input.error);
  return 'LOADING';
}
