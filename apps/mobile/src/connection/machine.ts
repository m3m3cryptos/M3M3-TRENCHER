import type { ApiErrorCode } from '../api/errors';
import { EXPECTED_API_VERSION, EXPECTED_SERVER_NAME, type Capabilities } from '../api/types';
import type { ConnectionProfile } from './profile';

/**
 * Connection state machine. Pure TypeScript, no React, no I/O, no clock:
 * `reduce(state, event)` returns the next state; the controller performs the side effects.
 *
 *   UNCONFIGURED -> VERIFYING_INSTANCE -> AUTHENTICATING -> ONLINE
 *   ONLINE <-> DEGRADED | OFFLINE ;  ONLINE -> SESSION_EXPIRED | INSTANCE_MISMATCH | INCOMPATIBLE
 *
 * Fail closed: anything unexpected ends in a state that blocks data access, and
 * INSTANCE_MISMATCH only leaves through an explicit TRUST_NEW_INSTANCE or LOGOUT.
 */

export interface InstanceInfo {
  server: string;
  apiVersion: string;
  instanceId: string;
  tls: boolean;
}

export type Stage = 'VERIFYING_INSTANCE' | 'AUTHENTICATING' | 'ONLINE';
export type IncompatibleReason = 'SERVER_NAME' | 'API_VERSION' | 'NOT_M3M3' | 'INVALID_RESPONSE';

export interface Failure {
  code: ApiErrorCode;
  retryAfterSeconds: number | null;
}

export type ConnectionState =
  | { status: 'UNCONFIGURED'; profile: ConnectionProfile | null; notice: 'LOGGED_OUT' | 'INSTANCE_TRUSTED' | null }
  | { status: 'VERIFYING_INSTANCE'; profile: ConnectionProfile }
  | { status: 'AUTHENTICATING'; profile: ConnectionProfile; instance: InstanceInfo }
  | { status: 'ONLINE'; profile: ConnectionProfile; instance: InstanceInfo; lastOkAt: number }
  | {
      status: 'DEGRADED';
      profile: ConnectionProfile;
      instance: InstanceInfo | null;
      from: Stage;
      reason: ApiErrorCode;
      retryAfterSeconds: number | null;
      lastOkAt: number | null;
    }
  | {
      status: 'OFFLINE';
      profile: ConnectionProfile;
      instance: InstanceInfo | null;
      from: Stage;
      reason: ApiErrorCode;
      lastOkAt: number | null;
    }
  | { status: 'SESSION_EXPIRED'; profile: ConnectionProfile; instance: InstanceInfo | null; reason: ApiErrorCode }
  | { status: 'INSTANCE_MISMATCH'; profile: ConnectionProfile; expected: string; actual: InstanceInfo }
  | { status: 'INCOMPATIBLE'; profile: ConnectionProfile; reason: IncompatibleReason; instance: InstanceInfo | null };

export type ConnectionStatus = ConnectionState['status'];

export type ConnectionEvent =
  | { type: 'START'; profile: ConnectionProfile | null }
  | { type: 'CONNECT'; profile: ConnectionProfile }
  | { type: 'CAPABILITIES_OK'; capabilities: Capabilities; at: number }
  | { type: 'CAPABILITIES_FAILED'; error: Failure }
  | { type: 'AUTH_OK'; at: number }
  | { type: 'AUTH_FAILED'; error: Failure }
  | { type: 'REQUEST_OK'; at: number }
  | { type: 'REQUEST_FAILED'; error: Failure }
  | { type: 'RETRY' }
  | { type: 'TRUST_NEW_INSTANCE' }
  | { type: 'LOGOUT' };

export const INITIAL_STATE: ConnectionState = { status: 'UNCONFIGURED', profile: null, notice: null };

// ---- pure helpers ------------------------------------------------------------------------------

export function toInstanceInfo(capabilities: Capabilities): InstanceInfo {
  return {
    server: capabilities.server,
    apiVersion: capabilities.api_version,
    instanceId: capabilities.instance_id,
    tls: capabilities.tls,
  };
}

/** null when compatible. */
export function checkCompatibility(capabilities: Capabilities): IncompatibleReason | null {
  if (capabilities.server !== EXPECTED_SERVER_NAME) return 'SERVER_NAME';
  if (capabilities.api_version !== EXPECTED_API_VERSION) return 'API_VERSION';
  return null;
}

const AUTH_FAILURE_CODES: ReadonlySet<ApiErrorCode> = new Set<ApiErrorCode>([
  'INVALID_CREDENTIALS',
  'UNAUTHORIZED',
  'INVALID_REFRESH_TOKEN',
  'SESSION_EXPIRED',
]);
const TRANSPORT_CODES: ReadonlySet<ApiErrorCode> = new Set<ApiErrorCode>(['NETWORK', 'TIMEOUT']);
/** Errors about one request's arguments or target, not about the connection. */
const CALLER_ERROR_CODES: ReadonlySet<ApiErrorCode> = new Set<ApiErrorCode>([
  'INVALID_RUN_ID',
  'RUN_NOT_FOUND',
  'INVALID_LIMIT',
  'TOKEN_NOT_FOUND',
  'NOT_FOUND',
  'INVALID_REQUEST',
  'METHOD_NOT_ALLOWED',
  'ABORTED',
  'BLOCKED',
  'FORBIDDEN_REQUEST',
]);

export function isAuthFailure(code: ApiErrorCode): boolean {
  return AUTH_FAILURE_CODES.has(code);
}
export function isTransportFailure(code: ApiErrorCode): boolean {
  return TRANSPORT_CODES.has(code);
}

/** True while the user has a live session and may see data (possibly stale: see DEGRADED/OFFLINE). */
export function isSignedIn(state: ConnectionState): boolean {
  switch (state.status) {
    case 'ONLINE':
      return true;
    case 'DEGRADED':
    case 'OFFLINE':
      return state.from === 'ONLINE';
    default:
      return false;
  }
}

/** States that stop everything until the user acts. */
export function isBlocked(state: ConnectionState): boolean {
  return state.status === 'INSTANCE_MISMATCH' || state.status === 'INCOMPATIBLE' || state.status === 'SESSION_EXPIRED';
}

export function lastOkAtOf(state: ConnectionState): number | null {
  switch (state.status) {
    case 'ONLINE':
      return state.lastOkAt;
    case 'DEGRADED':
    case 'OFFLINE':
      return state.lastOkAt;
    default:
      return null;
  }
}

function instanceOf(state: ConnectionState): InstanceInfo | null {
  switch (state.status) {
    case 'AUTHENTICATING':
    case 'ONLINE':
    case 'DEGRADED':
    case 'OFFLINE':
    case 'SESSION_EXPIRED':
      return state.instance;
    case 'INCOMPATIBLE':
      return state.instance;
    case 'INSTANCE_MISMATCH':
      return state.actual;
    default:
      return null;
  }
}

function stageOf(state: ConnectionState): Stage | null {
  switch (state.status) {
    case 'VERIFYING_INSTANCE':
    case 'AUTHENTICATING':
    case 'ONLINE':
      return state.status;
    case 'DEGRADED':
    case 'OFFLINE':
      return state.from;
    default:
      return null;
  }
}

function profileOf(state: ConnectionState): ConnectionProfile | null {
  return state.profile;
}

/** Maps a failure to DEGRADED / OFFLINE (never to a success state). */
function degrade(
  state: ConnectionState,
  profile: ConnectionProfile,
  from: Stage,
  error: Failure,
): ConnectionState {
  const instance = instanceOf(state);
  const lastOkAt = lastOkAtOf(state);
  if (isTransportFailure(error.code)) {
    return { status: 'OFFLINE', profile, instance, from, reason: error.code, lastOkAt };
  }
  return {
    status: 'DEGRADED',
    profile,
    instance,
    from,
    reason: error.code,
    retryAfterSeconds: error.retryAfterSeconds,
    lastOkAt,
  };
}

// ---- reducer -----------------------------------------------------------------------------------

export function reduce(state: ConnectionState, event: ConnectionEvent): ConnectionState {
  switch (event.type) {
    case 'START':
      if (state.status !== 'UNCONFIGURED') return state;
      return event.profile
        ? { status: 'VERIFYING_INSTANCE', profile: event.profile }
        : { status: 'UNCONFIGURED', profile: null, notice: null };

    case 'CONNECT':
      // Blocked on a mismatch until the user explicitly trusts the new instance; ignored mid-flight.
      if (state.status === 'INSTANCE_MISMATCH') return state;
      if (state.status === 'VERIFYING_INSTANCE' || state.status === 'AUTHENTICATING') return state;
      return { status: 'VERIFYING_INSTANCE', profile: event.profile };

    case 'CAPABILITIES_OK':
      return onCapabilities(state, event.capabilities, event.at);

    case 'CAPABILITIES_FAILED':
      return onCapabilitiesFailed(state, event.error);

    case 'AUTH_OK': {
      if (state.status !== 'AUTHENTICATING') return state;
      return {
        status: 'ONLINE',
        profile: { ...state.profile, expectedInstanceId: state.instance.instanceId },
        instance: state.instance,
        lastOkAt: event.at,
      };
    }

    case 'AUTH_FAILED': {
      if (state.status !== 'AUTHENTICATING') return state;
      const { error } = event;
      if (isAuthFailure(error.code)) {
        return { status: 'SESSION_EXPIRED', profile: state.profile, instance: state.instance, reason: error.code };
      }
      if (error.code === 'INVALID_RESPONSE') {
        return { status: 'INCOMPATIBLE', profile: state.profile, reason: 'INVALID_RESPONSE', instance: state.instance };
      }
      // LOGIN_LOCKED, RATE_LIMITED, BUSY, transport, 5xx ...: back off; the user re-submits.
      return degrade(state, state.profile, 'AUTHENTICATING', error);
    }

    case 'REQUEST_OK': {
      if (!isSignedIn(state)) return state;
      const base = state as Extract<ConnectionState, { status: 'ONLINE' | 'DEGRADED' | 'OFFLINE' }>;
      if (base.instance === null) return state;
      return { status: 'ONLINE', profile: base.profile, instance: base.instance, lastOkAt: event.at };
    }

    case 'REQUEST_FAILED': {
      if (!isSignedIn(state)) return state;
      const { error } = event;
      if (CALLER_ERROR_CODES.has(error.code)) return state;
      const profile = profileOf(state);
      if (profile === null) return state;
      if (isAuthFailure(error.code)) {
        return { status: 'SESSION_EXPIRED', profile, instance: instanceOf(state), reason: error.code };
      }
      return degrade(state, profile, 'ONLINE', error);
    }

    case 'RETRY': {
      if (state.status === 'INCOMPATIBLE') return { status: 'VERIFYING_INSTANCE', profile: state.profile };
      if ((state.status === 'DEGRADED' || state.status === 'OFFLINE') && state.from === 'VERIFYING_INSTANCE') {
        return { status: 'VERIFYING_INSTANCE', profile: state.profile };
      }
      // ONLINE-origin: the controller re-probes and reports CAPABILITIES_*/REQUEST_*.
      // AUTHENTICATING-origin: the password is gone by design, the user must submit again.
      return state;
    }

    case 'TRUST_NEW_INSTANCE': {
      if (state.status !== 'INSTANCE_MISMATCH') return state;
      return {
        status: 'UNCONFIGURED',
        profile: { ...state.profile, expectedInstanceId: state.actual.instanceId },
        notice: 'INSTANCE_TRUSTED',
      };
    }

    case 'LOGOUT': {
      const profile = profileOf(state);
      return { status: 'UNCONFIGURED', profile, notice: profile ? 'LOGGED_OUT' : null };
    }
  }
}

function onCapabilities(state: ConnectionState, capabilities: Capabilities, at: number): ConnectionState {
  const stage = stageOf(state);
  const profile = profileOf(state);
  if (stage === null || profile === null) return state;
  // A failed login (AUTHENTICATING origin) has nothing in flight: ignore stray probes.
  if ((state.status === 'DEGRADED' || state.status === 'OFFLINE') && state.from === 'AUTHENTICATING') return state;
  if (state.status === 'AUTHENTICATING') return state;

  const instance = toInstanceInfo(capabilities);
  const incompatible = checkCompatibility(capabilities);
  if (incompatible !== null) {
    return { status: 'INCOMPATIBLE', profile, reason: incompatible, instance };
  }
  const expected = profile.expectedInstanceId;
  if (expected !== null && expected !== instance.instanceId) {
    return { status: 'INSTANCE_MISMATCH', profile, expected, actual: instance };
  }
  if (stage === 'ONLINE') {
    return { status: 'ONLINE', profile, instance, lastOkAt: at };
  }
  return { status: 'AUTHENTICATING', profile, instance };
}

function onCapabilitiesFailed(state: ConnectionState, error: Failure): ConnectionState {
  const stage = stageOf(state);
  const profile = profileOf(state);
  if (stage === null || profile === null || state.status === 'AUTHENTICATING') return state;
  if ((state.status === 'DEGRADED' || state.status === 'OFFLINE') && state.from === 'AUTHENTICATING') return state;

  // Not an M3M3 API at all (404/405/garbage): never talk to it.
  if (error.code === 'NOT_FOUND' || error.code === 'METHOD_NOT_ALLOWED' || error.code === 'INVALID_RESPONSE') {
    return { status: 'INCOMPATIBLE', profile, reason: 'NOT_M3M3', instance: instanceOf(state) };
  }
  return degrade(state, profile, stage, error);
}
