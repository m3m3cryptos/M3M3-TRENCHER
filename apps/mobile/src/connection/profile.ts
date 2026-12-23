/**
 * Connection profile: the only non-secret session data persisted on the device.
 * There is deliberately NO password field anywhere in this type.
 */
export interface ConnectionProfile {
  /** Normalised "host:port" as shown to the user. */
  server: string;
  /** "Usar SSL (HTTPS)" switch. */
  ssl: boolean;
  username: string;
  /** instance_id seen at the first successful login (trust on first use). */
  expectedInstanceId: string | null;
}

export function isConnectionProfile(value: unknown): value is ConnectionProfile {
  if (typeof value !== 'object' || value === null) return false;
  const v = value as Record<string, unknown>;
  return (
    typeof v.server === 'string' &&
    v.server.length > 0 &&
    typeof v.ssl === 'boolean' &&
    typeof v.username === 'string' &&
    (v.expectedInstanceId === null || typeof v.expectedInstanceId === 'string')
  );
}

/** Copies only the whitelisted fields, so nothing extra (e.g. a password) can leak into storage. */
export function pickProfile(profile: ConnectionProfile): ConnectionProfile {
  return {
    server: profile.server,
    ssl: profile.ssl,
    username: profile.username,
    expectedInstanceId: profile.expectedInstanceId,
  };
}

export function baseUrlOf(profile: Pick<ConnectionProfile, 'server' | 'ssl'>): string {
  return `${profile.ssl ? 'https' : 'http'}://${profile.server}`;
}
