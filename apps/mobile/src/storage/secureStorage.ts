import * as SecureStore from 'expo-secure-store';

import type { RefreshTokenStore } from '../api/client';
import { isConnectionProfile, pickProfile, type ConnectionProfile } from '../connection/profile';

/**
 * Persistence for the session, backed by expo-secure-store (Android Keystore).
 * Stored: refresh token + connection profile (server, ssl, username, expected instance_id).
 * Never stored: the password, the access token.
 */

export const STORAGE_KEYS = {
  profile: 'm3m3.profile.v1',
  refreshToken: 'm3m3.refresh_token.v1',
  theme: 'm3m3.theme.v1',
  nucleusAnimation: 'm3m3.nucleus_animation.v1',
  tokenLogos: 'm3m3.token_logos.v1',
} as const;

export interface SessionStorage {
  loadProfile(): Promise<ConnectionProfile | null>;
  saveProfile(profile: ConnectionProfile): Promise<void>;
  clearProfile(): Promise<void>;
  /** Wipes the refresh token (the session) and keeps the profile. */
  clearSession(): Promise<void>;
  refreshTokens: RefreshTokenStore;
}

const OPTIONS: SecureStore.SecureStoreOptions = {
  keychainAccessible: SecureStore.WHEN_UNLOCKED_THIS_DEVICE_ONLY,
};

export function createSecureSessionStorage(): SessionStorage {
  const refreshTokens: RefreshTokenStore = {
    get: () => SecureStore.getItemAsync(STORAGE_KEYS.refreshToken, OPTIONS),
    set: (token) => SecureStore.setItemAsync(STORAGE_KEYS.refreshToken, token, OPTIONS),
    clear: () => SecureStore.deleteItemAsync(STORAGE_KEYS.refreshToken, OPTIONS),
  };
  return {
    refreshTokens,
    async loadProfile() {
      try {
        const raw = await SecureStore.getItemAsync(STORAGE_KEYS.profile, OPTIONS);
        if (!raw) return null;
        const parsed: unknown = JSON.parse(raw);
        return isConnectionProfile(parsed) ? pickProfile(parsed) : null;
      } catch {
        return null; // unreadable or corrupt: treat as unconfigured (fail closed)
      }
    },
    async saveProfile(profile) {
      await SecureStore.setItemAsync(STORAGE_KEYS.profile, JSON.stringify(pickProfile(profile)), OPTIONS);
    },
    async clearProfile() {
      await SecureStore.deleteItemAsync(STORAGE_KEYS.profile, OPTIONS);
    },
    async clearSession() {
      await SecureStore.deleteItemAsync(STORAGE_KEYS.refreshToken, OPTIONS);
    },
  };
}
