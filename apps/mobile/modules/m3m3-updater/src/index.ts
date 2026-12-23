import { requireNativeModule } from 'expo-modules-core';

/**
 * JS surface of the local `m3m3-updater` Expo module (Android only). Every call is a thin wrapper; the policy
 * (verification order, retries, UI) lives in `src/update/` so it can be unit tested with a fake of this interface.
 */

export interface ApkIdentityInfo {
  packageName: string;
  versionCode: number;
  /** SHA-256 (lowercase hex) of the APK's current signing certificate(s), sorted. */
  signerSha256: string[];
  /** Same package and same signing certificates as the installed app. */
  matchesInstalled: boolean;
  installedVersionCode: number;
}

export type InstallStatus = 'pending' | 'success' | 'failure' | 'aborted';

export interface InstallStatusEvent {
  status: InstallStatus;
  message: string | null;
  code: number | null;
}

export interface DownloadProgressEvent {
  downloaded: number;
  total: number;
}

export interface Subscription {
  remove: () => void;
}

export interface UpdaterNative {
  getUpdateDir(): string;
  /** -1 when the file does not exist. */
  fileSize(path: string): number;
  deleteUpdateFile(path: string): void;
  canRequestPackageInstalls(): boolean;
  openInstallPermissionSettings(): void;
  /** true = metered (typically mobile data), false = unmetered, null = unknown. */
  isMeteredNetwork(): boolean | null;
  sha256(path: string): Promise<string>;
  inspectApk(path: string): Promise<ApkIdentityInfo>;
  /** Resumes from `<destPath>.part`. Rejects with a coded error (NETWORK, INCOMPLETE, HTTP_401, CANCELLED, ...). */
  startDownload(url: string, destPath: string, bearerToken: string, expectedSize: number): Promise<number>;
  cancelDownload(): void;
  /**
   * Commits an install session. `sha256` / `size` are re-checked on the bytes streamed into the session; a mismatch
   * abandons the session before commit. Rejects with APK_IDENTITY_MISMATCH, APK_NOT_NEWER, HASH_MISMATCH, SIZE_MISMATCH, ...
   */
  install(path: string, sha256: string, size: number): Promise<void>;
  /** Abandons the live install session and drops the status receiver (timeout / retry). */
  releaseInstall(): void;
  /** Shows the system confirmation again; false when there is none or it cannot be launched yet. */
  reopenConfirmation(): boolean;
  addListener(event: 'onDownloadProgress', listener: (e: DownloadProgressEvent) => void): Subscription;
  addListener(event: 'onInstallStatus', listener: (e: InstallStatusEvent) => void): Subscription;
}

let cached: UpdaterNative | null | undefined;

/** The native module, or null when it is not linked (Expo Go, web, unit tests). */
export function getUpdaterNative(): UpdaterNative | null {
  if (cached !== undefined) return cached;
  try {
    cached = requireNativeModule<UpdaterNative>('M3m3Updater');
  } catch {
    cached = null;
  }
  return cached;
}
