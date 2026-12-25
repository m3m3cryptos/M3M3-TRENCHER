/**
 * Android self-update contract v1 (client side): route names, lenient-but-validating parser, mandatory rule,
 * check throttle and display helpers. Pure TypeScript, no React, no native.
 */

export const APP_PACKAGE = 'com.m3m3.trencher';

export const DEV_PACKAGE = 'com.m3m3.trencher.dev';

/**
 * A dev build (com.m3m3.trencher.dev, possibly version code 1) can never install a release APK over itself, so a
 * release offer, mandatory or not, must never reach it. Only a build that positively says it is the dev package is
 * excluded: an unknown package keeps the release behaviour, so the release app never loses its updates.
 */
export function updatesApplyTo(installedPackage: unknown): boolean {
  return installedPackage !== DEV_PACKAGE;
}
export const UPDATE_ROUTE = '/api/v1/mobile/android/update';
export const APK_ROUTE_PREFIX = '/api/v1/mobile/android/apk/';
export const UPDATE_SCHEMA = 'm3m3.mobile.android_update.v1';

/** Foreground re-checks happen at most this often. A check after login / session restore is never throttled. */
export const UPDATE_CHECK_INTERVAL_MS = 6 * 60 * 60 * 1000;
/** Sanity ceiling for a release APK (the real one is ~90 MB). */
export const MAX_APK_BYTES = 1024 * 1024 * 1024;
const MAX_NOTES = 2000;
const SHA256_HEX = /^[0-9a-f]{64}$/;

export interface UpdateInfo {
  versionName: string;
  versionCode: number;
  /** Lowercase hex. */
  sha256: string;
  sizeBytes: number;
  signingCertSha256: string | null;
  mandatory: boolean;
  minimumVersionCode: number | null;
  releaseNotes: string | null;
  publishedAtUtc: string | null;
  /** Always `${APK_ROUTE_PREFIX}${versionCode}`. */
  downloadPath: string;
}

export type UpdateParse =
  | { kind: 'none' }
  | { kind: 'available'; info: UpdateInfo; mandatory: boolean }
  | { kind: 'invalid'; reason: string };

type Rec = Record<string, unknown>;
const isRec = (v: unknown): v is Rec => typeof v === 'object' && v !== null && !Array.isArray(v);
const isPosInt = (v: unknown): v is number => typeof v === 'number' && Number.isSafeInteger(v) && v > 0;

export function isApkDownloadPath(path: string): boolean {
  return /^\/api\/v1\/mobile\/android\/apk\/[1-9]\d{0,8}$/.test(path);
}

/** Contract rule: update when `available` and (`mandatory` or running version below `minimum_version_code`). */
export function isMandatoryUpdate(
  latest: { mandatory: boolean; minimumVersionCode: number | null },
  currentVersionCode: number,
): boolean {
  return latest.mandatory || (latest.minimumVersionCode !== null && currentVersionCode < latest.minimumVersionCode);
}

/** Validates a `GET /mobile/android/update` body. Never throws. */
export function parseUpdateResponse(raw: unknown, currentVersionCode: number): UpdateParse {
  if (!isRec(raw)) return { kind: 'invalid', reason: 'body is not an object' };
  if (raw.package !== APP_PACKAGE) return { kind: 'invalid', reason: 'package mismatch' };
  if (raw.available !== true) return { kind: 'none' };
  const latest = raw.latest;
  if (!isRec(latest)) return { kind: 'invalid', reason: 'latest missing' };

  const versionCode = latest.version_code;
  if (!isPosInt(versionCode)) return { kind: 'invalid', reason: 'version_code' };
  if (versionCode <= currentVersionCode) return { kind: 'none' };

  const sha256 = typeof latest.sha256 === 'string' ? latest.sha256.trim().toLowerCase() : '';
  if (!SHA256_HEX.test(sha256)) return { kind: 'invalid', reason: 'sha256' };
  const sizeBytes = latest.size_bytes;
  if (!isPosInt(sizeBytes) || sizeBytes > MAX_APK_BYTES) return { kind: 'invalid', reason: 'size_bytes' };
  const versionName = typeof latest.version_name === 'string' ? latest.version_name.trim() : '';
  if (versionName === '' || versionName.length > 40) return { kind: 'invalid', reason: 'version_name' };
  if (raw.download_path !== `${APK_ROUTE_PREFIX}${versionCode}`) return { kind: 'invalid', reason: 'download_path' };

  const cert = typeof latest.signing_cert_sha256 === 'string' ? latest.signing_cert_sha256.trim().toLowerCase() : null;
  if (cert !== null && !SHA256_HEX.test(cert)) return { kind: 'invalid', reason: 'signing_cert_sha256' };
  const minimum = latest.minimum_version_code;
  const notes = typeof latest.release_notes === 'string' ? latest.release_notes.slice(0, MAX_NOTES) : null;

  const info: UpdateInfo = {
    versionName,
    versionCode,
    sha256,
    sizeBytes,
    signingCertSha256: cert,
    mandatory: latest.mandatory === true,
    minimumVersionCode: isPosInt(minimum) ? minimum : null,
    releaseNotes: notes !== null && notes.trim() !== '' ? notes : null,
    publishedAtUtc: typeof latest.published_at_utc === 'string' ? latest.published_at_utc : null,
    downloadPath: `${APK_ROUTE_PREFIX}${versionCode}`,
  };
  return { kind: 'available', info, mandatory: isMandatoryUpdate(info, currentVersionCode) };
}

export type CheckReason = 'connect' | 'foreground';

/** `connect` (login or session restore) always checks; `foreground` only when the last check is older than 6 h. */
export function shouldCheckForUpdate(input: { reason: CheckReason; lastCheckAt: number | null; now: number }): boolean {
  if (input.reason === 'connect') return true;
  if (input.lastCheckAt === null) return true;
  const age = input.now - input.lastCheckAt;
  return age < 0 || age > UPDATE_CHECK_INTERVAL_MS; // a clock that went backwards must not suppress checks
}

export function formatMegabytes(bytes: number): string {
  return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
}

/** "Se descargarán 90.1 MB con datos móviles." only on a metered network (null = unknown: no note). */
export function mobileDataNote(metered: boolean | null, sizeBytes: number): string | null {
  return metered === true ? `Se descargarán ${formatMegabytes(sizeBytes)} con datos móviles.` : null;
}

export function downloadPercent(downloaded: number, total: number): number {
  if (!(total > 0)) return 0;
  return Math.max(0, Math.min(100, Math.floor((downloaded / total) * 100)));
}
