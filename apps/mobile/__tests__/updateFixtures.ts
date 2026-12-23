export const SHA = 'ab'.repeat(32);
export const CERT = '632e05b6401b3bd6f428c797e66eda2188fc0332fa61e0505dbbba68cfcb3f24';

export function body(over: Record<string, unknown> = {}, latest: Record<string, unknown> = {}): unknown {
  return {
    schema_version: 'm3m3.mobile.android_update.v1',
    package: 'com.m3m3.trencher',
    available: true,
    current_version_code: 100,
    latest: {
      version_name: '0.2.0',
      version_code: 200,
      sha256: SHA,
      size_bytes: 91183817,
      signing_cert_sha256: CERT,
      mandatory: false,
      minimum_version_code: 100,
      release_notes: 'Correcciones de interfaz',
      published_at_utc: '2026-11-13T15:00:00Z',
      ...latest,
    },
    download_path: '/api/v1/mobile/android/apk/200',
    ...over,
  };
}
