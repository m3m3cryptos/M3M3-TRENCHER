import {
  APK_ROUTE_PREFIX,
  UPDATE_CHECK_INTERVAL_MS,
  downloadPercent,
  formatMegabytes,
  isApkDownloadPath,
  isMandatoryUpdate,
  mobileDataNote,
  parseUpdateResponse,
  shouldCheckForUpdate,
} from '../src/update/parse';

import { body, SHA, CERT } from './updateFixtures';

describe('parseUpdateResponse', () => {
  it('accepts the contract example', () => {
    const r = parseUpdateResponse(body(), 100);
    expect(r.kind).toBe('available');
    if (r.kind !== 'available') return;
    expect(r.mandatory).toBe(false);
    expect(r.info).toMatchObject({ versionName: '0.2.0', versionCode: 200, sha256: SHA, sizeBytes: 91183817, downloadPath: '/api/v1/mobile/android/apk/200' });
    expect(r.info.signingCertSha256).toBe(CERT);
  });

  it('available:false and nothing newer mean "none"', () => {
    expect(parseUpdateResponse({ package: 'com.m3m3.trencher', available: false, latest: null, download_path: null }, 100)).toEqual({ kind: 'none' });
    expect(parseUpdateResponse(body({}, { version_code: 100 }), 100)).toEqual({ kind: 'none' });
    expect(parseUpdateResponse(body({}, { version_code: 99 }), 100)).toEqual({ kind: 'none' });
  });

  it('rejects malformed bodies without throwing', () => {
    for (const raw of [null, 'x', 42, [], {}, { package: 'com.m3m3.trencher', available: true }, { package: 'com.m3m3.trencher', available: true, latest: 'x' }]) {
      expect(['invalid', 'none']).toContain(parseUpdateResponse(raw, 100).kind);
    }
  });

  it.each([
    ['wrong package', { package: 'com.evil.app' }, {}],
    ['bad sha256 (short)', {}, { sha256: 'abc' }],
    ['bad sha256 (non hex)', {}, { sha256: 'z'.repeat(64) }],
    ['zero size', {}, { size_bytes: 0 }],
    ['fractional size', {}, { size_bytes: 10.5 }],
    ['string size', {}, { size_bytes: '10' }],
    ['absurd size', {}, { size_bytes: 5 * 1024 * 1024 * 1024 }],
    ['empty version name', {}, { version_name: '  ' }],
    ['non-integer version code', {}, { version_code: 200.5 }],
    ['download path of another version', { download_path: '/api/v1/mobile/android/apk/201' }, {}],
    ['download path elsewhere', { download_path: '/api/v1/status' }, {}],
    ['absolute download url', { download_path: 'http://evil.example/apk/200' }, {}],
    ['bad cert fingerprint', {}, { signing_cert_sha256: 'nope' }],
  ])('rejects %s', (_name, over, latest) => {
    expect(parseUpdateResponse(body(over as Record<string, unknown>, latest as Record<string, unknown>), 100).kind).toBe('invalid');
  });

  it('is lenient about optional fields', () => {
    const r = parseUpdateResponse(body({}, { signing_cert_sha256: undefined, release_notes: undefined, minimum_version_code: undefined, published_at_utc: undefined, mandatory: undefined }), 100);
    expect(r.kind).toBe('available');
    if (r.kind === 'available') {
      expect(r.info).toMatchObject({ signingCertSha256: null, releaseNotes: null, minimumVersionCode: null, publishedAtUtc: null, mandatory: false });
      expect(r.mandatory).toBe(false);
    }
  });

  it('normalises the sha256 to lowercase and clips notes to 2000 chars', () => {
    const r = parseUpdateResponse(body({}, { sha256: SHA.toUpperCase(), release_notes: 'x'.repeat(5000) }), 100);
    expect(r.kind === 'available' && r.info.sha256).toBe(SHA);
    expect(r.kind === 'available' && r.info.releaseNotes?.length).toBe(2000);
  });
});

describe('mandatory rule', () => {
  it('mandatory flag wins', () => {
    expect(isMandatoryUpdate({ mandatory: true, minimumVersionCode: null }, 150)).toBe(true);
  });
  it('current below minimum_version_code is mandatory', () => {
    expect(isMandatoryUpdate({ mandatory: false, minimumVersionCode: 150 }, 149)).toBe(true);
    expect(isMandatoryUpdate({ mandatory: false, minimumVersionCode: 150 }, 150)).toBe(false);
    expect(isMandatoryUpdate({ mandatory: false, minimumVersionCode: null }, 1)).toBe(false);
  });
  it('is applied by the parser', () => {
    const flagged = parseUpdateResponse(body({}, { mandatory: true }), 100);
    expect(flagged.kind === 'available' && flagged.mandatory).toBe(true);
    const tooOld = parseUpdateResponse(body({}, { minimum_version_code: 150 }), 100);
    expect(tooOld.kind === 'available' && tooOld.mandatory).toBe(true);
    const fine = parseUpdateResponse(body({}, { minimum_version_code: 100 }), 100);
    expect(fine.kind === 'available' && fine.mandatory).toBe(false);
  });
});

describe('6 h throttle', () => {
  const now = 10_000_000_000;
  it('connect always checks', () => {
    expect(shouldCheckForUpdate({ reason: 'connect', lastCheckAt: now - 1000, now })).toBe(true);
    expect(shouldCheckForUpdate({ reason: 'connect', lastCheckAt: null, now })).toBe(true);
  });
  it('foreground checks only when the last check is older than 6 h (or never)', () => {
    expect(shouldCheckForUpdate({ reason: 'foreground', lastCheckAt: null, now })).toBe(true);
    expect(shouldCheckForUpdate({ reason: 'foreground', lastCheckAt: now - 1000, now })).toBe(false);
    expect(shouldCheckForUpdate({ reason: 'foreground', lastCheckAt: now - UPDATE_CHECK_INTERVAL_MS, now })).toBe(false);
    expect(shouldCheckForUpdate({ reason: 'foreground', lastCheckAt: now - UPDATE_CHECK_INTERVAL_MS - 1, now })).toBe(true);
  });
  it('a clock that moved backwards does not suppress checks', () => {
    expect(shouldCheckForUpdate({ reason: 'foreground', lastCheckAt: now + 5000, now })).toBe(true);
  });
});

describe('display helpers', () => {
  it('mobile-data note appears only on a metered network', () => {
    expect(mobileDataNote(true, 91183817)).toBe('Se descargarán 87.0 MB con datos móviles.');
    expect(mobileDataNote(false, 91183817)).toBeNull();
    expect(mobileDataNote(null, 91183817)).toBeNull();
    expect(formatMegabytes(1048576)).toBe('1.0 MB');
  });
  it('percent is clamped', () => {
    expect(downloadPercent(50, 100)).toBe(50);
    expect(downloadPercent(150, 100)).toBe(100);
    expect(downloadPercent(-5, 100)).toBe(0);
    expect(downloadPercent(5, 0)).toBe(0);
  });
  it('only the APK route is a download path', () => {
    expect(isApkDownloadPath(`${APK_ROUTE_PREFIX}200`)).toBe(true);
    for (const bad of ['/api/v1/mobile/android/apk/', '/api/v1/mobile/android/apk/0', '/api/v1/mobile/android/apk/2/../x', '/api/v1/mobile/android/apk/200?x=1', '/api/v1/status', 'http://h/api/v1/mobile/android/apk/2']) {
      expect(isApkDownloadPath(bad)).toBe(false);
    }
  });
});
