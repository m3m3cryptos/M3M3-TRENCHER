/* eslint-disable @typescript-eslint/no-require-imports */
type V = { versionName: string; versionCode: number };
const { fromTag, fromDev, fromReleaseTag, isDevVersionName, packageVersion, format } = require('../scripts/version-from-tag.js') as {
  fromTag: (t: string) => V;
  fromDev: (n: string | number, target?: V) => V;
  fromReleaseTag: (t: string, target?: V) => V;
  isDevVersionName: (n: string) => boolean;
  packageVersion: (pkg?: { version: string }) => V;
  format: (v: { versionName: string; versionCode: number }) => string;
};
const { applyReleaseSigning } = require('../plugins/withReleaseSigning.js') as {
  applyReleaseSigning: (s: string) => string;
};

describe('version-from-tag', () => {
  it('maps android-vX.Y.Z to name and code', () => {
    expect(fromTag('android-v0.1.0')).toEqual({ versionName: '0.1.0', versionCode: 100 });
    expect(fromTag('android-v1.2.3')).toEqual({ versionName: '1.2.3', versionCode: 10203 });
    expect(fromTag('android-v99.99.99')).toEqual({ versionName: '99.99.99', versionCode: 999999 });
  });

  it('is strictly increasing across releases', () => {
    expect(fromTag('android-v0.2.0').versionCode).toBeGreaterThan(fromTag('android-v0.1.99').versionCode);
    expect(fromTag('android-v1.0.0').versionCode).toBeGreaterThan(fromTag('android-v0.99.99').versionCode);
  });

  it.each([
    'v1.2.3',
    'android-1.2.3',
    'android-v1.2',
    'android-v1.2.3.4',
    'android-v1.2.3-rc1',
    'android-v1.2.3+b',
    'android-v1.x.3',
    'android-v01.2.3',
    'android-v1.02.3',
    'android-v1.2.100',
    'android-v100.0.0',
    'android-v-1.2.3',
    'refs/tags/android-v1.2.3',
    ' android-v1.2.3',
    'android-v1.2.3\n',
    '',
  ])('rejects %j', (tag) => {
    expect(() => fromTag(tag)).toThrow();
  });

  it('builds dev versions named after the version being prepared', () => {
    const target = fromTag('android-v0.3.0');
    expect(fromDev(7, target)).toEqual({ versionName: '0.3.0-dev.7', versionCode: 3000007 });
    expect(fromDev('123456', target)).toEqual({ versionName: '0.3.0-dev.123456', versionCode: 3009999 });
    expect(fromDev(8, target).versionCode).toBeGreaterThan(fromDev(7, target).versionCode);
    expect(fromDev(1, fromTag('android-v0.4.0')).versionCode).toBeGreaterThan(fromDev(9999, target).versionCode);
    expect(fromDev(9999, fromTag('android-v20.99.99')).versionCode).toBeLessThanOrEqual(2100000000);
    expect(() => fromDev(1, fromTag('android-v99.99.99'))).toThrow(/limit/);
    expect(() => fromDev(0, target)).toThrow();
    expect(() => fromDev('abc', target)).toThrow();
    expect(isDevVersionName('0.3.0-dev.7')).toBe(true);
    expect(isDevVersionName('0.3.0')).toBe(false);
  });

  it('takes the version from package.json and refuses a tag that does not match it', () => {
    expect(packageVersion({ version: '0.3.0' })).toEqual({ versionName: '0.3.0', versionCode: 300 });
    expect(() => packageVersion({ version: '0.3' })).toThrow();
    const target = fromTag('android-v0.3.0');
    expect(fromReleaseTag('android-v0.3.0', target)).toEqual({ versionName: '0.3.0', versionCode: 300 });
    expect(() => fromReleaseTag('android-v0.3.1', target)).toThrow(/package.json/);
    expect(packageVersion().versionName).toBe('0.3.0');
  });

  it('formats KEY=VALUE lines', () => {
    expect(format(fromTag('android-v1.2.3'))).toBe('M3M3_VERSION_NAME=1.2.3\nM3M3_VERSION_CODE=10203\n');
  });
});

describe('withReleaseSigning', () => {
  const sample = `android {
    defaultConfig { versionCode 1 }
    signingConfigs {
        debug {
            storeFile file('debug.keystore')
            storePassword 'android'
        }
    }
    buildTypes {
        debug {
            signingConfig signingConfigs.debug
        }
        release {
            signingConfig signingConfigs.debug
            minifyEnabled false
        }
    }
}
`;
  it('injects release signing, is idempotent and embeds no secrets', () => {
    const out = applyReleaseSigning(sample);
    expect(out).toContain('signingConfig m3m3HasReleaseKey ? signingConfigs.release : signingConfigs.debug');
    expect(out).toContain("System.getenv('M3M3_REQUIRE_RELEASE_SIGNING')");
    expect(out.match(/release \{\n\s+storeFile/g)).toHaveLength(1);
    expect(applyReleaseSigning(out)).toBe(out);
  });
  it('fails loudly when the template changes', () => {
    expect(() => applyReleaseSigning('android {\n}\n')).toThrow();
  });
});
