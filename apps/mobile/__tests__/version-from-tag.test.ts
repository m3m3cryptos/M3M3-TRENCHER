/* eslint-disable @typescript-eslint/no-require-imports */
const { fromTag, fromDev, format } = require('../scripts/version-from-tag.js') as {
  fromTag: (t: string) => { versionName: string; versionCode: number };
  fromDev: (n: string | number) => { versionName: string; versionCode: number };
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

  it('builds dev versions with a capped code', () => {
    expect(fromDev(7)).toEqual({ versionName: '0.0.0-dev', versionCode: 7 });
    expect(fromDev('123456').versionCode).toBe(9999);
    expect(() => fromDev(0)).toThrow();
    expect(() => fromDev('abc')).toThrow();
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
