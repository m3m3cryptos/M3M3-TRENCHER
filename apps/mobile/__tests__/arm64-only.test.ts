/* eslint-disable @typescript-eslint/no-require-imports */
import * as fs from 'fs';
import * as path from 'path';

const { applyArm64Only, applyArchitecturesProperty, resolveAbis } = require('../plugins/withArm64Only.js') as {
  applyArm64Only: (contents: string, abis?: string) => string;
  applyArchitecturesProperty: (props: { type: string; key?: string; value?: string }[], abis?: string) => { type: string; key?: string; value?: string }[];
  resolveAbis: (env?: Record<string, string | undefined>) => string;
};

// Shape of the Gradle file that `expo prebuild` generates for SDK 58 (verified with a real prebuild).
const sample = `android {
    namespace 'com.m3m3.trencher'
    defaultConfig {
        applicationId 'com.m3m3.trencher'
        versionCode 201
    }
}
`;

describe('withArm64Only', () => {
  it('adds an arm64-v8a abiFilter to defaultConfig and is idempotent', () => {
    const out = applyArm64Only(sample);
    expect(out).toMatch(/defaultConfig \{\n\s+\/\/ M3M3_ARM64_ONLY[^\n]*\n\s+ndk \{\n\s+abiFilters 'arm64-v8a'\n\s+\}\n/);
    expect(out.match(/abiFilters/g)).toHaveLength(1);
    expect(applyArm64Only(out)).toBe(out);
  });

  it('fails loudly when the template changes', () => {
    expect(() => applyArm64Only('android {\n}\n')).toThrow();
  });

  it('sets reactNativeArchitectures in gradle.properties, replacing any previous value', () => {
    const props = [
      { type: 'property', key: 'reactNativeArchitectures', value: 'armeabi-v7a,arm64-v8a,x86,x86_64' },
      { type: 'property', key: 'newArchEnabled', value: 'true' },
    ];
    const out = applyArchitecturesProperty(props);
    expect(out.filter((p) => p.key === 'reactNativeArchitectures')).toEqual([{ type: 'property', key: 'reactNativeArchitectures', value: 'arm64-v8a' }]);
    expect(out.find((p) => p.key === 'newArchEnabled')).toBeDefined();
  });

  it('defaults to arm64-v8a, allows an explicit emulator override and rejects junk', () => {
    expect(resolveAbis({})).toBe('arm64-v8a');
    expect(resolveAbis({ M3M3_ABIS: 'arm64-v8a,x86_64' })).toBe('arm64-v8a,x86_64');
    expect(() => resolveAbis({ M3M3_ABIS: 'arm64-v8a; rm -rf /' })).toThrow();
    expect(() => resolveAbis({ M3M3_ABIS: 'mips' })).toThrow();
  });

  it('is registered in the Expo config and the release workflow checks the finished APK', () => {
    const config = fs.readFileSync(path.resolve(__dirname, '../app.config.ts'), 'utf8');
    expect(config).toContain("'./plugins/withArm64Only'");
    const wf = fs.readFileSync(path.resolve(__dirname, '../../../.github/workflows/android-release.yml'), 'utf8');
    expect(wf).toContain('lib/arm64-v8a/');
    expect(wf).toMatch(/ABI/);
  });
});
