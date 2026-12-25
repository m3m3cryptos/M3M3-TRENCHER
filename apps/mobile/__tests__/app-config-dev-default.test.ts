/** A local build without release variables is a development build (Codex #14): own package, never the release's. */
function load(env: Record<string, string | undefined>): { pkg: string; name: string; version: string } {
  const saved = { ...process.env };
  for (const key of ['M3M3_VERSION_NAME', 'M3M3_VERSION_CODE']) delete process.env[key];
  Object.assign(process.env, env);
  try {
    let out: { pkg: string; name: string; version: string } | null = null;
    jest.isolateModules(() => {
      // eslint-disable-next-line @typescript-eslint/no-require-imports
      const mod = require('../app.config');
      const config = mod.default({ config: {} });
      out = { pkg: mod.ANDROID_PACKAGE, name: config.name, version: config.version };
    });
    return out!;
  } finally {
    process.env = saved;
  }
}

describe('app.config package selection', () => {
  it('defaults to the dev package and name when no version is injected', () => {
    expect(load({})).toEqual({ pkg: 'com.m3m3.trencher.dev', name: 'M3M3 DEV', version: '0.0.0-dev' });
  });

  it('manual CI builds X.Y.Z-dev.N are dev builds too', () => {
    expect(load({ M3M3_VERSION_NAME: '0.3.0-dev.7', M3M3_VERSION_CODE: '3000007' }).pkg).toBe('com.m3m3.trencher.dev');
  });

  it('only a release version name gives the release package', () => {
    expect(load({ M3M3_VERSION_NAME: '0.3.0', M3M3_VERSION_CODE: '300' })).toEqual({ pkg: 'com.m3m3.trencher', name: 'M3M3', version: '0.3.0' });
  });
});

describe('update offers', () => {
  it('reach only the release package (re-review #6: a dev build is never sent to a mandatory release)', () => {
    // eslint-disable-next-line @typescript-eslint/no-require-imports
    const { updatesApplyTo } = require('../src/update/parse');
    expect(updatesApplyTo('com.m3m3.trencher')).toBe(true);
    expect(updatesApplyTo('com.m3m3.trencher.dev')).toBe(false);
    expect(updatesApplyTo(undefined)).toBe(true); // unknown keeps the release behaviour
  });
});
