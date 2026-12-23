import * as fs from 'fs';
import * as path from 'path';

/**
 * A4 guard: data screens add no network call site. Reads go through ConnectionController.request(), which is
 * called from exactly the state files below (v0.2.0 added UpdateProvider, which forwards the update check); routes come from DATA_ROUTES / tokenRoute only.
 */
const ROOT = path.resolve(__dirname, '..');

function walk(dir: string): string[] {
  return fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) return walk(full);
    return /\.(ts|tsx)$/.test(entry.name) ? [full] : [];
  });
}

const files = [...walk(path.join(ROOT, 'src')), ...walk(path.join(ROOT, 'app'))].map((file) => ({
  file: path.relative(ROOT, file).split(path.sep).join('/'),
  text: fs.readFileSync(file, 'utf8').replace(/\/\/.*$/gm, ''),
}));

describe('data layer call sites', () => {
  it('only the state layer calls controller.request()', () => {
    const callers = files.filter((f) => /\.request\s*[<(]/.test(f.text)).map((f) => f.file).sort();
    expect(callers).toEqual(['src/state/RunProvider.tsx', 'src/state/UpdateProvider.tsx', 'src/state/dataHooks.ts']);
  });

  it('screens and UI never import the API client or build /api/ paths by hand', () => {
    for (const f of files.filter((x) => x.file.startsWith('app/') || x.file.startsWith('src/ui/'))) {
      expect({ file: f.file, hit: /api\/client|'\/api\/v1|"\/api\/v1/.test(f.text) }).toEqual({ file: f.file, hit: false });
    }
  });

  it('no WebView and no non-https URL opener', () => {
    for (const f of files) {
      expect({ file: f.file, hit: /WebView|expo-web-browser/.test(f.text) }).toEqual({ file: f.file, hit: false });
    }
    const opens = files.filter((f) => /Linking\.openURL/.test(f.text)).map((f) => f.file);
    expect(opens).toEqual(['app/token/[id].tsx']);
  });

  it('no timers or intervals outside the polling/clock hooks and the existing back-off', () => {
    const intervals = files.filter((f) => /setInterval\s*\(/.test(f.text)).map((f) => f.file).sort();
    expect(intervals).toEqual(['src/state/dataHooks.ts']);
  });
});
