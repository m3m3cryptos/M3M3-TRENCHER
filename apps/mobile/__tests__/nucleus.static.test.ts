import * as fs from 'fs';
import * as path from 'path';

import { LOGO_HOSTS } from '../src/data/logo';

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

describe('nucleus and logos (static guards)', () => {
  it('the logo allow-list equals the backend TOKEN_LOGO_HOSTS', () => {
    const py = fs.readFileSync(path.resolve(ROOT, '../../src/m3m3/dashboard/read_model_v1.py'), 'utf8');
    const match = /TOKEN_LOGO_HOSTS\s*=\s*frozenset\(\{([^}]*)\}\)/.exec(py);
    const hosts = [...(match?.[1] ?? '').matchAll(/"([^"]+)"/g)].map((m) => m[1]);
    expect(hosts.length).toBe(3);
    expect([...LOGO_HOSTS].sort()).toEqual([...hosts].sort());
  });

  it('remote images are loaded only by TokenAvatar, through the allow-list', () => {
    const users = files.filter((f) => /from 'expo-image'|from 'react-native'[^;]*\bImage\b|<Image\b|ImageBackground|Image\.(prefetch|getSize)/.test(f.text)).map((f) => f.file);
    expect(users).toEqual(['src/ui/TokenAvatar.tsx']);
    const avatar = files.find((f) => f.file === 'src/ui/TokenAvatar.tsx')?.text ?? '';
    expect(avatar).toMatch(/logoToLoad\(/);
    expect((avatar.match(/uri\s*[:}]/g) ?? []).length).toBeGreaterThan(0);
    // No other place builds an image source from a URL.
    for (const f of files.filter((x) => x.file !== 'src/ui/TokenAvatar.tsx')) {
      expect({ file: f.file, hit: /source=\{\{\s*uri/.test(f.text) }).toEqual({ file: f.file, hit: false });
    }
  });

  it('the Skia canvas draws locally: no network, no image decoding from URLs', () => {
    for (const f of files.filter((x) => x.file.startsWith('src/ui/nucleus/'))) {
      expect({ file: f.file, hit: /useImage|Skia\.Data|MakeImageFromEncoded|fetch\s*\(|https?:\/\//.test(f.text) }).toEqual({ file: f.file, hit: false });
    }
  });

  it('the animation clock lives in one place and uses no timers', () => {
    const clocks = files.filter((f) => /useFrameCallback|requestAnimationFrame/.test(f.text)).map((f) => f.file);
    expect(clocks).toEqual(['src/ui/nucleus/NucleusCanvas.tsx']);
    for (const f of files.filter((x) => x.file.startsWith('src/ui/'))) {
      expect({ file: f.file, hit: /setInterval|setTimeout/.test(f.text) }).toEqual({ file: f.file, hit: false });
    }
  });

  it('drawing functions that run on the UI thread carry the worklet directive', () => {
    for (const name of ['geometry.ts', 'draw.ts']) {
      const text = fs.readFileSync(path.join(ROOT, 'src/ui/nucleus', name), 'utf8');
      const exported = [...text.matchAll(/export function (\w+)\(/g)].map((m) => m[1]);
      expect(exported.length).toBeGreaterThan(0);
      for (const fn of exported) {
        const body = text.slice(text.indexOf(`export function ${fn}(`)).split(/\n}\n/)[0] ?? '';
        // buildLink is evaluated once at module load on the JS thread; it is not called while drawing.
        if (fn === 'buildLink' || fn === 'buildLinks') continue;
        expect({ name, fn, worklet: body.includes("'worklet'") }).toEqual({ name, fn, worklet: true });
      }
    }
  });
});
