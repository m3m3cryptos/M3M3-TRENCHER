import * as fs from 'fs';
import * as path from 'path';

/**
 * Static guard: the app is a read-only cockpit. Outside the three auth calls and the Wallet watchlist
 * (public addresses only) there must be no non-GET request anywhere in apps/mobile/src or apps/mobile/app.
 */

const ROOT = path.resolve(__dirname, '..');

function walk(dir: string): string[] {
  return fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) return walk(full);
    return /\.(ts|tsx|js|jsx)$/.test(entry.name) ? [full] : [];
  });
}

const files = [...walk(path.join(ROOT, 'src')), ...walk(path.join(ROOT, 'app'))].map((file) => ({
  file: path.relative(ROOT, file).split(path.sep).join('/'),
  text: fs.readFileSync(file, 'utf8'),
}));

const CLIENT = 'src/api/client.ts';
const ALLOWED_POST_TARGETS = ['ROUTES.login', 'ROUTES.refresh', 'ROUTES.logout', 'ROUTES.walletWatchlist'];

describe('read-only guarantee (static)', () => {
  it('scans real source files', () => {
    expect(files.length).toBeGreaterThan(10);
    expect(files.some((f) => f.file === CLIENT)).toBe(true);
  });

  it('only the API client calls fetch(), exactly once', () => {
    const callers = files.filter((f) => /\bfetch\s*\(|\bfetchImpl\s*\(/.test(f.text.replace(/\/\/.*$/gm, '')));
    expect(callers.map((f) => f.file)).toEqual([CLIENT]);
    const calls = (files.find((f) => f.file === CLIENT)?.text.match(/this\.fetchImpl\(/g) ?? []).length;
    expect(calls).toBe(1);
  });

  it('no other HTTP library or transport is used', () => {
    for (const { file, text } of files) {
      expect({ file, hit: /XMLHttpRequest|axios|WebSocket\s*\(|navigator\.sendBeacon/.test(text) }).toEqual({
        file,
        hit: false,
      });
    }
  });

  it('no HTTP method literal other than GET / POST appears anywhere', () => {
    for (const { file, text } of files) {
      const hits = text.match(/['"`](PUT|PATCH|DELETE|HEAD|OPTIONS|TRACE)['"`]/g);
      expect({ file, hits }).toEqual({ file, hits: null });
    }
  });

  it('every `method:` property is GET or POST', () => {
    for (const { file, text } of files) {
      for (const match of text.matchAll(/\bmethod\s*:\s*['"`]([A-Za-z]+)['"`]/g)) {
        expect({ file, method: match[1] }).toEqual({ file, method: expect.stringMatching(/^(GET|POST)$/) });
      }
    }
  });

  it("'POST' appears only in the client, and every POST call targets login, refresh, logout or the wallet watchlist", () => {
    for (const { file, text } of files) {
      if (file !== CLIENT) expect({ file, hasPost: /['"`]POST['"`]/.test(text) }).toEqual({ file, hasPost: false });
    }
    const client = files.find((f) => f.file === CLIENT)?.text ?? '';
    const postCalls = [...client.matchAll(/\b(?:send|sendWithBackoff)\(\s*'POST'\s*,\s*([A-Za-z_.]+)/g)];
    expect(postCalls.length).toBeGreaterThanOrEqual(3);
    for (const call of postCalls) expect(ALLOWED_POST_TARGETS).toContain(call[1]);
    const targets = new Set(postCalls.map((c) => c[1]));
    expect(targets).toEqual(new Set(ALLOWED_POST_TARGETS));
  });

  it('screens never call the API client directly; they go through the controller', () => {
    for (const { file, text } of files) {
      if (file.startsWith('app/')) {
        expect({ file, direct: /new ApiClient|\.fetchImpl|fetch\(/.test(text) }).toEqual({ file, direct: false });
      }
    }
  });

  it('never persists or stores a password-like value in storage calls', () => {
    for (const { file, text } of files) {
      expect({ file, hit: /setItemAsync\([^)]*password/i.test(text) }).toEqual({ file, hit: false });
    }
  });
});
