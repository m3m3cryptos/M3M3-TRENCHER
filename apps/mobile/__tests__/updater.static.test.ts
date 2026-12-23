import * as fs from 'fs';
import * as path from 'path';

/**
 * v0.2.0 guard for the self-updater. The app stays a read-only cockpit: the update check is an ordinary GET through
 * ConnectionController.request(), and the one extra network site is the native APK download, which may only be a GET of
 * `/api/v1/mobile/android/apk/<versionCode>`. (The JS static tests scan src/ and app/ only; this file covers the
 * Kotlin module and pins the JS call sites of the native downloader.)
 */

const ROOT = path.resolve(__dirname, '..');
const MODULE = path.join(ROOT, 'modules/m3m3-updater');
const KOTLIN_DIR = path.join(MODULE, 'android/src/main/java/expo/modules/m3m3updater');

function walk(dir: string, pattern: RegExp): string[] {
  return fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) return walk(full, pattern);
    return pattern.test(entry.name) ? [full] : [];
  });
}

const rel = (file: string): string => path.relative(ROOT, file).split(path.sep).join('/');
const read = (file: string): string => fs.readFileSync(file, 'utf8');
const strip = (text: string): string => text.replace(/\/\*[\s\S]*?\*\//g, '').replace(/\/\/.*$/gm, '');

const jsFiles = [...walk(path.join(ROOT, 'src'), /\.(ts|tsx)$/), ...walk(path.join(ROOT, 'app'), /\.(ts|tsx)$/)].map((f) => ({ file: rel(f), text: strip(read(f)) }));
const kotlin = walk(KOTLIN_DIR, /\.kt$/).map((f) => ({ file: rel(f), text: strip(read(f)) }));

describe('self-updater: JS side', () => {
  it('the native downloader is started from exactly one place, after authorizeDownload', () => {
    const callers = jsFiles.filter((f) => /\.startDownload\s*\(/.test(f.text)).map((f) => f.file);
    expect(callers).toEqual(['src/update/controller.ts']);
    const text = jsFiles.find((f) => f.file === 'src/update/controller.ts')?.text ?? '';
    expect(text.indexOf('authorizeDownload(')).toBeGreaterThan(-1);
    expect(text.indexOf('authorizeDownload(')).toBeLessThan(text.indexOf('.startDownload('));
  });

  it('install() is only called by the controller, and only in the same function that verified the file', () => {
    const callers = jsFiles.filter((f) => /native\.install\s*\(/.test(f.text)).map((f) => f.file);
    expect(callers).toEqual(['src/update/controller.ts']);
    const text = jsFiles.find((f) => f.file === 'src/update/controller.ts')?.text ?? '';
    const start = text.slice(text.indexOf('async start()'));
    expect(start.indexOf('this.verify(')).toBeGreaterThan(-1);
    expect(start.indexOf('this.verify(')).toBeLessThan(start.indexOf('native.install('));
    const verify = text.slice(text.indexOf('private async verify('), text.indexOf('private reject('));
    for (const step of ['fileSize(', 'sha256(', 'inspectApk(']) expect(verify).toContain(step);
  });

  it('update code never calls fetch / XHR itself and only uses the two contract routes', () => {
    for (const f of jsFiles.filter((x) => x.file.startsWith('src/update/'))) {
      expect({ file: f.file, hit: /\bfetch\s*\(|XMLHttpRequest/.test(f.text) }).toEqual({ file: f.file, hit: false });
    }
    const parse = jsFiles.find((f) => f.file === 'src/update/parse.ts')?.text ?? '';
    expect(parse).toContain("'/api/v1/mobile/android/update'");
    expect(parse).toContain("'/api/v1/mobile/android/apk/'");
  });

  it('the download credentials helper only accepts the APK route', () => {
    const controller = jsFiles.find((f) => f.file === 'src/connection/controller.ts')?.text ?? '';
    expect(controller).toMatch(/authorizeDownload[\s\S]*isApkDownloadPath\(path\)/);
  });

  it('screens and UI never touch the native module directly', () => {
    for (const f of jsFiles.filter((x) => x.file.startsWith('app/') || x.file.startsWith('src/ui/'))) {
      expect({ file: f.file, hit: /m3m3-updater/.test(f.text) }).toEqual({ file: f.file, hit: false });
    }
  });
});

describe('self-updater: Kotlin module', () => {
  it('has the expected files', () => {
    expect(kotlin.map((k) => path.basename(k.file)).sort()).toEqual([
      'ApkDownloader.kt',
      'ApkInspector.kt',
      'ApkInstaller.kt',
      'M3m3UpdaterModule.kt',
      'UpdaterException.kt',
    ]);
  });

  it('only ApkDownloader opens network connections, GET only, no redirects', () => {
    const users = kotlin.filter((k) => /HttpURLConnection|openConnection|java\.net\.URL/.test(k.text)).map((k) => path.basename(k.file));
    expect(users).toEqual(['ApkDownloader.kt']);
    const dl = kotlin.find((k) => k.file.endsWith('ApkDownloader.kt'))?.text ?? '';
    expect(dl).toContain('requestMethod = "GET"');
    expect(dl).toContain('instanceFollowRedirects = false');
    expect(dl).not.toMatch(/"(POST|PUT|PATCH|DELETE|HEAD)"|doOutput|outputStream/);
    expect(dl.match(/setRequestProperty\("([A-Za-z-]+)"/g)?.map((m) => m.split('"')[1]).sort()).toEqual(['Accept', 'Accept-Encoding', 'Authorization', 'Range']);
  });

  it('worker threads settle their promise on any Throwable', () => {
    const module = kotlin.find((k) => k.file.endsWith('M3m3UpdaterModule.kt'))?.text ?? '';
    expect(module).not.toMatch(/catch \(e: Exception\)/);
    expect((module.match(/catch \(e: Throwable\)/g) ?? []).length).toBeGreaterThanOrEqual(5);
  });

  it('download is reserved before its thread starts (a cancel cannot be lost)', () => {
    const module = kotlin.find((k) => k.file.endsWith('M3m3UpdaterModule.kt'))?.text ?? '';
    expect(module.indexOf('downloader.begin()')).toBeLessThan(module.indexOf('thread(name = "m3m3-download")'));
    const dl = kotlin.find((k) => k.file.endsWith('ApkDownloader.kt'))?.text ?? '';
    expect(dl.slice(dl.indexOf('fun download('))).not.toContain('cancelled = false');
  });

  it('has no shell, root, device-admin or arbitrary-code capability', () => {
    for (const k of kotlin) {
      expect({ file: k.file, hit: /Runtime\.getRuntime|ProcessBuilder|\bsu\b|DevicePolicyManager|DexClassLoader|System\.load|exec\(/.test(k.text) }).toEqual({ file: k.file, hit: false });
    }
  });

  it('refuses to read, hash, delete or install files outside its own cache directory', () => {
    const module = kotlin.find((k) => k.file.endsWith('M3m3UpdaterModule.kt'))?.text ?? '';
    expect(module).toContain('PATH_NOT_ALLOWED');
    for (const fn of ['sha256', 'inspectApk', 'startDownload', 'install', 'fileSize', 'deleteUpdateFile']) {
      const body = module.slice(module.indexOf(`"${fn}"`));
      expect({ fn, checked: /checked\(/.test(body.slice(0, 600)) }).toEqual({ fn, checked: true });
    }
  });

  it('install verifies identity first and uses the PackageInstaller session API', () => {
    const installer = kotlin.find((k) => k.file.endsWith('ApkInstaller.kt'))?.text ?? '';
    expect(installer.indexOf('ApkInspector.inspect')).toBeLessThan(installer.indexOf('createSession'));
    expect(installer).toContain('APK_IDENTITY_MISMATCH');
    expect(installer).toContain('USER_ACTION_NOT_REQUIRED');
    expect(installer).toContain('FLAG_MUTABLE');
    expect(installer).toContain('ContextCompat.registerReceiver(context, r, IntentFilter(action), ContextCompat.RECEIVER_NOT_EXPORTED)');
    expect(installer).not.toMatch(/context\.registerReceiver\(/);
    expect(installer).toContain('setPackage(context.packageName)');
    // nonce + session id gate every status broadcast
    expect(installer).toContain('SecureRandom');
    expect(installer).toContain('putExtra(EXTRA_NONCE, token)');
    expect(installer.indexOf('EXTRA_NONCE) != expectedNonce')).toBeLessThan(installer.indexOf('STATUS_PENDING_USER_ACTION ->'));
    expect(installer).toContain('PackageInstaller.EXTRA_SESSION_ID');
    // system-supplied confirmation: typed getter, grant flags stripped, system app only
    expect(installer).toContain('IntentCompat.getParcelableExtra(intent, Intent.EXTRA_INTENT, Intent::class.java)');
    expect(installer).toContain('FLAG_GRANT_PERSISTABLE_URI_PERMISSION');
    expect(installer).toContain('ApplicationInfo.FLAG_SYSTEM');
    expect(installer.indexOf('isTrustedConfirmation(confirm)')).toBeLessThan(installer.indexOf('context.startActivity(confirm)'));
    // bytes streamed into the session are hashed and compared before commit
    expect(installer.indexOf('HASH_MISMATCH')).toBeLessThan(installer.indexOf('session.commit'));
    expect(installer).toContain('STATUS_PENDING_USER_ACTION');
    const inspector = kotlin.find((k) => k.file.endsWith('ApkInspector.kt'))?.text ?? '';
    expect(inspector).toContain('GET_SIGNING_CERTIFICATES');
    expect(inspector).toContain('getPackageArchiveInfo');
  });
});

describe('self-updater: Android config', () => {
  it('module is autolinked on Android only', () => {
    const config = JSON.parse(read(path.join(MODULE, 'expo-module.config.json'))) as { platforms: string[]; android: { modules: string[] } };
    expect(config.platforms).toEqual(['android']);
    expect(config.android.modules).toEqual(['expo.modules.m3m3updater.M3m3UpdaterModule']);
  });

  it('app config requests REQUEST_INSTALL_PACKAGES and keeps the blocked permissions', () => {
    const text = read(path.join(ROOT, 'app.config.ts'));
    expect(text).toContain("'android.permission.REQUEST_INSTALL_PACKAGES'");
    expect(text).toContain("'android.permission.UPDATE_PACKAGES_WITHOUT_USER_ACTION'");
    for (const blocked of ['READ_EXTERNAL_STORAGE', 'WRITE_EXTERNAL_STORAGE', 'SYSTEM_ALERT_WINDOW', 'VIBRATE']) {
      expect(text).toContain(`'android.permission.${blocked}'`);
    }
  });

  it('the module manifest adds only ACCESS_NETWORK_STATE', () => {
    const manifest = read(path.join(MODULE, 'android/src/main/AndroidManifest.xml'));
    expect(manifest.match(/android:name="([^"]+)"/g)).toEqual(['android:name="android.permission.ACCESS_NETWORK_STATE"']);
  });
});
