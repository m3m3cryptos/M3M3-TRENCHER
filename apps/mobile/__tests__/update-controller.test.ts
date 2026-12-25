import { ApiError } from '../src/api/errors';
import type { ApkIdentityInfo, DownloadProgressEvent, InstallStatusEvent, UpdaterNative } from '../modules/m3m3-updater/src';
import { UpdateController, type UpdateControllerDeps } from '../src/update/controller';
import { UPDATE_CHECK_INTERVAL_MS } from '../src/update/parse';
import { body, CERT, SHA } from './updateFixtures';

const SIZE = 91183817;
const DIR = '/cache/m3m3-update';
const DEST = `${DIR}/m3m3-200.apk`;

class CodedError extends Error {
  constructor(readonly code: string) {
    super(code);
  }
}

interface FakeOptions {
  canInstall?: boolean;
  metered?: boolean | null;
  hash?: string;
  size?: number;
  identity?: Partial<ApkIdentityInfo>;
  downloadErrors?: string[];
  installError?: string;
  reopen?: boolean;
}

function fakeNative(options: FakeOptions = {}) {
  const calls: string[] = [];
  const listeners: { progress?: (e: DownloadProgressEvent) => void; install?: (e: InstallStatusEvent) => void } = {};
  const downloadErrors = [...(options.downloadErrors ?? [])];
  let downloaded = false;
  const native: UpdaterNative = {
    getUpdateDir: () => DIR,
    fileSize: jest.fn((path: string) => {
      calls.push(`fileSize:${path}`);
      return path === DEST && downloaded ? (options.size ?? SIZE) : -1;
    }),
    deleteUpdateFile: jest.fn((path: string) => {
      calls.push(`delete:${path}`);
    }),
    canRequestPackageInstalls: jest.fn(() => options.canInstall ?? true),
    openInstallPermissionSettings: jest.fn(() => {
      calls.push('openSettings');
    }),
    isMeteredNetwork: jest.fn(() => options.metered ?? null),
    sha256: jest.fn(async () => {
      calls.push('sha256');
      return options.hash ?? SHA;
    }),
    inspectApk: jest.fn(async () => {
      calls.push('inspectApk');
      return { packageName: 'com.m3m3.trencher', versionCode: 200, signerSha256: [CERT], matchesInstalled: true, installedVersionCode: 100, ...options.identity };
    }),
    startDownload: jest.fn(async (url: string, dest: string, token: string) => {
      calls.push(`startDownload:${token}`);
      const error = downloadErrors.shift();
      if (error) throw new CodedError(error);
      listeners.progress?.({ downloaded: SIZE / 2, total: SIZE });
      downloaded = true;
      void url;
      void dest;
      return SIZE;
    }),
    cancelDownload: jest.fn(() => {
      calls.push('cancelDownload');
    }),
    install: jest.fn(async () => {
      calls.push('install');
      if (options.installError) throw new CodedError(options.installError);
    }),
    releaseInstall: jest.fn(() => {
      calls.push('releaseInstall');
    }),
    reopenConfirmation: jest.fn(() => options.reopen ?? true),
    addListener: ((event: string, listener: (e: never) => void) => {
      if (event === 'onDownloadProgress') listeners.progress = listener as never;
      else listeners.install = listener as never;
      return { remove: jest.fn() };
    }) as UpdaterNative['addListener'],
  };
  return { native, calls, listeners };
}

const built: UpdateController[] = [];
// A pending install timeout must not keep the Jest process alive.
afterEach(() => {
  for (const c of built.splice(0)) c.dispose();
});

function build(over: Partial<UpdateControllerDeps> = {}, fake = fakeNative()) {
  let clock = 1_000_000;
  const getJson = jest.fn(async () => body());
  const authorizeDownload = jest.fn(async (path: string, stale?: string | null) => ({ url: `http://192.0.2.20:8766${path}`, token: stale ? 'fresh-token' : 'tok-1' }));
  const sleeps: number[] = [];
  const controller = new UpdateController({
    getJson,
    authorizeDownload,
    native: fake.native,
    currentVersionCode: 100,
    now: () => clock,
    sleep: async (ms) => {
      sleeps.push(ms);
    },
    ...over,
  });
  built.push(controller);
  return { controller, request: getJson, authorizeDownload, sleeps, fake, advance: (ms: number) => (clock += ms) };
}

describe('check', () => {
  it('never asks the server without an own versionCode (dev builds pass null): manual checks included', async () => {
    const { controller, request } = build({ currentVersionCode: null });
    await controller.check('connect');
    await controller.check('manual' as never);
    expect(request).not.toHaveBeenCalled();
    expect(controller.getSnapshot().mandatory).toBe(false);
  });

  it('requests the update route with the own versionCode and stores the result', async () => {
    const { controller, request } = build();
    await controller.check('connect');
    expect(request).toHaveBeenCalledWith('/api/v1/mobile/android/update', { query: { current_version_code: 100 } });
    const s = controller.getSnapshot();
    expect(s.info?.versionCode).toBe(200);
    expect(s.mandatory).toBe(false);
    expect(s.lastCheckAt).not.toBeNull();
  });

  it('flags a mandatory release', async () => {
    const { controller } = build({ getJson: jest.fn(async () => body({}, { mandatory: true })) });
    await controller.check('connect');
    expect(controller.getSnapshot().mandatory).toBe(true);
  });

  it('foreground checks respect the 6 h throttle; connect does not', async () => {
    const { controller, request, advance } = build();
    await controller.check('connect');
    await controller.check('foreground');
    expect(request).toHaveBeenCalledTimes(1);
    advance(UPDATE_CHECK_INTERVAL_MS + 1);
    await controller.check('foreground');
    expect(request).toHaveBeenCalledTimes(2);
    await controller.check('connect');
    expect(request).toHaveBeenCalledTimes(3);
  });

  it('is single-flight', async () => {
    const { controller, request } = build();
    await Promise.all([controller.check('connect'), controller.check('connect')]);
    expect(request).toHaveBeenCalledTimes(1);
  });

  it('ignores a malformed response and logs it', async () => {
    const log = jest.fn();
    const { controller } = build({ getJson: jest.fn(async () => ({ nope: true })), log });
    await expect(controller.check('connect')).resolves.toBeUndefined();
    expect(controller.getSnapshot().info).toBeNull();
    expect(log).toHaveBeenCalled();
  });

  it('ignores 404 from an older server and does not retry until the throttle allows', async () => {
    const log = jest.fn();
    const request = jest.fn(async () => {
      throw new ApiError('NOT_FOUND', { status: 404 });
    });
    const { controller } = build({ getJson: request, log });
    await controller.check('connect');
    await controller.check('foreground');
    expect(request).toHaveBeenCalledTimes(1);
    expect(controller.getSnapshot()).toMatchObject({ info: null, mandatory: false, checking: false });
  });

  it('a transport failure does not consume the throttle', async () => {
    const request = jest.fn(async () => {
      throw new ApiError('NETWORK');
    });
    const { controller } = build({ getJson: request });
    await controller.check('connect');
    expect(controller.getSnapshot().lastCheckAt).toBeNull();
    await controller.check('foreground');
    expect(request).toHaveBeenCalledTimes(2);
  });

  it('makes no request when the own versionCode is unknown', async () => {
    const { controller, request } = build({ currentVersionCode: null });
    await controller.check('connect');
    expect(request).not.toHaveBeenCalled();
  });

  it('the banner can be dismissed (not when mandatory) and stays dismissed for the same version', async () => {
    const { controller } = build();
    await controller.check('connect');
    controller.dismissBanner();
    expect(controller.getSnapshot().bannerDismissed).toBe(true);
    await controller.check('connect');
    expect(controller.getSnapshot().bannerDismissed).toBe(true);
    const m = build({ getJson: jest.fn(async () => body({}, { mandatory: true })) });
    await m.controller.check('connect');
    m.controller.dismissBanner();
    expect(m.controller.getSnapshot().bannerDismissed).toBe(false);
  });

  it('reads the metered flag for the mobile-data note', async () => {
    const { controller } = build({}, fakeNative({ metered: true }));
    await controller.check('connect');
    expect(controller.getSnapshot().metered).toBe(true);
  });

  it('reset (logout) clears the update and a later connect checks again', async () => {
    const { controller, request } = build();
    await controller.check('connect');
    controller.reset();
    expect(controller.getSnapshot().info).toBeNull();
    await controller.check('connect');
    expect(request).toHaveBeenCalledTimes(2);
  });
});

describe('download -> verify -> install', () => {
  async function ready(options: FakeOptions = {}, over: Partial<UpdateControllerDeps> = {}) {
    const b = build(over, fakeNative(options));
    await b.controller.check('connect');
    return b;
  }

  it('happy path: states in order, native install only after every check', async () => {
    const { controller, fake, authorizeDownload } = await ready();
    const phases: string[] = [];
    controller.subscribe(() => {
      const p = controller.getSnapshot().download.phase;
      if (phases[phases.length - 1] !== p) phases.push(p);
    });
    await controller.start();
    expect(authorizeDownload).toHaveBeenCalledWith('/api/v1/mobile/android/apk/200', null);
    expect(phases).toEqual(['downloading', 'verifying', 'installing']);
    const order = fake.calls.filter((c) => /^(startDownload|sha256|inspectApk|install)/.test(c)).map((c) => c.split(':')[0]);
    expect(order).toEqual(['startDownload', 'sha256', 'inspectApk', 'install']);
    expect(fake.native.install).toHaveBeenCalledWith(DEST, SHA, SIZE);
    expect(controller.getSnapshot().download.downloaded).toBeGreaterThan(0);
  });

  it('install status events drive pending -> done', async () => {
    const { controller, fake } = await ready();
    await controller.start();
    fake.listeners.install?.({ status: 'pending', message: null, code: null });
    expect(controller.getSnapshot().download).toMatchObject({ phase: 'installing', awaitingConfirmation: true });
    fake.listeners.install?.({ status: 'success', message: null, code: null });
    expect(controller.getSnapshot().download.phase).toBe('done');
  });

  it('an aborted install is a resumable failure that does not re-download', async () => {
    const { controller, fake } = await ready();
    await controller.start();
    fake.listeners.install?.({ status: 'aborted', message: null, code: null });
    expect(controller.getSnapshot().download).toMatchObject({ phase: 'failed', error: 'INSTALL_ABORTED', resumable: true });
  });

  it('hash mismatch: file deleted, error shown, install never called', async () => {
    const { controller, fake } = await ready({ hash: 'cd'.repeat(32) });
    await controller.start();
    expect(fake.native.install).not.toHaveBeenCalled();
    expect(fake.native.inspectApk).not.toHaveBeenCalled();
    expect(fake.calls).toContain(`delete:${DEST}`);
    expect(controller.getSnapshot().download).toMatchObject({ phase: 'failed', error: 'HASH_MISMATCH', resumable: false });
  });

  it('size mismatch: file deleted before hashing, install never called', async () => {
    const { controller, fake } = await ready({ size: SIZE - 1 });
    await controller.start();
    expect(fake.native.sha256).not.toHaveBeenCalled();
    expect(fake.native.install).not.toHaveBeenCalled();
    expect(fake.calls).toContain(`delete:${DEST}`);
    expect(controller.getSnapshot().download.error).toBe('SIZE_MISMATCH');
  });

  it.each([
    ['another package', { packageName: 'com.other' }],
    ['not matching the installed signature', { matchesInstalled: false }],
    ['different versionCode than announced', { versionCode: 201 }],
    ['not newer than the installed app', { versionCode: 100 }],
    ['signing cert differs from the announced fingerprint', { signerSha256: ['00'.repeat(32)] }],
  ])('identity check refuses %s and deletes the file', async (_name, identity) => {
    const { controller, fake } = await ready({ identity });
    await controller.start();
    expect(fake.native.install).not.toHaveBeenCalled();
    expect(fake.calls).toContain(`delete:${DEST}`);
    expect(controller.getSnapshot().download).toMatchObject({ phase: 'failed', error: 'IDENTITY_MISMATCH', resumable: false });
  });

  it('resumes automatically after a dropped connection (same file, no restart)', async () => {
    const { controller, fake, authorizeDownload, sleeps } = await ready({ downloadErrors: ['NETWORK', 'INCOMPLETE'] });
    await controller.start();
    expect(fake.native.startDownload).toHaveBeenCalledTimes(3);
    expect(authorizeDownload).toHaveBeenCalledTimes(3);
    expect(sleeps).toEqual([1000, 2000]);
    expect(fake.calls).not.toContain(`delete:${DEST}`);
    expect(fake.native.install).toHaveBeenCalledTimes(1);
  });

  it('gives up after the automatic resumes: failed, resumable, and a manual retry continues', async () => {
    const { controller, fake } = await ready({ downloadErrors: ['NETWORK', 'NETWORK', 'NETWORK', 'NETWORK'] });
    await controller.start();
    expect(fake.native.startDownload).toHaveBeenCalledTimes(4);
    expect(controller.getSnapshot().download).toMatchObject({ phase: 'failed', error: 'NETWORK', resumable: true });
    expect(fake.calls).not.toContain(`delete:${DEST}`);
    await controller.start();
    expect(fake.native.install).toHaveBeenCalledTimes(1);
  });

  it('a 401 refreshes the token once (stale token passed) and retries', async () => {
    const { controller, fake, authorizeDownload } = await ready({ downloadErrors: ['HTTP_401'] });
    await controller.start();
    expect(authorizeDownload).toHaveBeenNthCalledWith(2, '/api/v1/mobile/android/apk/200', 'tok-1');
    expect(fake.calls).toContain('startDownload:fresh-token');
    expect(fake.native.install).toHaveBeenCalledTimes(1);
  });

  it('a second 401 is a session failure, not a loop', async () => {
    const { controller, fake } = await ready({ downloadErrors: ['HTTP_401', 'HTTP_401'] });
    await controller.start();
    expect(fake.native.startDownload).toHaveBeenCalledTimes(2);
    expect(controller.getSnapshot().download).toMatchObject({ phase: 'failed', error: 'SESSION' });
  });

  it('cancel stops the download and keeps the partial file', async () => {
    const { controller, fake } = await ready({ downloadErrors: ['CANCELLED'] });
    await controller.start();
    expect(controller.getSnapshot().download).toMatchObject({ phase: 'idle', resumable: true });
    expect(fake.calls).not.toContain(`delete:${DEST}`);
    expect(fake.native.install).not.toHaveBeenCalled();
  });

  it('cancel() asks the native layer to stop only while running', async () => {
    const fake = fakeNative();
    let release: () => void = () => undefined;
    (fake.native.startDownload as jest.Mock).mockImplementationOnce(() => new Promise((_resolve, reject) => {
      release = () => reject(new CodedError('CANCELLED'));
    }));
    const b = build({}, fake);
    await b.controller.check('connect');
    b.controller.cancel();
    expect(fake.native.cancelDownload).not.toHaveBeenCalled();
    const running = b.controller.start();
    await Promise.resolve();
    await Promise.resolve();
    b.controller.cancel();
    expect(fake.native.cancelDownload).toHaveBeenCalledTimes(1);
    release();
    await running;
    expect(b.controller.getSnapshot().download.phase).toBe('idle');
  });

  it('is single-flight', async () => {
    const { controller, fake } = await ready();
    await Promise.all([controller.start(), controller.start()]);
    expect(fake.native.startDownload).toHaveBeenCalledTimes(1);
    expect(fake.native.install).toHaveBeenCalledTimes(1);
  });

  it('missing install permission: no download, settings opened only once', async () => {
    const { controller, fake } = await ready({ canInstall: false });
    await controller.start();
    expect(controller.getSnapshot().download.phase).toBe('needs_permission');
    expect(fake.native.openInstallPermissionSettings).toHaveBeenCalledTimes(1);
    expect(fake.native.startDownload).not.toHaveBeenCalled();
    await controller.start();
    expect(fake.native.openInstallPermissionSettings).toHaveBeenCalledTimes(1);
    controller.openPermissionSettings();
    expect(fake.native.openInstallPermissionSettings).toHaveBeenCalledTimes(2);
  });

  it('after the permission is granted, returning to the app clears the gate', async () => {
    const fake = fakeNative({ canInstall: false });
    const b = build({}, fake);
    await b.controller.check('connect');
    await b.controller.start();
    (fake.native.canRequestPackageInstalls as jest.Mock).mockReturnValue(true);
    await b.controller.onForeground();
    expect(b.controller.getSnapshot().download.phase).toBe('idle');
    await b.controller.start();
    expect(fake.native.install).toHaveBeenCalledTimes(1);
  });

  it('no native module (Expo Go): fails closed with a clear error', async () => {
    const b = build({ native: null });
    await b.controller.check('connect');
    await b.controller.start();
    expect(b.controller.getSnapshot().download).toMatchObject({ phase: 'failed', error: 'NATIVE_UNAVAILABLE' });
  });

  it('a session failure while authorising the download stops before any native download', async () => {
    const { controller, fake } = await ready({}, { authorizeDownload: jest.fn(async () => { throw new ApiError('SESSION_EXPIRED'); }) });
    await controller.start();
    expect(fake.native.startDownload).not.toHaveBeenCalled();
    expect(controller.getSnapshot().download).toMatchObject({ phase: 'failed', error: 'SESSION' });
  });

  it.each([['APK_NOT_NEWER'], ['APK_IDENTITY_MISMATCH']])('%s from the native install is not retryable', async (installError) => {
    const { controller } = await ready({ installError });
    await controller.start();
    expect(controller.getSnapshot().download).toMatchObject({ phase: 'failed', error: 'IDENTITY_MISMATCH', resumable: false });
  });

  it('a hash mismatch found while streaming into the session deletes the file', async () => {
    const { controller, fake } = await ready({ installError: 'HASH_MISMATCH' });
    await controller.start();
    expect(fake.calls).toContain(`delete:${DEST}`);
    expect(controller.getSnapshot().download).toMatchObject({ phase: 'failed', error: 'HASH_MISMATCH', resumable: false });
  });

  it('other install errors are resumable failures', async () => {
    const { controller } = await ready({ installError: 'INSTALL_FAILED' });
    await controller.start();
    expect(controller.getSnapshot().download).toMatchObject({ phase: 'failed', error: 'INSTALL_FAILED', resumable: true });
  });

  describe('install timeout and confirmation', () => {
    beforeEach(() => jest.useFakeTimers());
    afterEach(() => jest.useRealTimers());

    it('no status for 120 s: failed (resumable), session released', async () => {
      const { controller, fake } = await ready();
      await controller.start();
      expect(controller.getSnapshot().download.phase).toBe('installing');
      jest.advanceTimersByTime(119_000);
      expect(controller.getSnapshot().download.phase).toBe('installing');
      jest.advanceTimersByTime(1_500);
      expect(controller.getSnapshot().download).toMatchObject({ phase: 'failed', error: 'INSTALL_TIMEOUT', resumable: true });
      expect(fake.native.releaseInstall).toHaveBeenCalled();
    });

    it('a status event re-arms the timer; success cancels it', async () => {
      const { controller, fake } = await ready();
      await controller.start();
      jest.advanceTimersByTime(100_000);
      fake.listeners.install?.({ status: 'pending', message: null, code: null });
      jest.advanceTimersByTime(100_000);
      expect(controller.getSnapshot().download).toMatchObject({ phase: 'installing', awaitingConfirmation: true });
      fake.listeners.install?.({ status: 'success', message: null, code: null });
      jest.advanceTimersByTime(500_000);
      expect(controller.getSnapshot().download.phase).toBe('done');
    });

    it('retry after a timeout reuses the verified file (no new download) and installs again', async () => {
      const { controller, fake } = await ready();
      await controller.start();
      jest.advanceTimersByTime(121_000);
      await controller.start();
      expect(fake.native.startDownload).toHaveBeenCalledTimes(1);
      expect(fake.native.install).toHaveBeenCalledTimes(2);
    });

    it('"Reintentar" while awaiting confirmation releases the session and installs again', async () => {
      const { controller, fake } = await ready();
      await controller.start();
      fake.listeners.install?.({ status: 'pending', message: null, code: null });
      await controller.retryInstall();
      expect(fake.native.releaseInstall).toHaveBeenCalled();
      expect(fake.native.install).toHaveBeenCalledTimes(2);
      expect(controller.getSnapshot().download.phase).toBe('installing');
    });

    it('"Abrir confirmación" asks native to re-launch the stored confirmation', async () => {
      const { controller, fake } = await ready({ reopen: false });
      await controller.start();
      expect(controller.reopenConfirmation()).toBe(false);
      expect(fake.native.reopenConfirmation).toHaveBeenCalledTimes(1);
    });

    it('logout during installing clears the timer', async () => {
      const { controller } = await ready();
      await controller.start();
      controller.reset();
      jest.advanceTimersByTime(500_000);
      expect(controller.getSnapshot().download.phase).toBe('idle');
    });
  });

  it('removes the APK of the running version at startup', () => {
    const { fake } = build();
    expect(fake.calls).toContain(`delete:${DIR}/m3m3-100.apk`);
  });
});
