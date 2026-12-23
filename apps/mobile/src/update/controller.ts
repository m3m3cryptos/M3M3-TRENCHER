import { isApiError } from '../api/errors';
import type { GetOptions } from '../api/client';
import type {
  ApkIdentityInfo,
  DownloadProgressEvent,
  InstallStatusEvent,
  Subscription,
  UpdaterNative,
} from '../../modules/m3m3-updater/src';
import { IDLE, isBusy, reduceDownload, type DownloadEvent, type DownloadState, type UpdateErrorCode } from './downloadMachine';
import {
  APP_PACKAGE,
  UPDATE_ROUTE,
  parseUpdateResponse,
  shouldCheckForUpdate,
  type CheckReason,
  type UpdateInfo,
} from './parse';

/**
 * Orchestrates the self-update: check, download (native, resumable), verify, install (native).
 * No React. The native module is injected so the whole flow is unit tested with a fake.
 *
 * Order guarantee (tested): the native `install` is only ever called after size == size_bytes,
 * SHA-256 == sha256, and the APK identity (package, versionCode, signing certificate) checks passed.
 */

export interface UpdateSnapshot {
  checking: boolean;
  lastCheckAt: number | null;
  info: UpdateInfo | null;
  /** Contract rule: the user must update before using the app. */
  mandatory: boolean;
  bannerDismissed: boolean;
  download: DownloadState;
  /** true = metered network (typically mobile data), null = unknown. */
  metered: boolean | null;
  /** The install-permission screen was already opened once for this update. */
  permissionPrompted: boolean;
}

export interface UpdateControllerDeps {
  /** Authenticated GET (wired to the connection controller: single-flight refresh, state machine feedback). */
  getJson: (path: string, options?: GetOptions) => Promise<unknown>;
  /** ConnectionController.authorizeDownload. */
  authorizeDownload: (path: string, staleToken?: string | null) => Promise<{ url: string; token: string }>;
  native: UpdaterNative | null;
  /** The running app's versionCode, or null when unknown (then no check is made). */
  currentVersionCode: number | null;
  now?: () => number;
  sleep?: (ms: number) => Promise<void>;
  log?: (message: string, detail?: unknown) => void;
  /** Automatic resumes after a dropped connection within one `start()`. Default 3. */
  maxAutoResumes?: number;
  /** No install status for this long -> failed (resumable). Default 120 s. */
  installTimeoutMs?: number;
}

const INITIAL: UpdateSnapshot = {
  checking: false,
  lastCheckAt: null,
  info: null,
  mandatory: false,
  bannerDismissed: false,
  download: IDLE,
  metered: null,
  permissionPrompted: false,
};

function errorCodeOf(error: unknown): string {
  if (typeof error === 'object' && error !== null && 'code' in error) {
    const code = (error as { code: unknown }).code;
    if (typeof code === 'string') return code;
  }
  return 'UNKNOWN';
}

export function apkFileName(versionCode: number): string {
  return `m3m3-${versionCode}.apk`;
}

export class UpdateController {
  private snapshot: UpdateSnapshot = INITIAL;
  private readonly listeners = new Set<() => void>();
  private checkInFlight: Promise<void> | null = null;
  private running = false;
  private cancelRequested = false;
  private readonly subscriptions: Subscription[] = [];
  private readonly now: () => number;
  private readonly sleep: (ms: number) => Promise<void>;
  private readonly log: (message: string, detail?: unknown) => void;
  private readonly maxAutoResumes: number;
  private readonly installTimeoutMs: number;
  private installTimer: ReturnType<typeof setTimeout> | null = null;

  constructor(private readonly deps: UpdateControllerDeps) {
    this.now = deps.now ?? (() => Date.now());
    this.sleep = deps.sleep ?? ((ms) => new Promise((resolve) => setTimeout(resolve, ms)));
    this.log = deps.log ?? (() => undefined);
    this.maxAutoResumes = deps.maxAutoResumes ?? 3;
    this.installTimeoutMs = deps.installTimeoutMs ?? 120_000;
    const native = deps.native;
    if (native) {
      this.subscriptions.push(
        native.addListener('onDownloadProgress', (e: DownloadProgressEvent) =>
          this.dispatch({ type: 'PROGRESS', downloaded: e.downloaded, total: e.total }),
        ),
        native.addListener('onInstallStatus', (e: InstallStatusEvent) => {
          this.dispatch({ type: 'INSTALL_STATUS', status: e.status });
          // Any status is progress; pending waits for the user, so it re-arms the same timeout.
          if (this.snapshot.download.phase === 'installing') this.armInstallTimer();
          else this.clearInstallTimer();
        }),
      );
      this.cleanupInstalledApk();
    }
  }

  // ---- observable state ------------------------------------------------------------------------

  getSnapshot = (): UpdateSnapshot => this.snapshot;

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  private set(patch: Partial<UpdateSnapshot>): void {
    this.snapshot = { ...this.snapshot, ...patch };
    for (const listener of [...this.listeners]) listener();
  }

  private dispatch(event: DownloadEvent): void {
    const next = reduceDownload(this.snapshot.download, event);
    if (next !== this.snapshot.download) this.set({ download: next });
  }

  dispose(): void {
    this.clearInstallTimer();
    for (const s of this.subscriptions) s.remove();
    this.subscriptions.length = 0;
    this.listeners.clear();
  }

  // ---- check -----------------------------------------------------------------------------------

  /** Logout / session end: drop everything (a running download is cancelled, its partial file is kept). */
  reset(): void {
    if (this.running) this.cancel();
    this.clearInstallTimer();
    this.set({ ...INITIAL, metered: this.snapshot.metered });
  }

  /** Never throws. Malformed answers and 404 (older servers) are logged and ignored. */
  check(reason: CheckReason): Promise<void> {
    if (this.checkInFlight) return this.checkInFlight;
    const current = this.deps.currentVersionCode;
    if (current === null) return Promise.resolve();
    if (isBusy(this.snapshot.download)) return Promise.resolve();
    if (!shouldCheckForUpdate({ reason, lastCheckAt: this.snapshot.lastCheckAt, now: this.now() })) return Promise.resolve();
    this.checkInFlight = this.doCheck(current).finally(() => {
      this.checkInFlight = null;
    });
    return this.checkInFlight;
  }

  private async doCheck(current: number): Promise<void> {
    this.set({ checking: true });
    try {
      const raw = await this.deps.getJson(UPDATE_ROUTE, { query: { current_version_code: current } });
      const parsed = parseUpdateResponse(raw, current);
      if (parsed.kind === 'available') {
        const sameVersion = this.snapshot.info?.versionCode === parsed.info.versionCode;
        this.set({
          checking: false,
          lastCheckAt: this.now(),
          info: parsed.info,
          mandatory: parsed.mandatory,
          bannerDismissed: sameVersion ? this.snapshot.bannerDismissed : false,
        });
        this.refreshMetered();
        return;
      }
      if (parsed.kind === 'invalid') this.log('update check: malformed response ignored', parsed.reason);
      this.set({ checking: false, lastCheckAt: this.now(), info: null, mandatory: false });
    } catch (error) {
      if (isApiError(error) && error.code === 'NOT_FOUND') {
        this.log('update check: server has no update route (older server)');
        this.set({ checking: false, lastCheckAt: this.now(), info: null, mandatory: false });
      } else {
        // Transport / auth problems belong to the connection state machine; try again at the next trigger.
        this.log('update check failed', isApiError(error) ? error.code : 'UNKNOWN');
        this.set({ checking: false });
      }
    }
  }

  dismissBanner(): void {
    if (this.snapshot.info !== null && !this.snapshot.mandatory) this.set({ bannerDismissed: true });
  }

  refreshMetered(): void {
    try {
      this.set({ metered: this.deps.native?.isMeteredNetwork() ?? null });
    } catch {
      this.set({ metered: null });
    }
  }

  /** The foreground trigger: re-check permission after the settings screen, refresh the network note, then the 6 h check. */
  async onForeground(): Promise<void> {
    const native = this.deps.native;
    if (native && this.snapshot.download.phase === 'needs_permission' && native.canRequestPackageInstalls()) {
      this.dispatch({ type: 'RESET' });
    }
    if (this.snapshot.info !== null) this.refreshMetered();
    await this.check('foreground');
  }

  // ---- download / verify / install -------------------------------------------------------------

  private destPath(info: UpdateInfo): string | null {
    const native = this.deps.native;
    return native ? `${native.getUpdateDir()}/${apkFileName(info.versionCode)}` : null;
  }

  /** Removes the APK of the version that is running now (it was installed from there). */
  private cleanupInstalledApk(): void {
    const native = this.deps.native;
    const current = this.deps.currentVersionCode;
    if (!native || current === null) return;
    try {
      native.deleteUpdateFile(`${native.getUpdateDir()}/${apkFileName(current)}`);
    } catch {
      // best effort
    }
  }

  private armInstallTimer(): void {
    this.clearInstallTimer();
    this.installTimer = setTimeout(() => {
      this.installTimer = null;
      if (this.snapshot.download.phase !== 'installing') return;
      try {
        this.deps.native?.releaseInstall();
      } catch {
        // the session may already be gone
      }
      this.fail('INSTALL_TIMEOUT', true);
    }, this.installTimeoutMs);
  }

  private clearInstallTimer(): void {
    if (this.installTimer !== null) clearTimeout(this.installTimer);
    this.installTimer = null;
  }

  /** "Abrir confirmación": shows the system confirmation again. */
  reopenConfirmation(): boolean {
    try {
      return this.deps.native?.reopenConfirmation() ?? false;
    } catch {
      return false;
    }
  }

  /** "Reintentar" while installing: drop the stuck session and install the already verified file again. */
  async retryInstall(): Promise<void> {
    if (this.snapshot.download.phase !== 'installing') return;
    this.clearInstallTimer();
    try {
      this.deps.native?.releaseInstall();
    } catch {
      // ignore
    }
    this.fail('INSTALL_ABORTED', true);
    await this.start();
  }

  /** Opens "Install unknown apps" for this app. */
  openPermissionSettings(): void {
    const native = this.deps.native;
    if (!native) return;
    try {
      native.openInstallPermissionSettings();
      this.set({ permissionPrompted: true });
    } catch (error) {
      this.log('could not open the install-permission screen', errorCodeOf(error));
    }
  }

  cancel(): void {
    if (!this.running) return;
    this.cancelRequested = true;
    try {
      this.deps.native?.cancelDownload();
    } catch {
      // the download loop ends with CANCELLED or completes; either is fine
    }
  }

  /** "Descargar e instalar" / "Actualizar" / "Reintentar". Single-flight. */
  async start(): Promise<void> {
    const info = this.snapshot.info;
    const native = this.deps.native;
    if (info === null || this.running) return;
    if (!native) {
      this.dispatch({ type: 'START', total: info.sizeBytes });
      this.fail('NATIVE_UNAVAILABLE', false);
      return;
    }
    if (!native.canRequestPackageInstalls()) {
      this.dispatch({ type: 'NEEDS_PERMISSION' });
      if (!this.snapshot.permissionPrompted) this.openPermissionSettings();
      return;
    }
    const dest = this.destPath(info);
    if (dest === null) return;

    this.running = true;
    this.cancelRequested = false;
    try {
      const existing = native.fileSize(dest);
      this.dispatch({ type: 'START', total: info.sizeBytes, downloaded: existing === info.sizeBytes ? info.sizeBytes : 0 });
      if (existing !== info.sizeBytes) {
        const ok = await this.download(info, dest);
        if (!ok) return;
      }
      this.dispatch({ type: 'DOWNLOADED' });
      if (!(await this.verify(info, dest))) return;
      this.dispatch({ type: 'VERIFIED' });
      this.armInstallTimer();
      try {
        await native.install(dest, info.sha256, info.sizeBytes);
      } catch (error) {
        this.clearInstallTimer();
        const code = errorCodeOf(error);
        if (code === 'APK_IDENTITY_MISMATCH' || code === 'APK_NOT_NEWER') {
          this.fail('IDENTITY_MISMATCH', false); // never worth retrying
        } else if (code === 'HASH_MISMATCH' || code === 'SIZE_MISMATCH') {
          this.reject(dest, code);
        } else {
          this.fail('INSTALL_FAILED', true);
        }
      }
    } catch (error) {
      this.log('update flow crashed', errorCodeOf(error));
      this.fail('UNKNOWN', true);
    } finally {
      this.running = false;
    }
  }

  /** true when the file is complete; false when the flow ended (cancelled or failed, state already updated). */
  private async download(info: UpdateInfo, dest: string): Promise<boolean> {
    const native = this.deps.native as UpdaterNative;
    let resumes = 0;
    let staleToken: string | null = null;
    let refreshedAfter401 = false;
    for (;;) {
      if (this.cancelRequested) {
        this.dispatch({ type: 'CANCEL' });
        return false;
      }
      let auth: { url: string; token: string };
      try {
        auth = await this.deps.authorizeDownload(info.downloadPath, staleToken);
      } catch (error) {
        const code = isApiError(error) ? error.code : 'UNKNOWN';
        const session = code === 'SESSION_EXPIRED' || code === 'UNAUTHORIZED' || code === 'INVALID_REFRESH_TOKEN' || code === 'BLOCKED';
        this.fail(session ? 'SESSION' : 'NETWORK', !session);
        return false;
      }
      try {
        await native.startDownload(auth.url, dest, auth.token, info.sizeBytes);
        return true;
      } catch (error) {
        const code = errorCodeOf(error);
        if (code === 'CANCELLED') {
          this.dispatch({ type: 'CANCEL' });
          return false;
        }
        if (code === 'HTTP_401' && !refreshedAfter401) {
          refreshedAfter401 = true;
          staleToken = auth.token;
          continue;
        }
        if ((code === 'NETWORK' || code === 'INCOMPLETE') && resumes < this.maxAutoResumes) {
          resumes += 1;
          await this.sleep(Math.min(8000, 1000 * 2 ** (resumes - 1)));
          continue;
        }
        if (code === 'NETWORK' || code === 'INCOMPLETE') this.fail('NETWORK', true);
        else if (code.startsWith('HTTP_')) this.fail(code === 'HTTP_401' || code === 'HTTP_403' ? 'SESSION' : 'HTTP', code !== 'HTTP_404');
        else if (code === 'SIZE_MISMATCH') this.fail('SIZE_MISMATCH', false);
        else this.fail('UNKNOWN', true);
        return false;
      }
    }
  }

  /** size == size_bytes, SHA-256 == sha256, APK identity. On any mismatch the file is deleted. */
  private async verify(info: UpdateInfo, dest: string): Promise<boolean> {
    const native = this.deps.native as UpdaterNative;
    try {
      if (native.fileSize(dest) !== info.sizeBytes) return this.reject(dest, 'SIZE_MISMATCH');
      const digest = (await native.sha256(dest)).toLowerCase();
      if (digest !== info.sha256) return this.reject(dest, 'HASH_MISMATCH');
      const identity: ApkIdentityInfo = await native.inspectApk(dest);
      const certOk = info.signingCertSha256 === null || identity.signerSha256.includes(info.signingCertSha256);
      const current = this.deps.currentVersionCode ?? 0;
      if (
        identity.packageName !== APP_PACKAGE ||
        !identity.matchesInstalled ||
        !certOk ||
        identity.versionCode !== info.versionCode ||
        identity.versionCode <= current
      ) {
        return this.reject(dest, 'IDENTITY_MISMATCH');
      }
      return true;
    } catch (error) {
      this.log('verification error', errorCodeOf(error));
      return this.reject(dest, 'IDENTITY_MISMATCH');
    }
  }

  private reject(dest: string, code: UpdateErrorCode): false {
    try {
      this.deps.native?.deleteUpdateFile(dest);
    } catch {
      // nothing more to do
    }
    this.fail(code, false);
    return false;
  }

  private fail(error: UpdateErrorCode, resumable: boolean): void {
    this.dispatch({ type: 'FAIL', error, resumable });
  }
}
