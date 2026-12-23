import { IDLE, isBusy, reduceDownload, type DownloadEvent, type DownloadState } from '../src/update/downloadMachine';

const run = (events: DownloadEvent[], from: DownloadState = IDLE): DownloadState => events.reduce(reduceDownload, from);

describe('download state machine', () => {
  it('idle -> downloading -> verifying -> installing -> done', () => {
    let s = reduceDownload(IDLE, { type: 'START', total: 100 });
    expect(s.phase).toBe('downloading');
    s = reduceDownload(s, { type: 'PROGRESS', downloaded: 40, total: 100 });
    expect(s).toMatchObject({ phase: 'downloading', downloaded: 40, total: 100 });
    s = reduceDownload(s, { type: 'DOWNLOADED' });
    expect(s).toMatchObject({ phase: 'verifying', downloaded: 100 });
    s = reduceDownload(s, { type: 'VERIFIED' });
    expect(s.phase).toBe('installing');
    s = reduceDownload(s, { type: 'INSTALL_STATUS', status: 'pending' });
    expect(s).toMatchObject({ phase: 'installing', awaitingConfirmation: true });
    s = reduceDownload(s, { type: 'INSTALL_STATUS', status: 'success' });
    expect(s).toMatchObject({ phase: 'done', awaitingConfirmation: false });
  });

  it('cannot skip verification', () => {
    expect(reduceDownload(IDLE, { type: 'VERIFIED' })).toBe(IDLE);
    const downloading = reduceDownload(IDLE, { type: 'START', total: 10 });
    expect(reduceDownload(downloading, { type: 'VERIFIED' })).toBe(downloading);
    expect(reduceDownload(downloading, { type: 'INSTALL_STATUS', status: 'success' })).toBe(downloading);
  });

  it('progress is ignored outside downloading and capped at total', () => {
    expect(reduceDownload(IDLE, { type: 'PROGRESS', downloaded: 5, total: 10 })).toBe(IDLE);
    const s = run([{ type: 'START', total: 10 }, { type: 'PROGRESS', downloaded: 99, total: 10 }]);
    expect(s.downloaded).toBe(10);
  });

  it('failure keeps the reason and whether a retry can resume', () => {
    const s = run([{ type: 'START', total: 10 }, { type: 'FAIL', error: 'NETWORK', resumable: true }]);
    expect(s).toMatchObject({ phase: 'failed', error: 'NETWORK', resumable: true });
    expect(isBusy(s)).toBe(false);
    const again = reduceDownload(s, { type: 'START', total: 10 });
    expect(again).toMatchObject({ phase: 'downloading', error: null });
  });

  it('install aborted / failed are resumable failures', () => {
    const base = run([{ type: 'START', total: 10 }, { type: 'DOWNLOADED' }, { type: 'VERIFIED' }]);
    expect(reduceDownload(base, { type: 'INSTALL_STATUS', status: 'aborted' })).toMatchObject({ phase: 'failed', error: 'INSTALL_ABORTED', resumable: true });
    expect(reduceDownload(base, { type: 'INSTALL_STATUS', status: 'failure' })).toMatchObject({ phase: 'failed', error: 'INSTALL_FAILED', resumable: true });
  });

  it('cancel returns to idle but remembers the partial download; only while downloading', () => {
    const s = run([{ type: 'START', total: 100 }, { type: 'PROGRESS', downloaded: 30, total: 100 }, { type: 'CANCEL' }]);
    expect(s).toMatchObject({ phase: 'idle', downloaded: 30, resumable: true });
    const verifying = run([{ type: 'START', total: 10 }, { type: 'DOWNLOADED' }]);
    expect(reduceDownload(verifying, { type: 'CANCEL' })).toBe(verifying);
  });

  it('permission gate sits between idle and downloading', () => {
    const s = reduceDownload(IDLE, { type: 'NEEDS_PERMISSION' });
    expect(s.phase).toBe('needs_permission');
    expect(reduceDownload(s, { type: 'START', total: 10 }).phase).toBe('downloading');
    expect(reduceDownload(s, { type: 'RESET' })).toBe(IDLE);
  });

  it('busy phases are exactly downloading, verifying and installing', () => {
    expect(isBusy(run([{ type: 'START', total: 1 }]))).toBe(true);
    expect(isBusy(run([{ type: 'START', total: 1 }, { type: 'DOWNLOADED' }]))).toBe(true);
    expect(isBusy(IDLE)).toBe(false);
  });

  it('cannot start while busy', () => {
    const s = run([{ type: 'START', total: 10 }]);
    expect(reduceDownload(s, { type: 'START', total: 99 })).toBe(s);
  });
});
