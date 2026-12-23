import { ApiError } from '../src/api/errors';
import type { RunsView, RunView } from '../src/data/model';
import { RunStore } from '../src/data/runStore';

function run(runId: string, state: RunView['state'] = 'CLOSED'): RunView {
  return {
    runId, state, createdAt: null, lastActivityAt: null, decisionCount: null, pendingCount: null,
    failedCount: null, readinessVerdict: null, replayStatus: null, ledgerStatus: null,
  };
}
const index = (preferred: string | null, ...runs: RunView[]): RunsView => ({ selectedRunId: preferred, runs });

function deferred<T>(): { promise: Promise<T>; resolve: (v: T) => void; reject: (e: unknown) => void } {
  let resolve!: (v: T) => void;
  let reject!: (e: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

describe('RunStore: run selection', () => {
  it('defaults to the server preferred run and follows it until the user chooses', () => {
    const store = new RunStore();
    expect(store.getSnapshot().selectedRunId).toBeNull();
    store.applyRuns(index('live', run('live', 'LIVE'), run('old')));
    expect(store.getSnapshot()).toMatchObject({ selectedRunId: 'live', userSelected: false, runState: 'LIVE', serverPreferredRunId: 'live' });
    // the server's preference moves and the user has not chosen: follow it
    expect(store.applyRuns(index('old', run('live', 'CLOSED'), run('old', 'LIVE')))).toBe(true);
    expect(store.getSnapshot().selectedRunId).toBe('old');
  });

  it("keeps the user's choice while it exists and falls back when it disappears", () => {
    const store = new RunStore();
    store.applyRuns(index('live', run('live', 'LIVE'), run('old')));
    expect(store.select('old')).toBe(true);
    expect(store.getSnapshot()).toMatchObject({ selectedRunId: 'old', userSelected: true, runState: 'CLOSED' });
    expect(store.applyRuns(index('live', run('live', 'LIVE'), run('old')))).toBe(false);
    expect(store.getSnapshot().selectedRunId).toBe('old');
    expect(store.applyRuns(index('live', run('live', 'LIVE')))).toBe(true);
    expect(store.getSnapshot()).toMatchObject({ selectedRunId: 'live', userSelected: false });
  });

  it('ignores unknown run ids and handles an empty index', () => {
    const store = new RunStore();
    store.applyRuns(index('a', run('a')));
    expect(store.select('zzz')).toBe(false);
    expect(store.getSnapshot().selectedRunId).toBe('a');
    store.applyRuns(index(null));
    expect(store.getSnapshot()).toMatchObject({ selectedRunId: null, runState: null, runsLoaded: true });
    expect(store.ticket()).toBeNull();
  });

  it('an unknown selected run is reported as UNKNOWN', () => {
    const store = new RunStore();
    store.applyRuns(index('a', run('a', 'UNKNOWN')));
    expect(store.getSnapshot().runState).toBe('UNKNOWN');
  });
});

describe('RunStore: switching aborts in-flight requests and clears derived state', () => {
  it('aborts the signal of every pending request, bumps the epoch and drops the cache', async () => {
    const store = new RunStore();
    store.applyRuns(index('a', run('a', 'LIVE'), run('b')));

    await store.load('status', async () => 'status-a');
    expect(store.getEntry('status')?.data).toBe('status-a');
    const epoch = store.getSnapshot().epoch;

    const pending = deferred<string>();
    let seenSignal: AbortSignal | null = null;
    const inFlight = store.load('tokens', (ticket) => {
      seenSignal = ticket.signal;
      expect(ticket.runId).toBe('a');
      return pending.promise;
    });
    await Promise.resolve();
    await Promise.resolve();
    expect(seenSignal).not.toBeNull();
    expect(seenSignal!.aborted).toBe(false);

    store.select('b');

    expect(seenSignal!.aborted).toBe(true); // the previous controller was aborted
    expect(store.getSnapshot().epoch).toBe(epoch + 1);
    expect(store.getEntry('status')).toBeUndefined(); // derived state cleared
    expect(store.ticket()!.signal.aborted).toBe(false); // new requests get a fresh controller
    expect(store.ticket()!.runId).toBe('b');

    // the late answer of run "a" must not be stored under run "b"
    pending.resolve('tokens-a');
    await inFlight;
    expect(store.getEntry('tokens')).toBeUndefined();
  });

  it('a late failure of the previous run is not recorded either', async () => {
    const store = new RunStore();
    store.applyRuns(index('a', run('a'), run('b')));
    const pending = deferred<string>();
    const inFlight = store.load('x', () => pending.promise);
    store.select('b');
    pending.reject(new ApiError('NETWORK'));
    await inFlight;
    expect(store.getEntry('x')).toBeUndefined();
  });

  it('selecting the same run does not abort or clear anything', async () => {
    const store = new RunStore();
    store.applyRuns(index('a', run('a')));
    await store.load('k', async () => 1);
    const signal = store.ticket()!.signal;
    store.select('a');
    expect(signal.aborted).toBe(false);
    expect(store.getEntry('k')?.data).toBe(1);
  });

  it('reset (logout) aborts and forgets everything', async () => {
    const store = new RunStore();
    store.applyRuns(index('a', run('a')));
    await store.load('k', async () => 1);
    const signal = store.ticket()!.signal;
    store.reset();
    expect(signal.aborted).toBe(true);
    expect(store.getEntry('k')).toBeUndefined();
    expect(store.getSnapshot()).toMatchObject({ selectedRunId: null, runs: [], runsLoaded: false });
  });

  it('notifies subscribers on every change', async () => {
    const store = new RunStore();
    const listener = jest.fn();
    const off = store.subscribe(listener);
    store.applyRuns(index('a', run('a'), run('b')));
    store.select('b');
    expect(listener).toHaveBeenCalledTimes(2);
    off();
    store.select('a');
    expect(listener).toHaveBeenCalledTimes(2);
  });
});

describe('RunStore: cache behaviour', () => {
  it('keeps the last data and records the error when a refresh fails', async () => {
    let now = 1_000;
    const store = new RunStore({ now: () => now });
    store.applyRuns(index('a', run('a', 'LIVE')));
    await store.load('k', async () => 'v1');
    expect(store.getEntry('k')).toMatchObject({ data: 'v1', fetchedAt: 1_000, error: null });
    now = 2_000;
    await store.load('k', async () => {
      throw new ApiError('TIMEOUT');
    });
    expect(store.getEntry('k')).toMatchObject({ data: 'v1', fetchedAt: 1_000, error: 'TIMEOUT', errorAt: 2_000 });
    now = 3_000;
    await store.load('k', async () => 'v2');
    expect(store.getEntry('k')).toMatchObject({ data: 'v2', fetchedAt: 3_000, error: null });
  });

  it('a first failure leaves no data, only the error', async () => {
    const store = new RunStore();
    store.applyRuns(index('a', run('a')));
    await store.load('k', async () => {
      throw new ApiError('RUN_NOT_FOUND');
    });
    expect(store.getEntry('k')).toMatchObject({ data: null, fetchedAt: null, error: 'RUN_NOT_FOUND' });
  });

  it('does not store ABORTED results', async () => {
    const store = new RunStore();
    store.applyRuns(index('a', run('a')));
    await store.load('k', async () => {
      throw new ApiError('ABORTED');
    });
    expect(store.getEntry('k')).toBeUndefined();
  });

  it('shares one request among concurrent loads of the same key', async () => {
    const store = new RunStore();
    store.applyRuns(index('a', run('a')));
    const fetcher = jest.fn(async () => 'v');
    await Promise.all([store.load('k', fetcher), store.load('k', fetcher), store.load('k', fetcher)]);
    expect(fetcher).toHaveBeenCalledTimes(1);
    await store.load('k', fetcher);
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it('does nothing without a selected run', async () => {
    const store = new RunStore();
    const fetcher = jest.fn(async () => 'v');
    await store.load('k', fetcher);
    expect(fetcher).not.toHaveBeenCalled();
  });

  it('a synchronous throw in the fetcher is recorded, not leaked', async () => {
    const store = new RunStore();
    store.applyRuns(index('a', run('a')));
    await store.load('k', () => {
      throw new ApiError('BUSY');
    });
    expect(store.getEntry('k')?.error).toBe('BUSY');
  });
});

describe('RunStore: run index loading', () => {
  it('applies the parsed index and keeps the previous list on failure', async () => {
    const store = new RunStore();
    await store.loadRuns(async () => index('a', run('a')));
    expect(store.getSnapshot()).toMatchObject({ selectedRunId: 'a', runsLoaded: true, runsError: null });
    await store.loadRuns(async () => {
      throw new ApiError('NETWORK');
    });
    expect(store.getSnapshot()).toMatchObject({ selectedRunId: 'a', runsError: 'NETWORK' });
    expect(store.getSnapshot().runs).toHaveLength(1);
  });

  it('a run index that arrives after reset is ignored', async () => {
    const store = new RunStore();
    const pending = deferred<RunsView>();
    const inFlight = store.loadRuns(() => pending.promise);
    store.reset();
    pending.resolve(index('a', run('a')));
    await inFlight;
    expect(store.getSnapshot().selectedRunId).toBeNull();
  });
});
