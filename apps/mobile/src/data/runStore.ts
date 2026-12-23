import type { ApiErrorCode } from '../api/errors';
import { isApiError } from '../api/errors';
import type { RunsView, RunView } from './model';
import type { RunState } from './status';

/**
 * Run context + in-memory cache, as a framework-free store (React reads it through useSyncExternalStore).
 *
 *  - There is one selected run. The server's preferred run is the default until the user picks one.
 *  - Every request carries the selected run id. Changing the run aborts every in-flight request (one shared
 *    AbortController per run epoch), clears all derived state and bumps the epoch, so a late response of the
 *    previous run can never be stored.
 *  - The cache lives in memory only. A failed refresh keeps the last data and records the error, so the UI can
 *    mark it STALE/OFFLINE; it is never replaced by empty data.
 */

export interface CacheEntry {
  data: unknown;
  /** Epoch ms of the last success; null if there never was one. */
  fetchedAt: number | null;
  /** Code of the most recent failure, cleared by the next success. */
  error: ApiErrorCode | null;
  errorAt: number | null;
}

export interface Ticket {
  runId: string;
  epoch: number;
  signal: AbortSignal;
}

export interface StoreSnapshot {
  /** Changes on every mutation (cache writes included). */
  version: number;
  epoch: number;
  selectedRunId: string | null;
  /** True once the user picked a run; false while following the server's preference. */
  userSelected: boolean;
  runs: RunView[];
  runsLoaded: boolean;
  runsError: ApiErrorCode | null;
  runsFetchedAt: number | null;
  serverPreferredRunId: string | null;
  runState: RunState | null;
}

export interface StoreDeps {
  now?: () => number;
  createAbortController?: () => AbortController;
}

export function errorCodeOf(error: unknown): ApiErrorCode {
  return isApiError(error) ? error.code : 'UNKNOWN';
}

export class RunStore {
  private readonly now: () => number;
  private readonly makeController: () => AbortController;

  private selected: string | null = null;
  private userSelected = false;
  private runs: RunView[] = [];
  private runsLoaded = false;
  private runsError: ApiErrorCode | null = null;
  private runsFetchedAt: number | null = null;
  private preferred: string | null = null;
  private epoch = 0;
  private version = 0;
  private controller: AbortController;
  private runsController: AbortController;
  private cache = new Map<string, CacheEntry>();
  private inflight = new Map<string, Promise<void>>();
  private runsInflight: Promise<void> | null = null;
  private listeners = new Set<() => void>();
  private snapshot: StoreSnapshot;

  constructor(deps: StoreDeps = {}) {
    this.now = deps.now ?? (() => Date.now());
    this.makeController = deps.createAbortController ?? (() => new AbortController());
    this.controller = this.makeController();
    this.runsController = this.makeController();
    this.snapshot = this.build();
  }

  // ---- observable ---------------------------------------------------------------------------

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  getSnapshot = (): StoreSnapshot => this.snapshot;

  private build(): StoreSnapshot {
    const record = this.runs.find((r) => r.runId === this.selected);
    return {
      version: this.version,
      epoch: this.epoch,
      selectedRunId: this.selected,
      userSelected: this.userSelected,
      runs: this.runs,
      runsLoaded: this.runsLoaded,
      runsError: this.runsError,
      runsFetchedAt: this.runsFetchedAt,
      serverPreferredRunId: this.preferred,
      runState: this.selected === null ? null : (record?.state ?? 'UNKNOWN'),
    };
  }

  private commit(): void {
    this.version += 1;
    this.snapshot = this.build();
    for (const listener of [...this.listeners]) listener();
  }

  // ---- run selection ------------------------------------------------------------------------

  /** Drops every in-flight request and all cached data; later responses of the old epoch are ignored. */
  private invalidate(): void {
    this.controller.abort();
    this.controller = this.makeController();
    this.epoch += 1;
    this.cache = new Map();
    this.inflight = new Map();
  }

  /** The user picks a run. Unknown ids and the current run are ignored. */
  select(runId: string): boolean {
    if (!this.runs.some((r) => r.runId === runId)) return false;
    this.userSelected = true;
    if (runId === this.selected) {
      this.commit();
      return false;
    }
    this.selected = runId;
    this.invalidate();
    this.commit();
    return true;
  }

  /**
   * Applies a fresh run index. Keeps the user's choice while it still exists; otherwise (or while nothing
   * was chosen) follows the server's preferred run. Returns true if the selected run changed.
   */
  applyRuns(view: RunsView): boolean {
    this.runs = view.runs;
    this.runsLoaded = true;
    this.runsError = null;
    this.runsFetchedAt = this.now();
    this.preferred = view.selectedRunId;
    const exists = (id: string | null): boolean => id !== null && view.runs.some((r) => r.runId === id);
    let target = this.selected;
    if (!exists(target)) {
      this.userSelected = false;
      target = null;
    }
    if (!this.userSelected) target = view.selectedRunId ?? null;
    const changed = target !== this.selected;
    if (changed) {
      this.selected = target;
      this.invalidate();
    }
    this.commit();
    return changed;
  }

  /** Logout / instance change: forget everything. */
  reset(): void {
    this.runsController.abort();
    this.runsController = this.makeController();
    this.runsInflight = null;
    this.selected = null;
    this.userSelected = false;
    this.runs = [];
    this.runsLoaded = false;
    this.runsError = null;
    this.runsFetchedAt = null;
    this.preferred = null;
    this.invalidate();
    this.commit();
  }

  // ---- cache --------------------------------------------------------------------------------

  getEntry(key: string): CacheEntry | undefined {
    return this.cache.get(key);
  }

  /** Ticket for a request of the current run, or null when no run is selected. */
  ticket(): Ticket | null {
    return this.selected === null ? null : { runId: this.selected, epoch: this.epoch, signal: this.controller.signal };
  }

  isCurrent(ticket: Ticket): boolean {
    return ticket.epoch === this.epoch && ticket.runId === this.selected;
  }

  /**
   * Runs `fetcher` for the selected run and stores the result under `key`. Concurrent calls with the same
   * key share one request. A result or error that arrives after a run switch is dropped.
   */
  load<T>(key: string, fetcher: (ticket: Ticket) => Promise<T>): Promise<void> {
    const ticket = this.ticket();
    if (ticket === null) return Promise.resolve();
    const existing = this.inflight.get(key);
    if (existing) return existing;
    const inflight = this.inflight;
    let promise: Promise<void> | null = null;
    promise = (async (): Promise<void> => {
      await Promise.resolve(); // `promise` must be assigned before any path reaches `finally`
      try {
        const data = await fetcher(ticket);
        if (!this.isCurrent(ticket)) return;
        this.cache.set(key, { data, fetchedAt: this.now(), error: null, errorAt: null });
        this.commit();
      } catch (error) {
        if (!this.isCurrent(ticket)) return;
        const code = errorCodeOf(error);
        if (code === 'ABORTED') return;
        const previous = this.cache.get(key);
        this.cache.set(key, {
          data: previous?.data ?? null,
          fetchedAt: previous?.fetchedAt ?? null,
          error: code,
          errorAt: this.now(),
        });
        this.commit();
      } finally {
        if (inflight.get(key) === promise) inflight.delete(key);
      }
    })();
    inflight.set(key, promise);
    return promise;
  }

  /** Loads the run index (not run-scoped). Failures keep the previous list. */
  loadRuns(fetcher: (signal: AbortSignal) => Promise<RunsView>): Promise<void> {
    if (this.runsInflight) return this.runsInflight;
    const controller = this.runsController;
    let promise: Promise<void> | null = null;
    promise = (async (): Promise<void> => {
      await Promise.resolve();
      try {
        const view = await fetcher(controller.signal);
        if (controller !== this.runsController) return;
        this.applyRuns(view);
      } catch (error) {
        if (controller !== this.runsController) return;
        const code = errorCodeOf(error);
        if (code === 'ABORTED') return;
        this.runsError = code;
        this.commit();
      } finally {
        if (this.runsInflight === promise) this.runsInflight = null;
      }
    })();
    this.runsInflight = promise;
    return promise;
  }
}
