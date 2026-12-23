/** Download / verify / install state machine (pure). The controller feeds it events; the UI renders its state. */

export type UpdateErrorCode =
  | 'NETWORK'
  | 'HTTP'
  | 'SESSION'
  | 'SIZE_MISMATCH'
  | 'HASH_MISMATCH'
  | 'IDENTITY_MISMATCH'
  | 'INSTALL_FAILED'
  | 'INSTALL_ABORTED'
  | 'INSTALL_TIMEOUT'
  | 'NATIVE_UNAVAILABLE'
  | 'UNKNOWN';

export type DownloadPhase = 'idle' | 'needs_permission' | 'downloading' | 'verifying' | 'installing' | 'done' | 'failed';

export interface DownloadState {
  phase: DownloadPhase;
  downloaded: number;
  total: number;
  /** While `installing`: the system is asking the user to confirm. */
  awaitingConfirmation: boolean;
  error: UpdateErrorCode | null;
  /** A retry can continue from the partial / verified file instead of starting over. */
  resumable: boolean;
}

export const IDLE: DownloadState = {
  phase: 'idle',
  downloaded: 0,
  total: 0,
  awaitingConfirmation: false,
  error: null,
  resumable: false,
};

export type DownloadEvent =
  | { type: 'NEEDS_PERMISSION' }
  | { type: 'START'; total: number; downloaded?: number }
  | { type: 'PROGRESS'; downloaded: number; total: number }
  | { type: 'DOWNLOADED' }
  | { type: 'VERIFIED' }
  | { type: 'INSTALL_STATUS'; status: 'pending' | 'success' | 'failure' | 'aborted' }
  | { type: 'FAIL'; error: UpdateErrorCode; resumable: boolean }
  | { type: 'CANCEL' }
  | { type: 'RESET' };

/** `idle -> downloading -> verifying -> installing -> done`, or `failed` from any working phase. */
export function reduceDownload(state: DownloadState, event: DownloadEvent): DownloadState {
  switch (event.type) {
    case 'NEEDS_PERMISSION':
      return state.phase === 'idle' || state.phase === 'failed' || state.phase === 'needs_permission'
        ? { ...IDLE, phase: 'needs_permission' }
        : state;
    case 'START':
      if (state.phase !== 'idle' && state.phase !== 'failed' && state.phase !== 'needs_permission') return state;
      return { ...IDLE, phase: 'downloading', total: event.total, downloaded: event.downloaded ?? 0 };
    case 'PROGRESS':
      if (state.phase !== 'downloading') return state;
      return { ...state, downloaded: Math.min(event.downloaded, event.total), total: event.total };
    case 'DOWNLOADED':
      return state.phase === 'downloading' ? { ...state, phase: 'verifying', downloaded: state.total } : state;
    case 'VERIFIED':
      return state.phase === 'verifying' ? { ...state, phase: 'installing', awaitingConfirmation: false } : state;
    case 'INSTALL_STATUS': {
      if (state.phase !== 'installing') return state;
      switch (event.status) {
        case 'pending':
          return { ...state, awaitingConfirmation: true };
        case 'success':
          return { ...state, phase: 'done', awaitingConfirmation: false };
        case 'aborted':
          return { ...state, phase: 'failed', awaitingConfirmation: false, error: 'INSTALL_ABORTED', resumable: true };
        case 'failure':
          return { ...state, phase: 'failed', awaitingConfirmation: false, error: 'INSTALL_FAILED', resumable: true };
      }
      return state;
    }
    case 'FAIL':
      if (state.phase === 'idle' || state.phase === 'done') return state;
      return { ...state, phase: 'failed', awaitingConfirmation: false, error: event.error, resumable: event.resumable };
    case 'CANCEL':
      // The partial file is kept: the next start resumes it.
      return state.phase === 'downloading' ? { ...IDLE, total: state.total, downloaded: state.downloaded, resumable: true } : state;
    case 'RESET':
      return IDLE;
  }
}

export function isBusy(state: DownloadState): boolean {
  return state.phase === 'downloading' || state.phase === 'verifying' || state.phase === 'installing';
}
