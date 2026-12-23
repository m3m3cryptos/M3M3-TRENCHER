import { formatSmartTime, formatNumber, MISSING } from './format';
import type { RunView } from './model';

/**
 * Run naming helpers (pure). The runs payload carries no chain field (`logical_roots` holds server file-system
 * paths, which are not shown), so the chain is derived from the run id suffix the campaign tooling uses.
 */

export type RunChain = 'robinhood' | 'solana';

const SUFFIX = /^(.*?)-(robinhood|solana)$/i;

export interface RunIdParts {
  /** The campaign root id without any chain suffix. */
  root: string;
  chain: RunChain | null;
}

export function splitRunId(runId: string): RunIdParts {
  const match = SUFFIX.exec(runId);
  if (match && match[1] !== undefined && match[1] !== '' && match[2] !== undefined) {
    return { root: match[1], chain: match[2].toLowerCase() as RunChain };
  }
  return { root: runId, chain: null };
}

export type RunChainTag = RunChain | 'main';

/**
 * Chain tag for a run: `robinhood` / `solana` from the suffix; `main` ("principal") for an unsuffixed id that is
 * the root of at least one suffixed sibling in `allRunIds`; null for a standalone run (no tag is better than a wrong one).
 */
export function runChainTag(runId: string, allRunIds: readonly string[]): RunChainTag | null {
  const parts = splitRunId(runId);
  if (parts.chain !== null) return parts.chain;
  const hasChainSibling = allRunIds.some((other) => other !== runId && splitRunId(other).chain !== null && splitRunId(other).root === runId);
  return hasChainSibling ? 'main' : null;
}

/** "Última actividad dd/mm hh:mm:ss · N decisiones"; fragments the payload does not carry are omitted. Null when empty. */
export function runSummaryLine(
  run: Pick<RunView, 'lastActivityAt' | 'decisionCount'>,
  labels: { lastActivity: string; decisions: string },
  now: number = Date.now(),
): string | null {
  const parts: string[] = [];
  const when = run.lastActivityAt === null ? MISSING : formatSmartTime(run.lastActivityAt, now);
  if (when !== MISSING) parts.push(`${labels.lastActivity} ${when}`);
  const count = formatNumber(run.decisionCount);
  if (run.decisionCount !== null && count !== MISSING) parts.push(`${count} ${labels.decisions}`);
  return parts.length === 0 ? null : parts.join(' · ');
}
