import { Activity, ChartNoAxesCombined, CircleDashed, CodeXml, GitBranch, Shield, Shuffle, Users, Wallet, type LucideIcon } from 'lucide-react-native';

import type { SignalKey } from './signals';

/** Lucide icons (ISC licence, see README) of the eight signals. */
export const SIGNAL_ICONS: Readonly<Record<string, LucideIcon>> = {
  market: ChartNoAxesCombined,
  activity: Activity,
  holder: Users,
  wallet: Wallet,
  developer: CodeXml,
  lineage: GitBranch,
  migration: Shuffle,
  security: Shield,
};

/** Icon of a component; a component the app does not know gets a neutral dashed circle. */
export function iconOfSignal(key: SignalKey): LucideIcon {
  return SIGNAL_ICONS[key] ?? CircleDashed;
}
