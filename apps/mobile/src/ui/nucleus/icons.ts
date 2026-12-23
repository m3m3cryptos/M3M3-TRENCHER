import { Activity, ChartNoAxesCombined, CodeXml, GitBranch, Shield, Shuffle, Users, Wallet, type LucideIcon } from 'lucide-react-native';

import type { SignalKey } from './signals';

/** Lucide icons (ISC licence, see README) of the eight signals. */
export const SIGNAL_ICONS: Record<SignalKey, LucideIcon> = {
  market: ChartNoAxesCombined,
  activity: Activity,
  holder: Users,
  wallet: Wallet,
  developer: CodeXml,
  lineage: GitBranch,
  migration: Shuffle,
  security: Shield,
};
