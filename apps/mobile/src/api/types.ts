/** Wire types of the M3M3 mobile API v1 (docs/architecture/MOBILE_API_V1.md). */

export const EXPECTED_SERVER_NAME = 'M3M3 Trencher';
export const EXPECTED_API_VERSION = 'v1';

export type CapabilityState = 'READ_ONLY' | 'UNAVAILABLE' | 'DISABLED';

export interface Capabilities {
  server: string;
  api_version: string;
  instance_id: string;
  tls: boolean;
  capabilities: Record<string, CapabilityState | string>;
  auth: { type: string };
}

export interface TokenPair {
  access_token: string;
  access_expires_in: number;
  refresh_token: string;
  refresh_expires_in: number;
  token_type: string;
}

/** Route paths. Anything not listed here is never requested. */
export const ROUTES = {
  capabilities: '/api/v1/capabilities',
  login: '/api/v1/auth/login',
  refresh: '/api/v1/auth/refresh',
  logout: '/api/v1/auth/logout',
  /** The only non-auth write: add/remove a public Solana address shown in the Wallet tab (never keys or funds). */
  walletWatchlist: '/api/v1/wallet/watchlist',
} as const;

/** Authenticated, read-only data routes (GET). All but `runs` take `run_id`; `activity` and `tokens` take `limit`. */
export const DATA_ROUTES = {
  runs: '/api/v1/runs',
  status: '/api/v1/status',
  readiness: '/api/v1/readiness',
  providers: '/api/v1/providers',
  activity: '/api/v1/activity',
  tokens: '/api/v1/tokens',
  // V1 provenance campaigns only (404 V1_ONLY for other runs). Solana scope; all GET.
  admissions: '/api/v1/admissions',
  candidateRegister: '/api/v1/candidate-register',
  outcomeReference: '/api/v1/outcome-reference',
  cycleProfile: '/api/v1/cycle-profile',
  admissionProfile: '/api/v1/admission-profile',
  referenceCoverage: '/api/v1/reference-coverage',
  replayEvidence: '/api/v1/replay-evidence',
  wallet: '/api/v1/wallet',
} as const;

export function tokenRoute(tokenId: string): string {
  return `/api/v1/tokens/${encodeURIComponent(tokenId)}`;
}

/** Server-side limits (docs/architecture/MOBILE_API_V1.md): activity 200 default / 500 max, tokens 50 / 200. */
export const LIMITS = {
  activity: { default: 200, max: 500 },
  tokens: { default: 50, max: 200 },
  admissions: { default: 20, max: 100 },
} as const;

/** Largest `offset` the server accepts for `admissions`. */
export const MAX_ADMISSION_OFFSET = 10_000;

/** `state` values of `admissions` (`curve` is the server's alias of `launch_curve`). */
export const ADMISSION_STATES = ['launch_curve', 'dex', 'unknown'] as const;
export type AdmissionState = (typeof ADMISSION_STATES)[number];

/** The only paths that may be the target of a POST: the three auth calls and the Wallet watchlist. */
export const AUTH_POST_PATHS: readonly string[] = [ROUTES.login, ROUTES.refresh, ROUTES.logout];
export const POST_PATHS: readonly string[] = [...AUTH_POST_PATHS, ROUTES.walletWatchlist];

export function isCapabilities(value: unknown): value is Capabilities {
  if (typeof value !== 'object' || value === null) return false;
  const v = value as Record<string, unknown>;
  return (
    typeof v.server === 'string' &&
    typeof v.api_version === 'string' &&
    typeof v.instance_id === 'string' &&
    v.instance_id.length > 0 &&
    typeof v.tls === 'boolean' &&
    typeof v.capabilities === 'object' &&
    v.capabilities !== null
  );
}

export function isTokenPair(value: unknown): value is TokenPair {
  if (typeof value !== 'object' || value === null) return false;
  const v = value as Record<string, unknown>;
  return (
    typeof v.access_token === 'string' &&
    v.access_token.length > 0 &&
    typeof v.refresh_token === 'string' &&
    v.refresh_token.length > 0
  );
}

// ---- data payloads (wire shapes) --------------------------------------------------------------
// These mirror src/m3m3/dashboard/read_model_v1.py (served unchanged by the mobile API apart from
// path redaction). Every field is optional and nullable on purpose: the parsers in src/data/parsers.ts
// treat a missing or ill-typed field as MISSING, never as 0, and ignore unknown fields.

export type Json = string | number | boolean | null | Json[] | { [key: string]: Json };

export interface WireEnvelope {
  schema_version?: string;
  run_id?: string | null;
  status?: string | null;
}

export interface WireRun {
  run_id?: string;
  status?: string; // LIVE | CLOSED | HISTORICAL | UNKNOWN
  created_at?: string | null;
  last_activity_at?: string | null;
  classification_reasons?: string[];
  decision_count?: number | null;
  pending_count?: number | null;
  failed_count?: number | null;
  replay_status?: string;
  ledger_status?: string;
  readiness_verdict?: string;
}

export interface WireRuns extends WireEnvelope {
  selected_run_id?: string | null;
  runs?: WireRun[];
}

export interface WireComponentHealth {
  name?: string;
  status?: string;
  display_status?: string;
  last_update?: string | null;
  failures?: number | null;
  lag?: number | null;
}

export interface WireStatus extends WireEnvelope {
  run_status?: string;
  run_created_at?: string | null;
  run_last_activity_at?: string | null;
  system_status?: string;
  runtime_state?: string;
  execution_enabled?: boolean;
  shadow_only?: boolean;
  /** null = source unavailable (see counts_availability); 0 = counted zero. */
  counts?: {
    market_observations?: number | null;
    fused_snapshots?: number | null;
    decisions?: number | null;
    failed?: number | null;
    pending?: number | null;
  };
  counts_availability?: Record<string, 'AVAILABLE' | 'UNAVAILABLE'>;
  frontier?: { generation?: number | null; lifecycle_state?: string; final_frozen?: boolean };
  ledger_status?: string;
  replay_status?: string;
  readiness_verdict?: string | null;
  blocker_count?: number;
  provider_status?: string | null;
  components?: WireComponentHealth[];
}

export interface WireReadiness extends WireEnvelope {
  source_schema_version?: string | null;
  verdict?: string;
  blockers?: unknown[];
  blocker_count?: number;
  feature?: { coverage?: Record<string, Record<string, unknown>> };
  data_sufficiency?: {
    criterion?: string;
    current?: number;
    target?: number;
    direction?: string;
    gap?: number;
    met?: boolean;
  }[];
  last_reassessment?: string | null;
  report_digest?: string | null;
}

export interface WireProvider {
  provider_name?: string;
  status?: string;
  attempts?: number;
  requests?: number;
  successes?: number;
  failures?: number;
  rate_limits?: number;
  consecutive_failures?: number;
  observations?: number;
  last_success_at_utc?: string | null;
  updated_at_utc?: string | null;
  latency_p50_seconds?: number | null;
  latency_p95_seconds?: number | null;
  enabled?: boolean;
}

export interface WireProviders extends WireEnvelope {
  providers?: WireProvider[];
  evidence_queue?: { pending?: number; acquisition_attempts?: number };
}

export interface WireEvent {
  event_id?: string;
  run_id?: string;
  timestamp?: string;
  type?: string;
  category?: string;
  component?: string | null;
  token?: string | null;
  status?: string | null;
  reason_codes?: string[];
  source?: string | null;
}

export interface WireActivity extends WireEnvelope {
  count?: number;
  filters?: string[];
  events?: WireEvent[];
}

export interface WireComponentPanel {
  status?: string;
  evidence_status?: string | null;
  score?: number | null;
  confidence?: number | null;
  quality?: number | null;
  coverage?: number | null;
  provider?: string | string[] | null;
  source?: string | string[] | null;
  observed_at?: string | null;
  source_cutoff?: string | null;
  last_update?: string | null;
  freshness?: string | null;
  why?: string[];
  reason_codes?: string[];
  feature_values?: Record<string, Json>;
}

export interface WireToken {
  id?: string;
  token?: string; // shortened address chosen by the server (display as-is)
  address?: string;
  chain?: string;
  network?: string;
  symbol?: string | null;
  name?: string | null;
  timestamp?: string | null;
  pool_created_at?: string | null;
  dex?: string | null;
  logo_url?: string | null;
  website_url?: string | null;
  telegram_url?: string | null;
  twitter_username?: string | null;
  market?: Record<string, number | null>;
  aggregate_score?: number | null;
  confidence?: number | null;
  probability?: number | null;
  probability_kind?: string;
  coverage?: number | null;
  analytical_decision?: string;
  risk_verdict?: string;
  reason_codes?: string[];
  provider?: string[];
  freshness?: string | null;
  availability?: string;
  component_statuses?: Record<string, string>;
  evidence?: Record<string, WireComponentPanel>;
  insights?: Record<string, number | string | null>;
  gmgn_enriched?: boolean;
  fixture_synthetic?: boolean;
}

export interface WireTokens extends WireEnvelope {
  count?: number;
  tokens?: WireToken[];
}

export interface WireTokenDetail extends WireToken {
  evaluation_id?: string | null;
  ledger_entry_id?: string | null;
  signal_components?: Record<string, { status?: string; value?: number | null; unit?: string | null }>;
  component_panels?: Record<string, WireComponentPanel>;
  fusion?: Record<string, Json>;
  provenance?: Record<string, Json>;
  outcomes?: {
    horizon_seconds?: number;
    status?: string;
    reason_codes?: string[];
    derived?: Record<string, Json>;
    target_lag_seconds?: number | null;
  }[];
  readiness?: { missing_required?: string[]; optional_missing?: string[] };
  future_panels?: Record<string, string>;
}
