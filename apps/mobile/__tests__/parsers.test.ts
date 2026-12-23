import { ApiError } from '../src/api/errors';
import { extractLinks, safeHttpsUrl } from '../src/data/links';
import {
  flattenEntries,
  parseActivity,
  parseProviders,
  parseReadiness,
  parseRuns,
  parseStatus,
  parseToken,
  parseTokens,
} from '../src/data/parsers';
import { apiFixture, rootFixture } from './fixturesLoader';

describe('parsers against src/m3m3/dashboard/fixture_v1.json', () => {
  it('status', () => {
    const view = parseStatus(rootFixture.status);
    expect(view.runId).toBe('fixture-dashboard-v1');
    expect(view.systemStatus).toBe('VERIFIED');
    expect(view.executionEnabled).toBe(false);
    expect(view.shadowOnly).toBe(true);
    expect(view.counts).toEqual({ marketObservations: 1284, fusedSnapshots: 620, decisions: 42, failed: 0, pending: 0 });
    // present zeros stay 0; fields the JSON does not have (run_status) are MISSING (null)
    expect(view.runState).toBeNull();
    expect(view.lastActivityAt).toBeNull();
    expect(view.components?.map((c) => c.name)).toEqual(['market', 'intake', 'runtime', 'collector', 'ledger', 'replay']);
    expect(view.components?.[5]?.lag).toBeNull();
    expect(view.frontier.finalFrozen).toBe(true);
  });

  it('status: null counts stay MISSING (never 0), counted zeros stay 0', () => {
    const view = parseStatus({
      run_id: 'r',
      counts: { market_observations: null, fused_snapshots: null, decisions: 7686, failed: 0, pending: 0 },
      counts_availability: { market_observations: 'UNAVAILABLE', fused_snapshots: 'UNAVAILABLE', decisions: 'AVAILABLE' },
    });
    expect(view.counts).toEqual({ marketObservations: null, fusedSnapshots: null, decisions: 7686, failed: 0, pending: 0 });
    // counts absent entirely: every count MISSING
    expect(parseStatus({ run_id: 'r' }).counts).toEqual({
      marketObservations: null, fusedSnapshots: null, decisions: null, failed: null, pending: null,
    });
  });

  it('tokens: the server short address is kept as sent, absent fields are MISSING', () => {
    const view = parseTokens(rootFixture.tokens);
    expect(view.tokens).toHaveLength(2);
    const [first, second] = view.tokens!;
    expect(first!.shortAddress).toBe('So11…1112'); // not re-abbreviated by the app
    expect(first!.id).toBe('So11111111111111111111111111111111111111112');
    expect(first!.decision).toBe('WATCH');
    expect(first!.risk).toBe('BLOCK');
    expect(first!.aggregateScore).toBeNull(); // JSON null -> MISSING
    expect(first!.confidence).toBe(0); // a real 0.0 is preserved
    expect(first!.symbol).toBeNull(); // key absent in the JSON
    expect(first!.componentStatuses).toBeNull();
    expect(first!.market.priceUsd).toBe(0.0042);
    expect(first!.market.holderCount).toBeNull();
    expect(second!.chain).toBe('base');
    expect(second!.market.liquidityUsd).toBeNull();
  });

  it('token detail', () => {
    const view = parseToken(rootFixture.token_details[0]);
    expect(view.evaluationId).toBe('fixture-eval-1');
    expect(view.signals.market).toEqual({ status: 'VALUE', value: 0.0042, unit: 'USD' });
    expect(view.signals.wallet).toEqual({ status: 'MISSING', value: null, unit: null });
    expect(view.outcomes?.[0]).toMatchObject({ horizonSeconds: 300, status: 'COMPLETE', targetLagSeconds: 18 });
    expect(view.outcomes?.[0]?.derived).toEqual([['price_return_ratio', '0.04']]);
    expect(view.missingRequired).toEqual(['activity', 'security']);
    expect(view.fusion).toEqual([['fusion_version', 'm3m3-fusion/v1']]);
    expect(view.provenance).toEqual([['source_versions.source:market:canonical_fused_snapshot', 'm3m3-fusion/v1']]);
    expect(view.panels).toEqual({}); // the JSON has no component_panels: nothing is invented
    expect(view.futurePanels).toContainEqual(['wallet_intelligence', 'NOT_IMPLEMENTED']);
  });

  it('providers', () => {
    const view = parseProviders(rootFixture.providers);
    expect(view.status).toBe('AVAILABLE');
    const gecko = view.providers!.find((p) => p.name === 'gecko')!;
    expect(gecko).toMatchObject({ status: 'HEALTHY', attempts: 650, successes: 640, failures: 10, rateLimits: 2, observations: 1284 });
    expect(gecko.successRatio).toBeCloseTo(640 / 650);
    expect(gecko.latencyP50Seconds).toBeNull();
    expect(view.queue).toBeNull(); // evidence_queue absent
  });

  it('readiness', () => {
    const view = parseReadiness(rootFixture.readiness);
    expect(view.verdict).toBe('NOT_READY');
    expect(view.source).toBe('reassessment'); // source_schema_version names a non-campaign schema
    expect(view.blockerCount).toBe(3);
    expect(view.blockers?.length).toBeGreaterThan(0);
    const wallet = view.coverage!.find((c) => c.component === 'wallet')!;
    expect(wallet.ratio).toBe(0);
    expect(wallet.counts).toContainEqual({ status: 'MISSING', count: 42 });
    expect(view.gaps).toBeNull(); // data_sufficiency absent -> MISSING, not []
  });
});

describe('parsers against the FixtureReadModelV1 responses (runs, activity, panels)', () => {
  it('runs', () => {
    const view = parseRuns(apiFixture.runs);
    expect(view.selectedRunId).toBe('fixture-live-v1');
    expect(view.runs.map((r) => [r.runId, r.state])).toEqual([
      ['fixture-live-v1', 'LIVE'],
      ['fixture-dashboard-v1', 'CLOSED'],
    ]);
    expect(view.runs[0]).toMatchObject({ decisionCount: 7, pendingCount: 1, failedCount: 0, readinessVerdict: 'NOT_READY' });
  });

  it('parses a lazily listed run with null counts and null provider/frontier fields', () => {
    const view = parseRuns({
      selected_run_id: 'lazy-run',
      runs: [{
        run_id: 'lazy-run', status: 'HISTORICAL', metrics_state: 'LAZY',
        decision_count: null, pending_count: null, failed_count: null,
        provider_summary: { status: null, providers: [] },
        frontier: { generation: null, lifecycle_state: null, final_frozen: false },
      }],
    });
    expect(view.runs[0]).toMatchObject({
      runId: 'lazy-run', state: 'HISTORICAL', decisionCount: null, pendingCount: null, failedCount: null,
    });
  });

  it('live and closed status carry run_status', () => {
    expect(parseStatus(apiFixture.live.status).runState).toBe('LIVE');
    expect(parseStatus(apiFixture.closed.status).runState).toBe('CLOSED');
    expect(parseStatus(apiFixture.closed.status).components?.[0]?.displayStatus).toBe('STOPPED · RUN CLOSED');
  });

  it('activity', () => {
    const view = parseActivity(apiFixture.live.activity);
    expect(view.filters).toEqual(['ALL', 'DISCOVERY', 'EVIDENCE', 'PROVIDER', 'DECISION', 'RISK', 'OUTCOME', 'SYSTEM', 'ERROR']);
    expect(view.events).toHaveLength(8);
    const decision = view.events!.find((e) => e.type === 'DECISION')!;
    expect(decision).toMatchObject({ category: 'DECISION', status: 'WATCH', component: 'decision_gate' });
    expect(decision.token).toBe('So11111111111111111111111111111111111111112');
    expect(view.events!.find((e) => e.category === 'SYSTEM')!.token).toBeNull();
    expect(new Set(view.events!.map((e) => e.id)).size).toBe(8);
  });

  it('tokens with symbol/name null stay null', () => {
    const view = parseTokens(apiFixture.live.tokens);
    expect(view.tokens![0]).toMatchObject({ symbol: 'FIX', name: 'Synthetic fixture candidate', fixtureSynthetic: true, gmgnEnriched: true });
    expect(view.tokens![1]!.symbol).toBeNull();
    expect(view.tokens![1]!.insights).toContainEqual(['holder_count', 'MISSING']);
    expect(view.tokens![0]!.componentStatuses).toMatchObject({ lineage: 'MISSING', security: 'AVAILABLE', holder: 'PARTIAL' });
  });

  it('token detail with component_panels', () => {
    const view = parseToken(apiFixture.live.token);
    expect(Object.keys(view.panels).sort()).toEqual(['activity', 'developer', 'holder', 'lineage', 'market', 'migration', 'security', 'wallet']);
    expect(view.panels.market).toMatchObject({ status: 'AVAILABLE', provider: 'fixture_market', quality: 1 });
    expect(view.panels.security).toMatchObject({ status: 'AVAILABLE', provider: 'gmgn+solana_rpc', quality: 0.8 });
    expect(view.panels.lineage!.status).toBe('MISSING');
    expect(view.panels.wallet!.score).toBeNull();
    expect(view.panels.market!.features).toContainEqual(['liquidity_usd', '68240']);
    expect(view.reasonCodes).toEqual(expect.any(Array));
  });

  it.each(['status', 'readiness', 'providers', 'activity', 'tokens'] as const)('closed run %s parses', (key) => {
    const parsers = { status: parseStatus, readiness: parseReadiness, providers: parseProviders, activity: parseActivity, tokens: parseTokens };
    expect(() => parsers[key](apiFixture.closed[key])).not.toThrow();
  });
});

describe('leniency', () => {
  it('rejects non-objects with INVALID_RESPONSE', () => {
    for (const parse of [parseRuns, parseStatus, parseReadiness, parseProviders, parseActivity, parseTokens, parseToken]) {
      for (const bad of [null, 'x', 3, [], undefined]) {
        expect(() => parse(bad)).toThrow(ApiError);
        try {
          parse(bad);
        } catch (e) {
          expect((e as ApiError).code).toBe('INVALID_RESPONSE');
        }
      }
    }
  });

  it('an empty object is all MISSING, never 0 or empty', () => {
    const status = parseStatus({});
    expect(status.counts).toEqual({ marketObservations: null, fusedSnapshots: null, decisions: null, failed: null, pending: null });
    expect(status.components).toBeNull();
    expect(status.executionEnabled).toBeNull();
    const readiness = parseReadiness({});
    expect(readiness.blockers).toBeNull();
    expect(readiness.blockerCount).toBeNull();
    expect(readiness.verdict).toBeNull();
    expect(parseProviders({}).providers).toBeNull();
    expect(parseActivity({}).events).toBeNull();
    expect(parseTokens({}).tokens).toBeNull();
    expect(parseRuns({}).runs).toEqual([]);
  });

  it('ill-typed fields become MISSING; unknown fields are ignored', () => {
    const view = parseTokens({
      surprise: { nested: true },
      tokens: [{ id: 'a', confidence: 'high', coverage: {}, reason_codes: 'x', analytical_decision: 5, future_field: 1, market: { price_usd: '0.5', liquidity_usd: 'n/a' } }],
    });
    const t = view.tokens![0]!;
    expect(t.confidence).toBeNull();
    expect(t.coverage).toBeNull();
    expect(t.reasonCodes).toBeNull();
    expect(t.decision).toBeNull();
    expect(t.market.priceUsd).toBe(0.5); // numeric strings are accepted
    expect(t.market.liquidityUsd).toBeNull();
  });

  it('keeps rows without an id out of the list, and a token detail without id is rejected', () => {
    expect(parseTokens({ tokens: [{ symbol: 'X' }, { id: 'ok' }] }).tokens!.map((t) => t.id)).toEqual(['ok']);
    expect(() => parseToken({ symbol: 'X' })).toThrow(ApiError);
  });

  it('blockers may be strings or objects', () => {
    const r = parseReadiness({ blockers: ['A', { code: 'B' }, { foo: 1 }, 7, null], blocker_count: 5 });
    expect(r.blockers).toEqual(['A', 'B', '{"foo":1}', '7']);
  });

  it('campaign readiness is flagged as progress, not a verdict', () => {
    expect(parseReadiness({ source_schema_version: 'm3m3-prospective-calibration-readiness/v1', verdict: 'NOT_READY' }).source).toBe('campaign');
    expect(parseReadiness({}).source).toBe('none');
  });

  it('flattenEntries is bounded and scalar-only', () => {
    const big: Record<string, number> = {};
    for (let i = 0; i < 200; i += 1) big[`k${i}`] = i;
    expect(flattenEntries(big).length).toBe(60);
    expect(flattenEntries({ a: { b: { c: { d: { e: 1 } } } }, l: [1, 2], z: null })).toEqual([
      ['l', '1, 2'],
      ['z', 'MISSING'],
    ]);
  });
});

describe('external links', () => {
  it('accepts only https URLs with a real host and no credentials', () => {
    expect(safeHttpsUrl('https://example.com/a?b=1')).toBe('https://example.com/a?b=1');
    for (const bad of ['http://example.com', 'javascript:alert(1)', 'intent://x', 'file:///etc/passwd', 'https://user:pw@example.com', 'https://localhost', 'https://', 'https://exa mple.com', 'example.com', null, 5]) {
      expect(safeHttpsUrl(bad)).toBeNull();
    }
  });

  it('uses only URLs the payload provides; nothing is built from handles or addresses', () => {
    const links = extractLinks({
      website_url: 'https://token.example',
      telegram_url: 'http://t.me/insecure',
      twitter_username: 'someone',
      address: 'So11111111111111111111111111111111111111112',
      chain: 'solana',
    });
    expect(links).toEqual([{ kind: 'website', url: 'https://token.example' }]);
    expect(extractLinks({ x_url: 'https://x.com/h', gmgn_url: 'https://gmgn.ai/sol/token/abc' }).map((l) => l.kind)).toEqual(['x', 'gmgn']);
  });
});
