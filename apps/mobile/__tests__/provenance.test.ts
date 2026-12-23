import { groupProvenance, looksLikeHash, provenanceGroupOf, shortName } from '../src/data/provenance';

const HASH = 'a'.repeat(64);

describe('provenance grouping', () => {
  it('classifies keys by prefix', () => {
    expect(provenanceGroupOf('adapter_versions.adapter:holder')).toBe('adapters');
    expect(provenanceGroupOf('source_versions.source:activity:canonical_fused_activity_metrics')).toBe('sources');
    expect(provenanceGroupOf('risk_context.status')).toBe('riskContext');
    expect(provenanceGroupOf('fusion_policy_version')).toBe('policies');
    expect(provenanceGroupOf('fusion_policy_digest')).toBe('policies');
    expect(provenanceGroupOf('something_else')).toBe('other');
  });

  it('short name is the segment after the last ":" or "."', () => {
    expect(shortName('adapter_versions.adapter:holder')).toBe('holder');
    expect(shortName('source_versions.source:activity:canonical_fused_activity_metrics')).toBe('canonical_fused_activity_metrics');
    expect(shortName('fusion_policy_version')).toBe('fusion_policy_version');
    expect(shortName('risk_context.context_id')).toBe('context_id');
  });

  it('groups in a fixed order and keeps the full key', () => {
    const groups = groupProvenance([
      ['source_versions.source:market:snap', 'm3m3-fusion/v1'],
      ['zzz', '1'],
      ['adapter_versions.adapter:holder', 'v2'],
      ['decision_policy_version', 'p1'],
      ['risk_context.status', 'INCOMPLETE_RISK_CONTEXT'],
    ]);
    expect(groups.map((g) => g.id)).toEqual(['adapters', 'policies', 'sources', 'riskContext', 'other']);
    expect(groups[0]?.items[0]).toEqual({ fullKey: 'adapter_versions.adapter:holder', label: 'holder', value: 'v2', isHash: false });
  });

  it('skips empty groups and disambiguates duplicate short names', () => {
    const groups = groupProvenance([
      ['source_versions.source:market:x', '1'],
      ['source_versions.source:activity:x', '2'],
    ]);
    expect(groups).toHaveLength(1);
    expect(groups[0]?.items.map((i) => i.label)).toEqual(['market:x', 'activity:x']);
  });

  it('flags hashes', () => {
    expect(looksLikeHash(HASH)).toBe(true);
    expect(looksLikeHash(`sha256:${HASH}`)).toBe(true);
    expect(looksLikeHash('m3m3-fusion/v1')).toBe(false);
    expect(looksLikeHash('abcdef')).toBe(false);
    expect(groupProvenance([['fusion_policy_digest', HASH]])[0]?.items[0]?.isHash).toBe(true);
  });
});
