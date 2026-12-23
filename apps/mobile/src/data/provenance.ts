/** Grouping of the flattened provenance entries of a token (pure). */

export type ProvenanceGroupId = 'adapters' | 'policies' | 'sources' | 'riskContext' | 'other';

export const PROVENANCE_GROUP_ORDER: readonly ProvenanceGroupId[] = ['adapters', 'policies', 'sources', 'riskContext', 'other'];

export interface ProvenanceItem {
  /** Full key as the payload sends it (shown on long-press / read by accessibility hint). */
  fullKey: string;
  /** Short display name (after the last `:` or `.`; two segments when needed to stay unique in the group). */
  label: string;
  value: string;
  isHash: boolean;
}

export interface ProvenanceGroup {
  id: ProvenanceGroupId;
  items: ProvenanceItem[];
}

export function provenanceGroupOf(key: string): ProvenanceGroupId {
  if (key.startsWith('adapter_versions.') || key.startsWith('adapter_versions:')) return 'adapters';
  if (key.startsWith('source_versions.') || key.startsWith('source_versions:')) return 'sources';
  if (key.startsWith('risk_context.') || key.startsWith('risk_context:')) return 'riskContext';
  if (/(^|[._])policy(_|$|\.)/.test(key) || /_policy_(version|digest)$/.test(key)) return 'policies';
  return 'other';
}

/** Last `n` segments of `key`, split on `:` and `.`. */
export function shortName(key: string, segments = 1): string {
  const parts = key.split(/[:.]/).filter((p) => p !== '');
  if (parts.length === 0) return key;
  return parts.slice(-segments).join(':');
}

/** 32+ hex characters, optionally prefixed with an algorithm (`sha256:`). */
export function looksLikeHash(value: string): boolean {
  return /^(?:[a-z0-9]{3,8}:)?[0-9a-f]{32,}$/i.test(value.trim());
}

export function groupProvenance(entries: readonly (readonly [string, string])[]): ProvenanceGroup[] {
  const buckets = new Map<ProvenanceGroupId, [string, string][]>();
  for (const [key, value] of entries) {
    const id = provenanceGroupOf(key);
    const list = buckets.get(id) ?? [];
    list.push([key, value]);
    buckets.set(id, list);
  }
  const groups: ProvenanceGroup[] = [];
  for (const id of PROVENANCE_GROUP_ORDER) {
    const list = buckets.get(id);
    if (!list || list.length === 0) continue;
    const counts = new Map<string, number>();
    for (const [key] of list) counts.set(shortName(key), (counts.get(shortName(key)) ?? 0) + 1);
    groups.push({
      id,
      items: list.map(([key, value]) => ({
        fullKey: key,
        label: (counts.get(shortName(key)) ?? 0) > 1 ? shortName(key, 2) : shortName(key),
        value,
        isHash: looksLikeHash(value),
      })),
    });
  }
  return groups;
}
