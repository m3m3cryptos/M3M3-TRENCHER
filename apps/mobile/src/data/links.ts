import type { ExternalLink } from './model';

/** https only, a real host, no embedded credentials. Everything else is dropped. */
export function safeHttpsUrl(value: unknown): string | null {
  if (typeof value !== 'string') return null;
  const text = value.trim();
  if (text.length === 0 || text.length > 2048 || /\s/.test(text)) return null;
  const match = /^https:\/\/([^/?#]+)([/?#].*)?$/i.exec(text);
  if (!match) return null;
  const authority = match[1] as string;
  if (authority.includes('@')) return null;
  const host = authority.replace(/:\d{1,5}$/, '');
  if (!/^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$/i.test(host) || !host.includes('.')) return null;
  return text;
}

const LINK_FIELDS: [ExternalLink['kind'], readonly string[]][] = [
  ['website', ['website_url']],
  ['x', ['x_url', 'twitter_url']],
  ['telegram', ['telegram_url']],
  ['gmgn', ['gmgn_url']],
];

/**
 * External links the payload itself provides as https URLs. Nothing is constructed from handles or
 * addresses (the web builds x.com / gmgn.ai links; the app only opens what the server sent).
 */
export function extractLinks(record: Record<string, unknown>): ExternalLink[] {
  const links: ExternalLink[] = [];
  for (const [kind, fields] of LINK_FIELDS) {
    for (const field of fields) {
      const url = safeHttpsUrl(record[field]);
      if (url) {
        links.push({ kind, url });
        break;
      }
    }
  }
  return links;
}
