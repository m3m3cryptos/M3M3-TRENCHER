/** Hosts the dashboard backend already allow-lists for token logos (`TOKEN_LOGO_HOSTS` in read_model_v1.py). Enforced here too. */
export const LOGO_HOSTS: readonly string[] = ['gmgn.ai', 'assets.geckoterminal.com', 'coin-images.coingecko.com'];

/**
 * Returns the URL when it is a plain https URL on an allow-listed host (exact match, no userinfo, no port other than
 * 443, no whitespace or control characters, at most 2048 characters); otherwise null. No other image host is ever loaded.
 */
export function allowedLogoUrl(value: unknown): string | null {
  if (typeof value !== 'string') return null;
  const url = value.trim();
  if (url.length === 0 || url.length > 2048) return null;
  if (/[\s\u0000-\u001f\u007f\\]/.test(url)) return null;
  const m = /^https:\/\/([^/?#]+)([/?#].*)?$/i.exec(url);
  if (!m) return null;
  const authority = (m[1] as string).toLowerCase();
  if (authority.includes('@')) return null;
  const host = authority.endsWith(':443') ? authority.slice(0, -4) : authority;
  return LOGO_HOSTS.includes(host) ? url : null;
}

/** The URL to fetch: only when the user allows logos and the URL passes the allow-list. */
export function logoToLoad(url: unknown, enabled: boolean): string | null {
  return enabled ? allowedLogoUrl(url) : null;
}
