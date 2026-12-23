/** Parsing/validation of the "Servidor" field (host or IP plus optional port). */

export const DEFAULT_HTTP_PORT = 8766; // default port of m3m3-mobile-api
export const DEFAULT_HTTPS_PORT = 443;

export type ServerInputError =
  | 'EMPTY'
  | 'HAS_SCHEME'
  | 'HAS_PATH_OR_CREDENTIALS'
  | 'INVALID_HOST'
  | 'INVALID_PORT';

export type ParsedServer =
  | { ok: true; host: string; port: number; baseUrl: string; display: string }
  | { ok: false; error: ServerInputError };

const HOSTNAME_LABEL = /^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/i;

function isValidIPv4(value: string): boolean {
  const parts = value.split('.');
  if (parts.length !== 4) return false;
  return parts.every((p) => /^\d{1,3}$/.test(p) && Number(p) <= 255);
}

function isValidHostname(value: string): boolean {
  if (value.length === 0 || value.length > 253) return false;
  const labels = value.split('.');
  return labels.every((label) => HOSTNAME_LABEL.test(label));
}

function isValidIPv6(value: string): boolean {
  return /^[0-9a-f:.]+$/i.test(value) && value.includes(':') && value.length <= 45;
}

export function parseServerInput(raw: string, useSsl: boolean): ParsedServer {
  const input = raw.trim();
  if (input.length === 0) return { ok: false, error: 'EMPTY' };
  if (/^[a-z][a-z0-9+.-]*:\/\//i.test(input)) return { ok: false, error: 'HAS_SCHEME' };
  if (/[\s/?#@\\]/.test(input)) return { ok: false, error: 'HAS_PATH_OR_CREDENTIALS' };

  let host: string;
  let portText: string | null = null;
  if (input.startsWith('[')) {
    const end = input.indexOf(']');
    if (end < 0) return { ok: false, error: 'INVALID_HOST' };
    host = input.slice(1, end);
    const rest = input.slice(end + 1);
    if (rest.length > 0) {
      if (!rest.startsWith(':')) return { ok: false, error: 'INVALID_HOST' };
      portText = rest.slice(1);
    }
    if (!isValidIPv6(host)) return { ok: false, error: 'INVALID_HOST' };
  } else {
    const colon = input.lastIndexOf(':');
    if (colon >= 0) {
      host = input.slice(0, colon);
      portText = input.slice(colon + 1);
    } else {
      host = input;
    }
    if (host.includes(':')) return { ok: false, error: 'INVALID_HOST' };
    const looksIPv4 = /^[\d.]+$/.test(host);
    if (looksIPv4 ? !isValidIPv4(host) : !isValidHostname(host)) return { ok: false, error: 'INVALID_HOST' };
  }

  let port: number;
  if (portText === null) {
    port = useSsl ? DEFAULT_HTTPS_PORT : DEFAULT_HTTP_PORT;
  } else {
    if (!/^\d{1,5}$/.test(portText)) return { ok: false, error: 'INVALID_PORT' };
    port = Number(portText);
    if (port < 1 || port > 65535) return { ok: false, error: 'INVALID_PORT' };
  }

  const lowerHost = host.toLowerCase();
  const authority = lowerHost.includes(':') ? `[${lowerHost}]:${port}` : `${lowerHost}:${port}`;
  return {
    ok: true,
    host: lowerHost,
    port,
    baseUrl: `${useSsl ? 'https' : 'http'}://${authority}`,
    display: authority,
  };
}

const USERNAME_RE = /^[a-z0-9][a-z0-9_.-]{0,63}$/i;

/** Mirrors the server's username rule; the server lower-cases usernames. */
export function isValidUsername(value: string): boolean {
  return USERNAME_RE.test(value.trim());
}
