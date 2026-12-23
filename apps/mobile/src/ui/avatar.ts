import type { TokenName } from '../theme/tokens';

/** Up to three initials of a name ("Wrapped BTC" -> "WB"), or its first three letters for a single word. */
function nameInitials(name: string): string {
  const words = name.split(/[\s_\-./]+/).filter(Boolean);
  if (words.length > 1) return words.slice(0, 3).map((w) => Array.from(w)[0] as string).join('').toUpperCase();
  return Array.from(words[0] ?? '').slice(0, 3).join('').toUpperCase();
}

/** Text of the badge/nucleus when there is no logo: the symbol, else the first letters of the name, else "?". */
export function coreLabel(symbol: string | null, name: string | null): string {
  const s = symbol?.trim();
  if (s) return s;
  const n = name ? nameInitials(name.trim()) : '';
  return n || '?';
}

/** Single character of the small badge (the mockup's lettered tile). */
export function avatarInitial(symbol: string | null, name: string | null): string {
  const label = coreLabel(symbol, name);
  return (Array.from(label)[0] ?? '?').toUpperCase();
}

const AVATAR_TONES: readonly TokenName[] = ['cyan', 'blue', 'violet', 'green', 'amber', 'magenta'];

/** FNV-1a, 32 bit. */
function hash(text: string): number {
  let h = 0x811c9dc5;
  for (const ch of text) {
    h ^= ch.codePointAt(0) as number;
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h >>> 0;
}

/** Deterministic palette token for a token's badge (same symbol -> same colour; never red, which is reserved for status). */
export function avatarTone(symbol: string | null, name: string | null = null): TokenName {
  const seed = (symbol?.trim() || name?.trim() || '?').toUpperCase();
  return AVATAR_TONES[hash(seed) % AVATAR_TONES.length] as TokenName;
}
