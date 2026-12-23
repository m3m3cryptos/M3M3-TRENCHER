import { allowedLogoUrl, logoToLoad } from '../src/data/logo';
import { parseToken, parseTokens } from '../src/data/parsers';
import { avatarInitial, avatarTone, coreLabel } from '../src/ui/avatar';
import { apiFixture } from './fixturesLoader';

describe('logo URL allow-list', () => {
  it('accepts https URLs on the three allow-listed hosts', () => {
    for (const url of ['https://gmgn.ai/external-res/abc.webp', 'https://assets.geckoterminal.com/x/y.png', 'https://coin-images.coingecko.com/coins/images/1/large/a.png?1', 'https://gmgn.ai', 'https://GMGN.AI/a', 'https://gmgn.ai:443/a']) {
      expect(allowedLogoUrl(url)).toBe(url);
    }
  });

  it('rejects other hosts, look-alikes, subdomains and parent domains', () => {
    for (const url of [
      'https://example.com/a.png',
      'https://evil-gmgn.ai/a.png',
      'https://gmgn.ai.evil.com/a.png',
      'https://sub.gmgn.ai/a.png',
      'https://geckoterminal.com/a.png',
      'https://gmgn.ai@evil.com/a.png',
      'https://evil.com@gmgn.ai/a.png',
      'https://gmgn.ai:8443/a.png',
      'https://gmgn.ai\\@evil.com/a.png',
    ]) {
      expect({ url, got: allowedLogoUrl(url) }).toEqual({ url, got: null });
    }
  });

  it('rejects non-https schemes, whitespace, control characters, non-strings and huge values', () => {
    for (const value of ['http://gmgn.ai/a.png', 'data:image/png;base64,AAAA', 'file:///x', '//gmgn.ai/a.png', 'gmgn.ai/a.png', 'https://gmgn.ai/a b.png', 'https://gmgn.ai/a\n.png', '', '   ', null, undefined, 5, {}, `https://gmgn.ai/${'a'.repeat(2100)}`]) {
      expect(allowedLogoUrl(value)).toBeNull();
    }
  });

  it('the "Cargar logos de tokens" switch off means nothing is fetched', () => {
    expect(logoToLoad('https://gmgn.ai/a.png', false)).toBeNull();
    expect(logoToLoad('https://gmgn.ai/a.png', true)).toBe('https://gmgn.ai/a.png');
    expect(logoToLoad('https://example.com/a.png', true)).toBeNull();
  });

  it('the parser drops logo URLs of other hosts and keeps allow-listed ones', () => {
    const list = parseTokens({ tokens: [{ id: 'A', logo_url: 'https://gmgn.ai/a.png' }, { id: 'B', logo_url: 'https://example.com/a.png' }, { id: 'C' }] });
    expect(list.tokens!.map((t) => t.logoUrl)).toEqual(['https://gmgn.ai/a.png', null, null]);
    expect(parseToken({ ...apiFixture.live.token, logo_url: 'http://gmgn.ai/a.png' }).logoUrl).toBeNull();
  });
});

describe('avatar fallback', () => {
  it('colour is deterministic per symbol, case-insensitive, and never red', () => {
    expect(avatarTone('WBTC')).toBe(avatarTone('WBTC'));
    expect(avatarTone('wbtc')).toBe(avatarTone('WBTC'));
    const tones = new Set(['AAA', 'BBB', 'CCC', 'DDD', 'EEE', 'FFF', 'GGG', 'HHH', 'III', 'JJJ', 'KKK', 'LLL'].map((s) => avatarTone(s)));
    expect(tones.size).toBeGreaterThan(2);
    for (const t of tones) expect(['cyan', 'blue', 'violet', 'green', 'amber', 'magenta']).toContain(t);
    expect(avatarTone(null, 'Wrapped BTC')).toBe(avatarTone('WRAPPED BTC'));
    expect(avatarTone(null, null)).toBe(avatarTone('?'));
  });

  it('shows the symbol, else the first letters of the name, else ?', () => {
    expect(coreLabel('WBTC', 'Wrapped BTC')).toBe('WBTC');
    expect(coreLabel(null, 'Wrapped BTC')).toBe('WB');
    expect(coreLabel(null, 'Beechadd')).toBe('BEE');
    expect(coreLabel('  ', null)).toBe('?');
    expect(coreLabel(null, null)).toBe('?');
    expect(avatarInitial('wbtc', null)).toBe('W');
    expect(avatarInitial(null, 'beechadd')).toBe('B');
    expect(avatarInitial(null, null)).toBe('?');
  });
});
