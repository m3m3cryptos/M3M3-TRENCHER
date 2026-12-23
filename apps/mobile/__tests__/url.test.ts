import { isValidUsername, parseServerInput } from '../src/api/url';

describe('parseServerInput', () => {
  it('builds http URLs by default', () => {
    expect(parseServerInput('192.0.2.20:8766', false)).toMatchObject({
      ok: true,
      baseUrl: 'http://192.0.2.20:8766',
      display: '192.0.2.20:8766',
    });
  });
  it('builds https URLs when SSL is on', () => {
    expect(parseServerInput(' m3m3.example.com:8443 ', true)).toMatchObject({
      ok: true,
      baseUrl: 'https://m3m3.example.com:8443',
    });
  });
  it('defaults the port: 8766 for http, 443 for https', () => {
    expect(parseServerInput('pc-casa', false)).toMatchObject({ ok: true, port: 8766 });
    expect(parseServerInput('pc-casa', true)).toMatchObject({ ok: true, port: 443 });
  });
  it('lower-cases the host and accepts bracketed IPv6', () => {
    expect(parseServerInput('PC-Casa.LAN:8766', false)).toMatchObject({ ok: true, host: 'pc-casa.lan' });
    expect(parseServerInput('[fd00::1]:8766', false)).toMatchObject({ ok: true, baseUrl: 'http://[fd00::1]:8766' });
  });
  it.each([
    ['', 'EMPTY'],
    ['   ', 'EMPTY'],
    ['http://10.0.0.1:8766', 'HAS_SCHEME'],
    ['https://host', 'HAS_SCHEME'],
    ['10.0.0.1:8766/api', 'HAS_PATH_OR_CREDENTIALS'],
    ['user@10.0.0.1:8766', 'HAS_PATH_OR_CREDENTIALS'],
    ['host name:80', 'HAS_PATH_OR_CREDENTIALS'],
    ['300.1.1.1:80', 'INVALID_HOST'],
    ['1.2.3:80', 'INVALID_HOST'],
    ['-bad-.com:80', 'INVALID_HOST'],
    ['a:b:c', 'INVALID_HOST'],
    ['[::1', 'INVALID_HOST'],
    ['host:0', 'INVALID_PORT'],
    ['host:65536', 'INVALID_PORT'],
    ['host:abc', 'INVALID_PORT'],
    ['host:', 'INVALID_PORT'],
  ])('rejects %j as %s', (input, error) => {
    expect(parseServerInput(input, false)).toEqual({ ok: false, error });
  });
});

describe('isValidUsername', () => {
  it('mirrors the server rule', () => {
    expect(isValidUsername('tester')).toBe(true);
    expect(isValidUsername('Tester.M-3_x')).toBe(true);
    expect(isValidUsername('')).toBe(false);
    expect(isValidUsername('_x')).toBe(false);
    expect(isValidUsername('a b')).toBe(false);
    expect(isValidUsername('a'.repeat(65))).toBe(false);
  });
});
