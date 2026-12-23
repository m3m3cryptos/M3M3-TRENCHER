import { describeStatus, toRunState, toneOf } from '../src/data/status';

describe('describeStatus', () => {
  it.each([
    ['LIVE', 'green', '●'],
    ['AVAILABLE', 'green', '●'],
    ['HEALTHY', 'green', '●'],
    ['MATCH', 'green', '●'],
    ['COMPLETE', 'green', '●'],
    ['VALUE', 'green', '●'],
    ['CLOSED', 'amber', '▲'],
    ['HISTORICAL', 'amber', '▲'],
    ['WATCH', 'amber', '▲'],
    ['DEFER', 'amber', '▲'],
    ['NOT_READY', 'amber', '▲'],
    ['STOPPED', 'amber', '▲'],
    ['DISABLED', 'amber', '▲'],
    ['BLOCK', 'red', '✕'],
    ['FAILED', 'red', '✕'],
    ['ERROR', 'red', '✕'],
    ['ENTER', 'muted', '○'],
    ['REJECT', 'muted', '○'],
    ['EVIDENCE_ONLY', 'muted', '○'],
  ])('%s -> %s %s', (input, tone, cue) => {
    const info = describeStatus(input);
    expect(info.label).toBe(input);
    expect(info.tone).toBe(tone);
    expect(info.cue).toBe(cue);
    expect(info.raw).toBeNull();
  });

  it.each([
    ['MISSING', 'red', '∅'],
    ['PARTIAL', 'amber', '◐'],
    ['DEGRADED', 'amber', '▼'],
    ['PENDING', 'muted', '…'],
    ['UNAVAILABLE', 'red', '⊘'],
  ])('the five data-gap states keep their own literal text and glyph: %s', (input, tone, cue) => {
    const info = describeStatus(input);
    expect(info).toMatchObject({ label: input, tone, cue, isDataGap: true });
    expect(info.description.length).toBeGreaterThan(0);
  });

  it('every glyph used for a data gap is distinct (so colour is never the only cue)', () => {
    const cues = ['MISSING', 'PARTIAL', 'DEGRADED', 'PENDING', 'UNAVAILABLE', 'UNKNOWN'].map((s) => describeStatus(s).cue);
    expect(new Set(cues).size).toBe(cues.length);
  });

  it('absent values are MISSING, never blank', () => {
    for (const value of [null, undefined, '', '   ', 5, {}, []]) {
      expect(describeStatus(value)).toMatchObject({ label: 'MISSING', tone: 'red', cue: '∅', isDataGap: true });
    }
  });

  it('unknown strings map to UNKNOWN and keep the raw text', () => {
    const info = describeStatus('SOMETHING_NEW');
    expect(info).toMatchObject({ label: 'UNKNOWN', tone: 'amber', cue: '?', raw: 'SOMETHING_NEW' });
  });

  it('is case-insensitive and understands compound display statuses', () => {
    expect(describeStatus('available').label).toBe('AVAILABLE');
    expect(describeStatus('STOPPED · RUN CLOSED')).toMatchObject({ label: 'STOPPED', tone: 'amber' });
    expect(describeStatus('not ready').label).toBe('NOT_READY');
  });

  it('toneOf follows the web precedence: bad before warn before good', () => {
    expect(toneOf('UNAVAILABLE')).toBe('red'); // contains AVAILABLE
    expect(toneOf('MISSING_INPUT')).toBe('red');
    expect(toneOf('NOT_READY')).toBe('amber');
    expect(toneOf('RUNNING')).toBe('green');
    expect(toneOf('zzz')).toBe('muted');
  });
});

describe('toRunState', () => {
  it.each([
    ['LIVE', 'LIVE'],
    ['live', 'LIVE'],
    ['CLOSED', 'CLOSED'],
    ['HISTORICAL', 'HISTORICAL'],
    ['UNKNOWN', 'UNKNOWN'],
    ['RUNNING', 'UNKNOWN'],
    ['', 'UNKNOWN'],
    [null, 'UNKNOWN'],
    [undefined, 'UNKNOWN'],
    [3, 'UNKNOWN'],
  ])('%p -> %s', (input, expected) => {
    expect(toRunState(input)).toBe(expected);
  });
});
