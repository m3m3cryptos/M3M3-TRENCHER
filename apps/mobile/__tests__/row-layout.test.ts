import { chooseRowLayout, longestWord, STACK_FONT_SCALE } from '../src/ui/rowLayout';

const base = { width: 330, fontScale: 1, labelFontSize: 12, valueFontSize: 15 };

describe('chooseRowLayout', () => {
  it('keeps short label/value rows inline with a label column that fits the label', () => {
    const r = chooseRowLayout({ ...base, label: 'Run', valueLength: 6 });
    expect(r.mode).toBe('inline');
    if (r.mode === 'inline') expect(r.labelWidth).toBeGreaterThanOrEqual('Run'.length * 12 * 0.6);
  });

  it('never gives the label less than its longest word (no mid-word breaks)', () => {
    for (const label of ['Dirección', 'ID de evaluación', 'Hora de evaluación', 'Entrada de ledger']) {
      const r = chooseRowLayout({ ...base, label, valueLength: 8 });
      if (r.mode === 'inline') expect(r.labelWidth).toBeGreaterThanOrEqual(Math.ceil(longestWord(label) * 12 * 0.6));
    }
  });

  it('stacks when the value is long (addresses, hashes, ids, run names)', () => {
    expect(chooseRowLayout({ ...base, label: 'Dirección', valueLength: 44 }).mode).toBe('stacked');
    expect(chooseRowLayout({ ...base, label: 'ID de evaluación', valueLength: 64 }).mode).toBe('stacked');
    expect(chooseRowLayout({ ...base, label: 'Run', valueLength: 45 }).mode).toBe('stacked');
  });

  it('stacks when one unbreakable value word does not fit beside the label', () => {
    expect(chooseRowLayout({ ...base, label: 'Entrada de ledger', valueLength: 24, valueLongestWord: 24 }).mode).toBe('stacked');
  });

  it('stacks at large font scale', () => {
    expect(chooseRowLayout({ ...base, label: 'Run', valueLength: 4, fontScale: STACK_FONT_SCALE }).mode).toBe('stacked');
    expect(chooseRowLayout({ ...base, label: 'Run', valueLength: 4, fontScale: 1.6 }).mode).toBe('stacked');
  });

  it('stacks when the label word is wider than half the row, or the width is unknown', () => {
    expect(chooseRowLayout({ ...base, width: 120, label: 'Hora de evaluación', valueLength: 3 }).mode).toBe('stacked');
    expect(chooseRowLayout({ ...base, width: 0, label: 'Run', valueLength: 3 }).mode).toBe('stacked');
  });

  it('allows a two-line value beside the label but not more', () => {
    expect(chooseRowLayout({ ...base, label: 'Estado', valueLength: 24, valueLongestWord: 6 }).mode).toBe('inline');
  });
});

describe('longestWord', () => {
  it('splits on whitespace', () => {
    expect(longestWord('ID de evaluación')).toBe(10);
    expect(longestWord('')).toBe(0);
  });
});
