import { nodeRects, rectsOverlap, fieldWidthFor, fieldHeight } from '../src/ui/nucleus/layout';
import { MAX_RING_NODES, orderSignalKeys, splitRing } from '../src/ui/nucleus/signals';

const keysOf = (n: number): string[] => Array.from({ length: n }, (_, i) => `comp_${i}`);

describe.each([1, 3, 6, 8, 9, 10])('nucleus with %i server-sent components', (n) => {
  it('lays out without overlaps inside the field', () => {
    for (const windowWidth of [320, 412]) {
      const width = fieldWidthFor(windowWidth);
      const keys = keysOf(n);
      const rects = nodeRects(width, 1, keys);
      const list = Object.values(rects);
      expect(list).toHaveLength(n);
      for (let i = 0; i < list.length; i++) {
        for (let j = i + 1; j < list.length; j++) expect(rectsOverlap(list[i]!, list[j]!)).toBe(false);
      }
      expect(fieldHeight(width, 1, keys)).toBeGreaterThan(0);
    }
  });
});

describe('ring overflow and ordering', () => {
  it('moves components beyond the ring limit into the overflow list instead of dropping them', () => {
    const { ring, overflow } = splitRing(keysOf(MAX_RING_NODES + 3));
    expect(ring).toHaveLength(MAX_RING_NODES);
    expect(overflow).toHaveLength(3);
  });

  it('puts known keys first and keeps unknown keys in payload order', () => {
    expect(orderSignalKeys(['zzz', 'security', 'aaa', 'market'])).toEqual(['market', 'security', 'zzz', 'aaa']);
  });
});
