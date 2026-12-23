import { fieldHeight, fieldWidthFor, nodeRects, NODE_POINTS, rectsOverlap, CANVAS, RING } from '../src/ui/nucleus/layout';
import { SIGNAL_KEYS } from '../src/ui/nucleus/signals';

const WINDOWS = [320, 360, 412];
const SCALES = [1, 1.3];

describe('nucleus node layout (8 nodes)', () => {
  it('has the eight signals evenly spaced (45 degrees) around the nucleus', () => {
    expect(SIGNAL_KEYS).toHaveLength(8);
    const angles = SIGNAL_KEYS.map((k) => {
      const p = NODE_POINTS[k];
      return Math.atan2((p.y - CANVAS.cy) / RING.ry, (p.x - CANVAS.cx) / RING.rx);
    });
    for (let i = 1; i < angles.length; i++) {
      let d = (angles[i] as number) - (angles[i - 1] as number);
      if (d < 0) d += 2 * Math.PI;
      expect(d).toBeCloseTo(Math.PI / 4, 6);
    }
  });

  for (const windowWidth of WINDOWS) {
    for (const fontScale of SCALES) {
      it(`no node overlaps another and all stay inside the field at ${windowWidth} dp, font scale ${fontScale}`, () => {
        const width = fieldWidthFor(windowWidth);
        const rects = nodeRects(width, fontScale);
        const height = fieldHeight(width, fontScale);
        for (const key of SIGNAL_KEYS) {
          const r = rects[key];
          expect({ key, ok: r.left >= 0 && r.left + r.width <= width && r.top >= 0 && r.top + r.height <= height }).toEqual({ key, ok: true });
          expect(r.width).toBeGreaterThanOrEqual(44);
          expect(r.height).toBeGreaterThanOrEqual(44);
        }
        for (let i = 0; i < SIGNAL_KEYS.length; i++) {
          for (let j = i + 1; j < SIGNAL_KEYS.length; j++) {
            const a = SIGNAL_KEYS[i] as (typeof SIGNAL_KEYS)[number];
            const b = SIGNAL_KEYS[j] as (typeof SIGNAL_KEYS)[number];
            expect({ a, b, overlap: rectsOverlap(rects[a], rects[b]) }).toEqual({ a, b, overlap: false });
          }
        }
      });
    }
  }

  it('keeps the nodes clear of the nucleus sphere', () => {
    const width = fieldWidthFor(320);
    const scale = width / CANVAS.width;
    for (const key of SIGNAL_KEYS) {
      const p = NODE_POINTS[key];
      const dist = Math.hypot((p.x - CANVAS.cx) * scale, (p.y - CANVAS.cy) * scale);
      expect(dist).toBeGreaterThan((54.7 + 17) * scale);
    }
  });

  it('grows the field instead of clipping the lowest label when the font scale is large', () => {
    const width = fieldWidthFor(360);
    expect(fieldHeight(width, 1.3)).toBeGreaterThanOrEqual(fieldHeight(width, 1));
    expect(fieldHeight(width, 1)).toBeGreaterThanOrEqual((width * CANVAS.height) / CANVAS.width);
  });
});
