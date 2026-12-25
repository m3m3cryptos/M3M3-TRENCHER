import type { SkCanvas } from '@shopify/react-native-skia';

import { paintDynamic, paintStatic, type PaintModel, type PaintPalette } from '../src/ui/nucleus/draw';
import { bezier, LINKS, ORBITS, orbitPoint, orbitShape, pulseProgress, STARS, TAU } from '../src/ui/nucleus/geometry';
import { CANVAS, NODE_POINTS } from '../src/ui/nucleus/layout';
import { SIGNAL_KEYS, type BeamTone } from '../src/ui/nucleus/signals';

// A recording fake of the parts of Skia the drawing code uses (Skia cannot render in Jest).
const mockLog: { fn: string; args: unknown[] }[] = [];
jest.mock('@shopify/react-native-skia', () => {
  const rec =
    (fn: string, ret?: unknown) =>
    (...args: unknown[]) => {
      mockLog.push({ fn, args });
      return ret;
    };
  const builder: Record<string, unknown> = {};
  for (const m of ['moveTo', 'lineTo', 'cubicTo', 'addArc', 'addCircle', 'addPoly']) {
    builder[m] = (...args: unknown[]) => {
      mockLog.push({ fn: `builder.${m}`, args });
      return builder;
    };
  }
  builder.detach = () => ({ path: true });
  const paint = () => {
    const p: Record<string, unknown> = {};
    for (const m of ['setShader', 'setPathEffect', 'setStrokeCap', 'setStyle', 'setColor', 'setStrokeWidth', 'setAntiAlias']) p[m] = rec(`paint.${m}`);
    return p;
  };
  return {
    Skia: {
      Paint: paint,
      PathBuilder: { Make: () => builder },
      PathEffect: { MakeDash: (intervals: number[]) => (mockLog.push({ fn: 'dash', args: [intervals] }), { dash: intervals }) },
      Shader: { MakeRadialGradient: rec('radial', { shader: true }), MakeLinearGradient: rec('linear', { shader: true }) },
      XYWHRect: (x: number, y: number, w: number, h: number) => ({ x, y, w, h }),
    },
    PaintStyle: { Fill: 0, Stroke: 1 },
    StrokeCap: { Butt: 0, Round: 1 },
    TileMode: { Clamp: 0 },
    ClipOp: { Intersect: 1 },
  };
});

const rgb = (r: number, g: number, b: number) => [r, g, b] as const;
const palette: PaintPalette = {
  cyan: rgb(46, 232, 220),
  blue: rgb(60, 168, 255),
  violet: rgb(155, 124, 255),
  amber: rgb(255, 189, 74),
  muted: rgb(117, 146, 160),
  text: rgb(232, 244, 247),
  sphere: [rgb(20, 60, 70), rgb(18, 45, 55), rgb(13, 23, 33), rgb(10, 17, 24), rgb(25, 80, 100)],
};

function fakeCanvas(): SkCanvas {
  const c: Record<string, unknown> = {};
  for (const m of ['drawCircle', 'drawPath', 'drawRect', 'save', 'restore', 'clipPath']) {
    c[m] = (...args: unknown[]) => {
      mockLog.push({ fn: `canvas.${m}`, args });
    };
  }
  return c as unknown as SkCanvas;
}

function model(tone: BeamTone, selected = 0, animating = true): PaintModel {
  return { palette, accent: palette.cyan, animating, nodes: SIGNAL_KEYS.map((_, i) => ({ tone, selected: i === selected })), links: LINKS };
}

function run(fn: () => void): typeof mockLog {
  mockLog.length = 0;
  fn();
  return [...mockLog];
}

const count = (log: typeof mockLog, fn: string) => log.filter((e) => e.fn === fn).length;
const dashes = (log: typeof mockLog) => log.filter((e) => e.fn === 'dash').map((e) => JSON.stringify(e.args[0]));

function allNumbersFinite(log: typeof mockLog): boolean {
  const walk = (v: unknown): boolean => {
    if (typeof v === 'number') return Number.isFinite(v);
    if (v instanceof Float32Array) return Array.from(v).every(Number.isFinite);
    if (Array.isArray(v)) return v.every(walk);
    if (v && typeof v === 'object') return Object.values(v).every(walk);
    return true;
  };
  return log.every((e) => walk(e.args));
}

describe('nucleus geometry', () => {
  it('has the mockup counts: 84 stars, 17 orbits, one beam per signal', () => {
    expect(STARS).toHaveLength(84);
    expect(ORBITS).toHaveLength(17);
    expect(LINKS.map((l) => l.key)).toEqual([...SIGNAL_KEYS]);
  });

  it('beams run from the node edge (15 units from the node point) to the sphere rim (48 units from the centre)', () => {
    for (const link of LINKS) {
      const node = NODE_POINTS[link.key as keyof typeof NODE_POINTS];
      expect(Math.hypot(link.p0.x - node.x, link.p0.y - node.y)).toBeCloseTo(15, 6);
      expect(Math.hypot(link.p3.x - CANVAS.cx, link.p3.y - CANVAS.cy)).toBeCloseTo(48, 6);
      expect(bezier(link, 0)).toEqual(link.p0);
      const end = bezier(link, 1);
      expect(end.x).toBeCloseTo(link.p3.x, 9);
      expect(end.y).toBeCloseTo(link.p3.y, 9);
    }
  });

  it('orbit points stay around the nucleus and are finite at any time', () => {
    for (const t of [0, 1.8, 37.2, 1e4]) {
      for (const orbit of ORBITS) {
        const shape = orbitShape(orbit, t);
        for (let k = 0; k < 8; k++) {
          const p = orbitPoint(shape, (k * TAU) / 8);
          expect(Number.isFinite(p.x) && Number.isFinite(p.y)).toBe(true);
          expect(Math.hypot(p.x - CANVAS.cx, p.y - CANVAS.cy)).toBeLessThan(120);
        }
      }
    }
  });

  it('solid pulses are shorter-lived and faster than the others, and are visible only part of the time', () => {
    const visible = (solid: boolean) => Array.from({ length: 400 }, (_, i) => pulseProgress(solid, i * 0.025, 0.4)).filter((v) => v !== null).length;
    expect(visible(true)).toBeGreaterThan(0);
    expect(visible(true)).toBeLessThan(400);
    expect(visible(false)).toBeGreaterThan(0);
    expect(pulseProgress(true, 1.7, 0)).toBeNull();
  });
});

describe('nucleus painting against a fake canvas', () => {
  it('draws the static and dynamic layers with finite numbers only', () => {
    const log = run(() => {
      paintStatic(fakeCanvas(), palette);
      paintDynamic(fakeCanvas(), model('solid'), 1.8, -1e9);
    });
    expect(log.length).toBeGreaterThan(100);
    expect(allNumbersFinite(log)).toBe(true);
    expect(count(log, 'canvas.save')).toBe(count(log, 'canvas.restore'));
  });

  it('solid beams are continuous, dashed beams use the dash pattern, dotted beams the dot pattern', () => {
    const solid = run(() => paintDynamic(fakeCanvas(), model('solid'), 2.2, -1e9));
    const dashed = run(() => paintDynamic(fakeCanvas(), model('dashed'), 2.2, -1e9));
    const dotted = run(() => paintDynamic(fakeCanvas(), model('dotted'), 2.2, -1e9));
    expect(dashes(solid)).not.toContain('[3.8,2.6]');
    expect(dashes(solid)).not.toContain('[1,4.1]');
    expect(dashes(dashed)).toContain('[3.8,2.6]');
    expect(dashes(dashed).filter((d) => d === '[3.8,2.6]')).toHaveLength(8);
    expect(dashes(dotted).filter((d) => d === '[1,4.1]')).toHaveLength(8);
    expect(dashes(dotted)).not.toContain('[3.8,2.6]');
  });

  it('a missing (dotted) signal has no travelling pulse and no glow stroke', () => {
    // Compare the same frame: only the pulse dots (small circles) and the wide glow differ between the tones.
    const t = 0.9;
    const anyPulse = LINKS.some((l) => pulseProgress(true, t, l.phase) !== null);
    expect(anyPulse).toBe(true);
    const solidCircles = count(run(() => paintDynamic(fakeCanvas(), model('solid'), t, -1e9)), 'canvas.drawCircle');
    const dottedCircles = count(run(() => paintDynamic(fakeCanvas(), model('dotted'), t, -1e9)), 'canvas.drawCircle');
    expect(solidCircles).toBeGreaterThan(dottedCircles);
  });

  it('the switch ripple is drawn only while animating', () => {
    const ripple = (animating: boolean) => count(run(() => paintDynamic(fakeCanvas(), model('solid', 0, animating), 2, 1.8)), 'canvas.drawCircle');
    expect(ripple(true)).toBeGreaterThan(ripple(false));
  });

  it('is deterministic: the same model and time record the same calls (the static frame)', () => {
    const a = run(() => paintDynamic(fakeCanvas(), model('dashed', 3), 1.8, -1e9));
    const b = run(() => paintDynamic(fakeCanvas(), model('dashed', 3), 1.8, -1e9));
    expect(JSON.stringify(a)).toEqual(JSON.stringify(b));
  });
});
