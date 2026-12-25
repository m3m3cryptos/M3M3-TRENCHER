import { ClipOp, PaintStyle, Skia, StrokeCap, TileMode, type SkCanvas, type SkPaint } from '@shopify/react-native-skia';

import type { Rgb } from './colors';
import {
  bezier,
  cometAngle,
  noise,
  ORBITS,
  orbitPoint,
  orbitPolyline,
  orbitShape,
  pulseProgress,
  smooth,
  STARS,
  TAU,
  type Link,
  type Orbit,
  type OrbitShape,
  type Tint,
} from './geometry';
import { CANVAS } from './layout';
import type { BeamTone } from './signals';


/**
 * Native (Skia) port of the mockup's canvas drawing. All colours come from the web palette (see `tokens.ts`); the
 * mockup's mint / aqua / lavender / amber / slate map to cyan / blue / violet / amber / muted.
 *
 * `paintStatic` draws what never changes with time (field glow, rings, ticks); `paintDynamic` draws the animated layer
 * and is called from a Reanimated derived value, i.e. on the UI thread, hence the 'worklet' directives. Both take
 * only plain data so Jest can run them against a fake canvas.
 */

export interface PaintPalette {
  cyan: Rgb;
  blue: Rgb;
  violet: Rgb;
  amber: Rgb;
  muted: Rgb;
  /** Highlights ("ice" in the mockup): the theme's text colour. */
  text: Rgb;
  /** Sphere gradient stops, centre to rim (derived from the panel tokens). */
  sphere: readonly [Rgb, Rgb, Rgb, Rgb, Rgb];
}

export interface PaintNode {
  tone: BeamTone;
  selected: boolean;
}

export interface PaintModel {
  palette: PaintPalette;
  /** One per drawn signal, in ring order. */
  nodes: readonly PaintNode[];
  /** Beams of those nodes (`buildLinks(keys)`), same order and length as `nodes`. */
  links: readonly Link[];
  accent: Rgb;
  /** The ripple of a token switch only plays while animating. */
  animating: boolean;
}

const { cx, cy } = CANVAS;

function col(rgb: Rgb, alpha: number): Float32Array {
  'worklet';
  return new Float32Array([rgb[0] / 255, rgb[1] / 255, rgb[2] / 255, Math.max(0, Math.min(1, alpha))]);
}

function tint(palette: PaintPalette, name: Tint): Rgb {
  'worklet';
  return name === 'cyan' ? palette.cyan : name === 'blue' ? palette.blue : palette.violet;
}

function toneRgb(palette: PaintPalette, tone: BeamTone): Rgb {
  'worklet';
  return tone === 'solid' ? palette.cyan : tone === 'dashed' ? palette.amber : palette.muted;
}

function reset(paint: SkPaint): void {
  'worklet';
  paint.setShader(null);
  paint.setPathEffect(null);
  paint.setStrokeCap(StrokeCap.Butt);
}

function dot(canvas: SkCanvas, paint: SkPaint, x: number, y: number, radius: number, rgb: Rgb, alpha: number): void {
  'worklet';
  reset(paint);
  paint.setStyle(PaintStyle.Fill);
  paint.setColor(col(rgb, alpha));
  canvas.drawCircle(x, y, radius, paint);
}

function ring(canvas: SkCanvas, paint: SkPaint, radius: number, rgb: Rgb, alpha: number, weight: number, dash?: [number, number]): void {
  'worklet';
  reset(paint);
  paint.setStyle(PaintStyle.Stroke);
  paint.setStrokeWidth(weight);
  paint.setColor(col(rgb, alpha));
  if (dash) paint.setPathEffect(Skia.PathEffect.MakeDash(dash, 0));
  canvas.drawCircle(cx, cy, radius, paint);
}

function arc(canvas: SkCanvas, paint: SkPaint, radius: number, start: number, end: number, rgb: Rgb, alpha: number, weight: number): void {
  'worklet';
  reset(paint);
  paint.setStyle(PaintStyle.Stroke);
  paint.setStrokeWidth(weight);
  paint.setColor(col(rgb, alpha));
  const path = Skia.PathBuilder.Make().addArc(Skia.XYWHRect(cx - radius, cy - radius, radius * 2, radius * 2), (start * 180) / Math.PI, ((end - start) * 180) / Math.PI).detach();
  canvas.drawPath(path, paint);
}

/** Time-independent layer: field glow, concentric rings, accent arcs and the tick marks. */
export function paintStatic(canvas: SkCanvas, palette: PaintPalette): void {
  'worklet';
  const paint = Skia.Paint();
  paint.setAntiAlias(true);
  const glow = Skia.Shader.MakeRadialGradient(
    { x: cx, y: cy },
    147,
    [col(palette.blue, 0.15), col(palette.blue, 0.15), col(palette.blue, 0.055), col(palette.blue, 0)],
    [0, 20 / 147, 0.54, 1],
    TileMode.Clamp,
  );
  paint.setShader(glow);
  paint.setStyle(PaintStyle.Fill);
  canvas.drawRect(Skia.XYWHRect(0, 0, CANVAS.width, CANVAS.height), paint);

  ring(canvas, paint, 125, palette.muted, 0.3, 0.7);
  ring(canvas, paint, 110, palette.muted, 0.3, 0.55);
  ring(canvas, paint, 92, palette.muted, 0.5, 0.6, [1.5, 4]);
  arc(canvas, paint, 119, 0.21, 0.76, palette.blue, 0.3, 1);
  arc(canvas, paint, 119, 2.33, 2.93, palette.blue, 0.3, 1);
  arc(canvas, paint, 119, 3.4, 3.89, palette.violet, 0.3, 1);
  arc(canvas, paint, 119, 5.57, 6.08, palette.blue, 0.3, 1);

  const major = Skia.PathBuilder.Make();
  const minor = Skia.PathBuilder.Make();
  for (let i = 0; i < 96; i++) {
    const a = (i * TAU) / 96;
    const isMajor = i % 8 === 0;
    const r = isMajor ? 132 : 129.3;
    const builder = isMajor ? major : minor;
    builder.moveTo(cx + 126 * Math.cos(a), cy + 126 * Math.sin(a));
    builder.lineTo(cx + r * Math.cos(a), cy + r * Math.sin(a));
  }
  reset(paint);
  paint.setStyle(PaintStyle.Stroke);
  paint.setColor(col(palette.blue, 0.4));
  paint.setStrokeWidth(0.8);
  canvas.drawPath(major.detach(), paint);
  paint.setColor(col(palette.muted, 0.3));
  paint.setStrokeWidth(0.52);
  canvas.drawPath(minor.detach(), paint);
}

function stars(canvas: SkCanvas, paint: SkPaint, palette: PaintPalette, t: number): void {
  'worklet';
  for (let i = 0; i < STARS.length; i++) {
    const star = STARS[i] as (typeof STARS)[number];
    const alpha = (0.18 + 0.16 * Math.sin(star.strength * 18 + t * 1.1)) * (0.4 + star.strength * 0.55);
    dot(canvas, paint, star.x, star.y, 0.32 + star.strength * 0.55, palette.text, alpha);
  }
}

function beam(canvas: SkCanvas, paint: SkPaint, model: PaintModel, index: number, t: number): void {
  'worklet';
  const link = model.links[index] as Link;
  const node = model.nodes[index] as PaintNode;
  const tone = node.tone;
  const rgb = toneRgb(model.palette, tone);
  const active = node.selected;
  const { p0, p1, p2, p3 } = link;
  const path = Skia.PathBuilder.Make().moveTo(p0.x, p0.y).cubicTo(p1.x, p1.y, p2.x, p2.y, p3.x, p3.y).detach();

  if (tone !== 'dotted') {
    reset(paint);
    paint.setStyle(PaintStyle.Stroke);
    paint.setColor(col(rgb, active ? 0.17 : 0.085));
    paint.setStrokeWidth(active ? 6.5 : 4);
    canvas.drawPath(path, paint);
  }
  reset(paint);
  paint.setStyle(PaintStyle.Stroke);
  paint.setStrokeWidth(active ? 1.48 : 1.04);
  if (tone === 'dashed') paint.setPathEffect(Skia.PathEffect.MakeDash([3.8, 2.6], 0));
  if (tone === 'dotted') {
    paint.setPathEffect(Skia.PathEffect.MakeDash([1, 4.1], 0));
    paint.setStrokeCap(StrokeCap.Round);
  }
  if (tone === 'dotted' && !active) {
    paint.setColor(col(rgb, 0.45));
  } else {
    paint.setShader(
      Skia.Shader.MakeLinearGradient(
        { x: p0.x, y: p0.y },
        { x: p3.x, y: p3.y },
        [col(rgb, active ? 0.78 : 0.56), col(rgb, active ? 0.57 : 0.35), col(rgb, tone === 'dotted' ? 0.2 : 0.62)],
        [0, 0.7, 1],
        TileMode.Clamp,
      ),
    );
  }
  canvas.drawPath(path, paint);
  if (tone === 'dotted') return; // no pulses on a missing signal

  const progress = pulseProgress(tone === 'solid', t, link.phase);
  if (progress === null) return;
  const envelope = Math.min(1, progress * 8, (1 - progress) * 10);
  const head = bezier(link, smooth(progress));
  for (let i = 6; i >= 1; i--) {
    const at = bezier(link, Math.max(0, smooth(progress) - i * 0.029));
    dot(canvas, paint, at.x, at.y, 1.7 - i * 0.18, rgb, envelope * (0.65 - i * 0.085));
  }
  dot(canvas, paint, head.x, head.y, 5, rgb, 0.16 * envelope);
  dot(canvas, paint, head.x, head.y, 2.1, rgb, 0.9 * envelope);
  dot(canvas, paint, head.x, head.y, 0.95, model.palette.text, envelope);
}

function orbitStroke(canvas: SkCanvas, paint: SkPaint, shape: OrbitShape, a0: number, a1: number, steps: number, weight: number, rgb: Rgb, alpha: number, shader?: ReturnType<typeof Skia.Shader.MakeLinearGradient>): void {
  'worklet';
  reset(paint);
  paint.setStyle(PaintStyle.Stroke);
  paint.setStrokeWidth(weight);
  if (shader) paint.setShader(shader);
  else paint.setColor(col(rgb, alpha));
  canvas.drawPath(Skia.PathBuilder.Make().addPoly(orbitPolyline(shape, a0, a1, steps), false).detach(), paint);
}

function orbitLayer(canvas: SkCanvas, paint: SkPaint, palette: PaintPalette, orbit: Orbit, t: number): void {
  'worklet';
  const shape = orbitShape(orbit, t);
  const rgb = tint(palette, orbit.tint);
  orbitStroke(canvas, paint, shape, 0, TAU, 56, 0.68, rgb, 0.17 + (orbit.index % 4) * 0.056);
  const a = cometAngle(orbit, t);
  const highlight = orbit.index % 3 === 0;
  const span = 0.22 + (orbit.index % 5) * 0.13 + (highlight ? 0.23 : 0);
  const start = orbitPoint(shape, a - span);
  const end = orbitPoint(shape, a);
  const glow = Skia.Shader.MakeLinearGradient({ x: start.x, y: start.y }, { x: end.x, y: end.y }, [col(rgb, 0.06), col(rgb, 0.58), col(rgb, 0.93)], [0, 0.74, 1], TileMode.Clamp);
  if (highlight) orbitStroke(canvas, paint, shape, a - span, a, 14, 4.4, rgb, 0.19);
  orbitStroke(canvas, paint, shape, a - span, a, 16, highlight ? 1.5 : 0.92, rgb, 0, glow);
  if (orbit.index % 2 === 0) dot(canvas, paint, end.x, end.y, highlight ? 1.7 : 1.02, palette.text, 0.83);
}

function nucleus(canvas: SkCanvas, paint: SkPaint, model: PaintModel, t: number, switchedAt: number): void {
  'worklet';
  const { palette, accent } = model;
  const breathing = 0.5 + 0.5 * Math.sin(t * 2.35);
  const change = (t - switchedAt) / 0.8;
  if (model.animating && change >= 0 && change < 1) {
    ring(canvas, paint, 53 + 67 * smooth(change), accent, 0.66 * (1 - change), 1.6 - change);
  }
  reset(paint);
  paint.setStyle(PaintStyle.Fill);
  paint.setShader(Skia.Shader.MakeRadialGradient({ x: cx, y: cy }, 82, [col(accent, 0.38), col(accent, 0.38), col(palette.blue, 0.105), col(palette.blue, 0)], [0, 42 / 82, 0.668, 1], TileMode.Clamp));
  canvas.drawCircle(cx, cy, 82, paint);

  const [s0, s1, s2, s3, s4] = palette.sphere;
  reset(paint);
  paint.setStyle(PaintStyle.Fill);
  paint.setShader(Skia.Shader.MakeRadialGradient({ x: cx - 9, y: cy - 11 }, 62, [col(s0, 1), col(s1, 1), col(s2, 1), col(s3, 1), col(s4, 1)], [0, 0.35, 0.7, 0.93, 1], TileMode.Clamp));
  canvas.drawCircle(cx, cy, 47, paint);

  canvas.save();
  canvas.clipPath(Skia.PathBuilder.Make().addCircle(cx, cy, 45.2).detach(), ClipOp.Intersect, true);
  const lines = Skia.PathBuilder.Make();
  for (let i = -5; i <= 5; i++) {
    const y = cy + i * 7.3;
    lines.moveTo(cx - 48, y).cubicTo(cx - 17, y + i * 1.9, cx + 17, y + i * 1.9, cx + 48, y);
  }
  reset(paint);
  paint.setStyle(PaintStyle.Stroke);
  paint.setStrokeWidth(0.55);
  paint.setColor(col(palette.blue, 0.14));
  canvas.drawPath(lines.detach(), paint);
  for (let i = 0; i < 31; i++) {
    const a = noise(i + 336) * TAU;
    const r = Math.sqrt(noise(i + 516)) * 44;
    const shimmer = 0.18 + 0.13 * Math.sin(i + t * 2);
    dot(canvas, paint, cx + r * Math.cos(a), cy + r * Math.sin(a), 0.45 + noise(i + 42) * 0.5, palette.text, shimmer);
  }
  canvas.restore();

  ring(canvas, paint, 47.6, accent, 0.62, 0.96);
  ring(canvas, paint, 50.5, palette.blue, 0.4, 0.69);
  ring(canvas, paint, 54.7, palette.blue, 0.14 + breathing * 0.11, 0.72);
  const a = 3.67 + 0.17 * Math.sin(t * 0.9);
  arc(canvas, paint, 47.8, a, a + 0.95, accent, 0.3, 4);
  arc(canvas, paint, 47.8, a, a + 0.95, palette.text, 0.85, 1.55);
  arc(canvas, paint, 48.2, 0.57, 1.44, accent, 0.58 + breathing * 0.19, 1.5);

  for (let i = 0; i < 4; i++) {
    const orbit = ORBITS[[2, 5, 9, 14][i] as number] as Orbit;
    const sweep = 0.29 * Math.sin(t * 0.54 + i);
    orbitStroke(canvas, paint, orbitShape(orbit, t), 0.18 + sweep, 1.23 + sweep, 25, 0.66, tint(palette, orbit.tint), 0.27 + 0.054 * i);
  }
}

/**
 * Animated layer: stars, beams with pulses, orbits with comets, the breathing sphere and the switch ripple.
 * `switchedAt` is the clock time at which the displayed token last changed.
 */
export function paintDynamic(canvas: SkCanvas, model: PaintModel, t: number, switchedAt: number): void {
  'worklet';
  const paint = Skia.Paint();
  paint.setAntiAlias(true);
  stars(canvas, paint, model.palette, t);
  for (let i = 0; i < model.links.length; i++) beam(canvas, paint, model, i, t);
  for (let i = 0; i < ORBITS.length; i++) orbitLayer(canvas, paint, model.palette, ORBITS[i] as Orbit, t);
  nucleus(canvas, paint, model, t, switchedAt);
}
