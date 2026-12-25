import { CANVAS, nodePoints, type Point } from './layout';
import { SIGNAL_KEYS, type SignalKey } from './signals';

/**
 * Pure geometry of the nucleus drawing (ported from the mockup's canvas code). Functions that run while drawing carry the
 * 'worklet' directive so Reanimated can call them on the UI thread; in Jest they are plain functions.
 */

export const TAU = 2 * Math.PI;

export function noise(n: number): number {
  'worklet';
  const value = Math.sin(n * 91.783 + 37.42) * 43758.5453;
  return value - Math.floor(value);
}

export function smooth(v: number): number {
  'worklet';
  return v * v * (3 - 2 * v);
}

export interface Star {
  x: number;
  y: number;
  strength: number;
}

export const STARS: readonly Star[] = Array.from({ length: 84 }, (_, i) => ({
  x: 24 + noise(i + 24) * 312,
  y: 17 + noise(i + 123) * 267,
  strength: noise(i + 234),
}));

export interface Link {
  key: SignalKey;
  phase: number;
  p0: Point;
  p1: Point;
  p2: Point;
  p3: Point;
}

/** Bezier beam from a node (stopping at the mark's edge) to the nucleus (stopping at the sphere's rim), as in the mockup. */
export function buildLink(key: SignalKey, index: number, node: Point): Link {
  // The mockup bends beams alternately left and right by about 17-23 units.
  const bend = (index % 2 === 0 ? 1 : -1) * (17 + noise(index + 3) * 6);
  const phase = noise(index + 9) * 3;
  const angle = Math.atan2(node.y - CANVAS.cy, node.x - CANVAS.cx);
  const dx = Math.cos(angle);
  const dy = Math.sin(angle);
  const p0 = { x: node.x - dx * 15, y: node.y - dy * 15 };
  const p3 = { x: CANVAS.cx + dx * 48, y: CANVAS.cy + dy * 48 };
  const p1 = { x: p0.x * 0.7 + p3.x * 0.3 - dy * bend, y: p0.y * 0.7 + p3.y * 0.3 + dx * bend };
  const p2 = { x: p0.x * 0.27 + p3.x * 0.73 + dy * bend * 0.32, y: p0.y * 0.27 + p3.y * 0.73 - dx * bend * 0.32 };
  return { key, phase, p0, p1, p2, p3 };
}

/** Beams of the given nodes, in order. Built on the JS thread (never while drawing) and passed to the painter. */
export function buildLinks(keys: readonly SignalKey[]): Link[] {
  const points = nodePoints(keys);
  return keys.map((key, index) => buildLink(key, index, points[key] as Point));
}

/** Beams of the default eight (core) nodes. */
export const LINKS: readonly Link[] = buildLinks(SIGNAL_KEYS);

export function bezier(link: Link, u: number): Point {
  'worklet';
  const v = 1 - u;
  const a = v * v * v;
  const b = 3 * v * v * u;
  const c = 3 * v * u * u;
  const d = u * u * u;
  return {
    x: link.p0.x * a + link.p1.x * b + link.p2.x * c + link.p3.x * d,
    y: link.p0.y * a + link.p1.y * b + link.p2.y * c + link.p3.y * d,
  };
}

export type Tint = 'cyan' | 'blue' | 'violet';
/** Mockup mint / aqua / lavender, mapped to the web palette's cyan / blue / violet. */
const ORBIT_TINTS: readonly Tint[] = ['cyan', 'blue', 'violet', 'blue', 'cyan', 'violet'];

export interface Orbit {
  radius: number;
  squash: number;
  tilt: number;
  tint: Tint;
  phase: number;
  index: number;
}

export const ORBITS: readonly Orbit[] = Array.from({ length: 17 }, (_, i) => ({
  radius: 74 + i * 2.37,
  squash: 0.42 + 0.21 * noise(i + 71),
  tilt: (i % 3 === 0 ? -0.38 : i % 3 === 1 ? 0.4 : 0.08) + (noise(i + 14) - 0.5) * 0.21,
  tint: ORBIT_TINTS[i % 6] as Tint,
  phase: noise(i + 55) * TAU,
  index: i,
}));

export interface OrbitShape {
  radius: number;
  squash: number;
  sin: number;
  cos: number;
  phase: number;
}

export function orbitShape(orbit: Orbit, t: number): OrbitShape {
  'worklet';
  const tilt = orbit.tilt + Math.sin(t * 0.47 + orbit.phase) * 0.17;
  return {
    radius: orbit.radius,
    squash: orbit.squash + Math.sin(t * 0.85 + orbit.phase) * 0.052,
    sin: Math.sin(tilt),
    cos: Math.cos(tilt),
    phase: orbit.phase + t * 0.8,
  };
}

export function orbitPoint(shape: OrbitShape, a: number): Point {
  'worklet';
  const radius = shape.radius + 1.6 * Math.sin(a * 3 + shape.phase);
  const x = radius * Math.cos(a);
  const y = radius * shape.squash * Math.sin(a);
  return { x: CANVAS.cx + x * shape.cos - y * shape.sin, y: CANVAS.cy + x * shape.sin + y * shape.cos };
}

export function orbitPolyline(shape: OrbitShape, a0: number, a1: number, steps: number): Point[] {
  'worklet';
  const points: Point[] = [];
  for (let step = 0; step <= steps; step++) points.push(orbitPoint(shape, a0 + ((a1 - a0) * step) / steps));
  return points;
}

/** Where the comet of an orbit is at time t (angle of its head). */
export function cometAngle(orbit: Orbit, t: number): number {
  'worklet';
  return (orbit.index % 2 ? -t : t) * (0.61 + orbit.index * 0.013) + orbit.phase;
}

/** Travelling pulse on a beam: progress in 0..1 while visible, otherwise null. */
export function pulseProgress(solid: boolean, t: number, phase: number): number | null {
  'worklet';
  const interval = solid ? 3.1 : 4.65;
  const progress = ((t + phase) % interval) / (solid ? 1.6 : 1.83);
  return progress > 1 ? null : progress;
}
