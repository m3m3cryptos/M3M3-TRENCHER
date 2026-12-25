import { labelOfSignal, SIGNAL_KEYS, type CoreSignalKey, type SignalKey } from './signals';

/** Logical canvas of the mockup. Everything is drawn in these units and scaled to the available width. */
export const CANVAS = { width: 360, height: 314, cx: 180, cy: 155 } as const;

/**
 * Node ring: an ellipse around the nucleus. N nodes are spread every 360/N degrees, the first one half a step past
 * the top so none sits on the vertical axis (for 8 nodes: every 45 degrees from -67.5, as in the mockup).
 */
export const RING = { rx: 136, ry: 126, startDeg: -67.5 } as const;

export interface Point {
  x: number;
  y: number;
}

/** Position of node `index` of `count` on the ring. */
export function ringPoint(index: number, count: number): Point {
  const step = 360 / Math.max(1, count);
  const angle = ((-90 + step / 2 + index * step) * Math.PI) / 180;
  return { x: CANVAS.cx + RING.rx * Math.cos(angle), y: CANVAS.cy + RING.ry * Math.sin(angle) };
}

/** Points of the given keys (in order). */
export function nodePoints<K extends string>(keys: readonly K[]): Record<K, Point> {
  return Object.fromEntries(keys.map((key, index) => [key, ringPoint(index, keys.length)])) as Record<K, Point>;
}

/** The default eight (core) nodes. */
export const NODE_POINTS = nodePoints(SIGNAL_KEYS);

/** Visual constants of a node, in dp. */
export const NODE = { mark: 34, gap: 3, labelFont: 11, labelLineHeight: 1.18, minTouch: 44, maxFontScale: 1.3, pad: 4 } as const;

/** JetBrains Mono advance width is 0.6 em. */
const MONO_ADVANCE = 0.6;
/** Labels longer than this are ellipsized by the node, so one long server-sent name cannot widen every node box. */
export const MAX_LABEL_CHARS = 9;
const longestLabel = (keys: readonly SignalKey[]): number => Math.min(MAX_LABEL_CHARS, Math.max(1, ...keys.map((key) => labelOfSignal(key).length)));

export interface Rect {
  left: number;
  top: number;
  width: number;
  height: number;
}

export function effectiveLabelScale(fontScale: number): number {
  return Math.min(Math.max(fontScale, 1), NODE.maxFontScale);
}

/** Touch/visual box of a node (mark + label), centred horizontally on the node point and starting half a mark above it. */
export function nodeRects(width: number, fontScale: number): Record<CoreSignalKey, Rect>;
export function nodeRects<K extends string>(width: number, fontScale: number, keys: readonly K[]): Record<K, Rect>;
export function nodeRects(width: number, fontScale: number, keys: readonly string[] = SIGNAL_KEYS): Record<string, Rect> {
  const scale = width / CANVAS.width;
  const fs = effectiveLabelScale(fontScale);
  const points: Record<string, Point> = nodePoints(keys);
  const boxWidth = Math.max(NODE.minTouch, Math.ceil(longestLabel(keys) * MONO_ADVANCE * NODE.labelFont * fs) + NODE.pad);
  const boxHeight = Math.max(NODE.minTouch, Math.ceil(NODE.mark + NODE.gap + NODE.labelFont * NODE.labelLineHeight * fs));
  const out: Record<string, Rect> = {};
  for (const key of keys) {
    const p = points[key] as Point;
    out[key] = { left: p.x * scale - boxWidth / 2, top: p.y * scale - NODE.mark / 2, width: boxWidth, height: boxHeight };
  }
  return out;
}

/** Height of the field: the 360x314 aspect, grown when large labels need more room below the lowest node. */
export function fieldHeight(width: number, fontScale: number, keys: readonly SignalKey[] = SIGNAL_KEYS): number {
  const base = (width * CANVAS.height) / CANVAS.width;
  const lowest = Math.max(0, ...Object.values(nodeRects(width, fontScale, keys)).map((r) => r.top + r.height));
  return Math.max(base, Math.ceil(lowest + 4));
}

export function rectsOverlap(a: Rect, b: Rect, gap = 0): boolean {
  return a.left < b.left + b.width + gap && b.left < a.left + a.width + gap && a.top < b.top + b.height + gap && b.top < a.top + a.height + gap;
}

/** Width of the field for a window width: screen gutters (16 dp each side) and the panel's 1 dp border. */
export function fieldWidthFor(windowWidth: number): number {
  return windowWidth - 2 * 16 - 2;
}
