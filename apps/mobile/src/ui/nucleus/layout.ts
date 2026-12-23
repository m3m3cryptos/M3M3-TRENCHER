import { SIGNAL_KEYS, SIGNAL_LABELS, type SignalKey } from './signals';

/** Logical canvas of the mockup. Everything is drawn in these units and scaled to the available width. */
export const CANVAS = { width: 360, height: 314, cx: 180, cy: 155 } as const;

/** Node ring: an ellipse around the nucleus, 8 nodes every 45 degrees, rotated by 22.5 degrees so none sits on the vertical axis. */
export const RING = { rx: 136, ry: 126, startDeg: -67.5 } as const;

export interface Point {
  x: number;
  y: number;
}

export const NODE_POINTS: Record<SignalKey, Point> = Object.fromEntries(
  SIGNAL_KEYS.map((key, index) => {
    const angle = ((RING.startDeg + index * 45) * Math.PI) / 180;
    return [key, { x: CANVAS.cx + RING.rx * Math.cos(angle), y: CANVAS.cy + RING.ry * Math.sin(angle) }];
  }),
) as Record<SignalKey, Point>;

/** Visual constants of a node, in dp. */
export const NODE = { mark: 34, gap: 3, labelFont: 11, labelLineHeight: 1.18, minTouch: 44, maxFontScale: 1.3, pad: 4 } as const;

/** JetBrains Mono advance width is 0.6 em. */
const MONO_ADVANCE = 0.6;
const LONGEST_LABEL = Math.max(...SIGNAL_KEYS.map((key) => SIGNAL_LABELS[key].length));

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
export function nodeRects(width: number, fontScale: number): Record<SignalKey, Rect> {
  const scale = width / CANVAS.width;
  const fs = effectiveLabelScale(fontScale);
  const boxWidth = Math.max(NODE.minTouch, Math.ceil(LONGEST_LABEL * MONO_ADVANCE * NODE.labelFont * fs) + NODE.pad);
  const boxHeight = Math.max(NODE.minTouch, Math.ceil(NODE.mark + NODE.gap + NODE.labelFont * NODE.labelLineHeight * fs));
  const out = {} as Record<SignalKey, Rect>;
  for (const key of SIGNAL_KEYS) {
    const p = NODE_POINTS[key];
    out[key] = { left: p.x * scale - boxWidth / 2, top: p.y * scale - NODE.mark / 2, width: boxWidth, height: boxHeight };
  }
  return out;
}

/** Height of the field: the 360x314 aspect, grown when large labels need more room below the lowest node. */
export function fieldHeight(width: number, fontScale: number): number {
  const base = (width * CANVAS.height) / CANVAS.width;
  const lowest = Math.max(...Object.values(nodeRects(width, fontScale)).map((r) => r.top + r.height));
  return Math.max(base, Math.ceil(lowest + 4));
}

export function rectsOverlap(a: Rect, b: Rect, gap = 0): boolean {
  return a.left < b.left + b.width + gap && b.left < a.left + a.width + gap && a.top < b.top + b.height + gap && b.top < a.top + a.height + gap;
}

/** Width of the field for a window width: screen gutters (16 dp each side) and the panel's 1 dp border. */
export function fieldWidthFor(windowWidth: number): number {
  return windowWidth - 2 * 16 - 2;
}
