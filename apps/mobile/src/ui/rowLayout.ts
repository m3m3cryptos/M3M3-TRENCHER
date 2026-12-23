/**
 * Layout decision for label/value rows (pure, unit tested).
 *
 * Labels must never break inside a word (A4 on-device bug: "Ru/n", "Direcci/ón"). The app font is monospaced
 * (JetBrains Mono, advance 0.6 em), so text width is predictable without measuring.
 */

export const MONO_ADVANCE_EM = 0.6;
/** Above this system font scale the row is always stacked (label above value). */
export const STACK_FONT_SCALE = 1.3;
/** A single value longer than this many characters is stacked. */
export const STACK_VALUE_CHARS = 28;
const COLUMN_GAP = 12;
/** The label column never takes more than this share of the row; the value gets the rest. */
const MAX_LABEL_SHARE = 0.5;

export type RowLayout = { mode: 'inline'; labelWidth: number } | { mode: 'stacked' };

export interface RowLayoutInput {
  label: string;
  /** Length of the displayed value (use a small number for chips). */
  valueLength: number;
  /** Longest unbreakable run in the value (words split on whitespace). Defaults to the value length. */
  valueLongestWord?: number;
  /** Row width in dp. */
  width: number;
  /** System font scale already capped by the app. */
  fontScale: number;
  labelFontSize: number;
  valueFontSize: number;
}

export function longestWord(text: string): number {
  return text.split(/\s+/).reduce((max, word) => Math.max(max, word.length), 0);
}

export function chooseRowLayout(input: RowLayoutInput): RowLayout {
  const { label, valueLength, width, fontScale } = input;
  const labelChar = input.labelFontSize * fontScale * MONO_ADVANCE_EM;
  const valueChar = input.valueFontSize * fontScale * MONO_ADVANCE_EM;
  if (fontScale >= STACK_FONT_SCALE || valueLength > STACK_VALUE_CHARS || width <= 0) return { mode: 'stacked' };

  // Column wide enough for the longest word (never split), at most the whole label on one line.
  const minLabel = Math.ceil(longestWord(label) * labelChar);
  const fullLabel = Math.ceil(label.length * labelChar);
  const cap = Math.floor(width * MAX_LABEL_SHARE);
  if (minLabel > cap) return { mode: 'stacked' };
  const labelWidth = Math.min(fullLabel, cap);

  const available = width - labelWidth - COLUMN_GAP;
  const wordNeed = (input.valueLongestWord ?? valueLength) * valueChar;
  if (available <= 0 || wordNeed > available) return { mode: 'stacked' };
  // Allow the value two lines at most beside the label; more reads better stacked.
  if (valueLength * valueChar > available * 2) return { mode: 'stacked' };
  return { mode: 'inline', labelWidth };
}
