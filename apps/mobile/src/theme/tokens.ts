/**
 * Design tokens copied from the web dashboard (src/m3m3/dashboard/static/styles.css):
 *   :root                       -> darkTokens
 *   :root[data-theme="light"]   -> lightTokens
 *   .component-*{color:var(--x)} -> componentTokenName
 * __tests__/theme-parity.test.ts parses the CSS and fails if anything here diverges.
 * Keys are the CSS custom-property names in camelCase (--panel-2 -> panel2, --line-bright -> lineBright).
 */

export interface ColorTokens {
  canvas: string;
  panel: string;
  panel2: string;
  panel3: string;
  line: string;
  lineBright: string;
  text: string;
  muted: string;
  faint: string;
  cyan: string;
  blue: string;
  green: string;
  amber: string;
  red: string;
  magenta: string;
  violet: string;
}

export type TokenName = keyof ColorTokens;

export const darkTokens: ColorTokens = {
  canvas: '#06090d',
  panel: '#0a1118',
  panel2: '#0d1721',
  panel3: '#111e29',
  line: '#183142',
  lineBright: '#1c5365',
  text: '#e8f4f7',
  muted: '#7592a0',
  faint: '#496370',
  cyan: '#2ee8dc',
  blue: '#3ca8ff',
  green: '#30e79b',
  amber: '#ffbd4a',
  red: '#ff5573',
  magenta: '#e05cff',
  violet: '#9b7cff',
};

export const lightTokens: ColorTokens = {
  canvas: '#edf4f7',
  panel: '#f9fcfd',
  panel2: '#f1f7f9',
  panel3: '#e9f2f5',
  line: '#c8dce4',
  lineBright: '#72afc0',
  text: '#102936',
  muted: '#587382',
  faint: '#8ca2ad',
  cyan: '#008f91',
  blue: '#0879d1',
  green: '#009e6f',
  amber: '#b86d00',
  red: '#dc3154',
  magenta: '#b12dba',
  violet: '#7655d6',
};

/** Which colour token each component card uses (the web's `.component-<name>` classes). */
export const componentTokenName = {
  market: 'green',
  liquidity: 'green',
  activity: 'amber',
  decision: 'amber',
  holder: 'blue',
  wallet: 'blue',
  developer: 'magenta',
  lineage: 'magenta',
  migration: 'violet',
  security: 'violet',
  fusion: 'cyan',
  risk: 'red',
} as const satisfies Record<string, TokenName>;

export type ComponentName = keyof typeof componentTokenName;

export function componentColor(tokens: ColorTokens, name: ComponentName): string {
  return tokens[componentTokenName[name]];
}

/** Colour token of a component by name; a component the app does not know is neutral (`muted`). */
export function componentColorName(name: string): TokenName {
  return (componentTokenName as Record<string, TokenName>)[name] ?? 'muted';
}

export type ThemeMode = 'dark' | 'light';
export type ThemePreference = ThemeMode | 'system';

export const themes: Record<ThemeMode, ColorTokens> = { dark: darkTokens, light: lightTokens };

/** Layout constants. Sizes are in dp/sp; the dashboard's 6-8 px type is not legible on a phone. */
export const layout = {
  radius: 6,
  minTouch: 48,
  gutter: 16,
  font: { xs: 12, sm: 13, md: 15, lg: 18, xl: 22 },
  maxFontScale: 1.6,
} as const;

export const fontFamily = {
  regular: 'JetBrainsMono-Regular',
  bold: 'JetBrainsMono-Bold',
} as const;
