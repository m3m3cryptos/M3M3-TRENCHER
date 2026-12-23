import * as fs from 'fs';
import * as path from 'path';

import { componentTokenName, darkTokens, lightTokens } from '../src/theme/tokens';

/**
 * Parity with the web dashboard: parses src/m3m3/dashboard/static/styles.css (repo root) and fails
 * if any colour token or component colour mapping in tokens.ts differs from the CSS.
 */

const CSS_PATH = path.resolve(__dirname, '../../../src/m3m3/dashboard/static/styles.css');
const css = fs.readFileSync(CSS_PATH, 'utf8');

function declarations(block: string): Map<string, string> {
  const map = new Map<string, string>();
  for (const m of block.matchAll(/--([a-z0-9-]+)\s*:\s*([^;]+);/gi)) {
    map.set(m[1] as string, (m[2] as string).trim());
  }
  return map;
}

function camel(name: string): string {
  return name.replace(/-([a-z0-9])/g, (_, c: string) => c.toUpperCase());
}

function hexVars(block: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [name, value] of declarations(block)) {
    if (/^#[0-9a-f]{3,8}$/i.test(value)) out[camel(name)] = value.toLowerCase();
  }
  return out;
}

const darkBlock = /:root\s*\{([^}]*)\}/.exec(css)?.[1];
const lightBlock = /:root\[data-theme="light"\]\s*\{([^}]*)\}/.exec(css)?.[1];

describe('theme parity with dashboard styles.css', () => {
  it('finds both theme blocks', () => {
    expect(darkBlock).toBeDefined();
    expect(lightBlock).toBeDefined();
  });

  it('dark tokens equal :root', () => {
    expect(darkTokens).toEqual(hexVars(darkBlock as string));
  });

  it('light tokens equal :root[data-theme="light"]', () => {
    expect(lightTokens).toEqual(hexVars(lightBlock as string));
  });

  it('every colour token is individually identical (clear failure messages)', () => {
    const dark = hexVars(darkBlock as string);
    const light = hexVars(lightBlock as string);
    for (const [key, value] of Object.entries(darkTokens)) expect({ theme: 'dark', key, value }).toEqual({ theme: 'dark', key, value: dark[key] });
    for (const [key, value] of Object.entries(lightTokens)) expect({ theme: 'light', key, value }).toEqual({ theme: 'light', key, value: light[key] });
  });

  it('both themes define the same keys and the requested 16 tokens exist', () => {
    expect(Object.keys(lightTokens).sort()).toEqual(Object.keys(darkTokens).sort());
    expect(Object.keys(darkTokens).sort()).toEqual(
      [
        'canvas', 'panel', 'panel2', 'panel3', 'line', 'lineBright', 'text', 'muted', 'faint',
        'cyan', 'blue', 'green', 'amber', 'red', 'magenta', 'violet',
      ].sort(),
    );
  });

  it('component colour mapping equals the .component-* rules', () => {
    const mapping: Record<string, string> = {};
    for (const rule of css.matchAll(/((?:\.component-[a-z]+\s*,?\s*)+)\{\s*color\s*:\s*var\(--([a-z0-9-]+)\)\s*!important\s*\}/g)) {
      for (const name of (rule[1] as string).matchAll(/\.component-([a-z]+)/g)) {
        mapping[name[1] as string] = camel(rule[2] as string);
      }
    }
    expect(Object.keys(mapping).length).toBeGreaterThanOrEqual(12);
    expect(componentTokenName).toEqual(mapping);
  });
});
