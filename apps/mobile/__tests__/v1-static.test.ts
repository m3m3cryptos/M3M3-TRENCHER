import * as fs from 'fs';
import * as path from 'path';

import { DATA_ROUTES, LIMITS, MAX_ADMISSION_OFFSET } from '../src/api/types';

const FILES = [
  'app/(tabs)/admission.tsx',
  'app/results.tsx',
  'src/ui/Certification.tsx',
  'src/ui/v1.tsx',
  'src/data/certification.ts',
  'src/data/coverage.ts',
  'src/data/dataState.ts',
  'src/data/modelV1.ts',
  'src/data/parsersV1.ts',
];
const read = (f: string) => fs.readFileSync(path.resolve(__dirname, '..', f), 'utf8');

describe('V1 screens', () => {
  it('never use the words profitability / profit / ganancia / beneficio / rentabilidad in code or strings', () => {
    const banned = /profit|rentabilidad|ganancia|beneficio/i;
    for (const f of FILES) expect(read(f)).not.toMatch(banned);
    const es = read('src/i18n/es.ts');
    const block = es.slice(es.indexOf('  admission: {'), es.indexOf('  home: {'));
    expect(block).not.toMatch(banned);
  });

  it('read only through useEndpoint: no direct request calls, no timers, no non-GET', () => {
    for (const f of FILES) {
      const src = read(f);
      expect(src).not.toMatch(/\.request\(/);
      expect(src).not.toMatch(/setInterval|setTimeout/);
      expect(src).not.toMatch(/method:\s*['"](POST|PUT|PATCH|DELETE)/);
      expect(src).not.toMatch(/\/api\/v1/);
    }
  });

  it('declares the V1 routes and bounds', () => {
    expect(DATA_ROUTES.admissions).toBe('/api/v1/admissions');
    expect(DATA_ROUTES.referenceCoverage).toBe('/api/v1/reference-coverage');
    expect(LIMITS.admissions).toEqual({ default: 20, max: 100 });
    expect(MAX_ADMISSION_OFFSET).toBe(10_000);
  });
});
