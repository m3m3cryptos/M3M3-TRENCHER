import * as fs from 'fs';
import * as path from 'path';

/** The dashboard's own fixture, read from the repository root (not copied). */
export const ROOT_FIXTURE_PATH = path.resolve(__dirname, '../../../src/m3m3/dashboard/fixture_v1.json');

export const rootFixture = JSON.parse(fs.readFileSync(ROOT_FIXTURE_PATH, 'utf8')) as Record<string, any>;

/**
 * Responses of `FixtureReadModelV1` (what `m3m3-mobile-api --mode fixture` serves) for the endpoints that the
 * JSON file alone cannot produce: runs, activity, the token detail with component_panels, per-run status.
 */
export const apiFixture = JSON.parse(
  fs.readFileSync(path.resolve(__dirname, 'fixtures/mobile-api-fixture.json'), 'utf8'),
) as Record<string, any>;
