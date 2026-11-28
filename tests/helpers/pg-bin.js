import fs from 'node:fs';
import path from 'node:path';

// LANE_TEST_PG_BIN pins the Postgres under test (e.g. /usr/lib/postgresql/17/bin); when set, nothing else is tried,
// so a run meant for PG17 can never silently test whatever else is installed. Newest first, kegs before the generic bin dirs.
export const BIN_DIRS = process.env.LANE_TEST_PG_BIN
  ? [process.env.LANE_TEST_PG_BIN]
  : [
    '/opt/homebrew/opt/postgresql@17/bin', '/usr/local/opt/postgresql@17/bin',
    '/opt/homebrew/opt/postgresql@16/bin', '/usr/local/opt/postgresql@16/bin',
    '/usr/lib/postgresql/18/bin', '/usr/lib/postgresql/17/bin', '/usr/lib/postgresql/16/bin',
    '/opt/homebrew/bin', '/usr/local/bin',
  ];

/** The first directory holding every binary the disposable-Postgres tests run, or null. No dependencies, so a preflight can import it when the code under test is broken. */
export function findBin() {
  for (const dir of BIN_DIRS) {
    if (['initdb', 'pg_ctl', 'postgres', 'psql'].every((b) => fs.existsSync(path.join(dir, b)))) return dir;
  }
  return null;
}

/** LANE_TEST_REQUIRE_PG=1 (exported by scripts/train-gate.sh) turns "no postgres found" from a skip into a failure. */
export const PG_REQUIRED = process.env.LANE_TEST_REQUIRE_PG === '1';
