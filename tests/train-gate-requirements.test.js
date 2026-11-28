import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawnSync } from 'node:child_process';

const RED = /✗ pre-push: .*\bFAILED\b|\bgate FAILED\b/m;
const root = path.resolve(import.meta.dirname, '..');

// A checkout stand-in: the real scripts and tests, with an `npm` that only reports what the gate exported to it.
function gate(tier, pgBin) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'tg-'));
  fs.symlinkSync(path.join(root, 'scripts'), path.join(dir, 'scripts'));
  fs.symlinkSync(path.join(root, 'tests'), path.join(dir, 'tests'));
  fs.mkdirSync(path.join(dir, 'bin'));
  fs.writeFileSync(path.join(dir, 'bin/npm'), '#!/bin/sh\necho "npm REQUIRE_PG=$LANE_TEST_REQUIRE_PG $*"\n', { mode: 0o755 });
  const env = { PATH: `${path.join(dir, 'bin')}:${path.dirname(process.execPath)}:/usr/bin:/bin`, LANE_TEST_PG_BIN: pgBin };
  return spawnSync('sh', ['scripts/train-gate.sh', ...(tier ? [tier] : [])], { cwd: dir, encoding: 'utf8', env });
}

const noPostgres = () => fs.mkdtempSync(path.join(os.tmpdir(), 'nopg-'));

for (const tier of ['', 'heavy']) {
  test(`the ${tier || 'default'} tier exports LANE_TEST_REQUIRE_PG and stops as infra (78, no red line) when pg is missing`, () => {
    const r = gate(tier, noPostgres());
    assert.match(r.stdout, /npm REQUIRE_PG=1 ci /);
    assert.equal(r.status, 78);
    assert.match(r.stdout, /^train-gate\.sh: INFRA missing requirement pg on /m);
    assert.doesNotMatch(r.stdout + r.stderr, RED);
  });
}

test('the default tier goes on to its step when pg is present', () => {
  const dir = noPostgres();
  for (const bin of ['initdb', 'pg_ctl', 'postgres']) fs.writeFileSync(path.join(dir, bin), '');
  const r = gate('', dir);
  assert.equal(r.status, 0);
  assert.match(r.stdout, /npm REQUIRE_PG=1 run verify/);
});
