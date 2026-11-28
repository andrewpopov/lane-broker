import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { makeTmpDir } from './helpers/tmp.js';

// The train's redPattern (merge-train DEFAULT_RED_PATTERN): any output line matching it turns an exit into a red verdict.
const RED = /✗ pre-push: .*\bFAILED\b|\bgate FAILED\b/m;
const root = path.resolve(import.meta.dirname, '..');
const tagged = 'tests/lane-schema.test.js';
const untagged = 'tests/config.test.js';

function preflight(files, pgBin) {
  return spawnSync(process.execPath, ['scripts/check-requirements.js', ...files], { cwd: root, encoding: 'utf8', env: { ...process.env, LANE_TEST_PG_BIN: pgBin } });
}

function emptyDir(t) {
  return makeTmpDir('req-', t);
}

test('the red pattern matches a real gate failure, so the infra assertions below can fail', (t) => {
  assert.match('gate FAILED: `npm run verify` exited non-zero.', RED);
  assert.match('✗ pre-push: suite FAILED', RED);
});

test('a file that needs pg on a host with no postgres exits 78 and prints no red line', (t) => {
  const r = preflight([tagged], emptyDir(t));
  assert.equal(r.status, 78);
  assert.equal(r.stdout.trim(), `train-gate.sh: INFRA missing requirement pg on ${os.hostname()}`);
  assert.doesNotMatch(r.stdout + r.stderr, RED);
});

test('a file that needs openssl on a host without it exits 78 and prints no red line', (t) => {
  const file = path.join(emptyDir(t), 'tls.test.js');
  fs.writeFileSync(file, '// @requires openssl\n');
  const r = spawnSync(process.execPath, ['scripts/check-requirements.js', file], { cwd: root, encoding: 'utf8', env: { PATH: emptyDir(t) } });
  assert.equal(r.status, 78, r.stdout + r.stderr);
  assert.match(r.stdout, /INFRA missing requirement openssl/);
  assert.doesNotMatch(r.stdout + r.stderr, RED);
});

test('files that need nothing pass without postgres', (t) => {
  assert.equal(preflight([untagged], emptyDir(t)).status, 0);
});

test('a pinned directory holding initdb, pg_ctl, postgres and psql satisfies pg', (t) => {
  const dir = emptyDir(t);
  for (const bin of ['initdb', 'pg_ctl', 'postgres', 'psql']) fs.writeFileSync(path.join(dir, bin), '');
  assert.equal(preflight([tagged], dir).status, 0);
});

test('run through a symlinked scripts directory, the preflight still checks (the main-module guard resolves symlinks)', (t) => {
  const link = path.join(emptyDir(t), 'scripts');
  fs.symlinkSync(path.join(root, 'scripts'), link);
  const r = spawnSync(process.execPath, [path.join(link, 'check-requirements.js'), path.join(root, tagged)], { cwd: root, encoding: 'utf8', env: { ...process.env, LANE_TEST_PG_BIN: emptyDir(t) } });
  assert.equal(r.status, 78);
});

test('an unknown requirement name is a hard error, not infra', (t) => {
  const dir = emptyDir(t);
  const file = path.join(dir, 'typo.test.js');
  fs.writeFileSync(file, '// @requires pgg\n');
  const r = preflight([file], emptyDir(t));
  assert.equal(r.status, 1);
  assert.equal(r.stdout.trim(), `gate FAILED: unknown requirement pgg in ${file}`);
});
