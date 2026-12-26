import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { makeTmpDir } from './helpers/tmp.js';

const RED = /✗ pre-push: .*\bFAILED\b|\bgate FAILED\b/m;
const root = path.resolve(import.meta.dirname, '..');

// A checkout stand-in: the real scripts and tests, with an `npm` that only reports what the gate exported to it.
// Copied, not symlinked: a symlinked script makes process.argv[1] differ from import.meta.url and would hide a broken main-module guard.
function gate(t, tier, pgBin, { env: extraEnv = {}, edit, npm = '' } = {}) {
  const dir = makeTmpDir('tg-', t);
  for (const name of ['scripts', 'tests', 'package.json']) fs.cpSync(path.join(root, name), path.join(dir, name), { recursive: true });
  if (fs.existsSync(path.join(root, 'node_modules'))) fs.symlinkSync(path.join(root, 'node_modules'), path.join(dir, 'node_modules'));
  edit?.(dir);
  fs.mkdirSync(path.join(dir, 'bin'));
  fs.writeFileSync(path.join(dir, 'bin/npm'), `#!/bin/sh\necho "npm REQUIRE_PG=$LANE_TEST_REQUIRE_PG $*"\n${npm}\n`, { mode: 0o755 });
  const env = { PATH: `${path.join(dir, 'bin')}:${path.dirname(process.execPath)}:/usr/bin:/bin`, LANE_TEST_PG_BIN: pgBin, ...extraEnv };
  return spawnSync('sh', ['scripts/train-gate.sh', ...(tier ? [tier] : [])], { cwd: dir, encoding: 'utf8', env });
}

const noPostgres = (t) => makeTmpDir('nopg-', t);

for (const tier of ['', 'heavy']) {
  test(`the ${tier || 'default'} tier exports LANE_TEST_REQUIRE_PG and stops as infra (78, no red line) when pg is missing`, (t) => {
    const r = gate(t, tier, noPostgres(t));
    assert.match(r.stdout, /npm REQUIRE_PG=1 ci /);
    assert.equal(r.status, 78);
    assert.match(r.stdout, /^train-gate\.sh: INFRA missing requirement pg on /m);
    assert.doesNotMatch(r.stdout + r.stderr, RED);
  });
}

test('the default tier goes on to its step when pg is present', (t) => {
  const dir = noPostgres(t);
  for (const bin of ['initdb', 'pg_ctl', 'postgres', 'psql']) fs.writeFileSync(path.join(dir, bin), '');
  const r = gate(t, '', dir);
  assert.equal(r.status, 0);
  assert.match(r.stdout, /npm REQUIRE_PG=1 run verify/);
});

test('a rerun of one pg file with no pg is infra (78, no red line); a file with no requirement goes on to test-shard', (t) => {
  const rerun = (file) => ({ TRAIN_RERUN_FAILED: '1', TRAIN_FAILED_FILES: `${file}\n` });
  const infra = gate(t, '', noPostgres(t), { env: rerun('tests/lane-schema.test.js') });
  assert.equal(infra.status, 78);
  assert.doesNotMatch(infra.stdout + infra.stderr, RED);
  const plain = gate(t, '', noPostgres(t), { env: rerun('tests/config.test.js'), edit: (dir) => fs.writeFileSync(path.join(dir, 'scripts/test-run.sh'), 'echo "test-run $*"\n') });
  assert.equal(plain.status, 0);
  assert.match(plain.stdout, /npm REQUIRE_PG=1 run lint/);
  assert.match(plain.stdout, /^test-run tests\/config\.test\.js$/m);
});

for (const [name, runExit, lintExit, status, line] of [
  ['green', 0, 0, 0, true],
  ['red', 1, 0, 1, true],
  ['a runner that broke', 2, 0, 1, false],
  ['a failed lint', 0, 1, 1, false],
]) {
  test(`a hinted rerun names the files it ran on train-ran-files only when they ran: ${name}`, (t) => {
    const files = ['tests/config.test.js', 'tests/admission-integration.test.js'];
    const r = gate(t, '', noPostgres(t), {
      env: { TRAIN_RERUN_FAILED: '1', TRAIN_FAILED_FILES: `${files.join('\n')}\n`, LINT_EXIT: String(lintExit) },
      edit: (dir) => fs.writeFileSync(path.join(dir, 'scripts/test-run.sh'), `exit ${runExit}\n`),
      npm: 'case "$*" in "run lint") exit "$LINT_EXIT" ;; esac',
    });
    assert.equal(r.status, status, r.stdout + r.stderr);
    assert.deepEqual(r.stdout.match(/^train-ran-files:.*$/gm) ?? [], line ? [`train-ran-files: ${files.join(' ')}`] : []);
  });
}

test('a preflight that crashes is red, not infra', (t) => {
  const r = gate(t, '', noPostgres(t), { edit: (dir) => fs.appendFileSync(path.join(dir, 'tests/helpers/pg-bin.js'), '\nthrow new Error("boom");\n') });
  assert.equal(r.status, 1);
  assert.match(r.stdout, /gate FAILED: requirements preflight exited 1/);
});

test('an unknown requirement name is red, not infra', (t) => {
  const r = gate(t, '', noPostgres(t), { edit: (dir) => fs.writeFileSync(path.join(dir, 'tests/config.test.js'), `// @requires pgg\n${fs.readFileSync(path.join(dir, 'tests/config.test.js'), 'utf8')}`) });
  assert.equal(r.status, 1);
  assert.match(r.stdout, /gate FAILED: unknown requirement pgg in tests\/config\.test\.js/);
});
