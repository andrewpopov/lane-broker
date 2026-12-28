import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { freshEnv, gitFixture, laneRun, writeGlobalConfig, writeRepoConfig } from './helpers.js';
import { makeTmpDir } from './helpers/tmp.js';
import { PACKAGE_FILE } from '../src/job-packages.js';
import { formatBytes, shellLine } from '../src/job.js';

const GIB = 1024 ** 3;

function fixture(t, { lane = { weight: 2, cpuCores: 2, remote: true }, origin = 'https://github.com/acme/widgets.git', limitMinutes = 15 } = {}) {
  const root = makeTmpDir('job-cli-', t);
  gitFixture(['init', '-q'], root);
  for (const file of ['tests/b.test.js', 'tests/a test.test.js', 'tests/sub/c.test.js']) {
    fs.mkdirSync(path.dirname(path.join(root, file)), { recursive: true });
    fs.writeFileSync(path.join(root, file), '\n');
  }
  writeRepoConfig(root, { version: 1, lanes: { 'job-deep': lane } });
  const packages = { top: { match: ['tests/*.test.js'] }, sub: { match: ['tests/sub/**/*.test.js'] } };
  fs.writeFileSync(path.join(root, PACKAGE_FILE), JSON.stringify({ version: 1, inventory: ['tests/**/*.test.js'], jobs: { deep: { lane: 'job-deep', limitMinutes, command: ['node', '--test', '{files}'], packages } } }));
  gitFixture(['add', '-A'], root);
  gitFixture(['commit', '-q', '-m', 'fixture'], root);
  if (origin) gitFixture(['remote', 'add', 'origin', origin], root);
  return root;
}

const run = (root, args, globalCfg = {}) => {
  const { env, home } = freshEnv();
  writeGlobalConfig(home, globalCfg);
  return laneRun(['job', ...args], { env, cwd: root });
};

test('lane job check exits 0 on a valid file', async (t) => {
  const result = await run(fixture(t), ['check', '--job', 'deep']);
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /deep: 2 packages cover/);
});

test('lane job plan prints the lane line, then each package with its files, limit and exact command', async (t) => {
  const result = await run(fixture(t, { lane: { weight: 2, cpuCores: 2, remote: true, maxConcurrent: 3 } }), ['plan', '--job', 'deep'], { defaultMemoryBytesPerWeight: 3 * GIB });
  assert.equal(result.code, 0, result.stderr);
  const lines = result.stdout.split('\n');
  assert.equal(lines[0], 'job deep (group job:acme/widgets:deep): lane job-deep, smallest grant 2 cores, memory 6 GiB, 3 tests per machine at a time');
  assert.deepEqual(lines.slice(2, 6), ['package top: 2 files, limit 15 min', '  tests/a test.test.js', '  tests/b.test.js', "  command: node --test 'tests/a test.test.js' tests/b.test.js"]);
  assert.ok(lines.includes('  command: node --test tests/sub/c.test.js'));
});

test('lane job plan --json carries the argv, one file per argument, and 1 test per machine by default', async (t) => {
  const result = await run(fixture(t), ['plan', '--job', 'deep', '--json']);
  assert.equal(result.code, 0, result.stderr);
  const plan = JSON.parse(result.stdout);
  assert.equal(plan.lane.perMachine, 1);
  assert.equal(plan.lane.memoryBytes, 2 * GIB);
  assert.deepEqual(plan.packages[0].command, ['node', '--test', 'tests/a test.test.js', 'tests/b.test.js']);
});

test('an ordinary problem exits 1 and names it', async (t) => {
  const result = await run(fixture(t, { limitMinutes: 20 }), ['check', '--job', 'deep']);
  assert.equal(result.code, 1);
  assert.match(result.stderr, /job "deep": limitMinutes 20 is over 15 and needs a "slow" reason/);
  const json = await run(fixture(t, { lane: { weight: 2, cpuCores: 2 } }), ['plan', '--job', 'deep', '--json']);
  assert.equal(json.code, 1);
  assert.equal(JSON.parse(json.stdout).ok, false);
});

test('a missing package file, an unknown job, no origin and a bad subcommand exit 64', async (t) => {
  const root = fixture(t);
  const unknownJob = await run(root, ['check', '--job', 'sweep']);
  assert.equal(unknownJob.code, 64);
  assert.match(unknownJob.stderr, /unknown job "sweep"/);
  const noOrigin = await run(fixture(t, { origin: null }), ['plan', '--job', 'deep']);
  assert.equal(noOrigin.code, 64);
  assert.match(noOrigin.stderr, /no origin/);
  const bad = await run(root, ['start', '--job', 'deep']);
  assert.equal(bad.code, 64);
  assert.match(bad.stderr, /unknown subcommand "start"; use check, plan, status or run/);
  assert.equal((await run(root, ['check'])).code, 64);
  fs.rmSync(path.join(root, PACKAGE_FILE));
  const missing = await run(root, ['plan', '--job', 'deep']);
  assert.equal(missing.code, 64);
  assert.match(missing.stderr, /cannot read/);
});

test('formatBytes and shellLine', () => {
  assert.equal(formatBytes(6 * GIB), '6 GiB');
  assert.equal(formatBytes(512 * 1024 ** 2), '512 MiB');
  assert.equal(shellLine(['node', "it's", 'a b']), `node 'it'\\''s' 'a b'`);
});
