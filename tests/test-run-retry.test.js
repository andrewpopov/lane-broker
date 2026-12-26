import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { makeTmpDir } from './helpers/tmp.js';

const root = path.resolve(import.meta.dirname, '..');
const FAILS = "import { test } from 'node:test'; test('always', () => { throw new Error('always red'); });\n";
// Red on its first run in this checkout, green after: the marker sits beside the checkout, not in a temp dir of its own.
const flaky = (name) => `import fs from 'node:fs'; import { test } from 'node:test';
test('${name}', () => { const m = new URL('../${name}.ran', import.meta.url); if (!fs.existsSync(m)) { fs.writeFileSync(m, ''); throw new Error('first run'); } });\n`;

function checkout(t, files) {
  const dir = makeTmpDir('test-run-', t);
  fs.mkdirSync(path.join(dir, 'scripts'));
  for (const name of ['test-run.sh', 'failed-files-reporter.js']) fs.copyFileSync(path.join(root, 'scripts', name), path.join(dir, 'scripts', name));
  fs.mkdirSync(path.join(dir, 'tests/helpers'), { recursive: true });
  fs.writeFileSync(path.join(dir, 'tests/helpers/hermetic-host.js'), '');
  for (const [name, body] of Object.entries(files)) fs.writeFileSync(path.join(dir, 'tests', name), body);
  return dir;
}

const run = (dir, names, retry = true, prefix = '') => spawnSync('sh', ['scripts/test-run.sh', ...names.map((n) => `${prefix}tests/${n}`)], {
  cwd: dir, encoding: 'utf8', env: { PATH: process.env.PATH, LANE_BROKER_TEST_CONCURRENCY: '2', ...(retry ? { LANE_BROKER_RETRY_FAILED: '1' } : {}) },
});

test('a file red once and green on its retry passes the run and is named FLAKY; the green file beside it is not re-run', (t) => {
  const dir = checkout(t, { 'a.test.js': flaky('a'), 'ok.test.js': "import { test } from 'node:test'; test('ok', () => {});\n" });
  const r = run(dir, ['a.test.js', 'ok.test.js']);
  assert.equal(r.status, 0, r.stdout + r.stderr);
  assert.match(r.stdout, /^test-run: retrying once, the failed files only: tests\/a\.test\.js$/m);
  assert.match(r.stdout, /^test-run: FLAKY \(red, then green on retry\): tests\/a\.test\.js$/m);
});

const ranLines = (r) => (r.stdout.match(/^train-ran-files:.*$/gm) ?? []);

test('a named run lists the files that finished, red or green; a run of the whole shard lists none', (t) => {
  const dir = checkout(t, { 'ok.test.js': "import { test } from 'node:test'; test('ok', () => {});\n", 'red.test.js': FAILS });
  assert.deepEqual(ranLines(run(dir, ['red.test.js', 'ok.test.js'])), ['train-ran-files: tests/ok.test.js tests/red.test.js']);
  assert.deepEqual(ranLines(run(dir, ['ok.test.js'])), ['train-ran-files: tests/ok.test.js']);
  fs.writeFileSync(path.join(dir, 'scripts/test-files.js'), "console.log('tests/ok.test.js');\n");
  const whole = run(dir, []);
  assert.equal(whole.status, 0, whole.stdout + whole.stderr);
  assert.deepEqual(ranLines(whole), []);
});

test('a runner killed after a flaky file keeps its exit code: no retry turns it green, and the file that never finished is not listed', (t) => {
  const dir = checkout(t, {
    'a.test.js': flaky('a'),
    'z.test.js': "import { test } from 'node:test'; test('kills the runner', async () => { await new Promise((done) => setTimeout(done, 3000)); process.kill(process.ppid, 'SIGKILL'); });\n",
  });
  const r = run(dir, ['a.test.js', 'z.test.js']);
  assert.equal(r.status, 137, r.stdout + r.stderr);
  assert.doesNotMatch(r.stdout, /retrying once|FLAKY/);
  assert.ok(ranLines(r).every((line) => !line.includes('z.test.js')), r.stdout);
});

const OK = "import { test } from 'node:test'; test('ok', () => {});\n";
const GUARD = 'zz-tmp-leak-guard.test.js';

test('a test file killed before it reports stops the retry of a flaky file beside it', (t) => {
  const dir = checkout(t, { 'a.test.js': flaky('a'), 'z.test.js': "process.kill(process.pid, 'SIGKILL');\n" });
  const r = run(dir, ['a.test.js', 'z.test.js']);
  assert.equal(r.status, 1, r.stdout + r.stderr);
  assert.match(r.stdout, /^test-run: no result for tests\/z\.test\.js$/m);
  assert.doesNotMatch(r.stdout, /retrying once|FLAKY/);
});

for (const [name, body, status] of [['red', FAILS, 1], ['killed', "process.kill(process.ppid, 'SIGKILL'); setTimeout(() => {}, 5000);\n", 137]]) {
  test(`a ${name} leak guard is not hidden by a flaky file that would pass on retry`, (t) => {
    const r = run(checkout(t, { 'a.test.js': flaky('a'), [GUARD]: body }), ['a.test.js', GUARD]);
    assert.equal(r.status, status, r.stdout + r.stderr);
    assert.doesNotMatch(r.stdout, /retrying once|FLAKY/);
  });
}

test('a leak guard whose tests pass but whose process fails is not hidden by a flaky file', (t) => {
  const r = run(checkout(t, { 'a.test.js': flaky('a'), [GUARD]: `${OK}process.exitCode = 1;\n` }), ['a.test.js', GUARD]);
  assert.equal(r.status, 1, r.stdout + r.stderr);
  assert.doesNotMatch(r.stdout, /FLAKY/);
});

test('a file whose tests pass but whose process fails is not hidden by a flaky file', (t) => {
  const r = run(checkout(t, { 'a.test.js': flaky('a'), 'p.test.js': `${OK}process.exitCode = 1;\n` }), ['a.test.js', 'p.test.js']);
  assert.equal(r.status, 1, r.stdout + r.stderr);
  assert.doesNotMatch(r.stdout, /FLAKY/);
});

test('a missing file named beside a green one fails the run and lists nothing', (t) => {
  const r = run(checkout(t, { 'ok.test.js': OK }), ['ok.test.js', 'gone.test.js']);
  assert.equal(r.status, 1, r.stdout + r.stderr);
  assert.match(r.stdout, /^test-run: no such file tests\/gone\.test\.js$/m);
  assert.deepEqual(ranLines(r), []);
});

test('a green file with no tests, and a path given as ./, do not stop the retry of a flaky file', (t) => {
  const r = run(checkout(t, { 'a.test.js': flaky('a'), 'empty.test.js': 'export {};\n' }), ['a.test.js', 'empty.test.js'], true, './');
  assert.equal(r.status, 0, r.stdout + r.stderr);
  assert.deepEqual(ranLines(r), ['train-ran-files: tests/a.test.js tests/empty.test.js']);
});

test('a file killed on its retry keeps the run red', (t) => {
  const body = `import fs from 'node:fs'; import { test } from 'node:test';
const m = new URL('../k.ran', import.meta.url); if (fs.existsSync(m)) process.kill(process.pid, 'SIGKILL');
test('k', () => { fs.writeFileSync(m, ''); throw new Error('first run'); });\n`;
  const r = run(checkout(t, { 'k.test.js': body }), ['k.test.js']);
  assert.equal(r.status, 1, r.stdout + r.stderr);
  assert.doesNotMatch(r.stdout, /FLAKY/);
});

test('a named leak guard is listed, and a flaky file beside a green guard is still retried', (t) => {
  const r = run(checkout(t, { 'a.test.js': flaky('a'), [GUARD]: OK }), ['a.test.js', GUARD]);
  assert.equal(r.status, 0, r.stdout + r.stderr);
  assert.deepEqual(ranLines(r), [`train-ran-files: tests/a.test.js tests/${GUARD}`]);
});

test('a runner that never started lists nothing', (t) => {
  const dir = checkout(t, { 'ok.test.js': "import { test } from 'node:test'; test('ok', () => {});\n" });
  fs.rmSync(path.join(dir, 'tests/helpers/hermetic-host.js'));
  const r = run(dir, ['ok.test.js']);
  assert.notEqual(r.status, 0);
  assert.deepEqual(ranLines(r), []);
});

test('a file red on its retry too fails the run', (t) => {
  const r = run(checkout(t, { 'b.test.js': FAILS }), ['b.test.js']);
  assert.equal(r.status, 1);
  assert.match(r.stdout, /retrying once, the failed files only: tests\/b\.test\.js/);
  assert.doesNotMatch(r.stdout, /FLAKY/);
});

test('more than 3 failed files are not a flake: nothing is retried', (t) => {
  const names = ['c1', 'c2', 'c3', 'c4'].map((n) => `${n}.test.js`);
  const r = run(checkout(t, Object.fromEntries(names.map((n) => [n, FAILS]))), names);
  assert.equal(r.status, 1);
  assert.doesNotMatch(r.stdout, /retrying once/);
});

test('without LANE_BROKER_RETRY_FAILED (npm test) a red file is not retried', (t) => {
  const r = run(checkout(t, { 'd.test.js': flaky('d') }), ['d.test.js'], false);
  assert.equal(r.status, 1);
  assert.doesNotMatch(r.stdout, /retrying once/);
});

test('a flaky test defined in a helper retries the test file that called the helper, not the helper', (t) => {
  const dir = checkout(t, { 'e.test.js': "import { suite } from './helpers/suite.js'; suite();\n" });
  fs.writeFileSync(path.join(dir, 'tests/helpers/suite.js'), flaky('e').replace("test('e',", "export const suite = () => test('e',"));
  const r = run(dir, ['e.test.js']);
  assert.equal(r.status, 0, r.stdout + r.stderr);
  assert.match(r.stdout, /^test-run: FLAKY \(red, then green on retry\): tests\/e\.test\.js$/m);
});
