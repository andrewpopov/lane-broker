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
  for (const name of ['test-run.sh', 'failed-files-reporter.js', 'ran-files-reporter.js']) fs.copyFileSync(path.join(root, 'scripts', name), path.join(dir, 'scripts', name));
  fs.mkdirSync(path.join(dir, 'tests/helpers'), { recursive: true });
  fs.writeFileSync(path.join(dir, 'tests/helpers/hermetic-host.js'), '');
  for (const [name, body] of Object.entries(files)) fs.writeFileSync(path.join(dir, 'tests', name), body);
  return dir;
}

const run = (dir, names, retry = true, env = {}) => spawnSync('sh', ['scripts/test-run.sh', ...names.map((n) => `tests/${n}`)], {
  cwd: dir, encoding: 'utf8', env: { PATH: process.env.PATH, LANE_BROKER_TEST_CONCURRENCY: '2', ...(retry ? { LANE_BROKER_RETRY_FAILED: '1' } : {}), ...env },
});

test('a file red once and green on its retry passes the run and is named FLAKY; the green file beside it is not re-run', (t) => {
  const dir = checkout(t, { 'a.test.js': flaky('a'), 'ok.test.js': "import { test } from 'node:test'; test('ok', () => {});\n" });
  const r = run(dir, ['a.test.js', 'ok.test.js']);
  assert.equal(r.status, 0, r.stdout + r.stderr);
  assert.match(r.stdout, /^test-run: retrying once, the failed files only: tests\/a\.test\.js$/m);
  assert.match(r.stdout, /^test-run: FLAKY \(red, then green on retry\): tests\/a\.test\.js$/m);
});

const RAN = /^train-ran-files:.*$/m;
const named = (r) => r.stdout.match(/^train-ran-files:.*$/gm) ?? [];
test('only a run green at once names its files for the train; a red one and one green on a retry do not', (t) => {
  const OK = "import { test } from 'node:test'; test('ok', () => {});\n";
  const dir = checkout(t, { 'ok.test.js': OK, 'ok2.test.js': OK, 'a.test.js': flaky('a'), 'b.test.js': FAILS });
  assert.deepEqual(named(run(dir, ['ok.test.js', 'ok2.test.js'])), ['train-ran-files: tests/ok.test.js tests/ok2.test.js']);
  assert.doesNotMatch(run(dir, ['ok.test.js', 'b.test.js']).stdout, RAN);
  const retried = run(dir, ['a.test.js', 'ok.test.js']);
  assert.equal(retried.status, 0, retried.stdout + retried.stderr);
  assert.doesNotMatch(retried.stdout, RAN);
});

test('a green run names only the files whose every test ran', (t) => {
  const T = "import { describe, it, test } from 'node:test';\n";
  const dir = checkout(t, {
    'ok.test.js': `${T}describe('s', () => { it('ok', () => {}); });\n`,
    'skip.test.js': `${T}test('ok', () => {}); test.skip('no db', () => {});\n`,
    'suite.test.js': `${T}test('ok', () => {}); describe.skip('s', () => { it('x', () => {}); });\n`,
    'inside.test.js': `${T}test('ok', () => {}); test('x', (c) => c.skip());\n`,
    'todo.test.js': `${T}test('ok', () => {}); test('x', { todo: true }, () => {});\n`,
    'empty.test.js': '',
  });
  const r = run(dir, ['ok.test.js', 'skip.test.js', 'suite.test.js', 'inside.test.js', 'todo.test.js', 'empty.test.js']);
  assert.equal(r.status, 0, r.stdout + r.stderr);
  assert.deepEqual(named(r), ['train-ran-files: tests/ok.test.js']);
});

test('a file that ends green before its last test is not named', (t) => {
  const dir = checkout(t, {
    'ok.test.js': "import { test } from 'node:test'; test('ok', () => {});\n",
    'exit.test.js': "import { test } from 'node:test'; test('ok', () => {}); test('x', async () => { await new Promise((r) => setTimeout(r, 500)); process.exit(0); }); test('y', () => {});\n",
  });
  const r = run(dir, ['ok.test.js', 'exit.test.js']);
  assert.equal(r.status, 0, r.stdout + r.stderr);
  assert.deepEqual(named(r), ['train-ran-files: tests/ok.test.js']);
});

test('a run whose environment can hide tests names nothing', (t) => {
  const dir = checkout(t, { 'ok.test.js': "import { test } from 'node:test'; test('ok', () => {}); test('blocked', () => {});\n" });
  const r = run(dir, ['ok.test.js'], true, { NODE_OPTIONS: '--test-skip-pattern=blocked' });
  assert.equal(r.status, 0, r.stdout + r.stderr);
  assert.deepEqual(named(r), []);
});

test('a test file that takes a skipped test from another test file is not named', (t) => {
  const dir = checkout(t, {
    'a.test.js': "import { test } from 'node:test'; import { more } from './b.test.js'; test('own', () => {}); more();\n",
    'b.test.js': "import { test } from 'node:test'; export const more = () => test.skip('x', () => {}); test('b', () => {});\n",
  });
  const r = run(dir, ['a.test.js']);
  assert.equal(r.status, 0, r.stdout + r.stderr);
  assert.deepEqual(named(r), []);
});

// Node 26 says which test file ran a helper's test; before that the skip cannot be traced, so no file is named.
test('a file whose helper-defined test is skipped is not named', (t) => {
  const dir = checkout(t, {
    'ok.test.js': "import { test } from 'node:test'; test('ok', () => {});\n",
    'h.test.js': "import { test } from 'node:test'; import { suite } from './helpers/suite.js'; test('own', () => {}); suite();\n",
  });
  fs.writeFileSync(path.join(dir, 'tests/helpers/suite.js'), "import { test } from 'node:test'; export const suite = () => test.skip('x', () => {});\n");
  const r = run(dir, ['ok.test.js', 'h.test.js']);
  assert.equal(r.status, 0, r.stdout + r.stderr);
  assert.deepEqual(named(r), Number(process.versions.node.split('.')[0]) >= 26 ? ['train-ran-files: tests/ok.test.js'] : []);
});

test('a green run given a file name that is a glob pattern names nothing', (t) => {
  const OK = "import { test } from 'node:test'; test('ok', () => {});\n";
  const r = run(checkout(t, { 'ok.test.js': OK, '[xy].test.js': FAILS }), ['[xy].test.js', 'ok.test.js']);
  assert.equal(r.status, 0, r.stdout + r.stderr);
  assert.doesNotMatch(r.stdout, RAN);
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
