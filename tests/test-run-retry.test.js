import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { makeTmpDir } from './helpers/tmp.js';
import ranFiles from '../scripts/ran-files-reporter.js';

const root = path.resolve(import.meta.dirname, '..');
const LAST = 'zz-tmp-leak-guard.test.js';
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

const run = (dir, names, retry = true, env = {}) => spawnSync('sh', ['scripts/test-run.sh', ...names.map((n) => (n.startsWith('./') ? n : `tests/${n}`))], {
  cwd: dir, encoding: 'utf8', env: { PATH: process.env.PATH, LANE_BROKER_TEST_CONCURRENCY: '2', ...(retry ? { LANE_BROKER_RETRY_FAILED: '1' } : {}), ...env },
});

test('a file red once and green on its retry passes the run and is named FLAKY; the green file beside it is not re-run', (t) => {
  const dir = checkout(t, { 'a.test.js': flaky('a'), 'ok.test.js': "import { test } from 'node:test'; test('ok', () => {});\n" });
  const r = run(dir, ['a.test.js', 'ok.test.js']);
  assert.equal(r.status, 0, r.stdout + r.stderr);
  assert.match(r.stdout, /^test-run: retrying once, the failed files only: tests\/a\.test\.js$/m);
  assert.match(r.stdout, /^test-run: FLAKY \(red, then green on retry\): tests\/a\.test\.js$/m);
});

const OK = "import { test } from 'node:test'; test('ok', () => {});\n";
// Every test passes, then the process ends red: the file's summary is green.
const EXITS_RED = "import { test } from 'node:test'; test('ok', () => {}); process.on('exit', () => { process.exitCode = 1; });\n";
const RAN = /^train-ran-files:.*$/m;
const named = (r) => r.stdout.match(/^train-ran-files:.*$/gm) ?? [];
test('a run green at once and one red at the end name their files; one green on a retry does not', (t) => {
  const dir = checkout(t, { 'ok.test.js': OK, 'ok2.test.js': OK, 'a.test.js': flaky('a'), 'b.test.js': FAILS });
  assert.deepEqual(named(run(dir, ['ok.test.js', 'ok2.test.js'])), ['train-ran-files: tests/ok.test.js tests/ok2.test.js']);
  const red = run(dir, ['ok.test.js', 'b.test.js']);
  assert.equal(red.status, 1, red.stdout + red.stderr);
  assert.deepEqual(named(red), ['train-ran-files: tests/ok.test.js tests/b.test.js']);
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
  assert.match(r.stdout, /^test-run: retrying once, the failed files only: tests\/e\.test\.js$/m);
  assert.match(r.stdout, /^test-run: FLAKY \(red, then green on retry\): tests\/e\.test\.js$/m);
});

test('a file named with a leading ./ that stays red is not dropped beside a flaky one, and a green one named so is not retried', (t) => {
  const dir = checkout(t, { 'a.test.js': FAILS, 'b.test.js': flaky('b'), 'ok.test.js': OK });
  const r = run(dir, ['./tests/a.test.js', 'b.test.js', './tests/ok.test.js']);
  assert.equal(r.status, 1, r.stdout + r.stderr);
  assert.match(r.stdout, /^test-run: retrying once, the failed files only: tests\/a\.test\.js tests\/b\.test\.js$/m);
  assert.doesNotMatch(r.stdout, /FLAKY/);
});

test('a file that fails in a helper and then leaves with no summary is counted by its own name, and the helper never', (t) => {
  const dir = checkout(t, {
    'b.test.js': flaky('b'),
    'h.test.js': "import { test } from 'node:test'; import { suite } from './helpers/suite.js'; suite(); test('leaves', async () => { await new Promise((r) => setTimeout(r, 500)); process.exit(1); });\n",
  });
  fs.writeFileSync(path.join(dir, 'tests/helpers/suite.js'), "import { test } from 'node:test'; export const suite = () => test('red', () => { throw new Error('red'); });\n");
  const r = run(dir, ['b.test.js', 'h.test.js']);
  assert.equal(r.status, 1, r.stdout + r.stderr);
  assert.match(r.stdout, /^test-run: retrying once, the failed files only: tests\/b\.test\.js tests\/h\.test\.js$/m);
});

const red = (r, files) => {
  assert.equal(r.status, 1, r.stdout + r.stderr);
  assert.deepEqual(named(r), files.length ? [`train-ran-files: ${files.map((f) => `tests/${f}`).join(' ')}`] : []);
};

test('a red run with retry off names the red file and the green one', (t) => {
  const dir = checkout(t, { 'b.test.js': FAILS, 'ok.test.js': OK });
  red(run(dir, ['b.test.js', 'ok.test.js'], false), ['b.test.js', 'ok.test.js']);
});

test('red on the retry too: the files of the first run are named, the green one included', (t) => {
  const dir = checkout(t, { 'b.test.js': FAILS, 'ok.test.js': OK });
  const r = run(dir, ['b.test.js', 'ok.test.js']);
  assert.match(r.stdout, /retrying once, the failed files only: tests\/b\.test\.js$/m);
  red(r, ['b.test.js', 'ok.test.js']);
});

test('more than 3 red files are all named', (t) => {
  const names = ['c1', 'c2', 'c3', 'c4'].map((n) => `${n}.test.js`);
  red(run(checkout(t, Object.fromEntries(names.map((n) => [n, FAILS]))), names), names);
});

test('a red file with a test that did not finish, broke outside its tests or never reported is not named', (t) => {
  const T = "import { test } from 'node:test';\n";
  const files = {
    'ok.test.js': OK,
    'slow.test.js': `${T}test('red', () => { throw new Error('red'); }); test('slow', { timeout: 50 }, () => new Promise((r) => setTimeout(r, 1000)));\n`,
    'late.test.js': `${T}test('a', () => { setTimeout(() => { throw new Error('late'); }, 10); }); test('b', () => new Promise((r) => setTimeout(r, 300)));\n`,
    'exit.test.js': `${T}test('ok', () => {}); test('x', async () => { await new Promise((r) => setTimeout(r, 300)); process.exit(1); }); test('y', () => {});\n`,
    'load.test.js': "throw new Error('load');\n",
    'code.test.js': EXITS_RED,
  };
  red(run(checkout(t, files), Object.keys(files), false), ['ok.test.js']);
});

test('the reporter names no file with a skipped suite, although its counts add up', async () => {
  const file = path.resolve('tests/made-up.test.js');
  const summary = { type: 'test:summary', data: { file, success: true, counts: { tests: 1, passed: 1, failed: 0 } } };
  const passed = { type: 'test:pass', data: { file, name: 'ok', details: { type: 'test' } } };
  const skipped = { type: 'test:pass', data: { file, name: 's', skip: true, details: { type: 'suite' } } };
  const names = async (events) => (await Array.fromAsync(ranFiles(events))).join('');
  assert.equal(await names([passed, summary]), 'tests/made-up.test.js\n');
  assert.equal(await names([passed, skipped, summary]), '');
});

test('the reporter names no red file without a failed test, although its counts add up', async () => {
  const file = path.resolve('tests/made-up.test.js');
  const passed = { type: 'test:pass', data: { file, name: 'ok', details: { type: 'test' } } };
  const summary = { type: 'test:summary', data: { file, success: false, counts: { tests: 1, passed: 1, failed: 0 } } };
  assert.equal((await Array.fromAsync(ranFiles([passed, summary]))).join(''), '');
});

test('a red run started without names prints no line', (t) => {
  const dir = checkout(t, {
    'ok.test.js': OK,
    'b.test.js': "import fs from 'node:fs'; import { test } from 'node:test'; test('red', () => { fs.writeFileSync(new URL('../b.ran', import.meta.url), ''); throw new Error('red'); });\n",
  });
  fs.copyFileSync(path.join(root, 'scripts/test-files.js'), path.join(dir, 'scripts/test-files.js'));
  fs.writeFileSync(path.join(dir, 'tests/durations.json'), '{}');
  red(run(dir, [], false), []);
  assert.ok(fs.existsSync(path.join(dir, 'b.ran')));
});

// The real guard and tmp helper, imported by the hermetic host as in this repo, so the runner process records a dir too.
function guarded(t, files) {
  const dir = checkout(t, files);
  for (const name of [`tests/${LAST}`, 'tests/helpers/tmp.js', 'src/process-liveness.js']) {
    fs.mkdirSync(path.dirname(path.join(dir, name)), { recursive: true });
    fs.copyFileSync(path.join(root, name), path.join(dir, name));
  }
  // process-liveness.js imports a package.
  fs.symlinkSync(path.join(root, 'node_modules'), path.join(dir, 'node_modules'));
  fs.writeFileSync(path.join(dir, 'tests/helpers/hermetic-host.js'), "import './tmp.js';\n");
  fs.mkdirSync(path.join(dir, 'tmp'));
  return (names) => run(dir, [...names, LAST], true, { TMPDIR: path.join(dir, 'tmp') });
}

// Brings its own temp dir back after the helper's exit hook removed it, as a detached child writing late does.
const LEAKS = "const d = makeTmpDir('leftover-'); process.on('exit', () => fs.mkdirSync(d, { recursive: true }));";
const leaky = `import fs from 'node:fs'; import { test } from 'node:test'; import { makeTmpDir } from './helpers/tmp.js';
test('leaks', () => { ${LEAKS} });\n`;

test('a clean retry with the leak guard in the list passes and is named FLAKY', (t) => {
  const r = guarded(t, { 'a.test.js': flaky('a') })(['a.test.js']);
  assert.equal(r.status, 0, r.stdout + r.stderr);
  assert.match(r.stdout, /^test-run: FLAKY \(red, then green on retry\): tests\/a\.test\.js$/m);
});

test('a test file that leaves a folder behind makes the guard red and the folder is named', (t) => {
  const r = guarded(t, { 'leak.test.js': leaky })(['leak.test.js']);
  assert.equal(r.status, 1, r.stdout + r.stderr);
  assert.match(r.stdout, /test temp dirs leaked: \S*leftover-/);
});

test('a flaky file beside a red leak guard is not retried', (t) => {
  const r = guarded(t, { 'a.test.js': flaky('a'), 'leak.test.js': leaky })(['a.test.js', 'leak.test.js']);
  assert.equal(r.status, 1, r.stdout + r.stderr);
  assert.doesNotMatch(r.stdout, /retrying once/);
});

test('a passing retry that leaves a folder behind fails the run', (t) => {
  const body = `import fs from 'node:fs'; import { test } from 'node:test'; import { makeTmpDir } from './helpers/tmp.js';
test('a', () => { const m = new URL('../a.ran', import.meta.url); if (!fs.existsSync(m)) { fs.writeFileSync(m, ''); throw new Error('first run'); } ${LEAKS} });\n`;
  const r = guarded(t, { 'a.test.js': body })(['a.test.js']);
  assert.equal(r.status, 1, r.stdout + r.stderr);
  assert.match(r.stdout, /retrying once/);
  assert.match(r.stdout, /test temp dirs leaked: \S*leftover-/);
  assert.doesNotMatch(r.stdout, /FLAKY/);
});

test('a file that crashes while loading fails the run beside a flaky one', (t) => {
  const r = run(checkout(t, { 'a.test.js': flaky('a'), 'load.test.js': "throw new Error('load');\n" }), ['a.test.js', 'load.test.js']);
  assert.equal(r.status, 1, r.stdout + r.stderr);
  assert.match(r.stdout, /retrying once, the failed files only: tests\/a\.test\.js tests\/load\.test\.js$/m);
});

test('a file whose tests pass but whose process exits 1 fails the run beside a flaky one', (t) => {
  const r = run(checkout(t, { 'a.test.js': flaky('a'), 'code.test.js': EXITS_RED }), ['a.test.js', 'code.test.js']);
  assert.equal(r.status, 1, r.stdout + r.stderr);
  assert.match(r.stdout, /retrying once, the failed files only: tests\/a\.test\.js tests\/code\.test\.js$/m);
  assert.doesNotMatch(r.stdout, /FLAKY/);
});
