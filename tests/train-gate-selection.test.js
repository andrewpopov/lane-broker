import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { makeTmpDir } from './helpers/tmp.js';

const root = path.resolve(import.meta.dirname, '..');
const RED = /\bgate FAILED\b/;
const GUARDS = ['tests/test-requirements-guard.test.js', 'tests/zz-tmp-leak-guard.test.js'];
const [REQUIREMENTS, LAST] = GUARDS;
const SELECTOR = 'node_modules/@andrewpopov/merge-train';
const SCRIPTS = ['train-gate.sh', 'test-shard.sh', 'test-run.sh', 'test-files.js', 'failed-files-reporter.js', 'ran-files-reporter.js', 'check-requirements.js', 'affected.json'];
const PARTS = [1, 2, 3, 4, 5, 6, 7, 8];

function write(dir, name, body = '', mode) {
  fs.mkdirSync(path.dirname(path.join(dir, name)), { recursive: true });
  fs.writeFileSync(path.join(dir, name), body, { mode });
}

// The real gate and runner scripts in a small tree. `npm` only reports, and `node --test` only records what it was given.
// `selector` is the source of a stand-in; without it the installed merge-train selector answers.
function scratch(t, { selector } = {}) {
  const dir = makeTmpDir('tgs-', t);
  for (const name of SCRIPTS) write(dir, `scripts/${name}`, fs.readFileSync(path.join(root, 'scripts', name)));
  write(dir, 'tests/helpers/pg-bin.js', fs.readFileSync(path.join(root, 'tests/helpers/pg-bin.js')));
  write(dir, 'package.json', '{ "type": "module" }\n');
  write(dir, 'npm-shrinkwrap.json', '{}\n');
  write(dir, 'src/a.js');
  write(dir, 'src/low.js');
  write(dir, 'src/mid.js', "import './low.js';\n");
  write(dir, 'tests/a.test.js', "import '../src/a.js';\n");
  write(dir, 'tests/m.test.js', "import '../src/mid.js';\n");
  for (const name of 'bcdefghij') write(dir, `tests/${name}.test.js`);
  for (const name of GUARDS) write(dir, name);
  for (const name of ['h1', 'h2', 'h3']) write(dir, `tests/heavy/${name}.test.js`);
  write(dir, 'tests/durations.json', '{}\n');
  if (selector === undefined) {
    fs.mkdirSync(path.join(dir, path.dirname(SELECTOR)), { recursive: true });
    fs.symlinkSync(path.join(root, SELECTOR), path.join(dir, SELECTOR));
  } else write(dir, `${SELECTOR}/bin/train-affected.js`, selector);
  write(dir, 'bin/npm', '#!/bin/sh\necho "npm $*"\n', 0o755);
  write(dir, 'bin/node', `#!/bin/sh\nif [ "$1" = --test ]; then printf '%s\\n' "$*" >> '${dir}/calls'; exit 0; fi\nexec '${process.execPath}' "$@"\n`, 0o755);
  return dir;
}

// One part of a run: its result and the test files handed to `node --test`, in the order of the calls.
function gate(dir, part, { tier, changed, env = {} } = {}) {
  const calls = path.join(dir, 'calls');
  fs.rmSync(calls, { force: true });
  const r = spawnSync('sh', ['scripts/train-gate.sh', ...(tier ? [tier] : [])], {
    cwd: dir,
    encoding: 'utf8',
    env: { PATH: `${path.join(dir, 'bin')}:/usr/bin:/bin`, TRAIN_SHARD: `${part}/8`, TRAIN_SHARDS: '8', ...(changed ? { TRAIN_CHANGED_FILES: changed.join('\n') } : {}), ...env },
  });
  const ran = fs.existsSync(calls) ? fs.readFileSync(calls, 'utf8').split(/\s+/).filter((word) => /^tests\/\S+\.test\.js$/.test(word)) : [];
  return { status: r.status, out: r.stdout + r.stderr, ran };
}

const green = (r) => assert.equal(r.status, 0, r.out);
const linted = (r) => assert.match(r.out, /^npm run lint$/m);
const testFiles = (dir, sub = 'tests') => fs.readdirSync(path.join(dir, sub)).filter((n) => n.endsWith('.test.js')).map((n) => `${sub}/${n}`).sort();

function everythingOnce(parts, expected) {
  for (const r of parts) {
    green(r);
    linted(r);
  }
  assert.deepEqual(parts.flatMap((r) => r.ran).filter((f) => f !== LAST).sort(), expected.filter((f) => f !== LAST).sort());
}

test('a change to one source file: part 1 gets its tests and both guards, the leak guard last', (t) => {
  const r = gate(scratch(t), 1, { changed: ['src/a.js'] });
  green(r);
  linted(r);
  assert.deepEqual(r.ran, ['tests/a.test.js', REQUIREMENTS, LAST]);
});

test('parts 2 to 8 of the same change run nothing and are green', (t) => {
  const dir = scratch(t);
  for (const part of PARTS.slice(1)) {
    const r = gate(dir, part, { changed: ['src/a.js'] });
    green(r);
    assert.deepEqual(r.ran, []);
    assert.match(r.out, /has nothing to do/);
  }
});

test('a changed lock file: every part runs its share, and the shares together are every file once', (t) => {
  const dir = scratch(t);
  everythingOnce(PARTS.map((part) => gate(dir, part, { changed: ['npm-shrinkwrap.json'] })), testFiles(dir));
});

test('a changed SQL file: everything, because src/lane-db.js builds its path from pieces', (t) => {
  const dir = scratch(t);
  write(dir, 'sql/lane/functions.sql', '');
  write(dir, 'tests/a.test.js', "read('sql/lane/functions.sql');\n");
  everythingOnce(PARTS.map((part) => gate(dir, part, { changed: ['sql/lane/functions.sql'] })), testFiles(dir));
});

test('no change list: everything', (t) => {
  const dir = scratch(t);
  everythingOnce(PARTS.map((part) => gate(dir, part)), testFiles(dir));
});

test('a selector that ends with 2 in one part and lists for the others makes that part a machine fault', (t) => {
  const dir = scratch(t, { selector: `if (process.env.TRAIN_SHARD === '3/8') process.exit(2); process.stdout.write('tests/a.test.js\\n${GUARDS.join('\\n')}\\n');\n` });
  const parts = PARTS.map((part) => gate(dir, part));
  assert.equal(parts[2].status, 1, parts[2].out);
  assert.doesNotMatch(parts[2].out, RED);
  assert.deepEqual(parts[2].ran, []);
  for (const r of parts.filter((_, i) => i !== 2)) green(r);
});

const machineFault = (dir, part) => {
  const r = gate(dir, part);
  assert.equal(r.status, 1, r.out);
  assert.match(r.out, /INFRA/);
  assert.doesNotMatch(r.out, RED);
  assert.deepEqual(r.ran, []);
};

test('a selector that crashes is not green and prints no red line', (t) => {
  machineFault(scratch(t, { selector: "throw new Error('boom');\n" }), 1);
});

test('a selector that answers with nothing, or without one guard, is a machine fault in every part', (t) => {
  for (const answer of [[], ['tests/a.test.js', REQUIREMENTS], ['tests/a.test.js', LAST]]) {
    const dir = scratch(t, { selector: `process.stdout.write(${JSON.stringify(answer.map((f) => `${f}\n`).join(''))});\n` });
    for (const part of PARTS) machineFault(dir, part);
  }
});

test('a selector that ends with 124 is a machine fault, not red', (t) => {
  machineFault(scratch(t, { selector: 'process.exit(124);\n' }), 1);
});

test('a rerun of named files ignores the selection', (t) => {
  const dir = scratch(t, { selector: "import('node:fs').then((fs) => { fs.writeFileSync('asked', ''); process.exit(1); });\n" });
  const r = gate(dir, 1, { env: { TRAIN_RERUN_FAILED: '1', TRAIN_FAILED_FILES: 'tests/b.test.js\n' } });
  green(r);
  assert.deepEqual(r.ran, ['tests/b.test.js']);
  assert.ok(!fs.existsSync(path.join(dir, 'asked')));
});

test('the main tier: over eight parts every ordinary and every heavy file runs once, the leak guard in each part', (t) => {
  const dir = scratch(t, { selector: 'process.exit(1);\n' });
  const heavy = testFiles(dir, 'tests/heavy');
  const parts = PARTS.map((part) => gate(dir, part, { tier: 'heavy' }));
  everythingOnce(parts, [...testFiles(dir), ...heavy]);
  for (const r of parts) assert.ok(r.ran.includes(LAST), r.out);
  const without = parts.filter((r) => !r.ran.some((f) => heavy.includes(f)));
  assert.equal(without.length, PARTS.length - heavy.length);
  for (const r of without) assert.ok(r.ran.some((f) => f !== LAST), r.out);
});

test('an oversized change list: a part that can read a list file and one that cannot both run their share of everything', (t) => {
  const dir = scratch(t);
  write(dir, 'list', 'src/a.js\n');
  const overflow = { TRAIN_CHANGED_FILES_OVERFLOW: '1', TRAIN_CHANGED_FILES_REASON: 'too long' };
  for (const [part, list] of [[1, 'list'], [2, 'no-such-list']]) {
    const everything = gate(dir, part);
    const r = gate(dir, part, { env: { ...overflow, TRAIN_CHANGED_FILES_PATH: path.join(dir, list) } });
    green(r);
    assert.deepEqual(r.ran, everything.ran);
    assert.ok(r.ran.length > 0);
  }
});

test('the real roots: a test that reaches the changed file only through a second source file is selected, with the guards', (t) => {
  const r = gate(scratch(t), 1, { changed: ['src/low.js'] });
  green(r);
  assert.deepEqual(r.ran, ['tests/m.test.js', REQUIREMENTS, LAST]);
});

test('the real settings and times: a change to one source file gives both guards and at most 100 s, leaving tests out', (t) => {
  const settings = JSON.parse(fs.readFileSync(path.join(root, 'scripts/affected.json'), 'utf8'));
  const seconds = JSON.parse(fs.readFileSync(path.join(root, settings.seconds.file), 'utf8'));
  const select = (config) => {
    const r = spawnSync(process.execPath, [path.join(root, SELECTOR, 'bin/train-affected.js'), '--config', config], { cwd: root, encoding: 'utf8', env: { TRAIN_CHANGED_FILES: 'src/config.js' } });
    assert.equal(r.status, 0, r.stdout + r.stderr);
    const files = r.stdout.split('\n').filter(Boolean);
    return { files, total: files.reduce((sum, f) => sum + (seconds[f] ?? settings.seconds.default), 0), notes: r.stderr };
  };
  const uncapped = path.join(makeTmpDir('tgs-cap-', t), 'affected.json');
  fs.writeFileSync(uncapped, JSON.stringify({ ...settings, cap: undefined }));
  assert.ok(select(uncapped).total > 100);
  const capped = select('scripts/affected.json');
  for (const guard of GUARDS) assert.ok(capped.files.includes(guard), capped.files.join(' '));
  assert.ok(capped.total <= 100, `${capped.total} s: ${capped.files.join(' ')}`);
  assert.match(capped.notes, /left to main: /);
});

test('the real settings: a source file or folder that a test names without `src/` has that short name', () => {
  const { aliases } = JSON.parse(fs.readFileSync(path.join(root, 'scripts/affected.json'), 'utf8'));
  const text = ['tests', 'tests/helpers'].flatMap((dir) => fs.readdirSync(path.join(root, dir)).filter((n) => n.endsWith('.js')).map((n) => fs.readFileSync(path.join(root, dir, n), 'utf8'))).join('\n');
  const short = fs.readdirSync(path.join(root, 'src'), { withFileTypes: true }).flatMap((e) => (e.isDirectory() ? [`${e.name}/`] : e.name.endsWith('.js') ? [e.name] : []));
  const named = short.filter((name) => ["'", '"', '`'].some((q) => text.includes(name.endsWith('/') ? q + name : q + name + q)));
  assert.ok(named.length > 50, `${named.length} short names found`);
  assert.deepEqual(named.filter((name) => aliases[name] !== `src/${name}`), [], 'add each as "name": "src/name" to `aliases` in scripts/affected.json');
});
