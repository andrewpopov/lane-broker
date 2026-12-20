import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { makeTmpDir } from './helpers/tmp.js';

const bosunDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', 'bosun');
const script = path.join(bosunDir, 'runner-prereqs.sh');
const requirements = fs.readFileSync(path.join(bosunDir, 'requirements.lane-runner.txt'), 'utf8');
const pins = [...requirements.matchAll(/^([A-Za-z0-9._-]+)==(\S+) \\$/gm)].map(([, name, version]) => ({ name, version }));
const TOOLS = ['bash', 'timeout', 'flock', 'python3', 'npx'];

const stubBody = (tool, browserDir) => ({
  timeout: 'echo "timeout (GNU coreutils) 9.4"',
  npx: `echo "  Install location: ${browserDir}"`,
}[tool] ?? 'exit 0');

const makeStubDir = (omit = [], overrides = {}) => {
  const dir = makeTmpDir('runner-prereqs-stubs-');
  const browserDir = makeTmpDir('runner-prereqs-browsers-');
  for (const tool of TOOLS.filter((name) => !omit.includes(name))) {
    const file = path.join(dir, tool);
    fs.writeFileSync(file, `#!/bin/sh\n${overrides[tool] ?? stubBody(tool, browserDir)}\n`, { mode: 0o755 });
  }
  return dir;
};

const dryRun = (stubDir, uname = 'Linux', tmpdir = makeTmpDir('runner-prereqs-tmp-')) => spawnSync('/bin/bash', [script, '--dry-run', '--path', stubDir], {
  encoding: 'utf8',
  env: { PATH: '/usr/bin:/bin', RUNNER_PREREQS_UNAME: uname, TMPDIR: tmpdir },
});

test('linux: every prerequisite present passes the dry run and creates nothing', () => {
  const stubDir = makeStubDir();
  const before = fs.readdirSync(stubDir).sort();
  const tmpdir = makeTmpDir('runner-prereqs-tmp-');
  const result = dryRun(stubDir, 'Linux', tmpdir);
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(fs.readdirSync(tmpdir), []);
  assert.match(result.stdout, /^ok: every lane-runner prerequisite/);
  assert.deepEqual(fs.readdirSync(stubDir).sort(), before);
});

test('linux: a missing flock exits 1 naming it and its apt fix', () => {
  const result = dryRun(makeStubDir(['flock']));
  assert.equal(result.status, 1);
  assert.match(result.stderr, /missing: flock \(apt install util-linux\)/);
});

test('linux: a uutils timeout (Ubuntu 26.04) that takes -k passes; the banner does not matter (PKG-431)', () => {
  const result = dryRun(makeStubDir([], { timeout: '[ "$1" = --version ] && echo "timeout (uutils coreutils) 0.10.0"; exit 0' }));
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /^ok: every lane-runner prerequisite/);
});

test('linux: a timeout that refuses -k exits 1 naming it', () => {
  const result = dryRun(makeStubDir([], { timeout: '[ "$1" = -k ] && exit 125; echo "timeout (GNU coreutils) 9.4"' }));
  assert.equal(result.status, 1);
  assert.match(result.stderr, /missing: timeout with -k \(apt install coreutils\)/);
});

test('linux: a missing npx exits 1 naming node', () => {
  const result = dryRun(makeStubDir(['npx']));
  assert.equal(result.status, 1);
  assert.match(result.stderr, /missing: npx \(node\).*apt install nodejs npm/);
});

test('an unsupported platform exits 2 with a clear message', () => {
  const result = dryRun(makeStubDir(), 'FreeBSD');
  assert.equal(result.status, 2);
  assert.match(result.stderr, /unsupported platform FreeBSD/);
});

// PKG-464: --wheels-only checks python3 and the PyPI wheels and nothing else.
const wheelsStubDir = ({ python = 'exit 0', calls } = {}) => {
  const dir = makeTmpDir('runner-prereqs-wheels-');
  fs.writeFileSync(path.join(dir, 'python3'), `#!/bin/sh\n${calls ? `echo "python3 $*" >> ${calls}\n` : ''}${python}\n`, { mode: 0o755 });
  for (const tool of ['npx', 'brew']) fs.writeFileSync(path.join(dir, tool), `#!/bin/sh\n${calls ? `echo "${tool} $*" >> ${calls}\n` : ''}exit 1\n`, { mode: 0o755 });
  return dir;
};

const runScript = (args, stubDir, uname = 'Linux') => spawnSync('/bin/bash', [script, ...args, '--path', stubDir], {
  encoding: 'utf8',
  env: { PATH: '/usr/bin:/bin', RUNNER_PREREQS_UNAME: uname, TMPDIR: makeTmpDir('runner-prereqs-tmp-') },
});

for (const uname of ['Linux', 'Darwin']) {
  test(`${uname}: --wheels-only passes with python3 and its wheels while bash, timeout, flock, npx and the browsers are missing`, () => {
    const result = runScript(['--dry-run', '--wheels-only'], wheelsStubDir(), uname);
    assert.equal(result.status, 0, result.stderr);
    assert.match(result.stdout, /^ok: every lane Python wheel prerequisite/);
    assert.equal(result.stderr, '');
  });
}

test('--wheels-only names each pinned wheel that is not installed', () => {
  const result = runScript(['--dry-run', '--wheels-only'], wheelsStubDir({ python: 'case "$*" in *" numpy "*|*" pillow "*) exit 2 ;; esac\nexit 0' }));
  assert.equal(result.status, 1);
  for (const { name, version } of pins) assert.match(result.stderr, new RegExp(`missing: python3 ${name}==${version} \\(pip -r requirements\\.lane-runner\\.txt\\)`));
  assert.match(result.stderr, /2 lane Python wheel prerequisite\(s\) missing/);
  assert.doesNotMatch(result.stderr, /playwright|flock|timeout|bash/);
});

test('the check compares each installed wheel with its pin, so a pin bump reinstalls it', () => {
  const calls = path.join(makeTmpDir('runner-prereqs-calls-'), 'calls.log');
  const result = runScript(['--dry-run', '--wheels-only'], wheelsStubDir({ calls, python: 'case "$*" in *" numpy "*) echo 2.4.0; exit 1 ;; esac\nexit 0' }));
  assert.equal(result.status, 1);
  const numpy = pins.find(({ name }) => name === 'numpy');
  assert.match(result.stderr, new RegExp(`missing: python3 numpy==${numpy.version} \\(2\\.4\\.0 installed\\)`));
  assert.match(result.stderr, /1 lane Python wheel prerequisite\(s\) missing/);
  const log = fs.readFileSync(calls, 'utf8');
  for (const { name, version } of pins) assert.ok(log.includes(` ${name} ${version}\n`), `the probe is asked for ${name} ${version}`);
});

test('--wheels-only without python3 >= 3.12 fails naming it', () => {
  const result = runScript(['--dry-run', '--wheels-only'], wheelsStubDir({ python: 'case "$2" in *tomllib*) exit 1 ;; esac\nexit 0' }));
  assert.equal(result.status, 1);
  assert.match(result.stderr, /missing: python3 >= 3.12 with tomllib/);
});

// One wheel per CPython the fleet runs (Homebrew on the Macs, Ubuntu 24.04 and 26.04 on WSL) on each platform it runs.
const PYTHONS = ['cp312', 'cp313', 'cp314', 'cp315'];
const PLATFORMS = { 'macOS arm64': /-macosx_\d+_\d+_arm64\.whl$/, 'macOS x86_64': /-macosx_\d+_\d+_x86_64\.whl$/, 'linux x86_64': /-manylinux_[\w.]*x86_64\.whl$/, 'linux aarch64': /-manylinux_[\w.]*aarch64\.whl$/ };

test('every wheel is pinned to one version with a sha256 per wheel, covering the fleet matrix', () => {
  assert.deepEqual(pins.map(({ name }) => name), ['numpy', 'pillow']);
  const blocks = requirements.split(/^(?=# [a-z]+ \S+: one --hash per wheel)/m).slice(1);
  assert.equal(blocks.length, pins.length);
  for (const [index, block] of blocks.entries()) {
    const { name, version } = pins[index];
    const wheels = [...block.matchAll(/^#   (\S+\.whl)$/gm)].map(([, file]) => file);
    const hashes = [...block.matchAll(/^    --hash=sha256:([0-9a-f]{64})(?: \\)?$/gm)];
    assert.equal(hashes.length, wheels.length, `${name}: one hash per listed wheel`);
    assert.equal(new Set(hashes.map(([, hash]) => hash)).size, hashes.length, `${name}: hashes are distinct`);
    for (const wheel of wheels) assert.ok(wheel.startsWith(`${name}-${version}-`), `${wheel} is ${name} ${version}`);
    for (const python of PYTHONS) {
      for (const [platform, pattern] of Object.entries(PLATFORMS)) {
        assert.ok(wheels.some((wheel) => wheel.includes(`-${python}-${python}-`) && pattern.test(wheel)), `${name} ${version} has a ${python} ${platform} wheel`);
      }
    }
  }
  assert.doesNotMatch(requirements.replace(/^#.*$/gm, ''), /^[A-Za-z].*(?<!\\)$/m, 'no requirement line without hashes');
});

for (const uname of ['Linux', 'Darwin']) {
  test(`${uname}: --wheels-only --apply pip-installs the wheel list and never runs brew or npx`, () => {
    const calls = path.join(makeTmpDir('runner-prereqs-calls-'), 'calls.log');
    const result = runScript(['--apply', '--wheels-only'], wheelsStubDir({ calls }), uname);
    assert.equal(result.status, 0, result.stderr);
    const log = fs.readFileSync(calls, 'utf8');
    assert.match(log, /^python3 -m pip install .*--user .*--require-hashes --only-binary=:all: -r .*requirements\.lane-runner\.txt$/m);
    assert.doesNotMatch(log, /^(npx|brew) /m);
  });
}

test('the full mode still requires the runner toolchain', () => {
  const result = runScript(['--dry-run'], wheelsStubDir());
  assert.equal(result.status, 1);
  assert.match(result.stderr, /lane-runner prerequisite\(s\) missing/);
});

// L-3: the Playwright browsers are a per-host choice, and setup prunes the builds no pinned version installs.
test('--browsers false needs no npx and never runs it, on --dry-run or --apply', () => {
  const dryRunResult = runScript(['--dry-run', '--browsers', 'false'], makeStubDir(['npx']));
  assert.equal(dryRunResult.status, 0, dryRunResult.stderr);
  assert.match(dryRunResult.stdout, /^ok: every lane-runner prerequisite/);
  const calls = path.join(makeTmpDir('runner-prereqs-calls-'), 'calls.log');
  const stubDir = makeStubDir([], { npx: `echo "npx $*" >> ${calls}` });
  const applyResult = runScript(['--apply', '--browsers', 'false'], stubDir);
  assert.equal(applyResult.status, 0, applyResult.stderr);
  assert.equal(fs.existsSync(calls), false, 'npx was never run');
});

test('--browsers takes only true or false', () => {
  for (const value of ['yes', '']) assert.equal(runScript(['--dry-run', '--browsers', value], makeStubDir()).status, 2, value);
  assert.equal(spawnSync('/bin/bash', [script, '--dry-run', '--browsers'], { encoding: 'utf8', env: { PATH: '/usr/bin:/bin' } }).status, 2);
});

const NEEDED = ['chromium-1255', 'chromium_headless_shell-1255', 'ffmpeg-1013', 'firefox-1572', 'webkit-2388'];
const STALE = ['chromium-1200', 'webkit-2000', 'firefox-1532'];
// Kept whatever the pins say: not a Playwright family, not a completed install, not a directory, or a link.
const UNRELATED = ['backup-2026', 'node-22'];
const INCOMPLETE = ['chromium-1100'];

// A browser cache with the pinned builds, older builds and entries that are not builds. npx lists `names` in `namedIn` (firefox's only when
// asked for firefox, as Playwright does) and exits `npxExit`; `pins` replaces playwright.lane-runner.txt.
const browserFixture = ({ uname = 'Linux', namedIn, names = NEEDED, npxExit = 0, pins, env = {} } = {}) => {
  const home = makeTmpDir('runner-prereqs-home-');
  const override = env.PLAYWRIGHT_BROWSERS_PATH ?? '';
  const cache = path.isAbsolute(override) ? override : uname === 'Darwin' ? path.join(home, 'Library', 'Caches', 'ms-playwright') : path.join(home, '.cache', 'ms-playwright');
  for (const name of [...NEEDED, ...STALE, ...UNRELATED]) {
    fs.mkdirSync(path.join(cache, name), { recursive: true });
    fs.writeFileSync(path.join(cache, name, 'INSTALLATION_COMPLETE'), '');
  }
  for (const name of [...INCOMPLETE, '.links', 'b']) fs.mkdirSync(path.join(cache, name), { recursive: true });
  fs.writeFileSync(path.join(cache, 'chromium-999'), 'a file, not a build directory');
  const outside = makeTmpDir('runner-prereqs-outside-');
  fs.writeFileSync(path.join(outside, 'INSTALLATION_COMPLETE'), '');
  fs.symlinkSync(outside, path.join(cache, 'webkit-1'));
  let scriptPath = script;
  if (pins !== undefined) {
    const copy = makeTmpDir('runner-prereqs-bosun-');
    fs.cpSync(bosunDir, copy, { recursive: true });
    fs.writeFileSync(path.join(copy, 'playwright.lane-runner.txt'), pins);
    scriptPath = path.join(copy, 'runner-prereqs.sh');
  }
  const named = namedIn ?? cache;
  const locate = (name) => `echo "  Install location: ${path.join(named, name)}"`;
  const npx = [...names.map((name) => (name.startsWith('firefox-') ? `case " $* " in *" firefox "*) ${locate(name)} ;; esac` : locate(name))), `exit ${npxExit}`].join('\n');
  const stubDir = makeStubDir([], { npx });
  const run = (args) => spawnSync('/bin/bash', [scriptPath, ...args, '--path', stubDir], {
    encoding: 'utf8',
    env: { PATH: '/usr/bin:/bin', RUNNER_PREREQS_UNAME: uname, TMPDIR: makeTmpDir('runner-prereqs-tmp-'), HOME: home, ...env },
  });
  const left = () => fs.readdirSync(cache).sort();
  return { cache, outside, run, left };
};

const everything = [...NEEDED, ...STALE, ...UNRELATED, ...INCOMPLETE, '.links', 'b', 'chromium-999', 'webkit-1'].sort();
const afterPrune = everything.filter((name) => !STALE.includes(name));
const ON = ['--browsers', 'true'];

for (const uname of ['Linux', 'Darwin']) {
  test(`${uname}: --dry-run --browsers true reports the builds it would prune and deletes nothing`, () => {
    const fixture = browserFixture({ uname });
    const result = fixture.run(['--dry-run', ...ON]);
    assert.equal(result.status, 0, result.stderr);
    for (const name of STALE) assert.match(result.stdout, new RegExp(`^would prune: ${path.join(fixture.cache, name)}$`, 'm'));
    assert.equal(result.stdout.match(/^would prune: /gm).length, STALE.length);
    assert.deepEqual(fixture.left(), everything);
  });
}

test('--apply --browsers true prunes only completed Playwright builds no pinned version installs, firefox included', () => {
  const fixture = browserFixture();
  const result = fixture.run(['--apply', ...ON]);
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(fixture.left(), afterPrune);
  for (const name of NEEDED) assert.ok(fs.statSync(path.join(fixture.cache, name)).isDirectory(), `${name} kept`);
  assert.ok(fs.existsSync(path.join(fixture.outside, 'INSTALLATION_COMPLETE')), 'a link target outside the cache is never followed');
  for (const name of STALE) assert.match(result.stdout, new RegExp(`^pruned: ${path.join(fixture.cache, name)}$`, 'm'));
});

test('unrelated <name>-<digits> directories and incomplete builds survive --apply in a broad PLAYWRIGHT_BROWSERS_PATH', () => {
  const fixture = browserFixture({ env: { PLAYWRIGHT_BROWSERS_PATH: makeTmpDir('runner-prereqs-broad-') } });
  assert.equal(fixture.run(['--apply', ...ON]).status, 0);
  for (const name of [...UNRELATED, ...INCOMPLETE]) assert.ok(fs.existsSync(path.join(fixture.cache, name)), `${name} kept`);
  assert.deepEqual(fixture.left(), afterPrune);
});

test('without --browsers the browsers are installed (firefox too) and nothing is pruned', () => {
  const fixture = browserFixture();
  const result = fixture.run(['--apply']);
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(fixture.left(), everything);
  assert.doesNotMatch(result.stdout, /pruned/);
  const check = fixture.run(['--dry-run']);
  assert.equal(check.status, 0, check.stderr);
  assert.doesNotMatch(check.stdout, /would prune/);
});

test('a pin file with no version: --apply deletes nothing and fails, and the check names the missing pin', () => {
  const fixture = browserFixture({ pins: '# no version pinned\n\n' });
  const result = fixture.run(['--apply', ...ON]);
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /missing: a pinned Playwright version \(playwright\.lane-runner\.txt\)/);
  assert.deepEqual(fixture.left(), everything);
  const check = fixture.run(['--dry-run', ...ON]);
  assert.equal(check.status, 1);
  assert.match(check.stderr, /not pruning Playwright browsers: no Playwright version pinned/);
  assert.doesNotMatch(check.stdout, /would prune/);
});

test('nothing is pruned when the dry run lists no build for a pinned browser (the ffmpeg block missing)', () => {
  const fixture = browserFixture({ names: NEEDED.filter((name) => !name.startsWith('ffmpeg-')) });
  const result = fixture.run(['--apply', ...ON]);
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stderr, /not pruning Playwright browsers: playwright \S+ listed no ffmpeg build/);
  assert.deepEqual(fixture.left(), everything);
});

test('nothing is pruned when Playwright\'s dry run fails, even if it printed locations', () => {
  const fixture = browserFixture({ npxExit: 1 });
  const result = fixture.run(['--dry-run', ...ON]);
  assert.doesNotMatch(result.stdout, /would prune/);
  assert.match(result.stderr, /not pruning Playwright browsers: playwright \S+ install --dry-run failed/);
  assert.equal(fixture.run(['--apply', ...ON]).status, 1);
  assert.deepEqual(fixture.left(), everything);
});

test('PLAYWRIGHT_BROWSERS_PATH is the cache, as it is for Playwright', () => {
  const fixture = browserFixture({ env: { PLAYWRIGHT_BROWSERS_PATH: path.join(makeTmpDir('runner-prereqs-pwpath-'), 'browsers') } });
  assert.equal(fixture.run(['--apply', ...ON]).status, 0);
  assert.deepEqual(fixture.left(), afterPrune);
});

test('nothing is pruned when Playwright installs somewhere other than the cache the script resolved', () => {
  const fixture = browserFixture({ namedIn: makeTmpDir('runner-prereqs-elsewhere-') });
  const result = fixture.run(['--dry-run', ...ON]);
  assert.doesNotMatch(result.stdout, /would prune/);
  assert.match(result.stderr, /not pruning Playwright browsers: playwright \S+ installs into .*, not /);
  assert.deepEqual(fixture.left(), everything);
});

test('nothing is pruned when Playwright names no builds, even on --apply', () => {
  const fixture = browserFixture({ names: [] });
  const result = fixture.run(['--apply', ...ON]);
  assert.equal(result.status, 1);
  assert.deepEqual(fixture.left(), everything);
  const check = fixture.run(['--dry-run', ...ON]);
  assert.match(check.stderr, /not pruning Playwright browsers: playwright \S+ named no builds/);
});

test('nothing is pruned when PLAYWRIGHT_BROWSERS_PATH is 0 (package-local browsers) or relative', () => {
  for (const value of ['0', 'relative/browsers']) {
    const fixture = browserFixture({ env: { PLAYWRIGHT_BROWSERS_PATH: value } });
    fixture.run(['--apply', ...ON]);
    assert.ok(fs.existsSync(path.join(fixture.cache, STALE[0])), value);
  }
});

test('--browsers false leaves the browser cache alone', () => {
  const fixture = browserFixture();
  const result = fixture.run(['--apply', '--browsers', 'false']);
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(fixture.left(), everything);
});

test('every pinned Playwright version names the browsers it installs, firefox among them', () => {
  const lines = fs.readFileSync(path.join(bosunDir, 'playwright.lane-runner.txt'), 'utf8').split('\n').filter((line) => line.trim() && !line.startsWith('#'));
  assert.equal(lines.length, 1, 'the fleet pins exactly one Playwright version (BRAIN-1346)');
  const [version, ...browsers] = lines[0].trim().split(/\s+/);
  assert.match(version, /^\d+\.\d+\.\d+$/);
  assert.deepEqual(browsers.sort(), ['chromium', 'chromium-headless-shell', 'firefox', 'webkit']);
});

test('--apply installs the pinned version with every browser its line names', () => {
  const calls = path.join(makeTmpDir('runner-prereqs-calls-'), 'calls.log');
  const result = runScript(['--apply'], makeStubDir([], { npx: `echo "npx $*" >> ${calls}\necho "  Install location: ${makeTmpDir('runner-prereqs-browsers-')}"` }));
  assert.equal(result.status, 0, result.stderr);
  assert.match(fs.readFileSync(calls, 'utf8'), /^npx -y playwright@\S+ install chromium chromium-headless-shell firefox webkit$/m);
});
