import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { randomUUID } from 'node:crypto';
import path from 'node:path';
import { execFileSync, spawn } from 'node:child_process';
import { laneRun, writeGlobalConfig, BIN } from './helpers.js';
import { setup, tmpDir, makeGitWorktree } from './remote-harness.js';
import { paths, readJsonSafe } from '../src/state.js';
import { loadGlobalConfig } from '../src/config.js';
import { gitInitSnapshot } from '../src/snapshot-git.js';

/**
 * BRAIN-389, with REAL npm. Most tests run the runner side alone (`runPipeline`: the snapshot commit and
 * `lane remote-pipeline` on the pipeline.json remote-exec writes); the ones that test how a lane's config, the
 * runner's config and the client's env reach that pipeline run a real `lane run` -> fake-ssh transport ->
 * `remote-exec` -> `remote-pipeline` (`runLane`). The fixture installs a tarball dependency that ships a `.bin` command, so `npm ci` needs no
 * network and a hit has a real `.bin` symlink to run. A shim in front of `npm` counts its invocations, which is
 * how "a hit runs no npm ci" is observed.
 */

const IS_ROOT = typeof process.getuid === 'function' && process.getuid() === 0;
const REAL_NPM = execFileSync('which', ['npm'], { encoding: 'utf8' }).trim();
const NPMRC = 'registry=http://127.0.0.1:9\nfetch-retries=0\nfetch-timeout=2000\n';

/** `{ 'package.json', 'package-lock.json', tarball }` for an app depending on a local tarball with a bin, built with real npm, offline. */
const fixtureBase = (() => {
  let built;
  return () => {
    if (built) return built;
    const dir = tmpDir('deps-cache-fixture');
    const npmEnv = { ...process.env, HOME: dir, npm_config_cache: path.join(dir, 'cache'), npm_config_userconfig: path.join(dir, 'userrc') };
    const tool = path.join(dir, 'tool');
    const app = path.join(dir, 'app');
    fs.mkdirSync(path.join(tool, 'bin'), { recursive: true });
    fs.mkdirSync(app);
    fs.writeFileSync(path.join(tool, 'package.json'), JSON.stringify({ name: 'hello-tool', version: '1.0.0', bin: { 'hello-tool': 'bin/hello.js' } }));
    fs.writeFileSync(path.join(tool, 'bin', 'hello.js'), '#!/usr/bin/env node\nconsole.log("hello from the bin");\n', { mode: 0o755 });
    execFileSync(REAL_NPM, ['pack', '--silent', '--pack-destination', app], { cwd: tool, env: npmEnv });
    fs.writeFileSync(path.join(app, 'package.json'), JSON.stringify({ name: 'app', version: '1.0.0', private: true, dependencies: { 'hello-tool': 'file:./hello-tool-1.0.0.tgz' } }));
    execFileSync(REAL_NPM, ['install', '--offline', '--ignore-scripts', '--no-audit', '--no-fund'], { cwd: app, env: npmEnv });
    built = {
      packageJson: fs.readFileSync(path.join(app, 'package.json'), 'utf8'),
      lock: fs.readFileSync(path.join(app, 'package-lock.json'), 'utf8'),
      tarball: fs.readFileSync(path.join(app, 'hello-tool-1.0.0.tgz')),
    };
    return built;
  };
})();

const POSTINSTALLS = {
  outside: "require('fs').writeFileSync('generated-by-postinstall.txt', process.cwd())",
  embed: "require('fs').writeFileSync('node_modules/hello-tool/where.txt', process.cwd())",
  'embed-big': "require('fs').writeFileSync('node_modules/hello-tool/native.bin', Buffer.concat([Buffer.alloc(3 * 1024 * 1024, 65), Buffer.from([0]), Buffer.from(process.cwd())]))",
  'drop-installed-record': "const f = 'node_modules/.package-lock.json'; const l = JSON.parse(require('fs').readFileSync(f, 'utf8')); delete l.packages['node_modules/hello-tool']; require('fs').writeFileSync(f, JSON.stringify(l))",
  harmless: "process.exit(0)",
  'hook-file': "require('fs').mkdirSync('.git/hooks', { recursive: true }); require('fs').writeFileSync('.git/hooks/pre-commit', '#!/bin/sh\\n')",
  'node-gyp': "const fs = require('fs'); const d = 'node_modules/hello-tool/'; fs.mkdirSync(d + 'build/Release', { recursive: true }); fs.writeFileSync(d + 'binding.gyp', '{}'); fs.writeFileSync(d + 'build/Makefile', 'srcdir := ' + process.cwd() + '/node_modules\\n'); fs.writeFileSync(d + 'build/config.gypi', '{\\\"d\\\": \\\"' + process.cwd() + '\\\"}'); fs.writeFileSync(d + 'build/Release/hello.node', 'loadable')",
  'jiti-cache': "const fs = require('fs'); fs.mkdirSync('node_modules/.cache/jiti', { recursive: true }); fs.writeFileSync('node_modules/.cache/jiti/api-prisma.config.abc.mjs', 'root=' + process.cwd())",
  'pkg-cache': "const fs = require('fs'); fs.mkdirSync('node_modules/.cache/hello-tool', { recursive: true }); fs.writeFileSync('node_modules/.cache/hello-tool/data.json', 'needed-at-runtime')",
  'pkg-cache-ambiguous': "const fs = require('fs'); fs.mkdirSync('node_modules/.cache/hello-tool', { recursive: true }); fs.writeFileSync('node_modules/.cache/hello-tool/data.json', 'root=' + process.cwd())",
  'jiti-lookalike': "require('fs').writeFileSync('node_modules/hello-tool/jiti.mjs', 'root=' + process.cwd())",
  'git-tag': "require('child_process').execFileSync('git', ['tag', 'installed'])",
  'embed-tmpdir': "require('fs').writeFileSync('node_modules/hello-tool/tmp.txt', process.env.TMPDIR)",
};

/**
 * The files of a repo whose lane installs the fixture. `lockEdit` makes a variant lock; `postinstall` names a
 * root script from POSTINSTALLS; `prepare` sets a root prepare script. A lane declaring a postinstall also
 * declares root scripts safe, unless `rootScriptsSafe` says otherwise.
 */
function repoFiles({ lockEdit, postinstall = null, prepare = null, scripts = {}, npmrcExtra = '', dev = false, rootScriptsSafe = postinstall !== null, tarball, laneExtra = {} } = {}) {
  const base = fixtureBase();
  const pkg = JSON.parse(base.packageJson);
  const lock = JSON.parse(base.lock);
  if (postinstall) {
    pkg.scripts = { ...pkg.scripts, postinstall: `node -e "${POSTINSTALLS[postinstall].replace(/"/g, '\\"')}"` };
    lock.packages[''].hasInstallScript = true;
  }
  if (prepare) pkg.scripts = { ...pkg.scripts, prepare };
  if (Object.keys(scripts).length > 0) pkg.scripts = { ...pkg.scripts, ...scripts };
  if (dev) {
    pkg.devDependencies = pkg.dependencies;
    delete pkg.dependencies;
    lock.packages[''].devDependencies = lock.packages[''].dependencies;
    delete lock.packages[''].dependencies;
    lock.packages['node_modules/hello-tool'].dev = true;
  }
  if (lockEdit) lockEdit(lock);
  return {
    'package.json': JSON.stringify(pkg),
    'package-lock.json': JSON.stringify(lock),
    'hello-tool-1.0.0.tgz': tarball ?? base.tarball,
    '.npmrc': NPMRC + npmrcExtra,
    ...(rootScriptsSafe ? { 'gen-input.txt': 'generator input one' } : {}),
    '.lane-broker.json': JSON.stringify({
      version: 1,
      lanes: { default: { weight: 1, remote: true, remoteDeps: ['.'], ...(rootScriptsSafe ? { remoteDepsCacheRootScriptsSafe: true, remoteDepsCacheKeyFiles: ['gen-input.txt'] } : {}), ...laneExtra } },
    }),
  };
}

/** A `setup()` harness whose PATH has an `npm` shim that logs each invocation's argv before running real npm. */
function setupWithNpmSpy(opts) {
  const s = setup(opts);
  const spyDir = tmpDir('deps-cache-npm-spy');
  const log = path.join(spyDir, 'npm-calls.log');
  const envLog = path.join(spyDir, 'npm-env.log');
  const shim = path.join(spyDir, 'npm');
  fs.writeFileSync(shim, `#!/bin/sh\necho "$@" >> ${JSON.stringify(log)}\necho "ssh_auth_sock=$SSH_AUTH_SOCK" >> ${JSON.stringify(envLog)}\nexec ${JSON.stringify(REAL_NPM)} "$@"\n`, { mode: 0o755 });
  // PKG-816: a large, half-empty disk, so the disk this test runs on never lowers the store's bound
  s.env = { ...s.env, PATH: `${spyDir}${path.delimiter}${s.env.PATH}`, LANE_BROKER_TEST_STORE_DISK: `${1024 ** 4},${2 * 1024 ** 4}` };
  s.npmCiCalls = () => (fs.existsSync(log) ? fs.readFileSync(log, 'utf8').split('\n').filter((l) => l.startsWith('ci ')).length : 0);
  s.npmEnvLog = () => (fs.existsSync(envLog) ? fs.readFileSync(envLog, 'utf8') : '');
  s.storeDir = path.join(s.runnerRoot, 'deps-cache');
  s.storedKeys = () => (fs.existsSync(s.storeDir) ? fs.readdirSync(s.storeDir).filter((n) => /^[0-9a-f]{64}$/.test(n)) : []);
  return s;
}

/**
 * The command run on the runner after deps: it must find a working `.bin` command, and it records what an
 * in-place write to an installed file does (written to `marker`, an absolute path outside the work dir).
 */
function probeCommand(marker) {
  const script = `
    const fs = require('fs');
    const { execFileSync } = require('child_process');
    const out = execFileSync('node_modules/.bin/hello-tool', { encoding: 'utf8' }).trim();
    let inPlace = 'wrote';
    try { fs.appendFileSync('node_modules/hello-tool/package.json', ' '); } catch (e) { inPlace = e.code; }
    fs.writeFileSync('node_modules/hello-tool/new-file.txt', 'creating a file works');
    let hooksPath = null;
    try { hooksPath = execFileSync('git', ['config', '--get', 'core.hooksPath'], { encoding: 'utf8' }).trim(); } catch {}
    fs.writeFileSync(${JSON.stringify(marker)}, JSON.stringify({ out, inPlace, hooksPath, cwd: process.cwd(), tmpdir: process.env.TMPDIR }));
  `;
  return ['node', '-e', script];
}

const lastRow = (state) => fs.readFileSync(paths(state).history, 'utf8').trim().split('\n').map((l) => JSON.parse(l)).at(-1);

function runnerConfig(s) {
  const prev = process.env.LANE_BROKER_HOME;
  process.env.LANE_BROKER_HOME = s.runnerHome;
  try {
    return loadGlobalConfig();
  } finally {
    if (prev === undefined) delete process.env.LANE_BROKER_HOME;
    else process.env.LANE_BROKER_HOME = prev;
  }
}

/**
 * The runner side of one remote run without the transport, about 2 s cheaper than `runLane`: the tracked files land
 * in a fresh work dir with remote-exec's own snapshot commit, under a per-run TMPDIR, and `lane remote-pipeline`
 * runs a pipeline.json built from the lane's and the runner's config as remote-exec builds it.
 */
async function runPipeline(s, repoDir, { marker, env = s.env, argv, registries } = {}) {
  const markerPath = marker ?? path.join(tmpDir('deps-cache-marker'), 'probe.json');
  // PKG-816: the runner's own layout, `<root>/tickets/<id>`: the pipeline finds its store from there
  const ticketDir = path.join(s.runnerRoot, 'tickets', `deps-cache-ticket-${randomUUID()}`);
  fs.mkdirSync(ticketDir, { recursive: true });
  const workDir = path.join(ticketDir, 'work');
  const tracked = execFileSync('git', ['ls-files', '-z'], { cwd: repoDir, encoding: 'utf8' }).split('\0').filter(Boolean);
  for (const rel of tracked) fs.cpSync(path.join(repoDir, rel), path.join(workDir, rel));
  assert.deepEqual(gitInitSnapshot(workDir), { ok: true });
  const lane = JSON.parse(fs.readFileSync(path.join(workDir, '.lane-broker.json'), 'utf8')).lanes.default;
  const runnerCfg = runnerConfig(s);
  fs.writeFileSync(path.join(ticketDir, 'pipeline.json'), JSON.stringify({
    workDir,
    relCwd: '',
    remoteDeps: lane.remoteDeps ?? [],
    remoteSetup: [],
    argv: argv ?? probeCommand(markerPath),
    npmCacheDir: path.join(s.runnerRoot, 'npm-cache'),
    npmUserConfig: path.join(s.runnerRoot, 'npmrc'),
    depsCache: {
      enabled: lane.remoteDepsCache !== false && runnerCfg.remoteDepsCache,
      rootScriptsSafe: lane.remoteDepsCacheRootScriptsSafe === true,
      keyFiles: lane.remoteDepsCacheKeyFiles ?? [],
      maxBytes: runnerCfg.remoteDepsCacheMaxBytes,
      registries,
    },
  }));
  const runTmp = tmpDir('deps-cache-run-tmp');
  const child = spawn(process.execPath, [BIN, 'remote-pipeline', ticketDir], {
    cwd: workDir,
    env: { ...env, LANE_FAKE_RUNNER: '1', LANE_BROKER_HOME: s.runnerHome, LANE_BROKER_STATE: s.runnerState, TMPDIR: runTmp, TMP: runTmp, TEMP: runTmp },
  });
  let stderr = '';
  child.stderr.on('data', (d) => (stderr += d));
  let stdout = '';
  child.stdout.on('data', (d) => (stdout += d));
  const code = await new Promise((resolve) => child.on('close', resolve));
  const deps = readJsonSafe(path.join(ticketDir, 'deps.json'));
  const probe = fs.existsSync(markerPath) ? JSON.parse(fs.readFileSync(markerPath, 'utf8')) : null;
  return { code, stdout, stderr, probe, cwd: workDir, row: { depsCache: deps?.outcome, depsMs: deps?.ms } };
}

/** An assertion message for a pipeline run that must have succeeded: the exit code and the tail of the install's own stdout and stderr, which a bare `stderr` loses when npm dies by a signal. */
const describeRun = (r, tailChars = 2000) => `exit ${r.code}\n--- stdout tail ---\n${r.stdout.slice(-tailChars)}\n--- stderr tail ---\n${r.stderr.slice(-tailChars)}`;

async function runLane(s, repoDir, { repo = 'r', marker, env = s.env } = {}) {
  const markerPath = marker ?? path.join(tmpDir('deps-cache-marker'), 'probe.json');
  const r = await laneRun(['run', '--repo', repo, '--lane', 'default', '--', ...probeCommand(markerPath)], { env, cwd: repoDir });
  const probe = fs.existsSync(markerPath) ? JSON.parse(fs.readFileSync(markerPath, 'utf8')) : null;
  return { ...r, probe, row: r.code === 0 || fs.existsSync(paths(s.state).history) ? lastRow(s.state) : null };
}

test('a miss installs and publishes; the next run is a hit that runs no npm ci, is faster, and has a working .bin', async () => {
  const s = setupWithNpmSpy();
  const repoDir = makeGitWorktree(repoFiles());

  const first = await runLane(s, repoDir);
  assert.equal(first.code, 0, first.stderr);
  assert.equal(first.row.depsCache, 'miss');
  assert.match(first.stderr, /deps-cache miss key=[0-9a-f]{12} dir=\. ms=\d+ published=yes/);
  assert.equal(first.probe.out, 'hello from the bin');
  assert.equal(s.npmCiCalls(), 1);
  assert.equal(s.storedKeys().length, 1);

  const second = await runLane(s, repoDir);
  assert.equal(second.code, 0, second.stderr);
  assert.equal(second.row.depsCache, 'hit');
  assert.match(second.stderr, /deps-cache hit key=[0-9a-f]{12} dir=\. ms=\d+/);
  assert.equal(s.npmCiCalls(), 1, 'a hit runs no npm ci');
  assert.equal(second.probe.out, 'hello from the bin', 'the .bin symlink works in the materialized tree');
  assert.equal(s.storedKeys().length, 1, 'same key, no second entry');
  assert.equal(second.probe.inPlace, 'wrote', 'the hit is a private copy: an in-place write to an installed file just works');
});

test('what a lane does to its own tree never reaches the store: the next hit gets the original bytes', async () => {
  const s = setupWithNpmSpy();
  const repoDir = makeGitWorktree(repoFiles());
  await runPipeline(s, repoDir); // miss: publishes
  const hit = await runPipeline(s, repoDir); // hit: its command appended to an installed file and added a new one
  assert.equal(hit.probe.inPlace, 'wrote');
  const key = s.storedKeys()[0];
  const storedTree = path.join(s.storeDir, key, 'node_modules');
  assert.equal(JSON.parse(fs.readFileSync(path.join(storedTree, 'hello-tool', 'package.json'), 'utf8')).name, 'hello-tool');
  assert.ok(!fs.readFileSync(path.join(storedTree, 'hello-tool', 'package.json'), 'utf8').endsWith(' '), 'the in-place append stayed in the lane\'s copy');
  assert.equal(fs.existsSync(path.join(storedTree, 'hello-tool', 'new-file.txt')), false, 'files a lane created never reach the store');
  assert.equal(fs.existsSync(path.join(storedTree, '.bin', 'hello-tool')), true);
  if (!IS_ROOT) assert.equal(fs.statSync(path.join(storedTree, 'hello-tool', 'package.json')).mode & 0o222, 0, 'the store stays read-only');
});

test('a lockfile change is a miss and installs again', async () => {
  const s = setupWithNpmSpy();
  await runPipeline(s, makeGitWorktree(repoFiles()));
  assert.equal(s.npmCiCalls(), 1);

  const changed = await runPipeline(s, makeGitWorktree(repoFiles({ lockEdit: (lock) => (lock.packages[''].version = '1.0.1') })));
  assert.equal(changed.code, 0, changed.stderr);
  assert.equal(changed.row.depsCache, 'miss');
  assert.equal(s.npmCiCalls(), 2);
  assert.equal(s.storedKeys().length, 2);
});

test('a lane with remoteDepsCache false opts out: it installs every time, publishes nothing, and does not read the store', async () => {
  const s = setupWithNpmSpy();
  await runLane(s, makeGitWorktree(repoFiles())); // populate the store with the very same key
  assert.equal(s.storedKeys().length, 1);
  assert.equal(s.npmCiCalls(), 1);

  const optedOut = await runLane(s, makeGitWorktree(repoFiles({ laneExtra: { remoteDepsCache: false } })));
  assert.equal(optedOut.code, 0, optedOut.stderr);
  assert.equal(optedOut.row.depsCache, 'skip');
  assert.match(optedOut.stderr, /deps-cache skip dir=\. ms=\d+ reason=disabled/);
  assert.equal(s.npmCiCalls(), 2, 'it ran npm ci even though the store held this exact key');
  assert.equal(optedOut.probe.out, 'hello from the bin');
});

test('the runner-wide remoteDepsCache false switch disables the cache for every lane', async () => {
  const s = setupWithNpmSpy();
  writeGlobalConfig(s.runnerHome, { sampleMs: 50, capacity: 4, remoteDepsCache: false });
  const repoDir = makeGitWorktree(repoFiles());
  const a = await runLane(s, repoDir);
  const b = await runLane(s, repoDir);
  assert.equal(a.row.depsCache, 'skip');
  assert.equal(b.row.depsCache, 'skip');
  assert.equal(s.npmCiCalls(), 2);
  assert.equal(fs.existsSync(s.storeDir), false, 'nothing was ever published');
});

test('an install that writes outside node_modules is not cached, says why, and still runs on its own tree', async () => {
  const s = setupWithNpmSpy();
  const repoDir = makeGitWorktree(repoFiles({ postinstall: 'outside' }));

  const first = await runPipeline(s, repoDir);
  assert.equal(first.code, 0, first.stderr);
  assert.equal(first.row.depsCache, 'miss');
  assert.match(first.stderr, /deps-cache miss key=[0-9a-f]{12} dir=\. ms=\d+ published=no reason="install changed files outside node_modules: generated-by-postinstall\.txt"/);
  assert.equal(first.probe.out, 'hello from the bin', 'the tree is usable for this run');
  assert.equal(s.storedKeys().length, 0);

  const second = await runPipeline(s, repoDir);
  assert.equal(second.row.depsCache, 'miss', 'never a hit: the postinstall must run again');
  assert.equal(s.npmCiCalls(), 2);
});

test('a store bound that holds one tree: publishing a second key evicts the first, and releasing the lease trims what the lease had protected', async () => {
  const s = setupWithNpmSpy();
  const a = await runPipeline(s, makeGitWorktree(repoFiles()));
  assert.equal(a.row.depsCache, 'miss');
  const [keyA] = s.storedKeys();
  const bytes = JSON.parse(fs.readFileSync(path.join(s.storeDir, keyA, 'meta.json'), 'utf8')).bytes;

  writeGlobalConfig(s.runnerHome, { sampleMs: 50, capacity: 4, remoteDepsCacheMaxBytes: bytes + 1 });
  const b = await runPipeline(s, makeGitWorktree(repoFiles({ lockEdit: (lock) => (lock.packages[''].version = '2.0.0') })));
  assert.equal(b.row.depsCache, 'miss');
  const keysAfterB = s.storedKeys();
  assert.equal(keysAfterB.length, 1);
  assert.notEqual(keysAfterB[0], keyA, 'the older key was evicted, the newer one kept');
  assert.deepEqual(fs.readdirSync(s.storeDir).filter((n) => n.startsWith('.trash-') || n.startsWith('.tmp-')), []);

  writeGlobalConfig(s.runnerHome, { sampleMs: 50, capacity: 4, remoteDepsCacheMaxBytes: 1 });
  const c = await runPipeline(s, makeGitWorktree(repoFiles({ lockEdit: (lock) => (lock.packages[''].version = '3.0.0') })));
  assert.equal(c.row.depsCache, 'miss');
  assert.equal(s.storedKeys().length, 0, 'over the bound only while this run held its lease; trimmed when it released it');
});

test('two real runs missing on the same key at once both succeed and leave one intact entry that the next run hits', async () => {
  const s = setupWithNpmSpy();
  const files = repoFiles();
  const [a, b] = await Promise.all([
    runPipeline(s, makeGitWorktree(files)),
    runPipeline(s, makeGitWorktree(files)),
  ]);
  assert.equal(a.code, 0, describeRun(a));
  assert.equal(b.code, 0, describeRun(b));
  assert.equal(a.probe.out, 'hello from the bin');
  assert.equal(b.probe.out, 'hello from the bin');
  assert.equal(s.storedKeys().length, 1);
  assert.deepEqual(fs.readdirSync(s.storeDir).filter((n) => n.startsWith('.tmp-')), []);

  const calls = s.npmCiCalls();
  const next = await runPipeline(s, makeGitWorktree(files));
  assert.equal(next.row.depsCache, 'hit');
  assert.equal(s.npmCiCalls(), calls, 'the entry the racing runs left behind is complete');
  assert.equal(next.probe.out, 'hello from the bin');
});


test('an install that embeds its own absolute path in a text file is cached, and the next run (another work dir) gets it rewritten', async () => {
  const s = setupWithNpmSpy();
  const repoDir = makeGitWorktree(repoFiles({ postinstall: 'embed' }));

  const first = await runPipeline(s, repoDir);
  assert.equal(first.code, 0, first.stderr);
  assert.equal(first.row.depsCache, 'miss');
  assert.match(first.stderr, /deps-cache miss key=[0-9a-f]{12} dir=\. ms=\d+ published=yes/);
  assert.equal(s.storedKeys().length, 1);
  const recorded = JSON.parse(fs.readFileSync(path.join(s.storeDir, s.storedKeys()[0], 'meta.json'), 'utf8')).relocation;
  assert.deepEqual(recorded.entries, [{ relPath: 'hello-tool/where.txt', kind: 'text' }]);

  const second = await runPipeline(s, repoDir);
  assert.equal(second.row.depsCache, 'hit');
  assert.equal(s.npmCiCalls(), 1, 'a hit runs no npm ci');
  assert.equal(second.probe.out, 'hello from the bin');
});

test('a node-gyp build tree (Makefile and config.gypi naming the work dir) is cached without its intermediates, and the next run hits (BRAIN-423)', async () => {
  const s = setupWithNpmSpy();
  const repoDir = makeGitWorktree(repoFiles({ postinstall: 'node-gyp' }));

  const first = await runPipeline(s, repoDir);
  assert.equal(first.code, 0, first.stderr);
  assert.equal(first.row.depsCache, 'miss');
  assert.match(first.stderr, /deps-cache miss key=[0-9a-f]{12} dir=\. ms=\d+ published=yes/);
  const stored = path.join(s.storeDir, s.storedKeys()[0], 'node_modules', 'hello-tool');
  assert.deepEqual(fs.readdirSync(path.join(stored, 'build')), ['Release']);
  assert.ok(fs.existsSync(path.join(stored, 'build', 'Release', 'hello.node')));

  const second = await runPipeline(s, repoDir);
  assert.equal(second.row.depsCache, 'hit');
  assert.equal(s.npmCiCalls(), 1, 'a hit runs no npm ci');
  assert.equal(second.probe.out, 'hello from the bin');
});

test('a jiti cache under node_modules/.cache/jiti with an ambiguous path is left out: the tree publishes without it and the next run hits', async () => {
  const s = setupWithNpmSpy();
  const repoDir = makeGitWorktree(repoFiles({ postinstall: 'jiti-cache' }));

  const first = await runPipeline(s, repoDir);
  assert.equal(first.code, 0, describeRun(first));
  assert.equal(first.row.depsCache, 'miss');
  assert.match(first.stderr, /published=yes/);
  assert.equal(s.storedKeys().length, 1);
  assert.equal(fs.existsSync(path.join(s.storeDir, s.storedKeys()[0], 'node_modules', '.cache', 'jiti')), false, 'the store holds no jiti cache');

  const second = await runPipeline(s, repoDir);
  assert.equal(second.row.depsCache, 'hit');
  assert.equal(s.npmCiCalls(), 1, 'a hit runs no npm ci');
  assert.equal(fs.existsSync(path.join(second.cwd, 'node_modules', '.cache', 'jiti')), false, 'the hit tree has no node_modules/.cache/jiti');
  assert.equal(second.probe.out, 'hello from the bin');
});

test('a package\'s own node_modules/.cache entry is stored and is still there on a hit', async () => {
  const s = setupWithNpmSpy();
  const repoDir = makeGitWorktree(repoFiles({ postinstall: 'pkg-cache' }));
  const first = await runPipeline(s, repoDir);
  assert.equal(first.code, 0, describeRun(first));
  assert.match(first.stderr, /published=yes/);
  const second = await runPipeline(s, repoDir);
  assert.equal(second.row.depsCache, 'hit');
  assert.equal(s.npmCiCalls(), 1, 'a hit runs no npm ci');
  assert.equal(fs.readFileSync(path.join(second.cwd, 'node_modules', '.cache', 'hello-tool', 'data.json'), 'utf8'), 'needed-at-runtime');
});

test('an ambiguous path in a package\'s own node_modules/.cache entry still skips the cache', async () => {
  const s = setupWithNpmSpy();
  const first = await runPipeline(s, makeGitWorktree(repoFiles({ postinstall: 'pkg-cache-ambiguous' })));
  assert.equal(first.code, 0, describeRun(first));
  assert.equal(first.row.depsCache, 'skip');
  assert.match(first.stderr, /reason=absolute-install-path-ambiguous file=\.cache\/hello-tool\/data\.json/);
  assert.equal(s.storedKeys().length, 0);
});

test('the same ambiguous file outside node_modules/.cache/jiti still skips the cache', async () => {
  const s = setupWithNpmSpy();
  const first = await runPipeline(s, makeGitWorktree(repoFiles({ postinstall: 'jiti-lookalike' })));
  assert.equal(first.code, 0, describeRun(first));
  assert.equal(first.row.depsCache, 'skip');
  assert.match(first.stderr, /reason=absolute-install-path-ambiguous file=hello-tool\/jiti\.mjs/);
  assert.equal(s.storedKeys().length, 0);
});

test('a snapshot with more than ~6,700 loose objects (the trigger of git gc --auto) still publishes: the snapshot commit starts no gc (BRAIN-423)', async () => {
  const s = setupWithNpmSpy();
  const files = repoFiles();
  for (let i = 0; i < 7200; i += 1) files[`many/f${i}.txt`] = `file ${i}\n`;
  const repoDir = makeGitWorktree(files);

  const first = await runPipeline(s, repoDir);
  assert.equal(first.code, 0, first.stderr);
  assert.match(first.stderr, /deps-cache miss key=[0-9a-f]{12} dir=\. ms=\d+ published=yes/);
  assert.equal(s.storedKeys().length, 1);
  const second = await runPipeline(s, repoDir);
  assert.equal(second.row.depsCache, 'hit');
});

test('an install script that creates a git tag (a ref change) is not published (BRAIN-423)', async () => {
  const s = setupWithNpmSpy();
  const run = await runPipeline(s, makeGitWorktree(repoFiles({ postinstall: 'git-tag' })));
  assert.equal(run.code, 0, run.stderr);
  assert.match(run.stderr, /published=no reason="install changed files outside node_modules: .*\.git/);
  assert.equal(s.storedKeys().length, 0);
});

test('a hit whose relocation cannot be verified is discarded and installed normally, with the reason logged', async () => {
  const s = setupWithNpmSpy();
  const repoDir = makeGitWorktree(repoFiles({ postinstall: 'embed' }));
  await runPipeline(s, repoDir);
  const meta = path.join(s.storeDir, s.storedKeys()[0], 'meta.json');
  const record = JSON.parse(fs.readFileSync(meta, 'utf8'));
  record.relocation.entries.push({ relPath: 'hello-tool/package.json', kind: 'text' }); // names no install path
  fs.chmodSync(meta, 0o644);
  fs.writeFileSync(meta, JSON.stringify(record));

  const second = await runPipeline(s, repoDir);
  assert.equal(second.code, 0, second.stderr);
  assert.match(second.stderr, /deps-cache materialize failed, installing instead: relocation: hello-tool\/package\.json holds no placeholder/);
  assert.equal(s.npmCiCalls(), 2, 'it installed');
  assert.equal(second.probe.out, 'hello from the bin');
});

test('a binary file that embeds the install path keeps the tree out of the cache', async () => {
  const s = setupWithNpmSpy();
  const first = await runPipeline(s, makeGitWorktree(repoFiles({ postinstall: 'embed-big' })));
  assert.equal(first.code, 0, first.stderr);
  assert.equal(first.row.depsCache, 'skip');
  assert.match(first.stderr, /reason=absolute-install-path-binary file=hello-tool\/native\.bin/);
  assert.equal(s.storedKeys().length, 0);
});

test('a changed environment variable is a miss', async () => {
  const s = setupWithNpmSpy();
  const repoDir = makeGitWorktree(repoFiles());
  await runPipeline(s, repoDir);
  assert.equal((await runPipeline(s, repoDir)).row.depsCache, 'hit');
  const changed = await runPipeline(s, repoDir, { env: { ...s.env, CXX: 'a-different-compiler' } });
  assert.equal(changed.code, 0, changed.stderr);
  assert.equal(changed.row.depsCache, 'miss');
  assert.equal(s.storedKeys().length, 2);
  const volatile = await runPipeline(s, repoDir, { env: { ...s.env, SSH_CONNECTION: '1.2.3.4 1 5.6.7.8 22', LANE_FAKE_OTHER: 'x' } });
  assert.equal(volatile.row.depsCache, 'hit', 'ssh and lane variables are excluded from the key');
});

test('a changed file: tarball is a miss and installs again', async () => {
  const s = setupWithNpmSpy();
  await runPipeline(s, makeGitWorktree(repoFiles()));
  const changed = await runPipeline(s, makeGitWorktree(repoFiles({ tarball: Buffer.concat([fixtureBase().tarball, Buffer.from('changed')]) })));
  assert.equal(changed.row.depsCache, 'miss');
  assert.equal(s.npmCiCalls(), 2, 'it did not reuse the cached tree for the changed tarball');
  assert.equal(s.storedKeys().length, 2);
});

test('a lock that is not pinned to content is skipped with its reason, and the run still installs', async () => {
  const s = setupWithNpmSpy();
  const noIntegrity = (lock) => delete lock.packages['node_modules/hello-tool'].integrity;
  const run = await runPipeline(s, makeGitWorktree(repoFiles({ lockEdit: noIntegrity })));
  assert.equal(run.code, 0, run.stderr);
  assert.equal(run.row.depsCache, 'skip');
  assert.match(run.stderr, /deps-cache skip dir=\. ms=\d+ reason="lock entry node_modules\/hello-tool resolves to an unpinned source/);
  assert.equal(s.storedKeys().length, 0);
});

test('BRAIN-1010: pipeline.json depsCache.registries decides whether a private-registry lock is cached', async () => {
  const s = setupWithNpmSpy();
  const privateHost = 'https://npm.tail615381.ts.net/';
  const onPrivate = (lock) => { lock.packages['node_modules/hello-tool'].resolved = `${privateHost}hello-tool/-/hello-tool-1.0.0.tgz`; };
  const repo = () => makeGitWorktree(repoFiles({ lockEdit: onPrivate }));
  const refused = await runPipeline(s, repo());
  assert.match(refused.stderr, /deps-cache skip dir=\. ms=\d+ reason="lock entry node_modules\/hello-tool resolves to a registry not in depsCacheRegistries: https:\/\/npm\.tail615381\.ts\.net"/);
  const allowed = await runPipeline(s, repo(), { registries: ['https://registry.npmjs.org/', privateHost] });
  assert.doesNotMatch(allowed.stderr, /not in depsCacheRegistries/);
});

test('a root lifecycle script outside the allowlist skips the cache unless the lane declares root scripts safe', async () => {
  const s = setupWithNpmSpy();
  const skipped = await runPipeline(s, makeGitWorktree(repoFiles({ postinstall: 'harmless', rootScriptsSafe: false })));
  assert.equal(skipped.code, 0, skipped.stderr);
  assert.equal(skipped.row.depsCache, 'skip');
  assert.match(skipped.stderr, /reason="root lifecycle script not known to leave node_modules alone \(postinstall: node -e/);
  assert.equal(s.storedKeys().length, 0);

  const declared = await runPipeline(s, makeGitWorktree(repoFiles({ postinstall: 'harmless', rootScriptsSafe: true })));
  assert.equal(declared.row.depsCache, 'miss');
  assert.equal(s.storedKeys().length, 1);
});

test('PKG-277: a non-workspace repo with safe root scripts keys its remoteDepsCacheKeyFiles: edit one and the cache misses, edit anything else and it hits', async () => {
  const s = setupWithNpmSpy();
  const files = repoFiles({ postinstall: 'harmless' });
  const run = async (edit = {}) => runPipeline(s, makeGitWorktree({ ...files, 'unrelated.txt': 'one', ...edit }));
  const cold = await run();
  assert.equal(cold.row.depsCache, 'miss');
  assert.match(cold.stderr, /published=yes/);
  assert.equal((await run()).row.depsCache, 'hit');
  assert.equal((await run({ 'unrelated.txt': 'two' })).row.depsCache, 'hit', 'an unrelated file is not in the key');
  const regenerated = await run({ 'gen-input.txt': 'generator input two' });
  assert.equal(regenerated.row.depsCache, 'miss', 'a changed key file must miss');
  assert.equal(s.npmCiCalls(), 2);
  assert.equal(s.storedKeys().length, 2);
});

test('the allowlisted prepare script (git config core.hooksPath) does not stop a tree being cached', async () => {
  const s = setupWithNpmSpy();
  const repoDir = makeGitWorktree(repoFiles({ prepare: 'git config core.hooksPath .githooks || true' }));
  const first = await runPipeline(s, repoDir);
  assert.equal(first.code, 0, first.stderr);
  assert.match(first.stderr, /deps-cache miss key=[0-9a-f]{12} dir=\. ms=\d+ published=yes/);
  assert.equal((await runPipeline(s, repoDir)).row.depsCache, 'hit');
});

test('an install npm did not fully record (a simulated missing optional dependency) is not published', async () => {
  const s = setupWithNpmSpy();
  const run = await runPipeline(s, makeGitWorktree(repoFiles({ postinstall: 'drop-installed-record' })));
  assert.equal(run.code, 0, run.stderr);
  assert.equal(run.row.depsCache, 'skip');
  assert.match(run.stderr, /deps-cache skip key=[0-9a-f]{12} dir=\. ms=\d+ reason=incomplete-optional missing=hello-tool/);
  assert.equal(s.storedKeys().length, 0);
});

test('every hit replays the allowlisted root script: core.hooksPath is set in the work dir whether the tree was installed or copied', async () => {
  const s = setupWithNpmSpy();
  const repoDir = makeGitWorktree(repoFiles({ prepare: 'git config core.hooksPath .githooks || true' }));
  const miss = await runPipeline(s, repoDir);
  assert.equal(miss.row.depsCache, 'miss');
  assert.equal(miss.probe.hooksPath, '.githooks', 'npm ci ran the script');

  const hit = await runPipeline(s, repoDir);
  assert.equal(hit.row.depsCache, 'hit');
  assert.equal(s.npmCiCalls(), 1);
  assert.equal(hit.probe.hooksPath, '.githooks', 'the hit replayed it, since npm ci did not run');
});

test('a root script that writes anything else under .git (a hook file) is not published', async () => {
  const s = setupWithNpmSpy();
  const run = await runPipeline(s, makeGitWorktree(repoFiles({ postinstall: 'hook-file' })));
  assert.equal(run.code, 0, run.stderr);
  assert.equal(run.row.depsCache, 'miss');
  assert.match(run.stderr, /published=no reason="install changed files outside node_modules: .*\.git\/hooks/);
  assert.equal(s.storedKeys().length, 0);
});

test('a prepublish root script (which npm ci runs) is not cached unless the lane declares it safe', async () => {
  const s = setupWithNpmSpy();
  const run = await runPipeline(s, makeGitWorktree(repoFiles({ scripts: { prepublish: 'node -e 0' } })));
  assert.equal(run.code, 0, run.stderr);
  assert.equal(run.row.depsCache, 'skip');
  assert.match(run.stderr, /reason="root lifecycle script not known to leave node_modules alone \(prepublish: node -e 0\)"/);
  assert.equal(s.storedKeys().length, 0);
});

test('a variable an .npmrc reads from a scrubbed name (LANE_OMIT) never reaches npm, so two values can not produce a false hit', async () => {
  const s = setupWithNpmSpy();
  const repoDir = makeGitWorktree(repoFiles({ dev: true, npmrcExtra: 'omit=${LANE_OMIT}\n' }));
  // if LANE_OMIT=dev reached npm it would leave the (dev) tool out of the tree and the command would fail
  const omitDev = await runPipeline(s, repoDir, { env: { ...s.env, LANE_OMIT: 'dev' } });
  assert.equal(omitDev.code, 0, omitDev.stderr);
  assert.equal(omitDev.probe.out, 'hello from the bin', 'the tree is the one a run without LANE_OMIT gets');
  const other = await runPipeline(s, repoDir, { env: { ...s.env, LANE_OMIT: 'optional' } });
  assert.equal(other.code, 0, other.stderr);
  assert.equal(other.probe.out, 'hello from the bin');
  assert.equal(other.row.depsCache, 'hit', 'same effective environment, same key');
  assert.equal(s.storedKeys().length, 1);
});

test('the per-run TMPDIR path is recorded for relocation too', async () => {
  const s = setupWithNpmSpy();
  const run = await runPipeline(s, makeGitWorktree(repoFiles({ postinstall: 'embed-tmpdir' })));
  assert.equal(run.code, 0, run.stderr);
  assert.equal(run.row.depsCache, 'miss');
  const recorded = JSON.parse(fs.readFileSync(path.join(s.storeDir, s.storedKeys()[0], 'meta.json'), 'utf8')).relocation;
  assert.deepEqual(recorded.entries, [{ relPath: 'hello-tool/tmp.txt', kind: 'text' }]);
  assert.deepEqual(recorded.prefixes.map((p) => p.roles), [['TMPDIR', 'TMP', 'TEMP']]);
});

test('runs submitted with different LC_ALL / LC_CTYPE / LANG share one key: the second is a hit (BRAIN-429)', async () => {
  const s = setupWithNpmSpy();
  const repoDir = makeGitWorktree(repoFiles());
  const first = await runPipeline(s, repoDir, { env: { ...s.env, LC_ALL: 'en_US.UTF-8', LANG: 'en_US.UTF-8' } });
  assert.equal(first.row.depsCache, 'miss');
  const second = await runPipeline(s, repoDir, { env: { ...s.env, LC_ALL: undefined, LC_CTYPE: 'C', LANG: 'fr_FR.UTF-8' } });
  assert.equal(second.code, 0, second.stderr);
  assert.match(second.stderr, /deps-cache hit key=/);
  assert.equal(s.storedKeys().length, 1);
});

test('SSH_AUTH_SOCK reaches the install (a git+ssh dependency needs it) but is not part of the key', async () => {
  const s = setupWithNpmSpy();
  const repoDir = makeGitWorktree(repoFiles());
  const first = await runLane(s, repoDir, { env: { ...s.env, SSH_AUTH_SOCK: '/run/agent-one.sock' } });
  assert.equal(first.row.depsCache, 'miss');
  assert.match(s.npmEnvLog(), /ssh_auth_sock=\/run\/agent-one\.sock/, 'npm ci was started with the agent socket');

  const second = await runLane(s, repoDir, { env: { ...s.env, SSH_AUTH_SOCK: '/run/agent-two.sock', GIT_SSH_COMMAND: 'ssh -i /other' } });
  assert.equal(second.row.depsCache, 'hit', 'a different agent socket is the same key');
});

test('with ignore-scripts in effect (from .npmrc) a hit does not replay the root script a miss did not run', async () => {
  const s = setupWithNpmSpy();
  const repoDir = makeGitWorktree(repoFiles({ prepare: 'git config core.hooksPath .githooks || true', npmrcExtra: 'ignore-scripts=true\n' }));
  const miss = await runPipeline(s, repoDir);
  assert.equal(miss.row.depsCache, 'miss');
  assert.equal(miss.probe.hooksPath, null, 'npm ci ran no scripts');
  const hit = await runPipeline(s, repoDir);
  assert.equal(hit.row.depsCache, 'hit');
  assert.equal(hit.probe.hooksPath, null, 'and neither did the hit');
});

// ---- BRAIN-466: npm workspaces ----

/**
 * A real npm-workspace repo, built offline: the root depends on hello-tool 1.0.0 and the `@x/api` workspace on
 * hello-tool 2.0.0 (both local tarballs), so npm installs the second under `packages/api/node_modules`.
 * `@x/web` depends on `@x/api`, which npm satisfies with a workspace link.
 */
const workspaceFixture = (() => {
  let built;
  return () => {
    if (built) return built;
    const dir = tmpDir('deps-cache-workspace-fixture');
    const npmEnv = { ...process.env, HOME: dir, npm_config_cache: path.join(dir, 'cache'), npm_config_userconfig: path.join(dir, 'userrc') };
    const app = path.join(dir, 'app');
    const tarballs = {};
    for (const version of ['1.0.0', '2.0.0']) {
      const tool = path.join(dir, `tool-${version}`);
      fs.mkdirSync(tool, { recursive: true });
      fs.writeFileSync(path.join(tool, 'package.json'), JSON.stringify({ name: 'hello-tool', version }));
      fs.writeFileSync(path.join(tool, 'index.js'), `module.exports = ${JSON.stringify(version)};\n`);
      fs.mkdirSync(app, { recursive: true });
      execFileSync(REAL_NPM, ['pack', '--silent', '--pack-destination', app], { cwd: tool, env: npmEnv });
      tarballs[`hello-tool-${version}.tgz`] = fs.readFileSync(path.join(app, `hello-tool-${version}.tgz`));
    }
    const write = (rel, content) => {
      fs.mkdirSync(path.dirname(path.join(app, rel)), { recursive: true });
      fs.writeFileSync(path.join(app, rel), content);
    };
    write('package.json', JSON.stringify({ name: 'ws-root', version: '1.0.0', private: true, workspaces: ['packages/*'], dependencies: { 'hello-tool': 'file:./hello-tool-1.0.0.tgz' } }));
    write('packages/api/package.json', JSON.stringify({ name: '@x/api', version: '1.0.0', main: 'index.js', dependencies: { 'hello-tool': 'file:../../hello-tool-2.0.0.tgz' } }));
    write('packages/api/index.js', 'module.exports = { source: "workspace source", tool: require("hello-tool") };\n');
    write('packages/web/package.json', JSON.stringify({ name: '@x/web', version: '1.0.0', dependencies: { '@x/api': '*' } }));
    execFileSync(REAL_NPM, ['install', '--offline', '--ignore-scripts', '--no-audit', '--no-fund'], { cwd: app, env: npmEnv });
    built = {
      tarballs,
      files: {
        'package.json': fs.readFileSync(path.join(app, 'package.json'), 'utf8'),
        'package-lock.json': fs.readFileSync(path.join(app, 'package-lock.json'), 'utf8'),
        'packages/api/package.json': fs.readFileSync(path.join(app, 'packages/api/package.json'), 'utf8'),
        'packages/api/index.js': fs.readFileSync(path.join(app, 'packages/api/index.js'), 'utf8'),
        'packages/web/package.json': fs.readFileSync(path.join(app, 'packages/web/package.json'), 'utf8'),
      },
    };
    return built;
  };
})();

function workspaceRepoFiles() {
  const base = workspaceFixture();
  return {
    ...base.files,
    ...Object.fromEntries(Object.entries(base.tarballs).map(([name, bytes]) => [name, bytes])),
    '.npmrc': NPMRC,
    '.lane-broker.json': JSON.stringify({ version: 1, lanes: { default: { weight: 1, remote: true, remoteDeps: ['.'] } } }),
  };
}

/** Run in the work dir: what `@x/api` resolves to, whether its link is a relative symlink, and which hello-tool each side sees. */
function workspaceProbe(marker) {
  const script = `
    const fs = require('fs');
    const path = require('path');
    const api = require('@x/api');
    const web = require.resolve('@x/api', { paths: [path.join(process.cwd(), 'packages/web')] });
    fs.writeFileSync(${JSON.stringify(marker)}, JSON.stringify({
      source: api.source,
      apiTool: api.tool,
      rootTool: require('hello-tool'),
      linkTarget: fs.readlinkSync('node_modules/@x/api'),
      isLink: fs.lstatSync('node_modules/@x/api').isSymbolicLink(),
      resolvedReal: fs.realpathSync(require.resolve('@x/api')),
      webResolvedReal: fs.realpathSync(web),
      cwd: fs.realpathSync(process.cwd()),
      nestedIsDir: fs.lstatSync('packages/api/node_modules/hello-tool').isDirectory(),
      stashLeft: fs.existsSync('node_modules/.lane-workspaces'),
    }));
  `;
  return ['node', '-e', script];
}

test('workspace root generators restore keyed output and regenerate after source changes', async () => {
  const s = setupWithNpmSpy();
  const files = workspaceRepoFiles();
  const manifest = JSON.parse(files['package.json']);
  manifest.scripts = { postinstall: 'node generate.cjs' };
  files['package.json'] = JSON.stringify(manifest);
  const config = JSON.parse(files['.lane-broker.json']);
  config.lanes.default.remoteDepsCacheRootScriptsSafe = true;
  files['.lane-broker.json'] = JSON.stringify(config);
  files['generate.cjs'] = `const fs = require('fs');
    fs.writeFileSync('node_modules/generated-value.json', JSON.stringify({
      value: fs.readFileSync('packages/api/schema.txt', 'utf8')
    }));`;
  const run = async (value) => {
    const repoDir = makeGitWorktree({ ...files, 'packages/api/schema.txt': value });
    const marker = path.join(tmpDir('deps-cache-generator-marker'), 'probe.json');
    const probe = `require('fs').copyFileSync('node_modules/generated-value.json', ${JSON.stringify(marker)})`;
    const result = await runPipeline(s, repoDir, { argv: ['node', '-e', probe] });
    assert.equal(result.code, 0, result.stderr);
    assert.equal(JSON.parse(fs.readFileSync(marker, 'utf8')).value, value);
    return result;
  };
  const first = await run('initial schema');
  assert.equal(first.row.depsCache, 'miss');
  assert.match(first.stderr, /published=yes/);
  const second = await run('initial schema');
  assert.equal(second.row.depsCache, 'hit');
  assert.equal(s.npmCiCalls(), 1, 'generated output survives a hit in another work directory');
  const changed = await run('changed schema');
  assert.equal(changed.row.depsCache, 'miss');
  assert.equal(s.npmCiCalls(), 2, 'new generator inputs require a new install');
});

test('an npm-workspace repo is cached: the second run is a hit that recreates the workspace links and the nested workspace node_modules (BRAIN-466)', async (t) => {
  const s = setupWithNpmSpy();
  const repoDir = makeGitWorktree(workspaceRepoFiles());
  const run = async () => {
    const marker = path.join(tmpDir('deps-cache-ws-marker'), 'probe.json');
    return runPipeline(s, repoDir, { marker, argv: workspaceProbe(marker) });
  };

  const first = await run();
  assert.equal(first.code, 0, first.stderr);
  assert.equal(first.row.depsCache, 'miss');
  assert.match(first.stderr, /published=yes/);
  assert.equal(s.npmCiCalls(), 1);

  const second = await run();
  assert.equal(second.code, 0, second.stderr);
  assert.equal(second.row.depsCache, 'hit');
  assert.equal(s.npmCiCalls(), 1, 'a hit runs no npm ci');
  t.diagnostic(`workspace dependency setup: miss ${first.row.depsMs}ms, hit ${second.row.depsMs}ms; same runner and fixture`);
  for (const { probe } of [first, second]) {
    assert.equal(probe.source, 'workspace source');
    assert.equal(probe.isLink, true);
    assert.equal(probe.linkTarget, '../../packages/api', 'a relative link, as npm ci makes it');
    assert.equal(probe.resolvedReal, path.join(probe.cwd, 'packages/api/index.js'), 'the link leads to the workspace source in THIS run\'s work dir');
    assert.equal(probe.webResolvedReal, probe.resolvedReal);
    assert.equal(probe.rootTool, '1.0.0');
    assert.equal(probe.apiTool, '2.0.0', 'the workspace\'s own conflicting dependency is restored under packages/api/node_modules');
    assert.equal(probe.nestedIsDir, true);
    assert.equal(probe.stashLeft, false);
  }
  assert.equal(second.probe.cwd === first.probe.cwd, false, 'the hit ran in a different work dir');

  const stored = path.join(s.storeDir, s.storedKeys()[0], 'node_modules');
  assert.equal(fs.existsSync(path.join(stored, '@x', 'api')), false, 'the store holds no workspace symlink');
  assert.equal(fs.existsSync(path.join(stored, '.lane-workspaces', 'packages', 'api', 'node_modules', 'hello-tool', 'package.json')), true);
});
