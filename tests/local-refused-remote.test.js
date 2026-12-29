import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { laneRun, writeRepoConfig, gitFixture, waitFor } from './helpers.js';
import { paths } from '../src/state.js';
import { recordQueueCall } from '../src/queue-health.js';
import { locallyRefusedNow, localWindowAllowing } from '../src/resources.js';
import { setup as remoteSetup, tmpDir, markerCmd, detachAndWait, resultOf } from './remote-harness.js';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';

/**
 * BRAIN-320: a `localRefused` lane (rouge's `sim`) that is ALSO
 * remote-eligible must try a remote runner FIRST -- only a fallback to
 * LOCAL execution is refused. Builds on the fake-ssh harness
 * (tests/remote-harness.js) already shared by tests/remote-dispatch.test.js.
 */

/** remoteSetup() writes a `default` lane with `remote: true` but no
 *  `localRefused` -- overwrite the repo config with both flags set. */
function setupLocalRefusedRemote(opts) {
  const ctx = remoteSetup(opts);
  writeRepoConfig(ctx.repoDir, { version: 1, lanes: { default: { weight: 1, remote: true, localRefused: true } } });
  return ctx;
}

test('localRefused + remote + a usable runner: runs REMOTELY, exit from the command', async () => {
  const { env, state, repoDir } = setupLocalRefusedRemote({ ssh: 'normal' });
  const marker = path.join(tmpDir('marker'), 'where');
  const { id, waited } = await detachAndWait(
    ['run', '--repo', 'r', '--lane', 'default', '--detach', '--', ...markerCmd(marker, 0)],
    env,
    repoDir,
  );
  assert.equal(waited.code, 0, `stderr: ${waited.stderr}`);
  assert.equal(fs.readFileSync(marker, 'utf8'), 'remote');
  const result = resultOf(state, id);
  assert.equal(result.executor, 'remote');
});

test('localRefused + remote + runner down: exit 76 (no runner, retryable), never ran locally', async () => {
  const { env, state, repoDir } = setupLocalRefusedRemote({ ssh: 'down' });
  const marker = path.join(tmpDir('marker'), 'where');
  const { id, waited } = await detachAndWait(
    ['run', '--repo', 'r', '--lane', 'default', '--detach', '--', ...markerCmd(marker, 0)],
    env,
    repoDir,
  );
  assert.equal(waited.code, 76, `stderr: ${waited.stderr}`);
  const result = resultOf(state, id);
  assert.match(result.error, /runs only on a remote runner and none can take it now \(skybox: probe exited 255\)/);
  assert.doesNotMatch(result.error, /ROUGE_FLEET_SUBMIT_DSN/);
  assert.equal(fs.existsSync(marker), false, 'the command must never have run locally');
});

test('localRefused + remote + every runner unreachable: exit 76 naming each runner, no DSN variable (BRAIN-455)', async () => {
  const { env, home, state, repoDir } = setupLocalRefusedRemote({ ssh: 'down' });
  const cfg = JSON.parse(fs.readFileSync(path.join(home, 'config.json'), 'utf8'));
  cfg.runners.push({ ...cfg.runners[0], name: 'wintop' });
  fs.writeFileSync(path.join(home, 'config.json'), JSON.stringify(cfg));
  const marker = path.join(tmpDir('marker'), 'where');
  const { id, waited } = await detachAndWait(
    ['run', '--repo', 'r', '--lane', 'default', '--detach', '--', ...markerCmd(marker, 0)],
    env,
    repoDir,
  );
  assert.equal(waited.code, 76, `stderr: ${waited.stderr}`);
  const result = resultOf(state, id);
  assert.match(result.error, /skybox: probe exited 255; wintop: probe exited 255/);
  assert.doesNotMatch(result.error, /ROUGE_FLEET_SUBMIT_DSN/);
  assert.equal(fs.existsSync(marker), false);
});

test('localRefused + remote + runner down + --allow-local-sim: falls back and runs locally', async () => {
  const { env, state, repoDir } = setupLocalRefusedRemote({ ssh: 'down' });
  const marker = path.join(tmpDir('marker'), 'where');
  const { id, waited } = await detachAndWait(
    ['run', '--repo', 'r', '--lane', 'default', '--detach', '--allow-local-sim', '--', ...markerCmd(marker, 0)],
    env,
    repoDir,
  );
  assert.equal(waited.code, 0, `stderr: ${waited.stderr}`);
  assert.equal(fs.readFileSync(marker, 'utf8'), 'local');
  const result = resultOf(state, id);
  assert.equal(result.executor, 'local');
});

test('localRefused WITHOUT remote: refused immediately with exit 69, exactly as today', async () => {
  const { env, repoDir } = remoteSetup({ ssh: 'normal' });
  writeRepoConfig(repoDir, { version: 1, lanes: { default: { weight: 1, localRefused: true } } });
  const result = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--', 'true'], { env, cwd: repoDir });
  assert.equal(result.code, 69);
  assert.match(result.stderr, /refused for local runs/);
});

test('localRefused + remote:true, but forced local via --local: refused immediately with exit 69', async () => {
  const { env, repoDir } = setupLocalRefusedRemote({ ssh: 'normal' });
  const result = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--local', '--local-reason', 'needs ssh', '--', 'true'], { env, cwd: repoDir });
  assert.equal(result.code, 69);
  assert.match(result.stderr, /refused for local runs/);
});

// ---- BRAIN-509: a ticket with no local fallback carries no queue timeout ----

/** Park a ticket in the paused runner's queue and return its runner-side queue entry (where the header's queueTimeoutMs lands as `startDeadline`). */
async function queuedOnPausedRunner(ctx, extraRunArgs = []) {
  fs.mkdirSync(ctx.runnerState, { recursive: true });
  fs.writeFileSync(path.join(ctx.runnerState, 'PAUSE'), 'kept busy for the test');
  const started = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--detach', ...extraRunArgs, '--', ...markerCmd(path.join(tmpDir('marker'), 'where'), 0)], {
    env: ctx.env,
    cwd: ctx.repoDir,
  });
  assert.equal(started.code, 0, `stderr: ${started.stderr}`);
  const queueDir = path.join(ctx.runnerState, 'queue');
  const readQueued = () => {
    const entry = fs.existsSync(queueDir) ? fs.readdirSync(queueDir).find((f) => f.endsWith('.json')) : undefined;
    if (!entry) return null;
    try {
      return JSON.parse(fs.readFileSync(path.join(queueDir, entry), 'utf8'));
    } catch {
      return null; // mid-write
    }
  };
  try {
    const queued = await waitFor(readQueued, { timeoutMs: 60_000, intervalMs: 100 });
    return queued;
  } finally {
    await laneRun(['cancel', started.stdout.trim()], { env: ctx.env });
  }
}

test('BRAIN-509: localRefused + remote sends no queueTimeoutMs even with remoteQueueTimeoutMs configured', async () => {
  const queued = await queuedOnPausedRunner(setupLocalRefusedRemote({ remoteQueueTimeoutMs: 30_000 }));
  assert.equal(queued.startDeadline, undefined);
});

test('BRAIN-509: localRefused + remote + --allow-local-sim DOES send queueTimeoutMs (it can fall back locally)', async () => {
  const queued = await queuedOnPausedRunner(setupLocalRefusedRemote({ remoteQueueTimeoutMs: 30_000 }), ['--allow-local-sim']);
  assert.ok(Number.isFinite(queued.startDeadline), 'the queue timeout must reach the runner');
});

test('BRAIN-509: an ordinary local-eligible remote lane DOES send queueTimeoutMs', async () => {
  const queued = await queuedOnPausedRunner(remoteSetup({ remoteQueueTimeoutMs: 30_000 }));
  assert.ok(Number.isFinite(queued.startDeadline), 'the queue timeout must reach the runner');
});

test('BRAIN-509: a localRefused ticket outlasting remoteQueueTimeoutMs in a busy runner keeps waiting and completes remotely, not exit 69', async () => {
  const ctx = setupLocalRefusedRemote({ remoteQueueTimeoutMs: 300 });
  fs.mkdirSync(ctx.runnerState, { recursive: true });
  const pauseFile = path.join(ctx.runnerState, 'PAUSE');
  fs.writeFileSync(pauseFile, 'kept busy for the test');
  const marker = path.join(tmpDir('marker'), 'where');
  const started = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--detach', '--', ...markerCmd(marker, 0)], { env: ctx.env, cwd: ctx.repoDir });
  assert.equal(started.code, 0, `stderr: ${started.stderr}`);
  const id = started.stdout.trim();
  // Only once the ticket is in the runner's queue does the clock that would have expired it run: hold it paused well
  // past the 300 ms timeout from THAT point, so the test cannot pass by the runner merely starting late.
  const queueDir = path.join(ctx.runnerState, 'queue');
  await waitFor(() => fs.existsSync(queueDir) && fs.readdirSync(queueDir).some((f) => f.endsWith('.json')), { timeoutMs: 60_000, intervalMs: 100 });
  await new Promise((r) => setTimeout(r, 1500));
  fs.rmSync(pauseFile, { force: true });
  const waited = await laneRun(['wait', id, '--timeout', '60s'], { env: ctx.env });
  assert.equal(waited.code, 0, `stderr: ${waited.stderr}`);
  assert.equal(fs.readFileSync(marker, 'utf8'), 'remote');
  assert.equal(resultOf(ctx.state, id).executor, 'remote');
});

// ---- BRAIN-629: localWindow lets named localRefused lanes run on this machine during a window ----

const ALL_DAYS = ['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun'];
/** Always open: two windows that together cover every minute of every day. */
const ALWAYS_OPEN = { timezone: 'UTC', available: [{ days: ALL_DAYS, from: '00:00', to: '23:59' }, { days: ALL_DAYS, from: '23:59', to: '00:00' }] };
/** Closed today: open only on the days other than today (UTC). */
const closedToday = () => ({
  timezone: 'UTC',
  available: [{ days: ALL_DAYS.filter((d) => d !== ALL_DAYS[(new Date().getUTCDay() + 6) % 7]), from: '00:00', to: '23:59' }],
});

function setupWindow({ schedule, lanes, ssh = 'down' }) {
  const ctx = remoteSetup({ ssh });
  writeRepoConfig(ctx.repoDir, {
    version: 1,
    lanes: { e2e: { weight: 1, remote: true, localRefused: true }, train: { weight: 1, remote: true, localRefused: true, maxExecutionCpuCores: 6 }, sim: { weight: 1, remote: true, localRefused: true, class: 'sim' } },
  });
  const cfg = JSON.parse(fs.readFileSync(path.join(ctx.home, 'config.json'), 'utf8'));
  cfg.localWindow = { schedule, lanes };
  fs.writeFileSync(path.join(ctx.home, 'config.json'), JSON.stringify(cfg));
  return ctx;
}

async function runLane(ctx, lane) {
  const marker = path.join(tmpDir('marker'), 'where');
  const { id, waited } = await detachAndWait(['run', '--repo', 'r', '--lane', lane, '--detach', '--', ...markerCmd(marker, 0)], ctx.env, ctx.repoDir);
  return { id, waited, marker };
}

test('BRAIN-629: in-window + listed lane, no runner can take it: runs locally, and the log says why', async () => {
  const ctx = setupWindow({ schedule: ALWAYS_OPEN, lanes: ['e2e'] });
  const { id, waited, marker } = await runLane(ctx, 'e2e');
  assert.equal(waited.code, 0, `stderr: ${waited.stderr}`);
  assert.equal(fs.readFileSync(marker, 'utf8'), 'local');
  assert.equal(resultOf(ctx.state, id).executor, 'local');
  assert.match(fs.readFileSync(paths(ctx.state).admissionLog, 'utf8'), /running locally \(localWindow 00:00-23:59, 23:59-00:00\)/);
});

test('BRAIN-629 + BRAIN-634: a dispatch-only host ignores an open window: listed lane exits 76, never ran', async () => {
  const ctx = setupWindow({ schedule: ALWAYS_OPEN, lanes: ['e2e'] });
  const file = path.join(ctx.home, 'config.json');
  fs.writeFileSync(file, JSON.stringify({ ...JSON.parse(fs.readFileSync(file, 'utf8')), localExecution: 'refused' }));
  const { waited, marker } = await runLane(ctx, 'e2e');
  assert.equal(waited.code, 76, `stderr: ${waited.stderr}`);
  assert.equal(fs.existsSync(marker), false);
});

test('BRAIN-629: in-window + unlisted lane (sim): still refused, exit 76, never ran', async () => {
  const ctx = setupWindow({ schedule: ALWAYS_OPEN, lanes: ['e2e'] });
  const { waited, marker } = await runLane(ctx, 'sim');
  assert.equal(waited.code, 76, `stderr: ${waited.stderr}`);
  assert.equal(fs.existsSync(marker), false);
});

test('BRAIN-629: out-of-window + listed lane: refused exactly as before (exit 76, never ran)', async () => {
  const ctx = setupWindow({ schedule: closedToday(), lanes: ['e2e'] });
  const { waited, marker } = await runLane(ctx, 'e2e');
  assert.equal(waited.code, 76, `stderr: ${waited.stderr}`);
  assert.equal(fs.existsSync(marker), false);
});

test('TPWR-674: in-window lane with an unenforceable CPU ceiling and no runner free: exit 76 (retryable), not 69 CPU_LIMIT_UNAVAILABLE, never ran', async () => {
  const ctx = setupWindow({ schedule: ALWAYS_OPEN, lanes: ['train'] });
  const { id, waited, marker } = await runLane(ctx, 'train');
  assert.equal(waited.code, 76, `stderr: ${waited.stderr}`);
  assert.match(resultOf(ctx.state, id).error, /no runner can take lane "train" now \(skybox: probe exited 255\) and it cannot run locally \(CPU_LIMIT_UNAVAILABLE/);
  assert.equal(fs.existsSync(marker), false);
});

test('BRAIN-629: locallyRefusedNow follows the clock: closed at 00:50, open at 01:00, closed again at 06:01', () => {
  const globalCfg = {
    localWindow: { schedule: { timezone: 'UTC', available: [{ days: ALL_DAYS, from: '01:00', to: '06:00' }] }, lanes: ['e2e'] },
  };
  const e2e = { lane: 'e2e', localRefused: true, allowLocalSim: false };
  const at = (hhmm) => Date.parse(`2026-10-19T${hhmm}:00Z`);
  assert.equal(locallyRefusedNow(e2e, globalCfg, at('00:50')), true);
  assert.equal(locallyRefusedNow(e2e, globalCfg, at('01:00')), false);
  assert.equal(localWindowAllowing(e2e, globalCfg, at('01:00')), '01:00-06:00');
  assert.equal(locallyRefusedNow(e2e, globalCfg, at('05:59')), false);
  assert.equal(locallyRefusedNow(e2e, globalCfg, at('06:01')), true);
  assert.equal(locallyRefusedNow({ ...e2e, lane: 'sim' }, globalCfg, at('03:00')), true, 'an unlisted lane stays refused in the window');
  assert.equal(locallyRefusedNow({ ...e2e, localRefused: false }, globalCfg, at('00:50')), false);
  assert.equal(locallyRefusedNow(e2e, { localWindow: null }, at('03:00')), true);
});

// ---- BRAIN-769: a lane that fell back to a local run prepares its tree first ----

const NPMRC = 'registry=http://127.0.0.1:9\nfetch-retries=0\nfetch-timeout=2000\n';
const REAL_NPM = execFileSync('which', ['npm'], { encoding: 'utf8' }).trim();

/** package.json, package-lock.json and a tarball dependency, built once with real npm offline. */
const depsFixture = (() => {
  let built;
  return () => {
    if (built) return built;
    const dir = tmpDir('brain769-fixture');
    const npmEnv = { ...process.env, HOME: dir, npm_config_cache: path.join(dir, 'cache'), npm_config_userconfig: path.join(dir, 'userrc') };
    const tool = path.join(dir, 'tool');
    const app = path.join(dir, 'app');
    fs.mkdirSync(tool, { recursive: true });
    fs.mkdirSync(app);
    fs.writeFileSync(path.join(tool, 'package.json'), JSON.stringify({ name: 'hello-tool', version: '1.0.0' }));
    execFileSync(REAL_NPM, ['pack', '--silent', '--pack-destination', app], { cwd: tool, env: npmEnv });
    fs.writeFileSync(path.join(app, 'package.json'), JSON.stringify({ name: 'app', version: '1.0.0', private: true, dependencies: { 'hello-tool': 'file:./hello-tool-1.0.0.tgz' } }));
    execFileSync(REAL_NPM, ['install', '--offline', '--ignore-scripts', '--no-audit', '--no-fund'], { cwd: app, env: npmEnv });
    built = Object.fromEntries(['package.json', 'package-lock.json', 'hello-tool-1.0.0.tgz'].map((f) => [f, fs.readFileSync(path.join(app, f))]));
    return built;
  };
})();

/** An ALWAYS_OPEN window harness whose repo is a committed tree with the fixture app and the given lane declarations; no node_modules. */
function setupPrep(laneDecl) {
  const ctx = setupWindow({ schedule: ALWAYS_OPEN, lanes: ['e2e'] });
  for (const [name, content] of Object.entries(depsFixture())) fs.writeFileSync(path.join(ctx.repoDir, name), content);
  fs.writeFileSync(path.join(ctx.repoDir, '.npmrc'), NPMRC);
  fs.mkdirSync(path.join(ctx.repoDir, 'sub'));
  fs.writeFileSync(path.join(ctx.repoDir, 'sub', 'keep'), '');
  writeRepoConfig(ctx.repoDir, {
    version: 1,
    lanes: { e2e: { weight: 1, remote: true, localRefused: true, ...laneDecl }, plain: { weight: 1, remote: true, ...laneDecl } },
  });
  gitFixture(['add', '-A'], ctx.repoDir);
  gitFixture(['commit', '-q', '-m', 'fixture'], ctx.repoDir);
  return ctx;
}

/** A command that records, in `marker`, its cwd and whether the fixture dependency resolves from there. */
const probeCmd = (marker) => [
  'node',
  '-e',
  `const fs = require('fs'); fs.writeFileSync(${JSON.stringify(marker)}, JSON.stringify({ cwd: fs.realpathSync(process.cwd()), dep: require('module').createRequire(process.cwd() + '/').resolve.paths('x').some((p) => fs.existsSync(p + '/hello-tool/package.json')) }))`,
];
const SETUP_MARK = (file) => ['node', '-e', `require('fs').appendFileSync(${JSON.stringify(file)}, 'x')`];

async function runPrepLane(ctx, cmd, { lane = 'e2e', cwd = ctx.repoDir, extra = [] } = {}) {
  const { id, waited } = await detachAndWait(['run', '--repo', 'r', '--lane', lane, '--detach', ...extra, '--', ...cmd], ctx.env, cwd);
  return { id, waited, log: () => fs.readFileSync(path.join(paths(ctx.state).logs, `${id}.log`), 'utf8') };
}

test('BRAIN-769: a fallback lane in a tree lacking node_modules installs, then runs the command', async () => {
  const ctx = setupPrep({ remoteDeps: ['.'] });
  const marker = path.join(tmpDir('marker'), 'probe.json');
  const { waited } = await runPrepLane(ctx, probeCmd(marker));
  assert.equal(waited.code, 0, `stderr: ${waited.stderr}`);
  assert.equal(JSON.parse(fs.readFileSync(marker, 'utf8')).dep, true, 'the dependency was installed before the command ran');
  assert.ok(fs.existsSync(path.join(ctx.repoDir, 'node_modules', 'hello-tool', 'package.json')));
  assert.match(fs.readFileSync(paths(ctx.state).admissionLog, 'utf8'), /preparing tree before local run/);
});

test('BRAIN-769: a failed setup exits 77 with the infrastructure message and the command never runs', async () => {
  const ctx = setupPrep({ remoteDeps: ['.'], remoteSetup: [['node', '-e', 'process.exit(3)']] });
  const marker = path.join(tmpDir('marker'), 'probe.json');
  const { waited, log } = await runPrepLane(ctx, probeCmd(marker));
  assert.equal(waited.code, 77, `stderr: ${waited.stderr}`);
  assert.equal(fs.existsSync(marker), false, 'the command must not run in an unprepared tree');
  assert.match(log(), /lane: local-setup failed \(setup\) — infrastructure, not the command/);
});

test('BRAIN-769: a tree whose dependencies are current is not reinstalled', async () => {
  const ctx = setupPrep({ remoteDeps: ['.'] });
  const first = await runPrepLane(ctx, ['node', '-e', '0']);
  assert.equal(first.waited.code, 0, `stderr: ${first.waited.stderr}`);
  const sentinel = path.join(ctx.repoDir, 'node_modules', 'sentinel');
  fs.writeFileSync(sentinel, '');
  const marker = path.join(tmpDir('marker'), 'probe.json');
  const second = await runPrepLane(ctx, probeCmd(marker));
  assert.equal(second.waited.code, 0, `stderr: ${second.waited.stderr}`);
  assert.ok(fs.existsSync(sentinel), 'npm ci would have removed node_modules');
  assert.equal(JSON.parse(fs.readFileSync(marker, 'utf8')).dep, true);
});

test('BRAIN-769: a stale tree (locked version differs from the installed one) is reinstalled', async () => {
  const ctx = setupPrep({ remoteDeps: ['.'] });
  await runPrepLane(ctx, ['node', '-e', '0']);
  const hiddenFile = path.join(ctx.repoDir, 'node_modules', '.package-lock.json');
  const hidden = JSON.parse(fs.readFileSync(hiddenFile, 'utf8'));
  hidden.packages['node_modules/hello-tool'].version = '0.0.1';
  fs.writeFileSync(hiddenFile, JSON.stringify(hidden));
  const sentinel = path.join(ctx.repoDir, 'node_modules', 'sentinel');
  fs.writeFileSync(sentinel, '');
  const { waited } = await runPrepLane(ctx, ['node', '-e', '0']);
  assert.equal(waited.code, 0, `stderr: ${waited.stderr}`);
  assert.equal(fs.existsSync(sentinel), false, 'npm ci replaced the stale tree');
});

test('BRAIN-769: a setup-only lane runs its setup before the command', async () => {
  const setupLog = path.join(tmpDir('marker'), 'setup.log');
  const ctx = setupPrep({ remoteSetup: [SETUP_MARK(setupLog)] });
  const marker = path.join(tmpDir('marker'), 'probe.json');
  const { waited } = await runPrepLane(ctx, probeCmd(marker));
  assert.equal(waited.code, 0, `stderr: ${waited.stderr}`);
  assert.equal(fs.readFileSync(setupLog, 'utf8'), 'x');
  assert.ok(fs.existsSync(marker));
});

test('BRAIN-769: a command started in a subdirectory runs in that subdirectory of the prepared tree', async () => {
  const ctx = setupPrep({ remoteDeps: ['.'] });
  const marker = path.join(tmpDir('marker'), 'probe.json');
  const { waited } = await runPrepLane(ctx, probeCmd(marker), { cwd: path.join(ctx.repoDir, 'sub') });
  assert.equal(waited.code, 0, `stderr: ${waited.stderr}`);
  const probe = JSON.parse(fs.readFileSync(marker, 'utf8'));
  assert.equal(probe.cwd, fs.realpathSync(path.join(ctx.repoDir, 'sub')));
  assert.equal(probe.dep, true, 'the root install is visible from the subdirectory');
});

test('BRAIN-769: an explicit --local run does not prepare the tree', async () => {
  const setupLog = path.join(tmpDir('marker'), 'setup.log');
  const ctx = setupPrep({ remoteDeps: ['.'], remoteSetup: [SETUP_MARK(setupLog)] });
  const marker = path.join(tmpDir('marker'), 'probe.json');
  const { waited } = await runPrepLane(ctx, probeCmd(marker), { lane: 'plain', extra: ['--local', '--local-reason', 'needs the lane CLI'] });
  assert.equal(waited.code, 0, `stderr: ${waited.stderr}`);
  assert.equal(fs.existsSync(setupLog), false, 'setup must not run');
  assert.equal(fs.existsSync(path.join(ctx.repoDir, 'node_modules')), false, 'nothing was installed');
});

test('BRAIN-769: the command\'s own nonzero exit passes through a prepared tree unchanged', async () => {
  const ctx = setupPrep({ remoteDeps: ['.'] });
  const { waited } = await runPrepLane(ctx, ['node', '-e', 'process.exit(5)']);
  assert.equal(waited.code, 5, `stderr: ${waited.stderr}`);
});

/** Compact lock bytes: `npm ci` leaves them alone, `npm install` would reformat them. */
const compactLock = () => JSON.stringify(JSON.parse(depsFixture()['package-lock.json']));

test('BRAIN-769: a package deleted from node_modules is reinstalled', async () => {
  const ctx = setupPrep({ remoteDeps: ['.'] });
  await runPrepLane(ctx, ['node', '-e', '0']);
  fs.rmSync(path.join(ctx.repoDir, 'node_modules', 'hello-tool'), { recursive: true });
  const marker = path.join(tmpDir('marker'), 'probe.json');
  const { waited } = await runPrepLane(ctx, probeCmd(marker));
  assert.equal(waited.code, 0, `stderr: ${waited.stderr}`);
  assert.equal(JSON.parse(fs.readFileSync(marker, 'utf8')).dep, true);
});

test('BRAIN-769: a same-version dependency whose locked resolved source changed is reinstalled', async () => {
  const ctx = setupPrep({ remoteDeps: ['.'] });
  await runPrepLane(ctx, ['node', '-e', '0']);
  const hiddenFile = path.join(ctx.repoDir, 'node_modules', '.package-lock.json');
  const hidden = JSON.parse(fs.readFileSync(hiddenFile, 'utf8'));
  hidden.packages['node_modules/hello-tool'].resolved = 'git+ssh://git@example.invalid/hello-tool.git#0000000';
  fs.writeFileSync(hiddenFile, JSON.stringify(hidden));
  const sentinel = path.join(ctx.repoDir, 'node_modules', 'sentinel');
  fs.writeFileSync(sentinel, '');
  const { waited } = await runPrepLane(ctx, ['node', '-e', '0']);
  assert.equal(waited.code, 0, `stderr: ${waited.stderr}`);
  assert.equal(fs.existsSync(sentinel), false, 'npm ci replaced the tree');
});

test('BRAIN-769: the prep dir is gone after the spawn fails', async () => {
  const ctx = setupPrep({ remoteDeps: ['.'] });
  const gate = tmpDir('hold');
  const holdEnv = { ...ctx.env, LANE_BROKER_TEST_HOLD_AT: 'local-admitted', LANE_BROKER_TEST_HOLD_READY: path.join(gate, 'ready'), LANE_BROKER_TEST_HOLD_GO: path.join(gate, 'go') };
  const doomedCwd = path.join(ctx.repoDir, 'sub');
  const started = await laneRun(['run', '--repo', 'r', '--lane', 'e2e', '--detach', '--', 'node', '-e', '0'], { env: holdEnv, cwd: doomedCwd });
  assert.equal(started.code, 0, started.stderr);
  const id = started.stdout.trim();
  await waitFor(() => fs.existsSync(path.join(gate, 'ready')), { timeoutMs: 30000 });
  fs.rmSync(doomedCwd, { recursive: true });
  fs.writeFileSync(path.join(gate, 'go'), '');
  const waited = await laneRun(['wait', id, '--timeout', '60s'], { env: ctx.env });
  assert.notEqual(waited.code, 0);
  assert.equal(fs.existsSync(path.join(ctx.state, 'local-prep', id)), false, 'the prep dir was removed with the failed run');
});

test('BRAIN-769: two runs in one tree serialise: the second prepares only after the first command ends', async () => {
  const events = path.join(tmpDir('marker'), 'events.log');
  const ctx = setupPrep({ remoteDeps: ['.'], remoteSetup: [['node', '-e', `require('fs').appendFileSync(${JSON.stringify(events)}, 'setup\\n')`]] });
  const slow = ['node', '-e', `const fs = require('fs'); fs.appendFileSync(${JSON.stringify(events)}, 'start\\n'); setTimeout(() => { fs.appendFileSync(${JSON.stringify(events)}, 'end\\n'); }, 2500)`];
  const a = await laneRun(['run', '--repo', 'r', '--lane', 'e2e', '--detach', '--', ...slow], { env: ctx.env, cwd: ctx.repoDir });
  await waitFor(() => fs.existsSync(events) && fs.readFileSync(events, 'utf8').includes('start'), { timeoutMs: 60000 });
  const b = await laneRun(['run', '--repo', 'r', '--lane', 'plain', '--detach', '--', ...slow], { env: ctx.env, cwd: ctx.repoDir });
  for (const id of [a.stdout.trim(), b.stdout.trim()]) assert.equal((await laneRun(['wait', id, '--timeout', '120s'], { env: ctx.env })).code, 0);
  assert.deepEqual(fs.readFileSync(events, 'utf8').split('\n').filter(Boolean), ['setup', 'start', 'end', 'setup', 'start', 'end']);
});

test('BRAIN-769: cancelling a run that waits for the tree lock ends it as cancelled without preparing', async () => {
  const events = path.join(tmpDir('marker'), 'events.log');
  const ctx = setupPrep({ remoteDeps: ['.'], remoteSetup: [['node', '-e', `require('fs').appendFileSync(${JSON.stringify(events)}, 'setup\\n')`]] });
  const hold = ['node', '-e', `require('fs').appendFileSync(${JSON.stringify(events)}, 'start\\n'); setTimeout(() => {}, 30000)`];
  const a = await laneRun(['run', '--repo', 'r', '--lane', 'e2e', '--detach', '--', ...hold], { env: ctx.env, cwd: ctx.repoDir });
  await waitFor(() => fs.existsSync(events) && fs.readFileSync(events, 'utf8').includes('start'), { timeoutMs: 60000 });
  const b = await laneRun(['run', '--repo', 'r', '--lane', 'plain', '--detach', '--', 'node', '-e', '0'], { env: ctx.env, cwd: ctx.repoDir });
  await new Promise((r) => setTimeout(r, 1500));
  await laneRun(['cancel', b.stdout.trim()], { env: ctx.env });
  const waitedB = await laneRun(['wait', b.stdout.trim(), '--timeout', '20s'], { env: ctx.env });
  assert.equal(waitedB.code, 130, `stderr: ${waitedB.stderr}`);
  assert.equal(fs.readFileSync(events, 'utf8'), 'setup\nstart\n', 'the waiting run never prepared');
  await laneRun(['cancel', a.stdout.trim()], { env: ctx.env });
  await laneRun(['wait', a.stdout.trim(), '--timeout', '20s'], { env: ctx.env });
});

test('BRAIN-769: a tracked package-lock.json is byte-identical after the install', async () => {
  const ctx = setupPrep({ remoteDeps: ['.'] });
  const lockFile = path.join(ctx.repoDir, 'package-lock.json');
  fs.writeFileSync(lockFile, compactLock());
  const before = fs.readFileSync(lockFile);
  const { waited } = await runPrepLane(ctx, ['node', '-e', '0']);
  assert.equal(waited.code, 0, `stderr: ${waited.stderr}`);
  assert.ok(fs.existsSync(path.join(ctx.repoDir, 'node_modules', 'hello-tool')));
  assert.deepEqual(fs.readFileSync(lockFile), before);
});

test('BRAIN-769: a SIGKILLed supervisor whose pipeline lives on still keeps a second run waiting until the pipeline ends', async () => {
  const events = path.join(tmpDir('marker'), 'events.log');
  const ctx = setupPrep({ remoteDeps: ['.'], remoteSetup: [['node', '-e', `require('fs').appendFileSync(${JSON.stringify(events)}, 'setup\\n')`]] });
  const slow = ['node', '-e', `const fs = require('fs'); fs.appendFileSync(${JSON.stringify(events)}, 'start\\n'); setTimeout(() => { fs.appendFileSync(${JSON.stringify(events)}, 'end\\n'); }, 4000)`];
  const a = await laneRun(['run', '--repo', 'r', '--lane', 'e2e', '--detach', '--', ...slow], { env: ctx.env, cwd: ctx.repoDir });
  const idA = a.stdout.trim();
  await waitFor(() => fs.existsSync(events) && fs.readFileSync(events, 'utf8').includes('start'), { timeoutMs: 60000 });
  const lease = JSON.parse(fs.readFileSync(path.join(paths(ctx.state).leases, `${idA}.json`), 'utf8'));
  process.kill(lease.supervisorPid, 'SIGKILL');
  const b = await laneRun(['run', '--repo', 'r', '--lane', 'plain', '--detach', '--', ...slow], { env: ctx.env, cwd: ctx.repoDir });
  assert.equal((await laneRun(['wait', b.stdout.trim(), '--timeout', '120s'], { env: ctx.env })).code, 0);
  assert.deepEqual(fs.readFileSync(events, 'utf8').split('\n').filter(Boolean), ['setup', 'start', 'end', 'setup', 'start', 'end']);
});

/** PKG-775: on a host that allows local runs the pipeline never needs the lease, so one whose setup step SIGKILLs the supervisor (the one
 *  lease in this test's own state) still runs its command. The dead supervisor publishes nothing: the pipeline's own phases.json and the
 *  command's marker are what is observed. */
async function allowedHostPipelineOutlivesSupervisor(load) {
  const dir = tmpDir('pkg775-allowed');
  const [killer, gone, ran] = ['kill.js', 'gone', 'ran'].map((name) => path.join(dir, name));
  const ctx = setupPrep({ remoteSetup: [['node', killer]] });
  const leases = paths(ctx.state).leases;
  fs.writeFileSync(killer, `const fs = require('fs');
const [file] = fs.readdirSync(${JSON.stringify(leases)}).filter((n) => n.endsWith('.json'));
const pid = JSON.parse(fs.readFileSync(require('path').join(${JSON.stringify(leases)}, file), 'utf8')).supervisorPid;
const alive = () => { try { process.kill(pid, 0); return true; } catch { return false; } };
process.kill(pid, 'SIGKILL');
for (const until = Date.now() + 30000; alive(); ) { if (Date.now() > until) process.exit(9); Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 20); }
fs.writeFileSync(${JSON.stringify(gone)}, 'gone');`);
  const cmd = ['node', '-e', `require('fs').writeFileSync(${JSON.stringify(ran)}, 'ran')`];
  const started = await laneRun(['run', '--repo', 'r', '--lane', 'e2e', '--detach', '--', ...cmd], { env: ctx.env, cwd: ctx.repoDir, bin: load.laneBin });
  assert.equal(started.code, 0, started.stderr);
  const phases = path.join(ctx.state, 'local-prep', started.stdout.trim(), 'phases.json');
  await waitFor(() => fs.existsSync(phases), { timeoutMs: 60000 });
  assert.equal(fs.existsSync(gone), true, 'the setup step ended the supervisor');
  assert.equal(fs.existsSync(ran), true, 'the command started after its supervisor died');
  assert.equal(typeof JSON.parse(fs.readFileSync(phases, 'utf8')).commandMs, 'number', 'the pipeline reached its command stage');
}

test('PKG-775: on a host that allows local runs a pipeline whose supervisor dies during setup still runs its command (BRAIN-769)', () => allowedHostPipelineOutlivesSupervisor(realSrc));

test('canary: with a live lease required on every host, the pipeline whose supervisor died during setup never runs its command', () =>
  assertCanaryFails('remote-pipeline.js', [
    ["import { admittedLocalLane } from './local-eligibility.js';\n", "import { admittedLocalLane } from './local-eligibility.js';\nimport { liveLease } from './lease.js';\nimport { stateHome } from './state.js';\n"],
    ['const admittedLane = () => admittedLocalLane(ticketDir, workDir);', 'const admittedLane = () => (liveLease(stateHome(), path.basename(ticketDir)).lease ? admittedLocalLane(ticketDir, workDir) : null);'],
    ['if (isDispatchOnly(cfg) && isDispatchOnly(cfg, admittedLane()))', 'if (isDispatchOnly(cfg, admittedLane()) || admittedLane() === null)'],
  ], allowedHostPipelineOutlivesSupervisor));

test('BRAIN-769: a tree-lock wait past localTreeLockWaitMs exits 77, removes the prep dir and releases the lease', async () => {
  const events = path.join(tmpDir('marker'), 'events.log');
  const ctx = setupPrep({ remoteDeps: ['.'] });
  const globalFile = path.join(ctx.home, 'config.json');
  fs.writeFileSync(globalFile, JSON.stringify({ ...JSON.parse(fs.readFileSync(globalFile, 'utf8')), localTreeLockWaitMs: 1500 }));
  const hold = ['node', '-e', `require('fs').appendFileSync(${JSON.stringify(events)}, 'start\\n'); setTimeout(() => {}, 30000)`];
  const a = await laneRun(['run', '--repo', 'r', '--lane', 'e2e', '--detach', '--', ...hold], { env: ctx.env, cwd: ctx.repoDir });
  await waitFor(() => fs.existsSync(events), { timeoutMs: 60000 });
  const idB = (await laneRun(['run', '--repo', 'r', '--lane', 'plain', '--detach', '--', 'node', '-e', '0'], { env: ctx.env, cwd: ctx.repoDir })).stdout.trim();
  const waited = await laneRun(['wait', idB, '--timeout', '60s'], { env: ctx.env });
  assert.equal(waited.code, 77, `stderr: ${waited.stderr}`);
  assert.match(resultOf(ctx.state, idB).error, /local-setup failed \(tree-lock\) — infrastructure, not the command/);
  assert.equal(fs.existsSync(path.join(ctx.state, 'local-prep', idB)), false);
  assert.equal(fs.existsSync(path.join(paths(ctx.state).leases, `${idB}.json`)), false, 'lease released');
  await laneRun(['cancel', a.stdout.trim()], { env: ctx.env });
  await laneRun(['wait', a.stdout.trim(), '--timeout', '20s'], { env: ctx.env });
});

test('PKG-401: a marked-down pull queue on an opted-in host does not lift localRefused for a ticket a runner can take: a local-first localRefused lane still runs REMOTELY', async () => {
  const { env, state, repoDir, home } = remoteSetup({ ssh: 'normal' });
  writeRepoConfig(repoDir, { version: 1, lanes: { default: { weight: 1, remote: true, localRefused: true, remotePolicy: 'local-first' } } });
  const globalFile = path.join(home, 'config.json');
  fs.writeFileSync(globalFile, JSON.stringify({ ...JSON.parse(fs.readFileSync(globalFile, 'utf8')), lanePull: { localFallbackWhenUnreachable: true } }));
  await recordQueueCall(state, false, Date.now());
  const marker = path.join(tmpDir('marker'), 'where');
  const { id, waited } = await detachAndWait(['run', '--repo', 'r', '--lane', 'default', '--detach', '--', ...markerCmd(marker, 0)], env, repoDir);
  assert.equal(waited.code, 0, `stderr: ${waited.stderr}`);
  assert.equal(fs.readFileSync(marker, 'utf8'), 'remote', 'the bypass is only for a ticket taking the pull-unreachable path');
  assert.equal(resultOf(state, id).executor, 'remote');
});
