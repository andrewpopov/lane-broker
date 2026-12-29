import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { laneRun, laneSpawn, writeRepoConfig, gitFixture, waitFor } from './helpers.js';
import { setup, tmpDir, markerCmd, recordingCmd, linesOf, hasLease, T } from './remote-harness.js';
import { paths } from '../src/state.js';
import { recordQueueCall } from '../src/queue-health.js';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';

/**
 * PKG-505: `localLanes` lists the `<owner>/<repo>/<lane>` a `localExecution: "refused"` host still runs itself. Every payload writes
 * where it ran (the fake ssh's runner child says 'remote'); the repo's origin is acme/app, and the list holds acme/app/keep.
 */

const ORIGIN = 'https://github.com/acme/app.git';
const KEEP = 'acme/app/keep';
const MARKER_FILE = 'local-execution-refused';
const LANES = { keep: { weight: 1 }, other: { weight: 1 } };

const configure = (ctx, extra) => {
  const file = path.join(ctx.home, 'config.json');
  fs.writeFileSync(file, JSON.stringify({ ...JSON.parse(fs.readFileSync(file, 'utf8')), ...extra }));
};

/** A refused host listing acme/app/keep, its one runner `ssh` (down by default), the repo's origin `origin` (none when null). */
function host({ ssh = 'down', lanes = LANES, origin = ORIGIN, global = {}, repo = {} } = {}) {
  const ctx = setup({ ssh });
  writeRepoConfig(ctx.repoDir, { version: 1, lanes, ...repo });
  if (origin !== null) gitFixture(['remote', 'add', 'origin', origin], ctx.repoDir);
  configure(ctx, { localExecution: 'refused', localLanes: [KEEP], ...global });
  return ctx;
}

const run = (src, ctx, lane, cmd, extra = [], env = ctx.env) => laneRun(['run', '--repo', 'r', '--lane', lane, ...extra, '--', ...cmd], { env, cwd: ctx.repoDir, bin: src.laneBin });
const lane = (src, ctx, args, env = ctx.env) => laneRun(args, { env, cwd: ctx.repoDir, bin: src.laneBin });
const markerPath = () => path.join(tmpDir('marker'), 'where');
const ranNowhere = (marker, what = 'the payload') => assert.equal(fs.existsSync(marker), false, `${what} must never have executed`);
const queuedCount = (ctx) => (fs.existsSync(paths(ctx.state).queue) ? fs.readdirSync(paths(ctx.state).queue).filter((n) => n.endsWith('.json')).length : 0);
const waitCode = async (src, ctx, id) => (await lane(src, ctx, ['wait', id, '--timeout', '60s'])).code;

/** A local run of `laneName` that holds until released, so later tickets wait in the local queue behind it. */
async function hold(src, ctx, laneName) {
  const dir = tmpDir('local-lanes-hold');
  const release = path.join(dir, 'release');
  const holder = laneSpawn(['run', '--repo', 'r', '--lane', laneName, '--', ...recordingCmd(path.join(dir, 'ran'), release)], { env: ctx.env, cwd: ctx.repoDir, bin: src.laneBin });
  const done = new Promise((resolve) => holder.on('close', resolve));
  await waitFor(() => hasLease(ctx.state), { timeoutMs: 60_000, intervalMs: 50 });
  return async () => {
    fs.writeFileSync(release, '');
    await done;
  };
}

const pipelineDir = (payload, dir = tmpDir('local-lanes-pipeline')) => {
  fs.mkdirSync(dir, { recursive: true });
  fs.writeFileSync(path.join(dir, 'pipeline.json'), JSON.stringify({ npmCacheDir: path.join(dir, 'c'), npmUserConfig: path.join(dir, 'npmrc'), ...payload }));
  return dir;
};
const writer = (file) => ['node', '-e', `require('fs').writeFileSync(${JSON.stringify(file)}, 'ran')`];

const withOrigin = (dir, origin) => {
  gitFixture(['init', '-q'], dir);
  gitFixture(['remote', 'add', 'origin', origin], dir);
  return dir;
};

/** A work dir whose `npm ci` installs nothing and needs no network, so the deps phase reaches its inner execution guard. */
function emptyDepsDir() {
  const dir = tmpDir('local-lanes-deps');
  fs.writeFileSync(path.join(dir, 'package.json'), JSON.stringify({ name: 'app', version: '1.0.0', private: true }));
  fs.writeFileSync(path.join(dir, 'package-lock.json'), JSON.stringify({ name: 'app', version: '1.0.0', lockfileVersion: 3, requires: true, packages: { '': { name: 'app', version: '1.0.0' } } }));
  fs.writeFileSync(path.join(dir, '.npmrc'), 'registry=http://127.0.0.1:9\nfetch-retries=0\nfetch-timeout=2000\n');
  return dir;
}

/** PKG-775: node source that SIGKILLs the supervisor of this test's own lease `id`, waits until it is gone, then writes `done`. */
const killSupervisorScript = (state, id, done) => `const fs = require('fs');
let pid;
try { pid = JSON.parse(fs.readFileSync(${JSON.stringify(path.join(paths(state).leases, `${id}.json`))}, 'utf8')).supervisorPid; } catch { process.exit(0); }
const alive = () => { try { process.kill(pid, 0); return true; } catch { return false; } };
if (alive()) process.kill(pid, 'SIGKILL');
for (const until = Date.now() + 30000; alive(); ) { if (Date.now() > until) process.exit(9); Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 20); }
fs.writeFileSync(${JSON.stringify(done)}, 'gone');`;

/** A `git` first on PATH that ends lease `id` while the last origin hop (`hop`) is looked up for the command's own check. */
function gitEndingLeaseAt(ctx, id, prep, hop, done) {
  const bin = tmpDir('local-lanes-git');
  const realPath = ctx.env.PATH ?? process.env.PATH;
  fs.writeFileSync(path.join(hop, 'end-the-lease-here'), '');
  fs.writeFileSync(path.join(bin, 'kill.js'), killSupervisorScript(ctx.state, id, done));
  fs.writeFileSync(path.join(bin, 'git'), `#!/bin/sh
if [ "$1" = -C ] && [ -e "$2/end-the-lease-here" ] && [ "$(cat '${path.join(prep, 'phase')}' 2>/dev/null)" = command ]; then '${process.execPath}' '${path.join(bin, 'kill.js')}'; fi
PATH='${realPath}' exec git "$@"
`, { mode: 0o755 });
  return { ...ctx.env, PATH: `${bin}${path.delimiter}${realPath}` };
}

const LISTED_RUNS_HERE ='a listed lane, not marked remote, runs here with every runner down';
const OTHER_ORIGIN = 'the same lane name in a repo with another origin, or with none, does not run here';
const MARKER_AND_ENV = 'the marker file, and separately LANE_BROKER_LOCAL_EXECUTION=refused, refuse the listed lane too';
const WRONG_LISTS = 'a wrong localLanes value warns naming the key, keeps localExecution refused and lets no lane run here';
const QUEUED_BEFORE_SWITCH = 'a test queued while the host allowed local runs follows the list after the switch to refused: listed starts, unlisted is refused';
const ADHOC_LANE = 'a repo without an origin whose lane is named app/keep does not run here, even with adhoc/app/keep listed';
const FALLBACK_WITH_SETUP = 'a listed lane marked remote with setup steps, its runner down, falls back and runs setup and command here';

const ADMITTED_ONLY = "remote-pipeline runs a listed lane only for that live lease's own preparation dir and repository, whatever pipeline.json says";
const SPACED_LANE = 'a listed lane whose name holds spaces runs here, and does not clear the rest of the list';
const LEASE_ENDS_IN_SETUP = "PKG-775: a listed lane's pipeline whose setup step ends the lease's supervisor never starts its command: 69";
const LEASE_ENDS_IN_LOOKUP = "PKG-775: a supervisor that exits while the command's own check looks up the repository leaves the command unstarted: 69";

const SCENARIOS = {
  [ADMITTED_ONLY]: async (src) => {
    const { listLeases } = await src('lease.js');
    const { localPrepDir } = await src('local-eligibility.js');
    const ctx = host();
    const pipeline = async (dir, origin, extra = {}) => {
      const markers = [markerPath(), markerPath()];
      const workDir = withOrigin(emptyDepsDir(), origin);
      const payload = { workDir, remoteDeps: ['.'], remoteSetup: [writer(markers[0])], argv: writer(markers[1]), ...extra };
      const res = await lane(src, ctx, ['remote-pipeline', pipelineDir(payload, dir)]);
      return { code: res.code, stderr: res.stderr, ran: markers.map((m) => fs.existsSync(m)) };
    };
    const refused = async (what, result) => {
      const { code, stderr, ran } = await result;
      assert.deepEqual([code, ran], [69, [false, false]], `${what}: ${stderr}`);
    };
    const release = await hold(src, ctx, 'keep');
    let prep;
    try {
      const [{ id }] = listLeases(ctx.state);
      prep = localPrepDir(ctx.state, id);
      const admitted = await pipeline(prep, ORIGIN);
      assert.deepEqual([admitted.code, admitted.ran], [0, [true, true]], admitted.stderr);
      await refused('a forged localLane', pipeline(undefined, ORIGIN, { localLane: KEEP }));
      await refused('the lease id outside local-prep', pipeline(path.join(tmpDir('local-lanes-elsewhere'), id), ORIGIN));
      await refused('another repository', pipeline(prep, 'https://github.com/other/app.git', { localLane: KEEP }));
    } finally {
      await release();
    }
    await refused('a lease that ended', pipeline(prep, ORIGIN, { localLane: KEEP }));
  },

  [LEASE_ENDS_IN_SETUP]: async (src) => {
    const { listLeases } = await src('lease.js');
    const { localPrepDir } = await src('local-eligibility.js');
    const ctx = host();
    const release = await hold(src, ctx, 'keep');
    try {
      const [{ id }] = listLeases(ctx.state);
      const [gone, commandRan] = [markerPath(), markerPath()];
      const payload = { workDir: withOrigin(tmpDir('local-lanes-work'), ORIGIN), remoteSetup: [['node', '-e', killSupervisorScript(ctx.state, id, gone)]], argv: writer(commandRan) };
      const res = await lane(src, ctx, ['remote-pipeline', pipelineDir(payload, localPrepDir(ctx.state, id))]);
      assert.equal(fs.existsSync(gone), true, `the setup step ended the supervisor: ${res.stderr}`);
      assert.deepEqual([res.code, fs.existsSync(commandRan)], [69, false], res.stderr);
    } finally {
      await release();
    }
  },

  [LEASE_ENDS_IN_LOOKUP]: async (src) => {
    const { listLeases } = await src('lease.js');
    const { localPrepDir } = await src('local-eligibility.js');
    const ctx = host();
    const release = await hold(src, ctx, 'keep');
    try {
      const [{ id }] = listLeases(ctx.state);
      const prep = localPrepDir(ctx.state, id);
      // the work dir's origin is a local checkout whose own origin is acme/app: that checkout's lookup is the last one
      const hop = withOrigin(tmpDir('local-lanes-hop'), ORIGIN);
      const [gone, commandRan] = [markerPath(), markerPath()];
      const env = gitEndingLeaseAt(ctx, id, prep, hop, gone);
      const payload = { workDir: withOrigin(tmpDir('local-lanes-work'), hop), argv: writer(commandRan) };
      const res = await lane(src, ctx, ['remote-pipeline', pipelineDir(payload, prep)], env);
      assert.equal(fs.existsSync(gone), true, `the last lookup ended the supervisor: ${res.stderr}`);
      assert.deepEqual([res.code, fs.existsSync(commandRan)], [69, false], res.stderr);
    } finally {
      await release();
    }
  },

  [SPACED_LANE]: async (src) => {
    const ctx = host({ lanes: { ...LANES, 'Unit Tests': { weight: 1 } }, global: { localLanes: ['acme/app/Unit Tests', KEEP] } });
    for (const name of ['Unit Tests', 'keep']) {
      const marker = markerPath();
      const res = await run(src, ctx, name, markerCmd(marker, 0));
      assert.equal(res.code, 0, `${name}: ${res.stderr}`);
      assert.equal(fs.readFileSync(marker, 'utf8'), 'local');
    }
  },

  [LISTED_RUNS_HERE]: async (src) => {
    const ctx = host();
    const marker = markerPath();
    const res = await run(src, ctx, 'keep', markerCmd(marker, 0));
    assert.equal(res.code, 0, res.stderr);
    assert.equal(fs.readFileSync(marker, 'utf8'), 'local');
  },

  [OTHER_ORIGIN]: async (src) => {
    for (const origin of ['https://github.com/other/app.git', null]) {
      const ctx = host({ origin });
      const marker = markerPath();
      const res = await run(src, ctx, 'keep', markerCmd(marker, 0));
      assert.equal(res.code, 76, `origin ${origin}: ${res.stderr}`);
      ranNowhere(marker);
    }
  },

  [MARKER_AND_ENV]: async (src) => {
    const ctx = host();
    fs.writeFileSync(path.join(ctx.home, MARKER_FILE), '');
    const m1 = markerPath();
    const marked = await run(src, ctx, 'keep', markerCmd(m1, 0));
    assert.equal(marked.code, 76, marked.stderr);
    assert.match(marked.stderr, /localExecution is refused/);
    ranNowhere(m1);
    fs.rmSync(path.join(ctx.home, MARKER_FILE));
    const m2 = markerPath();
    const viaEnv = await run(src, ctx, 'keep', markerCmd(m2, 0), [], { ...ctx.env, LANE_BROKER_LOCAL_EXECUTION: 'refused' });
    assert.equal(viaEnv.code, 76, viaEnv.stderr);
    ranNowhere(m2);
  },

  [WRONG_LISTS]: async (src) => {
    const ctx = host();
    // PKG-775: an owner or repository repoName can never return sets the whole list aside, KEEP with it
    for (const wrong of [['default'], ['adhoc/default'], 'x', ['keep'], [KEEP, '*/app/other'], [KEEP, '../app/other'], [KEEP, 'Acme/app/other']]) {
      configure(ctx, { localExecution: 'refused', localLanes: wrong });
      const marker = markerPath();
      const res = await run(src, ctx, 'keep', markerCmd(marker, 0));
      assert.equal(res.code, 76, `${JSON.stringify(wrong)}: ${res.stderr}`);
      ranNowhere(marker);
      const effective = await lane(src, ctx, ['config', 'effective', '--json']);
      assert.equal(effective.code, 0, effective.stderr);
      const { warnings, config } = JSON.parse(effective.stdout);
      assert.ok(warnings.some((w) => w.includes('"localLanes" must list "<owner>/<repo>/<lane>"; ignored')), `${JSON.stringify(wrong)}: ${warnings.join('\n')}`);
      assert.deepEqual([config.localExecution, config.localLanes], ['refused', []]);
    }
  },

  [QUEUED_BEFORE_SWITCH]: async (src) => {
    // every lane conflicts with `hold`, so both tests wait in the local queue behind its holder
    const ctx = host({ lanes: { ...LANES, hold: { weight: 1 } }, repo: { conflicts: [['hold', '*']] }, global: { localExecution: 'allowed', localLanes: [] } });
    const dir = tmpDir('local-lanes-switch');
    const [keepFile, otherFile] = [path.join(dir, 'keep'), path.join(dir, 'other')];
    const release = await hold(src, ctx, 'hold');
    let released = false;
    try {
      const keep = await run(src, ctx, 'keep', recordingCmd(keepFile), ['--detach']);
      const other = await run(src, ctx, 'other', recordingCmd(otherFile), ['--detach']);
      assert.equal(keep.code, 0, keep.stderr);
      assert.equal(other.code, 0, other.stderr);
      await waitFor(() => queuedCount(ctx) >= 2, { timeoutMs: 60_000, intervalMs: 50 });
      configure(ctx, { localExecution: 'refused', localLanes: [KEEP] });
      assert.equal(await waitCode(src, ctx, other.stdout.trim()), 69, 'the unlisted test is refused while it waits');
      await release();
      released = true;
      assert.equal(await waitCode(src, ctx, keep.stdout.trim()), 0, 'the listed test starts after the switch');
    } finally {
      if (!released) await release();
    }
    assert.deepEqual(linesOf(keepFile), ['local']);
    assert.deepEqual(linesOf(otherFile), [], 'the unlisted test never ran');
  },

  [ADHOC_LANE]: async (src) => {
    const ctx = host({ origin: null, lanes: { 'app/keep': { weight: 1 } }, global: { localLanes: ['adhoc/app/keep'] } });
    const marker = markerPath();
    const res = await run(src, ctx, 'app/keep', markerCmd(marker, 0));
    assert.equal(res.code, 76, res.stderr);
    ranNowhere(marker);
  },

  [FALLBACK_WITH_SETUP]: async (src) => {
    const setupMarker = markerPath();
    const ctx = host({ lanes: { keep: { weight: 1, remote: true, remotePolicy: 'remote-first', remoteSetup: [writer(setupMarker)] } } });
    gitFixture(['add', '-f', '.lane-broker.json'], ctx.repoDir);
    gitFixture(['-c', 'user.name=t', '-c', 'user.email=t@example.invalid', 'commit', '-q', '-m', 'fixture'], ctx.repoDir);
    const marker = markerPath();
    const res = await run(src, ctx, 'keep', markerCmd(marker, 0));
    assert.equal(res.code, 0, res.stderr);
    assert.equal(fs.readFileSync(marker, 'utf8'), 'local');
    assert.equal(fs.existsSync(setupMarker), true, 'the setup step ran before the command');
  },
};

for (const [name, scenario] of Object.entries(SCENARIOS)) test(name, T, () => scenario(realSrc));

test('an unlisted lane runs on a runner; with the runner down it exits 76 and runs nowhere, also with --local', T, async () => {
  const up = host({ ssh: 'normal' });
  const okMarker = markerPath();
  const ok = await run(realSrc, up, 'other', markerCmd(okMarker, 0));
  assert.equal(ok.code, 0, ok.stderr);
  assert.equal(fs.readFileSync(okMarker, 'utf8'), 'remote');

  const down = host();
  for (const extra of [[], ['--local', '--local-reason', 'needs ssh']]) {
    const marker = markerPath();
    const res = await run(realSrc, down, 'other', markerCmd(marker, 0), extra);
    assert.equal(res.code, 76, `${extra.join(' ')}: ${res.stderr}`);
    ranNowhere(marker);
  }
});

test('a listed test waiting in the local queue starts; one waiting when its lane is taken off the list is refused and runs nowhere', T, async () => {
  const ctx = host();
  const dir = tmpDir('local-lanes-wait');
  const [first, second] = [path.join(dir, 'first'), path.join(dir, 'second')];
  let release = await hold(realSrc, ctx, 'keep');
  const waiting = await run(realSrc, ctx, 'keep', recordingCmd(first), ['--detach']);
  assert.equal(waiting.code, 0, waiting.stderr);
  await waitFor(() => queuedCount(ctx) >= 1, { timeoutMs: 60_000, intervalMs: 50 });
  await release();
  assert.equal(await waitCode(realSrc, ctx, waiting.stdout.trim()), 0, 'the listed test started once the lane was free');
  assert.deepEqual(linesOf(first), ['local']);

  await waitFor(() => !hasLease(ctx.state), { timeoutMs: 30_000, intervalMs: 50 });
  release = await hold(realSrc, ctx, 'keep');
  try {
    const later = await run(realSrc, ctx, 'keep', recordingCmd(second), ['--detach']);
    assert.equal(later.code, 0, later.stderr);
    await waitFor(() => queuedCount(ctx) >= 1, { timeoutMs: 60_000, intervalMs: 50 });
    configure(ctx, { localLanes: [] });
    assert.equal(await waitCode(realSrc, ctx, later.stdout.trim()), 69, 'refused once its lane left the list');
  } finally {
    await release();
  }
  assert.deepEqual(linesOf(second), [], 'it never ran');
});

test('lane status (text and JSON), capabilities and lane doctor --dispatch-only with the list, without it, and with the marker beside it', T, async () => {
  const ctx = host();
  const doctorEnv = { ...ctx.env, BOSUN_NODE: 'grandy' };
  const view = async () => {
    const text = (await lane(realSrc, ctx, ['status'])).stdout;
    const json = JSON.parse((await lane(realSrc, ctx, ['status', '--json'])).stdout);
    const caps = JSON.parse((await lane(realSrc, ctx, ['capabilities', '--json'])).stdout).capabilities;
    const doctor = (await lane(realSrc, ctx, ['doctor', '--dispatch-only'], doctorEnv)).stdout.split('\n')[0];
    return { text, json, caps, doctor };
  };

  const listed = await view();
  assert.match(listed.text, /local execution: refused, except acme\/app\/keep/);
  assert.deepEqual([listed.json.localExecution, listed.json.localLanes], ['refused', [KEEP]]);
  assert.equal(listed.caps.includes('dispatch-only/1'), false, 'a host that runs listed lanes is not dispatch-only');
  assert.equal(listed.doctor, 'FAIL local-execution-refused: this host still runs acme/app/keep itself (localLanes)');

  configure(ctx, { localLanes: [] });
  const empty = await view();
  assert.match(empty.text, /local execution: refused \(dispatch-only host\)/);
  assert.deepEqual([empty.json.localExecution, empty.json.localLanes], ['refused', undefined]);
  assert.equal(empty.caps.includes('dispatch-only/1'), true);
  assert.match(empty.doctor, /^PASS local-execution-refused/);

  configure(ctx, { localLanes: [KEEP] });
  fs.writeFileSync(path.join(ctx.home, MARKER_FILE), '');
  const marked = await view();
  assert.match(marked.text, /local execution: refused \(dispatch-only host\)/);
  assert.equal(marked.json.localLanes, undefined, 'the marker leaves no lane running here');
  assert.equal(marked.caps.includes('dispatch-only/1'), true);
  assert.match(marked.doctor, /^PASS local-execution-refused/);
});

test('during a queue outage lane status still reports it on a host that runs only listed lanes, and not on one that refuses everything', T, async () => {
  const ctx = host({ global: { lanePull: { localFallbackWhenUnreachable: true } } });
  await recordQueueCall(ctx.state, false, Date.now());
  const listedJson = JSON.parse((await lane(realSrc, ctx, ['status', '--json'])).stdout);
  assert.ok(Number.isFinite(listedJson.pullQueue?.downSince), JSON.stringify(listedJson.pullQueue));
  assert.match((await lane(realSrc, ctx, ['status'])).stdout, /pull queue: unreachable since .*, local fallback active for acme\/app\/keep/);

  configure(ctx, { localLanes: [] });
  const refusedJson = JSON.parse((await lane(realSrc, ctx, ['status', '--json'])).stdout);
  assert.equal(refusedJson.pullQueue, undefined, 'no lane can fall back here, so no outage line');
  assert.doesNotMatch((await lane(realSrc, ctx, ['status'])).stdout, /pull queue: unreachable/);
});

test('with an empty list a refused host is unchanged: the lane goes to the runner or is refused', T, async () => {
  const ctx = host({ global: { localLanes: [] } });
  const marker = markerPath();
  const res = await run(realSrc, ctx, 'keep', markerCmd(marker, 0));
  assert.equal(res.code, 76, res.stderr);
  ranNowhere(marker);
});

const CANARIES = [
  ['the list is ignored', LISTED_RUNS_HERE, 'config.js', [" && !(typeof localLane === 'string' && Array.isArray(cfg.localLanes) && cfg.localLanes.includes(localLane))", '']],
  ['only the lane name is compared', OTHER_ORIGIN, 'config.js', ['cfg.localLanes.includes(localLane)', "cfg.localLanes.some((key) => key.split('/').slice(2).join('/') === localLane.split('/').slice(2).join('/'))"]],
  ['the list is read before the marker and the env', MARKER_AND_ENV, 'config.js', ['export function isDispatchOnly(cfg, localLane) {\n', "export function isDispatchOnly(cfg, localLane) {\n  if (cfg?.localExecution === 'refused' && cfg.localLanes?.includes(localLane)) return false;\n"]],
  ['a wrong list throws instead of being set aside', WRONG_LISTS, 'config.js', ['    cfg.localLanes = [];\n', '    throw new ConfigError(`${file}: "localLanes" must list "<owner>/<repo>/<lane>"`);\n']],
  ['localLane is stored only when the list is not empty', QUEUED_BEFORE_SWITCH, 'run.js', ['    ...(localLane ? { localLane } : {}),\n', '    ...(localLane && globalCfg.localLanes.length > 0 ? { localLane } : {}),\n']],
  ['ADHOC_REPO is not excluded', ADHOC_LANE, 'run-deadline.js', ['repo === ADHOC_REPO ? null : ', '']],
  ['the lease drops localLane', FALLBACK_WITH_SETUP, 'lease.js', ['    ...(ticket.localLane ? { localLane: ticket.localLane } : {}),\n', '']],
  ['the pipeline trusts pipeline.json', ADMITTED_ONLY, 'remote-pipeline.js', ['const admittedLane = () => admittedLocalLane(ticketDir, workDir);', 'const admittedLane = () => payload.localLane;']],
  ['any directory named by a lease id is accepted', ADMITTED_ONLY, 'local-eligibility.js', ['  if (path.resolve(ticketDir) !== path.resolve(localPrepDir(root, id))) return undefined;\n', '']],
  ['any repository is accepted', ADMITTED_ONLY, 'local-eligibility.js', ["  if (localLaneOf(workDir, localLane.split('/').slice(2).join('/')) !== localLane) return undefined;\n", '']],
  ['a lane name may not hold spaces', SPACED_LANE, 'run-deadline.js', ['\\/[^]+$/;', '\\/\\S+$/;']],
  ['the exception is asked once, at the start', LEASE_ENDS_IN_SETUP, 'remote-pipeline.js', ['const admittedLane = () => admittedLocalLane(ticketDir, workDir);', 'const admittedOnce = admittedLocalLane(ticketDir, workDir);\n  const admittedLane = () => admittedOnce;']],
  ['the lease is not asked again after the repository lookup', LEASE_ENDS_IN_LOOKUP, 'local-eligibility.js', ['return again?.supervisorPid === lease.supervisorPid && again.supervisorStart === lease.supervisorStart && again.localLane === localLane ? localLane : undefined;', 'return localLane;']],
  ['the owner and repository keep the old pattern', WRONG_LISTS, 'run-deadline.js', ["isRepoName(LOCAL_LANE_RE.exec(key)?.[1] ?? '')", 'LOCAL_LANE_RE.test(key)']],
  ['the name check applies to the lane part too', SPACED_LANE, 'run-deadline.js', ["isRepoName(LOCAL_LANE_RE.exec(key)?.[1] ?? '')", "isRepoName(LOCAL_LANE_RE.exec(key)?.[1] ?? '') && isRepoName(key.split('/').slice(1).join('/'))"]],
];

for (const [fault, name, file, mutation] of CANARIES) {
  test(`canary: with "${fault}" planted in ${file}, "${name}" fails`, T, () => assertCanaryFails(file, mutation, SCENARIOS[name]));
}
