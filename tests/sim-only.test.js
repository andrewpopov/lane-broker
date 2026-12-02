import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { laneRun, writeRepoConfig } from './helpers.js';
import { setup, tmpDir, markerCmd } from './remote-harness.js';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';

/**
 * PKG-505: `localExecution: "sim-only"` keeps a host running `class: "sim"` lanes while every other lane is dispatch-only
 * (BRAIN-634 behaviour). Each payload writes where it executed; a test-class payload must never write 'local'.
 */

const simOnly = (ctx, extra = {}) => {
  const file = path.join(ctx.home, 'config.json');
  fs.writeFileSync(file, JSON.stringify({ ...JSON.parse(fs.readFileSync(file, 'utf8')), localExecution: 'sim-only', ...extra }));
};
const withSimLane = (ctx, sim = {}) =>
  writeRepoConfig(ctx.repoDir, {
    version: 1,
    lanes: { default: { weight: 1, remote: true, remotePolicy: 'remote-first' }, sim: { weight: 1, class: 'sim', ...sim } },
  });
const run = (ctx, lane, cmd, extra = [], env = ctx.env) => laneRun(['run', '--repo', 'r', '--lane', lane, ...extra, '--', ...cmd], { env, cwd: ctx.repoDir });
const markerPath = () => path.join(tmpDir('marker'), 'where');
const ranNowhere = (marker) => assert.equal(fs.existsSync(marker), false, 'the payload must never have executed');

test('canary: sim-only host still runs a class "sim" lane locally', async () => {
  const ctx = setup({ ssh: 'down' });
  withSimLane(ctx);
  simOnly(ctx);
  const marker = markerPath();
  const res = await run(ctx, 'sim', markerCmd(marker, 0));
  assert.equal(res.code, 0, res.stderr);
  assert.equal(fs.readFileSync(marker, 'utf8'), 'local');
});

test('sim-only host: a test-class lane runs on a runner, and exits 76 naming sim-only when none can take it', async () => {
  const up = setup({ ssh: 'normal' });
  withSimLane(up);
  simOnly(up);
  const okMarker = markerPath();
  const ok = await run(up, 'default', markerCmd(okMarker, 0));
  assert.equal(ok.code, 0, ok.stderr);
  assert.equal(fs.readFileSync(okMarker, 'utf8'), 'remote');

  const down = setup({ ssh: 'down' });
  withSimLane(down);
  simOnly(down);
  const marker = markerPath();
  const res = await run(down, 'default', markerCmd(marker, 0));
  assert.equal(res.code, 76, res.stderr);
  assert.match(res.stderr, /localExecution is sim-only on this host/);
  ranNowhere(marker);
});

test('sim-only host: a test-class lane not marked remote is dispatched anyway; --local is ignored for it', async () => {
  const ctx = setup({ ssh: 'down' });
  writeRepoConfig(ctx.repoDir, { version: 1, lanes: { default: { weight: 1 } } });
  simOnly(ctx);
  const marker = markerPath();
  const res = await run(ctx, 'default', markerCmd(marker, 0), ['--local', '--local-reason', 'needs ssh']);
  assert.equal(res.code, 76, res.stderr);
  assert.match(res.stderr, /--local ignored: localExecution is sim-only/);
  ranNowhere(marker);
});

test('sim-only host: an open localWindow does not let a test-class lane run here', async () => {
  const ctx = setup({ ssh: 'down' });
  writeRepoConfig(ctx.repoDir, { version: 1, lanes: { e2e: { weight: 1, remote: true, localRefused: true } } });
  const always = { timezone: 'UTC', available: [{ days: ['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun'], from: '00:00', to: '23:59' }] };
  simOnly(ctx, { localWindow: { schedule: always, lanes: ['e2e'] } });
  const marker = markerPath();
  const res = await run(ctx, 'e2e', markerCmd(marker, 0));
  assert.equal(res.code, 76, res.stderr);
  ranNowhere(marker);
});

test('sim-only host: the marker file still refuses a sim lane (fail closed wins over sim-only)', async () => {
  const ctx = setup({ ssh: 'down' });
  withSimLane(ctx);
  simOnly(ctx);
  fs.writeFileSync(path.join(ctx.home, 'local-execution-refused'), '');
  const marker = markerPath();
  const res = await run(ctx, 'sim', markerCmd(marker, 0));
  assert.equal(res.code, 76, res.stderr);
  assert.match(res.stderr, /localExecution is refused on this host \(dispatch-only\)/);
  ranNowhere(marker);
});

test('sim-only host: capabilities name the mode without dispatch-only/1; lane status prints it', async () => {
  const ctx = setup({ ssh: 'normal' });
  const caps = async () => JSON.parse((await laneRun(['capabilities', '--json'], { env: ctx.env })).stdout);
  assert.equal((await caps()).localExecution, 'allowed');
  simOnly(ctx);
  const payload = await caps();
  assert.equal(payload.localExecution, 'sim-only');
  assert.equal(payload.capabilities.includes('dispatch-only/1'), false);
  assert.match((await laneRun(['status'], { env: ctx.env })).stdout, /local execution: sim-only/);
});

const pipelineDir = (payload) => {
  const dir = tmpDir('pipeline');
  fs.writeFileSync(path.join(dir, 'pipeline.json'), JSON.stringify({ npmCacheDir: path.join(dir, 'c'), npmUserConfig: path.join(dir, 'npmrc'), ...payload }));
  return dir;
};
const writer = (file) => ['node', '-e', `require('fs').writeFileSync(${JSON.stringify(file)}, 'ran')`];

test('sim-only host: remote-pipeline runs a sim ticket\'s phases and refuses a test ticket\'s', async () => {
  const ctx = setup({ ssh: 'normal' });
  simOnly(ctx);
  const work = tmpDir('work');
  const simSetup = markerPath();
  const simCmd = markerPath();
  const sim = await laneRun(['remote-pipeline', pipelineDir({ workDir: work, laneClass: 'sim', remoteSetup: [writer(simSetup)], argv: writer(simCmd) })], { env: ctx.env });
  assert.equal(sim.code, 0, sim.stderr);
  assert.equal(fs.existsSync(simSetup) && fs.existsSync(simCmd), true, 'both sim phases ran');

  const testCmd = markerPath();
  const refused = await laneRun(['remote-pipeline', pipelineDir({ workDir: work, laneClass: 'test', argv: writer(testCmd) })], { env: ctx.env });
  assert.equal(refused.code, 69, refused.stderr);
  assert.match(refused.stderr, /localExecution is sim-only/);
  ranNowhere(testCmd);
});

const SCENARIOS = {
  'sim-only: a sim ticket may run here, a test ticket and a ticket with no class are dispatch-only': async (load) => {
    const { isDispatchOnly } = await load('config.js');
    process.env.LANE_BROKER_HOME = tmpDir('sim-only-home');
    delete process.env.LANE_BROKER_LOCAL_EXECUTION;
    const cfg = { localExecution: 'sim-only' };
    assert.equal(isDispatchOnly(cfg, { class: 'sim' }), false, 'a sim ticket runs on a sim-only host');
    assert.equal(isDispatchOnly(cfg, { class: 'test' }), true, 'a test ticket is dispatch-only on a sim-only host');
    assert.equal(isDispatchOnly(cfg), true, 'a caller with no ticket gets the conservative answer');
    assert.equal(isDispatchOnly({ localExecution: 'allowed' }, { class: 'test' }), false, 'allowed is unchanged');
  },
};

const CANARIES = [
  ['sim-only: a sim ticket may run here, a test ticket and a ticket with no class are dispatch-only', 'config.js', [" && ticket?.class !== 'sim'", ''], /a sim ticket runs on a sim-only host/],
  ['sim-only: a sim ticket may run here, a test ticket and a ticket with no class are dispatch-only', 'config.js', ["(mode === 'sim-only' && ticket?.class !== 'sim')", 'false'], /a test ticket is dispatch-only/],
];

for (const [name, scenario] of Object.entries(SCENARIOS)) test(name, () => scenario(realSrc));
for (const [name, file, mutation, pattern] of CANARIES) {
  test(`canary: with "${mutation[0].trim()}" removed, "${name}" fails`, async () => {
    await assertCanaryFails(file, mutation, SCENARIOS[name], null, pattern);
  });
}
