import test from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import { execFile } from 'node:child_process';
import { makeTmpDir } from './helpers/tmp.js';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';

/**
 * PKG-547: the agent runs `lane gc` for its own root in a child process, 60 s after start and then an hour after each sweep
 * ended. No Postgres and no real runner: the fake client and Driver of tests/agent-ping-backoff.test.js, a fake `execFileFn`,
 * and fake timers for the sweeper alone.
 */

const POLL_MS = 100;
const FIRST_MS = 60_000;
const HOUR_MS = 3_600_000;
const FAKE_LANE_BIN = '/opt/lane-under-test/bin/lane.js';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function waitUntil(condition, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (!condition() && Date.now() < deadline) await sleep(10);
}

/** Timers the test fires by hand: `delays()` lists what is pending, `fire()` runs the oldest. */
function fakeTimers() {
  const pending = new Map();
  let next = 1;
  return {
    setTimeout(fn, ms) {
      const id = next++;
      pending.set(id, { fn, ms });
      return { id, unref() {} };
    },
    clearTimeout(handle) {
      pending.delete(handle.id);
    },
    delays: () => [...pending.values()].map(({ ms }) => ms),
    fire() {
      const [[id, { fn }]] = [...pending];
      pending.delete(id);
      fn();
    },
  };
}

/** An agent that holds nothing and drains, with the fake client and Driver of agent-ping-backoff.test.js. */
async function idleDrainingAgent(load, sweepOptions) {
  const { startAgent } = await load('agent/run.js');
  const tmp = makeTmpDir('sweeper-agent-');
  const registers = [];
  const client = {
    on() {}, end: async () => {}, escapeIdentifier: (s) => `"${s}"`,
    async query() {
      return { rows: [{ v: { host: 'a1', max_claims: 1, protocol_min: 1 } }] };
    },
  };
  class Driver { adoptAll() {} poke() {} watchScope() {} scopeBlock() { return null; } async close() {} }
  const config = { runnerName: 'a1', pollMs: POLL_MS, schedule: null, stopClaimingBeforeCloseMs: 0, brokerHome: path.join(tmp, 'home'), stateDir: path.join(tmp, 'state'), pg: {} };
  const remoteRoot = path.join(tmp, 'remote');
  const agent = await startAgent({
    remoteRoot, version: 't', s3: {}, Driver, figures: () => null, draining: () => true, log: () => {}, laneBin: FAKE_LANE_BIN, config,
    coreOptions: { connect: async () => client, backoff: { minMs: 20, maxMs: 100 }, onCall: (name) => { if (name === 'ld_register') registers.push(Date.now()); } },
    deviceSampler: async () => ({ thermal: {}, power: {}, memory: {}, load: {} }),
    sweepOptions,
  });
  return { agent, config, remoteRoot, registers };
}

// ---- in the agent ----

const startsLaneGc = async (load) => {
  const calls = [];
  const execFileFn = (file, args, options, callback) => {
    calls.push({ file, args, options });
    setImmediate(() => callback(null, '{}\n', ''));
    return { kill() {} };
  };
  const { agent, config, remoteRoot } = await idleDrainingAgent(load, { firstDelayMs: 10, execFileFn });
  try {
    await waitUntil(() => calls.length > 0, 3000);
  } finally {
    await agent.stop();
  }
  assert.equal(calls.length, 1, 'the idle, draining agent started one sweep');
  const [{ file, args, options }] = calls;
  assert.equal(file, process.execPath);
  assert.deepEqual(args.slice(-4), [FAKE_LANE_BIN, 'gc', '--root', remoteRoot]);
  assert.equal(options.env.LANE_BROKER_HOME, config.brokerHome);
  assert.equal(options.env.LANE_BROKER_STATE, config.stateDir);
  assert.equal(options.timeout, 1_800_000);
};

test('PKG-547: an idle, draining agent starts lane gc for its own root and state', () => startsLaneGc(realSrc));

test('canary: without the startSweeper call the agent never sweeps', async () => {
  await assertCanaryFails('agent/run.js', ['const sweeper = startSweeper({ remoteRoot, env: laneEnv, log, ...(laneBin ? { laneBin } : {}), ...sweepOptions });', 'const sweeper = { stop() {} };'], startsLaneGc);
});

test('PKG-547: a sweep that never ends does not delay the agent\'s register pings', async () => {
  let started = 0;
  const killed = [];
  const execFileFn = () => {
    started += 1;
    return { kill: (signal) => killed.push(signal) };
  };
  const { agent, registers } = await idleDrainingAgent(realSrc, { firstDelayMs: 0, execFileFn });
  try {
    await waitUntil(() => started > 0, 3000);
    assert.equal(started, 1);
    const from = Date.now();
    await sleep(15 * POLL_MS);
    const pings = registers.filter((at) => at >= from).length;
    // A loop that awaited the sweep pings 0 times; a loaded node may ping less than once per interval, so the floor is low.
    assert.ok(pings >= 2, `${pings} register pings in 15 poll intervals while a sweep ran`);
    assert.equal(started, 1, 'no second sweep while the first runs');
  } finally {
    await agent.stop();
  }
  assert.deepEqual(killed, ['SIGTERM'], 'stopping the agent ends the running sweep');
});

// ---- the sweeper alone ----

const failingSweepIsLogged = async (load) => {
  const { startSweeper } = await load('agent/sweeper.js');
  const timers = fakeTimers();
  const logs = [];
  let calls = 0;
  const execFileFn = (file, args, options, callback) => {
    calls += 1;
    callback(Object.assign(new Error('Command failed: node lane gc'), { code: 1 }), '', `${'x'.repeat(600)}\nlane gc: disk on fire\n`);
    return {};
  };
  const sweeper = startSweeper({ remoteRoot: '/r', env: {}, log: (line) => logs.push(line), timers, execFileFn });
  assert.deepEqual(timers.delays(), [FIRST_MS], 'the first sweep is 60 s after start');
  timers.fire();
  assert.equal(logs.length, 1);
  assert.match(logs[0], /^sweep: x+\nlane gc: disk on fire$/, 'the line carries the tail of stderr');
  assert.equal(logs[0].length, 'sweep: '.length + 500, 'at most the last 500 characters');
  assert.deepEqual(timers.delays(), [HOUR_MS], 'the next sweep still comes');
  timers.fire();
  assert.equal(calls, 2);
  sweeper.stop();

  const thrownTimers = fakeTimers();
  const thrownLogs = [];
  const thrown = startSweeper({ remoteRoot: '/r', env: {}, log: (line) => thrownLogs.push(line), timers: thrownTimers, execFileFn: () => { throw new Error('spawn EAGAIN'); } });
  thrownTimers.fire();
  assert.deepEqual(thrownLogs, ['sweep: spawn EAGAIN'], 'a synchronous throw takes the same path');
  assert.deepEqual(thrownTimers.delays(), [HOUR_MS]);
  thrown.stop();
};

test('PKG-547: a failing sweep is logged with its error and the next one still comes', () => failingSweepIsLogged(realSrc));

test('canary: with the stderr text dropped, the log line says only that the command failed', async () => {
  await assertCanaryFails('agent/sweeper.js', ["String(stderr ?? '').trim().slice(-STDERR_TAIL) || err.message", 'err.message'], failingSweepIsLogged);
});

const errorThenClose = async (load) => {
  const { startSweeper } = await load('agent/sweeper.js');
  const missing = path.join(makeTmpDir('sweeper-missing-'), 'no-such-node');
  const realTimers = fakeTimers();
  const realLogs = [];
  const real = startSweeper({ remoteRoot: '/r', env: {}, log: (line) => realLogs.push(line), timers: realTimers, firstDelayMs: 0, execFileFn: (file, args, options, callback) => execFile(missing, args, options, callback) });
  realTimers.fire();
  await waitUntil(() => realLogs.length > 0, 5000);
  await sleep(100);
  const realDelays = realTimers.delays();
  real.stop();
  assert.equal(realLogs.length, 1, `one log line: ${realLogs.join(' | ')}`);
  assert.match(realLogs[0], /ENOENT/);
  assert.deepEqual(realDelays, [HOUR_MS], 'one next sweep');
  assert.deepEqual(realTimers.delays(), [], 'stop cleared it');

  const twiceTimers = fakeTimers();
  const twiceLogs = [];
  const twice = startSweeper({ remoteRoot: '/r', env: {}, log: (line) => twiceLogs.push(line), timers: twiceTimers, firstDelayMs: 0, execFileFn: (file, args, options, callback) => {
    const err = Object.assign(new Error('spawn node EMFILE'), { code: 'EMFILE' });
    callback(err, '', '');
    callback(err, '', '');
    return {};
  } });
  twiceTimers.fire();
  assert.equal(twiceLogs.length, 1);
  assert.deepEqual(twiceTimers.delays(), [HOUR_MS], 'one next sweep after two callbacks');
  twice.stop();
  assert.deepEqual(twiceTimers.delays(), [], 'stop cleared it');
};

test('PKG-547: a spawn that reports error and then close gives one log line and one next sweep', () => errorThenClose(realSrc));

test('canary: with the next timer set on the child\'s error as well, a failed spawn schedules two sweeps', async () => {
  await assertCanaryFails('agent/sweeper.js', ['if (!done) child = started ?? null;', "if (!done) child = started ?? null;\n      started?.on?.('error', () => schedule(intervalMs));"], errorThenClose);
});

test('PKG-547: no second sweep starts while one runs', async () => {
  const { startSweeper } = await realSrc('agent/sweeper.js');
  const timers = fakeTimers();
  const callbacks = [];
  const sweeper = startSweeper({ remoteRoot: '/r', env: {}, timers, execFileFn: (file, args, options, callback) => {
    callbacks.push(callback);
    return { kill() {} };
  } });
  timers.fire();
  assert.equal(callbacks.length, 1);
  assert.deepEqual(timers.delays(), [], 'nothing is pending while the sweep runs');
  callbacks[0](null, '{}\n', '');
  assert.deepEqual(timers.delays(), [HOUR_MS], 'the next one is an hour after this one ended');
  callbacks[0](null, '{}\n', '');
  assert.deepEqual(timers.delays(), [HOUR_MS], 'a second callback sets no second timer');
  timers.fire();
  assert.equal(callbacks.length, 2);
  sweeper.stop();
});

test('PKG-547: stop ends the running sweep and starts no other', async () => {
  const { startSweeper } = await realSrc('agent/sweeper.js');
  const timers = fakeTimers();
  const killed = [];
  const callbacks = [];
  const sweeper = startSweeper({ remoteRoot: '/r', env: {}, log: () => {}, timers, execFileFn: (file, args, options, callback) => {
    callbacks.push(callback);
    return { kill: (signal) => killed.push(signal) };
  } });
  timers.fire();
  sweeper.stop();
  assert.deepEqual(killed, ['SIGTERM']);
  callbacks[0](Object.assign(new Error('killed'), { killed: true, signal: 'SIGTERM' }), '', '');
  assert.deepEqual(timers.delays(), [], 'no sweep after stop');
  assert.equal(callbacks.length, 1);

  const before = fakeTimers();
  startSweeper({ remoteRoot: '/r', env: {}, timers: before, execFileFn: () => assert.fail('no sweep') }).stop();
  assert.deepEqual(before.delays(), [], 'a stop before the first sweep clears it');
});
