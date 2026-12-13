import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { freshEnv, writeGlobalConfig, laneRun } from './helpers.js';
import { paths, processStartTime } from '../src/state.js';
import { collectStatus } from '../src/status.js';
import { remoteProbeCommand } from '../src/remote-runner.js';

const isRoot = typeof process.getuid === 'function' && process.getuid() === 0;
const skip = isRoot ? 'chmod does not bind for root' : false;
const STATE_SUBDIRS = ['leases', 'queue', 'logs', 'results', 'cancel', 'expire', 'attempts'];
const erofs = () => ({ writable: false, code: 'EROFS' });

function stateWithSubdirs(missing = []) {
  const { home, state } = freshEnv();
  writeGlobalConfig(home, { version: 1, capacity: 4, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100 });
  for (const dir of STATE_SUBDIRS) if (!missing.includes(dir)) fs.mkdirSync(path.join(state, dir), { recursive: true });
  return { home, state, env: { ...process.env, LANE_BROKER_HOME: home, LANE_BROKER_STATE: state } };
}

/** Run `fn` with this process pointed at `env`'s broker home and state, for the in-process EROFS tests. */
async function withBrokerEnv({ home, state }, fn) {
  const saved = { home: process.env.LANE_BROKER_HOME, state: process.env.LANE_BROKER_STATE };
  process.env.LANE_BROKER_HOME = home;
  process.env.LANE_BROKER_STATE = state;
  try {
    return await fn();
  } finally {
    for (const [name, value] of [['LANE_BROKER_HOME', saved.home], ['LANE_BROKER_STATE', saved.state]]) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }
}

test('EROFS: collectStatus reports readOnly with no lockError, creates nothing, and a missing subdir reads as empty', async () => {
  const fixture = stateWithSubdirs(['leases', 'attempts']);
  const started = Date.now();
  const status = await withBrokerEnv(fixture, () => collectStatus({ rootAccess: erofs }));

  assert.equal(status.readOnly, true);
  assert.equal(status.lockError, null);
  assert.equal(status.capacity, 4);
  assert.deepEqual(status.running, []);
  assert.ok(Date.now() - started < 4000, 'must not wait out the 5s lock timeout');
  assert.equal(fs.existsSync(path.join(fixture.state, 'leases')), false, 'a read-only root must not be written to');
});

test('EROFS: the remote probe answers stale', async () => {
  const fixture = stateWithSubdirs(['leases']);
  const written = [];
  const realWrite = process.stdout.write;
  process.stdout.write = (chunk) => (written.push(String(chunk)), true);
  let result;
  try {
    result = await withBrokerEnv(fixture, () => remoteProbeCommand({ root: path.join(fixture.base ?? fixture.state, 'remote'), rootAccess: erofs }));
  } finally {
    process.stdout.write = realWrite;
  }
  assert.equal(result.exitCode, 0);
  const probe = JSON.parse(written.join(''));
  assert.equal(probe.stale, true);
  assert.equal(probe.snapshot, 'lockless');
});

test('chmod 0555 root with a missing subdir: EACCES is a loud failure naming the code, exit 1, no timeout wait', { skip, timeout: 15_000 }, async (t) => {
  const { state, env } = stateWithSubdirs(['attempts']);
  fs.chmodSync(state, 0o555);
  t.after(() => fs.chmodSync(state, 0o755));

  const started = Date.now();
  const result = await laneRun(['status', '--json', '--no-reconcile'], { env });

  assert.equal(result.code, 1, `expected exit 1; got ${result.code}, stderr: ${result.stderr}`);
  assert.ok(Date.now() - started < 4000, 'must not wait out the 5s lock timeout');
  assert.match(result.stderr, /not writable \(EACCES\)/);
  const payload = JSON.parse(result.stdout);
  assert.equal(payload.readOnly, false);
  assert.equal(payload.lockError.code, 'EACCES');
  assert.equal(payload.capacity, 4);
});

test('a live lock holder on a writable root still times out, exits 1 and is not reported read-only', { timeout: 15_000 }, async () => {
  const { env, state } = stateWithSubdirs();
  const lockDir = paths(state).lock;
  fs.mkdirSync(lockDir, { recursive: true });
  const start = processStartTime(process.pid);
  fs.writeFileSync(path.join(lockDir, 'owner.json'), JSON.stringify({ pid: process.pid, token: 'planted-live-holder', start: start === undefined ? null : start, at: Date.now() }));

  const result = await laneRun(['status', '--json', '--no-reconcile'], { env });

  assert.equal(result.code, 1, `expected exit 1; got ${result.code}, stderr: ${result.stderr}`);
  const payload = JSON.parse(result.stdout);
  assert.equal(payload.readOnly, false);
  assert.match(payload.lockError.message, /timed out/);
});

test('a state root that does not exist yet is created and status exits 0', async () => {
  const { home, state, env } = stateWithSubdirs();
  fs.rmSync(state, { recursive: true });

  const result = await laneRun(['status', '--json', '--no-reconcile'], { env });

  assert.equal(result.code, 0, `expected exit 0; got ${result.code}, stderr: ${result.stderr}`);
  assert.equal(fs.existsSync(path.join(state, 'leases')), true, 'the root and its subdirs are created');
  const payload = JSON.parse(result.stdout);
  assert.equal(payload.readOnly, false);
  assert.equal(payload.lockError, null);
  assert.ok(home);
});
