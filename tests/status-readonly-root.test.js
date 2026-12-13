import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { freshEnv, writeGlobalConfig, laneRun } from './helpers.js';
import { paths, processStartTime } from '../src/state.js';

const isRoot = typeof process.getuid === 'function' && process.getuid() === 0;
const skip = isRoot ? 'chmod does not bind for root' : false;

function readOnlyRoot() {
  const { home, state } = freshEnv();
  writeGlobalConfig(home, { version: 1, capacity: 4, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100 });
  // Create the dirs first: a read-only root that already holds them is the sandbox case.
  laneRunEnvDirs(state);
  fs.chmodSync(state, 0o555);
  return { home, state, env: { ...process.env, LANE_BROKER_HOME: home, LANE_BROKER_STATE: state } };
}

function laneRunEnvDirs(state) {
  for (const dir of ['leases', 'queue', 'logs', 'results', 'cancel', 'expire', 'attempts']) fs.mkdirSync(path.join(state, dir), { recursive: true });
}

test('lane status --json on a read-only state root reports readOnly and exits 0 without waiting for the lock', { skip, timeout: 15_000 }, async (t) => {
  const { state, env } = readOnlyRoot();
  t.after(() => fs.chmodSync(state, 0o755));

  const started = Date.now();
  const result = await laneRun(['status', '--json', '--no-reconcile'], { env });

  assert.equal(result.code, 0, `expected exit 0; got ${result.code}, stderr: ${result.stderr}`);
  assert.ok(Date.now() - started < 4000, 'must not wait out the 5s lock timeout');
  assert.match(result.stderr, /read-only/);
  const payload = JSON.parse(result.stdout);
  assert.equal(payload.readOnly, true);
  assert.equal(payload.lockError, null);
  assert.equal(payload.capacity, 4);
});

test('lane status in text mode on a read-only state root prints the sections and exits 0', { skip, timeout: 15_000 }, async (t) => {
  const { state, env } = readOnlyRoot();
  t.after(() => fs.chmodSync(state, 0o755));

  const result = await laneRun(['status'], { env });

  assert.equal(result.code, 0, `expected exit 0; got ${result.code}, stderr: ${result.stderr}`);
  assert.match(result.stderr, /state root .* is read-only/);
  assert.match(result.stdout, /capacity:/);
  assert.match(result.stdout, /QUEUE/);
});

test('a live lock holder on a writable root still times out, exits 1 and is not reported read-only', { timeout: 15_000 }, async () => {
  const { home, state } = freshEnv();
  writeGlobalConfig(home, { version: 1, capacity: 4, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100 });
  const lockDir = paths(state).lock;
  fs.mkdirSync(lockDir, { recursive: true });
  const start = processStartTime(process.pid);
  fs.writeFileSync(path.join(lockDir, 'owner.json'), JSON.stringify({ pid: process.pid, token: 'planted-live-holder', start: start === undefined ? null : start, at: Date.now() }));

  const result = await laneRun(['status', '--json', '--no-reconcile'], { env: { ...process.env, LANE_BROKER_HOME: home, LANE_BROKER_STATE: state } });

  assert.equal(result.code, 1, `expected exit 1; got ${result.code}, stderr: ${result.stderr}`);
  const payload = JSON.parse(result.stdout);
  assert.equal(payload.readOnly, false);
  assert.ok(payload.lockError);
});
