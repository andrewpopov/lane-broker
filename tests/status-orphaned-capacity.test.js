import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { existsSync } from 'node:fs';
import path from 'node:path';
import { freshEnv, laneRun, sleep, waitFor, writeGlobalConfig } from './helpers.js';
import { writeLease, LEASE_STATE, reapAll } from '../src/lease.js';
import { atomicWriteJson, bootId, paths, readJsonSafe } from '../src/state.js';
import { collectStatus } from '../src/status.js';

async function deadPid() {
  const child = spawn('node', ['-e', 'process.exit(0)']);
  const pid = child.pid;
  await new Promise((resolve) => child.on('exit', resolve));
  return pid;
}

test('lane status counts an ORPHANED lease against used capacity, same as the scheduler does', async () => {
  const { home, state } = freshEnv();
  writeGlobalConfig(home, { version: 1, capacity: 4, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100 });
  const prevHome = process.env.LANE_BROKER_HOME;
  const prevState = process.env.LANE_BROKER_STATE;
  process.env.LANE_BROKER_HOME = home;
  process.env.LANE_BROKER_STATE = state;

  const dead = await deadPid();
  const group = spawn('sleep', ['5'], { detached: true, stdio: 'ignore' });
  group.unref();
  try {
    writeLease(state, {
      id: 'orphaned-holder',
      key: 'rouge:default',
      bootId: bootId(),
      supervisorPid: dead,
      supervisorStart: null,
      childPgid: group.pid,
      heartbeatAt: Date.now(),
      weight: 2,
      state: LEASE_STATE.RUNNING,
    });

    // Move the lease to ORPHANED, like the real broker would.
    reapAll(state, bootId());

    const status = await collectStatus();
    assert.equal(status.used, 2, 'an ORPHANED lease must count toward used capacity, matching the scheduler\'s HELD_STATES');
  } finally {
    process.env.LANE_BROKER_HOME = prevHome;
    process.env.LANE_BROKER_STATE = prevState;
    try {
      process.kill(-group.pid, 'SIGKILL');
    } catch {
      // already gone
    }
  }
});

function orphanedRemoteFixture() {
  const { home, state, env } = freshEnv();
  delete env.LANE_BROKER_TEST_NO_STATUS_RECONCILE;
  writeGlobalConfig(home, { version: 1, runners: [] });
  const files = paths(state);
  const id = 'orphaned-remote';
  atomicWriteJson(path.join(files.attempts, `${id}.json`), {
    id,
    generation: 0,
    executor: 'remote',
    phase: 'probe',
    createdAt: Date.now(),
  });
  const result = () => readJsonSafe(path.join(files.results, `${id}.json`));
  return { env, files, id, result };
}

test('lane status --no-reconcile reports a remote orphan without spawning a sweep', async () => {
  const { env, files, id, result } = orphanedRemoteFixture();
  const spawnLog = path.join(path.dirname(files.reconcileLastRun), 'reconcile-spawn.log');
  env.LANE_BROKER_TEST_RECONCILE_SPAWN_LOG = spawnLog;
  const out = await laneRun(['status', '--json', '--no-reconcile'], { env });
  assert.equal(out.code, 0, out.stderr);
  assert.equal(JSON.parse(out.stdout).remote.find((row) => row.id === id)?.orphaned, true);
  assert.equal(existsSync(spawnLog), false, '--no-reconcile must not spawn a sweep');
  assert.equal(result(), null);
});

test('lane status still spawns a sweep for a remote orphan by default', async () => {
  const { env, files, id, result } = orphanedRemoteFixture();
  const spawnLog = path.join(path.dirname(files.reconcileLastRun), 'reconcile-spawn.log');
  env.LANE_BROKER_TEST_RECONCILE_SPAWN_LOG = spawnLog;
  const out = await laneRun(['status', '--json'], { env });
  assert.equal(out.code, 0, out.stderr);
  assert.equal(JSON.parse(out.stdout).remote.find((row) => row.id === id)?.orphaned, true);
  assert.equal(existsSync(spawnLog), true, 'default status must spawn a sweep');
  await waitFor(() => result() !== null, { timeoutMs: 15_000, intervalMs: 100 });
  assert.equal(result().reconciled, true);
  assert.equal(existsSync(files.reconcileLastRun), true, 'the sweep must record its claim');
});
