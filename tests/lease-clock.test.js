import test from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { freshEnv, writeGlobalConfig, writeRepoConfig, laneRun } from './helpers.js';
import { liveLease, reapIfStale, readLease, writeLease, processStartTime } from '../src/lease.js';
import { bootId, kernelBootId } from '../src/state.js';

test('a clock correction keeps a running lease but a different kernel boot invalidates it', t => {
  const { state } = freshEnv();
  const id = randomUUID();
  const lease = { id, state: 'RUNNING', supervisorPid: process.pid, supervisorStart: processStartTime(process.pid),
    observedCpuHistory: [{ at: 123, cores: 1.75 }], bootId: 'before-clock-step', kernelBootId: kernelBootId() };
  if (!lease.kernelBootId) return t.skip('no kernel identity');
  writeLease(state, lease);
  assert.equal(liveLease(state, id).lease?.id, id);
  assert.equal(reapIfStale(state, lease), 'kept');
  assert.deepEqual(readLease(state, id).observedCpuHistory, lease.observedCpuHistory);
  const old = { ...lease, bootId: bootId(), kernelBootId: 'another-boot' };
  writeLease(state, old);
  assert.equal(liveLease(state, id).lease, null);
  assert.equal(reapIfStale(state, old), 'reaped');
  assert.equal(readLease(state, id), null);
});

test('admission and heartbeat preserve the kernel identity from the running broker', async () => {
  const { base, home, env } = freshEnv();
  const cwd = join(base, 'repo');
  writeGlobalConfig(home, { version: 1, capacity: 4, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100 });
  writeRepoConfig(cwd, { version: 1, lanes: { default: { weight: 1 } } });
  const script = 'sleep 0.4; cat "$LANE_BROKER_STATE/leases/$LANE_BROKER_LEASE.json" > lease-copy';
  const run = await laneRun(['run', '--repo', 'clock', '--lane', 'default', '--', 'sh', '-c', script], {
    cwd, env: { ...env, LANE_BROKER_KERNEL_BOOT_ID: 'running-kernel' },
  });
  assert.equal(run.code, 0, run.stderr);
  assert.equal(JSON.parse(readFileSync(join(cwd, 'lease-copy'), 'utf8')).kernelBootId, 'running-kernel');
});

import { previousBoot } from '../src/process-liveness.js';

test('an unreadable kernel ID defers to process checks while legacy leases use timestamps', () => {
  assert.equal(previousBoot({ bootId: 'old', kernelBootId: 'known' }, 'new', null), false);
  assert.equal(previousBoot({ bootId: 'old' }, 'new', 'known'), true);
});
