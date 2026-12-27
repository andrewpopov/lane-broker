import { leaseSilence } from '../src/observed.js';
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { freshEnv, writeGlobalConfig, writeRepoConfig, laneRun } from './helpers.js';
import { loadGlobalConfig, ConfigError } from '../src/config.js';
import { paths } from '../src/state.js';

test('active heartbeat bounds do not change the admission interval', () => {
  const { home } = freshEnv();
  for (const activeHeartbeatMs of [0, 4999, 5000.5, '5000', null, 2147483648]) {
    writeGlobalConfig(home, { version: 1, sampleMs: 15000, activeHeartbeatMs });
    assert.throws(() => loadGlobalConfig({ home }), ConfigError);
  }
  writeGlobalConfig(home, { version: 1, sampleMs: 15000, activeHeartbeatMs: 5000 });
  assert.equal(loadGlobalConfig({ home }).sampleMs, 15000);
});

test('a running lane records CPU after the early sample before the next 15s queue interval', async () => {
  const { base, home, state, env } = freshEnv();
  writeGlobalConfig(home, { version: 1, capacity: 100, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 15000, activeHeartbeatMs: 5000 });
  const cwd = path.join(base, 'repo');
  writeRepoConfig(cwd, { version: 1, lanes: { default: { weight: 1, cpuCores: 1 } } });
  const result = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--', 'node', '-e', 'setTimeout(() => {}, 7500)'], { env, cwd });
  assert.equal(result.code, 0, result.stderr);
  const row = JSON.parse(fs.readFileSync(paths(state).history, 'utf8').trim().split('\n').at(-1));
  assert.ok(row.observedCpu?.samples >= 2, JSON.stringify(row.observedCpu));
});

test('idle and hung indications expire after three actual heartbeats, retaining legacy lease behavior', () => {
  const cfg = { sampleMs: 15000, hungAfterMs: 30000, idleCreditAfterMs: 30000 };
  const legacy = { startedAt: 0, cpuIdleSince: 0, cpuIdleLastAt: 60000, cpuHungSince: 0, cpuHungLastAt: 60000 };
  const active = { ...legacy, heartbeatMs: 5000 };
  assert.equal(leaseSilence(legacy, 75001, cfg).idle, true);
  assert.equal(leaseSilence(active, 75000, cfg).hung, true);
  assert.equal(leaseSilence(active, 75001, cfg).idle, false);
  assert.equal(leaseSilence(active, 75001, cfg).hung, false);
});
