import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { freshEnv, writeGlobalConfig, writeRepoConfig, laneRun, laneSpawn, waitFor, releaseAndReap } from './helpers.js';
import { makeTmpDir } from './helpers/tmp.js';
import { resolveCpuLimit } from '../src/cpu-limit.js';
import { readLease } from '../src/lease.js';
import { paths } from '../src/state.js';

/**
 * PKG-715: a real `lane run` whose command limits its own scope to 128 MiB and starts a child that fills 400 MiB. The kernel kills the
 * child, the command fails, and the run settles as `memory-killed` with its peak. The limit is on the test's own scope only.
 */

const onLinux = process.platform === 'linux';
const probe = onLinux ? resolveCpuLimit({ cpuLimit: 'require', memoryLimit: 'measure' }) : { available: false, reason: `needs Linux, this is ${process.platform}` };
const SKIP_REAL = !probe.available ? `no CPUQuota scope here: ${probe.reason}`
  : probe.memory?.available !== true ? `no memory controller in the scope here: ${probe.memory?.reason}` : false;

const MEMORY_LINE = /killed for lack of memory \(peak \d+ MiB, reserved [^)]+\)\n/g;

// Exit 3 unless it runs in the scope of its own lease (helpers/own-scope.js), so it can never limit another cgroup. argv: the test's lease
// dir, then optionally a marker written once the child was killed and a release file it then waits for (bounded) before exiting 1.
const COMMAND = `
const fs = require('fs');
const { spawnSync } = require('child_process');
const [leasesDir, marker, release] = process.argv.slice(2);
(async () => {
  let dir;
  try {
    const { limitOwnScope } = await import(${JSON.stringify(new URL('./helpers/own-scope.js', import.meta.url).href)});
    dir = limitOwnScope({ fs, leaseId: process.env.LANE_BROKER_LEASE, leasesDir, bytes: 128 * 2 ** 20 });
  } catch (err) { console.error('memory-kill command: cannot limit its own scope: ' + err.message); process.exit(3); }
  const filler = 'const a = []; for (let i = 0; i < 25; i++) a.push(Buffer.alloc(16 * 2 ** 20, 1)); process.exit(0);';
  const child = spawnSync(process.execPath, ['-e', filler], { stdio: 'inherit' });
  if (child.signal !== 'SIGKILL') { console.error('memory-kill command: the child was not killed: ' + JSON.stringify({ status: child.status, signal: child.signal })); process.exit(4); }
  if (!marker) return setTimeout(() => process.exit(1), 1000);
  fs.writeFileSync(marker + '.tmp', dir);
  fs.renameSync(marker + '.tmp', marker);
  setInterval(() => { if (fs.existsSync(release)) process.exit(1); }, 100);
  setTimeout(() => process.exit(5), 120000);
})();
`;

function setupLane(t) {
  const { base, home, state, env } = freshEnv();
  writeGlobalConfig(home, { version: 1, capacity: 4, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 200, cpuLimit: 'prefer', memoryLimit: 'measure' });
  const repoDir = path.join(base, 'repo');
  writeRepoConfig(repoDir, { version: 1, lanes: { default: { weight: 1 } } });
  const dir = makeTmpDir('lane-broker-memory-kill-', t);
  const script = path.join(dir, 'command.js');
  fs.writeFileSync(script, COMMAND);
  return { state, env, repoDir, dir, script };
}

const historyRows = (state) => fs.readFileSync(paths(state).history, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l));

// PKG-719: the command limits its own scope to 128 MiB on every run, so the one retry with more memory is killed too: one kill line per run.
test('a run whose helper the kernel killed for memory, and which then exits 1, records memory-killed with its peak, and its one retry too', { skip: SKIP_REAL }, async (t) => {
  const { state, env, repoDir, script } = setupLane(t);
  const res = await laneRun(['run', '--repo', 'r', '--lane', 'default', '--', process.execPath, script, paths(state).leases], { env, cwd: repoDir });
  assert.notEqual(res.code, 3, `the command could not limit its own scope: ${res.stderr}`);
  assert.equal(res.code, 1, res.stderr);
  const rows = historyRows(state);
  assert.equal(rows.length, 2, 'the first run and its one retry');
  assert.equal(rows[1].reason, 'memory-killed');
  assert.match(res.stderr, /killed for lack of memory again/);
  const [row] = rows;
  const shown = await laneRun(['result', row.id, '--json'], { env });
  const result = JSON.parse(shown.stdout);
  assert.equal(result.reason, 'memory-killed');
  assert.equal(result.exit, 1);
  assert.ok(Number.isFinite(result.memoryPeakBytes), `memoryPeakBytes: ${result.memoryPeakBytes}`);
  assert.equal(res.stderr.match(MEMORY_LINE)?.length, 2, `one kill line per run, stderr: ${res.stderr}`);
  const log = fs.readFileSync(row.logPath, 'utf8');
  assert.equal(log.match(MEMORY_LINE)?.length, 1, `log: ${log}`);
});

test('a cancel while the command waits after the kill ends as cancelled, exit 130, with no reason and no memory line', { skip: SKIP_REAL }, async (t) => {
  const { state, env, repoDir, dir, script } = setupLane(t);
  const marker = path.join(dir, 'killed');
  const release = path.join(path.dirname(state), 'release');
  const child = laneSpawn(['run', '--repo', 'r', '--lane', 'default', '--', process.execPath, script, paths(state).leases, marker, release], { env, cwd: repoDir });
  t.after(() => releaseAndReap(child, release, { state }));
  let stderr = '';
  child.stderr.on('data', (d) => { stderr += d; });
  let code = null;
  child.on('close', (c) => { code = c; });
  await waitFor(() => fs.existsSync(marker), { timeoutMs: 60_000, intervalMs: 100 });
  const id = fs.readdirSync(paths(state).leases).find((f) => f.endsWith('.json')).slice(0, -'.json'.length);
  assert.match(fs.readFileSync(`${fs.readFileSync(marker, 'utf8')}/memory.events`, 'utf8'), /^oom_kill [1-9]/m, 'the kill is observable');
  // a heartbeat after the kill has sampled it, so only the settlement order keeps the reason off a cancel
  const killSeenAt = Date.now();
  await waitFor(() => readLease(state, id)?.heartbeatAt > killSeenAt, { timeoutMs: 30_000 });
  const cancelled = await laneRun(['cancel', id], { env });
  assert.equal(cancelled.code, 0, `cancel stderr: ${cancelled.stderr}`);
  await waitFor(() => code !== null, { timeoutMs: 60_000 });
  assert.equal(code, 130, stderr);
  const result = JSON.parse((await laneRun(['result', id, '--json'], { env })).stdout);
  assert.equal(result.exit, 130);
  assert.equal(result.cancelled, true);
  assert.equal(result.reason ?? null, null);
  assert.equal('memoryPeakBytes' in result, false);
  assert.equal(stderr.match(MEMORY_LINE), null, `stderr: ${stderr}`);
  const [row] = historyRows(state);
  assert.equal(fs.readFileSync(row.logPath, 'utf8').match(MEMORY_LINE), null);
});
