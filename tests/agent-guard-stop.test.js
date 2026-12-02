import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { describe, test, after } from 'node:test';
import { makeTmpDir } from './helpers/tmp.js';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';
import { sleep } from './helpers.js';

const unrelated = [];
after(() => { for (const child of unrelated) try { process.kill(-child.pid, 'SIGKILL'); } catch { /* gone */ } });

const alive = (pid) => { try { process.kill(pid, 0); return true; } catch { return false; } };

/** A live process in its own process group that belongs to no lease: what a reused pid or pgid looks like. */
function strangerProcess() {
  const child = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { detached: true, stdio: 'ignore' });
  child.unref();
  unrelated.push(child);
  return child;
}

/** A remote root and broker state holding one lane `lane-1` with the given lease fields. */
function world(lease) {
  const state = makeTmpDir('guard-state-');
  const remote = makeTmpDir('guard-remote-');
  fs.mkdirSync(path.join(remote, 'tickets', 'ex.e1'), { recursive: true });
  fs.writeFileSync(path.join(remote, 'tickets', 'ex.e1', 'remote-id'), '5d8c54f7-3540-4c44-9fcf-cbee1c6c5cde');
  const leases = path.join(state, 'leases');
  fs.mkdirSync(leases, { recursive: true });
  const leaseFile = path.join(leases, '5d8c54f7-3540-4c44-9fcf-cbee1c6c5cde.json');
  if (lease) fs.writeFileSync(leaseFile, JSON.stringify({ id: '5d8c54f7-3540-4c44-9fcf-cbee1c6c5cde', key: 'k', resultPath: path.join(state, 'result.json'), descendants: [], ...lease }));
  return { state, remote, leaseFile };
}

async function stopWith(load, w, record = { execId: 'ex.e1' }) {
  const saved = process.env.LANE_BROKER_STATE;
  process.env.LANE_BROKER_STATE = w.state;
  try {
    const { forceStopRun } = await load('agent/guard-stop.js');
    return await forceStopRun({ remoteRoot: w.remote, record, deadline: Date.now() + 20_000 });
  } finally {
    if (saved === undefined) delete process.env.LANE_BROKER_STATE; else process.env.LANE_BROKER_STATE = saved;
  }
}

const GUARDS = {
  'a supervisor whose start time is unknown is never signalled and the stop is unproven': async (load) => {
    const stranger = strangerProcess();
    const w = world({ supervisorPid: stranger.pid, supervisorStart: null, childPgid: 2 ** 22 - 7 });
    assert.equal(await stopWith(load, w).catch(() => false), false);
    await sleep(300);
    assert.equal(alive(stranger.pid), true, 'the unknown-identity process got no SIGKILL');
  },

  'a pid whose readable start time differs is not the supervisor: no SIGKILL for it': async (load) => {
    const stranger = strangerProcess();
    const w = world({ supervisorPid: stranger.pid, supervisorStart: 'Mon Jan  1 00:00:00 1990', childPgid: 2 ** 22 - 7 });
    await stopWith(load, w).catch(() => false);
    await sleep(300);
    assert.equal(alive(stranger.pid), true, 'the reused pid was left alone');
  },

  'a process group that no live lease member proves is ours is not signalled, and the stop is unproven': async (load) => {
    const stranger = strangerProcess();
    const w = world({ supervisorPid: 2 ** 22 - 9, supervisorStart: 'Mon Jan  1 00:00:00 1990', childPgid: stranger.pid });
    assert.equal(await stopWith(load, w).catch(() => false), false);
    await sleep(300);
    assert.equal(alive(stranger.pid), true, 'the reused pgid got no group signal');
  },

  'a lease that cannot be read is not proof: the read error surfaces and nothing is killed': async (load) => {
    const stranger = strangerProcess();
    const w = world(null);
    fs.mkdirSync(w.leaseFile);
    await assert.rejects(() => stopWith(load, w, { execId: 'ex.e1', pid: stranger.pid }));
    assert.equal(alive(stranger.pid), true, 'killing the publisher alone is never the answer');
  },

  'an absent lease is unproven and signals nothing': async (load) => {
    const stranger = strangerProcess();
    const w = world(null);
    assert.equal(await stopWith(load, w, { execId: 'ex.e1', pid: stranger.pid }), false);
    assert.equal(alive(stranger.pid), true);
  },

  'a group that gains a stranger after the original member leaves is not SIGKILLed: ownership is re-verified before every signal': async (load) => {
    const savedGrace = process.env.LANE_BROKER_TEST_CANCEL_GRACE_MS;
    process.env.LANE_BROKER_TEST_CANCEL_GRACE_MS = '300';
    const { killGroupOnly } = await load('cancel.js');
    const ready = path.join(makeTmpDir('guard-ready-'), 'ready');
    const stranger = spawn(process.execPath, ['-e', `process.on('SIGTERM', () => {}); require('fs').writeFileSync(${JSON.stringify(ready)}, 'x'); setInterval(() => {}, 1000)`], { detached: true, stdio: 'ignore' });
    stranger.unref();
    unrelated.push(stranger);
    try {
      for (const deadline = Date.now() + 60_000; !fs.existsSync(ready) && Date.now() < deadline;) await sleep(20);
      assert.ok(fs.existsSync(ready), 'the stranger installed its SIGTERM handler');
      let checks = 0;
      const ownedOnlyAtFirst = () => (checks += 1) === 1; // the original member vouched for the group when the TERM went out, and is gone by the time the KILL would
      assert.equal(await killGroupOnly(stranger.pid, Date.now() + 30_000, ownedOnlyAtFirst), false, 'a group that outlives its proof is unproven');
      assert.equal(alive(-stranger.pid), true, 'the stranger that joined the group was never signalled with a KILL');
      assert.equal(checks, 2, 'ownership was asked again before the KILL');
    } finally {
      if (savedGrace === undefined) delete process.env.LANE_BROKER_TEST_CANCEL_GRACE_MS; else process.env.LANE_BROKER_TEST_CANCEL_GRACE_MS = savedGrace;
    }
  },

  'a group that empties while its ownership is being checked is settled, not reported unproven': async (load) => {
    const { killGroupOnly } = await load('cancel.js');
    // the member is backgrounded by a shell that then exits, so it is reparented to init, which reaps it (our own child would stay a zombie while this thread blocks)
    const member = spawn('sh', ['-c', `${JSON.stringify(process.execPath)} -e 'setInterval(() => {}, 1000)' >/dev/null 2>&1 &`], { detached: true, stdio: 'ignore' });
    unrelated.push(member);
    await new Promise((resolve) => member.on('exit', resolve));
    for (const deadline = Date.now() + 60_000; !alive(-member.pid) && Date.now() < deadline;) await sleep(20);
    assert.ok(alive(-member.pid), 'the reparented member is running in the shell\'s group');
    const owns = () => {
      process.kill(-member.pid, 'SIGKILL');
      for (const deadline = Date.now() + 20_000; alive(-member.pid) && Date.now() < deadline;) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 20);
      return false;
    };
    assert.equal(await killGroupOnly(member.pid, Date.now() + 30_000, owns), true);
  },

  'an unmarked orphaned leader with no descendants is killed and proven through its recorded identity': async (load) => {
    const { readProcessTable } = await load('descendants.js');
    const leader = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { detached: true, stdio: 'ignore', env: { PATH: process.env.PATH } });
    leader.unref();
    unrelated.push(leader);
    for (const deadline = Date.now() + 60_000; !readProcessTable().some((row) => row.pid === leader.pid) && Date.now() < deadline;) await sleep(50);
    const token = readProcessTable().find((row) => row.pid === leader.pid)?.token;
    assert.ok(token, 'the leader is in the process table');
    const w = world({ supervisorPid: 2 ** 22 - 9, supervisorStart: 'Mon Jan  1 00:00:00 1990', childPgid: leader.pid, leader: { pid: leader.pid, token } });
    assert.equal(await stopWith(load, w), true);
    for (const deadline = Date.now() + 20_000; alive(leader.pid) && Date.now() < deadline;) await sleep(20); // a killed child stays a zombie until this process reaps it
    assert.equal(alive(leader.pid), false, 'the orphaned leader was killed');
  },

  'a lease whose supervisor hung before spawning (no childPgid) is stopped and proven once the supervisor is gone': async (load) => {
    const w = world({ supervisorPid: 2 ** 22 - 9, supervisorStart: 'Mon Jan  1 00:00:00 1990', childPgid: null });
    assert.equal(await stopWith(load, w), true);
    assert.equal(fs.existsSync(w.leaseFile), false, 'the lease, and so its capacity, was released');
  },
};

const CANARIES = [
  ['a lease whose supervisor hung before spawning (no childPgid) is stopped and proven once the supervisor is gone', 'if (!Number.isInteger(pgid) || pgid <= 1) return false;', ''],
  ['a group that empties while its ownership is being checked is settled, not reported unproven', 'if (!owns()) return !isGroupAlive(pgid);', 'if (!owns()) return false;'],
  ['a group that gains a stranger after the original member leaves is not SIGKILLed: ownership is re-verified before every signal', 'if (!owns()) return !isGroupAlive(pgid);', ''],
  ['an unmarked orphaned leader with no descendants is killed and proven through its recorded identity', [['(row.marked || recorded.has(row.pid) || isLeader(row))', '(row.marked || recorded.has(row.pid))'], ['  if (leaderStillOurs(lease)) return true;\n', '']]],
  ['a supervisor whose start time is unknown is never signalled and the stop is unproven', 'if (!isVerifiedProcess(pid, start)) return false;', ''],
  ['a process group that no live lease member proves is ours is not signalled, and the stop is unproven', [['groupLive && groupHasLeaseMember(lease)', 'groupLive'], ['if (!owns()) return !isGroupAlive(pgid);', '']]],
  ['a lease that cannot be read is not proof: the read error surfaces and nothing is killed', 'if (err.code === \'ENOENT\') return null;\n    throw err;', 'return null;'],
];
const FILE_OF = {
  'a lease whose supervisor hung before spawning (no childPgid) is stopped and proven once the supervisor is gone': 'lease.js',
  'a group that empties while its ownership is being checked is settled, not reported unproven': 'cancel.js',
  'a process group that no live lease member proves is ours is not signalled, and the stop is unproven': 'cancel.js',
  'a group that gains a stranger after the original member leaves is not SIGKILLed: ownership is re-verified before every signal': 'cancel.js',
  'an unmarked orphaned leader with no descendants is killed and proven through its recorded identity': 'descendants.js',
};

describe('agent forced stop: no signal and no proof without positive evidence', { timeout: 120_000 }, () => {
  for (const [name, guard] of Object.entries(GUARDS)) test(name, () => guard(realSrc));
  for (const [name, from, to] of CANARIES) {
    const mutation = Array.isArray(from) ? from : [from, to];
    test(`canary: with "${(Array.isArray(from) ? from[0][0] : from).slice(0, 40)}" removed, "${name}" fails on its own assertion`, async (t) => {
      const failure = await assertCanaryFails(`${FILE_OF[name] ? '' : 'agent/'}${FILE_OF[name] ?? 'guard-stop.js'}`, mutation, (load) => GUARDS[name](load));
      t.diagnostic(`failed as expected: ${failure.message.split('\n')[0]}`);
    });
  }

  test('the workload tree re-reads the supervisor\'s recorded descendants on every sample', async () => {
    const w = world({ supervisorPid: 1, supervisorStart: null, childPgid: 100 });
    const { WorkloadTree } = await realSrc('agent/run-guard.js');
    const row = (pid, ppid, token) => ({ pid, ppid, pgid: pid, token, marked: false, markedLeases: [] });
    const table = [row(100, 1, 't100'), row(200, 1, 't200')];
    const tree = new WorkloadTree({ root: w.state, readLeaseId: () => '5d8c54f7-3540-4c44-9fcf-cbee1c6c5cde' });
    assert.deepEqual(tree.pids(table), [100]);
    const lease = JSON.parse(fs.readFileSync(w.leaseFile, 'utf8'));
    fs.writeFileSync(w.leaseFile, JSON.stringify({ ...lease, descendants: [{ pid: 200, token: 't200' }] }));
    assert.deepEqual(tree.pids(table), [100, 200]);
  });

  test('canary: without the per-sample adopt, the later-recorded worker is missed', async () => {
    const w = world({ supervisorPid: 1, supervisorStart: null, childPgid: 100 });
    const load = await (await import('./helpers/mutant-module.js')).mutateSrcTree('agent/run-guard.js', ['else this.#tracker.adopt(lease.descendants);', '']);
    const { WorkloadTree } = await load('agent/run-guard.js');
    const row = (pid, ppid, token) => ({ pid, ppid, pgid: pid, token, marked: false, markedLeases: [] });
    const table = [row(100, 1, 't100'), row(200, 1, 't200')];
    const tree = new WorkloadTree({ root: w.state, readLeaseId: () => '5d8c54f7-3540-4c44-9fcf-cbee1c6c5cde' });
    tree.pids(table);
    const lease = JSON.parse(fs.readFileSync(w.leaseFile, 'utf8'));
    fs.writeFileSync(w.leaseFile, JSON.stringify({ ...lease, descendants: [{ pid: 200, token: 't200' }] }));
    assert.notDeepEqual(tree.pids(table), [100, 200]);
  });

  test('a tracker reports its unmarked leader\'s own identity for the lease', async () => {
    const { DescendantTracker } = await realSrc('descendants.js');
    const rows = [{ pid: 500, ppid: 1, pgid: 500, token: 'T500', marked: false }];
    const tracker = new DescendantTracker(500, { leaseId: 'x', readTable: () => rows });
    tracker.scan();
    assert.deepEqual(tracker.leader(), { pid: 500, token: 'T500' });
  });

  test('canary: without reporting the leader, an unmarked lone leader has no identity', async () => {
    const mutant = await (await import('./helpers/mutant-module.js')).mutateSrcTree('descendants.js', ['return this.rootPid != null && this.rootToken !== null ? { pid: this.rootPid, token: this.rootToken } : null;', 'return null;']);
    const { DescendantTracker } = await mutant('descendants.js');
    const tracker = new DescendantTracker(500, { leaseId: 'x', readTable: () => [{ pid: 500, ppid: 1, pgid: 500, token: 'T500', marked: false }] });
    tracker.scan();
    assert.notDeepEqual(tracker.leader(), { pid: 500, token: 'T500' });
  });
});
