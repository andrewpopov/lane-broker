import test from 'node:test';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { settleMemoryKill, withObservedMemory } from '../src/memory-kill.js';
import { infraEvidence } from '../src/cpu-limit.js';
import { isQualifyingRed } from '../src/result-cache.js';
import { relayedSettlement, WINDOW_FIELD, MEMORY_KILLED_REASON } from '../src/reasons.js';
import { freshEnv, writeCpuBusyFile, writeMemoryFile, writeGlobalConfig, writeRepoConfig, laneRun, laneSpawn, waitFor } from './helpers.js';
import { paths } from '../src/state.js';
import { buildExecHeader } from '../src/remote-client.js';
import { execRemote, makeHeader, reapSpawned, setupRunner } from './helpers/remote-exec-fixture.js';
import { realSrc, assertCanaryFails, mutateSrcTree } from './helpers/mutant-module.js';

/** PKG-715: a run that failed after the kernel killed one of its processes for memory settles as `memory-killed` with its peak. */

const MiB = 2 ** 20;
const tracker = ({ peak = 300 * MiB, kills = 1 } = {}) => ({ sample: () => peak, oomKills: () => kills });

function settle(result, { lease = {}, memoryPeak = tracker(), reservedBytes = 128 * MiB } = {}) {
  const lines = [];
  const settled = settleMemoryKill(result, { lease, memoryPeak, reservedBytes, write: (line) => lines.push(line) });
  return { settled, lines };
}

test('oom_kill 1 and exit 1 gives the reason, the peak and one line naming the peak and the reservation', () => {
  const { settled, lines } = settle({ id: 't', exit: 1, signal: null });
  assert.equal(settled.reason, MEMORY_KILLED_REASON);
  assert.equal(settled.memoryPeakBytes, 300 * MiB);
  assert.equal(settled.exit, 1, 'the exit code is kept');
  assert.equal(lines.length, 1);
  assert.match(lines[0], /peak 300 MiB/);
  assert.match(lines[0], /reserved 128 MiB/);
});

test('oom_kill 1 and a SIGKILL with no exit code gives the reason too', () => {
  const { settled, lines } = settle({ id: 't', exit: null, signal: 'SIGKILL' });
  assert.equal(settled.reason, MEMORY_KILLED_REASON);
  assert.equal(settled.exit, null);
  assert.equal(settled.signal, 'SIGKILL');
  assert.equal(lines.length, 1);
});

test('oom_kill 1 with exit 0 gives no reason and no line; exit 1 with oom_kill 0 or null gives none', () => {
  const pass = { id: 't', exit: 0, signal: null };
  const passed = settle(pass);
  assert.equal(passed.settled, pass);
  assert.equal(passed.lines.length, 0);
  for (const kills of [0, null]) {
    const failed = { id: 't', exit: 1, signal: null };
    const out = settle(failed, { memoryPeak: tracker({ kills }) });
    assert.equal(out.settled, failed, `oom_kill ${kills}`);
    assert.equal(out.lines.length, 0);
  }
  const noCount = settle({ id: 't', exit: 1, signal: null }, { memoryPeak: { sample: () => 100 } });
  assert.equal(noCount.settled.reason, undefined, 'a tracker without oomKills proves nothing');
});

test('a result that already has a reason, an error or a cancel is returned unchanged', () => {
  for (const result of [
    { id: 't', exit: 124, signal: null, reason: 'no-progress', noProgressTimeoutMs: 1000 },
    { id: 't', exit: 1, signal: null, reason: 'leader-exited-group-reaped' },
    { id: 't', exit: 1, signal: null, error: 'spawn ENOENT' },
    { id: 't', exit: 130, signal: null, cancelled: true },
  ]) {
    const { settled, lines } = settle(result);
    assert.equal(settled, result);
    assert.equal(lines.length, 0);
  }
});

test('with no cgroup peak the RSS peak is used; with neither there is no reason', () => {
  const rss = settle({ id: 't', exit: 1, signal: null }, { lease: { observedRssPeakBytes: 50 * MiB }, memoryPeak: tracker({ peak: null }) });
  assert.equal(rss.settled.reason, MEMORY_KILLED_REASON);
  assert.equal(rss.settled.memoryPeakBytes, 50 * MiB);
  const none = settle({ id: 't', exit: 1, signal: null }, { memoryPeak: tracker({ peak: null }) });
  assert.equal(none.settled.reason, undefined);
  assert.equal('memoryPeakBytes' in none.settled, false);
  assert.equal(none.lines.length, 0);
});

test('the cgroup peak is the higher of the lease and a last sample, and the reason agrees with it', () => {
  const lease = { observedRssPeakBytes: 10 * MiB, observedCgroupMemoryPeakBytes: 400 * MiB };
  const observed = withObservedMemory({ id: 't' }, { lease, memoryPeak: tracker({ peak: 300 * MiB }) });
  assert.equal(observed.observedRssPeakBytes, 10 * MiB);
  assert.equal(observed.observedCgroupMemoryPeakBytes, 400 * MiB);
  assert.equal(settle({ id: 't', exit: 1, signal: null }, { lease }).settled.memoryPeakBytes, 400 * MiB);
  assert.deepEqual(withObservedMemory({ id: 't' }, { lease: null, memoryPeak: tracker({ peak: null }) }), { id: 't' });
});

test('relayedSettlement forwards the reason and peak of a completed record, and nothing for a cancelled record or a peak that is not finite', () => {
  assert.deepEqual(relayedSettlement({ kind: 'completed', exit: 1, reason: MEMORY_KILLED_REASON, memoryPeakBytes: 123 }), { reason: MEMORY_KILLED_REASON, memoryPeakBytes: 123 });
  assert.deepEqual(relayedSettlement({ kind: 'cancelled', exit: 130, reason: MEMORY_KILLED_REASON, memoryPeakBytes: 123 }), {});
  for (const memoryPeakBytes of [undefined, null, 'lots', Infinity, NaN]) {
    assert.deepEqual(relayedSettlement({ kind: 'completed', exit: 1, reason: MEMORY_KILLED_REASON, memoryPeakBytes }), {}, String(memoryPeakBytes));
  }
  assert.deepEqual(relayedSettlement({ kind: 'completed', exit: 124, reason: 'run-limit', runLimitMs: 5 }), { reason: 'run-limit', runLimitMs: 5 }, 'other reasons keep their window');
});

test('memoryPeakBytes is not in WINDOW_FIELD, and memory-killed is not a window reason', () => {
  assert.equal(Object.values(WINDOW_FIELD).includes('memoryPeakBytes'), false);
  assert.equal(MEMORY_KILLED_REASON in WINDOW_FIELD, false);
});

test('a runner marks a memory kill infraError, so a submitter that drops the reason still does not refuse it as known red', () => {
  const evidence = infraEvidence({ startedAt: 1, exit: 1, signal: null, cpuScoped: true, reason: MEMORY_KILLED_REASON });
  assert.deepEqual(evidence, { infraError: true });
  const oldSubmitterRow = { contentKeyVerified: true, exit: 1, executor: 'remote', remoteKind: 'completed', remotePhase: 'command' };
  assert.equal(isQualifyingRed(oldSubmitterRow), true, 'the row would be a known red without the evidence');
  assert.equal(isQualifyingRed({ ...oldSubmitterRow, ...evidence }), false);
});

// PKG-719: a waiting `lane run` that ends as memory-killed runs once more with at least 1.5 x its peak, never a third time.
const MK = 'memory-kill.js';
const GiB = 2 ** 30;
const MINUTE = 60_000;
const killedAt = (peak, reserved, over = {}) => ({ exit: 1, signal: null, reason: MEMORY_KILLED_REASON, memoryPeakBytes: peak, ranOn: { memoryBytes: reserved }, ...over });

/**
 * `answers[k]` is the k-th run: its `exitCode`, its `result` file (none when absent), `ticket: false` for a run that made no ticket and `endsAt`,
 * the clock when it ends. A run past the answers passes, so a loop shows as a third call.
 */
async function retry(load, answers, { options = {}, limit = 64 * GiB, env = {} } = {}) {
  const { runWithMemoryRetry } = await load(MK);
  const calls = [];
  const lines = [];
  const results = new Map();
  let clock = 0;
  let limitCalls = 0;
  const run = async (opts) => {
    const refused = opts.onRunConfig?.({ resolved: {}, globalCfg: { rightSizeFromHistory: true } });
    if (refused) return refused;
    calls.push(opts);
    const answer = answers[calls.length - 1] ?? { exitCode: 0, result: { exit: 0, signal: null } };
    if (answer.ticket !== false) {
      const id = `t${calls.length}`;
      if (answer.result) results.set(id, answer.result);
      if ((await opts.onTicketCreated?.(id)) === false) return { exitCode: 130 };
    }
    if (answer.endsAt !== undefined) clock = answer.endsAt;
    return { exitCode: answer.exitCode };
  };
  const deps = { readResult: (id) => results.get(id) ?? null, retryLimit: () => { limitCalls += 1; return limit; }, write: (line) => lines.push(line), now: () => clock, env };
  const answer = await runWithMemoryRetry(run, options, deps);
  return { answer, calls, lines, limitCalls };
}

async function passAfterKillScenario(load) {
  const out = await retry(load, [{ exitCode: 1, result: killedAt(4 * GiB, 2 * GiB) }, { exitCode: 0, result: { exit: 0, signal: null } }]);
  assert.equal(out.calls.length, 2);
  assert.equal(out.calls[1].memoryOverride, 6 * GiB, '1.5 x the peak');
  assert.equal(out.answer.exitCode, 0);
  assert.match(out.lines[0], /t1 was killed for lack of memory \(peak 4096 MiB\); running it once more with 6144 MiB/);
  assert.match(out.lines[1], /second run t2 passed/);
}

test('PKG-719: killed, then a pass: two runs, the second with 1.5 x the peak, exit 0', () => passAfterKillScenario(realSrc));
test('canary: the first reservation again fails the killed-then-pass test', () => assertCanaryFails(MK, ['Math.ceil(MEMORY_RETRY_FACTOR * peak)', '0'], passAfterKillScenario));

async function keepsReservationScenario(load) {
  const above = await retry(load, [{ exitCode: 1, result: killedAt(GiB, 4 * GiB) }, { exitCode: 0, result: { exit: 0 } }]);
  assert.equal(above.calls[1].memoryOverride, 4 * GiB + 1, 'a reservation above 1.5 x the peak is kept, one byte over');
  const equal = await retry(load, [{ exitCode: 1, result: killedAt(2 * GiB, 3 * GiB) }, { exitCode: 0, result: { exit: 0 } }]);
  assert.equal(equal.calls[1].memoryOverride, 3 * GiB + 1, "never the lane's own figure, which a runner may learn down");
}

test('PKG-719: a reservation above 1.5 x the peak is kept, and the retry is never exactly the first reservation', () => keepsReservationScenario(realSrc));
test('canary: 1.5 x the peak alone fails the reservation test', () => assertCanaryFails(MK, [', killed.ranOn.memoryBytes + 1, charged + 1)', ')'], keepsReservationScenario));
test('canary: the first reservation without the extra byte fails the reservation test', () => assertCanaryFails(MK, ['killed.ranOn.memoryBytes + 1', 'killed.ranOn.memoryBytes'], keepsReservationScenario));

test('PKG-719: killed twice: two runs, the second answer, and a line that says killed again', async () => {
  const out = await retry(realSrc, [{ exitCode: 1, result: killedAt(GiB, GiB) }, { exitCode: 1, result: killedAt(2 * GiB, 2 * GiB) }]);
  assert.equal(out.calls.length, 2, 'there is no third run');
  assert.equal(out.answer.exitCode, 1);
  assert.match(out.lines.at(-1), /second run t2 was killed for lack of memory again/);
});

test('PKG-719: killed, then a plain failure with the same exit code: the line does not say memory', async () => {
  const out = await retry(realSrc, [{ exitCode: 1, result: killedAt(GiB, GiB) }, { exitCode: 1, result: { exit: 1, signal: null } }]);
  assert.equal(out.calls.length, 2);
  assert.equal(out.answer.exitCode, 1);
  assert.match(out.lines.at(-1), /second run t2 failed \(exit 1\), not for lack of memory/);
  assert.doesNotMatch(out.lines.at(-1), /again/);
});

async function ownCallScenario(load) {
  const own = async () => true;
  const out = await retry(load, [{ exitCode: 1, result: killedAt(GiB, GiB) }, { exitCode: 0, result: { exit: 0 } }], { options: { onTicketCreated: own, noReuse: false } });
  assert.equal(out.calls[1].noReuse, true);
  assert.notEqual(out.calls[1].onTicketCreated, out.calls[0].onTicketCreated, 'the second run has its own callback');
  assert.notEqual(out.calls[1].onTicketCreated, own);
}

test('PKG-719: the second call has noReuse and its own onTicketCreated', () => ownCallScenario(realSrc));
test('canary: dropping noReuse fails the second-call test', () => assertCanaryFails(MK, ['noReuse: true, ', ''], ownCallScenario));

async function secondUnfinishedScenario(load) {
  const waiting = await retry(load, [{ exitCode: 1, result: killedAt(GiB, GiB) }, { exitCode: 75 }]);
  assert.equal(waiting.answer.exitCode, 75, 'a retry that may still be queued or running answers 75, as any timed-out run does');
  assert.match(waiting.lines.at(-1), /second run t2 has no result \(exit 75\); the first run t1 was killed for lack of memory \(exit 1\)/);
  const cancelled = await retry(load, [{ exitCode: 1, result: killedAt(GiB, GiB) }, { exitCode: 130 }]);
  assert.equal(cancelled.answer.exitCode, 130, 'a retry cancelled while queued answers 130');
}

test('PKG-719: a second run that ends 75 or 130 without a result answers with its own exit and names the first failure', () => secondUnfinishedScenario(realSrc));
test('canary: answering with the first failure fails the unfinished-retry test', () => assertCanaryFails(MK, ['  return second;\n}', '  return settled ? second : first;\n}'], secondUnfinishedScenario));

async function timeoutScenario(load) {
  const killed = { exitCode: 1, result: killedAt(GiB, GiB) };
  const left = await retry(load, [{ ...killed, endsAt: 29 * MINUTE }, { exitCode: 0, result: { exit: 0 } }], { options: { timeoutMs: 30 * MINUTE } });
  assert.equal(left.calls[1].timeoutMs, MINUTE, 'the second run gets what is left');
  const spent = await retry(load, [{ ...killed, endsAt: 30 * MINUTE }], { options: { timeoutMs: 30 * MINUTE } });
  assert.equal(spent.calls.length, 1, 'no second run once the clock ran out');
  assert.equal(spent.answer.exitCode, 1);
  assert.match(spent.lines.at(-1), /no second run of t1: the --timeout ran out/);
  const none = await retry(load, [{ ...killed, endsAt: 600 * MINUTE }, { exitCode: 0, result: { exit: 0 } }], { options: { timeoutMs: 0 } });
  assert.equal(none.calls.length, 2);
  assert.equal(none.calls[1].timeoutMs, undefined, '0 stays without limit');
}

test('PKG-719: --timeout covers both runs: 1 min left gives 1 min, none left gives no retry, 0 stays without limit', () => timeoutScenario(realSrc));
test('canary: passing the timeout unchanged fails the timeout test', () => assertCanaryFails(MK, ['timeoutMs: wait.timeoutMs, ', ''], timeoutScenario));

test('only the retry receives the absolute timeout deadline', async () => {
  const out = await retry(realSrc, [{ exitCode: 1, result: killedAt(GiB, GiB), endsAt: MINUTE }], { options: { timeoutMs: 2 * MINUTE } });
  assert.equal(out.calls[0].timeoutMs, 2 * MINUTE);
  assert.equal(out.calls[0].retryDeadlineAt, undefined);
  assert.equal(out.calls[1].retryDeadlineAt, 2 * MINUTE);
});

async function notKilledScenario(load) {
  const cases = {
    'a plain failure': { exitCode: 1, result: { exit: 1, signal: null } },
    'exit 137 with no reason': { exitCode: 137, result: { exit: 137, signal: null, memoryPeakBytes: GiB, ranOn: { memoryBytes: GiB } } },
    'no ticket': { exitCode: 1, ticket: false },
    'no result file': { exitCode: 1 },
    'no reservation': { exitCode: 1, result: killedAt(GiB, null) },
    'no peak': { exitCode: 1, result: killedAt(undefined, GiB) },
  };
  for (const [name, answer] of Object.entries(cases)) {
    const out = await retry(load, [answer]);
    assert.equal(out.calls.length, 1, `${name}: one run`);
    assert.equal(out.answer.exitCode, answer.exitCode, name);
    assert.equal(out.limitCalls, 0, `${name}: the limit is read only after a kill`);
  }
}

test('PKG-719: a plain failure, exit 137 alone, no ticket, no result, no reservation or no peak: one run each', () => notKilledScenario(realSrc));
test('canary: retrying any failure fails the not-killed test', () => assertCanaryFails(MK, ['killed?.reason !== MEMORY_KILLED_REASON || ', ''], notKilledScenario));
test('canary: retrying without a reservation fails the not-killed test', () => assertCanaryFails(MK, [' || !Number.isFinite(killed.ranOn?.memoryBytes)', ''], notKilledScenario));

const NOT_COVERED = {
  '--detach': [{ detach: true }, {}, 'options.detach || '],
  '--id': [{ ticketId: 'x' }, {}, ' || options.ticketId !== undefined'],
  '--dispatch-key': [{ dispatchKey: 'k' }, {}, ' || options.dispatchKey !== undefined'],
  '--memory': [{ memoryOverride: GiB }, {}, 'options.memoryOverride === undefined && '],
  '--exclusive': [{ exclusive: true }, {}, ' && !options.exclusive'],
  'a nested run': [{}, { LANE_BROKER_LEASE: 'outer' }, ' && !env.LANE_BROKER_LEASE'],
};

async function notCoveredScenario(load, only = null) {
  for (const [name, [options, env]] of Object.entries(NOT_COVERED)) {
    if (only !== null && name !== only) continue;
    const out = await retry(load, [{ exitCode: 1, result: killedAt(GiB, GiB) }], { options, env });
    assert.equal(out.calls.length, 1, `${name}: one run`);
    assert.equal(out.answer.exitCode, 1);
  }
  if (only !== null && only !== 'retryLimit null') return;
  const off = await retry(load, [{ exitCode: 1, result: killedAt(GiB, GiB) }], { limit: null });
  assert.equal(off.calls.length, 1, 'retryLimit() null: one run');
  assert.deepEqual(off.lines, [], 'and no line');
}

test('PKG-719: --detach, --id, --dispatch-key, --memory, --exclusive, a nested run and retryLimit() null: one run each', () => notCoveredScenario(realSrc));
for (const [name, [, , removed]] of Object.entries(NOT_COVERED)) {
  test(`canary: dropping the ${name} condition fails the not-covered test`, () => assertCanaryFails(MK, [removed, ''], (load) => notCoveredScenario(load, name)));
}
test('canary: dropping the retryLimit null check fails the not-covered test', () => assertCanaryFails(MK, ['      if (limit === null) return first;\n', ''], (load) => notCoveredScenario(load, 'retryLimit null')));

async function overLimitScenario(load) {
  const out = await retry(load, [{ exitCode: 1, result: killedAt(4 * GiB, 2 * GiB) }], { limit: 5 * GiB });
  assert.equal(out.calls.length, 1, 'no retry above the budget');
  assert.equal(out.answer.exitCode, 1);
  assert.equal(out.lines.length, 1);
  assert.match(out.lines[0], /would need 6144 MiB .*above this machine's memory budget of 5120 MiB/);
}

test('PKG-719: 1.5 x the peak above this machine\'s memory budget: one run and a line with both figures', () => overLimitScenario(realSrc));
test('canary: retrying above the budget fails the over-limit test', () => assertCanaryFails(MK, ['if (next > limit) {', 'if (false) {'], overLimitScenario));

// The real command: a tree whose settleMemoryKill marks every failed run as killed at a fixed peak, so `lane run` itself must start the second run.
const FAKE_KILL = ['if (!((memoryPeak?.oomKills?.() ?? 0) > 0)) return result;\n  const memoryPeakBytes = observed.observedCgroupMemoryPeakBytes ?? observed.observedRssPeakBytes;', 'const memoryPeakBytes = 64 * 2 ** 20;'];

async function realRuns(load, { lane = { weight: 1 }, global = {}, args = [], command = () => 'exit 1' } = {}) {
  const { base, home, env } = freshEnv();
  writeGlobalConfig(home, { version: 1, capacity: 4, loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100, ...global });
  const repoDir = path.join(base, 'repo');
  writeRepoConfig(repoDir, { version: 1, lanes: { default: lane } });
  const file = path.join(base, 'runs.txt');
  const res = await laneRun(['run', '--repo', 'r', '--lane', 'default', ...args, '--', 'sh', '-c', `echo run >> "${file}"; ${command(repoDir)}`], { env, cwd: repoDir, bin: load.laneBin });
  const runs = fs.existsSync(file) ? fs.readFileSync(file, 'utf8').split('\n').filter(Boolean).length : 0;
  return { res, runs };
}

test('lane run submits the first run but submits no retry after its setup consumes the timeout', async () => {
  const load = await mutateSrcTree(MK, [
    FAKE_KILL,
    ['  const second = await run(', '  const realNow = Date.now;\n  Date.now = () => realNow() + 120_000;\n  const second = await run('],
  ]);
  const { res, runs } = await realRuns(load, { args: ['--timeout', '60s'] });
  assert.equal(runs, 1, res.stderr);
  assert.equal(res.code, 75, res.stderr);
  assert.match(res.stderr, /the second run \(no ticket\) has no result/);
});

test('PKG-719: the real lane run starts the second run; an exclusive, rightSize false, rightSizeFromHistory false and a sim lane run once', async () => {
  const load = await mutateSrcTree(MK, FAKE_KILL);
  const retried = await realRuns(load);
  assert.equal(retried.runs, 2, `the command ran twice: ${retried.res.stderr}`);
  assert.equal(retried.res.code, 1);
  assert.match(retried.res.stderr, /killed for lack of memory again/);
  const once = {
    'an exclusive lane': { lane: { weight: 1, exclusive: true, exclusivePurpose: 'upgrade', exclusiveDeadlineMs: 60_000 } },
    'rightSize: false': { lane: { weight: 1, rightSize: false } },
    'rightSizeFromHistory: false': { global: { rightSizeFromHistory: false } },
    'a sim lane': { lane: { weight: 1, class: 'sim' } },
  };
  for (const [name, setup] of Object.entries(once)) {
    const out = await realRuns(load, setup);
    assert.equal(out.runs, 1, `${name}: the command ran once: ${out.res.stderr}`);
    assert.equal(out.res.code, 1, `${name}: ${out.res.stderr}`);
  }
});


function seedMemoryHistory(ctx, repo, peak) {
  const row = { repo, lane: 'default', executor: 'local', exit: 0, signal: null,
    startedAt: Date.now() - 120_000, endedAt: Date.now() - 60_000, runMs: 60_000,
    observedCpu: { peak: 1, mean: 0.5, samples: 10 }, observedCgroupMemoryPeakBytes: peak };
  fs.writeFileSync(paths(ctx.state).history, `${JSON.stringify(row)}\n`.repeat(5));
  return { ...ctx.env, LANE_BROKER_CPU_BUSY_FILE: writeCpuBusyFile(ctx.base, 0, 10),
    LANE_BROKER_MEMORY_FILE: writeMemoryFile(ctx.base, 0, 0, 0, 8 * GiB, 8 * GiB) };
}

const active = { version: 1, capacity: 8, schedulerMode: 'active', memoryReserveBytes: 0, admissionCooldownMs: 0,
  loadClose: 1000, loadOpen: 900, loadOpenSamples: 1, sampleMs: 100 };

test('memory retry exceeds the first lease’s learned charge', async () => {
  const load = await mutateSrcTree(MK, FAKE_KILL);
  const ctx = freshEnv();
  writeGlobalConfig(ctx.home, active);
  const env = seedMemoryHistory(ctx, 'r', GiB);
  const cwd = path.join(ctx.base, 'repo');
  writeRepoConfig(cwd, { version: 1, lanes: { default: { weight: 1, cpuCores: 1, memoryBytes: 512 * MiB } } });
  const out = await laneRun(['run', '--repo', 'r', '--timeout', '30s', '--', 'sh', '-c',
    `tr -d '\\n' < "${paths(ctx.state).leases}/$LANE_BROKER_LEASE.json"; echo; exit 1`], { env, cwd, bin: load.laneBin });
  assert.equal(out.code, 1, out.stderr);
  const leases = out.stdout.trim().split('\n').map((line) => JSON.parse(line));
  assert.equal(leases.length, 2, out.stderr);
  assert.ok(leases[0].learnedMemoryBytes > leases[0].resources.memoryBytes, 'first lease learned up');
  assert.ok(leases[1].resources.memoryBytes > leases[0].learnedMemoryBytes, out.stderr);
});

test('a caller signal during local-finalize prevents a memory retry', async () => {
  const load = await mutateSrcTree(MK, FAKE_KILL);
  for (const signal of ['SIGINT', 'SIGTERM']) {
    const { base, home, env } = freshEnv();
    writeGlobalConfig(home, { ...active, schedulerMode: 'shadow' });
    const ready = path.join(base, 'ready');
    const go = path.join(base, 'go');
    const runs = path.join(base, 'runs');
    const child = laneSpawn(['run', '--repo', 'r', '--', 'sh', '-c', `echo run >> "${runs}"; exit 137`], {
      bin: load.laneBin, cwd: base, env: { ...env, LANE_BROKER_TEST_HOLD_AT: 'local-finalize',
        LANE_BROKER_TEST_HOLD_READY: ready, LANE_BROKER_TEST_HOLD_GO: go },
    });
    const closed = once(child, 'close');
    child.stdout.resume();
    child.stderr.resume();
    try {
      await waitFor(() => fs.existsSync(ready) || child.exitCode !== null);
      assert.ok(fs.existsSync(ready), 'the first supervisor reached local-finalize');
      child.kill(signal);
      await delay(200);
    } finally {
      fs.writeFileSync(go, 'go');
    }
    assert.equal((await closed)[0], 137);
    assert.equal(fs.readFileSync(runs, 'utf8'), 'run\n', signal);
  }
});

test('a runner with smaller passing history keeps the retry reservation', async (t) => {
  t.after(reapSpawned);
  const ctx = setupRunner({}, active);
  const repoKey = 'exec-test-repo';
  const env = seedMemoryHistory(ctx, repoKey, 512 * MiB);
  const memoryBytes = 2 * GiB; // The runner's built-in default lane declares weight 2.
  const leaseFile = path.join(ctx.base, 'lease.json');
  const command = `const fs = require('node:fs'); fs.copyFileSync(
    ${JSON.stringify(paths(ctx.state).leases)} + '/' + process.env.LANE_BROKER_LEASE + '.json',
    ${JSON.stringify(leaseFile)});`;
  const run = async (memoryRetry) => {
    const header = buildExecHeader({ ...makeHeader(command, { repoKey }), runner: { name: 'runner' },
      cpuCores: 1, memoryBytes, memoryRetry });
    const result = await execRemote(ctx, header, { env }).closed;
    assert.equal(result.code, 0, result.stderr);
    return JSON.parse(fs.readFileSync(leaseFile, 'utf8'));
  };
  const normal = await run(false);
  assert.ok(normal.learnedMemoryBytes < memoryBytes, 'the runner learned a lower reservation');
  const peak = Math.floor(memoryBytes / 1.5);
  const out = await retry(realSrc, [{ exitCode: 1, result: killedAt(peak, GiB) }]);
  assert.equal(out.calls[1].memoryOverride, memoryBytes);
  const retryLease = await run(out.calls[1].memoryRetry);
  assert.equal(retryLease.learnedMemoryBytes ?? retryLease.resources.memoryBytes, memoryBytes);
});

test('enabling retry in the lane config during execution leaves the first kill as the answer', async () => {
  const load = await mutateSrcTree(MK, FAKE_KILL);
  const eligibleConfig = JSON.stringify({ version: 1, lanes: { default: { weight: 1 } } });
  for (const lane of [{ weight: 1, rightSize: false }, { weight: 1, class: 'sim' }]) {
    const { res, runs } = await realRuns(load, {
      lane,
      command: (cwd) => `printf '%s\\n' '${eligibleConfig}' > "${path.join(cwd, '.lane-broker.json')}"; exit 137`,
    });
    assert.equal(res.code, 137, res.stderr);
    assert.equal(runs, 1, res.stderr);
  }
});

async function changeConfigAtResolution(attempt) {
  const load = await mutateSrcTree(MK, FAKE_KILL);
  const runFile = new URL(load.url('run.js'));
  const resolve = '    resolved = resolveTicketConfig({ cwd, repo, lane, configRoot, repoIdentityOverride });';
  const source = fs.readFileSync(runFile, 'utf8');
  assert.equal(source.split(resolve).length, 2);
  const excluded = JSON.stringify({ version: 1, lanes: { default: { weight: 1, rightSize: false } } });
  fs.writeFileSync(runFile, source.replace(resolve, () => `    if (${attempt === 'first' ? '!memoryRetry' : 'memoryRetry'}) {
      fs.writeFileSync(path.join(cwd, '.lane-broker.json'), ${JSON.stringify(excluded)});
    }
${resolve}`));
  return load;
}

test('retry eligibility follows the first ticket config when it changes at resolution', async () => {
  const load = await changeConfigAtResolution('first');
  const eligible = JSON.stringify({ version: 1, lanes: { default: { weight: 1 } } });
  const { res, runs } = await realRuns(load, {
    command: (cwd) => `printf '%s\\n' '${eligible}' > "${path.join(cwd, '.lane-broker.json')}"; exit 137`,
  });
  assert.equal(res.code, 137, res.stderr);
  assert.equal(runs, 1, res.stderr);
  assert.doesNotMatch(res.stderr, /running it once more/);
});

test('a config opt-out at retry resolution leaves the first kill as the answer', async () => {
  const load = await changeConfigAtResolution('retry');
  const { res, runs } = await realRuns(load, { command: () => 'exit 137' });
  assert.equal(res.code, 137, res.stderr);
  assert.equal(runs, 1, res.stderr);
  assert.doesNotMatch(res.stderr, /running it once more/);
});

test('broken config after a memory kill preserves exit 137', async () => {
  const load = await mutateSrcTree(MK, FAKE_KILL);
  const { res, runs } = await realRuns(load, {
    command: (cwd) => `echo broken > "${path.join(cwd, '.lane-broker.json')}"; exit 137`,
  });
  assert.equal(res.code, 137, res.stderr);
  assert.equal(runs, 1);
  assert.match(res.stderr, /skipping memory retry/);
});

test('a memory-killed JSON run emits one object on stdout', async () => {
  const load = await mutateSrcTree(MK, FAKE_KILL);
  const { res, runs } = await realRuns(load, { args: ['--json'], command: () => `echo '{"ok":false}'; exit 1` });
  assert.equal(res.code, 1, res.stderr);
  assert.equal(runs, 1);
  assert.deepEqual(JSON.parse(res.stdout), { ok: false });
});
