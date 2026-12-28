import assert from 'node:assert/strict';
import test from 'node:test';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';
import { sleep } from './helpers.js';
import { RunGuard, deadlineBackstopMs } from '../src/agent/run-guard.js';

const SILENCE_MS = 50;

async function silenceCountsFromTheCommand(load) {
  const { RunGuard } = await load('agent/run-guard.js');
  const tree = { started: false, admission() { return { spawned: this.started, admittedAt: null }; }, pids: () => null };
  const guard = new RunGuard({ startedAt: Date.now(), now: Date.now, logFile: '/nonexistent/log', maxRunMs: 3_600_000, noProgressTimeoutMs: 0, silenceTimeoutMs: SILENCE_MS, tree });
  assert.equal(guard.check(null, null), null, 'first guard tick, before the command is spawned');
  await sleep(2 * SILENCE_MS);
  assert.equal(guard.check(null, null), null, 'a command that has not been spawned yet is not silent');
  tree.started = true;
  guard.check(null, null);
  await sleep(2 * SILENCE_MS);
  assert.equal(guard.check(null, null)?.reason, 'silence', 'once spawned, a command that writes nothing is killed at its window');
}

test('the silence window counts from the command being spawned, not from the guard first looking at the lane', () => silenceCountsFromTheCommand(realSrc));

test('canary: with the command-started gate removed, the silence window scenario fails', async () => {
  await assertCanaryFails('agent/run-guard.js', ['if (!admission?.spawned) return this.#spawnDeadlineKill(admission);', ''], silenceCountsFromTheCommand, null, /not silent/);
});

const SPAWN_DEADLINE_MS = 300_000;
const ADMITTED_AT = 1_000_000;

async function spawnDeadlineScenario(load) {
  const { RunGuard } = await load('agent/run-guard.js');
  const guardAt = (clock, tree) => new RunGuard({ startedAt: ADMITTED_AT, now: () => clock.at, logFile: '/nonexistent/log', maxRunMs: 3_600_000, noProgressTimeoutMs: 0, silenceTimeoutMs: 0, spawnDeadlineMs: SPAWN_DEADLINE_MS, tree });
  const unspawned = { admission: () => ({ spawned: false, admittedAt: ADMITTED_AT }), pids: () => null };

  const clock = { at: ADMITTED_AT + SPAWN_DEADLINE_MS - 1 };
  const guard = guardAt(clock, unspawned);
  assert.equal(guard.check(null, null), null, 'inside the spawn deadline is not killed');
  clock.at = ADMITTED_AT + SPAWN_DEADLINE_MS;
  const kill = guard.check(null, null);
  assert.deepEqual([kill?.reason, kill?.spawnDeadlineMs], ['spawn-deadline', SPAWN_DEADLINE_MS], 'admitted but never spawned past the deadline is killed as spawn-deadline');

  const spawned = { admission: () => ({ spawned: true, admittedAt: ADMITTED_AT }), pids: () => null };
  const late = { at: ADMITTED_AT + 10 * SPAWN_DEADLINE_MS };
  assert.equal(guardAt(late, spawned).check(null, null), null, 'a spawned command is never killed by the spawn deadline');
}

test('a lease admitted but never spawned is killed at the spawn deadline, and a spawned one never is', () => spawnDeadlineScenario(realSrc));

test('canary: with the childPgid gate removed, a spawned command is spawn-deadline killed', async () => {
  await assertCanaryFails('agent/run-guard.js', ['if (!admission?.spawned) return this.#spawnDeadlineKill(admission);', 'if (this.#spawnDeadlineKill(admission)) return this.#spawnDeadlineKill(admission);\n      if (!admission?.spawned) return null;'], spawnDeadlineScenario, null, /never killed by the spawn deadline/);
});

test('canary: with the deadline compare removed, a lease inside the deadline is killed', async () => {
  await assertCanaryFails('agent/run-guard.js', ['this.now() - admittedAt < this.spawnDeadlineMs', 'false'], spawnDeadlineScenario, null, /inside the spawn deadline/);
});

async function oneLeaseReadPerTick(load) {
  const { RunGuard } = await load('agent/run-guard.js');
  let reads = 0;
  const tree = { admission: () => { reads += 1; return { spawned: false, admittedAt: ADMITTED_AT }; }, pids: () => null };
  const guard = new RunGuard({ startedAt: ADMITTED_AT, now: () => ADMITTED_AT + 2 * SPAWN_DEADLINE_MS, logFile: '/nonexistent/log', maxRunMs: 3_600_000, noProgressTimeoutMs: 0, silenceTimeoutMs: 0, spawnDeadlineMs: SPAWN_DEADLINE_MS, tree });
  assert.equal(guard.check(null, null)?.reason, 'spawn-deadline');
  assert.equal(reads, 1, 'one lease read per guard tick, so the spawned and admitted facts come from the same snapshot');
}

test('the guard decides from one lease read per tick', () => oneLeaseReadPerTick(realSrc));

test('canary: with a second lease read for the deadline, the one-read-per-tick scenario fails', async () => {
  await assertCanaryFails('agent/run-guard.js', ['return this.#spawnDeadlineKill(admission);', 'return this.#spawnDeadlineKill(this.tree.admission());'], oneLeaseReadPerTick, null, /one lease read per guard tick/);
});

async function provenSpawnDeadlineReleases(load) {
  const { mayStillRun } = await load('agent/execution.js');
  const { guardKillSettlement } = await load('agent/run-guard.js');
  const proven = guardKillSettlement({ reason: 'spawn-deadline', spawnDeadlineMs: SPAWN_DEADLINE_MS });
  assert.equal(mayStillRun(proven), false, 'a proven spawn-deadline stop is DONE, not KILLING: its key and capacity are released');
  assert.equal(mayStillRun({ kind: 'unfinished', reason: 'publisher-gone' }), true, 'an unproven unfinished result still waits in KILLING');
  assert.equal(mayStillRun({ kind: 'unfinished', reason: 'spawn-deadline' }), true, 'a spawn-deadline result without its stop proof still waits in KILLING');
}

test('a proven spawn-deadline result is acknowledged DONE, an unproven unfinished one still KILLING', () => provenSpawnDeadlineReleases(realSrc));

test('canary: with the stopProven check dropped from the unfinished clause, the proven spawn-deadline result waits in KILLING', async () => {
  await assertCanaryFails('agent/execution.js', ['result.stopProven !== true && !result.shutdownProof', '!result.shutdownProof'], provenSpawnDeadlineReleases, null, /DONE, not KILLING/);
});

test('cancelConfirmedOf: a never-started cancel confirms, a started unproven one and a rejected result with a pending cancel do not (BRAIN-1951)', async () => {
  const { cancelConfirmedOf } = await import('../src/agent/execution.js');
  const { buildResult } = await import('../src/remote-runner.js');
  assert.equal(cancelConfirmedOf({ kind: 'cancelled', neverStarted: true }), true);
  assert.equal(cancelConfirmedOf({ kind: 'cancelled', stopProven: true }), true);
  assert.equal(cancelConfirmedOf({ kind: 'cancelled', neverStarted: true }, { reason: 'run-limit' }), false, 'a guard-requested cancel of a queued run stays unproven so its run-limit reason survives');
  assert.equal(cancelConfirmedOf({ kind: 'cancelled', stopProven: true }, { reason: 'run-limit' }), true, 'stopProven keeps its meaning');
  assert.equal(cancelConfirmedOf({ kind: 'cancelled' }), false, 'a started cancel without proof stays unproven');
  assert.equal(cancelConfirmedOf({ kind: 'rejected', neverStarted: true, reason: 'cache-miss' }), false, 'a rejection is not a confirmed cancel');
  assert.equal(cancelConfirmedOf({ kind: 'refused', neverStarted: true }), false);
  const header = { ticketId: 't', generation: 1, protocol: 2, manifest: { manifestHash: 'h' } };
  assert.equal(buildResult(header, '/nonexistent-ticket-dir', { kind: 'cancelled', neverStarted: true }).stopProven, undefined, 'a never-started cancel must not read as stopProven, or a guard kill of a queued run turns into a completed 124');
});

test('the deadline backstop is the run deadline (header, else this host\'s) plus 10 minutes, and only when enforced', () => {
  const enforced = { deadlineEnforcement: 'enforce', deadlineMs: 3_600_000 };
  assert.equal(deadlineBackstopMs({ deadlineMs: 7_200_000 }, enforced), 7_800_000);
  assert.equal(deadlineBackstopMs({}, enforced), 4_200_000);
  assert.equal(deadlineBackstopMs({ deadlineMs: 7_200_000 }, { ...enforced, deadlineEnforcement: 'audit' }), Infinity);
});

test('the backstop counts from the command\'s admission, not from the queue wait, and maxRunMs still bounds it', () => {
  const clock = { at: 5_000_000 };
  const guardWith = (maxRunMs) => new RunGuard({ startedAt: 0, now: () => clock.at, logFile: '/nonexistent/log', maxRunMs, noProgressTimeoutMs: 0, silenceTimeoutMs: 0, backstopMs: 4_200_000, tree: { admission: () => ({ spawned: true, admittedAt: 5_000_000 }) } });
  const guard = guardWith(21_600_000);
  assert.equal(guard.check(null, null), null);
  clock.at += 4_200_000;
  const kill = guard.check(null, null);
  assert.deepEqual([kill.reason, kill.runLimitMs], ['run-limit', 4_200_000]);
  clock.at = 5_000_000;
  assert.equal(guardWith(1_000_000).check(null, null).runLimitMs, 1_000_000);
});
