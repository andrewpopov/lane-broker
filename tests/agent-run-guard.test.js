import assert from 'node:assert/strict';
import test from 'node:test';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';
import { sleep } from './helpers.js';

const SILENCE_MS = 50;

async function silenceCountsFromTheCommand(load) {
  const { RunGuard } = await load('agent/run-guard.js');
  const tree = { started: false, commandStarted() { return this.started; }, pids: () => null };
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
  await assertCanaryFails('agent/run-guard.js', ['if (!this.tree.commandStarted()) return null;', ''], silenceCountsFromTheCommand, null, /not silent/);
});
