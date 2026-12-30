import test from 'node:test';
import assert from 'node:assert/strict';
import { waitFor, scaledMs } from './helpers.js';
import { assertCanaryFails, mutateSrcTree, proofMs, realSrc } from './helpers/mutant-module.js';

/** PKG-778: only the wait that proves a break-it test is shortened; every other wait keeps its full limit. */

// An exact-once text of a real module, replaced by itself: a loader for a mutated tree whose code is unchanged.
const FILE = 'agent/execution.js';
const SAME = ['if (started !== true) this.#releasing(record);', 'if (started !== true) this.#releasing(record);'];

test('proofMs keeps the full limit for the real tree', () => {
  assert.equal(proofMs(realSrc, 60_000), 60_000);
});

test('proofMs caps a mutated tree\'s limit at 5 s', async () => {
  const mutant = await mutateSrcTree(FILE, SAME);
  assert.notEqual(mutant, realSrc);
  assert.equal(proofMs(mutant, 60_000), 5_000);
});

test('proofMs never lengthens a mutated tree\'s limit that is already under 5 s', async () => {
  const mutant = await mutateSrcTree(FILE, SAME);
  assert.equal(proofMs(mutant, 3_000), 3_000);
});

test('a wait without proofMs inside a canary keeps its full limit: a condition that comes true after 6 s is still seen', async () => {
  let waited = false;
  await assertCanaryFails(FILE, SAME, async () => {
    const readyAt = Date.now() + scaledMs(6_000);
    await waitFor(() => Date.now() >= readyAt, { timeoutMs: 30_000, intervalMs: 50 });
    waited = true;
    assert.fail('the scenario reached its own assertion');
  });
  assert.equal(waited, true, 'the wait gave up before its condition came true');
});
