// @requires pg
import test from 'node:test';
import assert from 'node:assert/strict';
import { waitFor, scaledMs } from './helpers.js';
import { assertCanaryFails, assertCanaryFailsAt, mutateSrcTree, namedStopProblem, proofMs, realSrc } from './helpers/mutant-module.js';
import { RunnerWorld, happens } from './agent-run-harness.js';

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

/** PKG-777: a named stop, `proofMs(load, ms, at)` with a canary entry's `{ stopsAt }`, is short for that canary alone and must be where it fails. */

const NAMED = 'the named wait';
const OTHER = 'another wait';
const fastFail = (what) => happens(what, () => false, 1);

test('a named stop shortens only the wait with that text; another wait in the same scenario still sees a condition that comes true after 6 s', async () => {
  let waited = false;
  await assertCanaryFailsAt(FILE, SAME, async (load) => {
    const otherMs = proofMs(load, 30_000, OTHER);
    assert.equal(otherMs, 30_000, 'a wait named for no canary keeps its full limit');
    const readyAt = Date.now() + scaledMs(6_000);
    await waitFor(() => Date.now() >= readyAt, { timeoutMs: otherMs, intervalMs: 50 });
    waited = true;
    assert.equal(proofMs(load, 60_000, NAMED), 5_000, 'the named stop is short for its own canary');
    await fastFail(NAMED);
  }, { stopsAt: NAMED });
  assert.equal(waited, true, 'the other wait gave up before its condition came true');
});

test('a canary that fails at another wait than its named stop is red, and the message names both', async () => {
  await assert.rejects(assertCanaryFailsAt(FILE, SAME, async (load) => {
    proofMs(load, 60_000, NAMED);
    await fastFail(OTHER);
  }, { stopsAt: NAMED }), (err) => err.message.includes(`"${NAMED}"`) && err.message.includes(OTHER));
  assert.match(namedStopProblem({ stopsAt: NAMED, asked: new Set([NAMED]), failure: new Error(OTHER) }), /stopped at another wait: another wait/);
  assert.equal(namedStopProblem({ stopsAt: NAMED, asked: new Set([NAMED]), failure: new Error(`${NAMED}: ticket x was never claimed`) }), null);
});

test('a stopsAt that no wait uses is red', async () => {
  await assert.rejects(assertCanaryFailsAt(FILE, SAME, async () => assert.fail(NAMED), { stopsAt: NAMED }), /the named stop "the named wait" was never asked for by a proofMs/);
  assert.match(namedStopProblem({ stopsAt: NAMED, asked: new Set([OTHER]), failure: new Error(NAMED) }), /never asked for/);
  assert.match(namedStopProblem({ stopsAt: NAMED, asked: undefined, failure: new Error(NAMED) }), /never asked for/);
});

test('the real tree keeps every full limit, also with at', async () => {
  assert.equal(proofMs(realSrc, 60_000, NAMED), 60_000);
  assert.equal(proofMs(realSrc, 15_000, 'any text'), 15_000);
  assert.equal(realSrc.askedStops, undefined, 'the real tree records no named stop');
  const unnamed = await mutateSrcTree(FILE, SAME);
  assert.equal(proofMs(unnamed, 60_000, NAMED), 60_000, 'a copy whose canary names no stop keeps the full limit too');
});

test('a predicate that throws at the named wait makes the canary red: an error is never taken for the wait running out', async () => {
  const broken = () => { throw new Error('connection terminated unexpectedly'); };
  await assert.rejects(assertCanaryFailsAt(FILE, SAME, async (load) => {
    await happens(NAMED, broken, proofMs(load, 60_000, NAMED));
  }, { stopsAt: NAMED }), (err) => err.code === 'ERR_ASSERTION' && /not on an assertion/.test(err.message) && /connection terminated/.test(err.message));
  const failedQuery = { w: { ticket: async () => { throw new Error('connection terminated unexpectedly'); } }, logs: [] };
  await assert.rejects(RunnerWorld.prototype.claimed.call(failedQuery, { id: 't-1' }, 60_000, NAMED), (err) => err.code !== 'ERR_ASSERTION' && /connection terminated/.test(err.message));
  await assert.rejects(fastFail(NAMED), (err) => err.code === 'ERR_ASSERTION' && err.message === NAMED, 'a wait that runs out still fails by its name');
});
