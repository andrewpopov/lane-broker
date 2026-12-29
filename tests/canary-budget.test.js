import test from 'node:test';
import assert from 'node:assert/strict';
import { scaledMs, sleep, timeScale, waitFor } from './helpers.js';
import { CANARY_WAIT_MS, inCanary, isCanary, outsideBudget, unscaledWaitBudget, waitBudget } from './helpers/canary-budget.js';
import { assertCanaryFails } from './helpers/mutant-module.js';

// PKG-778: inside a break-it test every wait gives up after 5 s (times the time scale); outside one no limit changes.

test('inside inCanary a waitFor with a 60 s limit that never comes true rejects in under 10 s (times the time scale)', async () => {
  const startedAt = Date.now();
  await assert.rejects(inCanary(() => waitFor(() => false, { timeoutMs: 60_000, intervalMs: 50 })), /waitFor: timed out/);
  const took = Date.now() - startedAt;
  assert.ok(took < 10_000 * timeScale(), `gave up after ${took} ms`);
  assert.ok(took >= scaledMs(CANARY_WAIT_MS), `the budget is 5 s times the scale, not less (gave up after ${took} ms)`);
});

test('outside a canary waitBudget(60_000) is 60000, also right after a canary ended and while another one still runs', async () => {
  assert.equal(waitBudget(60_000), 60_000);
  await inCanary(async () => { await sleep(1); assert.equal(waitBudget(60_000), CANARY_WAIT_MS); });
  assert.equal(waitBudget(60_000), 60_000, 'after a canary ended');
  let release;
  const held = new Promise((resolve) => { release = resolve; });
  const running = inCanary(async () => { await held; return waitBudget(60_000); });
  await sleep(1);
  assert.equal(waitBudget(60_000), 60_000, 'while another canary is still running');
  assert.equal(isCanary(), false);
  release();
  assert.equal(await running, CANARY_WAIT_MS, 'the running canary keeps its own budget after an await');
});

test('a limit under 5 s stays as it is inside a canary', async () => {
  await inCanary(async () => {
    assert.equal(waitBudget(800), 800);
    assert.equal(waitBudget(CANARY_WAIT_MS), CANARY_WAIT_MS);
    assert.equal(waitBudget(15_000), CANARY_WAIT_MS);
  });
});

test('an unscaled wait keeps its limit outside a canary and gets the scaled 5 s cap inside one, also with a non-unit time scale', async () => {
  for (const scale of [1, 3, 0.5]) {
    assert.equal(unscaledWaitBudget(60_000, scale), 60_000, `outside, scale ${scale}`);
    assert.equal(unscaledWaitBudget(1500, scale), 1500, `outside, scale ${scale}`);
  }
  await inCanary(async () => {
    assert.equal(unscaledWaitBudget(60_000, 1), 5_000);
    assert.equal(unscaledWaitBudget(60_000, 3), 15_000, 'a slow machine gets longer inside a canary');
    assert.equal(unscaledWaitBudget(10_000, 3), 10_000, 'never longer than the wait asked for');
    assert.equal(unscaledWaitBudget(1500, 3), 1500);
    assert.equal(unscaledWaitBudget(60_000, 0.5), 2_500);
  });
});

test('outsideBudget gives a setup wait inside a canary its full limit back, and the canary keeps the budget after it', async () => {
  await inCanary(async () => {
    assert.equal(await outsideBudget(async () => { await sleep(1); return waitBudget(60_000); }), 60_000);
    assert.equal(waitBudget(60_000), CANARY_WAIT_MS);
  });
});

test('assertCanaryFails runs its scenario inside the canary budget', async () => {
  let inside = null;
  await assertCanaryFails('state.js', ['export function paths', 'export function paths'], async () => {
    await sleep(1);
    inside = [isCanary(), waitBudget(60_000)];
    assert.fail('the planted scenario fails on its own assertion');
  });
  assert.deepEqual(inside, [true, CANARY_WAIT_MS]);
  assert.equal(isCanary(), false, 'and the budget ends with it');
});
