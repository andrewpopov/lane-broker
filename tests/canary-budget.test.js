import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { execFileSync } from 'node:child_process';
import { waitFor, scaledMs } from './helpers.js';
import { CANARY_WAIT_MS, canaryOnlyScaledMs, inCanary, inCanaryNow, outsideCanaryBudget, waitBudget } from './helpers/canary-budget.js';
import { manifestPath } from './helpers/tmp.js';

const never = () => false;

test('inside inCanary a waitFor with a 60 s limit that never comes true gives up in under 10 s (times the time scale)', { timeout: scaledMs(60_000) }, async () => {
  const started = Date.now();
  await assert.rejects(inCanary(() => waitFor(never, { timeoutMs: 60_000, intervalMs: 50 })), /waitFor: timed out/);
  const took = Date.now() - started;
  assert.ok(took < scaledMs(10_000), `gave up after ${took} ms`);
  assert.ok(took >= scaledMs(CANARY_WAIT_MS), `waited the scaled canary budget (${took} ms)`);
});

test('the hermetic-host preload retains the slow runner scale for canary waits and scrubs the environment', (t) => {
  t.after(() => fs.rmSync(manifestPath(process.pid), { force: true }));
  const preload = new URL('./helpers/hermetic-host.js', import.meta.url);
  const helpers = new URL('./helpers.js', import.meta.url);
  const budget = new URL('./helpers/canary-budget.js', import.meta.url);
  execFileSync(process.execPath, ['--import', preload.href, '--input-type=module', '--eval', `
    import assert from 'node:assert/strict';
    import { freshEnv, scaledMs } from ${JSON.stringify(helpers.href)};
    import { inCanary, waitBudget } from ${JSON.stringify(budget.href)};
    assert.equal(process.env.LANE_BROKER_RUNNER_SPEED_FACTOR, undefined);
    assert.equal(freshEnv().env.LANE_BROKER_RUNNER_SPEED_FACTOR, undefined);
    assert.equal(inCanary(() => scaledMs(waitBudget(60_000))), 10_000);
  `], { env: { ...process.env, LANE_BROKER_RUNNER_SPEED_FACTOR: '0.5', LANE_BROKER_TEST_TIME_SCALE: '' } });
});

test('outside a canary the limit is unchanged, also after a canary ended and while another one is still running', async () => {
  assert.equal(waitBudget(60_000), 60_000);
  await inCanary(async () => { assert.equal(waitBudget(60_000), CANARY_WAIT_MS); });
  assert.equal(waitBudget(60_000), 60_000, 'after the canary ended');
  let release;
  const held = new Promise((resolve) => { release = resolve; });
  const running = inCanary(async () => {
    await held;
    return waitBudget(60_000);
  });
  assert.equal(waitBudget(60_000), 60_000, 'while a canary is still running');
  assert.equal(inCanaryNow(), false);
  release();
  assert.equal(await running, CANARY_WAIT_MS, 'the canary keeps its budget across its own awaits');
});

test('inside a canary a limit under the budget stays as it is', async () => {
  await inCanary(async () => {
    assert.equal(waitBudget(1500), 1500);
    assert.equal(waitBudget(CANARY_WAIT_MS), CANARY_WAIT_MS);
  });
});

test('outsideCanaryBudget restores the full limit inside a canary, for that wait only', async () => {
  await inCanary(async () => {
    assert.equal(await outsideCanaryBudget(async () => waitBudget(60_000)), 60_000);
    assert.equal(waitBudget(60_000), CANARY_WAIT_MS);
  });
});

test('canaryOnlyScaledMs: an unscaled limit stays unscaled outside a canary, and inside takes the budget times a non-unit scale, never above the limit', async () => {
  assert.equal(canaryOnlyScaledMs(60_000, 3), 60_000, 'outside a canary: the limit as given, whatever the scale');
  assert.equal(canaryOnlyScaledMs(60_000, 1), 60_000);
  await inCanary(async () => {
    assert.equal(canaryOnlyScaledMs(60_000, 3), 15_000, 'a slow runner still gets longer in a canary');
    assert.equal(canaryOnlyScaledMs(60_000, 1), CANARY_WAIT_MS);
    assert.equal(canaryOnlyScaledMs(60_000, 20), 60_000, 'never longer than the limit outside a canary');
    assert.equal(canaryOnlyScaledMs(2000, 1.5), 2000, 'a limit under the budget is not stretched past itself');
  });
});
