import test from 'node:test';
import assert from 'node:assert/strict';
import { validatePullLimits } from '../src/config-pull-limits.js';

const check = (pull) => validatePullLimits(pull, 'config.json', (cond, msg) => { if (!cond) throw new Error(msg); });

test('validatePullLimits passes the pull limits that are valid and names the key of one that is not', () => {
  for (const pull of [{}, { queuedTimeoutMs: 1000, queuedTimeoutMsByLane: { sim: 5 } }, { budgetFallback: {} }, { budgetFallback: { cpuCores: 1.75, memoryBytes: 1024 } }]) check(pull);
  for (const [pull, key] of [
    [{ queuedTimeoutMs: 0 }, 'lanePull.queuedTimeoutMs'],
    [{ queuedTimeoutMsByLane: { sim: 1.5 } }, 'lanePull.queuedTimeoutMsByLane.sim'],
    [{ budgetFallback: [] }, 'lanePull.budgetFallback'],
    [{ budgetFallback: { cpuCores: 0.2 } }, 'lanePull.budgetFallback.cpuCores'],
    [{ budgetFallback: { cpuCores: Infinity } }, 'lanePull.budgetFallback.cpuCores'],
    [{ budgetFallback: { memoryBytes: 1.5 } }, 'lanePull.budgetFallback.memoryBytes'],
  ]) assert.throws(() => check(pull), (err) => err.message.startsWith(`config.json: "${key}"`), JSON.stringify(pull));
});
