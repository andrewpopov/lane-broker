// PKG-735: the checks of how held leases are counted, moved out of config.js, and the new `cpuLearning` switch.
import test from 'node:test';
import assert from 'node:assert/strict';
import { freshEnv, writeGlobalConfig } from './helpers.js';
import { validateDemand } from '../src/config-demand.js';
import { ConfigError, DEFAULT_GLOBAL_CONFIG, loadGlobalConfig } from '../src/config.js';

const check = (cfg) => validateDemand({ ...DEFAULT_GLOBAL_CONFIG, ...cfg }, 'config.json', (cond, msg) => {
  if (!cond) throw new ConfigError(msg);
});

test('13: cpuLearning is "off" or "on"; any other value is refused by name', () => {
  assert.doesNotThrow(() => check({ cpuLearning: 'off' }));
  assert.doesNotThrow(() => check({ cpuLearning: 'on' }));
  for (const value of ['maybe', true, undefined]) assert.throws(() => check({ cpuLearning: value }), /"cpuLearning" must be "off" or "on"/);
});

test('13: a config.json with cpuLearning "maybe" is refused, one without it loads as "off"', () => {
  const { home } = freshEnv();
  writeGlobalConfig(home, { version: 1, cpuLearning: 'maybe' });
  assert.throws(() => loadGlobalConfig({ home }), /"cpuLearning" must be "off" or "on"/);
  writeGlobalConfig(home, { version: 1 });
  assert.equal(loadGlobalConfig({ home }).cpuLearning, 'off');
});

test('the settledDemand checks are unchanged by the move', () => {
  assert.throws(() => check({ settledDemandEnabled: 'yes' }), /"settledDemandEnabled" must be a boolean/);
  assert.throws(() => check({ settledDemandSettleMs: -1 }), /"settledDemandSettleMs" must be a non-negative number/);
  assert.throws(() => check({ settledDemandWindowMs: 0 }), /"settledDemandWindowMs" must be a positive number/);
  assert.throws(() => check({ settledDemandHeadroom: 0.9 }), /"settledDemandHeadroom" must be a number >= 1/);
  assert.throws(() => check({ settledDemandFloorFraction: 2 }), /"settledDemandFloorFraction" must be a number in \[0, 1\]/);
  assert.doesNotThrow(() => check({}));
});
