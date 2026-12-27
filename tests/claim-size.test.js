import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { freshEnv } from './helpers.js';
import { resolveClaim } from '../src/claim-size.js';
import { DEFAULT_GLOBAL_CONFIG } from '../src/config.js';

// PKG-716: resolveClaim turns lane, options and history into the claim; which runs learn their memory and which do not.

const MIB = 1024 ** 2;
const GIB = 1024 ** 3;

/** Resolves a claim against a fresh state root whose history holds 5 passing runs of r:default that peaked at 100 MiB (learned: 512 MiB). */
function claim(over = {}) {
  const { state } = freshEnv();
  const now = Date.now();
  const rows = [0, 1, 2, 3, 4].map((i) => JSON.stringify({ repo: 'r', lane: 'default', startedAt: now - 60_000 - i, endedAt: now - 1000 - i, runMs: 59_000, exit: 0, observedRssPeakBytes: 100 * MIB }));
  fs.writeFileSync(path.join(state, 'history.jsonl'), `${rows.join('\n')}\n`);
  const prev = process.env.LANE_BROKER_STATE;
  process.env.LANE_BROKER_STATE = state;
  try {
    return resolveClaim({
      weight: 1,
      resolved: { lane: 'default', repoId: 'r', cpuCores: 1, memoryBytes: 4 * GIB, rightSize: true, configSource: { from: 'default-branch', text: JSON.stringify({ lanes: { default: { cpuCores: 1 } } }) } },
      globalCfg: DEFAULT_GLOBAL_CONFIG,
      exclusive: false,
      runnerIntake: false,
      checkoutRoot: null,
      remote: false,
      dispatchOnly: false,
      pinned: false,
      ...over,
    });
  } finally {
    if (prev === undefined) delete process.env.LANE_BROKER_STATE;
    else process.env.LANE_BROKER_STATE = prev;
  }
}

test('a fresh run learns its memory; the declared resources are kept beside it', () => {
  const c = claim();
  assert.equal(c.resources.memoryBytes, 512 * MIB);
  assert.equal(c.declaredResources.memoryBytes, 4 * GIB);
});

test('a nested run reserves the smaller of its declaration and its parent\'s memory, and learns nothing', () => {
  assert.equal(claim({ inheritedMemoryBytes: 1.5 * GIB }).resources.memoryBytes, 1.5 * GIB);
  assert.equal(claim({ inheritedMemoryBytes: 8 * GIB }).resources.memoryBytes, 4 * GIB);
});

test('a nested --memory is kept as asked, so the widen check can still refuse it', () => {
  assert.equal(claim({ inheritedMemoryBytes: 1.5 * GIB, memoryOverride: 8 * GIB }).resources.memoryBytes, 8 * GIB);
});

test('a runner\'s intake and an exclusive lane are not learned', () => {
  assert.equal(claim({ runnerIntake: true }).resources.memoryBytes, 4 * GIB);
  assert.equal(claim({ exclusive: true }).resources.memoryBytes, 4 * GIB);
});

test('a CPU claim under the minimum grant still ends with exit 2', () => {
  assert.deepEqual(claim({ weight: 0.001, resolved: { lane: 'default', repoId: 'r', memoryBytes: GIB, rightSize: true, configSource: { from: 'default-branch', text: '{}' } } }), { exitCode: 2 });
});
