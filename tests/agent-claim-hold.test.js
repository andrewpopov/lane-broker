import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { freshEnv, writeGlobalConfig } from './helpers.js';
import { tmpDir } from './remote-harness.js';
import { claimOnce } from '../src/agent/claims.js';
import { agentPaths, ensureAgentDirs, readClaimHold, recordClaimHold } from '../src/agent/store.js';
import { collectStatus, renderStatusText } from '../src/status.js';

// PKG-643: a pull runner records the ticket it holds free cores for, and `lane status` names it.

const LANE = fileURLToPath(new URL('../bin/lane.js', import.meta.url));
const ID = '11111111-2222-3333-4444-555555555555';
const OTHER = '11111111-2222-3333-4444-666666666666';
const root = () => {
  const dir = tmpDir('claim-hold');
  ensureAgentDirs(dir);
  return dir;
};

test('the record keeps when the hold began and is rewritten only on a change or after 30 s', () => {
  const dir = root();
  recordClaimHold(dir, ID, 1000);
  recordClaimHold(dir, ID, 31_000);
  assert.equal(readClaimHold(dir, 31_000).seenAt, 1000, 'not rewritten within 30 s');
  recordClaimHold(dir, ID, 31_001);
  assert.deepEqual(readClaimHold(dir, 31_001), { id: ID, since: 1000, seenAt: 31_001 });
  recordClaimHold(dir, OTHER, 31_002);
  assert.deepEqual(readClaimHold(dir, 31_002), { id: OTHER, since: 31_002, seenAt: 31_002 });
});

test('a stale or damaged record reads as nothing', () => {
  const dir = root();
  recordClaimHold(dir, ID, 1000);
  assert.ok(readClaimHold(dir, 120_999));
  assert.equal(readClaimHold(dir, 121_000), null);
  for (const text of ['{', 'null', '{"id":"x","since":1,"seenAt":1000}', `{"id":"${ID}","seenAt":1000}`]) {
    fs.writeFileSync(agentPaths(dir).claimHold, text);
    assert.equal(readClaimHold(dir, 1000), null, text);
  }
});

test('a hold that expired starts again when the same ticket is held later', () => {
  const dir = root();
  recordClaimHold(dir, ID, 1000);
  recordClaimHold(dir, ID, 121_000);
  assert.deepEqual(readClaimHold(dir, 121_000), { id: ID, since: 121_000, seenAt: 121_000 });
});

test('a clock set back drops the record instead of keeping it fresh', () => {
  const dir = root();
  recordClaimHold(dir, ID, 900_000);
  assert.equal(readClaimHold(dir, 1000), null, 'seen in the future');
  recordClaimHold(dir, ID, 1000);
  assert.deepEqual(readClaimHold(dir, 1000), { id: ID, since: 1000, seenAt: 1000 }, 'written again at the new time');
  fs.writeFileSync(agentPaths(dir).claimHold, JSON.stringify({ id: ID, since: 1500, seenAt: 1000 }));
  assert.equal(readClaimHold(dir, 2000), null, 'since after seenAt');
});

test('lane status --root reads the hold of an agent under that root', () => {
  const { home, env } = freshEnv();
  writeGlobalConfig(home, { version: 1, capacity: 4 });
  const custom = root();
  recordClaimHold(custom, ID, Date.now());
  const run = (...args) => spawnSync(process.execPath, [LANE, 'status', '--json', '--no-reconcile', ...args], { env, encoding: 'utf8', timeout: 60_000 });
  assert.equal(JSON.parse(run('--root', custom).stdout).claimHold.id, ID);
  assert.equal('claimHold' in JSON.parse(run('--root', root()).stdout), false);
  assert.equal(run('--root').status, 2);
});

test('claimOnce records a reserved_for answer and clears it on any other', async () => {
  const dir = root();
  let answer = { status: 'none', reserved_for: ID };
  const core = { table: { all: () => [] }, ld: { registered: {}, claim: async () => answer } };
  const claim = () => claimOnce({ core, remoteRoot: dir, figures: async () => ({ freeCpu: 4, freeMem: 1 }), block: () => null, tools: async () => [] });
  await claim();
  assert.equal(readClaimHold(dir).id, ID);
  answer = { status: 'none' };
  await claim();
  assert.equal(fs.existsSync(agentPaths(dir).claimHold), false);
});

test('lane status carries the hold and prints one line for it, and nothing without one', async () => {
  const { home, state } = freshEnv();
  writeGlobalConfig(home, { version: 1, capacity: 4 });
  const prev = { LANE_BROKER_HOME: process.env.LANE_BROKER_HOME, LANE_BROKER_STATE: process.env.LANE_BROKER_STATE };
  Object.assign(process.env, { LANE_BROKER_HOME: home, LANE_BROKER_STATE: state });
  try {
    const remoteRoot = root();
    const without = await collectStatus({ remoteRoot });
    assert.equal('claimHold' in without, false);
    assert.doesNotMatch(renderStatusText(without), /held for ticket/);
    recordClaimHold(remoteRoot, ID, Date.now());
    const status = await collectStatus({ remoteRoot });
    assert.equal(status.claimHold.id, ID);
    assert.match(renderStatusText(status), new RegExp(`free cores are held for ticket ${ID} since \\d\\d:`));
  } finally {
    for (const [name, value] of Object.entries(prev)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }
});
