import test from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import { makeTmpDir } from './helpers/tmp.js';
import { saturatedKeys, claimOnce } from '../src/agent/claims.js';
import { buildExecHeader } from '../src/remote-client.js';

const record = (laneKey, header, subphase = 'RUNNING') => ({ subphase, claim: { laneKey, header } });

test('a key held once is not saturated while its maxConcurrent is higher', () => {
  assert.deepEqual(saturatedKeys([record('k', { maxConcurrent: 14 })]), []);
});

test('a header without maxConcurrent (an older submitter) saturates at one holder', () => {
  assert.deepEqual(saturatedKeys([record('k', {})]), ['k']);
  assert.deepEqual(saturatedKeys([record('k', undefined)]), ['k']);
});

test('maxConcurrent 1 saturates at one holder, and 2 at two', () => {
  assert.deepEqual(saturatedKeys([record('k', { maxConcurrent: 1 })]), ['k']);
  assert.deepEqual(saturatedKeys([record('k', { maxConcurrent: 2 })]), []);
  assert.deepEqual(saturatedKeys([record('k', { maxConcurrent: 2 }), record('k', { maxConcurrent: 2 })]), ['k']);
});

test('a malformed maxConcurrent counts as 1, and keys are counted separately', () => {
  assert.deepEqual(saturatedKeys([record('a', { maxConcurrent: 0 }), record('b', { maxConcurrent: '3' }), record('c', { maxConcurrent: 3 })]), ['a', 'b']);
});

test('DONE records hold nothing', () => {
  assert.deepEqual(saturatedKeys([record('k', { maxConcurrent: 2 }), record('k', { maxConcurrent: 2 }, 'DONE')]), []);
  assert.deepEqual(saturatedKeys([record('k', {}, 'DONE')]), []);
});

test('claimOnce offers ld_claim only the saturated keys', async () => {
  const table = [record('full', { maxConcurrent: 1 }), record('roomy', { maxConcurrent: 14 })];
  const calls = [];
  const core = { table: { all: () => table, get: () => null, put() {} }, ld: { registered: null, claim: async (...args) => { calls.push(args); return { status: 'none' }; } } };
  const remoteRoot = path.join(makeTmpDir('claim-key-'), 'remote');
  await claimOnce({ core, remoteRoot, figures: () => ({ freeCpu: 4, freeMem: 1e9 }), block: () => null, tools: () => [] });
  assert.deepEqual(calls[0][3], ['full']);
});

test('the exec header carries maxConcurrent only when it is an integer above 1', () => {
  const base = { runner: { name: 'pull' }, ticketId: 't', generation: 1, repoKey: 'r', lane: 'l', weight: 1, cpuCores: 1, memoryBytes: 0, argv: ['true'], relCwd: '' };
  assert.equal(buildExecHeader({ ...base, maxConcurrent: 14 }).maxConcurrent, 14);
  for (const bad of [undefined, 0, 1, -1, 1.5, '2']) assert.equal('maxConcurrent' in buildExecHeader({ ...base, maxConcurrent: bad }), false);
});
