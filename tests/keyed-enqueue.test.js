import assert from 'node:assert/strict';
import test from 'node:test';
import fs from 'node:fs';
import path from 'node:path';
import { ensureStateDirs } from '../src/state.js';
import { KEYED_ENQUEUE_CAP_MS, awaitKeyedEnqueue, heldLocally } from '../src/keyed-enqueue.js';
import { freshEnv } from './helpers.js';

/** PKG-712: the keyed-enqueue wait lives in its own module; the scenarios that drive it are in dispatch-key-client and placement-client. */

const ID = '00000000-0000-4000-8000-000000000001';

test('a ticket this machine has no record of is not held locally', () => {
  const { state } = freshEnv();
  ensureStateDirs(state);
  assert.equal(heldLocally(state, ID), false);
});

test('a published refusal names its reason: lostDetail when there is no error, error first, else the sentence of today', async () => {
  const { state } = freshEnv();
  ensureStateDirs(state);
  const answerFor = async (published) => {
    const resultPath = path.join(state, `published-${Math.random().toString(16).slice(2)}.json`);
    fs.writeFileSync(resultPath, JSON.stringify(published));
    return awaitKeyedEnqueue({ root: state, id: ID, resultPath, supervisorEnded: new Promise(() => {}) });
  };
  const refused = await answerFor({ exit: 64, reason: 'dispatch-key-refused', lostDetail: 'dispatch key is held by another owner' });
  assert.deepEqual([refused.exitCode, refused.note], [64, 'dispatch key is held by another owner']);
  const both = await answerFor({ exit: 76, error: 'the queue refused it', lostDetail: 'a detail' });
  assert.deepEqual([both.exitCode, both.note], [76, 'the queue refused it']);
  const neither = await answerFor({ exit: 3 });
  assert.deepEqual([neither.exitCode, neither.note], [3, `${ID} ended (exit 3) before it was queued`]);
});

test('without --timeout the wait ends 75 at the fixed cap and names it', async () => {
  const { state } = freshEnv();
  ensureStateDirs(state);
  const times = [0, KEYED_ENQUEUE_CAP_MS];
  const answer = await awaitKeyedEnqueue({ root: state, id: ID, resultPath: `${state}/none.json`, supervisorEnded: new Promise(() => {}), now: () => times.shift() ?? KEYED_ENQUEUE_CAP_MS });
  assert.deepEqual([answer.exitCode, answer.timedOut], [75, true]);
  assert.match(answer.note, new RegExp(`\\(${KEYED_ENQUEUE_CAP_MS}ms\\)`));
  assert.match(answer.note, /retry the same key/);
});
