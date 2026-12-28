import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { changedSinceSubmit, isLeft, lateFileRefusals, leftAndHeld, mayLeave, rowFinishedAt, storedLogPath } from '../src/left-attempt.js';
import { processStartTime } from '../src/process-liveness.js';
import { bootId, kernelBootId } from '../src/state.js';

const DEAD = { pid: 2 ** 22 + 7, startTime: null, bootId: 'dead' };
const sent = (extra = {}) => ({ leaveRequested: true, supervisor: DEAD, pull: { enqueue: { attempts: [{ n: 1, answer: null }], seenRowAt: null, ...extra } } });

test('PKG-708: an attempt is left only when it asked to leave, an enqueue was sent, the queue did not refuse it and no supervisor lives', () => {
  assert.equal(isLeft(sent()), true);
  assert.equal(isLeft({ ...sent(), leaveRequested: undefined }), false, 'an ordinary attempt is an orphan, not left');
  assert.equal(isLeft({ ...sent(), pull: { enqueue: { attempts: [], seenRowAt: null } } }), false, 'nothing was sent yet');
  assert.equal(isLeft(sent({ refusal: { reason: 'held' } })), false, 'a refused enqueue holds nothing');
  const live = { pid: process.pid, startTime: processStartTime(process.pid) ?? null, bootId: bootId(), ...(kernelBootId() ? { kernelBootId: kernelBootId() } : {}) };
  assert.equal(isLeft({ ...sent(), supervisor: live }), false, 'a live supervisor has not left');
  assert.equal(isLeft(null), false);
});

test('PKG-708: the stop condition needs a held step state, a row seen and no pending cancel', () => {
  const seen = { pull: { enqueue: { seenRowAt: new Date().toISOString() } } };
  for (const state of ['waiting', 'queued', 'claimed', 'running']) assert.equal(mayLeave({ state }, seen, false), true, state);
  for (const state of ['fetching', 'contended', 'preparing', 'withdrawn']) assert.equal(mayLeave({ state }, seen, false), false, state);
  assert.equal(mayLeave({ state: 'waiting' }, { pull: { enqueue: { seenRowAt: null } } }, false), false, 'no row seen yet');
  assert.equal(mayLeave({ state: 'queued' }, seen, true), false, 'a pending cancel is sent first');
});

test('PKG-708: a sweep outcome is no error for a left ticket only while the queue answered and holds it', () => {
  for (const step of ['queued', 'claimed', 'running']) assert.equal(leftAndHeld({ state: 'running', step }), true, step);
  assert.equal(leftAndHeld({ state: 'running', step: 'waiting', rowSeen: true }), true);
  assert.equal(leftAndHeld({ state: 'running', step: 'waiting', rowSeen: false }), false, 'a stale queue reference read no row');
  assert.equal(leftAndHeld({ state: 'running', step: 'contended' }), false, 'the queue was not read');
  for (const state of ['unreachable', 'ambiguous', 'error']) assert.equal(leftAndHeld({ state, step: 'queued' }), false, state);
});

test('PKG-708: a late file is refused only over a destination changed since the submit that holds other bytes', () => {
  const file = { path: 'out/a.json', sha256: 'aa' };
  assert.equal(changedSinceSubmit(file, null, 100), false, 'no destination');
  assert.equal(changedSinceSubmit(file, { mtimeMs: 50, sha256: 'bb' }, 100), false, 'older than the submit');
  assert.equal(changedSinceSubmit(file, { mtimeMs: 150, sha256: 'aa' }, 100), false, 'the same bytes (a repeated install)');
  assert.equal(changedSinceSubmit(file, { mtimeMs: 150, sha256: 'bb' }, 100), true);

  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'left-attempt-'));
  try {
    fs.mkdirSync(path.join(root, 'out'));
    fs.writeFileSync(path.join(root, 'out', 'a.json'), 'newer');
    fs.writeFileSync(path.join(root, 'out', 'b.json'), 'same');
    const sha = (text) => crypto.createHash('sha256').update(text).digest('hex');
    const files = [{ path: 'out/a.json', sha256: sha('late') }, { path: 'out/b.json', sha256: sha('same') }, { path: 'out/c.json', sha256: sha('new') }];
    const { install, refused } = lateFileRefusals(root, files, Date.now() - 60_000);
    assert.deepEqual(install.map((f) => f.path), ['out/b.json', 'out/c.json']);
    assert.deepEqual(refused, [{ path: 'out/a.json', reason: 'changed since this ticket was submitted' }]);
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

test('PKG-708: a relative --log of a left ticket is stored against the submitting directory; the queue row end is read as ms', () => {
  assert.equal(storedLogPath('run.log', '/work/repo', true), path.resolve('/work/repo', 'run.log'));
  assert.equal(storedLogPath('run.log', '/work/repo', false), 'run.log', 'without --leave the path is kept as given');
  assert.equal(storedLogPath('/abs/run.log', '/work/repo', true), '/abs/run.log');
  assert.equal(rowFinishedAt({ finished_at: '2026-12-28T06:55:00.123456+00:00' }), Date.parse('2026-12-28T06:55:00.123Z'));
  assert.equal(rowFinishedAt({ finished_at: null }), undefined);
  assert.equal(rowFinishedAt({ finished_at: 'not a time' }), undefined);
  assert.equal(rowFinishedAt(null), undefined);
});
