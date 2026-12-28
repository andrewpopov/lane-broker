import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { changedSinceSubmit, isLeft, leftAndHeld, mayLeave, rowFinishedAt, storedLogPath } from '../src/left-attempt.js';
import { processStartTime } from '../src/process-liveness.js';
import { bootId, kernelBootId } from '../src/state.js';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';
import { makeGitWorktree } from './remote-harness.js';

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
});

const sha = (text) => crypto.createHash('sha256').update(text).digest('hex');
const DIR = 'reports';
const PATTERNS = [`${DIR}/*`];
const KEPT = 'changed since this ticket was submitted';

// installs `late` files over `present` ones through the real installer and returns what it refused and what each destination holds
async function installLate(load, present, { during = () => {}, names = Object.keys(present) } = {}) {
  const { lateReplaceRefusal: refusal } = await load('left-attempt.js');
  const { installArtifacts: install } = await load('remote-artifacts.js');
  const root = makeGitWorktree({ 'a.txt': 'x\n' });
  const at = (name) => path.join(root, DIR, name);
  fs.mkdirSync(path.join(root, DIR));
  const submittedAt = Date.now() - 60_000;
  for (const [name, { text, old, mode }] of Object.entries(present)) {
    fs.writeFileSync(at(name), text);
    if (old) fs.utimesSync(at(name), new Date(submittedAt - 60_000), new Date(submittedAt - 60_000));
    if (mode !== undefined) fs.chmodSync(at(name), mode);
  }
  // `bytes` is read after every early check and before the replace: what `during` writes there is another ticket's install landing in between
  const files = names.map((name) => ({ path: `${DIR}/${name}`, sha256: sha('late'), get bytes() { during(at(name)); return Buffer.from('late'); } }));
  const { refused } = install(root, files, PATTERNS, { replaceRefusal: refusal(submittedAt) });
  const held = names.map((name) => { fs.chmodSync(at(name), 0o644); return fs.readFileSync(at(name), 'utf8'); });
  return { refused: refused.map((r) => r.reason), held };
}

const BETWEEN = async (load) => {
  const out = await installLate(load, { 'a.json': { text: 'before', old: true } }, { during: (dest) => fs.writeFileSync(dest, 'newer') });
  assert.deepEqual(out, { refused: [KEPT], held: ['newer'] });
};
const UNREADABLE = async (load) => {
  const out = await installLate(load, { 'a.json': { text: 'newer', mode: 0o000 } });
  assert.match(out.refused[0] ?? '', /could not check the destination/);
  assert.deepEqual(out.held, ['newer']);
};

test('PKG-708: a newer file that lands after the earlier checks is kept: the destination is asked directly before the replace', () => BETWEEN(realSrc));
// root reads a mode-000 file, so there the case cannot be made
test('PKG-708: a newer destination that cannot be read is kept', { skip: process.getuid?.() === 0 }, () => UNREADABLE(realSrc));

test('PKG-708: an older or missing destination, and one with the same bytes, are installed', async () => {
  const present = { 'old.json': { text: 'before', old: true }, 'same.json': { text: 'late' }, 'new.json': { text: 'newer' } };
  const out = await installLate(realSrc, present, { names: [...Object.keys(present), 'absent.json'] });
  assert.deepEqual(out, { refused: [KEPT], held: ['late', 'late', 'newer', 'late'] });
});

test('canary: without the check before the replace, the file that landed in between is overwritten', async () => {
  await assertCanaryFails('remote-artifacts.js', ['    if (kept) throw new Error(kept);\n', ''], BETWEEN);
});
test('canary: with an unreadable destination taken for absent, it is overwritten', { skip: process.getuid?.() === 0 }, async () => {
  await assertCanaryFails('left-attempt.js', ['return `could not check the destination: ${err.message}`;', 'return null;'], UNREADABLE);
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
