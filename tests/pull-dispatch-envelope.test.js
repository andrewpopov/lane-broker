import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { ensureStateDirs } from '../src/state.js';
import { pullDispatchEnvelope } from '../src/pull-dispatch-envelope.js';
import { pullQueuePriority } from '../src/priority.js';
import { freshEnv, gitFixture } from './helpers.js';
import { makeTmpDir } from './helpers/tmp.js';

/** PKG-712: the envelope a pull dispatch prepares, built outside the supervisor. The end-to-end path is in pull-dispatch-e2e. */

const ID = '00000000-0000-4000-8000-000000000001';
const MANIFEST = { manifestHash: 'mh', entries: [] };

function inputs(over = {}) {
  const { base, state } = freshEnv();
  ensureStateDirs(state);
  const enriched = {
    id: ID, lane: 'test', key: 'repoA:test', cmd: ['true'], priorityRequested: 'high',
    remote: { worktreeRoot: base, repoKey: 'repoA', cpuCores: 2, memoryBytes: 1000, requiresTags: ['pg'] },
    ...over,
  };
  return { root: state, globalCfg: { runners: [{ name: 'pit', transport: 'pull' }] }, enriched, manifest: MANIFEST, generation: 3, publication: { p: 1 } };
}

test('the envelope binds the generation and manifest, carries the header built for the pull runner, and maps the priority tier', () => {
  const fields = pullDispatchEnvelope(inputs());
  assert.deepEqual(fields.binding, { protocol: fields.header.protocol, ticketId: ID, generation: 3, manifestHash: 'mh' });
  assert.equal(fields.header.ticketId, ID);
  assert.equal(fields.header.generation, 3);
  assert.equal(fields.header.runnerName, 'pit');
  assert.deepEqual(fields.header.argv, ['true']);
  assert.equal(fields.priority, pullQueuePriority('high'));
  assert.deepEqual(fields.requiresTags, ['pg']);
  assert.deepEqual(fields.publication, { p: 1 });
  assert.equal(fields.laneKey, 'repoA:test');
  assert.equal(fields.memoryBytes, 1000);
  assert.equal('dispatchKey' in fields, false);
  assert.equal('placementRequest' in fields, false);
  assert.equal('pinCompare' in fields, false);
});

test('a placed request records the canonical placement without its aliases; a keyed pin asks for the pin compare', () => {
  const placementRequest = { capabilityClass: 'gpu', classPlatform: 'linux', classTags: ['cuda'], avoidHosts: [], aliasesApplied: ['big'] };
  const placed = pullDispatchEnvelope(inputs({ placementRequest }));
  assert.deepEqual(placed.placementRequest, { capabilityClass: 'gpu', classPlatform: 'linux', classTags: ['cuda'], avoidHosts: [] });
  assert.deepEqual(placed.requiresTags, ['cuda', 'pg']);
  const pinned = inputs({ dispatchKey: 'train:repoA:7:2' });
  pinned.enriched.remote.requiresTags = ['host:pit'];
  const keyed = pullDispatchEnvelope(pinned);
  assert.equal(keyed.dispatchKey, 'train:repoA:7:2');
  assert.equal(keyed.pinCompare, true);
});

/** A git worktree with HEAD on `branch` (unborn: no commit needed for the branch name). */
function worktreeOn(branch, t) {
  const dir = makeTmpDir('envelope-work-', t);
  gitFixture(['init', '-q'], dir);
  gitFixture(['symbolic-ref', 'HEAD', `refs/heads/${branch}`], dir);
  return dir;
}
const at = (worktreeRoot) => {
  const i = inputs();
  i.enriched.remote.worktreeRoot = worktreeRoot;
  return i;
};

test('PKG-752: a test from a branch named for a ticket carries its work key in the header', (t) => {
  assert.equal(pullDispatchEnvelope(at(worktreeOn('feat/pkg-752-x', t))).header.work, 'pkg-752');
  assert.equal(pullDispatchEnvelope(at(worktreeOn('fleet/task/t-0123456789ab-2', t))).header.work, 't-0123456789ab');
});

test('PKG-752: at a detached HEAD, or where git fails, the envelope is built with no work field', (t) => {
  const detached = worktreeOn('feat/pkg-752-x', t);
  gitFixture(['commit', '-q', '--allow-empty', '-m', 'one'], detached);
  gitFixture(['checkout', '-q', '--detach'], detached);
  const broken = makeTmpDir('envelope-nogit-', t);
  fs.writeFileSync(path.join(broken, '.git'), `gitdir: ${path.join(broken, 'missing')}\n`);
  for (const [name, root] of [['detached', detached], ['git fails', broken]]) {
    const fields = pullDispatchEnvelope(at(root));
    assert.equal(fields.header.ticketId, ID, name);
    assert.equal('work' in fields.header, false, name);
  }
});

test('PKG-752: a GIT_DIR of another repo in the environment does not change the work key', (t) => {
  const other = worktreeOn('feat/brain-9-other', t);
  const own = worktreeOn('feat/pkg-752-x', t);
  const saved = process.env.GIT_DIR;
  process.env.GIT_DIR = path.join(other, '.git');
  try {
    assert.equal(pullDispatchEnvelope(at(own)).header.work, 'pkg-752');
  } finally {
    if (saved === undefined) delete process.env.GIT_DIR;
    else process.env.GIT_DIR = saved;
  }
});
