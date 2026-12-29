import assert from 'node:assert/strict';
import test from 'node:test';
import { ensureStateDirs } from '../src/state.js';
import { pullDispatchEnvelope } from '../src/pull-dispatch-envelope.js';
import { pullQueuePriority } from '../src/priority.js';
import { freshEnv, gitFixture } from './helpers.js';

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

test('PKG-752: the header carries the work key read at submit, not the branch checked out at dispatch', () => {
  const i = inputs();
  gitFixture(['init', '-q'], i.enriched.remote.worktreeRoot);
  gitFixture(['symbolic-ref', 'HEAD', 'refs/heads/feat/brain-9-other'], i.enriched.remote.worktreeRoot);
  assert.equal('work' in pullDispatchEnvelope(i).header, false, 'none at submit');
  i.enriched.remote.work = 'pkg-752';
  assert.equal(pullDispatchEnvelope(i).header.work, 'pkg-752');
});
