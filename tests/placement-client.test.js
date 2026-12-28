// @requires pg
import assert from 'node:assert/strict';
import test from 'node:test';
import { createQueueClient } from '../src/queue-client.js';
import { ensureStateDirs } from '../src/state.js';
import { freshEnv } from './helpers.js';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';
import { QUEUE_URL, secretFiles } from './helpers/queue-fixture.js';

/** PKG-439: the client side of placement constraints that needs no queue: grammar and aliases, the envelope, the enqueue arguments and refusals, the queue client's calls, and the placement route. */

const ID = '00000000-0000-4000-8000-000000000001';
const SNAPSHOT = { key: `streams/${ID}-0-abc.gz`, sha256: 'abc', bytes: 10, blobs: [] };
const FIELDS = {
  logicalId: ID, binding: { protocol: 1, ticketId: ID, generation: 0, manifestHash: 'mh' }, header: { protocol: 1, ticketId: ID, argv: ['true'] },
  repoKey: 'repoA', lane: 'test', laneKey: 'repoA:test', cpuCores: 1, memoryBytes: 1000, requiresTags: [], priority: 0,
};
const PLACEMENT = { capabilityClass: 'linux+browser', classPlatform: 'linux', classTags: ['browser'], avoidHosts: ['evo-x2'] };
const sqlstate = (code, message = code) => Object.assign(new Error(message), { code });
const wrapped = (code, message) => Object.assign(new Error(`ld_enqueue_fenced failed: ${message}`), { name: 'QueueError', code, cause: new Error(message) });

async function prepared(load, fields) {
  const { createAttempt } = await load('attempts.js');
  const { createEnvelope, recordSnapshot } = await load('pull-envelope.js');
  const { state } = freshEnv();
  ensureStateDirs(state);
  const attempt = await createAttempt(state, ID);
  await createEnvelope(state, { ...FIELDS, ...fields });
  await recordSnapshot(state, ID, SNAPSHOT);
  return { state, generation: attempt.generation };
}

function scripted(...answers) {
  const calls = { sends: [] };
  return {
    calls,
    queueRef: async () => '1.0',
    enqueueFenced: async (args) => {
      calls.sends.push(args);
      const answer = answers.shift();
      if (answer instanceof Error) throw answer;
      return answer;
    },
  };
}

/** The version check of the PKG-438 reader (src/pull-envelope.js at 0.120.0): v1 and v2 only. */
const reader438 = (envelope) => {
  if (envelope?.v !== 1 && envelope?.v !== 2) throw new Error(`pull envelope version ${envelope?.v} is not 1 or 2`);
  if (envelope.v !== (envelope.dispatchKey === undefined ? 1 : 2)) throw new Error('pull envelope version does not match its dispatch key');
  return envelope;
};

function recordingQueue(t, answer = 'ok') {
  const sent = [];
  const connectClient = async () => ({
    on() {}, connection: { stream: { destroy() {} } }, end: async () => {},
    query: async (sql, values) => { sent.push({ sql, values }); return { rows: [{ v: answer }] }; },
  });
  return { queue: createQueueClient({ url: QUEUE_URL, ...secretFiles(t), connectClient }), sent };
}

const SCENARIOS = {
  'a class is canonical: platform first, tags lower-cased, sorted and de-duplicated; a bad platform or tag is a usage error': async (load) => {
    const { parseCapabilityClass, PlacementUsageError } = await load('placement.js');
    assert.deepEqual(parseCapabilityClass('Linux+Zeta+alpha+zeta'), { capabilityClass: 'linux+alpha+zeta', classPlatform: 'linux', classTags: ['alpha', 'zeta'] });
    assert.equal(parseCapabilityClass('darwin').capabilityClass, 'darwin');
    for (const bad of ['', 'plan9', 'linux+', 'linux++x', 'linux+Bad Tag', 'linux+-x', `linux+${'a'.repeat(64)}`, '+browser']) assert.throws(() => parseCapabilityClass(bad), PlacementUsageError, bad);
  },

  'hosts are lower-cased and mapped through hostAliases once; the lists are sorted and de-duplicated; the keys that were applied are reported': async (load) => {
    const { canonicalPlacement, canonicalRunTags } = await load('placement.js');
    const aliases = { wintop: 'wintop', 'evo-x2-fleet': 'evo-x2', winbox: 'wintop' };
    const placed = canonicalPlacement({ avoidHosts: ['WinTop', 'evo-x2-fleet', 'wintop', 'skybox'] }, { 'evo-x2-fleet': 'evo-x2', wintop: 'wintop' });
    assert.deepEqual(placed.avoidHosts, ['evo-x2', 'skybox', 'wintop']);
    assert.deepEqual(placed.aliasesApplied, ['evo-x2-fleet', 'wintop']);
    assert.deepEqual(canonicalRunTags(['host:winbox', 'browser', 'host:wintop'], [], aliases), { tags: ['browser', 'host:wintop'], aliasesApplied: ['winbox', 'wintop'] }, 'a host pin is spelled as its runner id, once');
    assert.equal(canonicalPlacement({}, aliases), null, 'asking for nothing is not a placement');
    assert.equal(canonicalPlacement({ avoidHosts: [] }), null);
  },

  'a malformed host, a runner both pinned and avoided and an alias to a malformed id are usage errors': async (load) => {
    const { canonicalPlacement, canonicalRunTags, PlacementUsageError } = await load('placement.js');
    for (const [args, aliases] of [[{ avoidHosts: ['not a host'] }, {}], [{ avoidHosts: ['x'] }, { x: 'Bad Id' }], [{ capabilityClass: 'nope' }, {}]]) {
      assert.throws(() => canonicalPlacement(args, aliases), PlacementUsageError, JSON.stringify(args));
    }
    assert.throws(() => canonicalRunTags(['host:a'], ['A']), PlacementUsageError, 'pinned and avoided');
    assert.throws(() => canonicalRunTags(['host:x'], [], { x: 'Bad Id' }), PlacementUsageError);
    assert.doesNotThrow(() => canonicalRunTags(['host:a'], ['b']));
  },

  'one resolution feeds both queue calls: the lane tags plus the class tags, and nothing new for an unconstrained ticket': async (load) => {
    const { resolvedPlacement, canonicalPlacement } = await load('placement.js');
    const placement = canonicalPlacement({ capabilityClass: 'linux+browser', avoidHosts: ['b', 'a'] });
    assert.deepEqual(resolvedPlacement(['gpu', 'browser'], placement), { requiresTags: ['browser', 'gpu'], classPlatform: 'linux', capabilityClass: 'linux+browser', avoidHosts: ['a', 'b'], constrained: true });
    assert.deepEqual(resolvedPlacement(['gpu'], null), { requiresTags: ['gpu'], constrained: false });
  },

  'hostAliases is validated: a key must be lower-case, a value a runner id, and no key may be another alias value': async (load) => {
    const { validateHostAliases } = await load('config.js');
    assert.doesNotThrow(() => validateHostAliases({ 'evo-x2-fleet': 'evo-x2', wintop2: 'wintop' }, 'c'));
    assert.doesNotThrow(() => validateHostAliases({}, 'c'));
    for (const bad of [{ WinTop: 'wintop' }, { a: 'Not Id' }, { a: 1 }, { a: 'b', b: 'c' }, { a: 'a' }]) assert.throws(() => validateHostAliases(bad, 'c'), /hostAliases/, JSON.stringify(bad));
    assert.throws(() => validateHostAliases([], 'c'), /hostAliases/);
  },

  'samePlacement compares the two canonical values, a pin to a runner is pull-only too, and an owner view reads as the placement it carries': async (load) => {
    const { samePlacement, placementKeyOfView, isPullOnly } = await load('placement.js');
    assert.equal(samePlacement(PLACEMENT, { ...PLACEMENT, classTags: [], classPlatform: 'x' }), true, 'only the stored pair counts');
    assert.equal(samePlacement(PLACEMENT, { ...PLACEMENT, avoidHosts: ['mac'] }), false);
    assert.equal(samePlacement(null, { capabilityClass: null, avoidHosts: [] }), true);
    assert.equal(samePlacement(null, PLACEMENT), false);
    assert.deepEqual(placementKeyOfView({ capability_class: 'linux', avoid_hosts: ['b', 'a'] }), { capabilityClass: 'linux', avoidHosts: ['a', 'b'] });
    assert.deepEqual(placementKeyOfView({}), { capabilityClass: null, avoidHosts: [] });
    assert.deepEqual([isPullOnly({}), isPullOnly({ dispatchKey: 'k' }), isPullOnly({ placementRequest: PLACEMENT })], [false, true, true]);
    assert.deepEqual([isPullOnly({ remote: { requiresTags: ['host:evo-x2'] } }), isPullOnly({ remote: { requiresTags: ['browser'] } }), isPullOnly({ remote: {} })], [true, false, false], 'a pin to a runner is never rebalanced or moved to a push runner');
    const { refusalExitOf } = await load('pull-publication.js');
    assert.deepEqual([refusalExitOf({ pullOnly: isPullOnly({ placementRequest: PLACEMENT }) }, 76), refusalExitOf({ pullOnly: isPullOnly({}) }, 76)], [76, undefined], 'a placed ticket that never started is refused 76 by whoever publishes it');
  },

  'an envelope that carries a placement is version 3, keyed or not, and a reader that accepts only 1 and 2 refuses it instead of enqueueing without it': async (load) => {
    const { createEnvelope, readEnvelope, envelopeFile } = await load('pull-envelope.js');
    const fs = await import('node:fs');
    const roots = Object.fromEntries(['plain', 'keyed', 'placed', 'both'].map((name) => [name, freshEnv().state]));
    for (const root of Object.values(roots)) ensureStateDirs(root);
    await createEnvelope(roots.plain, FIELDS);
    await createEnvelope(roots.keyed, { ...FIELDS, dispatchKey: 'train:r:1:1' });
    await createEnvelope(roots.placed, { ...FIELDS, placementRequest: PLACEMENT });
    await createEnvelope(roots.both, { ...FIELDS, dispatchKey: 'train:r:1:1', placementRequest: PLACEMENT });
    assert.deepEqual(Object.values(roots).map((root) => readEnvelope(root, ID).v), [1, 2, 3, 3]);
    assert.deepEqual(readEnvelope(roots.both, ID).placementRequest, PLACEMENT);
    for (const name of ['plain', 'keyed']) assert.doesNotThrow(() => reader438(JSON.parse(fs.readFileSync(envelopeFile(roots[name], ID), 'utf8'))));
    for (const name of ['placed', 'both']) assert.throws(() => reader438(JSON.parse(fs.readFileSync(envelopeFile(roots[name], ID), 'utf8'))), /not 1 or 2/, name);
    const bad = freshEnv().state;
    ensureStateDirs(bad);
    await assert.rejects(createEnvelope(bad, { ...FIELDS, placementRequest: { ...PLACEMENT, avoidHosts: ['Bad Host'] } }), /not a placement/);
  },

  'enqueueArgs carries the placement when the envelope has one, and no placement field when it has none': async (load) => {
    const { enqueueArgs } = await load('pull-enqueue.js');
    const placed = enqueueArgs({ ...FIELDS, snapshot: SNAPSHOT, placementRequest: PLACEMENT });
    assert.deepEqual([placed.capabilityClass, placed.avoidHosts], ['linux+browser', ['evo-x2']]);
    const avoidOnly = enqueueArgs({ ...FIELDS, snapshot: SNAPSHOT, placementRequest: { capabilityClass: null, classPlatform: null, classTags: [], avoidHosts: ['mac'] } });
    assert.equal('capabilityClass' in avoidOnly, false);
    const plain = enqueueArgs({ ...FIELDS, snapshot: SNAPSHOT });
    assert.equal(['capabilityClass', 'avoidHosts'].some((key) => key in plain), false);
  },

  'a keyed submission pinned to a runner sends the long form, so a queue that cannot compare the pin refuses it 76 instead of adopting a holder unverified; an unkeyed pin is unchanged': async (load) => {
    const { enqueueArgs, enqueueOnce, DISPATCH_KEY_REFUSED } = await load('pull-enqueue.js');
    assert.equal(enqueueArgs({ ...FIELDS, snapshot: SNAPSHOT, requiresTags: ['host:a'], dispatchKey: 'train:r:1:1', pinCompare: true }).placed, true);
    assert.equal('placed' in enqueueArgs({ ...FIELDS, snapshot: SNAPSHOT, requiresTags: ['host:a'], dispatchKey: 'train:r:1:1' }), false, 'a v2 keyed and pinned envelope (written before pinCompare) is sent with the PKG-438 arity, never the long form');
    assert.equal('placed' in enqueueArgs({ ...FIELDS, snapshot: SNAPSHOT, requiresTags: ['host:a'] }), false);
    assert.equal('placed' in enqueueArgs({ ...FIELDS, snapshot: SNAPSHOT, requiresTags: ['browser'], dispatchKey: 'train:r:1:1' }), false);
    const { state, generation } = await prepared(load, { requiresTags: ['host:a'], dispatchKey: 'train:r:1:1', pinCompare: true });
    const refused = await enqueueOnce({ root: state, id: ID, generation, queue: scripted(sqlstate('42883')) });
    assert.deepEqual([refused.outcome, refused.exitCode], [DISPATCH_KEY_REFUSED, 76]);
  },

  'a queue that does not know placement, an unknown host and a placement mismatch each end a placed submission 76 before anything is queued, unkeyed too, and a replay decides again without sending': async (load) => {
    const { enqueueOnce, DISPATCH_KEY_REFUSED } = await load('pull-enqueue.js');
    for (const [error, reason] of [[sqlstate('42883'), /predates migration 015/], [wrapped('LK422', 'unknown host evo-x3'), /unknown host evo-x3/], [wrapped('LK423', 'ticket x already exists with different placement'), /different placement/]]) {
      const { state, generation } = await prepared(load, { placementRequest: PLACEMENT });
      const queue = scripted(error, { id: ID, state: 'queued' });
      const refused = await enqueueOnce({ root: state, id: ID, generation, queue });
      assert.deepEqual([refused.outcome, refused.exitCode], [DISPATCH_KEY_REFUSED, 76]);
      assert.match(refused.reason, reason);
      assert.equal(queue.calls.sends[0].capabilityClass, 'linux+browser', 'the placement was in the send: it is never trimmed to fit an older queue');
      const replay = await enqueueOnce({ root: state, id: ID, generation, queue });
      assert.deepEqual([replay.outcome, replay.exitCode, replay.reason], [DISPATCH_KEY_REFUSED, 76, refused.reason]);
      assert.equal(queue.calls.sends.length, 1, 'nothing was sent again');
    }
  },

  'an unplaced unkeyed submission lets an unrelated error through, as before': async (load) => {
    const { enqueueOnce } = await load('pull-enqueue.js');
    const { state, generation } = await prepared(load, {});
    await assert.rejects(enqueueOnce({ root: state, id: ID, generation, queue: scripted(sqlstate('42883')) }), (err) => err.code === '42883');
  },

  'the queue client never trims a placement off the enqueue: either one sends the long form, an unconstrained one the short form': async (load, t) => {
    const { createQueueClient: create } = await load('queue-client.js');
    const { sent, queue } = (() => {
      const record = [];
      const connectClient = async () => ({ on() {}, connection: { stream: { destroy() {} } }, end: async () => {}, query: async (sql, values) => { record.push({ sql, values }); return { rows: [{ v: 'ok' }] }; } });
      return { sent: record, queue: create({ url: QUEUE_URL, ...secretFiles(t), connectClient }) };
    })();
    const base = { expectRef: '1.0', id: ID, repoKey: 'r', lane: 'l', laneKey: 'k', binding: {}, header: {}, snapshot: SNAPSHOT, requiresTags: [], cpuCores: 1, memoryBytes: 1 };
    await queue.enqueueFenced(base);
    await queue.enqueueFenced({ ...base, avoidHosts: ['mac'] });
    await queue.enqueueFenced({ ...base, capabilityClass: 'linux', dispatchKey: 'train:r:1:1' });
    assert.deepEqual(sent.map(({ values }) => values.length), [13, 22, 22]);
    assert.deepEqual(sent[1].values.slice(13), [true, null, null, [], [], null, null, null, ['mac']]);
    assert.deepEqual(sent[2].values.slice(19), ['train:r:1:1', 'linux', []]);
    assert.match(sent[1].sql, /\$22::text\[\]\)/);
  },

  'ld_placeable, ld_placeable_detail and ld_ticket_by_key keep their short calls for an unconstrained ticket and take the long ones for a placed one; knownHosts asks for no arguments': async (load, t) => {
    const { createQueueClient: create } = await load('queue-client.js');
    const record = [];
    const connectClient = async () => ({ on() {}, connection: { stream: { destroy() {} } }, end: async () => {}, query: async (sql, values) => { record.push({ sql, values }); return { rows: [{ v: 0 }] }; } });
    const queue = create({ url: QUEUE_URL, ...secretFiles(t), connectClient });
    const { resolvedPlacement } = await load('placement.js');
    await queue.placeable('r', ['t']);
    await queue.placeable('r', ['t'], undefined, undefined, resolvedPlacement(['t'], null));
    await queue.placeable('r', ['t', 'browser'], undefined, undefined, resolvedPlacement(['t'], PLACEMENT));
    await queue.ticketByKey('k');
    await queue.ticketByKey('k', undefined, PLACEMENT);
    await queue.knownHosts();
    await queue.placeableDetail('r', ['t']);
    await queue.placeableDetail('r', ['t', 'browser'], undefined, undefined, resolvedPlacement(['t'], PLACEMENT));
    await queue.ticketByKey('k', undefined, undefined, ['host:a']);
    assert.deepEqual(record.map(({ values }) => values.length), [3, 3, 5, 1, 2, 0, 3, 5, 2]);
    assert.deepEqual(record[2].values, ['r', ['t', 'browser'], null, 'linux', ['evo-x2']], 'an unnamed ticket sends a NULL repo name, which scores as adhoc');
    assert.deepEqual(JSON.parse(record[4].values[1]), { capability_class: 'linux+browser', avoid_hosts: ['evo-x2'], pin_tags: [] });
    assert.deepEqual(JSON.parse(record[8].values[1]), { capability_class: null, avoid_hosts: [], pin_tags: ['host:a'] }, 'a pin alone is sent to the lookup');
    assert.deepEqual(record[7].values, ['r', ['t', 'browser'], null, 'linux', ['evo-x2']]);
    assert.match(record[7].sql, /ld_placeable_detail/);
  },

  'a placed ticket is never routed local or push: the queue decides, an alias that shadows a runner is refused 64, and an unreachable queue is not a refusal': async (load) => {
    const { placeForPull } = await load('pull-placement.js');
    const { resolvedPlacement } = await load('placement.js');
    const placement = resolvedPlacement(['gpu'], PLACEMENT);
    const services = (queue) => ({ available: true, queue });
    const base = { root: freshEnv().state, pushChosen: false, cfg: { runners: [{ name: 'pullbox', transport: 'pull' }], laneQueueUrl: QUEUE_URL, lanePull: { enabled: true, passwordFile: 'p', caFile: 'c', rustfs: { endpoint: 'http://s3', credentialsEnvFile: 'e' } } }, repoKey: 'r', requiresTags: ['gpu'], placement, locallyIneligible: () => false, couldRunLocally: async () => true, readiness: async () => ({ ready: true }) };
    const route = (queue, extra = {}) => placeForPull({ ...base, servicesFor: () => services(queue), ...extra });
    const seen = [];
    assert.deepEqual((await route({ placeable: async (...args) => { seen.push(args); return 2; } })).route, 'pull', 'a runner could run it locally, and it still queues');
    assert.deepEqual(seen[0].slice(0, 2), ['r', ['browser', 'gpu']], 'the class tags are in the tags the queue is asked about');
    assert.equal((await route({ placeable: async () => 0 })).route, 'refuse');
    const unknown = await route({ placeable: async () => { throw wrapped('LK422', 'unknown host nobody'); } });
    assert.deepEqual([unknown.route, unknown.exitCode, /unknown host nobody/.test(unknown.reason)], ['refuse', 76, true]);
    const old = await route({ placeable: async () => { throw sqlstate('42883'); } });
    assert.deepEqual([old.route, old.exitCode, /predates migration 015/.test(old.reason)], ['refuse', 76, true]);
    const down = await route({ placeable: async () => { throw new Error('connect ECONNREFUSED'); } });
    assert.equal(down.route, 'legacy', 'pre-send: not a decision of the queue');
    const shadow = await route({ placeable: async () => 1, knownHosts: async () => ['a1', 'wintop'] }, { aliasesApplied: ['wintop'] });
    assert.deepEqual([shadow.route, shadow.exitCode], ['refuse', 64]);
    assert.equal((await route({ placeable: async () => 1, knownHosts: async () => ['a1'] }, { aliasesApplied: ['wintop'] })).route, 'pull');
    assert.equal((await route({ placeable: async () => 1, knownHosts: async () => { throw sqlstate('42883'); } }, { aliasesApplied: ['wintop'] })).exitCode, 76);
    const unconstrained = await placeForPull({ ...base, placement: undefined, servicesFor: () => services({ placeable: async () => 1 }) });
    assert.equal(unconstrained.route, 'local', 'an unplaced ticket keeps the local route');
    const aliasedPin = (queue, tags = ['host:a1']) => placeForPull({ ...base, placement: undefined, requiresTags: tags, aliasesApplied: ['wintop'], servicesFor: () => services(queue) });
    assert.deepEqual([(await aliasedPin({ placeable: async () => 1, knownHosts: async () => ['a1', 'wintop'] })).exitCode], [64], 'an alias that shadows a runner is refused for a pin with no placement too');
    assert.equal((await aliasedPin({ placeable: async () => 1, knownHosts: async () => { throw sqlstate('42883'); } })).exitCode, 76, 'and a queue that cannot check it refuses the pin');
    assert.equal((await aliasedPin({ placeable: async () => 1, knownHosts: async () => ['a1'] }, ['browser'])).route, 'local', 'an unpinned ticket is not held to the check');
    const pinned = await placeForPull({ ...base, placement: undefined, requiresTags: ['host:a1'], servicesFor: () => services({ placeable: async () => 1 }) });
    assert.equal(pinned.route, 'pull', 'a ticket pinned to a runner is queued, never run here, though this host could run it');
  },

  'a v3 envelope must name a consistent placement: a platform with no class, a non-canonical class or list, or nothing at all is refused, and a placed envelope never selects the short enqueue': async (load, t) => {
    const { createEnvelope } = await load('pull-envelope.js');
    const { isPlacementRecord } = await load('placement.js');
    const { enqueueArgs } = await load('pull-enqueue.js');
    const good = { capabilityClass: 'linux+browser', classPlatform: 'linux', classTags: ['browser'], avoidHosts: ['a', 'b'] };
    assert.equal(isPlacementRecord(good), true);
    assert.equal(isPlacementRecord({ capabilityClass: null, classPlatform: null, classTags: [], avoidHosts: ['mac'] }), true, 'an avoid-only placement');
    const bad = [
      { ...good, capabilityClass: null },
      { ...good, classPlatform: 'darwin' },
      { ...good, classTags: [] },
      { ...good, capabilityClass: 'linux+b+a', classTags: ['b', 'a'] },
      { ...good, avoidHosts: ['b', 'a'] },
      { ...good, avoidHosts: ['a', 'a'] },
      { ...good, avoidHosts: ['Bad Host'] },
      { capabilityClass: null, classPlatform: 'linux', classTags: [], avoidHosts: [] },
      { capabilityClass: null, classPlatform: null, classTags: [], avoidHosts: [] },
      { capabilityClass: null, classPlatform: null, classTags: [], avoidHosts: [1] },
    ];
    for (const record of bad) assert.equal(isPlacementRecord(record), false, JSON.stringify(record));
    for (const record of bad) {
      const root = freshEnv().state;
      ensureStateDirs(root);
      await assert.rejects(createEnvelope(root, { ...FIELDS, placementRequest: record }), /not a placement/);
    }
    const args = enqueueArgs({ ...FIELDS, snapshot: SNAPSHOT, placementRequest: good });
    const { createQueueClient: create } = await load('queue-client.js');
    const sent = [];
    const connectClient = async () => ({ on() {}, connection: { stream: { destroy() {} } }, end: async () => {}, query: async (sql, values) => { sent.push(values); return { rows: [{ v: 'ok' }] }; } });
    const queue = create({ url: QUEUE_URL, ...secretFiles(t), connectClient });
    await queue.enqueueFenced({ expectRef: '1.0', ...args, capabilityClass: undefined, avoidHosts: [] });
    assert.equal(sent[0].length, 22, 'the long form even when every named field is empty, because the envelope is placed');
  },

  'an unconstrained request adopts any holder and only a placed one needs the exact placement': async (load) => {
    const { adoptsPlacement } = await load('placement.js');
    assert.equal(adoptsPlacement(PLACEMENT, null), true);
    assert.equal(adoptsPlacement(null, null), true);
    assert.equal(adoptsPlacement(PLACEMENT, PLACEMENT), true);
    assert.equal(adoptsPlacement(null, PLACEMENT), false);
    assert.equal(adoptsPlacement({ ...PLACEMENT, avoidHosts: ['mac'] }, PLACEMENT), false);
  },

  'the detached wait of a duplicate supervisor (78) follows the original through its ack and a duplicate that never gets an answer times out 75': async (load) => {
    const { awaitKeyedEnqueue } = await load('keyed-enqueue.js');
    const { enqueueAckFile } = await load('pull-enqueue.js');
    const { atomicWriteJson } = await load('state.js');
    const fs = await import('node:fs');
    const path = await import('node:path');
    const wait = (state, over) => awaitKeyedEnqueue({ root: state, id: ID, resultPath: path.join(state, 'none.json'), timeoutMs: 600, keyed: false, supervisorEnded: Promise.resolve({ code: 78, signal: null }), ...over });
    const first = freshEnv().state;
    ensureStateDirs(first);
    setTimeout(() => {
      fs.mkdirSync(path.dirname(enqueueAckFile(first, ID)), { recursive: true });
      atomicWriteJson(enqueueAckFile(first, ID), { ticketId: ID, state: 'queued', host: null });
    }, 150);
    assert.deepEqual(await wait(first), { id: ID }, 'the retry followed the original to its ack');
    const silent = freshEnv().state;
    ensureStateDirs(silent);
    const answer = await wait(silent, { timeoutMs: 200 });
    assert.deepEqual([answer.exitCode, answer.timedOut], [75, true]);
    const realExit90 = freshEnv().state;
    ensureStateDirs(realExit90);
    setTimeout(() => {
      fs.mkdirSync(path.dirname(enqueueAckFile(realExit90, ID)), { recursive: true });
      atomicWriteJson(enqueueAckFile(realExit90, ID), { ticketId: ID, state: 'queued', host: null });
    }, 50);
    assert.deepEqual(await wait(realExit90, { supervisorEnded: Promise.resolve({ code: 90, signal: null }) }), { id: ID }, 'a command that exits 90 is not a placement signal');
  },

  'one deadline bounds the alias probe, the key lookup, the teardown and the waits: each call gets the instant, a wait gets what is left read once, and none or 0 is no deadline': async (load) => {
    const { timeoutBudget } = await load('run-budget.js');
    let clock = 1000;
    const budget = timeoutBudget(3000, 1000, () => clock);
    assert.deepEqual([budget.bounded, budget.left(), budget.expired()], [true, 3000, false]);
    assert.deepEqual(budget.limits(2000, 3000), { attempts: 1, connectTimeoutMs: 2000, queryTimeoutMs: 3000, deadlineAt: 4000 });
    clock += 2500;
    assert.deepEqual(budget.waitLeft(), { expired: false, timeoutMs: 500 });
    clock += 500;
    assert.deepEqual([budget.expired(), budget.waitLeft()], [true, { expired: true }]);
    for (const none of [undefined, 0]) {
      const open = timeoutBudget(none, 0, () => 1e12);
      assert.deepEqual([open.bounded, open.expired(), open.left(), open.limits(1, 1), open.waitLeft()], [false, false, null, undefined, { expired: false, timeoutMs: undefined }]);
    }
    const reads = [1, 0];
    const boundary = timeoutBudget(5, 0, () => 5 - reads.shift());
    assert.deepEqual(boundary.waitLeft(), { expired: false, timeoutMs: 1 }, 'one clock read decides: 1 ms left is a wait of 1 ms, never 0 (no deadline)');
    assert.equal(reads.length, 1, 'the clock was read once');
  },

  'a queue call under a deadline lets the query use what connecting left, and cuts off a peer that stalls during shutdown while still returning the row': async (load) => {
    const { createQueueClient: create } = await load('queue-client.js');
    const fs = await import('node:fs');
    const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
    const files = secretFiles({ after() {} });
    let destroyed = 0;
    const stub = (queryMs, endsMs) => async () => ({
      on() {},
      connection: { stream: { destroy() { destroyed += 1; } } },
      query: async (request) => {
        const limit = request.query_timeout ?? 15_000;
        await sleep(Math.min(queryMs, limit));
        if (queryMs > limit) throw Object.assign(new Error('Query read timeout'), { code: 'ETIMEDOUT' });
        return { rows: [{ v: 'answer' }] };
      },
      end: () => (endsMs === Infinity ? new Promise(() => {}) : sleep(endsMs)),
    });
    const callWith = (connectClient, deadlineIn) => create({ url: QUEUE_URL, ...files, connectClient }).knownHosts({ attempts: 1, connectTimeoutMs: 2000, queryTimeoutMs: 3000, deadlineAt: Date.now() + deadlineIn });
    assert.equal(await callWith(stub(1400, 0), 2000), 'answer', 'a 1.4 s query under a 2 s deadline is not cut at half of it');
    await assert.rejects(callWith(stub(2500, 0), 2000), /Query read timeout/, 'a query that cannot fit is still cut at the deadline');
    const startedAt = Date.now();
    assert.equal(await Promise.race([callWith(stub(10, Infinity), 600), sleep(4000).then(() => assert.fail('the caller was held past its deadline by a stalled shutdown'))]), 'answer', 'the row received is returned');
    assert.ok(Date.now() - startedAt < 1500, 'a peer that stalls on shutdown does not hold the caller past the deadline');
    assert.equal(destroyed >= 1, true, 'the stalled socket was destroyed');
    await assert.rejects(callWith(stub(10, 0), -5), /deadline passed/);
    assert.ok(fs);
  },

  'a deadline read as 1 ms left never reaches the connector as a 0 (no) connect timeout': async (load, t) => {
    const { createQueueClient: create } = await load('queue-client.js');
    const files = secretFiles(t);
    const deadlineAt = 1_000_000;
    const realNow = Date.now;
    let reads = 0;
    // the first read sees 1 ms left; every later read sees the deadline itself, so a second read would compute 0
    Date.now = () => (reads++ === 0 ? deadlineAt - 1 : deadlineAt);
    let seen;
    try {
      const connectClient = async (config) => {
        seen = config;
        return { on: () => {}, query: async () => ({ rows: [{ v: 'answer' }] }), end: async () => {}, connection: { stream: { destroy: () => {} } } };
      };
      await create({ url: QUEUE_URL, ...files, connectClient }).knownHosts({ attempts: 1, connectTimeoutMs: 2000, queryTimeoutMs: 3000, deadlineAt }).catch(() => {});
    } finally {
      Date.now = realNow;
    }
    assert.ok(seen, 'the connector was called');
    const connectTimeout = seen.connectionTimeoutMillis ?? seen.connectTimeoutMs;
    assert.ok(connectTimeout > 0, `the connect timeout handed to pg is positive (got ${connectTimeout})`);
  },

  'the detached wait of an unkeyed ticket that timed out hands back its id and says wait, never retry': async (load) => {
    const { awaitKeyedEnqueue } = await load('keyed-enqueue.js');
    const { state } = freshEnv();
    ensureStateDirs(state);
    const never = new Promise(() => {});
    const answer = await awaitKeyedEnqueue({ root: state, id: ID, resultPath: `${state}/none.json`, supervisorEnded: never, timeoutMs: 30, keyed: false });
    assert.deepEqual([answer.exitCode, answer.timedOut], [75, true]);
    assert.match(answer.note, new RegExp(`lane wait ${ID}`));
    assert.doesNotMatch(answer.note, /retry/);
    const keyed = await awaitKeyedEnqueue({ root: state, id: ID, resultPath: `${state}/none.json`, supervisorEnded: never, timeoutMs: 30 });
    assert.match(keyed.note, /retry the same key/);
  },

};

const CANARIES = [
  ['pull-enqueue.js', ['envelope.pinCompare === true ? { placed: true } : {}),', '{}),'], 'a keyed submission pinned to a runner sends the long form, so a queue that cannot compare the pin refuses it 76 instead of adopting a holder unverified; an unkeyed pin is unchanged', null],
  ['placement.js', ['avoid_hosts: placement?.avoidHosts ?? [], pin_tags: pinTags });', 'avoid_hosts: placement?.avoidHosts ?? [], pin_tags: [] });'], 'ld_placeable, ld_placeable_detail and ld_ticket_by_key keep their short calls for an unconstrained ticket and take the long ones for a placed one; knownHosts asks for no arguments', null],
  ['placement.js', ['export const isPullOnly = (ticket) => Boolean(ticket?.dispatchKey) || isPlaced(ticket);', 'export const isPullOnly = (ticket) => Boolean(ticket?.dispatchKey);'], 'samePlacement compares the two canonical values, a pin to a runner is pull-only too, and an owner view reads as the placement it carries', null],
  ['placement.js', ['isConstrained(ticket?.placementRequest) || isPinnedToHost(ticket?.remote?.requiresTags ?? []);', 'isConstrained(ticket?.placementRequest);'], 'samePlacement compares the two canonical values, a pin to a runner is pull-only too, and an owner view reads as the placement it carries', null],
  ['placement.js', ['if (contradiction !== undefined) throw new PlacementUsageError(', 'if (false) throw new PlacementUsageError('], 'a malformed host, a runner both pinned and avoided and an alias to a malformed id are usage errors', null],
  ['pull-placement.js', ['const constrained = placed || isPinnedToHost(requiresTags);', 'const constrained = placed;'], 'a placed ticket is never routed local or push: the queue decides, an alias that shadows a runner is refused 64, and an unreachable queue is not a refusal', null],
  ['pull-envelope.js', ['const versionOf = (envelope) => (envelope.placementRequest !== undefined || envelope.pinCompare === true ? PLACED_ENVELOPE_VERSION : envelope.dispatchKey === undefined ? ENVELOPE_VERSION : KEYED_ENVELOPE_VERSION);', 'const versionOf = (envelope) => (envelope.dispatchKey === undefined ? ENVELOPE_VERSION : KEYED_ENVELOPE_VERSION);'], 'an envelope that carries a placement is version 3, keyed or not, and a reader that accepts only 1 and 2 refuses it instead of enqueueing without it', null],
  ['queue-client.js', ['const trailing = placed ? [true,', 'const trailing = false ? [true,'], 'the queue client never trims a placement off the enqueue: either one sends the long form, an unconstrained one the short form', null],
  ['pull-enqueue.js', ['(args.placed === true ? placementRefusal(err) : null) ?? ', ''], 'a queue that does not know placement, an unknown host and a placement mismatch each end a placed submission 76 before anything is queued, unkeyed too, and a replay decides again without sending', null],
  ['pull-placement.js', ['if (constrained) return { route: \'pull\', services };', ''], 'a placed ticket is never routed local or push: the queue decides, an alias that shadows a runner is refused 64, and an unreachable queue is not a refusal', null],
  ['pull-placement.js', ['const shadow = aliasesApplied.find((alias) => known.includes(alias));', 'const shadow = undefined;'], 'a placed ticket is never routed local or push: the queue decides, an alias that shadows a runner is refused 64, and an unreachable queue is not a refusal', null],
  ['config.js', ['assert(!targets.has(alias),', 'assert(true,'], 'hostAliases is validated: a key must be lower-case, a value a runner id, and no key may be another alias value', null],
  ['keyed-enqueue.js', ['timedOut: true, ', ''], 'the detached wait of an unkeyed ticket that timed out hands back its id and says wait, never retry', null],
  ['placement.js', ['export const adoptsPlacement = (held, requested) => requested == null || samePlacement(held, requested);', 'export const adoptsPlacement = (held, requested) => samePlacement(held, requested);'], 'an unconstrained request adopts any holder and only a placed one needs the exact placement', null],
  ['placement.js', ['&& hostsOk && constrained;', '&& hostsOk;'], 'a v3 envelope must name a consistent placement: a platform with no class, a non-canonical class or list, or nothing at all is refused, and a placed envelope never selects the short enqueue', null],
  ['queue-client.js', ['const placed = namedPlaced || ', 'const placed = '], 'a v3 envelope must name a consistent placement: a platform with no class, a non-canonical class or list, or nothing at all is refused, and a placed envelope never selects the short enqueue', null],
  ['keyed-enqueue.js', ['if (ended !== null && ended.code !== DUPLICATE_SUBMISSION_EXIT) return', 'if (ended !== null) return'], 'the detached wait of a duplicate supervisor (78) follows the original through its ack and a duplicate that never gets an answer times out 75', null],
  ['run-budget.js', ['return ms <= 0 ? { expired: true }', 'return ms < 0 ? { expired: true }'], 'one deadline bounds the alias probe, the key lookup, the teardown and the waits: each call gets the instant, a wait gets what is left read once, and none or 0 is no deadline', null],
  ['queue-client.js', ['if ((await Promise.race([client.end().then(() => \'ended\', () => \'ended\'), expired])) === \'expired\') client.connection?.stream?.destroy();', 'await client.end();'], 'a queue call under a deadline lets the query use what connecting left, and cuts off a peer that stalls during shutdown while still returning the row', null],
  ['queue-client.js', ['Math.min(timeouts.queryTimeoutMs ?? QUEUE_QUERY_TIMEOUT_MS, deadlineAt - Date.now())', 'Math.floor((deadlineAt - Date.now()) / 2)'], 'a queue call under a deadline lets the query use what connecting left, and cuts off a peer that stalls during shutdown while still returning the row', null],
  ['queue-client.js', ['connectTimeoutMs: Math.min(timeouts.connectTimeoutMs ?? QUEUE_CONNECT_TIMEOUT_MS, left)', 'connectTimeoutMs: Math.min(timeouts.connectTimeoutMs ?? QUEUE_CONNECT_TIMEOUT_MS, deadlineAt - Date.now())'], 'a deadline read as 1 ms left never reaches the connector as a 0 (no) connect timeout', null],
];

for (const [name, scenario] of Object.entries(SCENARIOS)) test(name, (t) => scenario(realSrc, t));

for (const [file, mutation, name] of CANARIES) {
  test(`canary (${file}): with "${mutation[0].slice(0, 60)}" mutated, "${name.slice(0, 70)}" fails`, async (t) => {
    await assertCanaryFails(file, mutation, (load) => SCENARIOS[name](load, t), /^(Error: )?42883|^42883|QueueError|Query read timeout/);
  });
}
