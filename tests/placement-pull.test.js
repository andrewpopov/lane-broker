// @requires pg
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { freshEnv } from './helpers.js';
import { definePullSuite, pullFixture } from './helpers/pull-fixture.js';
import { downgradeToV14, logins, openRepoMode, tid } from './lane-dispatch-fixture.js';

/** PKG-439: a placed envelope through the pull poller against a disposable queue: what is stored, and how an unplaceable ticket is reported. */

const PLACEMENT = { capabilityClass: 'win32', classPlatform: 'win32', classTags: [], avoidHosts: ['a2'] };

async function withBrokerEnv(state, fn) {
  const { home } = freshEnv();
  const previous = { home: process.env.LANE_BROKER_HOME, state: process.env.LANE_BROKER_STATE };
  Object.assign(process.env, { LANE_BROKER_HOME: home, LANE_BROKER_STATE: state });
  try {
    return await fn();
  } finally {
    for (const [name, value] of [['LANE_BROKER_HOME', previous.home], ['LANE_BROKER_STATE', previous.state]]) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }
}

const SCENARIOS = {
  'a placed envelope is enqueued with its placement, and the poller copies why no runner can take it into the attempt until one can': async (load, w, t) => {
    const { collectStatus, renderStatusText } = await load('status.js');
    const fx = await pullFixture(t, w, { load, id: tid(1) });
    fx.envelopeFields.placementRequest = PLACEMENT;
    await fx.enqueue();
    const row = await fx.row();
    assert.deepEqual([row.capability_class, row.class_platform, row.avoid_hosts], ['win32', 'win32', ['a2']]);
    await fx.step();
    assert.equal(fx.pull().unplaceable, 'class', 'no principal runs win32');
    const status = await withBrokerEnv(fx.state, () => collectStatus({}));
    assert.equal(status.remote.find((r) => r.id === fx.id).pullUnplaceable, 'class');
    assert.match(renderStatusText(status), new RegExp(`${fx.id}.*pull.*stage=QUEUED queued \\(unplaceable: class\\)`));
    await openRepoMode(w, logins.a1);
    await (await w.su()).query("UPDATE lane_dispatch.principals SET platform = 'win32' WHERE host = 'a1'");
    await fx.step();
    assert.equal(fx.pull().unplaceable, null, 'a principal of the class exists now (a1 takes the repo-less ticket once it is open)');
    const after = await withBrokerEnv(fx.state, () => collectStatus({}));
    assert.doesNotMatch(renderStatusText(after), /unplaceable/);
    assert.equal((await fx.row()).state, 'queued', 'the ticket stayed queued throughout');
  },

  'a committed enqueue whose reply was dropped is recovered as the one row it made, with its placement': async (load, w, t) => {
    const fx = await pullFixture(t, w, { load, id: tid(5) });
    fx.envelopeFields.placementRequest = { capabilityClass: 'linux', classPlatform: 'linux', classTags: [], avoidHosts: ['x'] };
    const sends = [];
    const dropping = { ...fx.queue, enqueueFenced: async (args) => { sends.push('dropping'); await fx.queue.enqueueFenced(args); throw Object.assign(new Error('connection reset'), { name: 'QueueError' }); } };
    const counting = { ...fx.queue, enqueueFenced: async (args) => { sends.push('real'); return fx.queue.enqueueFenced(args); } };
    await fx.prepare();
    await fx.step({ queue: dropping }).catch(() => {});
    const rows = async () => (await (await w.su()).query('SELECT id, capability_class, avoid_hosts FROM lane_dispatch.tickets')).rows;
    const expected = [{ id: tid(5), capability_class: 'linux', avoid_hosts: ['x'] }];
    assert.deepEqual(sends, ['dropping'], 'the first send was the one whose reply was lost');
    assert.deepEqual(await rows(), expected, 'it had committed');
    for (let i = 0; i < 3; i++) await fx.step({ queue: counting });
    assert.deepEqual(sends, ['dropping', 'real'], 'the recovery replayed the send once');
    assert.deepEqual(await rows(), expected, 'and found the row it had made');
    assert.ok(fx.pull().enqueue.seenRowAt);
  },

  'a preparation failure caused by a cancel recovers as cancelled 130 after the proof, as the live path publishes it': async (load, w, t) => {
    const fx = await pullFixture(t, w, { load, id: tid(8) });
    fx.envelopeFields.placementRequest = { capabilityClass: null, classPlatform: null, classTags: [], avoidHosts: ['x'] };
    fx.envelopeFields.publication = { refusalExit: 76 };
    await fx.prepare();
    assert.deepEqual(await fx.proveNeverEnqueued({ neverEnqueuedExit: 75, neverEnqueuedCause: 'cancelled' }), { proof: true });
    await fx.killSupervisor();
    await fx.step();
    assert.equal(fx.published().exit, 130);
    assert.equal((await (await w.su()).query('SELECT count(*)::int AS n FROM lane_dispatch.tickets')).rows[0].n, 0);
  },

  'a cancel that landed after an ordinary preparation failure wrote its proof is honoured by recovery as the live publisher does: 130, not 75': async (load, w, t) => {
    const { writeCancelMarkerFile } = await load('state.js');
    const fx = await pullFixture(t, w, { load, id: tid(9) });
    fx.envelopeFields.placementRequest = { capabilityClass: null, classPlatform: null, classTags: [], avoidHosts: ['x'] };
    fx.envelopeFields.publication = { refusalExit: 76 };
    await fx.prepare();
    assert.deepEqual(await fx.proveNeverEnqueued({ neverEnqueuedExit: 75 }), { proof: true });
    writeCancelMarkerFile(fx.state, fx.id);
    await fx.killSupervisor();
    await fx.step();
    assert.equal(fx.published().exit, 130);
  },

  'recovery after a proven never-enqueued placed ticket publishes 75, as the live path does': async (load, w, t) => {
    const fx = await pullFixture(t, w, { load, id: tid(7) });
    fx.envelopeFields.placementRequest = { capabilityClass: null, classPlatform: null, classTags: [], avoidHosts: ['x'] };
    fx.envelopeFields.publication = { refusalExit: 76 };
    await fx.prepare();
    assert.deepEqual(await fx.proveNeverEnqueued({ neverEnqueuedExit: 75 }), { proof: true });
    await fx.killSupervisor();
    await fx.step();
    assert.equal(fx.published().exit, 75);
    assert.equal((await (await w.su()).query('SELECT count(*)::int AS n FROM lane_dispatch.tickets')).rows[0].n, 0);
  },

  'a v2 keyed and pinned envelope is recovered with its original arity against a queue below 015: the committed ticket is adopted, not refused 76': async (load, w, t) => {
    await downgradeToV14(w);
    const fx = await pullFixture(t, w, { load, id: tid(6) });
    Object.assign(fx.envelopeFields, { requiresTags: ['host:a1'], dispatchKey: 'train:r:6:1' });
    const sends = [];
    const dropping = { ...fx.queue, enqueueFenced: async (args) => { sends.push('dropping'); await fx.queue.enqueueFenced(args); throw Object.assign(new Error('connection reset'), { name: 'QueueError' }); } };
    const counting = { ...fx.queue, enqueueFenced: async (args) => { sends.push('real'); return fx.queue.enqueueFenced(args); } };
    await fx.prepare();
    assert.equal(JSON.parse(fs.readFileSync((await load('pull-envelope.js')).envelopeFile(fx.state, tid(6)), 'utf8')).v, 2, 'the envelope is the PKG-438 v2 one');
    await fx.step({ queue: dropping }).catch(() => {});
    for (let i = 0; i < 3; i++) await fx.step({ queue: counting });
    assert.deepEqual(sends, ['dropping', 'real'], 'the recovery replayed the send once, with an arity the 014 queue has');
    assert.equal((await (await w.su()).query('SELECT count(*)::int AS n FROM lane_dispatch.tickets')).rows[0].n, 1);
    assert.ok(!fx.published(), 'nothing was refused or published while the ticket is live');
    assert.ok(fx.pull().enqueue.seenRowAt);
  },

  'an unconstrained ticket keeps no placement and reports no reason while a runner can take it': async (load, w, t) => {
    const fx = await pullFixture(t, w, { load, id: tid(2) });
    await fx.enqueue();
    const row = await fx.row();
    assert.deepEqual([row.capability_class, row.avoid_hosts], [null, []]);
    await fx.step();
    assert.equal(fx.pull().unplaceable ?? null, null);
  },
};

const CANCELLED = 'a preparation failure caused by a cancel recovers as cancelled 130 after the proof, as the live path publishes it';
const LATECANCEL = 'a cancel that landed after an ordinary preparation failure wrote its proof is honoured by recovery as the live publisher does: 130, not 75';
const NEVER = 'recovery after a proven never-enqueued placed ticket publishes 75, as the live path does';
const REPLY = 'a committed enqueue whose reply was dropped is recovered as the one row it made, with its placement';
const V2PIN = 'a v2 keyed and pinned envelope is recovered with its original arity against a queue below 015: the committed ticket is adopted, not refused 76';
const FIRST = 'a placed envelope is enqueued with its placement, and the poller copies why no runner can take it into the attempt until one can';
const CANARIES = [
  [V2PIN, 'pull-enqueue.js', ['envelope.pinCompare === true ? { placed: true } : {}', "envelope.dispatchKey !== undefined && envelope.requiresTags.some((tag) => tag.startsWith('host:')) ? { placed: true } : {}"], null, null],
  [FIRST, 'status.js', ["${r.pullUnplaceable ? ` queued (unplaceable: ${r.pullUnplaceable})` : ''}", ''], null, null],
  [REPLY, 'pull-enqueue.js', ['view = await queue.enqueueFenced({ expectRef: ref, ...args });', 'view = await queue.enqueueFenced({ expectRef: ref, ...args, ...(intent.attempts.length > 0 ? { id: \'00000000-0000-4000-8000-0000000000ff\' } : {}) });'], null, null],
  [CANCELLED, 'pull-ticket.js', ["pull.neverEnqueuedCause === 'cancelled' || isCancelled(run.root, run.id) ?", 'isCancelled(run.root, run.id) ?'], null, null],
  [LATECANCEL, 'pull-ticket.js', ["pull.neverEnqueuedCause === 'cancelled' || isCancelled(run.root, run.id) ?", "pull.neverEnqueuedCause === 'cancelled' ?"], null, null],
  [NEVER, 'pull-ticket.js', ['exit: pull.neverEnqueuedExit ?? ', 'exit: '], null, null],
  ['a placed envelope is enqueued with its placement, and the poller copies why no runner can take it into the attempt until one can', 'pull-ticket.js',
    ["if (unplaceable !== (attempt.pull.unplaceable ?? null)) await persistPull(run, { unplaceable });", ''], null, /no principal runs win32|unplaceable|expected/i],
];

definePullSuite('placed pull tickets: stored placement and the unplaceable reason', SCENARIOS, CANARIES.map(([name, file, mutation, expected, pattern]) => [name, file, mutation, expected, pattern]));
