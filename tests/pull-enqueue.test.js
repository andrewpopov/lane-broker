// @requires pg
import { describe, test, before, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import { createAttempt, readAttempt, updateAttempt } from '../src/attempts.js';
import { enqueueOnce, enqueueArgs, ENQUEUE_CROSSED_RESTORE, ENQUEUE_PAST_RETENTION } from '../src/pull-enqueue.js';
import { createEnvelope, readEnvelope, recordSnapshot, withTicketLock } from '../src/pull-envelope.js';
import { ensureStateDirs, paths } from '../src/state.js';
import { freshEnv } from './helpers.js';
import { recordFsyncs } from './helpers/fsync-recorder.js';
import { harnessClient } from './helpers/queue-fixture.js';
import { assertCanaryFails } from './helpers/mutant-module.js';
import { pgSkipOption } from './lane-db-harness.js';
import { startDispatchCluster, World, logins, call, claim, start, simulateRestore, tid } from './lane-dispatch-fixture.js';

/** BRAIN-1036 R4: the enqueue intent protocol (rev 3 N1) against a disposable Postgres, with the restore emulated as T23 does. */

const ID = tid(1);
const SNAPSHOT = { key: `streams/${ID}-0-abc.gz`, sha256: 'abc', bytes: 10, blobs: [] };
const LOST_RESPONSE = new Error('response lost');

async function preparedTicket() {
  const { state } = freshEnv();
  ensureStateDirs(state);
  const attempt = await createAttempt(state, ID);
  await createEnvelope(state, {
    logicalId: ID, binding: { protocol: 1, ticketId: ID, generation: 0, manifestHash: 'mh' }, header: { protocol: 1, ticketId: ID, argv: ['true'] },
    repoKey: 'repoA', lane: 'test', laneKey: 'repoA:test', cpuCores: 1, memoryBytes: 1000, requiresTags: [], priority: 0,
  });
  await recordSnapshot(state, ID, SNAPSHOT);
  return { state, generation: attempt.generation };
}

/** Wraps a queue so a test can crash around the send: `before` runs ahead of it, `after` once the call has really committed. */
function instrumented(queue, { beforeRef, before, after } = {}) {
  const calls = { refs: 0, sends: [] };
  return {
    calls,
    queueRef: async () => {
      calls.refs += 1;
      await beforeRef?.();
      return queue.queueRef();
    },
    enqueueFenced: async (args) => {
      calls.sends.push(args);
      await before?.(args);
      const view = await queue.enqueueFenced(args);
      await after?.(view);
      return view;
    },
  };
}

const emulateRestore = async (w) => {
  await (await w.su()).query('DELETE FROM lane_dispatch.tickets WHERE id = $1', [ID]);
  await simulateRestore(w);
};
const rowCount = async (w) => (await (await w.su()).query('SELECT count(*)::int AS n FROM lane_dispatch.tickets WHERE id = $1', [ID])).rows[0].n;
const intent = (state) => readAttempt(state, ID).pull.enqueue;
const dropResponse = () => { throw LOST_RESPONSE; };
const startRunner = async (w) => start(await w.as(logins.a1), await claim(await w.as(logins.a1)));

const SCENARIOS = {
  'a replay after a lost response reuses the same ref and gets the same row': async (w, t) => {
    const { state, generation } = await preparedTicket();
    const queue = instrumented(harnessClient(t, w).queue, { after: dropResponse });
    await assert.rejects(enqueueOnce({ root: state, id: ID, generation, queue }), LOST_RESPONSE);
    assert.deepEqual(intent(state).attempts.map((a) => [a.n, a.answer]), [[1, null]], 'the intent stays pending');
    assert.equal(await rowCount(w), 1, 'the send did commit');

    queue.calls.refs = 0;
    const replay = instrumented(harnessClient(t, w).queue);
    const result = await enqueueOnce({ root: state, id: ID, generation, queue: replay });
    assert.equal(result.outcome, 'queued');
    assert.equal(result.view.id, ID);
    assert.equal(replay.calls.refs, 0, 'a replay never reads a fresh ref while an attempt may have been sent');
    assert.equal(replay.calls.sends[0].expectRef, queue.calls.sends[0].expectRef);
    assert.equal(JSON.stringify(replay.calls.sends[0]), JSON.stringify(queue.calls.sends[0]), 'the replay is byte-identical');
    assert.equal(await rowCount(w), 1);
    assert.deepEqual(intent(state).attempts.map((a) => [a.n, a.answer]), [[1, null], [2, 'row']]);
    assert.ok(intent(state).seenRowAt);
    assert.equal((await enqueueOnce({ root: state, id: ID, generation, queue: replay })).view, null, 'once the row is seen nothing is sent again');
    assert.equal(replay.calls.sends.length, 1);
  },

  'a crash after the commit and before the answer is recorded, then a restore, settles lost and inserts nothing': async (w, t) => {
    const { state, generation } = await preparedTicket();
    const crashing = instrumented(harnessClient(t, w).queue, { after: dropResponse });
    await assert.rejects(enqueueOnce({ root: state, id: ID, generation, queue: crashing }), LOST_RESPONSE);
    await startRunner(w);
    await emulateRestore(w);

    const replay = instrumented(harnessClient(t, w).queue);
    assert.deepEqual(await enqueueOnce({ root: state, id: ID, generation, queue: replay }), { outcome: 'lost', reason: ENQUEUE_CROSSED_RESTORE });
    assert.equal(await rowCount(w), 0, 'no new runnable row for that id');
    assert.deepEqual(intent(state).attempts.map((a) => [a.n, a.answer]), [[1, null], [2, 'stale']]);
    assert.deepEqual(await enqueueOnce({ root: state, id: ID, generation, queue: replay }), { outcome: 'lost', reason: ENQUEUE_CROSSED_RESTORE });
    assert.equal(replay.calls.sends.length, 1, 'a lost ticket is never sent again');
    assert.equal(await rowCount(w), 0);
  },

  'a crash between the pending write and the send, then a restore, also settles lost (the accepted cost)': async (w, t) => {
    const { state, generation } = await preparedTicket();
    const crashing = instrumented(harnessClient(t, w).queue, { before: dropResponse });
    await assert.rejects(enqueueOnce({ root: state, id: ID, generation, queue: crashing }), LOST_RESPONSE);
    assert.equal(await rowCount(w), 0, 'nothing was sent');
    await simulateRestore(w);
    const replay = instrumented(harnessClient(t, w).queue);
    assert.deepEqual(await enqueueOnce({ root: state, id: ID, generation, queue: replay }), { outcome: 'lost', reason: ENQUEUE_CROSSED_RESTORE });
    assert.equal(await rowCount(w), 0);
  },

  'a crash before the pending write leaves no trace, so a restore is harmless and the replay queues on a fresh ref': async (w, t) => {
    const { state, generation } = await preparedTicket();
    const crashing = instrumented(harnessClient(t, w).queue, { beforeRef: dropResponse });
    await assert.rejects(enqueueOnce({ root: state, id: ID, generation, queue: crashing }), LOST_RESPONSE);
    assert.equal(readAttempt(state, ID).pull, undefined, 'no intent was written');
    await simulateRestore(w);
    const replay = instrumented(harnessClient(t, w).queue);
    assert.equal((await enqueueOnce({ root: state, id: ID, generation, queue: replay })).outcome, 'queued');
    assert.equal(await rowCount(w), 1);
    assert.equal(replay.calls.refs, 1);
  },

  'a stale answer after only stale attempts refreshes the ref, then queues': async (w, t) => {
    const { state, generation } = await preparedTicket();
    const restoreBetweenRefAndSend = async () => {
      await simulateRestore(w);
      await call(await w.as(logins.s1), 'ld_get', tid(99));
    };
    const racing = instrumented(harnessClient(t, w).queue, { before: restoreBetweenRefAndSend });
    assert.deepEqual(await enqueueOnce({ root: state, id: ID, generation, queue: racing }), { outcome: 'refresh' });
    assert.equal(await rowCount(w), 0);
    const firstRef = intent(state).attempts[0].ref;

    const retry = instrumented(harnessClient(t, w).queue);
    const result = await enqueueOnce({ root: state, id: ID, generation, queue: retry });
    assert.equal(result.outcome, 'queued');
    assert.equal(retry.calls.refs, 1);
    assert.notEqual(retry.calls.sends[0].expectRef, firstRef);
    assert.deepEqual(intent(state).attempts.map((a) => [a.n, a.answer]), [[1, 'stale'], [2, 'row']]);
    assert.equal(await rowCount(w), 1);
  },

  'two concurrent callers, a lost response and a restore: no maybe-sent attempt is dropped and the ticket is not recreated': async (w, t) => {
    const { state, generation } = await preparedTicket();
    let restored;
    const restoredSignal = new Promise((resolve) => { restored = resolve; });
    const committing = instrumented(harnessClient(t, w).queue, {
      after: async () => {
        await emulateRestore(w);
        restored();
        throw LOST_RESPONSE;
      },
    });
    const racing = instrumented(harnessClient(t, w).queue, { beforeRef: () => restoredSignal });
    const [first, second] = await Promise.allSettled([
      enqueueOnce({ root: state, id: ID, generation, queue: committing, lockTimeoutMs: 20_000 }),
      enqueueOnce({ root: state, id: ID, generation, queue: racing, lockTimeoutMs: 20_000 }),
    ]);
    assert.equal(first.status, 'rejected');
    assert.deepEqual(second.value, { outcome: 'lost', reason: ENQUEUE_CROSSED_RESTORE });
    assert.equal(await rowCount(w), 0, 'the second caller did not recreate the ticket on a fresh ref');
    const [pending, ...rest] = intent(state).attempts;
    assert.deepEqual([pending.n, pending.answer], [1, null], 'the maybe-sent attempt survived');
    assert.deepEqual(rest.map((a) => [a.n, a.answer]), [[2, 'stale']]);
    assert.equal(racing.calls.sends[0].expectRef, committing.calls.sends[0].expectRef, 'it reused the maybe-sent ref');
  },

  'a maybe-sent attempt older than the queue row retention settles lost instead of being sent again': async (w, t) => {
    const { state, generation } = await preparedTicket();
    const crashing = instrumented(harnessClient(t, w).queue, { after: dropResponse });
    const sentAt = Date.now();
    await assert.rejects(enqueueOnce({ root: state, id: ID, generation, queue: crashing, now: () => sentAt }), LOST_RESPONSE);
    assert.equal(intent(state).attempts[0].sentAt, sentAt);
    await (await w.su()).query('DELETE FROM lane_dispatch.tickets WHERE id = $1', [ID]);

    const replay = instrumented(harnessClient(t, w).queue);
    const day = 24 * 3_600_000;
    assert.deepEqual(await enqueueOnce({ root: state, id: ID, generation, queue: replay, now: () => sentAt + 8 * day }), { outcome: 'lost', reason: ENQUEUE_PAST_RETENTION });
    assert.equal(replay.calls.sends.length, 0, 'nothing was sent');
    assert.equal(await rowCount(w), 0, 'a pruned row is not recreated');
    assert.equal((await enqueueOnce({ root: state, id: ID, generation, queue: replay, now: () => sentAt + 6 * day })).outcome, 'queued', 'inside the retention it is an ordinary replay');
  },

  'the pending intent is on disk and fsynced before the send leaves': async (w, t) => {
    const { state, generation } = await preparedTicket();
    const rec = recordFsyncs();
    let atSend;
    const spying = instrumented(harnessClient(t, w).queue, {
      before: () => {
        atSend = { intent: intent(state), fsynced: rec.fsyncedPaths().some((p) => p.startsWith(`${paths(state).attempts}${path.sep}.tmp-`)), renamed: rec.indexOf('rename', path.join(paths(state).attempts, `${ID}.json`)), dirFsyncs: rec.events.map((e, i) => (e.op === 'fsync' && e.path === paths(state).attempts ? i : -1)).filter((i) => i >= 0) };
      },
    });
    try {
      await enqueueOnce({ root: state, id: ID, generation, queue: spying });
    } finally {
      rec.stop();
    }
    assert.deepEqual(atSend.intent.attempts.map((a) => [a.n, a.answer]), [[1, null]]);
    assert.equal(atSend.fsynced, true);
    assert.ok(atSend.renamed >= 0);
    assert.ok(atSend.dirFsyncs.some((i) => i > atSend.renamed), 'the attempts directory entry is fsynced after the rename, before the send');
  },
};

describe('enqueue intent against a disposable Postgres', { skip: pgSkipOption, timeout: 600000 }, () => {
  let cluster;
  before(async () => { cluster = await startDispatchCluster(); });
  after(async () => { await cluster?.closeClients(); cluster?.stop(); });
  afterEach(() => cluster.closeClients());

  for (const [name, scenario] of Object.entries(SCENARIOS)) {
    test(name, async (t) => scenario(await World.create(cluster), t));
  }
});

describe('enqueue intent without a database', () => {
  test('an envelope with no snapshot descriptor enqueues nothing', async () => {
    const { state } = freshEnv();
    ensureStateDirs(state);
    const { generation } = await createAttempt(state, ID);
    await createEnvelope(state, {
      logicalId: ID, binding: { protocol: 1, ticketId: ID, generation: 0, manifestHash: 'mh' }, header: {}, repoKey: 'repoA', lane: 'test',
      laneKey: 'k', cpuCores: 1, memoryBytes: 1, requiresTags: [], priority: 0,
    });
    const queue = instrumented({ queueRef: assert.fail, enqueueFenced: assert.fail });
    await assert.rejects(enqueueOnce({ root: state, id: ID, generation, queue }), /no snapshot descriptor/);
    assert.equal(queue.calls.sends.length, 0);
    assert.equal(readAttempt(state, ID).pull, undefined);
  });

  test('an intent that cannot be recorded stops the enqueue before anything is sent', async () => {
    const { state } = await preparedTicket();
    const queue = instrumented({ queueRef: async () => '1.1', enqueueFenced: assert.fail });
    await assert.rejects(enqueueOnce({ root: state, id: ID, generation: 99, queue }), /intent was not recorded/);
    assert.equal(queue.calls.sends.length, 0);
    assert.equal(readAttempt(state, ID).pull, undefined);
  });

  test('the arguments come from the envelope alone', async () => {
    const { state } = await preparedTicket();
    const args = enqueueArgs(readEnvelope(state, ID));
    assert.deepEqual(Object.keys(args).sort(), ['avoidTags', 'binding', 'cpuCores', 'header', 'id', 'lane', 'laneKey', 'memoryBytes', 'priority', 'repoKey', 'requires', 'requiresTags', 'snapshot']);
    assert.equal(args.id, ID);
    assert.deepEqual(args.snapshot, SNAPSHOT);
  });

  test('the lane avoidTags in the envelope are enqueued, and an envelope written before they existed avoids nothing', async () => {
    const { state } = await preparedTicket();
    const envelope = readEnvelope(state, ID);
    assert.deepEqual(enqueueArgs({ ...envelope, avoidTags: ['slow'] }).avoidTags, ['slow']);
    assert.deepEqual(enqueueArgs(envelope).avoidTags, []);
  });

  test('the lane requires in the envelope are enqueued, and an envelope written before they existed requires nothing (BRAIN-1135)', async () => {
    const { state } = await preparedTicket();
    const envelope = readEnvelope(state, ID);
    assert.deepEqual(enqueueArgs({ ...envelope, requires: ['ffmpeg'] }).requires, ['ffmpeg']);
    assert.deepEqual(enqueueArgs(envelope).requires, []);
  });

  test('an elastic lane floor in the envelope is enqueued, and an envelope without one sends none', async () => {
    const { state } = await preparedTicket();
    const envelope = readEnvelope(state, ID);
    assert.equal(enqueueArgs({ ...envelope, minCpuCores: 4 }).minCpuCores, 4);
    assert.equal('minCpuCores' in enqueueArgs(envelope), false);
  });
});

const STAMPED_HEADER = { protocol: 1, ticketId: ID, argv: ['true'], repoName: 'popovlabs/towerpower', brokerVersion: '0.200.0' };
const OLD_HEADER = { protocol: 1, ticketId: ID, argv: ['true'] };

const replayedHeader = async (load, header) => {
  const { state } = freshEnv();
  ensureStateDirs(state);
  await createEnvelope(state, {
    logicalId: ID, binding: { protocol: 1, ticketId: ID, generation: 0, manifestHash: 'mh' }, header, repoKey: 'repoA', lane: 'test', laneKey: 'repoA:test',
    cpuCores: 1, memoryBytes: 1000, requiresTags: [], priority: 0,
  });
  await recordSnapshot(state, ID, SNAPSHOT);
  return (await load('pull-enqueue.js')).enqueueArgs(readEnvelope(state, ID)).header;
};
const REPLAY_SCENARIO = async (load) => {
  assert.deepEqual(await replayedHeader(load, STAMPED_HEADER), STAMPED_HEADER, 'a replay sends the name and version the submit stamped');
  assert.deepEqual(await replayedHeader(load, OLD_HEADER), OLD_HEADER, 'an envelope written before the stamp replays unchanged, with no name added');
};

test('a replayed enqueue sends the header as persisted: the stamped name and version are kept, and an old envelope gains none', async () => {
  await REPLAY_SCENARIO((file) => import(`../src/${file}`));
  await assertCanaryFails('pull-enqueue.js', ['    header: envelope.header,\n', "    header: { ...envelope.header, repoName: 'recomputed/at-replay' },\n"], REPLAY_SCENARIO);
});

describe('enqueue intent locking without a database', () => {
  test('enqueueOnce takes the per-ticket lock: a held lock makes it time out before any read or send', async () => {
    const { state, generation } = await preparedTicket();
    let release;
    const holding = withTicketLock(state, ID, () => new Promise((resolve) => { release = resolve; }));
    const queue = instrumented({ queueRef: assert.fail, enqueueFenced: assert.fail });
    try {
      await assert.rejects(enqueueOnce({ root: state, id: ID, generation, queue, lockTimeoutMs: 100 }), /lock|timed out|timeout/i);
    } finally {
      release();
      await holding;
    }
    assert.equal(queue.calls.refs + queue.calls.sends.length, 0);
    assert.equal(readAttempt(state, ID).pull, undefined);
  });

  test('updateAttempt applies a function patch to the record it reads under its lock', async () => {
    const { state } = freshEnv();
    ensureStateDirs(state);
    const { generation } = await createAttempt(state, ID);
    const bump = () => updateAttempt(state, ID, generation, (current) => ({ counter: (current.counter ?? 0) + 1 }));
    await Promise.all([bump(), bump(), bump()]);
    assert.equal(readAttempt(state, ID).counter, 3);
  });
});

const minProtocolOf = async (load, envelope) => (await load('pull-enqueue.js')).enqueueArgs({ logicalId: ID, snapshot: SNAPSHOT, ...envelope }).minProtocol;
const MIN_PROTOCOL_SCENARIO = async (load) => {
  assert.equal(await minProtocolOf(load, { minProtocol: 2 }), 2, 'an envelope that names a minimum sends it');
  assert.equal(await minProtocolOf(load, {}), undefined, 'one that names none leaves it to the queue default');
};

test('enqueueArgs sends the envelope\'s min_protocol and nothing when the envelope has none; the field is what carries it', async () => {
  await MIN_PROTOCOL_SCENARIO((file) => import(`../src/${file}`));
  await assertCanaryFails('pull-enqueue.js', ['    ...(envelope.minProtocol === undefined ? {} : { minProtocol: envelope.minProtocol }),\n', ''], MIN_PROTOCOL_SCENARIO);
});
