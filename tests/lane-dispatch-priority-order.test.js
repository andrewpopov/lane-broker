// @requires pg
// PKG-643: a high-priority ticket goes before an hour-old medium one, which ties it only at starve_horizon_s, and highs go oldest first from high_fifo_s.
import { describe, test, before, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { pgSkipOption } from './lane-db-harness.js';
import { startDispatchCluster, World, logins, enqueue, claim, setNow, tid } from './lane-dispatch-fixture.js';

const T0 = Date.parse('2030-01-01T00:00:00Z');
const MINUTE = 60_000;
const MEDIUM = 5;
const HIGH = 8;

const enqueueAt = async (w, minutes, id, options) => {
  await setNow(w, new Date(T0 + minutes * MINUTE).toISOString());
  await enqueue(await w.as(logins.s1), tid(id), options);
};
const claimAt = async (w, minutes, options) => {
  await setNow(w, new Date(T0 + minutes * MINUTE).toISOString());
  return claim(await w.as(logins.a1), options);
};

/** a1 holds one 2-core claim, an hour-old medium of `cpu` cores waits, and 6 of 12 cores are free for it and a fresh 4-core ticket. */
const heldRunner = async (w, { cpu, smallPriority }) => {
  await enqueueAt(w, 0, 9, { cpu: 2 });
  await claimAt(w, 0, { cpu: 12, capacity: 12 });
  await enqueueAt(w, 0, 1, { cpu, priority: MEDIUM });
  await enqueueAt(w, 61, 2, { cpu: 4, priority: smallPriority });
  return claimAt(w, 61, { cpu: 6, capacity: 12 });
};

const YOUNG_HIGH = 'an hour-old medium waits behind a 12-minute-old high for one free slot';
const NO_HOLD = 'no cores are held for an hour-old medium that does not fit while a high that fits waits';
const HOLD = 'cores are still held for an hour-old medium against a medium that fits';
const STARVED = 'a medium that has waited 3 hours is claimed before a fresh high, and not a minute sooner';
const OLDEST = 'two aged mediums go oldest first, before scarcity';
const RELEASE = 'priority 9 goes before a 3-hour-old medium';
const HIGH_FIFO = 'two highs that have waited over 10 minutes go oldest first, before scarcity';
const HIGH_FRESH = 'two highs under 10 minutes go by scarcity';
const HIGH_FIFO_AT_10 = 'a high that has waited exactly 10 minutes goes before a younger, scarcer one';
const STARVED_OVER_HIGH = 'a 3-hour-old medium goes before a high that has waited 15 minutes';

/** An older high every host can run and a newer one only a1 can run; a1 claims at `minutes`. */
const twoHighs = async (w, minutes) => {
  await enqueueAt(w, 0, 1, { priority: 7 });
  await enqueueAt(w, 1, 2, { priority: 7, tags: ['fast'] });
  return claimAt(w, minutes);
};

const GUARDS = {
  [YOUNG_HIGH]: async (w) => {
    await enqueueAt(w, 0, 1, { priority: MEDIUM });
    await enqueueAt(w, 49, 2, { priority: HIGH });
    assert.equal((await claimAt(w, 61)).id, tid(2));
  },

  [NO_HOLD]: async (w) => {
    assert.equal((await heldRunner(w, { cpu: 8, smallPriority: HIGH })).id, tid(2));
  },

  [HOLD]: async (w) => {
    assert.deepEqual(await heldRunner(w, { cpu: 8, smallPriority: MEDIUM }), { status: 'none', reserved_for: tid(1) });
  },

  [STARVED]: async (w) => {
    await enqueueAt(w, 0, 1, { priority: MEDIUM });
    await enqueueAt(w, 1, 2, { priority: MEDIUM });
    await enqueueAt(w, 179, 3, { priority: HIGH });
    assert.equal((await claimAt(w, 179)).id, tid(3), 'at 2 h 59 min the high still goes first');
    await enqueueAt(w, 180, 4, { priority: HIGH });
    assert.equal((await claimAt(w, 180)).id, tid(1));
  },

  [OLDEST]: async (w) => {
    await enqueueAt(w, 0, 1, { priority: MEDIUM });
    await enqueueAt(w, 1, 2, { priority: MEDIUM, tags: ['fast'] });
    assert.equal((await claimAt(w, 62)).id, tid(1), 'the newer one is scarcer (only a1 can run it), so only age puts the older first');
  },

  [RELEASE]: async (w) => {
    await enqueueAt(w, 0, 1, { priority: MEDIUM });
    await enqueueAt(w, 181, 2, { priority: 9 });
    assert.equal((await claimAt(w, 181)).id, tid(2));
  },

  [HIGH_FIFO]: async (w) => {
    assert.equal((await twoHighs(w, 12)).id, tid(1));
  },

  [HIGH_FRESH]: async (w) => {
    assert.equal((await twoHighs(w, 9)).id, tid(2));
  },

  [HIGH_FIFO_AT_10]: async (w) => {
    assert.equal((await twoHighs(w, 10)).id, tid(1));
  },

  [STARVED_OVER_HIGH]: async (w) => {
    await enqueueAt(w, 0, 1, { priority: MEDIUM });
    await enqueueAt(w, 165, 2, { priority: HIGH, tags: ['fast'] });
    assert.equal((await claimAt(w, 180)).id, tid(1));
  },
};

const CANARIES = [
  [YOUNG_HIGH, 'RETURN 10800;', 'RETURN 3600;'],
  [NO_HOLD, 'RETURN 10800;', 'RETURN 3600;'],
  [HOLD, "      RETURN jsonb_build_object('status', 'none', 'reserved_for', v_head.id);", ''],
  [STARVED, 'RETURN 10800;', 'RETURN 360000;'],
  [OLDEST, 'v_age) >= 1.99', 'v_age) >= 2.0'],
  [RELEASE, 'WHEN p_priority >= 9 THEN 100', 'WHEN p_priority >= 9 THEN -1'],
  [HIGH_FIFO, 'RETURN 600;', 'RETURN 360000;'],
  [HIGH_FRESH, 'RETURN 600;', 'RETURN 0;'],
  [HIGH_FIFO_AT_10, 'RETURN 600;', 'RETURN 660;'],
  [STARVED_OVER_HIGH, 'RETURN 10800;', 'RETURN 360000;'],
];

describe('lane_dispatch claim order for high priority against aged work (PKG-643) on a disposable Postgres', { skip: pgSkipOption, timeout: 900000 }, () => {
  let cluster;
  before(async () => { cluster = await startDispatchCluster(); });
  after(async () => { await cluster?.closeClients(); cluster?.stop(); });
  afterEach(() => cluster.closeClients());

  for (const [name, scenario] of Object.entries(GUARDS)) {
    test(name, async () => scenario(await World.create(cluster)));
  }

  for (const [name, from, to] of CANARIES) {
    test(`canary: with "${from.trim().slice(0, 50)}" mutated, "${name}" fails`, async (t) => {
      let failure;
      await GUARDS[name](await World.create(cluster, { mutate: [from, to] })).catch((err) => { failure = err; });
      assert.ok(failure, `"${name}" still passed with the guard removed, so it proves nothing`);
      t.diagnostic(`failed as expected: ${String(failure.message).split('\n')[0]}`);
    });
  }
});
