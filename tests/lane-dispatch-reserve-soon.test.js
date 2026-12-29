// @requires pg
// PKG-745: ld_claim keeps room for the head only while that room can come free soon (migration 024, head_fits_soon), on the real functions in Postgres.
import { describe, test, before, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { applyMigrations } from '../src/lane-db.js';
import { pgSkipOption } from './lane-db-harness.js';
import { startDispatchCluster, World, logins, call, enqueue, claim, start, finish, release, liftBackoff, openRepoMode, setNow, tid } from './lane-dispatch-fixture.js';

const T0 = Date.parse('2030-01-01T00:00:00Z');
const at = (ms) => new Date(T0 + ms).toISOString();
const SECOND = 1000;
const MINUTE = 60 * SECOND;
const HOUR = 60 * MINUTE;
const GB = 1e9;
const FOCUS = 'acme/focus';
const MIGRATION = '024-reserve-when-room-comes.sql';

const H = tid(1);   // the head, the big waiting test
const R = tid(2);   // the run in its way
const S = tid(3);   // a small test
const S2 = tid(4);

/** a1 may hold 5 claims, not the fixture's 2. */
async function raise(w) {
  await call(await w.as(logins.admin), 'ld_set_principal', logins.a1, 'agent', 'a1', ['linux', 'fast'], ['repoA'], 5);
}

const a1At = async (w, ms) => {
  await setNow(w, at(ms));
  return w.as(logins.a1);
};

/** Claims as a1 and asserts the ticket it gave. */
async function claimed(w, id, opts) {
  const got = await claim(await w.as(logins.a1), opts);
  assert.equal(got.id, id, `the claim gave ${id}: ${JSON.stringify(got)}`);
  return got;
}

/** A simulation (header laneClass sim), through ld_enqueue itself: the shared enqueue would make an ordinary ticket. */
async function enqueueSim(w, id, { cpu = 1, mem = 1000 } = {}) {
  await call(await w.as(logins.s1), 'ld_enqueue', id, 'repoA', 'test', `lk-${id}`, { protocol: 1 }, { cmd: ['true'], repoName: 'repoA', laneClass: 'sim' }, { key: 'snap', sha256: 'x' },
    [], cpu, mem, 0, 1, true, null, null, [], []);
  assert.equal((await w.ticket(id)).header.laneClass, 'sim');
}

/** The reserve-soon lines the queue sends a1's connection from here on (until the next setNow reopens it). */
async function logLines(w) {
  const a1 = await w.as(logins.a1);
  await a1.query('SET client_min_messages = log');
  const lines = [];
  a1.on('notice', (n) => { if (String(n.message).startsWith('reserve-soon:')) lines.push(n.message); });
  return lines;
}

/**
 * WinTop, 2026-12-28: an 8-processor runner, a 1-processor test R holding 4 GB claimed `runAtMs` and started, a 5 GB head waiting since 0.
 * At 4 hours 2 GB is free and the runner sends 6 GB, free plus R's charge: the head fits the total, not the free room.
 */
async function winTop(w, runAtMs) {
  await raise(w);
  await setNow(w, at(0));
  await enqueue(await w.as(logins.s1), H, { cpu: 2, mem: 5 * GB });
  await setNow(w, at(runAtMs));
  await enqueue(await w.as(logins.s1), R, { cpu: 1, mem: 4 * GB });
  const run = await claimed(w, R, { cpu: 8, mem: 4.5 * GB });
  assert.equal(await start(await w.as(logins.a1), run), true);
  await setNow(w, at(4 * HOUR));
  await enqueue(await w.as(logins.s1), S, { cpu: 1, mem: GB });
  return run;
}
const WINTOP_CLAIM = { cpu: 7, mem: 2 * GB, capacity: 8, capacityMem: 6 * GB };

/** a1 holds O (1 processor) claimed at 0 and Y1, Y2 (1 each) at 100 and 105 minutes; at 110 one processor of 4 is free. */
async function threeRuns(w, headCpu) {
  await raise(w);
  await setNow(w, at(0));
  await enqueue(await w.as(logins.s1), H, { cpu: headCpu });
  await enqueue(await w.as(logins.s1), tid(10), { cpu: 1 });
  await claimed(w, tid(10), { cpu: 1 });
  for (const [n, minute] of [[11, 100], [12, 105]]) {
    await setNow(w, at(minute * MINUTE));
    await enqueue(await w.as(logins.s1), tid(n), { cpu: 1 });
    await claimed(w, tid(n), { cpu: 1 });
  }
  await setNow(w, at(110 * MINUTE));
  await enqueue(await w.as(logins.s1), S, { cpu: 1 });
}

/** An old run R of 3 processors claimed at 0 on a 4-processor runner, an aged head of 4 and a small test queued at 2 hours. */
async function oldRunOfThree(w) {
  await raise(w);
  await setNow(w, at(0));
  await enqueue(await w.as(logins.s1), H, { cpu: 4 });
  await enqueue(await w.as(logins.s1), R, { cpu: 3 });
  await claimed(w, R, { cpu: 3 });
  await setNow(w, at(2 * HOUR));
  await enqueue(await w.as(logins.s1), S, { cpu: 1 });
}

/** A head of weight `head` and a run R of weight 2 claimed at `runAtMs`; at 2 hours 1 weight is free and a small test of weight 1 is queued. */
async function weightRun(w, runAtMs, head = 3) {
  await raise(w);
  await setNow(w, at(0));
  await enqueue(await w.as(logins.s1), H, { cpu: 1, weight: head });
  await enqueue(await w.as(logins.s1), R, { cpu: 1, weight: 2 });
  await setNow(w, at(runAtMs));
  await claimed(w, R, { cpu: 1, freeWeight: 2, weightLimit: 4 });
  await setNow(w, at(2 * HOUR));
  await enqueue(await w.as(logins.s1), S, { cpu: 1, weight: 1 });
}
const WEIGHT_CLAIM = { cpu: 7, capacity: 8, freeWeight: 1, weightLimit: 4 };

/**
 * a1 with `capacity` processors claims whenever it may, one minute at a time, from `fromMin` to `toMin`: each claim it holds ends `runMin` after it began, and a
 * fresh small test of 1 processor is queued at every minute `arrive` allows. Returns the minutes the small tests were handed out and the head was.
 */
async function claimEveryMinute(w, { running, capacity, runMin, fromMin, toMin, arrive, nextId }) {
  const smalls = [];
  let queued = 0;
  let id = nextId;
  for (let m = fromMin; m <= toMin; m++) {
    const ending = running.filter((r) => r.end <= m);
    const newArrival = arrive(m, queued);
    const free = capacity - (running.length - ending.length);
    if (!ending.length && !newArrival && (free === 0 || queued === 0)) continue;
    const a1 = await a1At(w, m * MINUTE);
    for (const r of ending) {
      await finish(a1, r.got);
      running.splice(running.indexOf(r), 1);
    }
    if (newArrival) {
      await enqueue(await w.as(logins.s1), tid(id++), { cpu: 1 });
      queued += 1;
    }
    for (let left = free; left > 0 && queued > 0; left -= 1) {
      const got = await claim(a1, { cpu: left, capacity });
      if (got.id === H) return { smalls, head: m };
      if (got.status === 'none') break;
      assert.equal(await start(a1, got), true);
      running.push({ got, end: m + runMin });
      smalls.push(m);
      queued -= 1;
    }
  }
  return { smalls, head: undefined };
}

const WINTOP = 'WinTop, 2026-12-28: a 1-processor test 75 minutes old keeps no room for a 5 GB head that fits the total memory and not the free: a small test is handed out, and the log says why';
const WINTOP_YOUNG = 'the same with the running test 10 minutes old: the room is kept for the big test, and the log is silent';
const AFTER_RUN = 'after the long run ended, the big test is handed out before a small one';
const TWO_YOUNG = 'two young runs and an old one: a head that fits once the two end is held for';
const ALL_THREE = 'two young runs and an old one: a head that needs all three gets nothing held, a small test is handed out';
const YOUNG_TEST_OLD_SIM = 'free 3, capacity 6, a young test of 3 and an old simulation of 2 without a lease: a head of 5 is held for';
const OLD_TEST_YOUNG_SIM = 'free 3, capacity 6, an old test of 3 and a young simulation of 2: a head of 5 is held for until the simulation is 30 minutes old';
const NO_MEM_CAPACITY = 'a runner that sends no memory capacity still holds when processors are short only because of a young run';
const STREAM = 'a stream of small tests with a big one waiting: the big one starts at the latest when the young runs have ended';
const TURNS = 'turns of small tests that each turn old before they end: from 6 hours of waiting the head is held for and starts when the last run ends';
const SIX_HOURS = 'the 6-hour limit counts from the head\'s enqueue: at 5:59:59 a small test is handed out, at 6:00:00 the room is kept';
const WEIGHT_OLD = 'only weight short because of an old run: a small test is handed out';
const CPU_OLD = 'only processors short because of an old run: a small test is handed out';
const WEIGHT_YOUNG = 'weight short only until a young run ends: the room is kept';
const WEIGHT_FRACTION = 'a head of weight 3.3333333333 fits free 1.3333333333 and a young run of 2 exactly: the room is kept';
const FOCUS_HEAD = 'a head of a better focus group behind an old run keeps no room: a small test of another project is handed out';
const RUN_AGE = 'a run\'s age counts from its claim when it has not started: 29:59 old holds, 30:00 old does not, though it was enqueued 2 hours before';
const OFF = 'reserve_run_s = 0 gives the old rule back: the WinTop head is held for';
const TOO_YOUNG = 'a head too young to be held for writes no log line';

const GUARDS = {
  [WINTOP]: async (w) => {
    await winTop(w, 165 * MINUTE);
    const lines = await logLines(w);
    await claimed(w, S, WINTOP_CLAIM);
    assert.equal(lines.length, 1, lines.join('\n'));
    assert.match(lines[0], new RegExp(`runner a1 .*head ${H}: no room soon for memory$`));
    assert.doesNotMatch(lines[0], /processors/);
  },

  [WINTOP_YOUNG]: async (w) => {
    await winTop(w, 230 * MINUTE);
    const lines = await logLines(w);
    assert.deepEqual(await claim(await w.as(logins.a1), WINTOP_CLAIM), { status: 'none', reserved_for: H });
    assert.deepEqual(lines, [], 'a hold that stands writes no line');
  },

  [AFTER_RUN]: async (w) => {
    const run = await winTop(w, 165 * MINUTE);
    await claimed(w, S, WINTOP_CLAIM);
    await finish(await w.as(logins.a1), run);
    await enqueue(await w.as(logins.s1), S2, { cpu: 1, mem: GB });
    await claimed(w, H, { cpu: 7, mem: 5 * GB, capacity: 8, capacityMem: 6 * GB });
  },

  [TWO_YOUNG]: async (w) => {
    await threeRuns(w, 3);
    assert.deepEqual(await claim(await w.as(logins.a1), { cpu: 1, capacity: 4 }), { status: 'none', reserved_for: H });
  },

  [ALL_THREE]: async (w) => {
    await threeRuns(w, 4);
    await claimed(w, S, { cpu: 1, capacity: 4 });
  },

  [YOUNG_TEST_OLD_SIM]: async (w) => {
    await raise(w);
    await setNow(w, at(0));
    await enqueue(await w.as(logins.s1), H, { cpu: 5 });
    await enqueueSim(w, R, { cpu: 2 });
    await claimed(w, R, { cpu: 2 });
    await setNow(w, at(100 * MINUTE));
    await enqueue(await w.as(logins.s1), S2, { cpu: 3 });
    await claimed(w, S2, { cpu: 3 });
    await setNow(w, at(110 * MINUTE));
    await enqueue(await w.as(logins.s1), S, { cpu: 1 });
    // the simulation's cores were never taken from free: free 3, capacity 3 + the test's 3
    assert.deepEqual(await claim(await w.as(logins.a1), { cpu: 3, capacity: 6 }), { status: 'none', reserved_for: H });
  },

  [OLD_TEST_YOUNG_SIM]: async (w) => {
    await raise(w);
    await setNow(w, at(0));
    await enqueue(await w.as(logins.s1), H, { cpu: 5 });
    await enqueue(await w.as(logins.s1), S2, { cpu: 3 });
    await claimed(w, S2, { cpu: 3 });
    await setNow(w, at(100 * MINUTE));
    await enqueueSim(w, R, { cpu: 2 });
    await claimed(w, R, { cpu: 2 });
    await setNow(w, at(110 * MINUTE));
    await enqueue(await w.as(logins.s1), S, { cpu: 1 });
    assert.deepEqual(await claim(await w.as(logins.a1), { cpu: 3, capacity: 6 }), { status: 'none', reserved_for: H });
    await setNow(w, at(130 * MINUTE));
    await claimed(w, S, { cpu: 3, capacity: 6 });
  },

  [NO_MEM_CAPACITY]: async (w) => {
    await raise(w);
    await setNow(w, at(0));
    await enqueue(await w.as(logins.s1), H, { cpu: 4 });
    await setNow(w, at(110 * MINUTE));
    await enqueue(await w.as(logins.s1), R, { cpu: 3 });
    await claimed(w, R, { cpu: 3 });
    await setNow(w, at(2 * HOUR));
    await enqueue(await w.as(logins.s1), S, { cpu: 1 });
    assert.deepEqual(await claim(await w.as(logins.a1), { cpu: 1, capacity: 4, capacityMem: null }), { status: 'none', reserved_for: H });
  },

  [STREAM]: async (w) => {
    await raise(w);
    await setNow(w, at(0));
    await enqueue(await w.as(logins.s1), tid(100), { cpu: 1 });
    const first = await claimed(w, tid(100), { cpu: 4 });
    await enqueue(await w.as(logins.s1), H, { cpu: 4 });
    const { smalls, head } = await claimEveryMinute(w, {
      running: [{ got: first, end: 10 }], capacity: 4, runMin: 10, fromMin: 0, toMin: 180, nextId: 101, arrive: (m) => m % 3 === 0,
    });
    assert.ok(smalls.filter((m) => m >= 50).length > 0, `the stream ran up to the head's hour: ${smalls}`);
    assert.deepEqual(smalls.filter((m) => m >= 60), [], 'nothing small is handed out once the head is due');
    assert.ok(head !== undefined && head <= 70, `the head started by the time the young runs ended, at ${head}`);
  },

  [TURNS]: async (w) => {
    await raise(w);
    await setNow(w, at(0));
    await enqueue(await w.as(logins.s1), tid(200), { cpu: 1 });
    const first = await claimed(w, tid(200), { cpu: 1 });
    assert.equal(await start(await w.as(logins.a1), first), true);
    await enqueue(await w.as(logins.s1), H, { cpu: 2 });
    await setNow(w, at(30 * MINUTE));
    await enqueue(await w.as(logins.s1), tid(201), { cpu: 1 });
    const second = await claimed(w, tid(201), { cpu: 1, capacity: 2 });
    assert.equal(await start(await w.as(logins.a1), second), true);
    // runs of 61 minutes, 30 apart: when one ends the other is old, and its follower is young and turns old before the other ends
    const { smalls, head } = await claimEveryMinute(w, {
      running: [{ got: first, end: 61 }, { got: second, end: 91 }], capacity: 2, runMin: 61, fromMin: 31, toMin: 480, nextId: 202, arrive: (m, queued) => queued === 0,
    });
    assert.ok(smalls.filter((m) => m >= 60).length >= 5, `small tests took turns past the head while it was due: ${smalls}`);
    assert.deepEqual(smalls.filter((m) => m >= 360), [], 'from 6 hours none is handed out');
    assert.ok(head !== undefined && head <= 360 + 61, `the head started when the last run ended, at ${head}`);
  },

  [SIX_HOURS]: async (w) => {
    await raise(w);
    await setNow(w, at(0));
    await enqueue(await w.as(logins.s1), H, { cpu: 4 });
    await setNow(w, at(10 * MINUTE));
    const once = await claimed(w, H, { cpu: 8 });
    assert.equal((await release(await w.as(logins.a1), once)).state, 'queued');
    await liftBackoff(w);
    const row = await w.ticket(H);
    assert.ok(row.status_changed_at > row.created_at, 'claimed and released once: created_at and status_changed_at differ');
    await enqueue(await w.as(logins.s1), R, { cpu: 3 });
    await claimed(w, R, { cpu: 3 });
    await setNow(w, at(6 * HOUR - SECOND));
    await enqueue(await w.as(logins.s1), S, { cpu: 1 });
    const small = await claimed(w, S, { cpu: 1, capacity: 4 });
    await finish(await w.as(logins.a1), small);
    await setNow(w, at(6 * HOUR));
    await enqueue(await w.as(logins.s1), S2, { cpu: 1 });
    assert.deepEqual(await claim(await w.as(logins.a1), { cpu: 1, capacity: 4 }), { status: 'none', reserved_for: H });
  },

  [WEIGHT_OLD]: async (w) => {
    await weightRun(w, 0);
    const lines = await logLines(w);
    await claimed(w, S, WEIGHT_CLAIM);
    assert.equal(lines.length, 1, lines.join('\n'));
    assert.match(lines[0], /no room soon for weight$/);
  },

  [CPU_OLD]: async (w) => {
    await oldRunOfThree(w);
    const lines = await logLines(w);
    await claimed(w, S, { cpu: 1, capacity: 4 });
    assert.equal(lines.length, 1, lines.join('\n'));
    assert.match(lines[0], new RegExp(`runner a1 .*head ${H}: no room soon for processors$`));
  },

  [WEIGHT_YOUNG]: async (w) => {
    await weightRun(w, 110 * MINUTE);
    assert.deepEqual(await claim(await w.as(logins.a1), WEIGHT_CLAIM), { status: 'none', reserved_for: H });
  },

  [WEIGHT_FRACTION]: async (w) => {
    await weightRun(w, 110 * MINUTE, 3.3333333333);
    assert.deepEqual(await claim(await w.as(logins.a1), { ...WEIGHT_CLAIM, freeWeight: 1.3333333333 }), { status: 'none', reserved_for: H });
  },

  [FOCUS_HEAD]: async (w) => {
    await raise(w);
    await openRepoMode(w, logins.a1);
    await setNow(w, at(0));
    await enqueue(await w.as(logins.s1), R, { cpu: 3 });
    await claimed(w, R, { cpu: 3 });
    await setNow(w, at(115 * MINUTE));
    await call(await w.as(logins.admin), 'ld_set_focus', [FOCUS]);
    await enqueue(await w.as(logins.s1), H, { cpu: 4, repoName: FOCUS });
    await setNow(w, at(2 * HOUR));
    await enqueue(await w.as(logins.s1), S, { cpu: 1 });
    await claimed(w, S, { cpu: 1, capacity: 4 });
  },

  [RUN_AGE]: async (w) => {
    await raise(w);
    await setNow(w, at(0));
    await enqueue(await w.as(logins.s1), H, { cpu: 4 });
    await enqueue(await w.as(logins.s1), R, { cpu: 3 });
    await setNow(w, at(90 * MINUTE));
    await claimed(w, R, { cpu: 3 });
    await setNow(w, at(120 * MINUTE - SECOND));
    await enqueue(await w.as(logins.s1), S, { cpu: 1 });
    assert.deepEqual(await claim(await w.as(logins.a1), { cpu: 1, capacity: 4 }), { status: 'none', reserved_for: H });
    await setNow(w, at(120 * MINUTE));
    await claimed(w, S, { cpu: 1, capacity: 4 });
  },

  [OFF]: async (w) => {
    await (await w.su()).query('UPDATE lane_dispatch.cluster SET reserve_run_s = 0');
    await winTop(w, 165 * MINUTE);
    assert.deepEqual(await claim(await w.as(logins.a1), WINTOP_CLAIM), { status: 'none', reserved_for: H });
  },

  [TOO_YOUNG]: async (w) => {
    await raise(w);
    await setNow(w, at(0));
    await enqueue(await w.as(logins.s1), R, { cpu: 1, mem: 4 * GB });
    await claimed(w, R, { cpu: 8, mem: 4 * GB });
    await setNow(w, at(4 * HOUR - 30 * MINUTE));
    await enqueue(await w.as(logins.s1), H, { cpu: 2, mem: 5 * GB });
    await setNow(w, at(4 * HOUR));
    await enqueue(await w.as(logins.s1), S, { cpu: 1, mem: GB });
    const lines = await logLines(w);
    await claimed(w, S, WINTOP_CLAIM);
    assert.deepEqual(lines, []);
  },
};

const HOOK = ' AND lane_dispatch.head_fits_soon(v_me.host, v_now, v_head.id, v_head.need, v_head.memory_bytes, v_head.weight, p_free_cpu, p_free_mem, p_capacity_cpu, p_capacity_mem, p_free_weight, p_weight_limit)';
const OLD = 'coalesce(t.started_at, t.status_changed_at) <= p_now - make_interval(secs => v_run_s) AS old';
const CLAIM_ORDER = '   ORDER BY lane_dispatch.claim_rank(t.priority, t.header, t.ages, t.created_at, v_now, v_focus, v_levels, v_groups, v_under) DESC,';
const CPU_SOON = 'greatest(p_free_cpu + v_room.young_cpu, p_capacity_cpu - v_room.old_cpu)';
const ROOM = "IF v_short = '' THEN RETURN true; END IF;";
const LIMIT = 'IF v_run_s = 0 OR v_created <= p_now - make_interval(secs => 12.0 * v_run_s) THEN RETURN true; END IF;';
const SHORT = `  v_short := concat_ws(', ',
    CASE WHEN p_need > greatest(p_free_cpu + v_room.young_cpu, p_capacity_cpu - v_room.old_cpu) THEN 'processors' END,
    CASE WHEN p_mem > greatest(p_free_mem + v_room.young_mem, p_capacity_mem - v_room.old_mem) THEN 'memory' END,
    CASE WHEN round(p_weight, 4) > round(p_free_weight::numeric + v_room.young_weight, 4) THEN 'weight' END);`;
const RAISE = "  RAISE LOG 'reserve-soon: runner % does not wait for head %: no room soon for %', p_host, p_head, v_short;\n";
const CANARIES = [
  [WINTOP, HOOK, ''],
  [WINTOP_YOUNG, OLD, 'true AS old'],
  [AFTER_RUN, CLAIM_ORDER, '   ORDER BY t.memory_bytes, lane_dispatch.claim_rank(t.priority, t.header, t.ages, t.created_at, v_now, v_focus, v_levels, v_groups, v_under) DESC,'],
  [TWO_YOUNG, OLD, 'true AS old'],
  [ALL_THREE, OLD, 'false AS old'],
  [YOUNG_TEST_OLD_SIM, CPU_SOON, '(p_capacity_cpu - v_room.old_cpu)'],
  [OLD_TEST_YOUNG_SIM, OLD, 'false AS old'],
  [NO_MEM_CAPACITY, ROOM, "IF v_short = '' AND p_mem <= p_capacity_mem - v_room.old_mem THEN RETURN true; END IF;"],
  [STREAM, ROOM, "IF v_short = '' THEN RETURN false; END IF;"],
  [TURNS, LIMIT, 'IF v_run_s = 0 THEN RETURN true; END IF;'],
  [SIX_HOURS, 'v_created <= p_now', 'v_created < p_now'],
  [SIX_HOURS, 'SELECT t.created_at INTO v_created', 'SELECT t.status_changed_at INTO v_created'],
  [WEIGHT_OLD, SHORT, "  v_short := concat_ws(', ', CASE WHEN p_mem > greatest(p_free_mem + v_room.young_mem, p_capacity_mem - v_room.old_mem) THEN 'memory' END);"],
  [CPU_OLD, SHORT, "  v_short := concat_ws(', ', CASE WHEN p_mem > greatest(p_free_mem + v_room.young_mem, p_capacity_mem - v_room.old_mem) THEN 'memory' END);"],
  [WEIGHT_YOUNG, 'p_free_weight::numeric + v_room.young_weight', 'p_free_weight::numeric'],
  [WEIGHT_FRACTION, 'round(p_weight, 4)', 'p_weight'],
  [FOCUS_HEAD, HOOK, ` AND (extract(epoch FROM v_head.credited) < lane_dispatch.age_horizon_s() OR${HOOK.slice(4)})`],
  [RUN_AGE, OLD, 't.created_at <= p_now - make_interval(secs => v_run_s) AS old'],
  [RUN_AGE, OLD, 'coalesce(t.started_at, t.status_changed_at) < p_now - make_interval(secs => v_run_s) AS old'],
  [OFF, 'SELECT c.reserve_run_s INTO v_run_s', 'SELECT 1800 INTO v_run_s'],
  [WINTOP, RAISE, ''],
  [WINTOP, 'no room soon for %\', p_host, p_head, v_short;', "no room soon for %', p_host, p_head, 'processors, memory, weight';"],
];

describe('room is kept for a waiting head only while it can come free soon (PKG-745) on a disposable Postgres', { skip: pgSkipOption, timeout: 900000 }, () => {
  let cluster;
  before(async () => { cluster = await startDispatchCluster(); });
  after(async () => { await cluster?.closeClients(); cluster?.stop(); });
  afterEach(() => cluster.closeClients());

  for (const [name, scenario] of Object.entries(GUARDS)) {
    test(name, async () => scenario(await World.create(cluster)));
  }

  test('a queue at schema version 23 gets migration 024 and the ones after it, and a second apply changes nothing', async () => {
    const w = await World.create(cluster);
    const su = await w.su();
    await su.query('ALTER TABLE lane_dispatch.cluster DROP COLUMN reserve_run_s');
    await su.query('DROP FUNCTION lane_dispatch.head_fits_soon(text, timestamptz, uuid, real, bigint, numeric, real, bigint, real, bigint, real, real)');
    // PKG-753: 025 is undone too, so the version rows stay contiguous
    await su.query('ALTER TABLE lane_dispatch.cluster DROP COLUMN focus_limits, DROP CONSTRAINT cluster_focus_group_count_check, ADD CONSTRAINT cluster_focus_group_count_check CHECK (focus_group_count BETWEEN 1 AND 9)');
    await su.query('DELETE FROM lane.schema_version WHERE version IN (24, 25)');
    assert.deepEqual((await applyMigrations(su)).applied, [MIGRATION, '025-focus-limits.sql']);
    assert.equal((await su.query('SELECT reserve_run_s FROM lane_dispatch.cluster')).rows[0].reserve_run_s, 1800);
    assert.equal((await su.query("SELECT has_function_privilege('public', 'lane_dispatch.head_fits_soon(text, timestamptz, uuid, real, bigint, numeric, real, bigint, real, bigint, real, real)', 'EXECUTE') AS x")).rows[0].x, false);
    assert.deepEqual((await applyMigrations(su)).applied, []);
    await assert.rejects(su.query('UPDATE lane_dispatch.cluster SET reserve_run_s = -1'), /check constraint/);
  });

  for (const [name, from, to] of CANARIES) {
    test(`canary: with "${from.trim().slice(0, 50).replaceAll('\n', ' ')}" made "${to.trim().slice(0, 40).replaceAll('\n', ' ')}", "${name}" fails`, async (t) => {
      let failure;
      await GUARDS[name](await World.create(cluster, { mutate: [from, to] })).catch((err) => { failure = err; });
      assert.ok(failure, `"${name}" still passed with the guard removed, so it proves nothing`);
      t.diagnostic(`failed as expected: ${String(failure.message).split('\n')[0]}`);
    });
  }
});
