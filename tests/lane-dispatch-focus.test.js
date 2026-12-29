// @requires pg
// PKG-702: the focus list in ld_claim: order, the immediate reservation, who may set it, and `--priority urgent`.
import { describe, test, before, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { resolvePriority } from '../src/config.js';
import { LANE_SQL_DIR, applyMigrations } from '../src/lane-db.js';
import { pullQueuePriority } from '../src/priority.js';
import { pgSkipOption } from './lane-db-harness.js';
import { startDispatchCluster, World, logins, call, enqueue, claim, finish, openRepoMode, setNow, holdLock, tid } from './lane-dispatch-fixture.js';

const T0 = Date.parse('2030-01-01T00:00:00Z');
const at = (minutes) => new Date(T0 + minutes * 60_000).toISOString();
const FOCUS = 'acme/focus';

const setFocus = async (w, repos = [FOCUS]) => call(await w.as(logins.admin), 'ld_set_focus', repos);
const add = async (w, minute, n, opts = {}) => {
  await setNow(w, at(minute));
  await enqueue(await w.as(logins.s1), tid(n), opts);
};
const take = async (w, opts) => claim(await w.as(logins.a1), opts);
/** Claims and finishes, so a1 is back under max_claims; returns the ticket's id. */
const run = async (w, opts) => {
  const got = await take(w, opts);
  if (got.status === 'none') return undefined;
  await finish(await w.as(logins.a1), got);
  return got.id;
};
/** a1 holding one claim of its own, so it may hold cores back: 6 of its 12 cores are free. */
async function busy(w) {
  await openRepoMode(w, logins.a1);
  await add(w, 0, 99);
  assert.equal((await take(w, { cpu: 12, capacity: 12 })).id, tid(99));
}
const tight = { cpu: 6, capacity: 12 };

const HOLD = 6 * 3600;
const G1 = 'acme/one';
const G2 = 'acme/two';
const setGroups = async (w, groups, hold = 0, limits) => call(await w.as(logins.admin), 'ld_set_focus_groups', JSON.stringify(groups), hold, ...(limits === undefined ? [] : [JSON.stringify(limits)]));
const setOff = async (w, off) => call(await w.as(logins.admin), 'ld_focus_off', off);
const focusOf = async (w) => call(await w.as(logins.s1), 'ld_focus');
/** The ids a1 gets, claiming and finishing until the queue has nothing for it. */
async function drain(w) {
  const ids = [];
  for (let id = await run(w); id !== undefined; id = await run(w)) ids.push(id);
  return ids;
}

// PKG-752: a focus entry with no '/' is a work key (header.work), which ranks a test before its repo does.
const KEY = 'pkg-752';
const keys = (n) => Array.from({ length: n }, (_, i) => `pkg-${i + 1}`);

/** A listed key ranks its test before a repo of a later group though the test is newer, and before another test of its own repo. */
async function keyRanksFirst(w) {
  await openRepoMode(w, logins.a1);
  await setNow(w, at(0));
  await setGroups(w, [['PKG-752'], [G2], []]);
  await add(w, 1, 1, { repoName: G2, priority: 7 });
  await add(w, 2, 2, { repoName: G1, work: KEY, priority: 4 });
  await add(w, 3, 3, { repoName: G1, priority: 7 });
  assert.deepEqual(await drain(w), [tid(2), tid(1), tid(3)]);
}

/** A waiting head with a listed key holds cores back from a test of a lower group, though its repo is in no group. */
async function headHoldsByKey(w) {
  await busy(w);
  await setGroups(w, [[KEY], [G2], []]);
  await add(w, 1, 1, { repoName: G2 });
  await add(w, 2, 2, { repoName: 'acme/other', work: KEY, cpu: 8 });
  assert.deepEqual(await take(w, tight), { status: 'none', reserved_for: tid(2) });
}

/** 4000 entries are taken and 4001 refused, by lane_admin only. */
async function setterContract(w) {
  assert.equal((await setGroups(w, [keys(4000)])).repos.length, 4000);
  await assert.rejects(setGroups(w, [keys(4001)]), (err) => err.code === '22023' && /at most 4000 repo names or work keys/.test(err.message));
  assert.equal((await focusOf(w)).repos.length, 4000, 'the refused list changed nothing');
  for (const login of [logins.s1, logins.a1]) {
    await assert.rejects(call(await w.as(login), 'ld_set_focus_groups', '[["pkg-1"]]', 0), /permission denied/, login);
  }
}

// PKG-753: a target and a maximum of running tests per group.
const UNDER = 'cardinality(v_under) > 0 AND coalesce(lane_dispatch.focus_group(t.header, v_focus, v_levels) = ANY (v_under), false)';
const SETTER_GRANT = 'GRANT EXECUTE ON FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int, jsonb) TO lane_admin;';
const FORTY = Array.from({ length: 40 }, (_, i) => [`acme/g${i}`]);
const FIRST_UNDER = [{ target: 1 }, ...Array(39).fill(null)];
const LIMITED = [[G1], []];
const MAX1 = [{ max: 1 }, null];
const claimAs = async (w, login, opts) => claim(await w.as(login), opts);
const pidOf = async (client) => (await client.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
/** A call left running: `done` turns true once it has returned or failed. */
function pending(promise) {
  const state = { done: false };
  state.promise = promise.finally(() => { state.done = true; });
  state.promise.catch(() => {});
  return state;
}
/** Resolves once backend `pid` waits for an advisory lock (an ungranted row in pg_locks); throws when its call returned first, or after about 1.5 s. */
async function advisoryWait(w, pid, settled) {
  const su = await w.su();
  for (let i = 0; i < 60 && !settled(); i++) {
    const { rows } = await su.query("SELECT 1 FROM pg_locks WHERE pid = $1 AND locktype = 'advisory' AND NOT granted", [pid]);
    if (rows.length) return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`backend ${pid} did not wait for an advisory lock`);
}
/** Two waiting tests of group 1 (G1), with a1 in open mode, at minute 1. */
async function twoWaiting(w, groups = LIMITED, limits) {
  await openRepoMode(w, logins.a1);
  await setNow(w, at(0));
  await setGroups(w, groups, 0, limits);
  await add(w, 1, 1, { repoName: G1 });
  await add(w, 1, 2, { repoName: G1 });
}

/** A group of repos only, at max 1: its next test waits until one finishes or its lease lapses. */
async function maxHolds(w) {
  await twoWaiting(w, LIMITED, MAX1);
  const first = await take(w);
  assert.equal(first.id, tid(1));
  assert.deepEqual(await take(w), { status: 'none' }, 'the group is at its max');
  await finish(await w.as(logins.a1), first);
  assert.equal((await take(w)).id, tid(2), 'a finish makes room');
  await add(w, 2, 3, { repoName: G1 });
  assert.deepEqual(await take(w), { status: 'none' });
  await setNow(w, at(10));
  await (await w.su()).query('UPDATE lane_dispatch.cluster SET last_tick = $1', [new Date(T0 + 10 * 60_000 - 5000).toISOString()]);
  assert.equal((await call(await w.as(logins.admin), 'ld_reap')).requeued, 1);
  assert.equal((await take(w)).id, tid(3), 'a lapsed lease makes room');
}

/** A full group's waiting head holds no cores back from a test of a lower group. */
async function fullHeadHoldsNothing(w) {
  await busy(w);
  await setGroups(w, LIMITED, 0, MAX1);
  await add(w, 1, 1, { repoName: G1 });
  assert.equal((await claimAs(w, logins.a2)).id, tid(1));
  await add(w, 2, 2, { repoName: G1, cpu: 8 });
  await add(w, 3, 3);
  assert.equal((await take(w, tight)).id, tid(3));
}

/** In a group that lists a work key, a test of its repo without the key ranks there but never counts, and a test with no repo is never held. */
async function repoOnlyCountsNowhere(w) {
  await openRepoMode(w, logins.a1);
  await setNow(w, at(0));
  await setGroups(w, [[KEY, G1], []], 0, MAX1);
  await add(w, 1, 1, { repoName: G1, work: KEY });
  assert.equal((await claimAs(w, logins.a2)).id, tid(1));
  await add(w, 2, 2, { repoName: G1, work: KEY });
  await add(w, 3, 3, { repoName: G1 });
  await add(w, 4, 4, { repoName: null });
  assert.deepEqual(await drain(w), [tid(3), tid(4)]);
}

/** A group under its target goes before the first group; at its target the group order is back. */
async function targetGoesFirst(w) {
  await openRepoMode(w, logins.a1);
  await setNow(w, at(0));
  await setGroups(w, [[G1], [G2], []], 0, [null, { target: 1 }, null]);
  await add(w, 1, 1, { repoName: G1 });
  await add(w, 2, 2, { repoName: G2 });
  await add(w, 3, 3, { repoName: G2 });
  assert.equal((await take(w)).id, tid(2), 'the group under its target first');
  assert.equal((await take(w)).id, tid(1), 'at its target the group order is back');
}

/** 40 groups, the first under its target: an urgent test is claimed first. */
async function urgentBeatsForty(w) {
  await openRepoMode(w, logins.a1);
  await setNow(w, at(0));
  assert.equal((await setGroups(w, FORTY, 0, FIRST_UNDER)).groups.length, 40);
  await add(w, 1, 1, { repoName: 'acme/g0', priority: 7 });
  await add(w, 2, 2, { priority: 9 });
  assert.equal((await take(w)).id, tid(2));
}

/** The same list: a waiting urgent head of the first group holds back a test of that group. */
async function urgentHeadHolds(w) {
  await busy(w);
  await setGroups(w, FORTY, 0, FIRST_UNDER);
  await add(w, 1, 1, { repoName: 'acme/g0', priority: 9, cpu: 8 });
  await add(w, 2, 2, { repoName: 'acme/g0' });
  assert.deepEqual(await take(w, tight), { status: 'none', reserved_for: tid(1) });
}

/** The same list: the first group's waiting head does not hold back a waiting urgent test. */
async function groupHeadYieldsToUrgent(w) {
  await busy(w);
  await setGroups(w, FORTY, 0, FIRST_UNDER);
  await add(w, 1, 1, { repoName: 'acme/g0', cpu: 8 });
  await add(w, 2, 2, { priority: 9 });
  assert.equal((await take(w, tight)).id, tid(2));
}

/** Urgent passes a max and counts in `running`. */
async function urgentPassesMax(w) {
  await openRepoMode(w, logins.a1);
  await setNow(w, at(0));
  await setGroups(w, LIMITED, 0, MAX1);
  await add(w, 1, 1, { repoName: G1 });
  assert.equal((await claimAs(w, logins.a2)).id, tid(1));
  await add(w, 2, 2, { repoName: G1 });
  await add(w, 3, 3, { repoName: G1, priority: 9 });
  assert.equal((await take(w)).id, tid(3));
  assert.deepEqual(await take(w), { status: 'none' }, 'the other test of the full group waits');
  assert.deepEqual((await focusOf(w)).running, [2, 0], 'the urgent test counts');
}

/** Max 1 and two agents: the second claim waits for the count lock while the first is open, then counts it and gets none. */
async function maxRace(w) {
  await twoWaiting(w, LIMITED, MAX1);
  const a = await w.as(logins.a1);
  const b = await w.as(logins.a2);
  const bPid = await pidOf(b);
  await a.query('BEGIN');
  try {
    assert.equal((await claim(a)).id, tid(1));
    const second = pending(claim(b));
    await advisoryWait(w, bPid, () => second.done);
    await a.query('COMMIT');
    assert.deepEqual(await second.promise, { status: 'none' }, 'the second claim counted the first');
  } finally {
    await a.query('ROLLBACK').catch(() => {});
  }
}

/** A max set while a claim is open waits for that claim, and the next claim obeys it. */
async function setterWaitsForClaim(w) {
  await twoWaiting(w);
  const a = await w.as(logins.a1);
  const adminPid = await pidOf(await w.as(logins.admin));
  await a.query('BEGIN');
  try {
    assert.equal((await claim(a)).id, tid(1));
    const change = pending(setGroups(w, LIMITED, 0, MAX1));
    await advisoryWait(w, adminPid, () => change.done);
    await a.query('COMMIT');
    assert.deepEqual((await change.promise).limits, MAX1);
  } finally {
    await a.query('ROLLBACK').catch(() => {});
  }
  assert.deepEqual(await claimAs(w, logins.a2), { status: 'none' });
}

/** A claim that starts while a change to max 1 is open waits for it, then obeys it. */
async function claimWaitsForChange(w) {
  await twoWaiting(w);
  assert.equal((await claimAs(w, logins.a2)).id, tid(1));
  const admin = await w.as(logins.admin);
  const a = await w.as(logins.a1);
  const aPid = await pidOf(a);
  await admin.query('BEGIN');
  try {
    await setGroups(w, LIMITED, 0, MAX1);
    const got = pending(claim(a));
    await advisoryWait(w, aPid, () => got.done);
    await admin.query('COMMIT');
    assert.deepEqual(await got.promise, { status: 'none' }, 'the claim read the change it waited for');
  } finally {
    await admin.query('ROLLBACK').catch(() => {});
  }
}

/** With a target but no max, a second claim does not wait for an open first one. */
async function noMaxNoWait(w) {
  await twoWaiting(w, LIMITED, [{ target: 5 }, null]);
  const a = await w.as(logins.a1);
  await a.query('BEGIN');
  try {
    assert.equal((await claim(a)).id, tid(1));
    assert.equal((await claimAs(w, logins.a2)).id, tid(2), 'the second claim did not wait for the first');
    await a.query('COMMIT');
  } finally {
    await a.query('ROLLBACK').catch(() => {});
  }
}

/** Max 1 set while 3 run: all 3 keep running, and no new claim until fewer than 1 runs. */
async function lowerMaxStopsNothing(w) {
  await openRepoMode(w, logins.a1);
  await setNow(w, at(0));
  await setGroups(w, LIMITED);
  for (const n of [1, 2, 3, 4]) await add(w, 1, n, { repoName: G1 });
  const held = [[logins.a1, await take(w)], [logins.a1, await take(w)], [logins.a2, await claimAs(w, logins.a2)]];
  assert.deepEqual(held.map(([, c]) => c.id), [tid(1), tid(2), tid(3)]);
  await setGroups(w, LIMITED, 0, MAX1);
  for (const [, c] of held) assert.equal((await w.ticket(c.id)).state, 'claimed', 'a lower max stops nothing that runs');
  assert.deepEqual((await focusOf(w)).running, [3, 0]);
  for (const [login, c] of held) {
    assert.deepEqual(await claimAs(w, logins.x), { status: 'none' });
    await finish(await w.as(login), c);
  }
  assert.equal((await claimAs(w, logins.x)).id, tid(4));
}

/** One and two arguments set no limits; ld_set_focus and ld_focus_off(true) clear them. */
async function settersClearLimits(w) {
  const groups = [[G1], [G2]];
  const limits = [{ max: 1 }, { target: 2, max: 3 }];
  assert.deepEqual((await setGroups(w, groups, 0, limits)).limits, limits);
  assert.deepEqual((await call(await w.as(logins.admin), 'ld_set_focus_groups', JSON.stringify(groups))).limits, [null, null], 'one argument');
  await setGroups(w, groups, 0, limits);
  assert.deepEqual((await setGroups(w, groups, HOLD)).limits, [null, null], 'two arguments');
  await setGroups(w, groups, 0, limits);
  assert.deepEqual((await setFocus(w)).limits, [null], 'ld_set_focus');
  await setGroups(w, groups, 0, limits);
  const off = await setOff(w, true);
  assert.deepEqual([off.limits, off.running], [[], []]);
  assert.deepEqual((await (await w.su()).query('SELECT focus_limits FROM lane_dispatch.cluster')).rows[0].focus_limits, []);
}

/** Limits of the wrong length, max 0, target -1, 1.5 and an unknown key are refused and change nothing. */
async function badLimitsRefused(w) {
  const groups = [[G1], [G2]];
  await setGroups(w, groups, 0, [{ max: 2 }, null]);
  for (const [limits, label] of [[[{ max: 1 }], 'wrong length'], [[{ max: 0 }, null], 'max 0'], [[{ target: -1 }, null], 'target -1'],
    [[{ max: 1.5 }, null], '1.5'], [[{ max: 1, min: 1 }, null], 'unknown key']]) {
    await assert.rejects(setGroups(w, groups, 0, limits), (err) => err.code === '22023' && /focus limits/.test(err.message), label);
  }
  assert.deepEqual((await focusOf(w)).limits, [{ max: 2 }, null], 'a refused change changed nothing');
}

/** A lapsed list has no limits: its max holds nothing, and a claim takes no count lock. */
async function lapsedHasNoLimits(w) {
  await twoWaiting(w, LIMITED, MAX1);
  assert.equal((await take(w)).id, tid(1));
  await setNow(w, at(361));
  assert.equal((await focusOf(w)).active, false);
  const lock = await holdLock(w, "SELECT pg_advisory_xact_lock(hashtext('lane_focus_count'))");
  try {
    assert.equal((await take(w)).id, tid(2), 'no max, and no wait for the count lock');
  } finally {
    await lock.release();
  }
}

/** ld_focus() gives limits and running in group order; a submitter may read it and may not set the list. */
async function readerContract(w) {
  await openRepoMode(w, logins.a1);
  await setNow(w, at(0));
  await setGroups(w, [[G1], [G2], []], 0, [{ max: 2 }, { target: 1 }, null]);
  await add(w, 1, 1, { repoName: G2 });
  await add(w, 1, 2, { repoName: G1 });
  await take(w);
  await take(w);
  const focus = await focusOf(w);
  assert.deepEqual([focus.limits, focus.running], [[{ max: 2 }, { target: 1 }, null], [1, 1, 0]]);
  for (const login of [logins.s1, logins.a1, logins.reader]) {
    await assert.rejects(call(await w.as(login), 'ld_set_focus_groups', '[["a/b"]]', 0, '[]'), /permission denied/, login);
  }
}

/** The runbook's rollback: off, then in one transaction drop the three-argument setter and apply the two-argument statement, then on and two groups. */
async function rollBack(w, { drop = true } = {}) {
  await setGroups(w, [[G1], [G2]], 0, MAX1);
  await setOff(w, true);
  // the two-argument statement and its grants, as the previous release defines them (migration 023's text; PKG-752 only raised the entry limit)
  const m023 = fs.readFileSync(path.join(LANE_SQL_DIR, 'migrations', '023-focus-groups.sql'), 'utf8');
  const grant = 'GRANT EXECUTE ON FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int) TO lane_admin;';
  const previous = m023.slice(m023.indexOf('CREATE OR REPLACE FUNCTION lane_dispatch.ld_set_focus_groups('), m023.indexOf(grant) + grant.length);
  assert.match(previous, /^CREATE OR REPLACE FUNCTION[\s\S]*TO lane_admin;$/);
  const su = await w.su();
  await su.query('BEGIN');
  try {
    if (drop) await su.query('DROP FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int, jsonb)');
    await su.query(previous);
    await su.query('ALTER FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int) OWNER TO lane_definer');
    await su.query('COMMIT');
  } catch (err) {
    await su.query('ROLLBACK');
    throw err;
  }
  assert.equal((await setOff(w, false)).off, false);
  await call(await w.as(logins.admin), 'ld_set_focus_groups', JSON.stringify([[G1], [G2]]), 0);
  const focus = await focusOf(w);
  assert.deepEqual([focus.groups, focus.limits], [[[G1], [G2]], [null, null]]);
}

test('--priority urgent is queue priority 9', () => {
  assert.equal(pullQueuePriority(resolvePriority({ cli: 'urgent' })), 9);
  assert.equal(pullQueuePriority('high'), 7);
});

describe('focus repos are claimed first (PKG-702) on a disposable Postgres', { skip: pgSkipOption, timeout: 300000 }, () => {
  let cluster;
  before(async () => { cluster = await startDispatchCluster(); });
  after(async () => { await cluster?.closeClients(); cluster?.stop(); });
  afterEach(() => cluster.closeClients());

  test('focus before older non-focus high', async () => {
    const w = await World.create(cluster);
    await openRepoMode(w, logins.a1);
    await setNow(w, at(0));
    await setFocus(w, ['Acme/Focus']);
    await add(w, 0, 1, { priority: 7 });
    await add(w, 120, 2, { repoName: FOCUS, priority: 4 });
    assert.equal((await take(w)).id, tid(2));
    assert.equal((await take(w)).id, tid(1));
  });

  test('urgent before focus', async () => {
    const w = await World.create(cluster);
    await openRepoMode(w, logins.a1);
    await setNow(w, at(0));
    await setFocus(w);
    await add(w, 0, 1, { repoName: FOCUS, priority: 7 });
    await add(w, 200, 2, { priority: 9 });
    assert.equal((await take(w)).id, tid(2));
  });

  test('unusable-by-focus machine still claims', async () => {
    const w = await World.create(cluster);
    await openRepoMode(w, logins.a1);
    await add(w, 0, 99);
    assert.equal((await take(w, { cpu: 12, capacity: 12 })).id, tid(99));
    await setFocus(w);
    const focus = { repoName: FOCUS };
    await add(w, 1, 1, { ...focus, cpu: 8, tags: ['gpu'] });
    await add(w, 1, 2, { ...focus, cpu: 8, requires: ['nvcc'] });
    await add(w, 1, 3, { ...focus, cpu: 8, capabilityClass: 'darwin' });
    await add(w, 1, 4, { ...focus, cpu: 16 });
    await add(w, 2, 5);
    assert.equal(await run(w, tight), tid(5));
    // and a focus repo this runner is not allowed to run
    await (await w.su()).query("UPDATE lane_dispatch.principals SET repo_mode = 'enforce' WHERE login_role = $1", [logins.a1]);
    await add(w, 3, 6, { repo: 'repoA', ...focus, cpu: 8 });
    await add(w, 3, 7);
    assert.equal((await take(w, tight)).id, tid(7));
  });

  test('empty list changes nothing', async () => {
    const w = await World.create(cluster);
    await busy(w);
    await setFocus(w);
    await setFocus(w, []);
    await add(w, 1, 1, { priority: 7 });
    await add(w, 2, 2, { repoName: FOCUS, priority: 7, cpu: 4 });
    assert.equal(await run(w, tight), tid(1), 'the present order');
    await add(w, 3, 3, { repoName: FOCUS, priority: 7, cpu: 8 });
    assert.equal(await run(w, tight), tid(2));
    await add(w, 4, 4, { cpu: 8, priority: 7 });
    await add(w, 4, 5);
    assert.equal((await take(w, tight)).id, tid(5), 'an unaged head reserves nothing');
  });

  test('focus reserves immediately and urgent still passes', async () => {
    const w = await World.create(cluster);
    await busy(w);
    await setFocus(w);
    await add(w, 1, 1);
    await add(w, 2, 2, { repoName: FOCUS, cpu: 8 });
    assert.deepEqual(await take(w, tight), { status: 'none', reserved_for: tid(2) });
    await add(w, 3, 3, { priority: 9 });
    assert.equal((await take(w, tight)).id, tid(3));
    const other = await World.create(cluster);
    await busy(other);
    await setFocus(other);
    await add(other, 1, 1, { repoName: FOCUS, cpu: 8, priority: 9 });
    await add(other, 2, 2, { priority: 9 });
    assert.equal((await take(other, tight)).id, tid(2), 'an urgent focus head never holds back another urgent test');
  });

  test('an urgent head that does not fit reserves at once, only while a list is in force', async () => {
    const w = await World.create(cluster);
    await busy(w);
    await setFocus(w);
    await add(w, 1, 1);
    await add(w, 2, 2, { cpu: 8, priority: 9 });
    assert.deepEqual(await take(w, tight), { status: 'none', reserved_for: tid(2) });
    await setFocus(w, []);
    assert.equal((await take(w, tight)).id, tid(1), 'clearing the list undoes it');
  });

  test('a focus test holds nothing back from another focus test', async () => {
    const w = await World.create(cluster);
    await busy(w);
    await setFocus(w);
    await add(w, 1, 1, { repoName: FOCUS, cpu: 8, priority: 7 });
    await add(w, 2, 2, { repoName: FOCUS });
    await add(w, 2, 3);
    assert.equal(await run(w, tight), tid(2));
    assert.deepEqual(await take(w, tight), { status: 'none', reserved_for: tid(1) });
  });

  test('a list nobody sets again lapses', async () => {
    const w = await World.create(cluster);
    await openRepoMode(w, logins.a1);
    await setNow(w, at(0));
    await setFocus(w);
    await add(w, 1, 1, { priority: 7 });
    await add(w, 2, 2, { repoName: FOCUS, priority: 4 });
    const active = async () => (await call(await w.as(logins.s1), 'ld_focus')).active;
    await setNow(w, at(361));
    assert.equal(await active(), false);
    assert.equal(await run(w), tid(1));
    await add(w, 361, 3, { priority: 7 });
    await setFocus(w);
    assert.equal(await active(), true);
    assert.equal((await take(w)).id, tid(2));
  });

  test('the list is refused while the installed ld_claim does not read it', async () => {
    const w = await World.create(cluster);
    const su = await w.su();
    const { rows: [{ def }] } = await su.query("SELECT pg_get_functiondef(oid) AS def FROM pg_proc WHERE pronamespace = 'lane_dispatch'::regnamespace AND proname = 'ld_claim'");
    const old = def.replaceAll('c.focus_repos', "'{}'::text[]");
    assert.doesNotMatch(old, /focus_repos/);
    await su.query(old);
    await assert.rejects(setFocus(w), (err) => err.code === '55000' && /functions\.sql/.test(err.message));
    assert.deepEqual((await call(await w.as(logins.admin), 'ld_focus')).repos, []);
    const older = def.replaceAll('c.focus_levels', "'{}'::int[]");
    assert.doesNotMatch(older, /focus_levels/);
    await su.query(older);
    await assert.rejects(setGroups(w, [[G1]]), (err) => err.code === '55000' && /function files/.test(err.message));
    assert.deepEqual((await focusOf(w)).repos, []);
  });

  test('a list with a work key is refused while the installed ld_claim ranks by repo alone (PKG-752)', async () => {
    const w = await World.create(cluster);
    const su = await w.su();
    const { rows: [{ def }] } = await su.query("SELECT pg_get_functiondef(oid) AS def FROM pg_proc WHERE pronamespace = 'lane_dispatch'::regnamespace AND proname = 'ld_claim'");
    const previous = def.replaceAll('lane_dispatch.focus_name(t.header, v_focus)', 'lane_dispatch.ticket_repo(t.header)');
    assert.doesNotMatch(previous, /focus_name/);
    assert.match(previous, /focus_levels/);
    await su.query(previous);
    await assert.rejects(setGroups(w, [[G1], [KEY]]), (err) => err.code === '55000' && /work keys/.test(err.message));
    assert.deepEqual((await focusOf(w)).repos, []);
    assert.deepEqual((await setGroups(w, [[G1]])).repos, [G1], 'a list of repos still works');
  });

  test('only the admin can set the list', async () => {
    const w = await World.create(cluster);
    for (const login of [logins.s1, logins.a1, logins.reader]) {
      await assert.rejects(call(await w.as(login), 'ld_set_focus', [FOCUS]), /permission denied/, login);
    }
    await assert.rejects(call(await w.as(logins.admin), 'ld_set_focus', ['']), /focus list/);
    assert.deepEqual((await setFocus(w)).repos, [FOCUS]);
    assert.deepEqual((await call(await w.as(logins.s1), 'ld_focus')).repos, [FOCUS]);
  });

  test('three groups are claimed in order, across priorities, and a repo in no group comes with the last', async () => {
    const w = await World.create(cluster);
    await openRepoMode(w, logins.a1);
    await setNow(w, at(0));
    await setGroups(w, [['Acme/One'], [G2], ['acme/three']]);
    await add(w, 1, 1, { repoName: 'acme/three', priority: 4 });
    await add(w, 2, 2, { priority: 7 });
    await add(w, 3, 3, { repoName: G2, priority: 7 });
    await add(w, 4, 4, { repoName: G1, priority: 0 });
    assert.deepEqual(await drain(w), [tid(4), tid(3), tid(2), tid(1)]);
    assert.deepEqual((await focusOf(w)).groups, [[G1], [G2], ['acme/three']]);
  });

  test('an empty last group ranks every other repo below the group before it', async () => {
    const w = await World.create(cluster);
    await openRepoMode(w, logins.a1);
    await setNow(w, at(0));
    await setGroups(w, [[G1], [G2], []]);
    await add(w, 1, 1, { priority: 7 });
    await add(w, 2, 2, { repoName: G2, priority: 0 });
    assert.deepEqual(await drain(w), [tid(2), tid(1)]);
    assert.deepEqual((await focusOf(w)).groups, [[G1], [G2], []]);
  });

  test('one group ranks before every other repo', async () => {
    const w = await World.create(cluster);
    await openRepoMode(w, logins.a1);
    await setNow(w, at(0));
    await setGroups(w, [[G1]]);
    await add(w, 1, 1, { priority: 7 });
    await add(w, 2, 2, { repoName: G1, priority: 0 });
    assert.deepEqual(await drain(w), [tid(2), tid(1)]);
  });

  test('an empty, lapsed or off list claims in the same sequence as no list', async () => {
    const sequence = async (arrange, setAt = 0) => {
      const w = await World.create(cluster);
      await openRepoMode(w, logins.a1);
      await setNow(w, at(setAt));
      await arrange(w);
      await add(w, 1, 1, { repoName: G2, priority: 0 });
      await add(w, 2, 2, { priority: 4 });
      await add(w, 3, 3, { repoName: G1, priority: 0 });
      await add(w, 4, 4, { priority: 7 });
      await setNow(w, at(130));
      const ids = await drain(w);
      await cluster.closeClients(); // a login allows 3 connections and each world holds its own
      return ids;
    };
    const live = (w) => setGroups(w, [[G1], [G2]], HOLD);
    const plain = await sequence(async () => {});
    assert.equal(plain.length, 4);
    assert.notDeepEqual(await sequence(live), plain, 'a list in force changes this sequence');
    assert.deepEqual(await sequence((w) => setGroups(w, [[]], HOLD)), plain, 'empty');
    assert.deepEqual(await sequence(live, -400), plain, 'lapsed');
    assert.deepEqual(await sequence(async (w) => { await live(w); await setOff(w, true); }), plain, 'off');
  });

  test('a held low waits behind a fresh medium of its group until it has waited the hold out', async () => {
    const order = async (waitedMinutes) => {
      const w = await World.create(cluster);
      await openRepoMode(w, logins.a1);
      await add(w, 0, 1, { priority: 0 });
      await setNow(w, at(waitedMinutes));
      await setGroups(w, [[G1], []], HOLD);
      await add(w, waitedMinutes, 2, { priority: 4 });
      return drain(w);
    };
    assert.deepEqual(await order(240), [tid(2), tid(1)], '4 h');
    assert.deepEqual(await order(361), [tid(1), tid(2)], '6 h 1 min');
  });

  test('a held low never holds cores back, while an aged medium behind it does', async () => {
    const w = await World.create(cluster);
    await busy(w);
    await add(w, 0, 1, { priority: 0, cpu: 8 });
    await setNow(w, at(420));
    await setGroups(w, [[G1], []], HOLD);
    await add(w, 420, 3);
    assert.equal(await run(w, tight), tid(3), 'an aged low reserves nothing');
    await add(w, 420, 4);
    await add(w, 310, 2, { priority: 4, cpu: 8 });
    await setNow(w, at(421));
    assert.deepEqual(await take(w, tight), { status: 'none', reserved_for: tid(2) });
  });

  test('off clears the list and both set functions change nothing until it is switched on', async () => {
    const w = await World.create(cluster);
    await setGroups(w, [[G1], [G2]], HOLD);
    const off = await setOff(w, true);
    assert.deepEqual([off.off, off.active, off.repos, off.groups, off.low_hold_s], [true, false, [], [], 0]);
    for (const [name, got] of [['groups', await setGroups(w, [[G1]], HOLD)], ['one group', await setFocus(w)]]) {
      assert.deepEqual([got.off, got.active, got.repos, got.low_hold_s], [true, false, [], 0], name);
    }
    assert.equal((await setOff(w, false)).off, false);
    const on = await setGroups(w, [[G1], [G2]], HOLD);
    assert.deepEqual([on.off, on.active, on.repos, on.groups, on.low_hold_s], [false, true, [G1, G2], [[G1], [G2]], HOLD]);
    const one = await setFocus(w);
    assert.deepEqual([one.groups, one.low_hold_s], [[[FOCUS]], 0]);
  });

  test('bad groups and other logins are refused and change nothing', async () => {
    const w = await World.create(cluster);
    await setGroups(w, [[G1]]);
    for (const [groups, message] of [
      [[[G1], ['ACME/ONE']], /at most once/],
      [[[G1], ['  ']], /1 to 200 characters/],
      [[[G1], [7]], /1 to 200 characters/],
      [[[G1], [], [G2]], /only the last/],
      [[[G1], G2], /arrays of repo names/],
      [[], /arrays of repo names/],
      [Array.from({ length: 41 }, (_, i) => [`acme/r${i}`]), /1 to 40 arrays of repo names/],
      [[Array.from({ length: 4001 }, (_, i) => `acme/r${i}`)], /at most 4000/],
    ]) await assert.rejects(setGroups(w, groups), message, JSON.stringify(groups).slice(0, 80));
    await assert.rejects(setGroups(w, [[G2]], -1), /low hold/);
    for (const login of [logins.s1, logins.a1, logins.reader]) {
      await assert.rejects(call(await w.as(login), 'ld_set_focus_groups', '[["a/b"]]', 0), /permission denied/, login);
      await assert.rejects(call(await w.as(login), 'ld_focus_off', true), /permission denied/, login);
    }
    assert.deepEqual((await focusOf(w)).groups, [[G1]]);
    assert.equal((await setGroups(w, FORTY)).groups.length, 40, '40 groups are taken (PKG-753)');
  });

  test('a low about to be claimed is not held back by an aged test of a later group', async () => {
    for (const [lowAt, label] of [[420, 'held'], [0, 'waited out']]) {
      const w = await World.create(cluster);
      await busy(w);
      await add(w, lowAt, 1, { repoName: G1, priority: 0, cpu: 2 });
      await add(w, 350, 2, { repoName: G2, priority: 7, cpu: 8 });
      await setNow(w, at(420));
      await setGroups(w, [[G1], [G2], []], HOLD);
      assert.equal((await take(w, tight)).id, tid(1), label);
      await cluster.closeClients();
    }
  });

  test('the three-argument focus_rank of an ld_claim in flight during the upgrade still answers', async () => {
    const w = await World.create(cluster);
    const { rows: [r] } = await (await w.su()).query("SELECT lane_dispatch.focus_rank(7, 'Acme/Focus', ARRAY['acme/focus']) AS v");
    assert.equal(r.v, 1);
  });

  test('a list the previous setter wrote during the upgrade, with no levels, is one group', async () => {
    const w = await World.create(cluster);
    await openRepoMode(w, logins.a1);
    await setNow(w, at(0));
    await (await w.su()).query('UPDATE lane_dispatch.cluster SET focus_repos = $1, focus_set_at = $2 WHERE id = 1', [[FOCUS], at(0)]);
    assert.deepEqual((await focusOf(w)).groups, [[FOCUS]]);
    await add(w, 1, 1, { priority: 7 });
    await add(w, 2, 2, { repoName: FOCUS, priority: 4 });
    assert.deepEqual(await drain(w), [tid(2), tid(1)]);
  });

  test('a switched-off list answers both set functions without an error, even for bad input or an older ld_claim', async () => {
    const w = await World.create(cluster);
    await setOff(w, true);
    const su = await w.su();
    const { rows: [{ def }] } = await su.query("SELECT pg_get_functiondef(oid) AS def FROM pg_proc WHERE pronamespace = 'lane_dispatch'::regnamespace AND proname = 'ld_claim'");
    await su.query(def.replaceAll('c.focus_repos', "'{}'::text[]").replaceAll('c.focus_levels', "'{}'::int[]"));
    for (const [name, set] of [['groups', () => setGroups(w, [[G1]], 60)], ['one group', () => setFocus(w)], ['bad groups', () => setGroups(w, [[''], []])], ['bad list', () => setFocus(w, [''])]]) {
      assert.equal((await set()).off, true, name);
    }
  });

  test('a listed work key ranks its test before a later group and before its own repo (PKG-752)', async () => keyRanksFirst(await World.create(cluster)));

  test('an unlisted work key, and none, claim in the same order as the repo alone', async () => {
    const order = async (work) => {
      const w = await World.create(cluster);
      await openRepoMode(w, logins.a1);
      await setNow(w, at(0));
      await setGroups(w, [[G1], [G2], []]);
      await add(w, 1, 1, { repoName: G2, priority: 0, work });
      await add(w, 2, 2, { priority: 4, work });
      await add(w, 3, 3, { repoName: G1, priority: 0, work });
      await add(w, 4, 4, { priority: 7 });
      const ids = await drain(w);
      await cluster.closeClients();
      return ids;
    };
    const plain = await order(undefined);
    assert.deepEqual(plain, [tid(3), tid(1), tid(4), tid(2)]);
    assert.deepEqual(await order('pkg-1'), plain, 'an unlisted key');
    assert.deepEqual(await order('acme/one'), plain, 'a key with a / never stands for a repo');
  });

  test('the head reservation ranks by the work key too', async () => headHoldsByKey(await World.create(cluster)));

  test('4000 entries are taken, a claim then succeeds under the agent login\'s statement timeout, and 4001 are refused', async () => {
    const w = await World.create(cluster);
    await openRepoMode(w, logins.a1);
    await setNow(w, at(0));
    const all = keys(4000);
    assert.equal((await setGroups(w, [all.slice(0, 2000), all.slice(2000), []])).repos.length, 4000);
    await add(w, 1, 1, { repoName: G1, priority: 7 });
    await add(w, 2, 2, { repoName: G1, work: 'pkg-4000' });
    assert.deepEqual(await drain(w), [tid(2), tid(1)], 'the last entry of the list ranks its test');
    await assert.rejects(setGroups(w, [keys(4001)]), /at most 4000/);
    assert.equal((await focusOf(w)).repos.length, 4000);
  });

  test('ld_set_focus_groups keeps its limits and grants on a fresh install and after the function files are applied again', async () => {
    const w = await World.create(cluster);
    await setterContract(w);
    await applyMigrations(await w.su());
    await setterContract(w);
  });

  test('the function files apply in one transaction: an error in functions-focus.sql undoes functions.sql too', async () => {
    const w = await World.create(cluster);
    const su = await w.su();
    assert.ok(fs.readFileSync(path.join(LANE_SQL_DIR, 'functions.sql'), 'utf8').includes('RETURN 600;'));
    const transform = (sql, file) => (file === 'functions.sql' ? sql.replace('RETURN 600;', 'RETURN 1;') : file === 'functions-focus.sql' ? `${sql}\nSELECT 1/0;` : sql);
    await assert.rejects(applyMigrations(su, { transform }), /division by zero/);
    assert.equal((await su.query('SELECT lane_dispatch.high_fifo_s() AS v')).rows[0].v, 600);
  });

  for (const [what, mutate, scenario] of [
    ['focus_rank given the repo only', ['THEN v_work ELSE', 'THEN lane_dispatch.ticket_repo(p_header) ELSE'], keyRanksFirst],
    ['the head query ranking by the repo', [`lane_dispatch.focus_name(t.header, v_focus), v_focus, v_levels, v_groups, ${UNDER}) AS focus_rank, lane_dispatch.claim_need`, `lane_dispatch.ticket_repo(t.header), v_focus, v_levels, v_groups, ${UNDER}) AS focus_rank, lane_dispatch.claim_need`], headHoldsByKey],
    ['the limit kept at 64', ['cardinality(v_repos) > 4000', 'cardinality(v_repos) > 64'], setterContract],
    ['ld_set_focus_groups granted to a submit login after the ownership loop', [SETTER_GRANT, SETTER_GRANT.replace('TO lane_admin;', 'TO lane_admin, lane_submit;')], setterContract],
  ]) {
    test(`canary: with ${what}, its test fails`, async (t) => {
      const mutated = await World.create(cluster, { mutate });
      let failure;
      await scenario(mutated).catch((err) => { failure = err; });
      assert.ok(failure, 'the test still passed with the fault planted, so it proves nothing');
      t.diagnostic(`failed as expected: ${String(failure.message).split('\n')[0]}`);
    });
  }
});

const LIMIT_GUARDS = {
  'a group of repos at its max is not claimed; after a finish it is, and after a lapsed lease it is': maxHolds,
  'a full group\'s waiting head holds nothing back': fullHeadHoldsNothing,
  'a test of a listed repo without the work key, or with no repo, is claimed while the group with keys is full': repoOnlyCountsNowhere,
  'a group below its target goes before the first group; at its target the group order is back': targetGoesFirst,
  '40 groups, the first below its target: an urgent test is claimed first': urgentBeatsForty,
  'the same list: a waiting urgent head holds back a test of the first group': urgentHeadHolds,
  'the same list: the first group\'s waiting head does not hold back a waiting urgent test': groupHeadYieldsToUrgent,
  'urgent passes a max and counts in running': urgentPassesMax,
  'max 1 and two agents claiming at once: the second waits for the count lock, then gets none': maxRace,
  'a max set while a claim is open waits for it, and the next claim obeys it': setterWaitsForClaim,
  'a claim while a change to max 1 is open waits for it, then obeys it': claimWaitsForChange,
  'with no max set, a second claim does not wait for an open first one': noMaxNoWait,
  'max 1 set while 3 run: all 3 keep running, and no new claim until fewer than 1 runs': lowerMaxStopsNothing,
  'calls with one and two arguments set no limits; ld_set_focus and ld_focus_off(true) clear them': settersClearLimits,
  'limits of the wrong length, max 0, target -1, 1.5 and an unknown key are refused': badLimitsRefused,
  'a lapsed list has no limits and takes no count lock': lapsedHasNoLimits,
  'ld_focus() gives limits and running in group order; a submitter may read it and may not set': readerContract,
  'the rollback to the two-argument setter: off, the drop and the previous statement in one transaction, on, two groups set': rollBack,
};

const CLAIM_FILTER = "     AND (t.priority >= 9 OR cardinality(v_full) = 0 OR NOT coalesce(lane_dispatch.focus_group(t.header, v_focus, v_levels) = ANY (v_full), false))\n";
const HEAD_FIT = '     AND lane_dispatch.claim_need(t.cpu_cores, t.min_cpu_cores, v_now - t.created_at, v_floor_after) <= p_capacity_cpu';
const AT_MAX = "v_running[g.level] >= (p_limits->(g.level - 1)->>'max')::numeric";
const URGENT = 'CASE WHEN p_priority >= 9 THEN 100 ELSE';
const LIMIT_CANARIES = [
  ['ignore max', maxHolds, [AT_MAX, 'false']],
  ['count work keys only', maxHolds, ['v_level := p_levels[array_position(p_focus, lower(lane_dispatch.ticket_repo(p_header)))];', 'v_level := NULL;']],
  ['add the condition to the first query only', fullHeadHoldsNothing, [CLAIM_FILTER + HEAD_FIT, HEAD_FIT]],
  ['count repo matches in a group with work keys', repoOnlyCountsNowhere,
    ["IF v_level IS NULL OR EXISTS (SELECT 1 FROM generate_subscripts(p_focus, 1) AS i WHERE p_levels[i] = v_level AND strpos(p_focus[i], '/') = 0) THEN RETURN NULL; END IF;", 'IF v_level IS NULL THEN RETURN NULL; END IF;']],
  ['order by group only', targetGoesFirst, ['+ CASE WHEN p_is_under THEN 40 ELSE 0 END', '+ 0']],
  ['give urgent 10 in the new form', urgentBeatsForty, ['WHEN p_priority >= 9 THEN 100', 'WHEN p_priority >= 9 THEN 10']],
  ['give urgent 10 in the new form', groupHeadYieldsToUrgent, ['WHEN p_priority >= 9 THEN 100', 'WHEN p_priority >= 9 THEN 10']],
  ['boost before the urgent check', urgentHeadHolds, [URGENT, `CASE WHEN p_is_under THEN 40 + lane_dispatch.focus_rank(p_priority, p_repo_name, p_focus, p_levels, p_groups) WHEN p_priority >= 9 THEN 100 ELSE`]],
  ['hold urgent at a max', urgentPassesMax, ['     AND (t.priority >= 9 OR cardinality(v_full) = 0 OR', '     AND (cardinality(v_full) = 0 OR']],
  ['leave out lane_focus_count', maxRace, ["    PERFORM pg_advisory_xact_lock(hashtext('lane_focus_count'));\n", '']],
  ['take no lock in the setter', setterWaitsForClaim,
    ["  PERFORM pg_advisory_xact_lock(hashtext('lane_focus_config'));\n  IF (SELECT c.focus_off FROM lane_dispatch.cluster c WHERE c.id = 1) THEN RETURN lane_dispatch.ld_focus(); END IF;\n  IF jsonb_typeof(p_groups)",
      "  IF (SELECT c.focus_off FROM lane_dispatch.cluster c WHERE c.id = 1) THEN RETURN lane_dispatch.ld_focus(); END IF;\n  IF jsonb_typeof(p_groups)"]],
  ['leave out the shared lock', claimWaitsForChange, ["  PERFORM pg_advisory_xact_lock_shared(hashtext('lane_focus_config'));\n", '']],
  ['always take lane_focus_count', noMaxNoWait, ["IF EXISTS (SELECT 1 FROM jsonb_array_elements(p_limits) AS l(v) WHERE l.v ? 'max') THEN", 'IF true THEN']],
  ['count with >', lowerMaxStopsNothing, [AT_MAX, AT_MAX.replace('>=', '>')]],
  ['require p_limits', settersClearLimits, ["p_limits jsonb DEFAULT '[]'", 'p_limits jsonb DEFAULT NULL']],
  ['keep old limits in ld_set_focus_groups', settersClearLimits, ['focus_limits = p_limits, focus_set_at', 'focus_set_at']],
  ['keep old limits in ld_set_focus', settersClearLimits, ["focus_low_hold_s = 0, focus_limits = '[]', focus_set_at", 'focus_low_hold_s = 0, focus_set_at']],
  ['keep old limits in ld_focus_off', settersClearLimits, ["focus_low_hold_s = 0, focus_limits = '[]' WHERE id = 1;", 'focus_low_hold_s = 0 WHERE id = 1;']],
  ['skip the limits check', badLimitsRefused, ['IF v_bad_limits THEN', 'IF false THEN']],
  // the settings query already empties the list when it lapses, so reading focus_limits alone would change nothing: the fault is a live test that ignores the age
  ['use a lapsed list and its limits', lapsedHasNoLimits, ['cardinality(c.focus_repos) > 0 AND c.focus_set_at > v_now - make_interval(secs => c.focus_ttl_s) AS live', 'cardinality(c.focus_repos) > 0 AS live']],
  // the ownership loop revokes PUBLIC from every function, so a dropped revoke exposes nothing: the fault is an explicit grant after it
  ['grant the setter to a submit login', readerContract, [SETTER_GRANT, SETTER_GRANT.replace('TO lane_admin;', 'TO lane_admin, lane_submit;')]],
];

describe('a target and a maximum of running tests per focus group (PKG-753) on a disposable Postgres', { skip: pgSkipOption, timeout: 900000 }, () => {
  let cluster;
  before(async () => { cluster = await startDispatchCluster(); });
  after(async () => { await cluster?.closeClients(); cluster?.stop(); });
  afterEach(() => cluster.closeClients());

  for (const [name, scenario] of Object.entries(LIMIT_GUARDS)) {
    test(name, async () => scenario(await World.create(cluster)));
  }

  for (const [fault, scenario, mutate] of LIMIT_CANARIES) {
    test(`canary: with the fault "${fault}" planted, "${scenario.name}" fails`, async (t) => {
      const mutated = await World.create(cluster, { mutate });
      let failure;
      await scenario(mutated).catch((err) => { failure = err; });
      assert.ok(failure, 'the test still passed with the fault planted, so it proves nothing');
      t.diagnostic(`failed as expected: ${String(failure.message).split('\n')[0]}`);
    });
  }

  test('canary: with the drop of the three-argument setter left out of the rollback, the two-argument call fails', async (t) => {
    let failure;
    await rollBack(await World.create(cluster), { drop: false }).catch((err) => { failure = err; });
    assert.ok(failure, 'the rollback still passed without the drop, so the runbook step proves nothing');
    t.diagnostic(`failed as expected: ${String(failure.message).split('\n')[0]}`);
  });
});
