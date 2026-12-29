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
import { startDispatchCluster, World, logins, call, enqueue, claim, finish, openRepoMode, setNow, tid } from './lane-dispatch-fixture.js';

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
const setGroups = async (w, groups, hold = 0) => call(await w.as(logins.admin), 'ld_set_focus_groups', JSON.stringify(groups), hold);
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

// PKG-753: a target and a maximum of running tests per group, ld_set_focus_groups' third argument.
const RANK_TAIL = 'v_focus, v_levels, v_groups, cardinality(v_under) > 0 AND lane_dispatch.focus_group(t.header, v_focus, v_levels) = ANY (v_under))';
const FULL_COND = '     AND (t.priority >= 9 OR cardinality(v_full) = 0 OR NOT coalesce(lane_dispatch.focus_group(t.header, v_focus, v_levels) = ANY (v_full), false))\n';
const GRANT_SETTER = 'GRANT EXECUTE ON FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int, jsonb) TO lane_admin;';
const BASE_SETTER = fs.readFileSync(new URL('./fixtures/lane-v24-set-focus-groups.sql', import.meta.url), 'utf8');
const MAX1 = [{ max: 1 }, null];
const GROUPS_40 = Array.from({ length: 40 }, (_, i) => [`acme/g${i + 1}`]);
const FIRST_UNDER = [{ target: 1 }, ...Array(39).fill(null)];
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const setLimits = async (w, groups, limits, hold = 0) => call(await w.as(logins.admin), 'ld_set_focus_groups', JSON.stringify(groups), hold, JSON.stringify(limits));

/** a1 in open mode with room for five claims, the clock at minute 0. */
async function roomy(w) {
  await openRepoMode(w, logins.a1);
  await (await w.su()).query('UPDATE lane_dispatch.principals SET max_claims = 5 WHERE login_role = $1', [logins.a1]);
  await setNow(w, at(0));
}
/** A connection of its own as `login`, and its backend pid. */
async function own(w, login) {
  const c = await w.cluster.client(w.db, login);
  const { rows: [{ pid }] } = await c.query('SELECT pg_backend_pid() AS pid');
  return { c, pid };
}
/** Whether backend `pid` waits for an advisory lock (an ungranted one in pg_locks) within 1.5 s, inside the agent logins' 2 s statement timeout. */
async function waitsForAdvisory(w, pid) {
  const su = await w.su();
  for (let i = 0; i < 60; i++) {
    const { rows } = await su.query("SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted AND pid = $1", [pid]);
    if (rows.length) return true;
    await sleep(25);
  }
  return false;
}
/** Two waiting G1 tests, for x and a2, which run any repo. */
async function twoForG1(w) {
  const s1 = await w.as(logins.s1);
  await enqueue(s1, tid(1), { repoName: G1 });
  await enqueue(s1, tid(2), { repoName: G1 });
}

/** A group of repos only at its max: its next test waits until one finishes or its lease ends, and a test of no group still goes. */
async function repoGroupAtMax(w) {
  await roomy(w);
  await setLimits(w, [[G1], []], MAX1);
  await add(w, 1, 1, { repoName: G1 });
  await add(w, 2, 2, { repoName: G1 });
  await add(w, 3, 3, { repoName: G1 });
  const first = await take(w);
  assert.equal(first.id, tid(1));
  assert.deepEqual(await take(w), { status: 'none' }, 'the group is at its max');
  await add(w, 4, 4);
  assert.equal((await take(w)).id, tid(4), 'a test of no group is not held');
  await finish(await w.as(logins.a1), first);
  assert.equal((await take(w)).id, tid(2), 'a finish makes room');
  assert.deepEqual(await take(w), { status: 'none' });
  const su = await w.su();
  await su.query("UPDATE lane_dispatch.tickets SET lease_until = $2::timestamptz - interval '10 seconds' WHERE id = $1", [tid(2), at(4)]);
  await su.query('UPDATE lane_dispatch.cluster SET last_tick = $1', [at(4)]);
  assert.equal((await call(await w.as(logins.admin), 'ld_reap')).requeued, 1);
  assert.equal((await take(w)).id, tid(3), 'a lapsed lease makes room');
}

/** A full group's waiting head holds no cores back: the runner claims the small test behind it. */
async function fullHeadHoldsNothing(w) {
  await roomy(w);
  await setLimits(w, [[G1], []], MAX1);
  await add(w, 0, 98, { repoName: G1 });
  assert.equal((await take(w, { cpu: 12, capacity: 12 })).id, tid(98));
  await add(w, 1, 1, { repoName: G1, cpu: 8 });
  await add(w, 2, 2);
  assert.equal((await take(w, tight)).id, tid(2));
}

/** In a group that lists a work key, a test of its repo with no key ranks there but never counts, so a full group does not hold it. */
async function repoOnlyInKeyedGroup(w) {
  await roomy(w);
  await setLimits(w, [[KEY, G1], []], MAX1);
  await add(w, 1, 1, { repoName: G1, work: KEY });
  await add(w, 2, 2, { repoName: G1, work: KEY });
  await add(w, 3, 3, { repoName: G1 });
  assert.equal((await take(w)).id, tid(1));
  assert.equal((await take(w)).id, tid(3), 'the test with no key passes the full group');
  assert.deepEqual(await take(w), { status: 'none' });
  assert.deepEqual((await focusOf(w)).running, [1, 0]);
}

/** A group below its target goes before the first group; at its target the group order is back. */
async function underTargetFirst(w) {
  await roomy(w);
  await setLimits(w, [[G1], [G2], []], [null, { target: 1 }, null]);
  await add(w, 1, 1, { repoName: G1, priority: 7 });
  await add(w, 2, 2, { repoName: G2 });
  await add(w, 3, 3, { repoName: G2 });
  const ids = [];
  for (let i = 0; i < 3; i++) ids.push((await take(w)).id);
  assert.deepEqual(ids, [tid(2), tid(1), tid(3)]);
}

/** 40 groups, the first below its target: an urgent test of no group is still claimed first. */
async function urgentFirstOf40(w) {
  await roomy(w);
  await setLimits(w, GROUPS_40, FIRST_UNDER);
  await add(w, 1, 1, { repoName: 'acme/g1', priority: 7 });
  await add(w, 2, 2, { repoName: 'acme/other', priority: 9 });
  assert.equal((await take(w)).id, tid(2));
  assert.equal((await take(w)).id, tid(1));
}

/** The same list: a waiting urgent head holds back a test of the boosted first group, and the first group's head does not hold back a waiting urgent test. */
async function urgentHoldsOverBoost(w) {
  await busy(w);
  await setLimits(w, GROUPS_40, FIRST_UNDER);
  await add(w, 1, 1, { repoName: 'acme/g1', priority: 9, cpu: 8 });
  await add(w, 2, 2, { repoName: 'acme/g1', priority: 4 });
  assert.deepEqual(await take(w, tight), { status: 'none', reserved_for: tid(1) });
  const v = await World.create(w.cluster);
  await busy(v);
  await setLimits(v, GROUPS_40, FIRST_UNDER);
  await add(v, 1, 1, { repoName: 'acme/g1', priority: 4, cpu: 8 });
  await add(v, 2, 2, { repoName: 'acme/other', priority: 9 });
  assert.equal((await take(v, tight)).id, tid(2));
}

/** Urgent passes a max and counts in running. */
async function urgentPassesMax(w) {
  await roomy(w);
  await setLimits(w, [[G1], []], MAX1);
  await add(w, 1, 1, { repoName: G1 });
  assert.equal((await take(w)).id, tid(1));
  await add(w, 2, 2, { repoName: G1, priority: 9 });
  await add(w, 3, 3, { repoName: G1 });
  assert.equal((await take(w)).id, tid(2));
  assert.deepEqual(await take(w), { status: 'none' });
  assert.deepEqual((await focusOf(w)).running, [2, 0]);
}

/** Max 1, two agents claim at the same moment: the second waits for the first claim's count lock, then gets none. */
async function raceAtMax(w) {
  await setLimits(w, [[G1], []], MAX1);
  await twoForG1(w);
  const [first, second] = [await own(w, logins.x), await own(w, logins.a2)];
  await first.c.query('BEGIN');
  assert.equal((await claim(first.c)).id, tid(1), 'the first claim is open');
  const racing = claim(second.c);
  racing.catch(() => {});
  const waited = await waitsForAdvisory(w, second.pid);
  await first.c.query('COMMIT');
  assert.ok(waited, 'the second claim waits for the count lock');
  assert.deepEqual(await racing, { status: 'none' });
  assert.equal((await w.ticket(tid(2))).state, 'queued');
}

/** An open claim makes a change of the list wait; once it commits, the change is made and the next claim obeys it. */
async function setterWaitsForClaim(w) {
  await setLimits(w, [[G1], []], []);
  await twoForG1(w);
  const [holder, admin] = [await own(w, logins.x), await own(w, logins.admin)];
  await holder.c.query('BEGIN');
  assert.equal((await claim(holder.c)).id, tid(1));
  const setting = call(admin.c, 'ld_set_focus_groups', JSON.stringify([[G1], []]), 0, JSON.stringify(MAX1));
  setting.catch(() => {});
  const waited = await waitsForAdvisory(w, admin.pid);
  await holder.c.query('COMMIT');
  assert.ok(waited, 'the change waits for the claim in flight');
  assert.deepEqual((await setting).limits, MAX1);
  assert.deepEqual(await claim(await w.as(logins.a2)), { status: 'none' });
}

/** A change of the list held open makes a claim wait; the claim then obeys the new max. */
async function claimWaitsForSetter(w) {
  await setLimits(w, [[G1], []], []);
  await twoForG1(w);
  assert.equal((await claim(await w.as(logins.x))).id, tid(1));
  const [admin, agent] = [await own(w, logins.admin), await own(w, logins.a2)];
  await admin.c.query('BEGIN');
  await call(admin.c, 'ld_set_focus_groups', JSON.stringify([[G1], []]), 0, JSON.stringify(MAX1));
  const racing = claim(agent.c);
  racing.catch(() => {});
  const waited = await waitsForAdvisory(w, agent.pid);
  await admin.c.query('COMMIT');
  assert.ok(waited, 'the claim waits for the change');
  assert.deepEqual(await racing, { status: 'none' }, 'and obeys max 1');
}

/** With no max set (a target only), a second claim does not wait for an open first one. */
async function noMaxNoWait(w) {
  await setLimits(w, [[G1], []], [{ target: 2 }, null]);
  await twoForG1(w);
  const holder = await own(w, logins.x);
  await holder.c.query('BEGIN');
  assert.equal((await claim(holder.c)).id, tid(1));
  const started = Date.now();
  const second = await claim(await w.as(logins.a2)).finally(() => holder.c.query('COMMIT'));
  assert.equal(second.id, tid(2));
  assert.ok(Date.now() - started < 1500, 'the second claim did not wait');
}

/** Max 1 set while 3 run: all 3 keep running, and no new claim until fewer than 1 runs. */
async function lowerBelowRunning(w) {
  await roomy(w);
  await setLimits(w, [[G1], []], []);
  for (const n of [1, 2, 3, 4]) await add(w, n, n, { repoName: G1 });
  const held = [await take(w), await take(w), await take(w)];
  assert.deepEqual(held.map((h) => h.id), [tid(1), tid(2), tid(3)]);
  await setLimits(w, [[G1], []], MAX1);
  for (const h of held) assert.equal((await w.ticket(h.id)).state, 'claimed', 'a lower max stops nothing that runs');
  assert.deepEqual((await focusOf(w)).running, [3, 0]);
  for (const [i, h] of held.entries()) {
    assert.deepEqual(await take(w), { status: 'none' }, `${3 - i} running`);
    await finish(await w.as(logins.a1), h);
  }
  assert.equal((await take(w)).id, tid(4));
}

/** One, two and three arguments all work; one and two clear the limits, as do ld_set_focus and ld_focus_off(true). */
async function callForms(w) {
  const groups = JSON.stringify([[G1], [G2]]);
  const limits = [{ target: 1, max: 2 }, null];
  const admin = await w.as(logins.admin);
  const three = async () => assert.deepEqual((await call(admin, 'ld_set_focus_groups', groups, 60, JSON.stringify(limits))).limits, limits);
  await three();
  const two = await call(admin, 'ld_set_focus_groups', groups, 60);
  assert.deepEqual([two.limits, two.low_hold_s], [[null, null], 60]);
  await three();
  const one = await call(admin, 'ld_set_focus_groups', groups);
  assert.deepEqual([one.groups, one.limits, one.low_hold_s], [[[G1], [G2]], [null, null], 0]);
  await three();
  assert.deepEqual((await call(admin, 'ld_set_focus', [G1])).limits, [null]);
  await three();
  const off = await setOff(w, true);
  assert.deepEqual([off.limits, off.running], [[], []]);
  const stored = async () => (await (await w.su()).query('SELECT focus_limits FROM lane_dispatch.cluster')).rows[0].focus_limits;
  assert.deepEqual(await stored(), []);
  await setOff(w, false);
  assert.deepEqual(await stored(), [], 'switching on does not bring the limits back');
}

/** Limits that do not fit the list are refused with 22023 and change nothing. */
async function badLimits(w) {
  const groups = [[G1], [G2]];
  await setLimits(w, groups, [{ max: 2 }, null]);
  for (const limits of [[{ max: 1 }], [{ max: 0 }, null], [{ target: -1 }, null], [{ max: 1.5 }, null], [{ min: 1 }, null]]) {
    await assert.rejects(setLimits(w, groups, limits), (err) => err.code === '22023' && /focus limits/.test(err.message), JSON.stringify(limits));
  }
  assert.deepEqual((await focusOf(w)).limits, [{ max: 2 }, null]);
}

/** A lapsed list has no limits: its max holds nothing, and a claim takes no count lock. */
async function lapsedHasNoLimits(w) {
  await setNow(w, at(0));
  await setLimits(w, [[G1], []], MAX1);
  await setNow(w, at(361));
  assert.equal((await focusOf(w)).active, false);
  await twoForG1(w);
  const holder = await own(w, logins.x);
  await holder.c.query('BEGIN');
  assert.equal((await claim(holder.c)).id, tid(1));
  const started = Date.now();
  const second = await claim(await w.as(logins.a2)).finally(() => holder.c.query('COMMIT'));
  assert.equal(second.id, tid(2), 'the lapsed max holds nothing');
  assert.ok(Date.now() - started < 1500, 'and the claim took no count lock');
}

/** ld_focus() gives limits and running in group order; a submitter may read it and may not set it. */
async function focusView(w) {
  await roomy(w);
  const limits = [{ target: 1, max: 2 }, null, { max: 3 }];
  await setLimits(w, [[G1], [G2], []], limits);
  await add(w, 1, 1, { repoName: G2 });
  await add(w, 2, 2, { repoName: G1 });
  await add(w, 3, 3, { repoName: G1 });
  await add(w, 4, 4);
  for (let i = 0; i < 4; i++) assert.equal((await take(w)).status, 'claimed');
  const view = await focusOf(w);
  assert.deepEqual([view.limits, view.running], [limits, [2, 1, 0]]);
  for (const login of [logins.s1, logins.a1]) {
    await assert.rejects(call(await w.as(login), 'ld_set_focus_groups', '[["a/b"]]', 0, '[]'), /permission denied/, login);
  }
}

/** The runbook's rollback: ld_focus_off(true), then in one transaction the drop and the two-argument setter of the PR's base, then on again and two groups as lane_admin. */
async function rollBack(w, { drop = true } = {}) {
  await setLimits(w, [[G1], [G2]], MAX1);
  assert.deepEqual((await setOff(w, true)).limits, []);
  const su = await w.su();
  await su.query('BEGIN');
  try {
    if (drop) await su.query('DROP FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int, jsonb)');
    await su.query(BASE_SETTER);
    await su.query('COMMIT');
  } catch (err) {
    await su.query('ROLLBACK');
    throw err;
  }
  await setOff(w, false);
  assert.deepEqual((await call(await w.as(logins.admin), 'ld_set_focus_groups', JSON.stringify([[G1], [G2]]), 0)).groups, [[G1], [G2]]);
  assert.deepEqual((await focusOf(w)).groups, [[G1], [G2]]);
}

test('--priority urgent is queue priority 9', () => {
  assert.equal(pullQueuePriority(resolvePriority({ cli: 'urgent' })), 9);
  assert.equal(pullQueuePriority('high'), 7);
});

describe('focus repos are claimed first (PKG-702) on a disposable Postgres', { skip: pgSkipOption, timeout: 900000 }, () => {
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
      [Array.from({ length: 41 }, (_, i) => [`acme/r${i}`]), /arrays of repo names/],
      [[Array.from({ length: 4001 }, (_, i) => `acme/r${i}`)], /at most 4000/],
    ]) await assert.rejects(setGroups(w, groups), message, JSON.stringify(groups).slice(0, 80));
    await assert.rejects(setGroups(w, [[G2]], -1), /low hold/);
    for (const login of [logins.s1, logins.a1, logins.reader]) {
      await assert.rejects(call(await w.as(login), 'ld_set_focus_groups', '[["a/b"]]', 0), /permission denied/, login);
      await assert.rejects(call(await w.as(login), 'ld_focus_off', true), /permission denied/, login);
    }
    assert.deepEqual((await focusOf(w)).groups, [[G1]]);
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

  for (const [name, scenario] of [
    ['a group of repos only at its max is not claimed; after a finish it is, and after a lapsed lease (PKG-753)', repoGroupAtMax],
    ['a full group\'s waiting head holds nothing back', fullHeadHoldsNothing],
    ['a test of the same repo without a work key is claimed while the group with keys is full', repoOnlyInKeyedGroup],
    ['the group below its target goes before the first group; at its target the group order is back', underTargetFirst],
    ['40 groups, the first below its target: an urgent test is claimed first', urgentFirstOf40],
    ['the same list: a waiting urgent head holds back a test of the first group, and the first group\'s head does not hold back an urgent test', urgentHoldsOverBoost],
    ['urgent passes a max and is in running', urgentPassesMax],
    ['max 1, two agents claim at the same moment: one gets a test, one gets none', raceAtMax],
    ['an open claim makes a change to max 1 wait; once it commits, the next claim gets none', setterWaitsForClaim],
    ['an open change to max 1 makes a claim wait, and the claim then obeys it', claimWaitsForSetter],
    ['with no max set, a second claim does not wait for an open first one', noMaxNoWait],
    ['max 1 set while 3 run: all 3 keep running, no new claim until fewer than 1 runs', lowerBelowRunning],
    ['calls with one, two and three arguments work; one and two, ld_set_focus and ld_focus_off(true) clear the limits', callForms],
    ['limits of the wrong length, max 0, target -1, 1.5 or an unknown key are refused', badLimits],
    ['a lapsed list has no limits and takes no count lock', lapsedHasNoLimits],
    ['ld_focus() gives limits and running in group order; a submitter may read it and may not set it', focusView],
    ['the runbook rollback brings back the two-argument setter, and lane_admin sets two groups with it', rollBack],
  ]) {
    test(name, async () => scenario(await World.create(cluster)));
  }

  test('40 groups are taken and 41 refused', async () => {
    const w = await World.create(cluster);
    assert.equal((await setGroups(w, GROUPS_40)).groups.length, 40);
    await assert.rejects(setGroups(w, [...GROUPS_40, ['acme/g41']]), (err) => err.code === '22023' && /1 to 40 arrays/.test(err.message));
    assert.equal((await focusOf(w)).groups.length, 40);
  });

  test('a queue at schema version 24 gets migration 025 and nothing else; its check takes 40 groups and refuses 41', async () => {
    const w = await World.create(cluster);
    const su = await w.su();
    await su.query('ALTER TABLE lane_dispatch.cluster DROP COLUMN focus_limits, DROP CONSTRAINT cluster_focus_group_count_check, ADD CONSTRAINT cluster_focus_group_count_check CHECK (focus_group_count BETWEEN 1 AND 9)');
    await su.query('DELETE FROM lane.schema_version WHERE version = 25');
    assert.deepEqual((await applyMigrations(su)).applied, ['025-focus-limits.sql']);
    assert.deepEqual((await su.query('SELECT focus_limits FROM lane_dispatch.cluster')).rows[0].focus_limits, []);
    await su.query('UPDATE lane_dispatch.cluster SET focus_group_count = 40');
    await assert.rejects(su.query('UPDATE lane_dispatch.cluster SET focus_group_count = 41'), /check constraint/);
    await assert.rejects(su.query("UPDATE lane_dispatch.cluster SET focus_limits = '{}'"), /check constraint/);
    assert.deepEqual((await applyMigrations(su)).applied, []);
  });

  test('canary: without the drop of the three-argument setter, the rollback fails', async (t) => {
    let failure;
    await rollBack(await World.create(cluster), { drop: false }).catch((err) => { failure = err; });
    assert.ok(failure, 'the rollback still passed without the drop, so it proves nothing');
    t.diagnostic(`failed as expected: ${String(failure.message).split('\n')[0]}`);
  });

  for (const [what, mutate, scenario] of [
    ['focus_rank given the repo only', ['THEN v_work ELSE', 'THEN lane_dispatch.ticket_repo(p_header) ELSE'], keyRanksFirst],
    ['the head query ranking by the repo', [`lane_dispatch.focus_name(t.header, v_focus), ${RANK_TAIL} AS focus_rank, lane_dispatch.claim_need`, `lane_dispatch.ticket_repo(t.header), ${RANK_TAIL} AS focus_rank, lane_dispatch.claim_need`], headHoldsByKey],
    ['the limit kept at 64', ['cardinality(v_repos) > 4000', 'cardinality(v_repos) > 64'], setterContract],
    ['ld_set_focus_groups granted to a submit login after the ownership loop', [GRANT_SETTER, GRANT_SETTER.replace('TO lane_admin;', 'TO lane_admin, lane_submit;')], setterContract],
    // PKG-753: each planted fault of the plan, and the test that must catch it
    ['the max ignored', ["FILTER (WHERE (l.item->>'max')::numeric <= v_running[l.level::int])", 'FILTER (WHERE false)'], repoGroupAtMax],
    ['only work keys counted', ['  RETURN p_levels[v_at];\nEND $$;', '  RETURN NULL;\nEND $$;'], repoGroupAtMax],
    ['the full-group condition in the claim query only', [`${FULL_COND}   ORDER BY`, '   ORDER BY'], fullHeadHoldsNothing],
    ['repo matches counted in a group of work keys', ['IF v_at IS NULL OR EXISTS', 'IF v_at IS NULL OR false AND EXISTS'], repoOnlyInKeyedGroup],
    ['no boost below the target (order by group only)', ['CASE WHEN p_is_under THEN 40 ELSE 0 END', '0'], underTargetFirst],
    ['urgent ranked 10 in the new focus_rank', ['WHEN p_priority >= 9 THEN 100', 'WHEN p_priority >= 9 THEN 10'], urgentFirstOf40],
    ['the boost before the urgent check', ['RETURN CASE WHEN p_priority >= 9 THEN 100', 'RETURN CASE WHEN p_is_under THEN 40 + lane_dispatch.focus_rank(p_priority, p_repo_name, p_focus, p_levels, p_groups) WHEN p_priority >= 9 THEN 100'], urgentHoldsOverBoost],
    ['urgent held by a max', ['AND (t.priority >= 9 OR cardinality(v_full) = 0', 'AND (false OR cardinality(v_full) = 0'], urgentPassesMax],
    ['no lane_focus_count lock', ["    PERFORM pg_advisory_xact_lock(hashtext('lane_focus_count'));\n", ''], raceAtMax],
    ['no lock in the setter', ["  PERFORM pg_advisory_xact_lock(hashtext('lane_focus_config'));\n", ''], setterWaitsForClaim],
    ['no shared lock in ld_claim', ["  PERFORM pg_advisory_xact_lock_shared(hashtext('lane_focus_config'));\n", ''], claimWaitsForSetter],
    ['lane_focus_count always taken', ["  o_full := '{}'; o_under := '{}';\n", "  o_full := '{}'; o_under := '{}';\n  PERFORM pg_advisory_xact_lock(hashtext('lane_focus_count'));\n"], noMaxNoWait],
    ['a group counted full only above its max', ["(l.item->>'max')::numeric <= v_running", "(l.item->>'max')::numeric < v_running"], lowerBelowRunning],
    ['p_limits required', ["p_low_hold_s int DEFAULT 0, p_limits jsonb DEFAULT '[]'", 'p_low_hold_s int, p_limits jsonb'], callForms],
    ['the old limits kept by a call without them', ['focus_limits = p_limits,', "focus_limits = CASE WHEN p_limits = '[]' THEN focus_limits ELSE p_limits END,"], callForms],
    ['the old limits kept by ld_focus_off(true)', ["focus_low_hold_s = 0, focus_limits = '[]' WHERE id = 1;", 'focus_low_hold_s = 0 WHERE id = 1;'], callForms],
    ['the limits check skipped', ["  IF (jsonb_typeof(p_limits) IS DISTINCT FROM 'array'", "  IF false AND (jsonb_typeof(p_limits) IS DISTINCT FROM 'array'"], badLimits],
    ['focus_limits read while the list is not live', ["CASE WHEN l.live THEN c.focus_limits ELSE '[]' END", 'c.focus_limits'], lapsedHasNoLimits],
    ['the three-argument setter granted to a submit login', [GRANT_SETTER, GRANT_SETTER.replace('TO lane_admin;', 'TO lane_admin, lane_submit;')], focusView],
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
