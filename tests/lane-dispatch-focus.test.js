// @requires pg
// PKG-702: the focus list in ld_claim: order, the immediate reservation, who may set it, and `--priority urgent`.
import { describe, test, before, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { resolvePriority } from '../src/config.js';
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
    await assert.rejects(setGroups(w, [[G1]]), (err) => err.code === '55000' && /functions\.sql/.test(err.message));
    assert.deepEqual((await focusOf(w)).repos, []);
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
      [Array.from({ length: 10 }, (_, i) => [`acme/r${i}`]), /arrays of repo names/],
      [[Array.from({ length: 65 }, (_, i) => `acme/r${i}`)], /at most 64/],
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
});
