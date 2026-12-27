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
});
