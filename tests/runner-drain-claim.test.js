// @requires pg
import { describe, test, before, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { pgSkipOption } from './lane-db-harness.js';
import { startDispatchCluster, World, logins, call, enqueue, claim, setNow, waitBlocked, tid, start, finish } from './lane-dispatch-fixture.js';

/** PKG-628: runners.drain_until stops ld_claim handing a runner new tickets, under the same principals row lock the claim takes. */

const T0 = Date.parse('2030-01-01T00:00:00Z');
const at = (ms) => new Date(T0 + ms).toISOString();
const HOUR = 3_600_000;
const GATE = "  IF v_drain_until > v_now THEN RETURN jsonb_build_object('status', 'none', 'draining', true, 'drain_until', v_drain_until); END IF;\n";
const drain = async (w, host, interval = '1 hour', reason = 'sim run', by = 'op@desk') => call(await w.as(logins.admin), 'ld_set_drain', host, interval, reason, by);
const allow = async (w, host) => call(await w.as(logins.admin), 'ld_clear_drain', host);
const DRAIN_SQL = "lane_dispatch.ld_set_drain('a2', '1 hour', 'sim run', 'op@desk')";
const blockColumns = async (w, host) => (await (await w.su()).query('SELECT drain_until, drain_reason, drain_by, drained_at FROM lane_dispatch.runners WHERE host = $1', [host])).rows[0];
const claimAs = async (w, login, options) => claim(await w.as(login), options);
const pid = async (client) => (await client.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
const queued = async (w, n) => { for (let i = 1; i <= n; i++) await enqueue(await w.as(logins.s1), tid(i)); };

const A_DRAIN = 'a draining runner claims nothing, other runners are unaffected, and an undrain resumes claiming';
const B_EXPIRY = 'a drain lifts at its expiry on the database clock';
const C_REPLAY = 'a retried claim whose lease committed before the drain still returns that lease, and the lease keeps running';
const D_DRAIN_FIRST = 'a claim that waits on the principals lock behind a committing drain sees the drain';
const E_CLAIM_FIRST = 'a drain that waits behind an open claim lands after it, and the next claim is refused';
const F_MAX = 'max_claims behaves as before when drain_until is null, and a re-register keeps a drain';
const G_ERRORS = 'ld_set_drain and ld_clear_drain refuse a host without a runners row and an unknown host, and ld_runner_drains counts leases';
const H_UNTIL_LIFTED = 'a block until lifted still holds 30 days later while another runner claims and the running lease finishes';
const I_REREGISTER = 'a block outlives a re-register with a new version and a second ld_set_principal';
const J_ARGUMENTS = 'ld_set_drain refuses a missing or oversized reason, a missing name and a duration that is not positive, and has no upper limit';
const K_SUBMIT = 'a submit login reads the blocks and cannot set or clear one';
const L_OLD_CLAIM = 'a block is refused while the installed ld_claim does not read drain_until';
const M_RELEASED = 'the released two-argument ld_set_drain still blocks, lifts and refuses a duration that is not positive';

const GUARDS = {
  [A_DRAIN]: async (w) => {
    await queued(w, 3);
    const first = await drain(w, 'a2');
    assert.equal(first.host, 'a2');
    assert.ok(first.drain_until);
    const refused = await claimAs(w, logins.a2);
    assert.deepEqual({ ...refused, drain_until: Date.parse(refused.drain_until) }, { status: 'none', draining: true, drain_until: Date.parse(first.drain_until) });
    assert.equal((await w.ticket(tid(1))).state, 'queued', 'nothing was handed to the draining runner');
    assert.equal((await claimAs(w, logins.x)).status, 'claimed', 'another runner claims as before');
    assert.deepEqual(await allow(w, 'a2'), { host: 'a2', drain_until: null, reason: null, by: null, since: null });
    assert.deepEqual(await blockColumns(w, 'a2'), { drain_until: null, drain_reason: null, drain_by: null, drained_at: null });
    assert.equal((await claimAs(w, logins.a2)).status, 'claimed', 'allowed, it claims at once');
  },

  [B_EXPIRY]: async (w) => {
    await setNow(w, at(0));
    await queued(w, 1);
    await drain(w, 'a2');
    const refused = await claimAs(w, logins.a2);
    assert.equal(refused.status, 'none');
    assert.equal(refused.draining, true);
    assert.equal(Date.parse(refused.drain_until), T0 + HOUR);
    await setNow(w, at(HOUR + 1000));
    assert.equal((await claimAs(w, logins.a2)).id, tid(1), 'past drain_until the gate is a no-op');
  },

  [C_REPLAY]: async (w) => {
    await queued(w, 2);
    const req = '11111111-1111-4111-8111-111111111111';
    const lease = await claimAs(w, logins.a2, { req });
    assert.equal(lease.status, 'claimed');
    await drain(w, 'a2');
    assert.equal((await claimAs(w, logins.a2, { req })).id, lease.id, 'claim_replay answers before the drain gate');
    assert.equal((await claimAs(w, logins.a2)).draining, true, 'a new claim is refused');
    assert.equal((await w.ticket(lease.id)).state, 'claimed', 'the lease taken before the drain is untouched');
  },

  [D_DRAIN_FIRST]: async (w) => {
    await queued(w, 1);
    const admin = await w.cluster.client(w.db, logins.admin);
    const claimer = await w.as(logins.a2);
    const claimerPid = await pid(claimer);
    await admin.query('BEGIN');
    await admin.query(`SELECT ${DRAIN_SQL}`);
    const blocked = claim(claimer);
    await waitBlocked(w, claimerPid);
    await admin.query('COMMIT');
    const got = await blocked;
    assert.equal(got.status, 'none');
    assert.equal(got.draining, true, 'the claim re-read the runner after the lock and saw the committed drain');
    assert.equal((await w.ticket(tid(1))).state, 'queued');
  },

  [E_CLAIM_FIRST]: async (w) => {
    await queued(w, 2);
    const admin = await w.cluster.client(w.db, logins.admin);
    const claimer = await w.as(logins.a2);
    const adminPid = await pid(admin);
    await claimer.query('BEGIN');
    const lease = await claim(claimer);
    assert.equal(lease.status, 'claimed');
    const draining = admin.query(`SELECT ${DRAIN_SQL} AS v`);
    await waitBlocked(w, adminPid);
    await claimer.query('COMMIT');
    assert.ok((await draining).rows[0].v.drain_until);
    assert.equal((await w.ticket(lease.id)).state, 'claimed', 'the claim that committed first stands');
    assert.equal((await claimAs(w, logins.a2)).draining, true, 'the next claim is refused');
  },

  [F_MAX]: async (w) => {
    await queued(w, 3);
    assert.equal((await claimAs(w, logins.a2)).status, 'claimed');
    assert.deepEqual(await claimAs(w, logins.a2), { status: 'none' }, 'max_claims 1 answers a bare none, with no draining key');
    await drain(w, 'x');
    const before = (await (await w.su()).query("SELECT drain_until FROM lane_dispatch.runners WHERE host = 'x'")).rows[0].drain_until;
    await call(await w.as(logins.x), 'ld_register', 'test2', 1, null);
    const after = (await (await w.su()).query("SELECT drain_until FROM lane_dispatch.runners WHERE host = 'x'")).rows[0].drain_until;
    assert.deepEqual(after, before, 'ld_register never writes drain_until');
    assert.equal((await claimAs(w, logins.x)).draining, true);
  },

  [G_ERRORS]: async (w) => {
    const admin = await w.as(logins.admin);
    await call(admin, 'ld_set_principal', 'lane_agent_ghost', 'agent', 'ghost', [], ['*'], 1, 'open');
    for (const [name, rest] of [['ld_set_drain', ['1 hour', 'why', 'op@desk']], ['ld_clear_drain', []]]) {
      await assert.rejects(call(admin, name, 'ghost', ...rest), (err) => err.code === 'P0002' && /never registered/.test(err.message), name);
      await assert.rejects(call(admin, name, 'nobody', ...rest), (err) => err.code === 'P0002' && /no agent principal for host nobody/.test(err.message), name);
    }
    await queued(w, 1);
    assert.equal((await claimAs(w, logins.a2)).status, 'claimed');
    const s1 = await w.as(logins.s1);
    assert.deepEqual(await call(s1, 'ld_runner_drains'), [], 'no runner has a drain yet');
    await drain(w, 'a2');
    const [entry, ...rest] = await call(s1, 'ld_runner_drains');
    assert.deepEqual([entry.host, entry.draining, entry.leases, entry.reason, entry.by, rest.length], ['a2', true, 1, 'sim run', 'op@desk', 0]);
    assert.equal(Date.parse(entry.drain_until) - Date.parse(entry.since), HOUR);
    assert.deepEqual((await call(s1, 'ld_runner_drains', 'x')).map((e) => [e.host, e.drain_until, e.draining, e.leases]), [['x', null, false, 0]]);
    assert.deepEqual(await call(s1, 'ld_runner_drains', 'nobody'), []);
  },

  [H_UNTIL_LIFTED]: async (w) => {
    await setNow(w, at(0));
    await queued(w, 3);
    const req = '22222222-2222-4222-8222-222222222222';
    const lease = await claimAs(w, logins.a2, { req });
    const row = await drain(w, 'a2', null);
    assert.deepEqual([row.drain_until, row.reason, row.by, Date.parse(row.since), row.leases], ['infinity', 'sim run', 'op@desk', T0, 1]);
    assert.equal((await claimAs(w, logins.a2, { req })).id, lease.id, 'a retried claim returns its lease');
    await start(await w.as(logins.a2), lease);
    await finish(await w.as(logins.a2), lease);
    assert.equal((await w.ticket(lease.id)).state, 'finished', 'the running lease finishes');
    assert.deepEqual(await claimAs(w, logins.a2), { status: 'none', draining: true, drain_until: 'infinity' });
    await setNow(w, at(30 * 24 * HOUR));
    assert.equal((await claimAs(w, logins.a2)).draining, true, '30 days later on the database clock');
    assert.equal((await claimAs(w, logins.x)).status, 'claimed', 'another runner claims');
  },

  [I_REREGISTER]: async (w) => {
    await queued(w, 1);
    await drain(w, 'a2', null);
    const before = await blockColumns(w, 'a2');
    await call(await w.as(logins.a2), 'ld_register', 'test2', 1, null);
    await call(await w.as(logins.admin), 'ld_set_principal', logins.a2, 'agent', 'a2', ['linux'], ['*'], 1, 'open');
    assert.deepEqual(await blockColumns(w, 'a2'), before);
    assert.equal((await claimAs(w, logins.a2)).draining, true);
  },

  [J_ARGUMENTS]: async (w) => {
    const admin = await w.as(logins.admin);
    const refused = async (interval, reason, by) => assert.rejects(call(admin, 'ld_set_drain', 'a2', interval, reason, by), (err) => err.code === '22023', JSON.stringify([interval, reason, by]));
    for (const reason of [null, '', ' \t', 'x'.repeat(201)]) await refused(null, reason, 'op@desk');
    for (const by of [null, '']) await refused(null, 'why', by);
    for (const interval of ['0 seconds', '-1 hour']) await refused(interval, 'why', 'op@desk');
    assert.deepEqual(await blockColumns(w, 'a2'), { drain_until: null, drain_reason: null, drain_by: null, drained_at: null }, 'a refusal writes nothing');
    const long = await drain(w, 'a2', '400 days', 'x'.repeat(200));
    assert.ok(Date.parse(long.drain_until) - Date.parse(long.since) > 399 * 24 * HOUR);
  },

  [K_SUBMIT]: async (w) => {
    await drain(w, 'a2', null);
    const s1 = await w.as(logins.s1);
    await assert.rejects(call(s1, 'ld_set_drain', 'x', null, 'why', 'me'), /permission denied for function ld_set_drain/);
    await assert.rejects(call(s1, 'ld_clear_drain', 'a2'), /permission denied for function ld_clear_drain/);
    assert.deepEqual((await call(s1, 'ld_runner_drains')).map((e) => [e.host, e.drain_until, e.draining]), [['a2', 'infinity', true]]);
  },

  [L_OLD_CLAIM]: async (w) => {
    const su = await w.su();
    const { rows: [{ def }] } = await su.query("SELECT pg_get_functiondef(oid) AS def FROM pg_proc WHERE pronamespace = 'lane_dispatch'::regnamespace AND proname = 'ld_claim'");
    const old = def.replace(GATE, '').replace(', r.drain_until INTO v_protocol, v_deny, v_drain_until', ' INTO v_protocol, v_deny').replace(' v_drain_until timestamptz;', '');
    assert.doesNotMatch(old, /drain_until/);
    await su.query(old);
    await assert.rejects(drain(w, 'a2', null), (err) => err.code === '55000' && /functions\.sql/.test(err.message));
    assert.deepEqual(await blockColumns(w, 'a2'), { drain_until: null, drain_reason: null, drain_by: null, drained_at: null });
  },

  [M_RELEASED]: async (w) => {
    await queued(w, 1);
    const admin = await w.as(logins.admin);
    for (const bad of ['0 seconds', '-1 hour']) await assert.rejects(call(admin, 'ld_set_drain', 'a2', bad), (err) => err.code === '22023', bad);
    const row = await call(admin, 'ld_set_drain', 'a2', '1 hour');
    assert.deepEqual([row.reason, row.by, Date.parse(row.drain_until) - Date.parse(row.since)], ['set without a reason', logins.admin, HOUR]);
    assert.equal((await claimAs(w, logins.a2)).draining, true);
    assert.equal((await call(admin, 'ld_set_drain', 'a2', null)).drain_until, null);
    assert.equal((await claimAs(w, logins.a2)).status, 'claimed');
  },
};

const CANARIES = [[A_DRAIN, GATE, ''], [B_EXPIRY, GATE, ''], [C_REPLAY, GATE, ''], [D_DRAIN_FIRST, GATE, ''], [E_CLAIM_FIRST, GATE, ''], [F_MAX, GATE, ''], [H_UNTIL_LIFTED, GATE, ''], [I_REREGISTER, GATE, '']];

describe('ld_claim honours runners.drain_until (PKG-628) on a disposable Postgres', { skip: pgSkipOption, timeout: 600000 }, () => {
  let cluster;
  before(async () => { cluster = await startDispatchCluster(); });
  after(async () => { await cluster?.closeClients(); cluster?.stop(); });
  afterEach(() => cluster.closeClients());

  for (const [name, scenario] of Object.entries(GUARDS)) test(name, async () => scenario(await World.create(cluster)));

  for (const [name, from, to] of CANARIES) {
    test(`canary: with the drain gate removed, "${name}" fails`, async (t) => {
      let failure;
      await GUARDS[name](await World.create(cluster, { mutate: [from, to] })).catch((err) => { failure = err; });
      assert.ok(failure, `"${name}" still passed with the gate removed, so it proves nothing`);
      t.diagnostic(`failed as expected: ${String(failure.message).split('\n')[0]}`);
    });
  }
});
