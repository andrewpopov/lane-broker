// @requires pg
import { describe, test, before, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { pgSkipOption } from './lane-db-harness.js';
import { denyEntryProblem } from '../src/agent/facts.js';
import { repoName } from '../src/repo-name.js';
import { startDispatchCluster, World, logins, call, enqueue, claim, finish, setNow, openRepoMode, tid } from './lane-dispatch-fixture.js';

/** BRAIN-2082: a runner's deny list (runners.deny, reported by ld_report_facts) is honoured by discovery, claim selection and the head reservation through one predicate. */

const T0 = Date.parse('2030-01-01T00:00:00Z');
const at = (ms) => new Date(T0 + ms).toISOString();
const MINUTE = 60_000;
const report = async (w, login, { satisfied = [], unmet = {}, deny = [] } = {}) => call(await w.as(login), 'ld_report_facts', satisfied, JSON.stringify(unmet), deny);
const claimAs = async (w, login, options) => claim(await w.as(login), options);
const runnerRow = async (w, host) => (await (await w.su()).query('SELECT facts, unmet, deny, facts_at FROM lane_dispatch.runners WHERE host = $1', [host])).rows[0];
const invalid = (pattern) => (err) => err.code === '22023' && pattern.test(err.message);

const DENY_REPO = 'a runner that denies repo:repoB never claims a repoB ticket, and still claims the repoA ticket behind it';
const DENY_LANE = 'lane:<repo>/<lane> denies exactly that lane';
const STAMPED = 'the name a submitter stamps is one a deny entry may hold, and the queue matches it';
const DENY_REQ = 'a deny entry equal to a requirement of the ticket denies the ticket';
const HEAD = 'a denied aged head neither reserves nor blocks: the permitted work behind it claims, and without the deny the head still reserves';
const EMPTY = 'an empty deny, and a runner that never reported, behave as before';
const NEEDED = 'ld_needed_tools omits the requirements only denied tickets carry';
const REPORT = 'ld_report_facts stores the runner\'s facts under the calling login, accepts the bounds and refuses one past them';

const GUARDS = {
  [DENY_REPO]: async (w) => {
    const s1 = await w.as(logins.s1);
    await report(w, logins.a2, { deny: ['repo:repoB'] });
    await enqueue(s1, tid(1), { repo: 'repoB' });
    assert.equal((await claimAs(w, logins.a2)).status, 'none', 'the only ticket is denied');
    assert.equal((await w.ticket(tid(1))).state, 'queued');
    await enqueue(s1, tid(2));
    assert.equal((await claimAs(w, logins.a2)).id, tid(2));
    assert.equal((await claimAs(w, logins.x)).id, tid(1), 'another runner that does not deny repoB takes it');
  },

  [DENY_LANE]: async (w) => {
    await enqueue(await w.as(logins.s1), tid(1));
    await report(w, logins.a2, { deny: ['lane:repoA/other', 'lane:repoB/test'] });
    const got = await claimAs(w, logins.a2);
    assert.equal(got.id, tid(1), 'another lane and another repo');
    await finish(await w.as(logins.a2), got);
    await enqueue(await w.as(logins.s1), tid(2));
    await report(w, logins.a2, { deny: ['lane:repoA/test'] });
    assert.equal((await claimAs(w, logins.a2)).status, 'none');
  },

  [STAMPED]: async (w) => {
    const repo = repoName('https://github.com/popovlabs/towerpower.git');
    for (const [n, entry] of [[1, `lane:${repo}/test`], [2, `repo:${repo}`]]) {
      assert.equal(denyEntryProblem(entry), null, entry);
      await enqueue(await w.as(logins.s1), tid(n), { repo: 'towerpower', repoName: repo });
      await report(w, logins.a2, { deny: [entry] });
      assert.equal((await claimAs(w, logins.a2)).status, 'none', entry);
    }
    assert.equal(denyEntryProblem('repo:adhoc'), null);
    assert.match(denyEntryProblem('lane:towerpower/test'), /full lowercase repo name/, 'a short name would never match');
    assert.match(denyEntryProblem('repo:towerpower'), /full lowercase repo name/);
  },

  [DENY_REQ]: async (w) => {
    await enqueue(await w.as(logins.s1), tid(1), { requires: ['tool:node>=22'] });
    const has = ['tool:node>=22'];
    await report(w, logins.a2, { satisfied: has, deny: ['tool:node>=22'] });
    assert.equal((await claimAs(w, logins.a2, { has })).status, 'none');
    await report(w, logins.a2, { satisfied: has, deny: ['tool:node>=23'] });
    assert.equal((await claimAs(w, logins.a2, { has })).id, tid(1));
  },

  [HEAD]: async (w) => {
    await openRepoMode(w, logins.a1);
    await setNow(w, at(0));
    await enqueue(await w.as(logins.s1), tid(9), { cpu: 2 });
    await claimAs(w, logins.a1, { cpu: 12, capacity: 12 });
    await enqueue(await w.as(logins.s1), tid(1), { repo: 'repoB', cpu: 8 });
    await setNow(w, at(61 * MINUTE));
    await enqueue(await w.as(logins.s1), tid(2), { cpu: 4 });
    assert.deepEqual(await claimAs(w, logins.a1, { cpu: 6, capacity: 12 }), { status: 'none', reserved_for: tid(1) }, 'the control: an undenied aged head holds the runner back');
    await report(w, logins.a1, { deny: ['repo:repoB'] });
    assert.equal((await claimAs(w, logins.a1, { cpu: 6, capacity: 12 })).id, tid(2), 'the denied head is no head for this runner');
  },

  [EMPTY]: async (w) => {
    const s1 = await w.as(logins.s1);
    await enqueue(s1, tid(1), { repo: 'repoB' });
    await enqueue(s1, tid(2), { repo: 'repoB' });
    assert.equal((await claimAs(w, logins.a2)).id, tid(1), 'a runner that never reported');
    await report(w, logins.x, { deny: [] });
    assert.equal((await claimAs(w, logins.x)).id, tid(2), 'a runner that reported an empty deny');
    assert.deepEqual((await runnerRow(w, 'a2')).deny, []);
  },

  [NEEDED]: async (w) => {
    const s1 = await w.as(logins.s1);
    await enqueue(s1, tid(1), { repo: 'repoB', requires: ['gh', 'ffmpeg'] });
    await enqueue(s1, tid(2), { requires: ['jq', 'ffmpeg'] });
    const a2 = await w.as(logins.a2);
    assert.deepEqual(await call(a2, 'ld_needed_tools'), ['ffmpeg', 'gh', 'jq']);
    await report(w, logins.a2, { deny: ['repo:repoB'] });
    assert.deepEqual(await call(a2, 'ld_needed_tools'), ['ffmpeg', 'jq'], 'gh is carried only by the denied ticket');
    await report(w, logins.a2, { deny: ['ffmpeg'] });
    assert.deepEqual(await call(a2, 'ld_needed_tools'), [], 'every ticket carries a denied requirement');
    assert.deepEqual(await call(await w.as(logins.x), 'ld_needed_tools'), ['ffmpeg', 'gh', 'jq'], 'another runner is unaffected');
  },

  [REPORT]: async (w) => {
    const unmet = { 'tool:node>=22': 'node 20.1.0 is below 22.0.0' };
    const answer = await report(w, logins.a1, { satisfied: ['rg', 'os:linux'], unmet, deny: ['repo:repoB'] });
    assert.deepEqual(answer, { host: 'a1', satisfied: 2, unmet: 1, deny: 1 });
    assert.deepEqual(await runnerRow(w, 'x'), { facts: null, unmet: null, deny: [], facts_at: null }, 'another runner is untouched');
    const row = await runnerRow(w, 'a1');
    assert.deepEqual([row.facts, row.unmet, row.deny], [['rg', 'os:linux'], unmet, ['repo:repoB']]);
    assert.ok(row.facts_at instanceof Date);
    const edge = 'x'.repeat(120);
    await report(w, logins.a1, { satisfied: Array.from({ length: 64 }, (_, i) => `r${i}`), unmet: Object.fromEntries(Array.from({ length: 32 }, (_, i) => [String(i).padStart(120, 'k'), edge])), deny: Array.from({ length: 32 }, (_, i) => `repo:r${i}`) });
    await assert.rejects(report(w, logins.a1, { satisfied: Array.from({ length: 65 }, (_, i) => `r${i}`) }), invalid(/satisfied has 65/));
    await assert.rejects(report(w, logins.a1, { unmet: Object.fromEntries(Array.from({ length: 33 }, (_, i) => [`k${i}`, 'v'])) }), invalid(/more than 32 keys/));
    await assert.rejects(report(w, logins.a1, { deny: Array.from({ length: 33 }, (_, i) => `repo:r${i}`) }), invalid(/deny has 33/));
    await assert.rejects(report(w, logins.a1, { satisfied: ['x'.repeat(121)] }), invalid(/120 characters/));
    await assert.rejects(report(w, logins.a1, { deny: ['x'.repeat(121)] }), invalid(/120 characters/));
    await assert.rejects(report(w, logins.a1, { unmet: { ['k'.repeat(121)]: 'v' } }), invalid(/120 characters/));
    await assert.rejects(report(w, logins.a1, { unmet: { k: 'v'.repeat(121) } }), invalid(/120 characters/));
    await assert.rejects(report(w, logins.a1, { unmet: { k: 1 } }), invalid(/120 characters/));
    await assert.rejects(call(await w.as(logins.a1), 'ld_report_facts', [], '[]', []), invalid(/JSON object/));
    await assert.rejects(call(await w.as(logins.s1), 'ld_report_facts', [], '{}', []), (err) => err.code === '42501', 'a submitter holds no runner row');
    assert.equal((await runnerRow(w, 'a1')).deny.length, 32, 'a refused report changes nothing');
  },
};

const CLAIM_DENIED = "     AND NOT lane_dispatch.denied(v_deny, lane_dispatch.ticket_repo(t.header), t.lane, t.requires)\n";
// PKG-753: the focus max condition sits between the deny line and the weight fit in the claim query.
const CLAIM_FULL = "     AND (t.priority >= 9 OR cardinality(v_full) = 0 OR NOT coalesce(lane_dispatch.focus_group(t.header, v_focus, v_levels) = ANY (v_full), false))\n";
const CANARIES = [
  [DENY_REPO, "RETURN coalesce(p_deny, '{}') && (", "RETURN false AND coalesce(p_deny, '{}') && ("],
  [DENY_LANE, "'lane:' || p_repo_name || '/' || p_lane", "'lane:' || p_repo_name || '/' || p_repo_name"],
  [DENY_REQ, "|| coalesce(p_requires, '{}'));\nEND $$;\n\n-- BRAIN-2082: the runner", ");\nEND $$;\n\n-- BRAIN-2082: the runner"],
  [DENY_REPO, `${CLAIM_DENIED}${CLAIM_FULL}     AND lane_dispatch.ticket_weight(t.header, p_weight_limit)`, `${CLAIM_FULL}     AND lane_dispatch.ticket_weight(t.header, p_weight_limit)`],
  [HEAD, `p_capacity_mem, p_free_mem)\n     AND (t.id = v_t.id OR t.priority >= 4 OR v_low_hold = interval '0')\n     AND NOT (t.lane_key = ANY (coalesce(p_held_keys, '{}')))\n     AND t.requires <@ coalesce(p_has_tools, '{}')\n${CLAIM_DENIED}`, `p_capacity_mem, p_free_mem)\n     AND (t.id = v_t.id OR t.priority >= 4 OR v_low_hold = interval '0')\n     AND NOT (t.lane_key = ANY (coalesce(p_held_keys, '{}')))\n     AND t.requires <@ coalesce(p_has_tools, '{}')\n`],
  [NEEDED, "AND NOT lane_dispatch.denied(v_deny, lane_dispatch.ticket_repo(t.header), t.lane, t.requires));", ');'],
  [EMPTY, "SELECT r.protocol, r.deny, r.drain_until INTO v_protocol, v_deny, v_drain_until", "SELECT r.protocol, '{repo:repoB}'::text[], r.drain_until INTO v_protocol, v_deny, v_drain_until"],
  [REPORT, "UPDATE lane_dispatch.runners SET facts = v_satisfied, unmet = v_unmet, deny = v_deny, facts_at = lane_dispatch.now() WHERE host = v_me.host;", "UPDATE lane_dispatch.runners SET facts = v_satisfied, unmet = v_unmet, deny = v_deny, facts_at = lane_dispatch.now() WHERE host <> v_me.host;"],
  [REPORT, "IF cardinality(v_deny) > 32 THEN", "IF cardinality(v_deny) > 3200 THEN"],
];

describe('lane_dispatch honours a runner\'s deny list (BRAIN-2082) on a disposable Postgres', { skip: pgSkipOption, timeout: 600000 }, () => {
  let cluster;
  before(async () => { cluster = await startDispatchCluster(); });
  after(async () => { await cluster?.closeClients(); cluster?.stop(); });
  afterEach(() => cluster.closeClients());

  for (const [name, scenario] of Object.entries(GUARDS)) test(name, async () => scenario(await World.create(cluster)));

  for (const [name, from, to] of CANARIES) {
    test(`canary: with "${from.trim().slice(0, 50).replaceAll('\n', ' ')}" mutated, "${name}" fails`, async (t) => {
      let failure;
      await GUARDS[name](await World.create(cluster, { mutate: [from, to] })).catch((err) => { failure = err; });
      assert.ok(failure, `"${name}" still passed with the guard removed, so it proves nothing`);
      assert.equal(failure.code, 'ERR_ASSERTION', `failed, but not on an assertion: ${failure.stack}`);
      t.diagnostic(`failed as expected: ${String(failure.message).split('\n')[0]}`);
    });
  }
});
