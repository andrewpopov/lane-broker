// @requires pg
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import pg from 'pg';
import { happens, scenarioSuite, sleep } from './agent-run-harness.js';
import { assertCanaryFails, proofMs, realSrc } from './helpers/mutant-module.js';
import { freshEnv, laneRun } from './helpers.js';
import { readAgentStatus } from '../src/agent/store.js';
import { loadEffectiveGlobalConfig, DEFAULT_GLOBAL_CONFIG } from '../src/config.js';
import { factsReporter } from '../src/agent/claims.js';
import { heldDeny, holdsFile, readHolds } from '../src/hold-store.js';

/**
 * PKG-748: a refusal of tests for a while is a `deny` hold in `holds.json` (`lane hold set <name> --deny <entry>`), with an owner, a
 * reason and an end. The running agent reports it beside its configured `deny` from the next claim on and stops at its end; while a
 * refusal may be lost it claims nothing. No test waits on a real end: a hold is ended by writing an end that has passed.
 */

const HOUR = 3_600_000;
const iso = (ms) => new Date(ms).toISOString();
const CFG = 'lane:adhoc/pkg748-config';
const HELD = 'repo:adhoc';
const TOOL = 'sh';

const sink = () => {
  const stream = { text: '', write(chunk) { stream.text += chunk; return true; } };
  return stream;
};

/** `lane hold` of the tree under `load`, for the broker home and state root of `ctx`, with hold settings that do not exist. */
async function hold(ctx, args, { now = Date.now(), load = realSrc } = {}) {
  const { holdCommand } = await load('hold.js');
  const out = sink();
  const err = sink();
  const { exitCode } = await holdCommand(args, { now, out, err, home: ctx.home, root: ctx.state, env: { HOLD_SETTINGS: path.join(ctx.home, 'no-hold-settings.json') } });
  return { exitCode, stdout: out.text, stderr: err.text };
}

const denyArgs = (name, entries, ...rest) => ['set', name, '--deny', entries, '--owner', 'fleet-head', '--reason', 'PKG-748 check', ...rest];

async function denyHold(ctx, name, entries, { load, now, rest = ['--for', '1h'] } = {}) {
  const r = await hold(ctx, denyArgs(name, entries, ...rest), { load, now });
  assert.equal(r.exitCode, 0, r.stderr);
  return r;
}

/** Replace `holds.json` whole, by a rename, so a running agent never reads half of it. */
function writeHoldsText(home, text) {
  const file = holdsFile(home);
  fs.writeFileSync(`${file}.next`, text);
  fs.renameSync(`${file}.next`, file);
}

const writeHolds = (home, holds) => writeHoldsText(home, JSON.stringify({ holds }, null, 2));

const denyEntry = (deny, over = {}) => ({ deny, owner: 'fleet-head', reason: 'PKG-748 check', since: iso(Date.now() - 1000), end: iso(Date.now() + HOUR), keep: false, ticket: null, renewals: 0, ...over });

/** End the hold `name` now: its end becomes a time that has passed. */
function endHold(home, name) {
  const { holds } = JSON.parse(fs.readFileSync(holdsFile(home), 'utf8'));
  writeHolds(home, { ...holds, [name]: { ...holds[name], end: iso(Date.now() - 1000) } });
}

const runnerDeny = async (w) => [...(await (await w.su()).query("SELECT deny FROM lane_dispatch.runners WHERE host = 'a1'")).rows[0].deny].sort();
const reportedWith = (agent, entry) => agent.callsTo('ld_report_facts').some(([, , deny]) => deny.includes(entry));
const epoch = async (w, ticket) => (await w.ticket(ticket.id)).epoch;
const dropReportFacts = async (w) => (await w.su()).query('DROP FUNCTION lane_dispatch.ld_report_facts(text[], jsonb, text[])');

/** As tests/agent-first-work.test.js: the first ld_claim's answer is lost, after its commit or not, and `onLost` runs before the retry. */
const lostClaim = (commit, onLost) => {
  let lost = false;
  return async (config) => {
    const client = new pg.Client(config);
    client.on('error', () => {});
    await client.connect();
    const query = client.query.bind(client);
    client.query = async (...args) => {
      if (lost || !String(args[0]).includes('ld_claim(')) return query(...args);
      lost = true;
      if (commit) await query(...args);
      await onLost();
      throw Object.assign(new Error('Connection terminated'), { code: '08006' });
    };
    return client;
  };
};

const SET_RUNNING = 'a running agent reports lane hold set --deny before its next claim and does not claim the ticket; no restart';
const AFTER_END = 'after the end the entry leaves runners.deny, the configured entry stays, and the tickets are claimed, one that alone needs a tool at a later poll';
const KEPT = 'a --keep deny hold past its end is still reported, and listed overdue';
const NOT_JSON = 'a holds.json that is not JSON stops claims (paused:holds-unreadable), logged once; repaired, the agent claims again';
const BROKEN_DENY = 'a broken entry with a deny key stops claims; cleared, the agent claims again';
const BROKEN_MEMORY = 'a broken memory entry alone: the agent claims as before';
const OLD_WITH_HOLD = 'a queue without ld_report_facts and a deny hold in force: no ld_claim at all, also inside the retry interval';
const OLD_NO_HOLD = 'a queue without ld_report_facts and no deny hold: the agent claims as before';
const TOO_MANY = 'the config\'s and the holds\' entries over 32 together: ld_report_facts is never called, nothing is claimed, and the log names the total';
const LOST_ROLLED_BACK = 'a claim whose answer was lost before its commit, retried after a deny hold was set, takes nothing';
const LOST_COMMITTED = 'a claim whose answer was lost after its commit, retried after a deny hold was set, gets back only that claim';

const lostReply = async (w, rw, load, commit) => {
  const ticket = await rw.submit();
  const agent = await rw.agent({ load, coreOptions: { connect: lostClaim(commit, () => writeHolds(rw.ctx.home, { 'lost-reply': denyEntry([HELD]) })) } });
  const { readPendingClaim } = await load('agent/store.js');
  await happens('the retry was answered', () => agent.callsTo('ld_claim').length >= 2 && !readPendingClaim(rw.root), proofMs(load, 15_000));
  const [first, retry] = agent.callsTo('ld_claim');
  assert.notEqual(first[1], -1, 'the first send offered room');
  assert.equal(retry[1], -1, 'the retry offers nothing: the refusals in force differ from those last reported');
  await happens('the hold is reported', () => reportedWith(agent, HELD));
  return { ticket, agent };
};

const scenarios = {
  [SET_RUNNING]: async (w, rw, load) => {
    const agent = await rw.agent({ load, config: { deny: [CFG] } });
    await happens('the agent claimed once', () => agent.callsTo('ld_claim').length >= 1);
    await denyHold(rw.ctx, 'no-adhoc', HELD, { load });
    const ticket = await rw.submit();
    await happens('the hold is reported', () => reportedWith(agent, HELD), proofMs(load, 15_000));
    const reportedAt = agent.names().lastIndexOf('ld_report_facts');
    await happens('the agent claimed several times after it', () => agent.names().slice(reportedAt).filter((name) => name === 'ld_claim').length >= 3);
    assert.deepEqual(await runnerDeny(w), [CFG, HELD].sort());
    assert.equal(await epoch(w, ticket), 0, 'never claimed');
  },

  [AFTER_END]: async (w, rw, load) => {
    const agent = await rw.agent({ load, config: { deny: [CFG] } });
    await denyHold(rw.ctx, 'no-adhoc', HELD, { load });
    const plain = await rw.submit();
    const tooled = await rw.submit({ requires: [TOOL] });
    await happens('the hold is reported', () => reportedWith(agent, HELD));
    await sleep(300);
    assert.deepEqual([await epoch(w, plain), await epoch(w, tooled)], [0, 0], 'refused while the hold is in force');
    endHold(rw.ctx.home, 'no-adhoc');
    await rw.claimed(plain, proofMs(load, 60_000), 'after the end');
    await rw.claimed(tooled, proofMs(load, 60_000), 'the ticket that needs a tool, at a later poll');
    assert.deepEqual(await runnerDeny(w), [CFG], 'the configured entry stays');
  },

  [KEPT]: async (w, rw, load) => {
    await denyHold(rw.ctx, 'kept', HELD, { load, now: Date.now() - 2 * HOUR, rest: ['--for', '1h', '--keep'] });
    const ticket = await rw.submit();
    const agent = await rw.agent({ load });
    await happens('the kept hold is reported', () => reportedWith(agent, HELD), proofMs(load, 15_000));
    await sleep(300);
    assert.equal(await epoch(w, ticket), 0);
    const rows = JSON.parse((await hold(rw.ctx, ['list', '--json'], { load })).stdout).filter((row) => row.kind === 'deny');
    assert.deepEqual(rows.map((row) => [row.source, row.deny, row.overdue, row.expired]), [['holds.json: kept', [HELD], true, false]]);
  },

  [NOT_JSON]: async (w, rw, load) => {
    writeHoldsText(rw.ctx.home, '{ not json');
    const ticket = await rw.submit();
    await rw.agent({ load });
    await happens('paused:holds-unreadable', () => readAgentStatus(rw.root).claims === 'paused:holds-unreadable', proofMs(load, 15_000));
    await sleep(500);
    assert.equal(await epoch(w, ticket), 0);
    assert.equal(rw.logs.filter((line) => line.startsWith('holds: ')).length, 1, `logged once: ${rw.logs.join(' | ')}`);
    writeHolds(rw.ctx.home, {});
    await rw.claimed(ticket, 60_000, 'repaired');
  },

  [BROKEN_DENY]: async (w, rw, load) => {
    writeHolds(rw.ctx.home, { broken: denyEntry(['not a valid entry !']) });
    const ticket = await rw.submit();
    await rw.agent({ load });
    await happens('paused:holds-unreadable', () => readAgentStatus(rw.root).claims === 'paused:holds-unreadable', proofMs(load, 15_000));
    await sleep(300);
    assert.equal(await epoch(w, ticket), 0);
    assert.equal((await hold(rw.ctx, ['clear', 'broken'], { load })).exitCode, 0);
    await rw.claimed(ticket, 60_000, 'cleared');
  },

  [BROKEN_MEMORY]: async (w, rw, load) => {
    writeHolds(rw.ctx.home, { mem: { limits: { memoryReserveBytes: 'lots' }, owner: 'o', reason: 'r', since: iso(Date.now()), end: iso(Date.now() + HOUR), keep: false, ticket: null, renewals: 0 } });
    const ticket = await rw.submit();
    await rw.agent({ load });
    await rw.claimed(ticket, proofMs(load, 60_000));
  },

  [OLD_WITH_HOLD]: async (w, rw, load) => {
    await dropReportFacts(w);
    await denyHold(rw.ctx, 'no-adhoc', HELD, { load });
    const ticket = await rw.submit();
    const agent = await rw.agent({ load });
    const refused = () => rw.logs.filter((line) => line.includes('cannot enforce the deny hold')).length;
    await happens('several rounds refused', () => refused() >= 4, proofMs(load, 15_000));
    assert.equal(agent.callsTo('ld_report_facts').length, 1, 'asked once, then inside the retry interval');
    assert.equal(agent.callsTo('ld_claim').length, 0, 'no claim was sent');
    assert.equal(await epoch(w, ticket), 0);
    await happens('paused for an unsupported deny hold', () => readAgentStatus(rw.root).claims === 'paused:deny-unsupported');
    endHold(rw.ctx.home, 'no-adhoc');
    await rw.claimed(ticket, 60_000, 'after the unsupported hold ended');
    await happens('claims running again', () => readAgentStatus(rw.root).claims === 'running');
  },

  [OLD_NO_HOLD]: async (w, rw, load) => {
    await dropReportFacts(w);
    const ticket = await rw.submit();
    await rw.agent({ load, config: { deny: [CFG] } });
    await rw.claimed(ticket, proofMs(load, 60_000));
  },

  [TOO_MANY]: async (w, rw, load) => {
    const configured = Array.from({ length: 20 }, (_, i) => `lane:adhoc/c${i}`);
    await denyHold(rw.ctx, 'many', Array.from({ length: 13 }, (_, i) => `lane:adhoc/h${i}`).join(','), { load });
    const ticket = await rw.submit();
    const agent = await rw.agent({ load, config: { deny: configured } });
    await happens('the total is named', () => rw.logs.some((line) => line.includes('33 different entries')), proofMs(load, 15_000));
    await sleep(300);
    assert.equal(agent.callsTo('ld_report_facts').length, 0, 'ld_report_facts was never called');
    assert.equal(agent.callsTo('ld_claim').length, 0);
    assert.equal(await epoch(w, ticket), 0);
    await happens('paused for too many deny entries', () => readAgentStatus(rw.root).claims === 'paused:deny-too-many');
    endHold(rw.ctx.home, 'many');
    await rw.claimed(ticket, 60_000, 'after the over-limit hold ended');
    await happens('claims running again', () => readAgentStatus(rw.root).claims === 'running');
  },

  [LOST_ROLLED_BACK]: async (w, rw, load) => {
    const { ticket } = await lostReply(w, rw, load, false);
    assert.equal(await epoch(w, ticket), 0, 'the retry claimed nothing');
  },

  'an old queue cannot claim on retry when a new hold repeats the configured deny': async (w, rw, load) => {
    await dropReportFacts(w);
    const ticket = await rw.submit();
    const agent = await rw.agent({ load, config: { deny: [HELD] }, coreOptions: {
      connect: lostClaim(false, () => writeHolds(rw.ctx.home, { overlap: denyEntry([HELD]) })),
    } });
    const { readPendingClaim } = await load('agent/store.js');
    await happens('the old queue replay answered', () => agent.callsTo('ld_claim').length >= 2 && !readPendingClaim(rw.root));
    const [first, retry] = agent.callsTo('ld_claim');
    assert.notEqual(first[1], -1, 'the first send offered room');
    assert.equal(retry[1], -1, 'the active hold requires enforcement despite the unchanged list');
    assert.equal(await epoch(w, ticket), 0);
  },

  'a reconnect after losing the queue deny state replays the pending claim and republishes the hold': async (w, rw, load) => {
    await denyHold(rw.ctx, 'restore', HELD, { load });
    const ticket = await rw.submit();
    const restoreDeny = async () => {
      await (await w.su()).query("UPDATE lane_dispatch.runners SET deny = '{}' WHERE host = 'a1'");
    };
    const agent = await rw.agent({ load, coreOptions: { connect: lostClaim(false, restoreDeny) } });
    await happens('normal offers resume after a replay', () => agent.callsTo('ld_claim').length >= 3);
    const [first, retry, next] = agent.callsTo('ld_claim');
    assert.notEqual(first[1], -1);
    assert.equal(retry[1], -1, 'the new connection has not reported the active hold');
    assert.notEqual(next[1], -1, 'offers resume after the report');
    assert.equal(agent.callsTo('ld_report_facts').length, 2);
    assert.deepEqual(await runnerDeny(w), [HELD]);
    assert.equal(await epoch(w, ticket), 0);
  },

  [LOST_COMMITTED]: async (w, rw, load) => {
    const { ticket } = await lostReply(w, rw, load, true);
    assert.equal(await epoch(w, ticket), 1, 'the committed claim is the one recovered');
  },
};

const canaries = [
  [SET_RUNNING, 'agent/claims.js', ['  const report = async (evaluated) => {\n    const holds = [...new Set(held())];\n', '  const first = [...new Set(held())];\n  const report = async (evaluated) => {\n    const holds = first;\n']],
  [AFTER_END, 'hold-store.js', ['if (entry.deny && holdInForce(entry, now)) for', 'if (entry.deny) for']],
  [KEPT, 'hold-store.js', ['export const holdInForce = (entry, now) => entry.keep || now', 'export const holdInForce = (entry, now) => now']],
  [NOT_JSON, 'hold-store.js', ['if (store.error) throw new Error(`${store.error}; a deny hold in it may be lost`);', 'if (store.error) return [];']],
  [BROKEN_DENY, 'hold-store.js', ['    throw new Error(`${holdsFile(home)}: hold', '    return [];\n    throw new Error(`${holdsFile(home)}: hold']],
  [BROKEN_MEMORY, 'hold-store.js', ["if (store.holds.has(name) || (isPlainObject(entry) && !Object.hasOwn(entry, 'deny'))) continue;", 'if (store.holds.has(name)) continue;']],
  [OLD_WITH_HOLD, 'agent/claims.js', ['    if (unsupportedAt !== null && now() - unsupportedAt < retryMs) {\n      if (holds.length > 0) throw unenforced();\n', '    if (unsupportedAt !== null && now() - unsupportedAt < retryMs) {\n']],
  [OLD_WITH_HOLD, 'agent/claims.js', ['      warned = true;\n      if (holds.length > 0) throw unenforced();\n', '      warned = true;\n']],
  // "throw always" in both places: thrown only after the missing function, the next round inside the retry interval would still claim
  [OLD_NO_HOLD, 'agent/claims.js', [
    ['    if (unsupportedAt !== null && now() - unsupportedAt < retryMs) {\n      if (holds.length > 0) throw unenforced();\n', '    if (unsupportedAt !== null && now() - unsupportedAt < retryMs) {\n      throw unenforced();\n'],
    ['      warned = true;\n      if (holds.length > 0) throw unenforced();\n', '      warned = true;\n      throw unenforced();\n'],
  ]],
  [TOO_MANY, 'agent/claims.js', ['    if (all.length > MAX_DENY_ENTRIES) throw', '    if (false) throw']],
  [LOST_ROLLED_BACK, 'agent/run.js', ['reportFacts.stale() || ', '']],
];

scenarioSuite('lane agent: deny holds (PKG-748)', { scenarios, canaries });

// The hold command, the store and the reporter alone: no queue.

const ctxOf = () => freshEnv();

for (const [label, args] of [
  ['no end', ['set', 'd', '--deny', HELD, '--owner', 'o', '--reason', 'why']],
  ['no owner', ['set', 'd', '--deny', HELD, '--reason', 'why', '--for', '1h']],
  ['no reason', ['set', 'd', '--deny', HELD, '--owner', 'o', '--for', '1h']],
  ['a bad entry', ['set', 'd', '--deny', `${HELD},lane:towerpower/test`, '--owner', 'o', '--reason', 'why', '--for', '1h']],
  ['--memory-reserve beside it', ['set', 'd', '--deny', HELD, '--memory-reserve', '1000', '--owner', 'o', '--reason', 'why', '--for', '1h']],
]) {
  test(`set --deny refuses ${label}: exit 2 and no file`, async () => {
    const ctx = ctxOf();
    const r = await hold(ctx, args);
    assert.equal(r.exitCode, 2, r.stderr);
    assert.match(r.stderr, /nothing was written/);
    assert.equal(fs.existsSync(holdsFile(ctx.home)), false);
  });
}

test('canary (hold-store.js): with the check of a deny entry removed, set --deny takes a bad entry', async () => {
  await assertCanaryFails('hold-store.js', ['      if (problem) return `"deny" entry', '      if (false) return `"deny" entry'], async (load) => {
    const ctx = ctxOf();
    const r = await hold(ctx, ['set', 'd', '--deny', 'lane:towerpower/test', '--owner', 'o', '--reason', 'why', '--for', '1h'], { load });
    assert.equal(r.exitCode, 2, 'a bad entry is refused');
    assert.match(r.stderr, /"deny" entry "lane:towerpower\/test"/);
  });
});

const listCycle = async (load) => {
  const ctx = ctxOf();
  const now = Date.parse('2026-12-28T20:00:00.000Z');
  const set = await hold(ctx, [...denyArgs('no-adhoc', `${HELD},${CFG}`, '--for', '2h'), '--ticket', 'PKG-748'], { now, load });
  assert.equal(set.exitCode, 0, set.stderr);
  assert.match(set.stdout, /set holds\.json: no-adhoc deny \["repo:adhoc","lane:adhoc\/pkg748-config"\] until 2026-12-28T22:00:00\.000Z/);
  assert.ok(set.stdout.includes(`file ${holdsFile(ctx.home)}`), set.stdout);
  const text = await hold(ctx, ['list'], { now, load });
  assert.match(text.stdout, /holds\.json: no-adhoc deny \["repo:adhoc","lane:adhoc\/pkg748-config"\] in force, ends 2026-12-28T22:00:00\.000Z; fleet-head: PKG-748 check \[PKG-748\]/);
  const rows = JSON.parse((await hold(ctx, ['list', '--json'], { now, load })).stdout);
  assert.deepEqual(rows, [{
    kind: 'deny', source: 'holds.json: no-adhoc', deny: [HELD, CFG],
    hold: { owner: 'fleet-head', reason: 'PKG-748 check', since: iso(now), keep: false, askAt: null, ticket: 'PKG-748', renewals: 0 },
    end: '2026-12-28T22:00:00.000Z', expired: false, overdue: false,
  }]);
  assert.equal((await hold(ctx, ['clear', 'no-adhoc'], { now, load })).exitCode, 0);
  assert.equal((await hold(ctx, ['list'], { now, load })).stdout, 'no holds\n');
};

test('set, list, list --json and clear: owner, reason, end and entries are shown, then gone', () => listCycle(realSrc));

test('canary (hold.js): with deny left out of the row, the listing test fails', async () => {
  await assertCanaryFails('hold.js', ["{ kind: 'deny', source: holdSource(name), deny: entry.deny }", "{ kind: 'deny', source: holdSource(name) }"], listCycle);
});

const noLimit = async (load) => {
  const ctx = ctxOf();
  const now = Date.parse('2026-12-28T20:00:00.000Z');
  assert.equal((await hold(ctx, denyArgs('no-adhoc', HELD, '--for', '1h'), { now, load })).exitCode, 0);
  const { loadEffectiveGlobalConfig: effective } = await load('config.js');
  let result;
  assert.doesNotThrow(() => { result = effective({ home: ctx.home, now, readOnly: true }); });
  assert.equal(result.config.memoryReserveBytes, DEFAULT_GLOBAL_CONFIG.memoryReserveBytes);
  assert.equal(result.files.includes('holds.json: no-adhoc'), false);
  assert.deepEqual([result.faults ?? [], result.expires, result.expired], [[], {}, []]);
};

test('a deny hold changes no limit in loadEffectiveGlobalConfig and gives no fault', () => noLimit(realSrc));

test('canary (hold-store.js): without the skip in applyHolds, the deny hold breaks the config', async () => {
  await assertCanaryFails('hold-store.js', ['    if (entry.deny) continue;\n', ''], noLimit);
});

const aggregate = async (load) => {
  const ctx = ctxOf();
  const now = Date.parse('2026-12-28T20:00:00.000Z');
  const list = (prefix, n) => Array.from({ length: n }, (_, i) => `lane:adhoc/${prefix}${i}`).join(',');
  assert.equal((await hold(ctx, denyArgs('first', list('a', 20), '--for', '1h'), { now, load })).exitCode, 0);
  const second = await hold(ctx, denyArgs('second', `${list('a', 5)},${list('b', 13)}`, '--for', '1h'), { now, load });
  assert.equal(second.exitCode, 2, 'each hold is valid alone, together they name 33');
  assert.match(second.stderr, /33 different entries/);
  assert.deepEqual(Object.keys(readHolds(ctx.home).raw), ['first']);
  assert.equal((await hold(ctx, denyArgs('third', list('a', 20), '--for', '1h'), { now, load })).exitCode, 0, 'entries named twice count once');
};

test('set refuses deny holds in force that would name more than 32 different entries; a lifted one does not count', async () => {
  await aggregate(realSrc);
  const ctx = ctxOf();
  const now = Date.parse('2026-12-28T20:00:00.000Z');
  assert.equal((await hold(ctx, denyArgs('old', Array.from({ length: 30 }, (_, i) => `lane:adhoc/o${i}`).join(','), '--for', '1h'), { now })).exitCode, 0);
  assert.equal((await hold(ctx, denyArgs('new', Array.from({ length: 30 }, (_, i) => `lane:adhoc/n${i}`).join(','), '--for', '1h'), { now: now + 2 * HOUR })).exitCode, 0);
});

test('canary (hold.js): without the check of the total, set takes 33 entries in two holds', async () => {
  await assertCanaryFails('hold.js', ['if (total > MAX_DENY_ENTRIES) return', 'if (false) return'], aggregate);
});

test('heldDeny: no file is none; entries of the holds in force, each once; ended and memory holds give none; a broken deny entry throws, a broken memory one does not', () => {
  const ctx = ctxOf();
  const now = Date.now();
  assert.deepEqual(heldDeny(ctx.home, now), []);
  writeHolds(ctx.home, {
    a: denyEntry([HELD, CFG]), b: denyEntry([CFG]), ended: denyEntry(['lane:adhoc/ended'], { end: iso(now - 1000) }), kept: denyEntry(['lane:adhoc/kept'], { end: iso(now - 1000), keep: true }),
    mem: { limits: { memoryReserveBytes: 1000 }, owner: 'o', reason: 'r', since: iso(now), end: iso(now + HOUR), keep: false, ticket: null, renewals: 0 },
    brokenmem: { limits: {} },
  });
  assert.deepEqual(heldDeny(ctx.home, now).sort(), [CFG, HELD, 'lane:adhoc/kept'].sort());
  writeHolds(ctx.home, { broken: { deny: 'repo:adhoc' } });
  assert.throws(() => heldDeny(ctx.home, now), /hold "broken".*a deny hold may be lost/);
  writeHolds(ctx.home, { both: denyEntry([HELD], { limits: { memoryReserveBytes: 1 } }) });
  assert.throws(() => heldDeny(ctx.home, now), /"limits" or "deny", not both/);
  writeHolds(ctx.home, { odd: 'text' });
  assert.throws(() => heldDeny(ctx.home, now), /hold "odd"/);
  writeHoldsText(ctx.home, '[]');
  assert.throws(() => heldDeny(ctx.home, now), /no "holds" object/);
});

test('the reporter reads held on each report, sends each entry once, and is stale while the holds in force differ from those reported or throw', async () => {
  const sent = [];
  let holds = [];
  const held = () => {
    if (holds instanceof Error) throw holds;
    return holds;
  };
  const report = factsReporter({ ld: { reportFacts: async (...args) => { sent.push(args[2]); } }, deny: [CFG], held });
  const evaluated = { satisfied: [], unmet: {} };
  assert.equal(report.stale(), false, 'before any report: the configured deny');
  await report(evaluated);
  holds = [HELD, CFG];
  assert.equal(report.stale(), true);
  await report(evaluated);
  assert.equal(report.stale(), false);
  holds = new Error('unreadable');
  assert.equal(report.stale(), true);
  await assert.rejects(report(evaluated), /unreadable/);
  assert.deepEqual(sent, [[CFG], [CFG, HELD]]);
});

test('an unsupported report goes stale when a hold duplicates configured deny on the same connection', async () => {
  let holds = [];
  const ld = { reportFacts: async () => { throw Object.assign(new Error('function does not exist'), { code: '42883' }); } };
  const report = factsReporter({ ld, deny: [CFG], held: () => holds });
  await report({ satisfied: [], unmet: {} });
  assert.equal(report.stale(), false);
  holds = [CFG];
  assert.equal(report.stale(), true);
});

test('lane --help shows the --deny form of lane hold set', async () => {
  const r = await laneRun(['--help'], { env: ctxOf().env });
  assert.match(r.stdout, /lane hold set <name> --deny <entry>\[,<entry>\.\.\.\] --owner <o> --reason "<why>" \(--for <length> \| --until <iso>\)/);
});

test('loadEffectiveGlobalConfig of the real tree ignores a deny hold beside a memory hold', () => {
  const ctx = ctxOf();
  const now = Date.now();
  writeHolds(ctx.home, { d: denyEntry([HELD]), m: { limits: { memoryReserveBytes: 9e9 }, owner: 'o', reason: 'r', since: iso(now), end: iso(now + HOUR), keep: false, ticket: null, renewals: 0 } });
  const result = loadEffectiveGlobalConfig({ home: ctx.home, now, readOnly: true });
  assert.equal(result.config.memoryReserveBytes, 9e9);
  assert.deepEqual(result.files.filter((file) => file.startsWith('holds.json')), ['holds.json: m']);
});
