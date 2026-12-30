// @requires pg
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import pg from 'pg';
import { makeTmpDir } from './helpers/tmp.js';
import { assertCanaryFails, proofMs, realSrc } from './helpers/mutant-module.js';
import { recordingFetch, gatedQuery, happens, scenarioSuite, sleep } from './agent-run-harness.js';
import { call, claim, logins } from './lane-dispatch-fixture.js';
import { agentPg } from './agent-harness.js';

const DAYS = ['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun'];
const LA = 'America/Los_Angeles';
const entry = (name, days, from, to, { timezone = LA, leadMinutes = 30 } = {}) => ({ name, leadMinutes, schedule: { timezone, available: [{ days, from, to }] } });
const PLA = entry('pla', ['mon'], '01:10', '07:00');
// Monday 2027-01-04 and Tuesday 2027-01-05 in Los Angeles (UTC-8).
const monday = (h, m) => Date.UTC(2027, 0, 4, h + 8, m);
const tuesday = (h, m) => monday(h + 24, m);

const holder = async (load) => {
  const { firstWorkHold } = await load('agent/claims.js');
  return (list, at) => firstWorkHold(list, at);
};

const leadEdge = async (load) => {
  const hold = await holder(load);
  assert.equal(hold([PLA], monday(0, 39)), null);
  assert.equal(hold([PLA], monday(0, 40)), 'pla');
  assert.equal(hold([PLA], monday(6, 59)), 'pla');
  assert.equal(hold([PLA], monday(7, 0)), null);
};

const midnight = async (load) => {
  const hold = await holder(load);
  const early = [entry('early', ['tue'], '00:10', '02:00')];
  assert.equal(hold(early, monday(23, 39)), null);
  assert.equal(hold(early, monday(23, 40)), 'early');
  assert.equal(hold(early, tuesday(0, 5)), 'early');
  const late = [entry('late', ['mon'], '22:00', '01:00')];
  assert.equal(hold(late, tuesday(0, 59)), 'late');
  assert.equal(hold(late, tuesday(1, 0)), null);
};

// 2027-03-14: the clock jumps 02:00 -> 03:00, so 01:50-03:00 lasts 10 minutes (09:50Z-10:00Z).
const spring = async (load) => {
  const hold = await holder(load);
  const short = [entry('short', ['sun'], '01:50', '03:00')];
  const at = (h, m) => Date.UTC(2027, 2, 14, h, m);
  assert.equal(hold(short, at(9, 19)), null);
  for (let t = at(9, 20); t < at(10, 0); t += 60_000) assert.equal(hold(short, t), 'short', new Date(t).toISOString());
  assert.equal(hold(short, at(10, 0)), null);
};

// 2026-11-01: 01:10 happens at 08:10Z (PDT) and again at 09:10Z (PST).
const autumn = async (load) => {
  const hold = await holder(load);
  const sunday = [entry('sun', ['sun'], '01:10', '07:00')];
  const at = (h, m) => Date.UTC(2026, 10, 1, h, m);
  assert.equal(hold(sunday, at(7, 39)), null);
  for (const t of [at(7, 40), at(8, 10), at(9, 0), at(9, 10)]) assert.equal(hold(sunday, t), 'sun', new Date(t).toISOString());
};

const BERLIN = 'Europe/Berlin';
const sundayIn = (timezone, from, to) => [entry('w', ['sun'], from, to, { timezone })];

/** Every minute of `[first, last]` holds exactly when it is in `[begin, end)`. */
const holdsExactly = (hold, list, [first, last], [begin, end]) => {
  for (let t = first; t <= last; t += 60_000) assert.equal(hold(list, t), t >= begin && t < end ? 'w' : null, new Date(t).toISOString());
};

// The clock jumps over 02:00-03:00 at 10:00Z on 2027-03-14 in Los Angeles and at 01:00Z on 2027-03-28 in Berlin.
const SPRING = [[LA, (h, m) => Date.UTC(2027, 2, 14, h + 10, m)], [BERLIN, (h, m) => Date.UTC(2027, 2, 28, h + 1, m)]];

const springGap = async (load) => {
  const hold = await holder(load);
  for (const [zone, at] of SPRING) {
    const gap = sundayIn(zone, '02:10', '02:20');
    for (let t = at(-2, 0); t <= at(2, 0); t += 60_000) assert.equal(hold(gap, t), null, `${zone} ${new Date(t).toISOString()}`);
  }
  assert.equal(hold(sundayIn(LA, '02:10', '02:20'), Date.UTC(2027, 2, 21, 9, 0)), 'w', 'the next Sunday holds as usual');
};

const springPartial = async (load) => {
  const hold = await holder(load);
  for (const [zone, at] of SPRING) {
    holdsExactly(hold, sundayIn(zone, '02:30', '03:15'), [at(-2, 0), at(2, 0)], [at(0, -30), at(0, 15)]);
    holdsExactly(hold, sundayIn(zone, '01:50', '02:30'), [at(-2, 0), at(2, 0)], [at(0, -40), at(0, 0)]);
  }
};

// Berlin reads 02:00-03:00 twice on 2026-10-25 (00:00Z and 01:00Z); Los Angeles reads 01:00-02:00 twice on 2026-11-01 (08:00Z and 09:00Z).
const berlin = (h, m) => Date.UTC(2026, 9, 25, h, m);
const losAngeles = (h, m) => Date.UTC(2026, 10, 1, h, m);

const autumnStart = async (load) => {
  const hold = await holder(load);
  holdsExactly(hold, sundayIn(BERLIN, '02:10', '07:00'), [berlin(-2, 0), berlin(7, 0)], [berlin(0, -20), berlin(6, 0)]);
  holdsExactly(hold, sundayIn(LA, '01:10', '07:00'), [losAngeles(6, 0), losAngeles(16, 0)], [losAngeles(7, 40), losAngeles(15, 0)]);
};

const autumnEnd = async (load) => {
  const hold = await holder(load);
  holdsExactly(hold, sundayIn(BERLIN, '01:00', '02:30'), [berlin(-2, 0), berlin(3, 0)], [berlin(-1, -30), berlin(1, 30)]);
  holdsExactly(hold, sundayIn(LA, '00:00', '01:30'), [losAngeles(5, 0), losAngeles(11, 0)], [losAngeles(6, 30), losAngeles(9, 30)]);
};

const twoEntries = async (load) => {
  const { claimBlock } = await load('agent/claims.js');
  const firstWork = [PLA, entry('zed', ['mon'], '12:00', '13:00')];
  const block = (now, draining = false) => claimBlock({ schedule: null, stopClaimingBeforeCloseMs: 0, firstWork, now, draining: () => draining });
  assert.equal(block(monday(1, 0)), 'first-work (pla)');
  assert.equal(block(monday(11, 45)), 'first-work (zed)');
  assert.equal(block(monday(9, 0)), null);
  assert.equal(block(monday(1, 0), true), 'draining');
};

function configFile(overrides) {
  const dir = makeTmpDir('first-work-config-');
  for (const [name, text] of [['password', 'hunter2\n'], ['ca.pem', 'CA PEM\n'], ['rustfs.env', 'AWS_ACCESS_KEY_ID=AKIAX\nAWS_SECRET_ACCESS_KEY=s3cret\n']]) {
    fs.writeFileSync(path.join(dir, name), text, { mode: 0o600 });
    fs.chmodSync(path.join(dir, name), 0o600);
  }
  const file = path.join(dir, 'config.json');
  fs.writeFileSync(file, JSON.stringify({ laneQueueUrl: 'postgres://lane_agent_wintop@pitelite:5432/lane_queue', runnerName: 'wintop', rustfs: { endpoint: 'https://pitelite:9000' }, ...overrides }));
  fs.chmodSync(file, 0o600);
  return file;
}

const loader = async (load) => {
  const { loadAgentConfig, AgentConfigError } = await load('agent/config.js');
  const run = (overrides) => loadAgentConfig({ file: configFile(overrides), brokerConfig: { remoteBlobCache: true } });
  const refused = (overrides, pattern) => assert.throws(() => run(overrides), (err) => err instanceof AgentConfigError && pattern.test(err.message), String(pattern));
  return { run, refused };
};

const configRefusals = async (load) => {
  const { run, refused } = await loader(load);
  assert.deepEqual(run({ firstWork: [{ name: 'pla', schedule: PLA.schedule }] }).firstWork, [PLA]);
  refused({ firstWork: {} }, /"firstWork" must be an array/);
  refused({ firstWork: [null] }, /entry 0: must be an object/);
  refused({ firstWork: [entry('pla', ['mon'], '25:00', '07:00')] }, /entry "pla": "schedule\.available\[0\]\.from"/);
  refused({ firstWork: [PLA, PLA] }, /entry "pla": the name is used twice/);
  refused({ firstWork: [{ ...PLA, lead: 30 }] }, /entry "pla": unknown field\(s\) lead/);
  refused({ firstWork: [{ ...PLA, name: 'a b' }] }, /"name" must be/);
  for (const leadMinutes of [721, 20.5, '30']) refused({ firstWork: [{ ...PLA, leadMinutes }] }, /whole number up to 720/);
  assert.equal(run({ firstWork: [{ ...PLA, leadMinutes: 720 }] }).firstWork[0].leadMinutes, 720);
};

const shortLead = async (load) => {
  const { run, refused } = await loader(load);
  refused({ firstWork: [{ ...PLA, leadMinutes: 14 }] }, /is 14, but must be at least 15/);
  assert.equal(run({ firstWork: [{ ...PLA, leadMinutes: 15 }] }).firstWork[0].leadMinutes, 15);
  refused({ fetchBudgetMs: 30 * 60_000, firstWork: [{ name: 'pla', schedule: PLA.schedule }] }, /is 30, but must be at least 35/);
  assert.equal(run({ fetchBudgetMs: 30 * 60_000, firstWork: [{ ...PLA, leadMinutes: 35 }] }).firstWork[0].leadMinutes, 35);
};

test('holds from the lead edge to the window end, and not one minute outside', () => leadEdge(realSrc));
test('holds across midnight, before and after it', () => midnight(realSrc));
test('spring clock change: a window shorter than the lead leaves no gap', () => spring(realSrc));
test('spring clock change: a window inside the skipped hour holds nothing', () => springGap(realSrc));
test('spring clock change: a window partly inside the skipped hour holds its real part', () => springPartial(realSrc));
test('autumn clock change: a repeated window start holds from its first reading', () => autumnStart(realSrc));
test('autumn clock change: a repeated window end holds to its second reading', () => autumnEnd(realSrc));
test('autumn clock change: the hold covers the first 01:10', () => autumn(realSrc));
test('two entries: either holds, and the reason names it', () => twoEntries(realSrc));
test('config refuses a bad window, a duplicate name and an unknown field', () => configRefusals(realSrc));
test('config refuses a lead shorter than fetchBudgetMs plus 5 minutes, also when that budget is raised', () => shortLead(realSrc));

/** `claimOnce` in a `reason` block with no headroom and an unusable tools check, over a queue that records what it was asked. */
const claimInBlock = async (load, { pending, reason = 'first-work (now)' }) => {
  const { claimOnce } = await load('agent/claims.js');
  const { writePendingClaim, readPendingClaim } = await load('agent/store.js');
  const remoteRoot = makeTmpDir('first-work-pending-');
  if (pending) writePendingClaim(remoteRoot, pending);
  const sent = [];
  const claim = async (req, cpu, mem, held, tools, opts) => {
    if (!opts.live()) return { skipped: 'not-live' };
    sent.push({ req, replayOnly: opts.replayOnly() });
    await opts.persist({ status: 'none' });
    return { status: 'none' };
  };
  const core = { table: { all: () => [] }, ld: { registered: null, claim } };
  const answer = await claimOnce({ core, remoteRoot, block: () => reason, figures: () => null, tools: () => { throw new Error('tools asked'); }, replayOnly: () => false });
  return { answer, sent, pending: readPendingClaim(remoteRoot)?.req ?? null };
};

const REQ = '11111111-1111-4111-8111-111111111111';

const pendingReplay = async (load) => {
  const { answer, sent, pending } = await claimInBlock(load, { pending: REQ });
  assert.deepEqual(sent, [{ req: REQ, replayOnly: true }], JSON.stringify(answer));
  assert.equal(pending, null);
};

const nothingPending = async (load) => {
  const { answer, sent, pending } = await claimInBlock(load, { pending: null });
  assert.deepEqual(sent, []);
  assert.deepEqual(answer, { status: 'skipped', reason: 'first-work (now)' });
  assert.equal(pending, null);
};

test('a hold replays a pending request, with no headroom to offer', () => pendingReplay(realSrc));
test('a hold with no pending request makes no ld_claim call', () => nothingPending(realSrc));
test('a drain still leaves a pending request unsent', async () => {
  const { sent, pending } = await claimInBlock(realSrc, { pending: REQ, reason: 'draining' });
  assert.deepEqual(sent, []);
  assert.equal(pending, REQ);
});

test('no firstWork: every result is as today', async () => {
  const { claimBlock, firstWorkHold } = await realSrc('agent/claims.js');
  const { run } = await loader(realSrc);
  assert.deepEqual(run({}).firstWork, []);
  assert.deepEqual(run({ firstWork: [] }).firstWork, []);
  assert.equal(firstWorkHold(undefined, monday(1, 0)), null);
  const base = { schedule: PLA.schedule, stopClaimingBeforeCloseMs: 30 * 60_000, draining: () => false };
  for (const firstWork of [undefined, []]) {
    assert.equal(claimBlock({ ...base, firstWork, now: monday(2, 0) }), null);
    assert.equal(claimBlock({ ...base, firstWork, now: monday(6, 45) }), 'closing-soon');
    assert.equal(claimBlock({ ...base, firstWork, now: monday(9, 0) }), 'outside-schedule');
  }
});

const BLOCK_LINE = 'if (held !== null) return `first-work (${held})`;';
for (const [name, file, mutation, scenario] of [
  ['the lead edge', 'agent/claims.js', ['now, now + leadMinutes * 60_000))', 'now, now))'], leadEdge],
  ['midnight', 'runner-schedule.js', ['[-1, 0, 1]', '[-1, 0]'], midnight],
  ['the spring clock change', 'runner-schedule.js', ['if (start <= to && from < end) return true;', 'if ((start <= from && from < end) || (start <= to && to < end)) return true;'], spring],
  ['the skipped hour', 'runner-schedule.js', ['    if (start >= end) continue; // wholly inside a spring-forward gap\n', ''], springGap],
  ['the clock jump', 'runner-schedule.js', ['  return jump;\n', '  return instantOf(wall, timeZone);\n'], springGap],
  ['the real part of a skipped window', 'runner-schedule.js', ['  return jump;\n', '  return instantOf(wall, timeZone);\n'], springPartial],
  ['the first reading of a start', 'runner-schedule.js', ['Math.min(...reads)', 'Math.max(...reads)'], autumnStart],
  ['the second reading of an end', 'runner-schedule.js', ['Math.max(...reads)', 'Math.min(...reads)'], autumnEnd],
  ['the pending replay', 'agent/claims.js', ['isFirstWorkHold(blocked) && readPendingClaim(remoteRoot) !== null', 'false'], pendingReplay],
  ['the replay staying live', 'agent/claims.js', [' || (recovering && isFirstWorkHold(current))', ''], pendingReplay],
  ['the pending check', 'agent/claims.js', [' && readPendingClaim(remoteRoot) !== null', ''], nothingPending],
  ['two entries', 'agent/claims.js', ['firstWork.find(', 'firstWork.slice(0, 1).find('], twoEntries],
  ['config refusals', 'agent/config.js', ["parseFirstWork(cfg, positiveNumber(cfg, 'fetchBudgetMs')),", 'cfg.firstWork ?? [],'], configRefusals],
  ['the short lead', 'agent/config.js', ['    if (leadMinutes < minLead) refuse(', '    if (false) refuse('], shortLead],
]) {
  test(`canary (${file}): with the guard removed, ${name} fails on its own assertion`, async (t) => {
    const failure = await assertCanaryFails(file, mutation, scenario);
    t.diagnostic(`failed as expected: ${failure.message.split('\n')[0]}`);
  });
}

const queued = 'agent: a queued job is not claimed in a hold and is claimed after it';
const released = 'agent: a claimed, unstarted job goes back to the queue when a hold begins; a started job finishes';

const unsent = 'agent: a start still queued when a hold begins is not sent';
const retried = 'agent: a claim retried during a hold takes no new ticket, and a committed one is still recovered';
const restarted = 'agent: a restart in a hold releases a STARTING record, and finishes one whose start had committed';
const recovered = 'agent: a restart in a hold recovers a claim whose answer was never saved, and releases it';
const storeDown = 'agent: a claim recovered in a hold with the object store down is released, and nothing is fetched';
const HOLD = entry('now', DAYS, '00:00', '23:59', { timezone: 'UTC' });

/** A connection whose first `ld_claim` loses its reply, after the queue ran it (`commit`) or before. */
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
      onLost();
      throw Object.assign(new Error('Connection terminated'), { code: '08006' });
    };
    return client;
  };
};

const scenarios = {
  [unsent]: async (w, rw, load) => {
    const firstWork = [];
    const gate = gatedQuery('ld_register', { armed: false });
    let agent;
    const busyAtStream = recordingFetch(async (url) => {
      if (!url.includes('/lane-snap/streams/')) return undefined;
      gate.armed = true;
      agent.core.ld.register().catch(() => {});
      await happens('another query holds the connection', () => gate.sent);
      return undefined;
    });
    agent = await rw.agent({ load, config: { firstWork }, fetchImpl: busyAtStream, timing: { heartbeatMs: 60_000 }, coreOptions: { connect: gate.connect } });
    let startQueued = false;
    const start = agent.core.ld.start.bind(agent.core.ld);
    agent.core.ld.start = (...args) => { startQueued = true; return start(...args); };
    const ticket = await rw.submit();
    await happens('ld_start waits behind it', () => startQueued);
    firstWork.push(HOLD);
    gate.release();
    await happens('the start is released or sent', async () => agent.callsTo('ld_start').length > 0 || (await w.ticket(ticket.id)).state === 'queued' && agent.callsTo('ld_release').length > 0);
    assert.equal(agent.callsTo('ld_start').length, 0, 'ld_start was never sent');
    assert.deepEqual(agent.callsTo('ld_release').map((a) => a[3]), ['never-started']);
  },

  [retried]: async (w, rw, load) => {
    const { readPendingClaim } = await load('agent/store.js');
    const ticket = await rw.submit();
    const answered = (agent) => happens('the retry was answered', () => agent.callsTo('ld_claim').length === 2 && !readPendingClaim(rw.root));
    const attempt = async (commit) => {
      const firstWork = [];
      return rw.agent({ load, config: { firstWork }, coreOptions: { connect: lostClaim(commit, () => firstWork.push(HOLD)) } });
    };
    const rolledBack = await attempt(false);
    await answered(rolledBack);
    assert.equal((await w.ticket(ticket.id)).epoch, 0, 'the retry claimed nothing');
    await rolledBack.stop();
    const committed = await attempt(true);
    await answered(committed);
    await happens('the recovered claim is released', async () => (await w.ticket(ticket.id)).state === 'queued' && committed.callsTo('ld_release').length === 1);
    assert.equal((await w.ticket(ticket.id)).epoch, 1);
    assert.equal(committed.callsTo('ld_start').length, 0);
  },

  [restarted]: async (w, rw, load) => {
    const { newExecutionRecord } = await load('agent/store.js');
    const { openAgentCore } = await load('agent/agent.js');
    await rw.submit();
    await rw.submit();
    const a1 = await w.as(logins.a1);
    const [unstarted, committed] = [await claim(a1), await claim(a1)];
    assert.equal(await call(a1, 'ld_start', committed.id, committed.epoch, committed.token), true);
    const seed = await openAgentCore({ remoteRoot: rw.root, config: { pg: agentPg(w), schedule: null }, version: 't', log: () => {} });
    for (const claimed of [unstarted, committed]) seed.table.put({ ...newExecutionRecord(claimed), subphase: 'STARTING' });
    await seed.close();
    const agent = await rw.agent({ load, config: { firstWork: [HOLD] } });
    const row = (claimed) => w.ticket(claimed.id);
    await happens('both records are decided', async () => agent.callsTo('ld_start').length > 0 || (await row(unstarted)).state === 'queued' && (await row(committed)).state === 'finished');
    assert.equal(agent.callsTo('ld_start').length, 0, 'ld_start was never sent');
    const final = await row(committed);
    assert.deepEqual([final.result.kind, final.result.reason, final.result.neverStarted], ['rejected', 'start-uncertain', true]);
    assert.equal((await row(unstarted)).state, 'queued');
  },

  [recovered]: async (w, rw, load) => {
    const { readPendingClaim, writePendingClaim } = await load('agent/store.js');
    const ticket = await rw.submit();
    const req = '22222222-2222-4222-8222-222222222222';
    assert.equal((await claim(await w.as(logins.a1), { req })).id, ticket.id);
    writePendingClaim(rw.root, req);
    const agent = await rw.agent({ load, config: { firstWork: [HOLD] } });
    await happens('the claim is recovered and released', async () => (await w.ticket(ticket.id)).state === 'queued' && !readPendingClaim(rw.root), proofMs(load, 15_000));
    assert.deepEqual(agent.callsTo('ld_claim').map((a) => a.slice(0, 3)), [[req, -1, '-1']]);
    assert.deepEqual(agent.callsTo('ld_release').map((a) => a[3]), ['never-started']);
    assert.equal(agent.callsTo('ld_start').length, 0);
    assert.equal((await w.ticket(ticket.id)).epoch, 1);
  },

  [storeDown]: async (w, rw, load) => {
    const { writePendingClaim } = await load('agent/store.js');
    const ticket = await rw.submit();
    const req = '33333333-3333-4333-8333-333333333333';
    assert.equal((await claim(await w.as(logins.a1), { req })).id, ticket.id);
    writePendingClaim(rw.root, req);
    const down = recordingFetch(async (url) => (url.includes('/lane-snap/streams/') ? new Response('down', { status: 503 }) : undefined));
    const agent = await rw.agent({ load, config: { firstWork: [HOLD] }, fetchImpl: down });
    await happens('the claim is released or fetched', async () => down.count('GET', '/lane-snap/streams/') > 0 || (await w.ticket(ticket.id)).state === 'queued');
    assert.equal(down.count('GET', '/lane-snap/streams/'), 0, 'nothing was fetched');
    assert.deepEqual(agent.callsTo('ld_release').map((a) => a[3]), ['never-started']);
  },

  [queued]: async (w, rw, load) => {
    const { readAgentStatus } = await load('agent/store.js');
    // a past date: the run guard compares this clock with real log mtimes
    let offset = Date.UTC(2026, 0, 5, 9, 0) - Date.now();
    const ticket = await rw.submit();
    const agent = await rw.agent({ load, config: { firstWork: [PLA] }, now: () => Date.now() + offset });
    await sleep(800);
    assert.equal(agent.callsTo('ld_claim').length, 0, 'no claim in the hold');
    assert.equal((await w.ticket(ticket.id)).state, 'queued');
    await happens('status names the hold', () => readAgentStatus(rw.root).claims === 'paused:first-work (pla)');
    offset += 7 * 3_600_000;
    const row = await rw.claimed(ticket);
    await happens('the job finishes', async () => (await w.ticket(ticket.id)).state === 'finished');
    await rw.untilGone(agent, rw.execId(row));
  },

  [released]: async (w, rw, load) => {
    const firstWork = [];
    const go = path.join(makeTmpDir('first-work-go-'), 'go');
    let secondKey = null;
    const holdAtSecond = recordingFetch(async (url) => {
      if (secondKey !== null && url.includes(secondKey)) firstWork.push(entry('now', DAYS, '00:00', '23:59', { timezone: 'UTC' }));
      return undefined;
    });
    const running = await rw.submit({ code: `const fs = require('node:fs'); setInterval(() => { if (fs.existsSync(${JSON.stringify(go)})) process.exit(0); }, 50);` });
    const agent = await rw.agent({ load, config: { firstWork }, fetchImpl: holdAtSecond });
    const first = await rw.claimed(running);
    await happens('the first job runs', () => agent.core.table.get(rw.execId(first))?.subphase === 'RUNNING');
    const waiting = await rw.submit();
    secondKey = waiting.streamKey;
    const second = await rw.claimed(waiting);
    // a wrongly started second job queues behind the first and never leaves the table, so wait for either outcome
    await happens('the second job is released or started', async () => agent.callsTo('ld_start').length > 1 || (await w.ticket(waiting.id)).state === 'queued');
    assert.equal(agent.callsTo('ld_start').length, 1, 'only the first job was started');
    assert.deepEqual(agent.callsTo('ld_release').map((a) => a[3]), ['never-started']);
    await rw.untilGone(agent, rw.execId(second));
    assert.equal(agent.core.table.get(rw.execId(first)).subphase, 'RUNNING', 'the hold leaves a started job alone');
    fs.writeFileSync(go, '');
    await rw.untilGone(agent, rw.execId(first));
    assert.equal((await w.ticket(running.id)).state, 'finished');
  },
};

scenarioSuite('agent firstWork holds on a disposable Postgres', {
  scenarios,
  canaries: [
    [unsent, 'agent/execution.js', [' && !this.draining(),', ',']],
    [restarted, 'agent/execution.js', [' && !this.draining(),', ',']],
    [retried, 'agent/ld-client.js', ["(opts?.replayOnly?.() ? [req, -1, '-1', []] : full)", 'full']],
    [queued, 'agent/claims.js', [BLOCK_LINE, '']],
    [storeDown, 'agent/claims.js', ['(recovering ? releaseOutbox() : {})', '{}']],
    [recovered, 'agent/claims.js', ['isFirstWorkHold(blocked) && readPendingClaim(remoteRoot) !== null', 'false']],
    [released, 'agent/run.js', ['draining: () => isDrainingNow() || firstWorkHold(config.firstWork, now()) !== null,', 'draining: isDrainingNow,']],
  ],
});
