// @requires pg
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { makeTmpDir } from './helpers/tmp.js';
import { assertCanaryFails, realSrc } from './helpers/mutant-module.js';
import { recordingFetch, happens, scenarioSuite, sleep } from './agent-run-harness.js';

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
test('autumn clock change: the hold covers the first 01:10', () => autumn(realSrc));
test('two entries: either holds, and the reason names it', () => twoEntries(realSrc));
test('config refuses a bad window, a duplicate name and an unknown field', () => configRefusals(realSrc));
test('config refuses a lead shorter than fetchBudgetMs plus 5 minutes, also when that budget is raised', () => shortLead(realSrc));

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

const scenarios = {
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
    await rw.untilGone(agent, rw.execId(row));
    assert.equal((await w.ticket(ticket.id)).state, 'finished');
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
    await happens('the second job is released or started', () => agent.callsTo('ld_start').length > 1 || !agent.core.table.get(rw.execId(second)));
    assert.equal(agent.callsTo('ld_start').length, 1, 'only the first job was started');
    assert.deepEqual(agent.callsTo('ld_release').map((a) => a[3]), ['never-started']);
    assert.equal((await w.ticket(waiting.id)).state, 'queued');
    assert.equal(agent.core.table.get(rw.execId(first)).subphase, 'RUNNING', 'the hold leaves a started job alone');
    fs.writeFileSync(go, '');
    await rw.untilGone(agent, rw.execId(first));
    assert.equal((await w.ticket(running.id)).state, 'finished');
  },
};

scenarioSuite('agent firstWork holds on a disposable Postgres', {
  scenarios,
  canaries: [
    [queued, 'agent/claims.js', [BLOCK_LINE, '']],
    [released, 'agent/run.js', ['draining: () => isDrainingNow() || firstWorkHold(config.firstWork, now()) !== null,', 'draining: isDrainingNow,']],
  ],
});
