// @requires pg
import test from 'node:test';
import assert from 'node:assert/strict';
import { factsReporter } from '../src/agent/claims.js';
import { denyEntryProblem } from '../src/agent/facts.js';
import { happens, scenarioSuite, sleep } from './agent-run-harness.js';
import { proofMs } from './helpers/mutant-module.js';

/** BRAIN-2082: the agent publishes its facts and deny list (ld_report_facts) before its first claim and again only when they change. */

const MISSING = 'brain2082-missing-tool';
const runnerRow = async (w) => (await (await w.su()).query("SELECT facts, unmet, deny FROM lane_dispatch.runners WHERE host = 'a1'")).rows[0];

const scenarios = {
  'a configured deny is reported before the first claim, and the denied ticket is never claimed': async (w, rw, load) => {
    const ticket = await rw.submit();
    const agent = await rw.agent({ load, config: { deny: ['repo:adhoc'] } });
    await happens('the agent claimed several times', () => agent.callsTo('ld_claim').length >= 3);
    assert.ok(agent.names().indexOf('ld_report_facts') >= 0 && agent.names().indexOf('ld_report_facts') < agent.names().indexOf('ld_claim'), `report before claim: ${agent.names().join(',')}`);
    assert.deepEqual((await runnerRow(w)).deny, ['repo:adhoc']);
    assert.equal((await w.ticket(ticket.id)).epoch, 0, 'never claimed');
  },

  'an unmet requirement is reported with its reason, once, and the facts are not re-sent while they hold': async (w, rw, load) => {
    await rw.submit({ requires: [MISSING] });
    const agent = await rw.agent({ load });
    await happens('the agent asked for the needed tools several times', () => agent.callsTo('ld_needed_tools').length >= 4);
    await sleep(200);
    assert.equal(agent.callsTo('ld_report_facts').length, 1, 'one report for an unchanged evaluation');
    const [satisfied, unmet, deny] = agent.callsTo('ld_report_facts')[0];
    assert.deepEqual([satisfied, JSON.parse(unmet), deny], [[], { [MISSING]: `${MISSING} not on PATH` }, []]);
    assert.deepEqual(await runnerRow(w), { facts: [], unmet: { [MISSING]: `${MISSING} not on PATH` }, deny: [] });
  },

  'on a queue without ld_report_facts the agent logs once and claims and runs as before': async (w, rw, load) => {
    await (await w.su()).query('DROP FUNCTION lane_dispatch.ld_report_facts(text[], jsonb, text[])');
    const ticket = await rw.submit();
    const agent = await rw.agent({ load, config: { deny: ['repo:other'] } });
    await rw.untilGone(agent, rw.execId(await rw.claimed(ticket, proofMs(load, 60_000))));
    assert.equal((await w.ticket(ticket.id)).state, 'finished');
    assert.equal(agent.callsTo('ld_report_facts').length, 1, 'asked once, then never again');
    assert.equal(rw.logs.filter((line) => line.includes('predates migration 016')).length, 1, rw.logs.join(' | '));
  },
};

const NAMES = Object.keys(scenarios);
const canaries = [
  [NAMES[0], 'agent/claims.js', ['  await report?.(evaluated);\n', '']],
  [NAMES[0], 'agent/run.js', ['deny: config.deny ?? [], log', 'deny: [], log']],
  [NAMES[1], 'agent/claims.js', ['    if (key === sent) {\n      report.block = null;\n      return;\n    }\n', '']],
  [NAMES[2], 'agent/claims.js', ['      if (err.code !== UNDEFINED_FUNCTION) throw err;\n', '      throw err;\n']],
];

scenarioSuite('lane agent: facts and deny report (BRAIN-2082)', { scenarios, canaries });

const UNDEFINED = Object.assign(new Error('function does not exist'), { code: '42883' });

test('after a pre-016 answer the reporter asks again once the retry interval passes, reports then, and warned only once', async () => {
  let clock = 0;
  let present = false;
  const sent = [];
  const logs = [];
  const ld = { reportFacts: async (satisfied, unmet, deny) => { if (!present) throw UNDEFINED; sent.push([satisfied, unmet, deny]); } };
  const report = factsReporter({ ld, deny: ['repo:x'], log: (line) => logs.push(line), now: () => clock, retryMs: 1000 });
  const evaluated = { satisfied: [], unmet: {} };
  await report(evaluated);
  clock = 500;
  await report(evaluated);
  assert.deepEqual([sent.length, logs.length], [0, 1]);
  present = true;
  clock = 1500;
  await report(evaluated);
  assert.deepEqual(sent, [[[], {}, ['repo:x']]], 'reported once migration 016 is there');
  await report(evaluated);
  assert.equal(sent.length, 1, 'unchanged facts are not re-sent');
  present = false;
  assert.equal(logs.length, 1);
});

test('a deny entry over the queue\'s 120 characters is refused by validation, 120 is accepted', () => {
  assert.equal(denyEntryProblem(`repo:o/${'a'.repeat(5)}`), null);
  assert.equal(denyEntryProblem(`tool:${'a'.repeat(115)}`), null);
  assert.match(denyEntryProblem(`tool:${'a'.repeat(116)}`), /at most 120/);
});
