// @requires pg
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { makeTmpDir } from './helpers/tmp.js';
import { happens, scenarioSuite, sleep, waitFor } from './agent-run-harness.js';
import { proofMs } from './helpers/mutant-module.js';

const TOOL = 'brain1135-tool';

const scenarios = {
  'a runner without a required tool on its lanes\' PATH never claims the ticket, and claims and runs it once the tool is there': async (w, rw, load) => {
    const bin = makeTmpDir('agent-requires-bin-');
    const ticket = await rw.submit({ requires: [TOOL] });
    const agent = await rw.agent({ load, spawnEnv: { ...rw.ctx.env, PATH: `${rw.ctx.env.PATH}${path.delimiter}${bin}` } });
    await happens('the agent asked the queue which tools to check, several times', () => agent.callsTo('ld_needed_tools').length >= 3);
    await sleep(300);
    assert.equal((await w.ticket(ticket.id)).epoch, 0, 'never claimed while the tool is missing');
    assert.ok(agent.callsTo('ld_claim').every((args) => Array.isArray(args[4]) && !args[4].includes(TOOL)), 'each claim named the tools it found, without the missing one');
    fs.writeFileSync(path.join(bin, TOOL), '#!/bin/sh\nexit 0\n', { mode: 0o755 });
    const row = await rw.claimed(ticket, proofMs(load, 60_000));
    await rw.untilGone(agent, rw.execId(row));
    assert.equal((await w.ticket(ticket.id)).state, 'finished');
  },

  'a claimed ticket whose tool is missing when it would start is released never-started, and nothing is spawned': async (w, rw, load) => {
    const ticket = await rw.submit({ requires: [TOOL] });
    const agent = await rw.agent({ load, tools: async () => [TOOL] });
    await rw.claimed(ticket);
    // The claim precedes snapshot preparation. Allow the full fetch budget before judging the start decision.
    await waitFor(() => agent.names().some((name) => name === 'ld_start' || name === 'ld_release'), { timeoutMs: 30_000, intervalMs: 25 });
    assert.equal(agent.names().includes('ld_start'), false, 'ld_start was never sent');
    assert.deepEqual(agent.callsTo('ld_release')[0].slice(3), ['never-started']);
    assert.ok(rw.logs.some((line) => line.includes(`missing tool ${TOOL}`)), rw.logs.join(' | '));
  },

  'BRAIN-2074: a grammar requirement is not re-checked as a PATH tool before start': async (w, rw, load) => {
    const requires = ['repo-read:brain2074', 'os:linux', 'tool:brain2074>=1'];
    const ticket = await rw.submit({ requires });
    const agent = await rw.agent({ load, tools: async () => requires });
    const row = await rw.claimed(ticket);
    await rw.untilGone(agent, rw.execId(row));
    assert.equal(agent.names().includes('ld_release'), false, 'grammar strings are not PATH names, so the pre-start check never released it');
  },

};

const canaries = [
  ['a runner without a required tool on its lanes\' PATH never claims the ticket, and claims and runs it once the tool is there', 'agent/claims.js', ['return evaluated.satisfied;', 'return needed ?? [];']],
  ['a runner without a required tool on its lanes\' PATH never claims the ticket, and claims and runs it once the tool is there', 'agent/run.js', ['envPath: laneEnv.PATH', 'envPath: process.env.PATH']],
  ['BRAIN-2074: a grammar requirement is not re-checked as a PATH tool before start', 'agent/execution.js', ['(record.claim.requires ?? []).filter(isBareRequirement)', '(record.claim.requires ?? [])']],
  ['a claimed ticket whose tool is missing when it would start is released never-started, and nothing is spawned', 'agent/execution.js', ['if (missing.length > 0) {', 'if (false) {'], null, /^ld_start was never sent/m],
];

scenarioSuite('lane agent: requires (BRAIN-1135)', { scenarios, canaries });
