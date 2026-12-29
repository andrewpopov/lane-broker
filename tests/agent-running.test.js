// @requires pg
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { logins, call } from './lane-dispatch-fixture.js';
import { makeTmpDir } from './helpers/tmp.js';
import { CANARY_WAIT_MS, inCanary, waitBudget } from './helpers/canary-budget.js';
import { happens, scenarioSuite } from './agent-run-harness.js';
import { runningLane, PRECONDITION_MS } from './helpers/agent-guard-fixture.js';
import { RUNNER_SHUTDOWN_REASON, paths, readJsonSafe } from '../src/state.js';

const groupAlive = (pgid) => { try { process.kill(-pgid, 0); return true; } catch { return false; } };

test('runningLane keeps the full claim and startup budgets inside a canary', async (t) => {
  const state = makeTmpDir('running-lane-', t);
  const { leases } = paths(state);
  fs.mkdirSync(leases, { recursive: true });
  fs.writeFileSync(path.join(leases, 'ticket.json'), JSON.stringify({ childPgid: 123 }));
  const table = {
    get() {
      assert.equal(waitBudget(PRECONDITION_MS), PRECONDITION_MS);
      return { subphase: 'RUNNING' };
    },
  };
  const rw = {
    ctx: { state },
    submit: async () => ({ id: 'ticket' }),
    agent: async () => ({ core: { table } }),
    claimed: async (ticket) => {
      assert.equal(waitBudget(PRECONDITION_MS), PRECONDITION_MS);
      return ticket;
    },
    execId: (row) => row.id,
  };
  await inCanary(async () => {
    const run = await runningLane(null, rw, null);
    assert.equal(run.lease.childPgid, 123);
    assert.equal(waitBudget(PRECONDITION_MS), CANARY_WAIT_MS);
  });
});

const scenarios = {
  'a heartbeat answering fenced kills the lane and the record, and no ld_finish is ever sent': async (w, rw, load) => {
    const run = await runningLane(w, rw, load);
    await (await w.su()).query('UPDATE lane_dispatch.tickets SET claim_token = gen_random_uuid() WHERE id = $1', [run.ticket.id]);
    await rw.untilGone(run.agent, run.execId);
    assert.equal(groupAlive(run.lease.childPgid), false, 'the lane process group is gone');
    assert.equal(run.agent.names().includes('ld_finish'), false);
    assert.equal(run.agent.names().includes('ld_release'), false);
    assert.equal(readJsonSafe(path.join(rw.ticketDir(run.execId), 'result.json')).stopProven, true, 'the stop was proven by the runner');
  },

  'the lane\'s command sees the agent\'s configured speedFactor as LANE_BROKER_RUNNER_SPEED_FACTOR, so a repo can scale its time budgets': async (w, rw, load) => {
    const out = path.join(makeTmpDir('agent-speed-factor-'), 'speed');
    const ticket = await rw.submit({ code: `require('fs').writeFileSync(${JSON.stringify(out)}, String(process.env.LANE_BROKER_RUNNER_SPEED_FACTOR))` });
    const agent = await rw.agent({ load, config: { speedFactor: 2.5 } });
    await rw.untilGone(agent, rw.execId(await rw.claimed(ticket)));
    assert.equal(fs.readFileSync(out, 'utf8'), '2.5');
  },

  'ld_cancel on a running ticket reaches the lane within a heartbeat and finishes cancelled with cancelConfirmed': async (w, rw, load) => {
    const run = await runningLane(w, rw, load);
    await call(await w.as(logins.s1), 'ld_cancel', run.ticket.id);
    await rw.untilGone(run.agent, run.execId, PRECONDITION_MS);
    const final = await w.ticket(run.ticket.id);
    assert.equal(final.state, 'cancelled');
    assert.equal(final.result.kind, 'cancelled');
    assert.equal(final.result.cancelConfirmed, true);
    assert.equal(groupAlive(run.lease.childPgid), false);
    assert.equal(run.agent.names().includes('ld_release'), false, 'nothing after start releases');
  },

  'an agent killed mid-run leaves the lane running, and the next agent adopts it and finishes it without starting it again': async (w, rw, load) => {
    const release = path.join(makeTmpDir('agent-adopt-'), 'release');
    const code = `const fs = require('fs'); const t = setInterval(() => { if (!fs.existsSync(${JSON.stringify(release)})) return; clearInterval(t); process.stdout.write('done after the agent died\\n'); process.exit(0); }, 50); setTimeout(() => process.exit(3), 600_000);`;
    const run = await runningLane(w, rw, load, { code });
    await run.agent.stop();
    assert.equal(groupAlive(run.lease.childPgid), true, 'the lane outlived its agent');
    const second = await rw.agent({ load });
    fs.writeFileSync(release, '');
    await happens('the adopted lane finished', async () => (await w.ticket(run.ticket.id)).state === 'finished', PRECONDITION_MS);
    await rw.untilGone(second, run.execId);
    const final = await w.ticket(run.ticket.id);
    assert.deepEqual([final.result.kind, final.result.exit], ['completed', 0]);
    assert.equal(second.names().includes('ld_start'), false, 'the lane was adopted, not started again');
    const log = rw.s3.objects.get(`lane-out/a1/${run.ticket.id}/e${run.row.epoch}/log`).body;
    assert.match(log.toString(), /done after the agent died/);
  },

  'under a hostile inherited LANE_BROKER_STATE, the agent and the lane it spawns use the configured stateDir': async (w, rw, load) => {
    const { stateHome } = await load('state.js');
    const hostile = makeTmpDir('hostile-state-');
    const saved = process.env.LANE_BROKER_STATE;
    process.env.LANE_BROKER_STATE = hostile;
    try {
      const run = await runningLane(w, rw, load, { spawnEnv: { ...rw.ctx.env, LANE_BROKER_STATE: hostile, LANE_BROKER_HOME: hostile } });
      assert.equal(stateHome(), rw.ctx.state, 'a module resolving the state home from the environment sees the configured one');
      const leases = (dir) => (fs.existsSync(paths(dir).leases) ? fs.readdirSync(paths(dir).leases).filter((n) => n.endsWith('.json')) : []);
      assert.equal(leases(rw.ctx.state).length, 1, 'the spawned lane took its lease in the configured state dir');
      assert.equal(leases(hostile).length, 0, 'and none in the inherited one');
      assert.ok(run.lease.childPgid);
    } finally {
      process.env.LANE_BROKER_STATE = saved;
    }
  },

  'a post-start shutdown result is finished with its proof, and nothing is released': async (w, rw, load) => {
    const { ExecutionDriver } = await load('agent/execution.js');
    const { readRemoteResultRecord } = await load('remote-runner.js');
    const shutdown = async (execId, options) => {
      const real = await readRemoteResultRecord(execId, options);
      return real.missing ? real : { ...real, kind: 'unfinished', reason: RUNNER_SHUTDOWN_REASON, shutdownProof: { at: Date.now() } };
    };
    class ShutdownDriver extends ExecutionDriver {
      constructor(options) { super({ ...options, readResult: shutdown }); }
    }
    const ticket = await rw.submit({ code: 'process.exit(0)' });
    const agent = await rw.agent({ load, Driver: ShutdownDriver });
    const row = await rw.claimed(ticket);
    await rw.untilGone(agent, rw.execId(row));
    assert.equal(agent.names().includes('ld_release'), false, 'a started run is never released');
    const final = await w.ticket(ticket.id);
    assert.equal(final.state, 'finished');
    assert.equal(final.result.reason, RUNNER_SHUTDOWN_REASON);
    assert.ok(final.result.shutdownProof);
  },
};

const EXEC = 'agent/execution.js';
const canaries = [
  ['the lane\'s command sees the agent\'s configured speedFactor as LANE_BROKER_RUNNER_SPEED_FACTOR, so a repo can scale its time budgets', EXEC, ['String(this.config.speedFactor)', "'1'"]],
  ['a heartbeat answering fenced kills the lane and the record, and no ld_finish is ever sent', EXEC, ['if (answer.fenced === true) {', 'if (false) {']],
  ['ld_cancel on a running ticket reaches the lane within a heartbeat and finishes cancelled with cancelConfirmed', EXEC, ['} else if (answer.cancel === true) {', '} else if (false) {']],
  ['an agent killed mid-run leaves the lane running, and the next agent adopts it and finishes it without starting it again', 'agent/run.js', ['driver.adoptAll();', '']],
  ['under a hostile inherited LANE_BROKER_STATE, the agent and the lane it spawns use the configured stateDir', 'agent/run.js', ['Object.assign(process.env, brokerEnv);', '']],
  ['under a hostile inherited LANE_BROKER_STATE, the agent and the lane it spawns use the configured stateDir', 'agent/run.js', ['const laneEnv = { ...spawnEnv, ...brokerEnv };', 'const laneEnv = spawnEnv;']],
  ['a post-start shutdown result is finished with its proof, and nothing is released', EXEC,
    ['return this.#upload(record, context, result);', "if (result.reason === 'runner-shutdown') return this.#cas(execId, ['SETTLING'], { subphase: 'OUTBOX', outbox: { kind: 'release', proof: 'never-started' } });\n    return this.#upload(record, context, result);"]],
];

scenarioSuite('agent running and settling on a disposable Postgres', { timeout: 600_000, scenarios, canaries });
