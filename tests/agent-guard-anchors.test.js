// @requires pg
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { logins, call } from './lane-dispatch-fixture.js';
import { SLEEP, happens, scenarioSuite, sleep } from './agent-run-harness.js';
import { wait, leaseOf, runningLane } from './helpers/agent-guard-fixture.js';

const EXEC = 'agent/execution.js';

const scenarios = {
  'a record without runningSince gets its first observation persisted once, and two agent restarts never reset the wall-clock anchor': async (w, rw, load) => {
    const run = await runningLane(w, rw, load, { config: { maxRunMs: 3_600_000 }, timing: { guardMs: 60_000 } });
    const { runningSince: _dropped, ...legacy } = run.agent.core.table.get(run.execId);
    run.agent.core.table.put(legacy);
    await run.agent.stop();
    let anchor;
    for (const restart of [1, 2]) {
      const next = await rw.agent({ load, config: { maxRunMs: 3_600_000 }, timing: { guardMs: 100 } });
      await happens(`restart ${restart} has a runningSince`, () => next.core.table.get(run.execId)?.runningSince !== undefined, wait(load));
      anchor ??= next.core.table.get(run.execId).runningSince;
      await sleep(300);
      assert.equal(next.core.table.get(run.execId)?.runningSince, anchor, `restart ${restart} kept the anchor`);
      await next.stop();
    }
    for (const target of [run.lease.supervisorPid, -run.lease.childPgid]) { try { process.kill(target, 'SIGKILL'); } catch { /* gone */ } }
  },

  'two running lanes share one host table read and one CPU read per guard tick': async (w, rw, load) => {
    const { readProcCpuRows } = await load('preemptible.js');
    const { readProcessTable } = await load('descendants.js');
    const events = [];
    const tickA = await rw.submit({ code: SLEEP });
    const tickB = await rw.submit({ code: SLEEP });
    const agent = await rw.agent({
      load, config: { noProgressTimeoutMs: 600_000 }, timing: { guardMs: 100 },
      driverOptions: { readRows: () => { events.push('cpu'); return readProcCpuRows(); }, readTable: (ids) => { events.push(`table:${ids.length}`); return readProcessTable(ids); } },
    });
    await rw.claimed(tickA);
    await rw.claimed(tickB);
    await happens('both lanes were sampled in one tick', () => events.includes('table:2'), wait(load));
    await sleep(600);
    const doubled = events.findIndex((event, i) => event.startsWith('table') && events[i + 1]?.startsWith('table'));
    assert.equal(doubled, -1, `one table read per CPU read, whatever the lane count: ${events.join(' ')}`);
    for (const target of [tickA, tickB]) await call(await w.as(logins.s1), 'ld_cancel', target.id);
    void agent;
  },

  'the very first lease that names the command group already names its leader, so a supervisor killed right away leaves a provable orphan': async (w, rw, load) => {
    const [ready, go] = ['hold-ready', 'hold-go'].map((name) => path.join(rw.ctx.home, name));
    const ticket = await rw.submit({ code: SLEEP });
    await rw.agent({ load, laneBin: load.laneBin, spawnEnv: { ...rw.ctx.env, LANE_BROKER_TEST_HOLD_AT: 'spawned', LANE_BROKER_TEST_HOLD_READY: ready, LANE_BROKER_TEST_HOLD_GO: go } });
    await happens('the supervisor holds right after the write that names the command group', () => fs.existsSync(ready), 60_000);
    const first = leaseOf(rw);
    fs.writeFileSync(go, 'go');
    assert.ok(first?.childPgid, 'the held lease names the command group');
    assert.equal(first.leader?.pid, first.childPgid, 'the leader pid is in that same lease');
    assert.equal(typeof first.leader?.token, 'string', 'with its start token');
    void ticket;
  },
};

const canaries = [
  ['the very first lease that names the command group already names its leader, so a supervisor killed right away leaves a provable orphan', 'supervisor.js', ['    leader: leaderIdentityOf(child.pid),', '    leader: null,']],
  ['two running lanes share one host table read and one CPU read per guard tick', EXEC, ['this.#attempt(() => this.readTable(leaseIds)) : null', '(leaseIds.map((id) => this.#attempt(() => this.readTable([id]))), this.#attempt(() => this.readTable(leaseIds))) : null']],
  ['a record without runningSince gets its first observation persisted once, and two agent restarts never reset the wall-clock anchor', EXEC, ["if (record.runningSince === undefined) this.#cas(record.execId, ['RUNNING'], { runningSince: startedAt });", '']],
];

scenarioSuite('agent guard anchors, shared scans and the first lease on a disposable Postgres', { timeout: 300_000, scenarios, canaries });
