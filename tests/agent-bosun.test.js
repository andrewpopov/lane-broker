// @requires pg
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { makeTmpDir } from './helpers/tmp.js';
import { SLEEP, gatedQuery, happens, recordingFetch, scenarioSuite, sleep } from './agent-run-harness.js';
import { METRICS_FILE } from '../src/agent/metrics.js';
import { paths, readJsonSafe, writeRemoteDrain } from '../src/state.js';
import { readAgentStatus } from '../src/agent/store.js';
import { holdLock, waitBlocked } from './lane-dispatch-fixture.js';
import { backendPids } from './agent-harness.js';
import { proofMs } from './helpers/mutant-module.js';

const groupAlive = (pgid) => { try { process.kill(-pgid, 0); return true; } catch { return false; } };
const leaseOf = (rw) => {
  const dir = paths(rw.ctx.state).leases;
  const name = fs.existsSync(dir) ? fs.readdirSync(dir).find((n) => n.endsWith('.json')) : undefined;
  return name ? readJsonSafe(path.join(dir, name)) : null;
};
const series = (text, name) => text.split('\n').find((line) => line.startsWith(`${name} `))?.split(' ')[1];
const readProm = (dir) => { try { return fs.readFileSync(path.join(dir, METRICS_FILE), 'utf8'); } catch { return ''; } };

/** Driver options that run the real command through a recording spawn and a stubbed scope probe: systemd is not needed to see which argv the agent chose. */
const scopeOptions = (calls, probe, extra = {}) => ({
  probeScope: probe,
  spawnProcess: (cmd, args, spawnOptions) => {
    const child = cmd === 'systemd-run' ? spawn(args[args.indexOf('--') + 1], args.slice(args.indexOf('--') + 2), spawnOptions) : spawn(cmd, args, spawnOptions);
    calls.push({ cmd, args, pid: child.pid, env: spawnOptions.env });
    return child;
  },
  ...extra,
});
const stubProbe = (scope) => async () => scope;

const gatedFinish = () => gatedQuery('ld_finish');

// PKG-777: the named stops of this file's slowest canaries
const PROBES_FAILED = 'the first probes failed';
const TICK_WRITTEN = 'a tick with an empty queue was written';
const CONFIGURED_WRITTEN = 'the first tick wrote the configured directory';
const NO_CPU_NAMED = 'a tick that measured no free CPU names it as a block';
const DRAINED_UNMEASURED = 'a drained tick says paused:draining and not measured';
const blockName = 'PKG-601 a measured tick with no free CPU names that block; a drained tick says paused:draining, not measured, and names no resource';

const scenarios = {
  'a passing scope probe starts remote-exec as systemd-run --scope with a lane-exec unit and no quota, and the record keeps the supervisor pid': async (w, rw, load) => {
    const calls = [];
    const ticket = await rw.submit({ code: SLEEP });
    const agent = await rw.agent({ load, driverOptions: scopeOptions(calls, stubProbe({ available: true, reason: 'ok' }), { scopeRequired: true }) });
    const execId = rw.execId(await rw.claimed(ticket));
    await happens('the lane is running', () => agent.core.table.get(execId)?.subphase === 'RUNNING');
    assert.equal(calls.length, 1);
    assert.equal(calls[0].cmd, 'systemd-run');
    const { args } = calls[0];
    assert.deepEqual(args.slice(0, args.indexOf('--') + 1), ['--user', '--scope', '--expand-environment=no', `--unit=lane-exec-${execId}`, '--quiet', '--collect', '--']);
    assert.equal(args.includes('-p'), false, 'the supervisor scope carries no quota');
    assert.equal(args[args.indexOf('--') + 1], process.execPath);
    assert.ok(args.includes('remote-exec'));
    const record = agent.core.table.get(execId);
    assert.equal(record.pid, calls[0].pid, 'the recorded pid is the spawned (exec-in-place) process');
    assert.ok(record.pidStart, 'pidStart was read for it');
    assert.equal(rw.logs.some((line) => /no scope of their own/.test(line)), false);
    assert.equal(agent.driver.scopeAvailable, true);
    await happens('the lane process group is alive', () => leaseOf(rw)?.childPgid && groupAlive(leaseOf(rw).childPgid));
  },

  'a failing scope probe off Linux starts remote-exec bare and detached, re-probing without repeating its log line': async (w, rw, load) => {
    const calls = [];
    let probes = 0;
    const probe = async () => { probes += 1; return { available: false, reason: 'systemd-run-missing' }; };
    const agent = await rw.agent({ load, driverOptions: scopeOptions(calls, probe, { scopeRequired: false, scopeRetryMs: 50 }) });
    for (const n of [1, 2]) {
      const row = await rw.claimed(await rw.submit({ code: 'process.exit(0)' }));
      await rw.untilGone(agent, rw.execId(row));
      assert.equal(calls.length, n);
    }
    await happens('the probe ran again', () => probes >= 3);
    assert.deepEqual(calls.map((c) => c.cmd), [process.execPath, process.execPath]);
    assert.equal(calls[0].args.includes('--scope'), false);
    assert.equal(rw.logs.filter((line) => /supervisor scope: unavailable \(systemd-run-missing\).*no scope of their own/.test(line)).length, 1);
  },

  'on Linux a failing scope probe pauses claims, logging once per change, and they resume when a re-probe passes': async (w, rw, load) => {
    const calls = [];
    const dir = makeTmpDir('bosun-scope-');
    const results = [{ available: false, reason: 'systemd-run-exit-1: no bus' }, { available: false, reason: 'systemd-run-exit-1: no bus' }];
    let probes = 0;
    const probe = async () => { probes += 1; return results[probes - 1] ?? { available: true, reason: 'ok' }; };
    const ticket = await rw.submit({ code: 'process.exit(0)' });
    const agent = await rw.agent({ load, textfileDir: dir, driverOptions: scopeOptions(calls, probe, { scopeRequired: true, scopeRetryMs: 300 }) });
    await happens(PROBES_FAILED, () => probes >= 2, proofMs(load, 15_000, PROBES_FAILED));
    assert.equal(agent.names().includes('ld_claim'), false, 'no claim while there is no scope');
    assert.equal(series(readProm(dir), 'lane_agent_scope_available'), '0');
    assert.equal(readAgentStatus(rw.root).claims, 'paused:no-scope', 'status says why claims are paused');
    assert.deepEqual((await w.ticket(ticket.id)).epoch, 0);
    const row = await rw.claimed(ticket);
    await rw.untilGone(agent, rw.execId(row));
    assert.ok(probes >= 3);
    assert.equal(calls[0].cmd, 'systemd-run', 'the resumed claim started its supervisor in a scope');
    await happens('status goes back to running', () => readAgentStatus(rw.root).claims === 'running');
    await happens('the metric follows', () => series(readProm(dir), 'lane_agent_scope_available') === '1');
    assert.equal(rw.logs.filter((line) => /supervisor scope: unavailable/.test(line)).length, 1, 'one line for the failure, however many probes');
    assert.equal(rw.logs.filter((line) => /supervisor scope: available/.test(line)).length, 1);
  },

  'XDG_RUNTIME_DIR missing at start is filled in for the agent and its supervisors, whether or not the directory exists yet': async (w, rw, load) => {
    const saved = process.env.XDG_RUNTIME_DIR;
    const savedSpawn = rw.ctx.env.XDG_RUNTIME_DIR;
    delete process.env.XDG_RUNTIME_DIR;
    delete rw.ctx.env.XDG_RUNTIME_DIR;
    try {
      const calls = [];
      const agent = await rw.agent({ load, platform: 'linux', driverOptions: scopeOptions(calls, stubProbe({ available: false, reason: 'tests' })) });
      await rw.claimed(await rw.submit({ code: 'process.exit(0)' }));
      await happens('the supervisor was spawned', () => calls.length === 1);
      const want = `/run/user/${process.getuid()}`;
      assert.equal(calls[0].env.XDG_RUNTIME_DIR, want);
      assert.equal(process.env.XDG_RUNTIME_DIR, want);
      assert.ok(agent.core);
    } finally {
      if (saved === undefined) delete process.env.XDG_RUNTIME_DIR;
      else process.env.XDG_RUNTIME_DIR = saved;
      if (savedSpawn !== undefined) rw.ctx.env.XDG_RUNTIME_DIR = savedSpawn;
    }
  },

  'with BOSUN_TEXTFILE_DIR set each tick writes lane-agent.prom: ticking, every subphase, claim counters, listen and registered up, version': async (w, rw, load) => {
    const dir = makeTmpDir('bosun-textfile-');
    const saved = process.env.BOSUN_TEXTFILE_DIR;
    process.env.BOSUN_TEXTFILE_DIR = dir;
    try {
      const agent = await rw.agent({ load });
      await happens(TICK_WRITTEN, () => Number(series(readProm(dir), 'lane_agent_claim_attempts_total{answer="none"}')) >= 1, proofMs(load, 15_000, TICK_WRITTEN));
      const idle = readProm(dir);
      assert.equal(series(idle, 'lane_agent_listen_up'), '1');
      assert.equal(series(idle, 'lane_agent_registered'), '1');
      assert.equal(series(idle, 'lane_agent_info{version="test"}'), '1');
      assert.equal(series(idle, 'lane_agent_scope_available'), '0');
      assert.equal(series(idle, 'lane_agent_executions{subphase="RUNNING"}'), '0');
      assert.ok(Math.abs(Number(series(idle, 'lane_agent_last_tick_timestamp_seconds')) * 1000 - Date.now()) < 10_000);
      // PKG-601: status.json carries the limit and what set it; the one metric has the same figure and reason
      const { limit } = readAgentStatus(rw.root);
      assert.ok(Number.isFinite(limit?.cpu?.cores) && typeof limit.cpu.reason === 'string', `status.json has a CPU limit and its reason: ${JSON.stringify(limit)}`);
      assert.deepEqual(idle.split('\n').filter((line) => line.startsWith('lane_agent_cpu_limit_cores{')), [`lane_agent_cpu_limit_cores{reason="${limit.cpu.reason}"} ${limit.cpu.cores}`]);
      const ticket = await rw.submit({ code: SLEEP });
      await rw.claimed(ticket);
      await happens('the running execution and the claim are counted', () => series(readProm(dir), 'lane_agent_executions{subphase="RUNNING"}') === '1' && series(readProm(dir), 'lane_agent_claims_total') === '1');
      assert.ok(Number(series(readProm(dir), 'lane_agent_claim_attempts_total{answer="none"}')) >= 1, 'the none answers are attempts, not claims');
      assert.deepEqual(fs.readdirSync(dir), [METRICS_FILE], 'only the finished file is ever left');
      assert.equal(agent.core.table.all().length, 1);
    } finally {
      if (saved === undefined) delete process.env.BOSUN_TEXTFILE_DIR;
      else process.env.BOSUN_TEXTFILE_DIR = saved;
    }
  },

  'config.metricsTextfileDir is where lane-agent.prom goes, ahead of BOSUN_TEXTFILE_DIR, and a poked tick inside pollMs does not rewrite it': async (w, rw, load) => {
    const [configured, bosun] = [makeTmpDir('agent-config-textfile-'), makeTmpDir('bosun-textfile-')];
    const saved = process.env.BOSUN_TEXTFILE_DIR;
    process.env.BOSUN_TEXTFILE_DIR = bosun;
    try {
      let hostReads = 0;
      const { ExecutionDriver } = await load('agent/execution.js');
      class SupervisorCapacity extends ExecutionDriver {
        supervisorHost() {
          hostReads += 1;
          return { cpuCores: 12, memoryBytes: 123 * 1024 ** 3 };
        }
      }
      const agent = await rw.agent({ load, Driver: SupervisorCapacity, textfileDir: undefined, config: { metricsTextfileDir: configured, pollMs: 30_000 } });
      await happens(CONFIGURED_WRITTEN, () => series(readProm(configured), 'lane_agent_claims_total') === '0', proofMs(load, 15_000, CONFIGURED_WRITTEN));
      assert.deepEqual(fs.readdirSync(bosun), [], 'the bosun directory is not written when the config names one');
      const { limit } = readAgentStatus(rw.root);
      const config = (await load('config.js')).loadEffectiveGlobalConfig({ home: rw.ctx.home, readOnly: true }).config;
      assert.equal(limit.memory.bytes, 123 * 1024 ** 3 - config.memoryReserveBytes, 'reports the supervisors’ capacity');
      assert.equal(hostReads, 1, 'the first report samples the supervisors once');
      const execId = rw.execId(await rw.claimed(await rw.submit({ code: SLEEP })));
      await happens('the tick that claimed it wrote its status, the synchronous step before its metrics write', () => readAgentStatus(rw.root).executions?.some((e) => e.execId === execId));
      assert.equal(series(readProm(configured), 'lane_agent_claims_total'), '0', 'the tick the claim poked came inside pollMs, so the file was not rewritten');
      assert.equal(hostReads, 1, 'the poked tick reuses the supervisor sample');
    } finally {
      if (saved === undefined) delete process.env.BOSUN_TEXTFILE_DIR;
      else process.env.BOSUN_TEXTFILE_DIR = saved;
    }
  },

  'with no textfile directory the agent writes no file and logs no metrics error': async (w, rw, load) => {
    const saved = process.env.BOSUN_TEXTFILE_DIR;
    delete process.env.BOSUN_TEXTFILE_DIR;
    const before = fs.readdirSync(process.cwd());
    try {
      const agent = await rw.agent({ load, textfileDir: undefined });
      await happens('ticks ran', () => agent.names().filter((n) => n === 'ld_claim').length >= 2);
      assert.deepEqual(rw.logs.filter((line) => line.startsWith('metrics:')), []);
      assert.deepEqual(fs.readdirSync(process.cwd()), before, 'nothing is written relative to the working directory either');
    } finally {
      if (saved !== undefined) process.env.BOSUN_TEXTFILE_DIR = saved;
    }
  },

  'once stop begins no ld_claim is sent, even by a claim already past its gate': async (w, rw, load) => {
    let release;
    const gate = new Promise((resolve) => { release = resolve; });
    let entered = false;
    const figures = async () => { entered = true; await gate; return { freeCpu: 8, freeMem: 4e9 }; };
    const { ExecutionDriver } = await load('agent/execution.js');
    class SlowClose extends ExecutionDriver {
      async close(options) { await sleep(300); return super.close(options); }
    }
    const agent = await rw.agent({ load, figures, Driver: SlowClose });
    await happens('a claim is waiting on its figures', () => entered);
    const ticket = await rw.submit({ code: 'process.exit(0)' });
    const stopping = agent.stop();
    release();
    await stopping;
    assert.equal(agent.names().includes('ld_claim'), false);
    const row = await w.ticket(ticket.id);
    assert.deepEqual([row.state, row.epoch], ['queued', 0]);
  },

  'a stop waits for an in-flight ld_finish to settle, leaves the running lane running, and returns': async (w, rw, load) => {
    const gate = gatedFinish();
    const running = await rw.submit({ code: SLEEP });
    const agent = await rw.agent({ load, coreOptions: { connect: gate.connect }, config: { pollMs: 5000 } });
    const runningExec = rw.execId(await rw.claimed(running));
    await happens('the sleeping lane is running', () => agent.core.table.get(runningExec)?.subphase === 'RUNNING' && leaseOf(rw)?.childPgid);
    const lane = leaseOf(rw);
    const finishing = await rw.submit({ code: 'process.exit(0)', headerOverrides: { repoKey: 'other-repo' } });
    await rw.claimed(finishing);
    await happens('the short lane is waiting on its ld_finish', () => gate.sent);
    let stopped = false;
    const stopping = agent.stop().then(() => { stopped = true; });
    await sleep(400);
    assert.equal(stopped, false, 'stop is still waiting for the in-flight finish');
    gate.release();
    await stopping;
    assert.equal((await w.ticket(finishing.id)).state, 'finished', 'the in-flight finish was acknowledged');
    assert.equal(groupAlive(lane.childPgid), true, 'the running lane outlived the stop');
    assert.equal((await w.ticket(running.id)).state, 'running');
    assert.equal(fs.existsSync(path.join(agent.core.paths.executions, `${runningExec}.json`)), true, 'its record is still on disk for the next agent');
  },

  'a finish that never answers holds stop for about settleMs only, and its record stays in OUTBOX for the next agent': async (w, rw, load) => {
    const gate = gatedFinish();
    const ticket = await rw.submit({ code: 'process.exit(0)' });
    const agent = await rw.agent({ load, coreOptions: { connect: gate.connect }, stopSettleMs: 600 });
    const execId = rw.execId(await rw.claimed(ticket));
    await happens('the finish is in flight', () => gate.sent);
    const started = Date.now();
    await agent.stop();
    const elapsed = Date.now() - started;
    assert.ok(elapsed >= 500 && elapsed < 6000, `stop took ${elapsed} ms`);
    assert.equal(agent.core.table.get(execId).subphase, 'OUTBOX');
    assert.equal(agent.core.table.get(execId).outbox.kind, 'finish');
    assert.equal((await w.ticket(ticket.id)).state, 'running');
  },

  'a stop while a record is STARTING with its ld_start unsent releases it never-started: the row requeues and nothing spawns': async (w, rw, load) => {
    const gate = gatedFinish();
    let letFetch;
    const fetchHeld = new Promise((resolve) => { letFetch = resolve; });
    const quick = await rw.submit({ code: 'process.exit(0)' });
    const held = await rw.submit({ code: 'process.exit(0)', headerOverrides: { repoKey: 'other-repo' } });
    const holdStream = recordingFetch(async (url) => { if (url.includes(`/lane-snap/streams/${held.id}`)) await fetchHeld; return undefined; });
    const agent = await rw.agent({ load, fetchImpl: holdStream, coreOptions: { connect: gate.connect }, config: { pollMs: 5000 } });
    const heldExec = rw.execId(await rw.claimed(held));
    await happens('the other ticket is finishing, which holds the queue connection', () => gate.sent);
    letFetch();
    await happens('the held record reached STARTING', () => ['STARTING', 'OUTBOX'].includes(agent.core.table.get(heldExec)?.subphase));
    const stopping = agent.stop();
    await sleep(200);
    gate.release();
    await stopping;
    assert.equal(agent.callsTo('ld_start').some(([id]) => id === held.id), false, 'ld_start was never sent for the held ticket');
    assert.equal(fs.existsSync(rw.ticketDir(heldExec)), false, 'nothing was spawned');
    const row = await w.ticket(held.id);
    assert.deepEqual([row.state], ['queued'], 'the claim went back to the queue');
    assert.equal((await w.ticket(quick.id)).state, 'finished');
  },

  'an adopted FETCHING record is released never-started when no scope is available on Linux, never started bare': async (w, rw, load) => {
    const ticket = await rw.submit({ code: 'process.exit(0)' });
    const stuck = recordingFetch(async (url) => { if (url.includes('/lane-snap/streams/')) await new Promise(() => {}); return undefined; });
    const first = await rw.agent({ load, fetchImpl: stuck, stopSettleMs: 200 });
    const execId = rw.execId(await rw.claimed(ticket));
    await happens('the record is FETCHING', () => first.core.table.get(execId)?.subphase === 'FETCHING');
    await first.stop();
    const calls = [];
    const second = await rw.agent({ load, driverOptions: scopeOptions(calls, stubProbe({ available: false, reason: 'systemd-run-exit-1: no bus' }), { scopeRequired: true, scopeRetryMs: 60_000 }) });
    await rw.untilGone(second, execId);
    assert.equal(calls.length, 0, 'nothing was spawned');
    assert.equal(second.callsTo('ld_start').length, 0, 'ld_start was never sent');
    assert.equal(second.names().includes('ld_claim'), false, 'and no new claim was made');
    assert.equal((await w.ticket(ticket.id)).state, 'queued');
  },

  'a stop while an ld_start is already in flight leaves the record STARTING for the next agent to recover': async (w, rw, load) => {
    const ticket = await rw.submit();
    let hold;
    const holdAtStream = recordingFetch(async (url) => {
      if (url.includes('/lane-snap/streams/')) hold = await holdLock(w, `SELECT 1 FROM lane_dispatch.tickets WHERE id = '${ticket.id}' FOR UPDATE`);
      return undefined;
    });
    const agent = await rw.agent({ load, fetchImpl: holdAtStream, timing: { heartbeatMs: 60_000 }, stopSettleMs: 300 });
    const execId = rw.execId(await rw.claimed(ticket));
    await happens('ld_start is in flight', () => agent.names().includes('ld_start'));
    const [callPid] = await backendPids(w, 'SELECT lane_dispatch%');
    await waitBlocked(w, callPid);
    await agent.stop();
    await hold.release();
    assert.equal(agent.core.table.get(execId).subphase, 'STARTING', 'a start whose outcome is unknown is not released');
  },

  [blockName]: async (w, rw, load) => {
    await rw.agent({ load, figures: () => ({ freeCpu: 0, freeMem: 4e9 }) });
    await happens(NO_CPU_NAMED, () => readAgentStatus(rw.root).limit?.blocks?.includes('no-free-cpu'), proofMs(load, 15_000, NO_CPU_NAMED));
    assert.equal(readAgentStatus(rw.root).limit.measured, true);
    await writeRemoteDrain(rw.ctx.state, 'PKG-601 test drain');
    // a tick that measured before the marker landed may still say paused:draining; the next one measures nothing
    await happens(DRAINED_UNMEASURED, () => {
      const status = readAgentStatus(rw.root);
      return status.claims?.startsWith('paused:draining') === true && status.limit?.measured === false;
    }, proofMs(load, 15_000, DRAINED_UNMEASURED));
    const { limit } = readAgentStatus(rw.root);
    assert.deepEqual(limit.blocks, [], 'not measured names no resource');
    assert.equal(limit.free, null);
    assert.equal(limit.drains.length, 1, 'the drain is in the report');
  },

  'a textfile directory that is a regular file logs a metrics error each failure and claims carry on': async (w, rw, load) => {
    const notDir = path.join(makeTmpDir('bosun-notdir-'), 'file');
    fs.writeFileSync(notDir, 'x');
    const agent = await rw.agent({ load, textfileDir: notDir });
    await happens('the write failure is logged', () => rw.logs.some((line) => line.startsWith('metrics:')), proofMs(load, 15_000));
    const row = await rw.claimed(await rw.submit({ code: 'process.exit(0)' }));
    await rw.untilGone(agent, rw.execId(row));
  },
};

const RUN = 'agent/run.js';
const EXEC = 'agent/execution.js';
const spawnName = 'a passing scope probe starts remote-exec as systemd-run --scope with a lane-exec unit and no quota, and the record keeps the supervisor pid';
const bareName = 'a failing scope probe off Linux starts remote-exec bare and detached, re-probing without repeating its log line';
const pauseName = 'on Linux a failing scope probe pauses claims, logging once per change, and they resume when a re-probe passes';
const xdgName = 'XDG_RUNTIME_DIR missing at start is filled in for the agent and its supervisors, whether or not the directory exists yet';
const propName = 'with BOSUN_TEXTFILE_DIR set each tick writes lane-agent.prom: ticking, every subphase, claim counters, listen and registered up, version';
const dirName = 'config.metricsTextfileDir is where lane-agent.prom goes, ahead of BOSUN_TEXTFILE_DIR, and a poked tick inside pollMs does not rewrite it';
const inflightName = 'a stop waits for an in-flight ld_finish to settle, leaves the running lane running, and returns';
const canaries = [
  [spawnName, EXEC, ['supervisorLaunch(execId, argv, this.#scope)', 'supervisorLaunch(execId, argv, { available: false })']],
  [bareName, 'cpu-limit.js', ['if (!scope.available) return', 'if (false) return']],
  [bareName, EXEC, ['const changed = !this.#scopeKnown || result.available !== this.#scope.available;', 'const changed = true;']],
  ['an adopted FETCHING record is released never-started when no scope is available on Linux, never started bare', EXEC, ['this.draining() || this.scopeBlock()', 'this.draining()']],
  ['a stop while an ld_start is already in flight leaves the record STARTING for the next agent to recover', EXEC, ['context.startSent !== true', 'true']],
  [pauseName, RUN, ["blocked ? `paused:${blocked}` : 'running'", "'running'"]],
  [pauseName, EXEC, ["return this.scopeRequired && !this.#scope.available ? 'no-scope' : null;", 'return null;']],
  [pauseName, EXEC, ['this.now() - this.#scopeProbedAt < this.scopeRetryMs', 'this.#scopeKnown'], { stopsAt: PROBES_FAILED }],
  [xdgName, RUN, [', ...userManagerEnv({ ...process.env, ...spawnEnv }, { platform })', '']],
  [propName, RUN, ['        writeMetrics(tickAt);\n', ''], { stopsAt: TICK_WRITTEN }],
  [propName, RUN, ['listening: core.ld.listening', 'listening: false']],
  [propName, RUN, ['...(limit ? { limit } : {})', '...{}']],
  [propName, RUN, [', cpuLimit: limit?.cpu', '']],
  [blockName, RUN, ['        offered = undefined;\n        pacedUntil = null;\n', '        pacedUntil = null;\n'], { stopsAt: DRAINED_UNMEASURED }],
  [dirName, RUN, ['config.metricsTextfileDir ?? process.env.BOSUN_TEXTFILE_DIR', 'process.env.BOSUN_TEXTFILE_DIR'], { stopsAt: CONFIGURED_WRITTEN }],
  [dirName, RUN, ['!textfileDir || tickAt - metricsWrittenAt < config.pollMs', '!textfileDir']],
  ['with no textfile directory the agent writes no file and logs no metrics error', RUN, ['if (!textfileDir || tickAt - metricsWrittenAt < config.pollMs) return;', 'if (false) return;'], /./],
  ['a textfile directory that is a regular file logs a metrics error each failure and claims carry on', RUN, ['log(`metrics: ${err.message}`);', '']],
  ['once stop begins no ld_claim is sent, even by a claim already past its gate', RUN, ["const block = () => stopped ? 'stopping' : driver.scopeBlock() ?? claimBlock(", 'const block = () => driver.scopeBlock() ?? claimBlock(']],
  [inflightName, EXEC, ['setTimeout(resolve, settleMs)', 'setTimeout(resolve, 0)']],
  ['a finish that never answers holds stop for about settleMs only, and its record stays in OUTBOX for the next agent', EXEC, ['setTimeout(resolve, settleMs)', 'setTimeout(resolve, settleMs + 8000)']],
  ['a stop while a record is STARTING with its ld_start unsent releases it never-started: the row requeues and nothing spawns', EXEC, ["if (record?.subphase === 'STARTING' && context.startSent !== true) this.#releasing(record);", '']],
];

scenarioSuite('agent under bosun on a disposable Postgres', { timeout: 600_000, scenarios, canaries });
