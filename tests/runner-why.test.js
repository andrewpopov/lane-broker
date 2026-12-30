import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import fs from 'node:fs';
import test from 'node:test';
import { limitReport, runnerWhyCommand, STALE_MS } from '../src/runner-why.js';
import { renderAgentMetrics } from '../src/agent/metrics.js';
import { agentPaths, claimOwner, ensureAgentDirs, recordClaimHold, writeStatus } from '../src/agent/store.js';
import { DEFAULT_GLOBAL_CONFIG } from '../src/config.js';
import { atomicWriteJson } from '../src/state.js';
import { BIN, freshEnv } from './helpers.js';
import { makeTmpDir } from './helpers/tmp.js';

/** PKG-601: `lane runner why`, the limit report the agent publishes and the command that reads it. */

const GIB = 1024 ** 3;
const HOST16 = { cpuCores: 16, hostCpuCores: 16, memoryBytes: 64 * GIB };
const END = '2030-01-01T00:00:00Z';
const END_ISO = new Date(END).toISOString();

const effective = (over = {}, sources = {}, expires = {}) => ({ config: { ...DEFAULT_GLOBAL_CONFIG, cpuReserveCores: 0, cpuAdmissionPercent: 100, memoryReserveBytes: 0, ...over }, sources, expires, expired: [], warnings: [] });
const MEASURED = { freeCpu: 4, freeMem: 8 * GIB, freeWeight: 3 };

test('an overlay percent with an end: the file, the key and the end time are named', () => {
  const r = limitReport({ effective: effective({ cpuAdmissionPercent: 50 }, { cpuAdmissionPercent: 'config.d/night.json', memoryReserveBytes: 'config.json' }, { 'config.d/night.json': END }), host: HOST16 });
  assert.equal(r.cpu.cores, 8);
  assert.deepEqual([r.cpu.reason, r.cpu.key, r.cpu.file, r.cpu.endsAt], ['overlay', 'cpuAdmissionPercent', 'config.d/night.json', END_ISO]);
  assert.deepEqual([r.memory.reason, r.memory.key, r.memory.file, r.memory.endsAt], ['config', 'memoryReserveBytes', 'config.json', null]);
});

test('a reserve smaller than the percent figure: cpuReserveCores is named', () => {
  const r = limitReport({ effective: effective({ cpuReserveCores: 10, cpuAdmissionPercent: 75 }, { cpuReserveCores: 'config.json', cpuAdmissionPercent: 'config.json' }), host: HOST16 });
  assert.equal(r.cpu.cores, 6);
  assert.deepEqual([r.cpu.reason, r.cpu.key, r.cpu.file, r.cpu.endsAt], ['config', 'cpuReserveCores', 'config.json', null]);
});

test('16 host cores, a cap of 8, reserve 0 and 75%: the limit is 8, set by host with no file and no key, and the metric reason is host', () => {
  const r = limitReport({ effective: effective({ cpuReserveCores: 0, cpuAdmissionPercent: 75 }, { cpuReserveCores: 'config.json', cpuAdmissionPercent: 'config.json' }), host: { ...HOST16, cpuCores: 8 } });
  assert.equal(r.cpu.cores, 8);
  assert.deepEqual([r.cpu.reason, r.cpu.key, r.cpu.file, r.cpu.endsAt], ['host', null, null, null]);
  const text = renderAgentMetrics({ now: 0, records: [], claimed: 0, claimAttempts: {}, version: '1', cpuLimit: r.cpu });
  assert.deepEqual(text.split('\n').filter((line) => line.startsWith('lane_agent_cpu_limit_cores')), ['lane_agent_cpu_limit_cores{reason="host"} 8']);
  assert.equal(renderAgentMetrics({ now: 0, records: [], claimed: 0, claimAttempts: {}, version: '1' }).includes('lane_agent_cpu_limit_cores'), false, 'no series without a limit');
});

test('a grant below the config figure is named with its end; another source word is printed as it is with no end; standalone names the config', () => {
  const cfg = effective({ cpuAdmissionPercent: 50 }, { cpuAdmissionPercent: 'config.json' });
  const grant = { cpu: { free: 2, ceiling: 4 }, mem: { free: 4 * GIB, ceiling: 16 * GIB } };
  const bosun = limitReport({ effective: cfg, host: HOST16, grant: { source: 'bosun', ...grant, expiresAt: Date.parse(END) } });
  assert.deepEqual([bosun.cpu.cores, bosun.cpu.reason, bosun.cpu.endsAt], [4, 'bosun', END_ISO]);
  assert.deepEqual([bosun.memory.bytes, bosun.memory.reason], [16 * GIB, 'bosun']);
  const other = limitReport({ effective: cfg, host: HOST16, grant: { source: 'fallback', ...grant } });
  assert.deepEqual([other.cpu.cores, other.cpu.reason, other.cpu.endsAt], [4, 'fallback', null]);
  const standalone = limitReport({ effective: cfg, host: HOST16, grant: { source: 'standalone', ...grant } });
  assert.deepEqual([standalone.cpu.cores, standalone.cpu.reason, standalone.cpu.key], [8, 'config', 'cpuAdmissionPercent']);
});

test('a memory reserve above the machine\'s memory reports a limit of 0, never a negative one', () => {
  const r = limitReport({ effective: effective({ memoryReserveBytes: 128 * GIB }), host: HOST16 });
  assert.equal(r.memory.bytes, 0);
});

test('free memory 0 is a block; offered null is no-headroom; a tick that measured nothing is not measured and names no resource', () => {
  const cfg = effective();
  const noMem = limitReport({ effective: cfg, host: HOST16, offered: { ...MEASURED, freeMem: 0 } });
  assert.deepEqual([noMem.measured, noMem.blocks], [true, ['no-free-memory']]);
  const noHeadroom = limitReport({ effective: cfg, host: HOST16, offered: null });
  assert.deepEqual([noHeadroom.measured, noHeadroom.blocks], [true, ['no-headroom']]);
  const unmeasured = limitReport({ effective: cfg, host: HOST16, offered: undefined });
  assert.deepEqual([unmeasured.measured, unmeasured.blocks, unmeasured.free], [false, [], null]);
});

test('free weight 0 is a block only when the queue checks weight: claim_weight and head_reserve both true', () => {
  const cfg = effective();
  const offered = { ...MEASURED, freeWeight: 0 };
  assert.deepEqual(limitReport({ effective: cfg, host: HOST16, offered, registered: { claim_weight: true, head_reserve: true } }).blocks, ['no-free-weight']);
  assert.deepEqual(limitReport({ effective: cfg, host: HOST16, offered, registered: { claim_weight: true } }).blocks, []);
  assert.deepEqual(limitReport({ effective: cfg, host: HOST16, offered, registered: { head_reserve: true } }).blocks, []);
  assert.deepEqual(limitReport({ effective: cfg, host: HOST16, offered: { ...MEASURED, freeCpu: 0 } }).blocks, ['no-free-cpu']);
});

/** A remote root whose agent owner is this live process; `status` is written as the agent writes it. */
async function agentRoot(t, status) {
  const root = makeTmpDir('runner-why-', t);
  ensureAgentDirs(root);
  await claimOwner(root);
  if (status) atomicWriteJson(agentPaths(root).status, { pid: process.pid, at: Date.now(), startedAt: status.tickAt, ...status });
  return root;
}

const NO_QUEUE = () => { throw new Error('the queue must not be asked'); };

async function why(remoteRoot, options = {}) {
  let out = '';
  const result = await runnerWhyCommand({ remoteRoot, loadEffective: () => effective(), host: () => HOST16, createClient: NO_QUEUE, write: (text) => { out += text; }, ...options });
  return { ...result, out };
}

const LIMIT = limitReport({ effective: effective({ cpuAdmissionPercent: 50 }, { cpuAdmissionPercent: 'config.json' }), host: HOST16, offered: MEASURED });

test('a status with paused:draining (bosun) prints that reason and the drain\'s end', async (t) => {
  const limit = limitReport({ effective: effective(), host: HOST16, drains: [{ owner: 'bosun', reason: 'maintenance', since: 1, expiresAt: Date.parse(END) }] });
  const now = Date.now();
  const root = await agentRoot(t, { host: 'a1', tickAt: now, claims: 'paused:draining (bosun)', limit });
  const { out, exitCode } = await why(root, { now });
  assert.equal(exitCode, 0);
  assert.match(out, /^blocks: claims-paused: draining \(bosun\)$/m);
  assert.match(out, /^claims: paused:draining \(bosun\)$/m);
  assert.match(out, new RegExp(`^drain: bosun \\(maintenance\\) until ${END_ISO.replace(/\./g, '\\.')}$`, 'm'));
  assert.match(out, /free CPU, memory and weight: not measured in the last tick/);
});

test('upgrade stops claims; a missing limit leaves blocks unknown', async (t) => {
  const now = Date.now();
  const status = { pid: process.pid, at: now, tickAt: now, claims: 'stopped: upgrade required' };
  const root = await agentRoot(t, { ...status, limit: LIMIT });
  const stopped = await why(root, { now });
  assert.match(stopped.out, /^blocks: claims-stopped: upgrade required$/m);
  assert.deepEqual(stopped.report.blocks, ['claims-stopped: upgrade required']);
  atomicWriteJson(agentPaths(root).status, status);
  assert.match((await why(root, { now })).out, /^blocks: unknown$/m);
  assert.equal(JSON.parse((await why(root, { now, json: true })).out).blocksKnown, false);
});

test('recent legacy status without a tick timestamp asks for a restart', async (t) => {
  const now = Date.now();
  const root = await agentRoot(t, { at: now, claims: 'running' });
  const { out, report } = await why(root, { now });
  assert.equal(report.stale, false);
  assert.doesNotMatch(out, /STALE/);
  assert.match(out, /older than this report and needs a restart/);
  assert.match(out, /^blocks: unknown$/m);
});

test('a fallback names the configured figure and file when present', async (t) => {
  const now = Date.now();
  const cfg = effective({ lanePull: { budgetEnforce: true, budgetFallback: { cpuCores: 3 } } }, { lanePull: 'config.json' });
  const limit = limitReport({ effective: cfg, host: HOST16, grant: { source: 'fallback', cpu: { ceiling: 3 }, mem: { ceiling: 32 * GIB } } });
  const root = await agentRoot(t, { tickAt: now, claims: 'running', limit });
  const { out } = await why(root, { now });
  assert.match(out, /^cpu limit: 3 cores, set by the fallback \(no grant\), lanePull\.budgetFallback\.cpuCores in config\.json, no end$/m);
  assert.match(out, /^memory limit: 32.00 GiB, set by the fallback \(no grant\), no end$/m);
});

test('a running agent whose last tick is 61 s old is marked stale, one 59 s old is not', async (t) => {
  const now = Date.now();
  const root = await agentRoot(t, { host: 'a1', tickAt: now - 61_000, claims: 'running', limit: LIMIT });
  const old = await why(root, { now });
  assert.equal(old.report.stale, true);
  assert.match(old.out, /STALE/);
  assert.match(old.out, /^blocks: unknown$/m);
  assert.equal(old.report.blocksKnown, false);
  atomicWriteJson(agentPaths(root).status, { pid: process.pid, at: now, host: 'a1', tickAt: now - 59_000, claims: 'running', limit: LIMIT });
  const fresh = await why(root, { now });
  assert.equal(fresh.report.stale, false);
  assert.doesNotMatch(fresh.out, /STALE/);
  assert.equal(STALE_MS, 60_000);
});

test('a LISTEN failure that rewrites the status after an old tick does not make it fresh: freshness is the tick\'s own time', async (t) => {
  const root = await agentRoot(t);
  // as agent.js does on listen-failed: the last tick's fields again, with writeStatus's fresh `at`
  writeStatus(root, { host: 'a1', executions: [], listenError: { at: Date.now(), error: 'ECONNRESET' }, claims: 'running', tickAt: Date.now() - 120_000, limit: LIMIT });
  const { report, out } = await why(root);
  assert.equal(report.stale, true);
  assert.match(out, /STALE/);
});

test('a live owner with a recent status from another pid (the previous agent) shows none of that status', async (t) => {
  const root = await agentRoot(t, { pid: process.pid + 1_000_000, host: 'old-host', tickAt: Date.now(), claims: 'paused:leftover', limit: LIMIT });
  const { report, out, exitCode } = await why(root);
  assert.equal(exitCode, 0);
  assert.deepEqual([report.agent, report.published, report.limit], ['running', false, undefined]);
  assert.doesNotMatch(out, /leftover|old-host|cpu limit/);
  assert.match(out, /no status of its own yet/);
});

test('a fresh claim hold is a queue-reservation block; once expired it is gone', async (t) => {
  const now = Date.now();
  const root = await agentRoot(t, { host: 'a1', tickAt: now, claims: 'running', limit: LIMIT });
  const ticket = randomUUID();
  recordClaimHold(root, ticket, now);
  const held = await why(root, { now });
  assert.equal(held.report.hold.ticket, ticket);
  assert.ok(held.report.blocks.includes('queue-reservation'), held.out);
  assert.match(held.out, new RegExp(`queue reservation: free cores kept for ticket ${ticket}`));
  const later = await why(root, { now: now + 3 * 60_000 });
  assert.equal(later.report.hold, null);
  assert.equal(later.report.blocks.includes('queue-reservation'), false);
});

test('claim holds from before startup or during a pause are hidden', async (t) => {
  const now = Date.now();
  const status = { pid: process.pid, at: now, startedAt: now - 1000, tickAt: now, claims: 'running', limit: LIMIT };
  const root = await agentRoot(t, status);
  recordClaimHold(root, randomUUID(), now - 2000);
  assert.equal((await why(root, { now })).report.hold, null);
  recordClaimHold(root, randomUUID(), now);
  atomicWriteJson(agentPaths(root).status, { ...status, claims: 'paused:draining' });
  assert.equal((await why(root, { now })).report.hold, null);
});

test('a published load pacing is a block with its end', async (t) => {
  const now = Date.now();
  const root = await agentRoot(t, { host: 'a1', tickAt: now, claims: 'running', limit: limitReport({ effective: effective(), host: HOST16 }), pacing: { reason: 'load-approaching', until: now + 1500 } });
  const { report, out } = await why(root, { now });
  assert.deepEqual(report.blocks, ['load-pacing']);
  assert.match(out, new RegExp(`pacing: load-approaching until ${new Date(now + 1500).toISOString()}`));
  const elapsed = await why(root, { now: now + 1500 });
  assert.equal(elapsed.report.pacing, null);
  assert.deepEqual(elapsed.report.blocks, []);
});

test('a queue client that throws, and a config with no queue: "queue blocks: not checked", the limit is still printed, exit 0', async (t) => {
  const root = await agentRoot(t, { host: 'a1', tickAt: Date.now(), claims: 'running', limit: LIMIT });
  const queued = () => effective({ laneQueueUrl: 'postgres://lane_submit@db.example:5432/lane_queue_db?sslmode=verify-full', lanePull: { passwordFile: '/nonexistent/p', caFile: '/nonexistent/c' } });
  const throwing = await why(root, { loadEffective: queued, createClient: () => ({ runnerDrains: async () => { throw new Error('connection refused'); } }) });
  assert.equal(throwing.exitCode, 0);
  assert.match(throwing.out, /^queue blocks: not checked/m);
  assert.match(throwing.out, /^cpu limit: 8 cores, set by cpuAdmissionPercent in config\.json/m);
  const none = await why(root);
  assert.equal(none.exitCode, 0);
  assert.match(none.out, /^queue blocks: not checked$/m);
  assert.match(none.out, /^cpu limit: 8 cores/m);
  const blocked = await why(root, { loadEffective: queued, createClient: () => ({ runnerDrains: async () => [{ host: 'a1', draining: true, by: 'op@desk', reason: 'disk swap', drain_until: END }] }) });
  assert.match(blocked.out, new RegExp(`^queue blocks: a1 blocked by op@desk until ${END_ISO.replace(/\./g, '\\.')} why: disk swap$`, 'm'));
});

test('with no owner it says no agent runs, prints the configured limit and exits 0, whatever status.json was left', async (t) => {
  const root = makeTmpDir('runner-why-', t);
  ensureAgentDirs(root);
  atomicWriteJson(agentPaths(root).status, { pid: process.pid, at: Date.now(), tickAt: Date.now(), claims: 'paused:leftover', limit: LIMIT });
  const { report, out, exitCode } = await why(root);
  assert.equal(exitCode, 0);
  assert.equal(report.agent, 'no-owner');
  assert.match(out, /^no agent is running here$/m);
  assert.match(out, /cpu limit: 16 cores, set by host/);
  assert.doesNotMatch(out, /leftover/);
});

test('bin/lane.js runner why --json --root <dir> parses and answers; an unknown argument is a usage error', (t) => {
  const { env } = freshEnv();
  const root = makeTmpDir('runner-why-bin-', t);
  const run = spawnSync(process.execPath, [BIN, 'runner', 'why', '--json', '--root', root], { env, encoding: 'utf8' });
  assert.equal(run.status, 0, run.stderr);
  assert.equal(JSON.parse(run.stdout).agent, 'no-owner');
  assert.equal(fs.existsSync(agentPaths(root).owner), false, 'nothing is written');
  const bad = spawnSync(process.execPath, [BIN, 'runner', 'why', '--nope'], { env, encoding: 'utf8' });
  assert.equal(bad.status, 2);
  assert.match(bad.stderr, /unknown argument "--nope"/);
});
