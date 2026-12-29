import test from 'node:test';
import assert from 'node:assert/strict';
import { claimCapacity, claimFigures } from '../src/agent/claims.js';
import { claimCpuArgs } from '../src/agent/execution.js';
import { newExecutionRecord } from '../src/agent/store.js';
import { realSrc, assertCanaryFails } from './helpers/mutant-module.js';
import fs from 'node:fs';
import path from 'node:path';
import { makeTmpDir } from './helpers/tmp.js';

const GIB = 2 ** 30;
const record = (claim, subphase = 'RUNNING') => ({ subphase, claim });
const reserving = { head_reserve: true };

test('capacity is the free figures plus what this runner\'s own live claims hold, CPU capped at the budget', () => {
  const records = [
    record({ cpuCores: 6, header: { cpuCores: 8, memoryBytes: 4 * GIB } }),
    record({ header: { cpuCores: 2, memoryBytes: GIB } }),
    record({ cpuCores: 4, header: { cpuCores: 4, memoryBytes: 8 * GIB } }, 'DONE'),
  ];
  assert.deepEqual(claimCapacity({ freeCpu: 1, freeMem: 2 * GIB, budgetCpu: 12 }, records, reserving), { cpu: 9, mem: 7 * GIB });
  assert.equal(claimCapacity({ freeCpu: 6, freeMem: 0, budgetCpu: 12 }, records, reserving).cpu, 12);
});

test('capacity never advertises more memory than the budget', async () => {
  const cfg = { schedulerMode: 'shadow', cpuReserveCores: 1, cpuAdmissionPercent: 100, memoryReserveBytes: GIB };
  const offered = await claimFigures({ cfg, host: { cpuCores: 16, memoryBytes: 17 * GIB } });
  assert.equal(claimCapacity(offered, [record({ header: { memoryBytes: 4 * GIB } })], reserving).mem, 16 * GIB);
});

test('a queue that does not offer the reservation (v8, no head_reserve) gets no capacity, so the claim keeps its old arguments', () => {
  const offered = { freeCpu: 4, freeMem: GIB, budgetCpu: 12 };
  assert.equal(claimCapacity(offered, [], { host: 'wintop' }), null);
  assert.equal(claimCapacity(offered, [], null), null);
  assert.equal(claimCapacity({ freeCpu: 4, freeMem: GIB }, [], reserving), null);
});

test('the queue grant reaches the record and the remote-exec argv, and a claim answered without one passes no flag', () => {
  const answer = { id: '11111111-2222-3333-4444-555555555555', epoch: 1, token: '11111111-2222-3333-4444-666666666666', repo_key: 'r', lane: 'ci', lane_key: 'k',
    binding: {}, header: { cpuCores: 8 }, snapshot: {} };
  const granted = newExecutionRecord({ ...answer, cpu_cores: 6 });
  assert.equal(granted.claim.cpuCores, 6);
  assert.deepEqual(claimCpuArgs(granted.claim), ['--claim-cpu-cores', '6']);
  const old = newExecutionRecord(answer);
  assert.equal('cpuCores' in old.claim, false);
  assert.deepEqual(claimCpuArgs(old.claim), []);
});

// PKG-716: a lease may hold a learned figure, so what the claims free is measured (`drainedMem`), not their declared memory.
async function drainedScenario(load) {
  const { claimCapacity: capacityOf } = await load('agent/claims.js');
  const records = [record({ header: { cpuCores: 1, memoryBytes: 4 * GIB } })];
  const offered = { freeCpu: 1, freeMem: 10 * GIB, budgetCpu: 12 };
  assert.equal(capacityOf({ ...offered, drainedMem: 11 * GIB }, records, reserving).mem, 11 * GIB, 'the measured figure, not free plus the declared claim');
  assert.equal(capacityOf(offered, records, reserving).mem, 14 * GIB, 'without it, free plus the declared claim, as before');
}

test('capacity offers drainedMem when active mode measured it, and today\'s sum without it', () => drainedScenario(realSrc));
test('canary: ignoring drainedMem fails the drained test', () => assertCanaryFails('agent/claims.js',
  ['clampMem(offered.drainedMem ?? offered.freeMem + heldMem)', 'clampMem(offered.freeMem + heldMem)'], drainedScenario));

async function bosunScenario(load) {
  const { claimCapacity: capacityOf } = await load('agent/claims.js');
  const { capByGrant } = await load('agent/budget.js');
  const records = [1, 2, 3].map(() => record({ cpuCores: 1, header: { cpuCores: 1, memoryBytes: 4 * GIB } }, 'FETCHING'));
  const offered = { freeCpu: 4, freeMem: 2 * GIB, budgetCpu: 8, budgetMem: 64 * GIB, drainedMem: 20 * GIB };
  const grant = (free, source = 'bosun') => ({ source, cpu: { free: 8, ceiling: 8 }, mem: { free: free * GIB, ceiling: 16 * GIB } });
  const mem = (free) => capacityOf(capByGrant(offered, grant(free), records), records, reserving).mem;
  // claimCapacity caps at budgetMem again, so the ceiling on drainedMem itself shows only here
  assert.equal(capByGrant(offered, grant(6), records).drainedMem, 16 * GIB, 'the grant caps drainedMem at its ceiling');
  assert.equal(capByGrant(offered, grant(16, 'fallback'), records).drainedMem, 16 * GIB, 'so does the fallback');
  assert.equal(mem(6), 16 * GIB, "6 GiB free and three claims of 4 make 18; bosun's ceiling of 16 caps it");
  assert.equal(mem(4), 16 * GIB, '4 GiB free and the claims make 16');
  assert.equal(mem(2), 14 * GIB, '2 GiB free and the claims make 14');
}

test('through capByGrant, drainedMem is capped at bosun\'s free memory plus the claims, and at its ceiling', () => bosunScenario(realSrc));
test('canary: leaving drainedMem uncapped fails the bosun test', () => assertCanaryFails('agent/budget.js',
  ['...(Number.isFinite(offered.drainedMem) ? { drainedMem:', '...(false ? { drainedMem:'], bosunScenario));
test('canary: dropping the ceiling cap fails the bosun test', () => assertCanaryFails('agent/budget.js',
  [', clampMem(budget.mem.free + held.mem), clampMem(budget.mem.ceiling)) }', ', clampMem(budget.mem.free + held.mem)) }'], bosunScenario));
test('canary: dropping the free cap fails the bosun test', () => assertCanaryFails('agent/budget.js',
  ['Math.min(offered.drainedMem, clampMem(budget.mem.free + held.mem), ', 'Math.min(offered.drainedMem, '], bosunScenario));

// PKG-735: the headroom charged a learned lease its learned count, so draining gives back that count, not the lease's claimed cores.
async function learnedScenario(load) {
  const { claimCapacity: capacityOf } = await load('agent/claims.js');
  const { capByGrant } = await load('agent/budget.js');
  const remoteRoot = makeTmpDir('claim-capacity-');
  fs.mkdirSync(path.join(remoteRoot, 'tickets', 'e1'), { recursive: true });
  fs.writeFileSync(path.join(remoteRoot, 'tickets', 'e1', 'remote-id'), 'lane-a\n');
  const leased = { subphase: 'RUNNING', execId: 'e1', claim: { cpuCores: 4, header: { cpuCores: 4, memoryBytes: GIB } } };
  const unleased = { subphase: 'FETCHING', execId: 'e2', claim: { cpuCores: 1, header: { cpuCores: 1, memoryBytes: GIB } } };
  // a 10-core budget, 3 external cores and the 4-core claim charged at 2: 5 free, and 7 once it ends
  const offered = { freeCpu: 5, freeMem: GIB, budgetCpu: 10, leasedLaneIds: new Set(['lane-a']), learnedCpu: new Map([['lane-a', 2]]) };
  assert.equal(capacityOf(offered, [leased], reserving, remoteRoot).cpu, 7, 'the learned count comes back, not the 4 claimed cores');
  assert.equal(capacityOf({ ...offered, learnedCpu: new Map() }, [leased], reserving, remoteRoot).cpu, 9, 'a lease not learned gives back its claim, as before');
  // an unleased claim had its claimed cores taken off freeCpu, so it gives them back in full
  const both = { ...offered, freeCpu: 4 };
  assert.equal(capacityOf(both, [leased, unleased], reserving, remoteRoot).cpu, 7, 'an unleased claim gives back its claimed core');
  const capped = capByGrant(both, { source: 'bosun', cpu: { free: 1, ceiling: 10 }, mem: { free: 8 * GIB, ceiling: 16 * GIB } }, [leased, unleased]);
  assert.ok(capped.grantCapacityCpu < 7, 'bosun grants less than the drained figure here');
  assert.equal(capacityOf(capped, [leased, unleased], reserving, remoteRoot).cpu, capped.grantCapacityCpu, 'and its cap still holds');
}

test('PKG-735: a learned lease gives back its learned count on draining; unleased claims and bosun caps as before', () => learnedScenario(realSrc));
test('canary: adding back the claimed cores of a learned lease fails the learned test', () => assertCanaryFails('agent/claims.js',
  ['sum + (learnedOf(r) ?? r.claim.cpuCores', 'sum + (r.claim.cpuCores'], learnedScenario));
