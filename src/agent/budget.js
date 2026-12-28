import { budgetClient, ENV, PS_TIMEOUT_MS, requestSocket, usageRootReader } from '@andrewpopov/bosun/module';
import { clampMem } from './claims.js';
import { isPidAlive, processStartTimes } from '../process-liveness.js';
import { cpuBudgetCores, detectResourceCapacity, effectiveWeightCapacity } from '../resources.js';

export const USAGE_HEARTBEAT_MS = 20_000;

export const BUDGET_FIGURES = ['cpu_free', 'cpu_ceiling', 'mem_free', 'mem_ceiling', 'items'];

export function standaloneBudget({ cfg, host }) {
  const cpu = cpuBudgetCores(host, cfg);
  const mem = clampMem(host.memoryBytes - cfg.memoryReserveBytes);
  return { cpu: { free: cpu, ceiling: cpu }, mem: { free: mem, ceiling: mem } };
}

export const shadowSamples = ({ source, cpu, mem }) => ({ source, figures: { cpu_free: cpu.free, cpu_ceiling: cpu.ceiling, mem_free: mem.free, mem_ceiling: mem.ceiling, items: Math.floor(cpu.ceiling) } });

const isLive = (record) => record.subphase !== 'DONE';
const claimedOf = (record) => ({ cpu: record.claim?.cpuCores ?? record.claim?.header?.cpuCores ?? 0, mem: record.claim?.header?.memoryBytes ?? 0 });

export function usageOf(records, standaloneCeiling = { cpu: 0, mem: 0 }) {
  const live = records.filter(isLive);
  const held = live.reduce((sum, record) => ({ cpu: sum.cpu + claimedOf(record).cpu, mem: sum.mem + claimedOf(record).mem }), { cpu: 0, mem: 0 });
  return { held: { ...held, items: live.length }, demand: { cpu: Math.max(held.cpu, standaloneCeiling.cpu), mem: Math.max(held.mem, standaloneCeiling.mem) } };
}

// Bosun matches a root by its own start identity, which differs from the `pidStart` lane-broker records. Both reads are one async `ps` each under one
// deadline (BRAIN-1368), so a stuck `ps` never holds the event loop. A lane whose start could not be read is kept, as `isProcessAlive` fails closed.
export function rootsReader({ startsOf, lstartsOf = processStartTimes, pidAlive = isPidAlive, deadlineMs = PS_TIMEOUT_MS } = {}) {
  const read = usageRootReader({ ...(startsOf ? { startsOf } : {}), deadlineMs });
  return async (records) => {
    const signal = AbortSignal.timeout(deadlineMs);
    const lanes = records.filter((r) => isLive(r) && Number.isInteger(r.pid) && typeof r.pidStart === 'string' && pidAlive(r.pid));
    const current = await lstartsOf(lanes.map((r) => r.pid), { timeoutMs: deadlineMs, signal });
    const unchanged = lanes.filter((r) => [undefined, r.pidStart].includes(current?.get(r.pid)));
    return read(unchanged.map(({ pid, pidStart }) => ({ pid, key: `${pid}:${pidStart}` })), { signal });
  };
}

const CAPPING_SOURCES = new Set(['bosun', 'fallback']);

/**
 * M6b: an enforced bosun grant caps what a claim offers. Bosun's `free` trails the last usage heartbeat, so each figure is also capped at the ceiling
 * less what this agent's live claims hold now, or a burst of claims would spend one grant several times. PKG-714: a fallback budget (bosun set up
 * but its grant missing or expired) caps the same way; a standalone one (no bosun) leaves the claim as admission computed it. Each figure is the
 * smaller of the two, so a cap never raises a limit.
 */
export function capByGrant(offered, budget, records = []) {
  if (!offered || !CAPPING_SOURCES.has(budget?.source)) return offered;
  const { held } = usageOf(records);
  return {
    ...offered,
    freeCpu: Math.max(0, Math.min(offered.freeCpu, budget.cpu.free, budget.cpu.ceiling - held.cpu)),
    freeMem: Math.min(offered.freeMem, clampMem(budget.mem.free), clampMem(budget.mem.ceiling - held.mem)),
    budgetCpu: Math.min(offered.budgetCpu, budget.cpu.ceiling),
    budgetMem: Math.min(offered.budgetMem ?? Infinity, clampMem(budget.mem.ceiling)),
  };
}

export const budgetEnforced = (cfg) => cfg?.lanePull?.budgetEnforce === true;

export function openBudgetShadow({ readConfig, records, log, now = Date.now, env = process.env, host = detectResourceCapacity, call = requestSocket, heartbeatMs = USAGE_HEARTBEAT_MS, clientOptions = {}, rootOptions = {} }) {
  let capacity;
  const standalone = () => standaloneBudget({ cfg: readConfig(), host: capacity ??= host() });
  const client = budgetClient({ standalone: { get cpu() { return standalone().cpu; }, get mem() { return standalone().mem; } }, env, now, call, ...clientOptions });
  const rootsOf = rootsReader(rootOptions);
  const abort = new AbortController();
  const following = client.follow(abort.signal, (budget) => log(`budget: bosun grants ${JSON.stringify(shadowSamples(budget).figures)}${budget.gates.length ? ` gates ${budget.gates.map((g) => g.name).join(',')}` : ''}`)).catch((err) => log(`budget: ${err.message}`));
  let lastBeatAt = -Infinity;
  let inFlight = null;
  let lastSource = 'standalone';
  let lastError = null;
  const report = (problem) => {
    if (problem && problem !== lastError) log(`budget: ${problem}`);
    lastError = problem;
  };
  const beat = async () => {
    const [socket, module, token, incarnation] = [env[ENV.socket], env[ENV.module], env[ENV.token], Number(env[ENV.incarnation])];
    if (!socket || !module || !token || !Number.isInteger(incarnation)) return;
    try {
      const live = records();
      // A lane left out by the root limit counts as unmanaged until a later beat, which only under-grants.
      const { roots, omitted } = await rootsOf(live);
      const response = await call(socket, { method: 'PUT', path: `/v1/modules/${encodeURIComponent(module)}/usage`, authorization: `Bearer ${token}`, body: { incarnation, ...usageOf(live, { cpu: standalone().cpu.ceiling, mem: standalone().mem.ceiling }), roots } });
      report(response.status !== 204 ? `usage heartbeat refused: ${response.status}` : omitted ? `usage heartbeat declares ${roots.length} of ${roots.length + omitted} lane roots (bosun's limit)` : null);
    } catch (err) {
      report(`usage heartbeat failed: ${err.message}`);
    }
  };
  const shadow = () => {
    try {
      const budget = client.current();
      if (budget.source !== lastSource) log(`budget: now ${budget.source}`);
      lastSource = budget.source;
      return shadowSamples(budget);
    } catch (err) {
      report(`budget unreadable: ${err.message}`);
      return null;
    }
  };
  // PKG-714: under bosun (all three variables set) a missing or expired grant caps claims at the fallback; with no bosun nothing changes.
  const supervised = Boolean(env[ENV.socket] && env[ENV.module] && env[ENV.token]);
  const fallbackOf = (cfg) => {
    const set = cfg.lanePull?.budgetFallback ?? {};
    let alone;
    const halfOf = (figure) => {
      if (alone === undefined) {
        try {
          alone = standaloneBudget({ cfg, host: capacity ??= host() });
        } catch (err) {
          report(`budget unreadable: ${err.message}`);
          alone = null;
        }
      }
      return alone === null ? 0 : alone[figure].ceiling / 2;
    };
    const cpu = set.cpuCores ?? halfOf('cpu');
    const mem = clampMem(set.memoryBytes ?? halfOf('mem'));
    const halved = set.cpuCores === undefined || set.memoryBytes === undefined;
    return { source: 'fallback', cpu: { free: cpu, ceiling: cpu }, mem: { free: mem, ceiling: mem }, gates: [], halved };
  };
  let lastEnforced = false;
  let lastEnforcedSource = null;
  const enforced = (cfg) => {
    const on = budgetEnforced(cfg);
    if (on !== lastEnforced) log(`budget: claims ${on ? 'capped by the bosun grant' : 'no longer capped by bosun'}`);
    lastEnforced = on;
    if (!on) {
      lastEnforcedSource = null;
      return null;
    }
    let budget = null;
    try {
      budget = client.current();
    } catch (err) {
      report(`budget unreadable: ${err.message}`);
    }
    if (!supervised || budget?.source === 'bosun') {
      if (lastEnforcedSource === 'fallback') log('budget: bosun grant is back, claims capped by it again');
      lastEnforcedSource = budget?.source ?? null;
      return budget;
    }
    const { halved, ...fallback } = fallbackOf(cfg);
    if (lastEnforcedSource !== 'fallback') log(`budget: no bosun grant, claims capped at the fallback of ${fallback.cpu.ceiling} cores and ${fallback.mem.ceiling} bytes${halved ? ' (default: half of the standalone budget where lanePull.budgetFallback sets no figure)' : ''}`);
    lastEnforcedSource = 'fallback';
    return fallback;
  };
  // PKG-714: the last offer what it was capped to and the config it was admitted under, so a send can tell that the budget or a limit has since fallen below it.
  let lastOffer = null;
  const limitsOf = (cfg) => {
    const machine = capacity ??= host();
    return [cpuBudgetCores(machine, cfg), effectiveWeightCapacity(cfg, machine.cpuCores), -cfg.memoryReserveBytes];
  };
  const cap = (offered, cfg) => {
    const capped = capByGrant(offered, enforced(cfg), records());
    lastOffer = offered ? { offered, capped, cfg } : null;
    return capped;
  };
  const overtaken = (cfg) => {
    if (!lastOffer) return false;
    const budget = enforced(cfg);
    if (!CAPPING_SOURCES.has(budget?.source)) return false;
    const admitted = limitsOf(lastOffer.cfg);
    if (limitsOf(cfg).some((limit, i) => limit < admitted[i])) return true;
    const now = capByGrant(lastOffer.offered, budget, records());
    return ['freeCpu', 'freeMem', 'budgetCpu', 'budgetMem'].some((figure) => now[figure] < lastOffer.capped[figure]);
  };
  return {
    shadow,
    enforced,
    cap,
    overtaken,
    heartbeat() {
      if (inFlight || now() - lastBeatAt < heartbeatMs) return inFlight ?? Promise.resolve();
      lastBeatAt = now();
      inFlight = beat().finally(() => { inFlight = null; });
      return inFlight;
    },
    async close() {
      abort.abort();
      await following;
      await inFlight;
    },
  };
}
