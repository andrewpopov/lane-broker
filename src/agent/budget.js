import { budgetClient, ENV, PS_TIMEOUT_MS, requestSocket, usageRootReader } from '@andrewpopov/bosun/module';
import { clampMem } from './claims.js';
import { isPidAlive, processStartTimes } from '../process-liveness.js';
import { cpuBudgetCores, detectResourceCapacity } from '../resources.js';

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

/**
 * M6b: an enforced bosun grant caps what a claim offers. Bosun's `free` trails the last usage heartbeat, so each figure is also capped at the ceiling
 * less what this agent's live claims hold now, or a burst of claims would spend one grant several times. A standalone budget (no bosun, or an expired
 * grant) leaves the claim as admission computed it; `cap` applies the fallback then (PKG-722, also with no bosun).
 * PKG-697: `freeCpu` has every live claim off it, an unleased sim too, so `claimCapacity` gets this host's own figure and the grant's limit apart.
 * PKG-716: `drainedMem` is capped at what bosun would grant once the claims end, and at its ceiling.
 * PKG-723: a `fallback` budget (under bosun, the grant missing or expired) caps alike. Its processor figures are rounded down to a quarter as the
 * last step, after the held claims are off, so the queue's Postgres `real` holds them exactly. A bosun grant is never rounded.
 */
export function capByGrant(offered, budget, records = []) {
  if (!offered || !CAPPING_SOURCES.has(budget?.source)) return offered;
  const { held } = usageOf(records);
  const rounded = budget.source === 'fallback' ? toQuarter : (x) => x;
  return {
    ...offered,
    freeCpu: rounded(Math.max(0, Math.min(offered.freeCpu, budget.cpu.free, budget.cpu.ceiling - held.cpu))),
    freeMem: Math.min(offered.freeMem, clampMem(budget.mem.free), clampMem(budget.mem.ceiling - held.mem)),
    budgetCpu: rounded(Math.min(offered.budgetCpu, budget.cpu.ceiling)),
    budgetMem: Math.min(offered.budgetMem ?? Infinity, clampMem(budget.mem.ceiling)),
    localFreeCpu: offered.freeCpu,
    grantCapacityCpu: Math.max(0, budget.cpu.free + held.cpu),
    // PKG-716: what this host could admit once its claims end is no more than bosun grants then; `held` is declared, as bosun's figures are
    ...(Number.isFinite(offered.drainedMem) ? { drainedMem: Math.min(offered.drainedMem, clampMem(budget.mem.free + held.mem), clampMem(budget.mem.ceiling)) } : {}),
  };
}

const CAPPING_SOURCES = new Set(['bosun', 'fallback']);
const toQuarter = (x) => Math.floor(x * 4) / 4;
const CAPPED_FIGURES = ['freeCpu', 'freeMem', 'budgetCpu', 'budgetMem', 'drainedMem'];

/**
 * PKG-723: the limit of an enforced runner without a live bosun grant: `lanePull.budgetFallback`, a figure not configured half the standalone one.
 * PKG-722: a configured `cpuCores` counts only below the standalone processors, so the fallback is never the whole machine; else it is half.
 */
export function fallbackBudget(cfg, standalone) {
  const configured = cfg?.lanePull?.budgetFallback ?? {};
  const machine = standalone().cpu.ceiling;
  const cpu = configured.cpuCores < machine ? configured.cpuCores : machine / 2;
  const mem = configured.memoryBytes ?? clampMem(standalone().mem.ceiling / 2);
  return { source: 'fallback', cpu: { free: cpu, ceiling: cpu }, mem: { free: mem, ceiling: mem }, gates: [] };
}

const halvedOf = (cfg, budget) => cfg?.lanePull?.budgetFallback?.cpuCores !== budget.cpu.ceiling || cfg?.lanePull?.budgetFallback?.memoryBytes === undefined;

export const budgetEnforced = (cfg) => cfg?.lanePull?.budgetEnforce === true;

const endOf = (value) => {
  const ms = typeof value === 'string' ? Date.parse(value) : value;
  return typeof ms === 'number' && Number.isFinite(ms) ? ms : null;
};

export function openBudgetShadow({ readConfig, records, log, now = Date.now, env = process.env, host = detectResourceCapacity, call = requestSocket, heartbeatMs = USAGE_HEARTBEAT_MS, clientOptions = {}, rootOptions = {} }) {
  // The agent's own capacity, read once. PKG-722: `measured` is the supervisors' capacity the last offer was measured at; only an enforced
  // config uses it, so with enforcement off the demand and the shadow figures stay on the agent's own capacity.
  let capacity;
  let measured = null;
  const hostOf = (cfg) => (budgetEnforced(cfg) && measured) || (capacity ??= host());
  // While `enforced(cfg)` asks bosun, the standalone getters use that cfg: with `capacity` cached, a measure never reads the disk.
  let measuring = null;
  const standalone = () => {
    const cfg = measuring ?? readConfig();
    return standaloneBudget({ cfg, host: hostOf(cfg) });
  };
  // PKG-601: bosun's `current()` carries no end, the answer to its request does; the last one a 200 answer named is kept.
  let grantEnd = null;
  const keepingEnd = async (socket, options) => {
    const response = await call(socket, options);
    const end = response?.status === 200 ? endOf(response.body?.expiresAt) : null;
    if (end !== null) grantEnd = end;
    return response;
  };
  const client = budgetClient({ standalone: { get cpu() { return standalone().cpu; }, get mem() { return standalone().mem; } }, env, now, call: keepingEnd, ...clientOptions });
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
  const underBosun = () => Boolean(env[ENV.socket] && env[ENV.module] && env[ENV.token]);
  const current = (cfg) => {
    measuring = cfg;
    try {
      return client.current();
    } finally {
      measuring = null;
    }
  };
  let lastEnforced = false;
  let lastFallback = false;
  const fallback = (cfg) => {
    const budget = fallbackBudget(cfg, () => standaloneBudget({ cfg, host: hostOf(cfg) }));
    if (!lastFallback) log(`budget: no bosun grant, claims capped by the fallback: ${budget.cpu.ceiling} cpu, ${budget.mem.ceiling} bytes${halvedOf(cfg, budget) ? ' (default: half)' : ''}`);
    lastFallback = true;
    return budget;
  };
  const enforced = (cfg) => {
    const on = budgetEnforced(cfg);
    if (on !== lastEnforced) log(`budget: claims ${on ? 'capped by the bosun grant' : 'no longer capped by bosun'}`);
    lastEnforced = on;
    if (!on) {
      lastFallback = false;
      return null;
    }
    try {
      // PKG-722: with no bosun, as with no grant, the fallback bounds the claim
      let budget = null;
      if (underBosun()) {
        try {
          budget = current(cfg);
        } catch (err) {
          report(`budget unreadable: ${err.message}`);
        }
      }
      if (budget?.source !== 'bosun') return fallback(cfg);
      if (lastFallback) log('budget: claims no longer capped by the fallback');
      lastFallback = false;
      return budget;
    } catch (err) {
      report(`budget unreadable: ${err.message}`);
      return null;
    }
  };
  // PKG-723: the last offer `cap` measured, kept so that `overtaken` can tell at a send whether anything it was measured under has changed.
  let last = null;
  const lower = () => {
    const budget = enforced(last.cfg);
    if (!budget) return true;
    const again = capByGrant(last.offered, budget, records());
    return CAPPED_FIGURES.some((figure) => (again[figure] ?? Infinity) < (last.capped[figure] ?? Infinity));
  };
  return {
    shadow,
    enforced,
    /** PKG-601: when the bosun grant in force ends unless renewed, in ms; null without one or once that end has passed. */
    grantExpiresAt() {
      try {
        return grantEnd !== null && grantEnd > now() && client.current().source === 'bosun' ? grantEnd : null;
      } catch {
        return null;
      }
    },
    /**
     * `offered` capped by the budget in force under `cfg`, the broker config it was measured under. Kept for `overtaken`, with or without bosun,
     * so an offer measured with enforcement off cannot be sent once it is on. PKG-722: `measuredHost`, the capacity the offer was measured at,
     * is what an enforced demand and fallback follow. An enforced offer with no budget to be had offers no processors and is kept as not measured.
     */
    cap(offered, cfg, measuredHost) {
      last = null;
      if (!offered) return offered;
      if (measuredHost) measured = measuredHost;
      const on = budgetEnforced(cfg);
      const kept = { offered, cfg, config: JSON.stringify(cfg), on };
      const nothing = () => {
        const capped = { ...offered, freeCpu: 0, grantCapacityCpu: 0 };
        last = { ...kept, capped, measured: false };
        return capped;
      };
      if (on) {
        try {
          hostOf(cfg);
        } catch (err) {
          report(`budget unreadable: ${err.message}`);
          return nothing();
        }
      }
      const budget = enforced(cfg);
      if (on && !budget) return nothing();
      const capped = capByGrant(offered, budget, records());
      last = { ...kept, capped, measured: true };
      return capped;
    },
    /**
     * True when the last offer may no longer stand, so its send must only return a claim its request already committed. The budget is read
     * before the config (an overlay can end while it is read) and again after it (a grant can end during the disk read). A throw answers true.
     */
    overtaken(readConfigNow) {
      if (!last) return false;
      if (!last.measured) return true;
      try {
        if (last.on && lower()) return true;
        const cfg = readConfigNow();
        if (!last.on && !budgetEnforced(cfg)) return false;
        if (JSON.stringify(cfg) !== last.config) return true;
        return last.on && lower();
      } catch (err) {
        report(`budget unreadable: ${err.message}`);
        return true;
      }
    },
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
