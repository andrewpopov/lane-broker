import { CONFIG_OVERLAY_DIR, isSocketQueueUrl, loadEffectiveGlobalConfig } from './config.js';
import { cpuBudgetCores, detectResourceCapacity, effectiveWeightCapacity } from './resources.js';
import { createQueueClient, QUEUE_PROBE } from './queue-client.js';
import { readJsonSafe } from './state.js';
import { clampMem } from './agent/claims.js';
import { agentPaths, readClaimHold, readOwner } from './agent/store.js';

/** PKG-601: a status whose last tick is older than this is marked stale. */
export const STALE_MS = 60_000;

const msOf = (t) => (typeof t === 'number' ? t : typeof t === 'string' ? Date.parse(t) : Number.NaN);
const when = (t) => (Number.isFinite(msOf(t)) ? new Date(msOf(t)).toISOString() : null);

const reasonOf = (file) => (typeof file === 'string' && file.startsWith(`${CONFIG_OVERLAY_DIR}/`) ? 'overlay' : 'config');

/** A config key's figure: the file that set it (`config.json`, `config.d/<name>` or `default`) and that file's end, or none. */
const fromConfig = (effective, key) => {
  const file = effective.sources?.[key] ?? 'default';
  return { reason: reasonOf(file), key, file, endsAt: when(effective.expires?.[file]) };
};

const FROM_HOST = { reason: 'host', key: null, file: null, endsAt: null };

/**
 * PKG-601, pure: this machine's limit, what set it and what blocks the next claim. `offered` undefined means the tick measured nothing (a block
 * held, load paced it, or no round ran): no resource is named a block then. `offered: null` is the `no-headroom` block `claimOnce` uses.
 * A grant or fallback with a smaller ceiling wins and its source is the reason.
 */
export function limitReport({ effective, host, grant = null, offered, registered = {}, drains = [] }) {
  const config = effective.config;
  const hostCores = host.hostCpuCores ?? host.cpuCores;
  // In this order a tie names the first. With `budgetEnforce`, `cpuBudgetCores` is the machine's own cap alone.
  const candidates = config.lanePull?.budgetEnforce === true ? [['host', host.cpuCores]] : [
    ['host', host.cpuCores],
    ['cpuReserveCores', hostCores - (config.cpuReserveCores ?? 0)],
    ['cpuAdmissionPercent', (config.cpuAdmissionPercent / 100) * hostCores],
  ];
  const [smallest] = candidates.reduce((best, next) => (next[1] < best[1] ? next : best));
  let cpu = { cores: cpuBudgetCores(host, config), ...(smallest === 'host' ? FROM_HOST : fromConfig(effective, smallest)) };
  let memory = { bytes: clampMem(host.memoryBytes - config.memoryReserveBytes), ...fromConfig(effective, 'memoryReserveBytes') };
  if (grant && grant.source !== 'standalone') {
    const byBudget = (key, ceiling) => {
      const fallback = grant.source === 'fallback';
      const configured = fallback && config.lanePull?.budgetFallback?.[key] === ceiling;
      const file = effective.sources?.lanePull ?? 'default';
      return {
        reason: grant.source, key: configured ? `lanePull.budgetFallback.${key}` : null, file: configured ? file : null,
        endsAt: configured ? when(effective.expires?.[file]) : fallback ? null : when(grant.expiresAt),
      };
    };
    if (Number.isFinite(grant.cpu?.ceiling) && grant.cpu.ceiling < cpu.cores) cpu = { cores: grant.cpu.ceiling, ...byBudget('cpuCores', grant.cpu.ceiling) };
    if (Number.isFinite(grant.mem?.ceiling) && clampMem(grant.mem.ceiling) < memory.bytes) memory = { bytes: clampMem(grant.mem.ceiling), ...byBudget('memoryBytes', grant.mem.ceiling) };
  }
  const measured = offered !== undefined;
  const weightCounts = registered?.claim_weight === true && registered?.head_reserve === true;
  const blocks = [];
  let free = null;
  if (measured && offered === null) blocks.push('no-headroom');
  else if (measured) {
    free = { cpu: offered.freeCpu, memory: offered.freeMem, ...(weightCounts && Number.isFinite(offered.freeWeight) ? { weight: offered.freeWeight } : {}) };
    if (!(offered.freeCpu > 0)) blocks.push('no-free-cpu');
    if (!(offered.freeMem > 0)) blocks.push('no-free-memory');
    if (weightCounts && Number.isFinite(offered.freeWeight) && !(offered.freeWeight > 0)) blocks.push('no-free-weight');
  }
  return {
    cpu, memory, measured, free, blocks, capacity: effectiveWeightCapacity(config, host),
    drains: drains.map(({ owner, reason, expiresAt }) => ({ owner, reason, expiresAt: when(expiresAt) })),
    expired: (effective.expired ?? []).map(({ source, expiresAt }) => ({ source, expiresAt: when(expiresAt) })),
    warnings: effective.warnings ?? [],
  };
}

/** The live owner's own status only: a status.json a previous agent left (another pid) is not this agent's report. */
export function readCurrentStatus(remoteRoot) {
  const { owner, live } = readOwner(remoteRoot);
  if (!live) return { state: 'no-owner' };
  const status = readJsonSafe(agentPaths(remoteRoot).status);
  return { state: 'running', pid: owner.pid, status: status && status.pid === owner.pid ? status : null };
}

async function queueBlock(config, host, createClient) {
  const { laneQueueUrl: url, lanePull: { passwordFile, caFile } = {} } = config ?? {};
  if (!host || url === undefined || (!isSocketQueueUrl(url) && (passwordFile === undefined || caFile === undefined))) return { checked: false };
  try {
    const drains = await createClient({ url, passwordFile, caFile }).runnerDrains({ ...QUEUE_PROBE, attempts: 2 });
    const row = drains.find((d) => d.host === host && d.draining);
    return row ? { checked: true, blocked: true, by: row.by ?? null, reason: row.reason ?? null, until: row.drain_until === 'infinity' ? 'lifted' : when(row.drain_until) } : { checked: true, blocked: false };
  } catch (err) {
    return { checked: false, error: err.message.replace(/\s+/g, ' ') };
  }
}

/** Everything `lane runner why` shows, read from this machine's agent directory, its broker config and, when configured, the queue. */
export async function whyReport({ remoteRoot, now = Date.now(), loadEffective, host, createClient }) {
  const agent = readCurrentStatus(remoteRoot);
  let effective = null;
  let configError = null;
  try {
    effective = loadEffective();
  } catch (err) {
    configError = err.message;
  }
  const report = { agent: agent.state, at: when(now), ...(configError ? { configError } : {}) };
  if (agent.state === 'no-owner') {
    let limit = null;
    try {
      limit = effective && limitReport({ effective, host: host() });
    } catch (err) {
      report.configError = err.message;
    }
    return { ...report, limit, queue: { checked: false } };
  }
  report.pid = agent.pid;
  const status = agent.status;
  report.published = status !== null;
  if (!status) return { ...report, blocksKnown: false, blocks: [], queue: await queueBlock(effective?.config, null, createClient) };
  // The tick's own time: a LISTEN failure rewrites status.json with a fresh `at` but the last tick's figures.
  const tickAt = Number.isFinite(status.tickAt) ? status.tickAt : null;
  const stale = now - (tickAt ?? msOf(status.at)) > STALE_MS;
  const restartRequired = tickAt === null && Number.isFinite(msOf(status.at)) && !stale;
  const pacing = Number.isFinite(status.pacing?.until) && status.pacing.until > now ? { reason: status.pacing.reason, until: when(status.pacing.until) } : null;
  const claims = typeof status.claims === 'string' ? status.claims : null;
  const held = claims === 'running' ? readClaimHold(remoteRoot, now) : null;
  const hold = held && Number.isFinite(status.startedAt) && held.since >= status.startedAt ? { ticket: held.id, since: when(held.since), seenAt: when(held.seenAt) } : null;
  const limit = status.limit ?? null;
  const blocksKnown = limit !== null && tickAt !== null && !stale && claims !== null;
  const blocks = [];
  if (blocksKnown) {
    if (claims !== 'running') blocks.push(`claims-${claims.replace(/:\s*/, ': ')}`);
    blocks.push(...(limit.blocks ?? []));
    if (pacing) blocks.push('load-pacing');
    if (hold) blocks.push('queue-reservation');
  }
  return {
    ...report,
    host: status.host ?? null,
    tickAt: when(tickAt),
    ageSeconds: tickAt === null ? null : Math.round((now - tickAt) / 1000),
    stale,
    restartRequired,
    claims,
    limit,
    pacing,
    hold,
    blocksKnown,
    blocks,
    queue: await queueBlock(effective?.config, status.host, createClient),
  };
}

const GIB = 1024 ** 3;
const setBy = (figure) => {
  if (figure.reason === 'host') return 'set by host (the machine\'s own CPU cap, no file)';
  const end = figure.endsAt ? `, ends ${figure.endsAt}` : ', no end';
  if (figure.reason === 'fallback') return `set by the fallback (no grant)${figure.key ? `, ${figure.key} in ${figure.file}` : ''}${end}`;
  return figure.key ? `set by ${figure.key} in ${figure.file}${end}` : `set by the grant (${figure.reason})${end}`;
};

function limitLines(limit) {
  if (!limit) return ['limit: not published'];
  const lines = [
    `cpu limit: ${limit.cpu.cores} cores, ${setBy(limit.cpu)}`,
    `memory limit: ${(limit.memory.bytes / GIB).toFixed(2)} GiB, ${setBy(limit.memory)}`,
  ];
  if (!limit.measured) lines.push('free CPU, memory and weight: not measured in the last tick');
  else if (limit.free) lines.push(`free: cpu ${limit.free.cpu}, memory ${(limit.free.memory / GIB).toFixed(2)} GiB${limit.free.weight === undefined ? '' : `, weight ${limit.free.weight}`}`);
  for (const drain of limit.drains ?? []) lines.push(`drain: ${drain.owner} (${drain.reason}) ${drain.expiresAt ? `until ${drain.expiresAt}` : 'until lifted'}`);
  for (const gone of limit.expired ?? []) lines.push(`ended overlay: ${gone.source} at ${gone.expiresAt}`);
  for (const warning of limit.warnings ?? []) lines.push(`config warning: ${warning}`);
  return lines;
}

function queueLine(queue, host) {
  if (!queue.checked) return `queue blocks: not checked${queue.error ? ` (${queue.error})` : ''}`;
  if (!queue.blocked) return `queue blocks: none for ${host}`;
  return `queue blocks: ${host} blocked by ${queue.by ?? 'unknown'} ${queue.until === 'lifted' ? 'until lifted' : `until ${queue.until ?? 'unknown'}`} why: ${queue.reason ?? 'not recorded'}`;
}

/** The text form of `whyReport`. */
export function renderWhy(report) {
  const lines = [];
  if (report.configError) lines.push(`broker config: ${report.configError}`);
  if (report.agent === 'no-owner') {
    lines.push('no agent is running here', ...(report.limit ? ['configured:', ...limitLines(report.limit).map((l) => `  ${l}`)] : []), queueLine(report.queue));
    return lines;
  }
  if (!report.published) {
    lines.push(`agent: running (pid ${report.pid}), no status of its own yet`, 'blocks: unknown', queueLine(report.queue));
    return lines;
  }
  lines.push(`agent: running (pid ${report.pid}) on ${report.host ?? 'unknown host'}`);
  lines.push(report.tickAt ? `last tick: ${report.tickAt} (${report.ageSeconds} s ago)${report.stale ? ' STALE' : ''}` : `last tick: none published${report.stale ? ' STALE' : ''}`);
  if (report.restartRequired) lines.push('the agent is older than this report and needs a restart');
  lines.push(`claims: ${report.claims ?? 'unknown'}`);
  lines.push(...limitLines(report.limit));
  if (report.pacing) lines.push(`pacing: ${report.pacing.reason} until ${report.pacing.until}`);
  if (report.hold) lines.push(`queue reservation: free cores kept for ticket ${report.hold.ticket} since ${report.hold.since}`);
  lines.push(`blocks: ${!report.blocksKnown ? 'unknown' : report.blocks.join(', ') || 'none'}`);
  lines.push(queueLine(report.queue, report.host));
  return lines;
}

/** `lane runner why [--json]`: always exit 0; what could not be read is said so. */
export async function runnerWhyCommand({ json = false, remoteRoot, now = Date.now(), loadEffective = () => loadEffectiveGlobalConfig({ readOnly: true }), host = () => detectResourceCapacity(), createClient = createQueueClient, write = (text) => process.stdout.write(text) } = {}) {
  const report = await whyReport({ remoteRoot, now, loadEffective, host, createClient });
  write(json ? `${JSON.stringify(report, null, 2)}\n` : `${renderWhy(report).join('\n')}\n`);
  return { exitCode: 0, report };
}
