import { loadGlobalConfigOrError } from './config.js';
import { JobUsageError, PACKAGE_FILE, PARTS_NOTE, checkoutRoot, loadJob } from './job-packages.js';
import { UNKNOWN_EXIT, jobExit, openJob, queueLookup, readAttempts, verdictOf } from './job-state.js';
import { childSubmitter, cleanCheck, laneLimitMs, runJob } from './job-run.js';
import { pullServices } from './pull-services.js';

/**
 * PKG-713: `lane job check` and `lane job plan` read the checkout and print; neither reaches the queue. PKG-717: `lane job status`
 * also reads the queue, and only reads it: it says which packages passed on this commit and submits nothing. PKG-718: `lane job run`
 * submits what did not pass and follows it (src/job-run.js).
 */
export const JOB_SUBCOMMANDS = ['check', 'plan', 'status', 'run'];
export const JOB_USAGE_EXIT = 64;
const USAGE = 'lane job check|plan|status --job <name> [--json] | lane job run --job <name>';

const GIB = 1024 ** 3;
const MIB = 1024 ** 2;
export const formatBytes = (bytes) => (bytes % GIB === 0 ? `${bytes / GIB} GiB` : bytes % MIB === 0 ? `${bytes / MIB} MiB` : `${bytes} B`);

const SAFE_ARG = /^[A-Za-z0-9_@%+=:,./-]+$/;
/** One argv as a POSIX shell line, quoting only what needs it. */
export const shellLine = (argv) => argv.map((arg) => (SAFE_ARG.test(arg) ? arg : `'${arg.replaceAll("'", "'\\''")}'`)).join(' ');

/** A duration as `1h 2m`, `3m 4s` or `5s`. */
export function formatDuration(ms) {
  const s = Math.max(0, Math.round(ms / 1000));
  if (s >= 3600) return `${Math.floor(s / 3600)}h ${Math.floor((s % 3600) / 60)}m`;
  if (s >= 60) return `${Math.floor(s / 60)}m ${s % 60}s`;
  return `${s}s`;
}

function parseArgs(args) {
  const opts = { json: false };
  for (let i = 0; i < args.length; i += 1) {
    if (args[i] === '--json') opts.json = true;
    else if (args[i] === '--job' && args[i + 1] !== undefined) opts.job = args[(i += 1)];
    else return { error: `unknown argument "${args[i]}"` };
  }
  return opts.job === undefined ? { error: '--job <name> is required' } : opts;
}

function planText(plan) {
  const { lane } = plan;
  const lines = [
    `job ${plan.job} (group ${plan.group}): lane ${lane.name}, smallest grant ${lane.smallestGrantCores} cores, memory ${formatBytes(lane.memoryBytes)}, ${lane.perMachine} ${lane.perMachine === 1 ? 'test' : 'tests'} per machine at a time`,
  ];
  if (plan.parts !== undefined) lines.push(PARTS_NOTE);
  for (const pkg of plan.packages) {
    const count = plan.parts !== undefined ? '' : `${pkg.files.length} ${pkg.files.length === 1 ? 'file' : 'files'}, `;
    lines.push('', `package ${pkg.name}: ${count}limit ${pkg.limitMinutes} min`);
    for (const file of pkg.files) lines.push(`  ${file}`);
    lines.push(`  command: ${shellLine(pkg.command)}`);
  }
  return `${lines.join('\n')}\n`;
}

const millis = (value) => (value == null ? NaN : Date.parse(value));
const span = (from, to) => (Number.isFinite(millis(from)) && Number.isFinite(millis(to)) ? millis(to) - millis(from) : null);

/** One package's report: its highest attempt decides, the earlier ones are listed so a pass on a second attempt shows. */
export function packageReport({ name, attempts }, opened) {
  if (attempts.length === 0) return { name, verdict: 'not started', earlier: [] };
  const judged = attempts.map(({ attempt, row }) => ({ attempt, row, ...verdictOf(row, opened) }));
  const last = judged[judged.length - 1];
  return {
    name,
    verdict: last.verdict,
    attempt: last.attempt,
    ticketId: last.row.id ?? null,
    host: last.row.host ?? null,
    waitMs: span(last.row.created_at, last.row.started_at),
    runMs: span(last.row.started_at, last.row.finished_at),
    ...(last.reason ? { reason: last.reason } : {}),
    earlier: judged.slice(0, -1).map(({ attempt, verdict, reason }) => ({ attempt, verdict, ...(reason ? { reason } : {}) })),
  };
}

export function statusLine(pkg) {
  if (pkg.verdict === 'not started') return `${pkg.name}: not started`;
  const parts = [`${pkg.name}: ${pkg.verdict}`, `attempt ${pkg.attempt}`, `ticket ${pkg.ticketId ?? '-'}`, `host ${pkg.host ?? '-'}`];
  parts.push(`waited ${pkg.waitMs === null ? '-' : formatDuration(pkg.waitMs)}`, `ran ${pkg.runMs === null ? '-' : formatDuration(pkg.runMs)}`);
  if (pkg.reason) parts.push(pkg.reason);
  if (pkg.earlier.length > 0) parts.push(`earlier: ${pkg.earlier.map((e) => `${e.attempt} ${e.verdict}`).join(', ')}`);
  return parts.join(', ');
}

async function statusCommand(opts, { root, cfg, out, err, servicesFor }) {
  const opened = openJob({ root, job: opts.job, globalCfg: cfg });
  if (opened.problems.length > 0) {
    if (opts.json) out.write(`${JSON.stringify({ ok: false, job: opts.job, problems: opened.problems })}\n`);
    else for (const problem of opened.problems) err.write(`lane job status: ${problem}\n`);
    return { exitCode: opened.exitCode };
  }
  const lookup = queueLookup(cfg, servicesFor ? { servicesFor } : {});
  let read;
  try {
    read = await readAttempts({ lookup, opened });
  } catch (e) {
    // a failed lookup is not an absent ticket: nothing is said about any package
    const message = `the queue cannot answer (${e.message}); no package's state is known`;
    if (opts.json) out.write(`${JSON.stringify({ ok: false, job: opts.job, tree: opened.tree, error: message })}\n`);
    else err.write(`lane job status: ${message}\n`);
    return { exitCode: UNKNOWN_EXIT };
  }
  const packages = read.map((entry) => packageReport(entry, opened));
  const exitCode = jobExit(packages.map((pkg) => pkg.verdict));
  if (opts.json) {
    out.write(`${JSON.stringify({ ok: true, job: opened.job.job, group: opened.job.group, tree: opened.tree, ...(opened.job.parts !== undefined ? { parts: opened.job.parts } : {}), exitCode, packages })}\n`);
  } else {
    out.write(`job ${opened.job.job} (group ${opened.job.group}) at tree ${opened.tree}\n${packages.map(statusLine).join('\n')}\n`);
  }
  return { exitCode };
}

const abortableSleep = (signal) => (ms) => new Promise((resolve) => {
  const timer = setTimeout(done, ms);
  function done() {
    clearTimeout(timer);
    signal.removeEventListener('abort', done);
    resolve();
  }
  signal.addEventListener('abort', done, { once: true });
});

/** `lane job run`: the real queue, the real child `lane`, and Ctrl-C that ends this command only. `submit`, `sleep` and `now` can be passed in, for the tests. */
async function runCommand(opts, { root, cfg, out, err, servicesFor = pullServices, submit, sleep, now }) {
  const opened = openJob({ root, job: opts.job, globalCfg: cfg });
  if (opened.problems.length > 0) {
    for (const problem of opened.problems) err.write(`lane job run: ${problem}\n`);
    return { exitCode: opened.exitCode };
  }
  let services;
  const once = (c, r) => (services ??= servicesFor(c, r));
  const getById = async (id) => {
    const { available, reason, queue } = once(cfg, undefined);
    if (!available) throw new Error(`pull dispatch is not available here: ${reason}`);
    return (await queue.get(id)) ?? null;
  };
  const controller = new AbortController();
  const onInterrupt = () => controller.abort();
  process.on('SIGINT', onInterrupt);
  try {
    return await runJob({
      opened,
      lookup: queueLookup(cfg, { servicesFor: once }),
      getById,
      submit: submit ?? childSubmitter({ root }),
      isClean: cleanCheck(root, opened),
      sleep: sleep ?? abortableSleep(controller.signal),
      ...(now ? { now } : {}),
      out,
      err,
      laneLimitMs: laneLimitMs({ opened, globalCfg: cfg, root }),
      signal: controller.signal,
    });
  } finally {
    process.off('SIGINT', onInterrupt);
  }
}

export async function jobCommand(sub, args, { cwd = process.cwd(), out = process.stdout, err = process.stderr, globalCfg, servicesFor, submit, sleep, now } = {}) {
  if (!JOB_SUBCOMMANDS.includes(sub)) {
    err.write(`lane job: ${sub === undefined ? 'missing subcommand' : `unknown subcommand "${sub}"`}; use check, plan, status or run\nusage: ${USAGE}\n`);
    return { exitCode: JOB_USAGE_EXIT };
  }
  const opts = parseArgs(args);
  if (!opts.error && sub === 'run' && opts.json) opts.error = '--json is not supported by run';
  if (opts.error) {
    err.write(`lane job ${sub}: ${opts.error}\nusage: ${USAGE}\n`);
    return { exitCode: JOB_USAGE_EXIT };
  }
  let result;
  try {
    const cfg = globalCfg ?? loadGlobalConfigOrError().config;
    const root = checkoutRoot(cwd);
    if (sub === 'status') return await statusCommand(opts, { root, cfg, out, err, servicesFor });
    if (sub === 'run') return await runCommand(opts, { root, cfg, out, err, ...(servicesFor ? { servicesFor } : {}), submit, sleep, now });
    result = loadJob({ root, job: opts.job, globalCfg: cfg });
  } catch (e) {
    if (!(e instanceof JobUsageError)) throw e;
    err.write(`lane job ${sub}: ${e.message}\n`);
    return { exitCode: JOB_USAGE_EXIT };
  }
  const ok = result.problems.length === 0;
  const parts = ok && result.parts !== undefined ? { parts: result.parts } : {};
  if (opts.json) {
    out.write(`${JSON.stringify(ok ? { ok, ...(sub === 'plan' ? result : { job: result.job, group: result.group, ...parts }) } : { ok, job: opts.job, problems: result.problems })}\n`);
  } else if (!ok) {
    for (const problem of result.problems) err.write(`lane job ${sub}: ${problem}\n`);
  } else if (sub === 'plan') {
    out.write(planText(result));
  } else if (result.parts !== undefined) {
    out.write(`lane job check: ${opts.job}: ${result.parts} parts; ${PARTS_NOTE}\n`);
  } else {
    out.write(`lane job check: ${opts.job}: ${result.packages.length} packages cover ${PACKAGE_FILE}'s inventory\n`);
  }
  return { exitCode: ok ? 0 : 1 };
}
