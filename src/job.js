import { loadGlobalConfigOrError } from './config.js';
import { JobUsageError, PACKAGE_FILE, checkoutRoot, loadJob } from './job-packages.js';

/** PKG-713: `lane job check` and `lane job plan`. Both read the checkout and print; neither submits anything nor reaches the queue. */
export const JOB_SUBCOMMANDS = ['check', 'plan'];
export const JOB_USAGE_EXIT = 64;
const USAGE = 'lane job check|plan --job <name> [--json]';

const GIB = 1024 ** 3;
const MIB = 1024 ** 2;
export const formatBytes = (bytes) => (bytes % GIB === 0 ? `${bytes / GIB} GiB` : bytes % MIB === 0 ? `${bytes / MIB} MiB` : `${bytes} B`);

const SAFE_ARG = /^[A-Za-z0-9_@%+=:,./-]+$/;
/** One argv as a POSIX shell line, quoting only what needs it. */
export const shellLine = (argv) => argv.map((arg) => (SAFE_ARG.test(arg) ? arg : `'${arg.replaceAll("'", "'\\''")}'`)).join(' ');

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
  for (const pkg of plan.packages) {
    lines.push('', `package ${pkg.name}: ${pkg.files.length} ${pkg.files.length === 1 ? 'file' : 'files'}, limit ${pkg.limitMinutes} min`);
    for (const file of pkg.files) lines.push(`  ${file}`);
    lines.push(`  command: ${shellLine(pkg.command)}`);
  }
  return `${lines.join('\n')}\n`;
}

export function jobCommand(sub, args, { cwd = process.cwd(), out = process.stdout, err = process.stderr, globalCfg } = {}) {
  if (!JOB_SUBCOMMANDS.includes(sub)) {
    err.write(`lane job: ${sub === undefined ? 'missing subcommand' : `unknown subcommand "${sub}"`}; use check or plan\nusage: ${USAGE}\n`);
    return { exitCode: JOB_USAGE_EXIT };
  }
  const opts = parseArgs(args);
  if (opts.error) {
    err.write(`lane job ${sub}: ${opts.error}\nusage: ${USAGE}\n`);
    return { exitCode: JOB_USAGE_EXIT };
  }
  let result;
  try {
    const cfg = globalCfg ?? loadGlobalConfigOrError().config;
    result = loadJob({ root: checkoutRoot(cwd), job: opts.job, globalCfg: cfg });
  } catch (e) {
    if (!(e instanceof JobUsageError)) throw e;
    err.write(`lane job ${sub}: ${e.message}\n`);
    return { exitCode: JOB_USAGE_EXIT };
  }
  const ok = result.problems.length === 0;
  if (opts.json) {
    out.write(`${JSON.stringify(ok ? { ok, ...(sub === 'plan' ? result : { job: result.job, group: result.group }) } : { ok, job: opts.job, problems: result.problems })}\n`);
  } else if (!ok) {
    for (const problem of result.problems) err.write(`lane job ${sub}: ${problem}\n`);
  } else if (sub === 'plan') {
    out.write(planText(result));
  } else {
    out.write(`lane job check: ${opts.job}: ${result.packages.length} packages cover ${PACKAGE_FILE}'s inventory\n`);
  }
  return { exitCode: ok ? 0 : 1 };
}
