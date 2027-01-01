#!/usr/bin/env node
// First import on purpose (ESM hoists imports): BRAIN-577, see src/node-exit-safe.js.
import '../src/node-exit-safe-boot.js';
import { runCommand } from '../src/run.js';
import { runTagFromFlag } from '../src/run-tags.js';
import { statusCommand } from '../src/status.js';
import { suggestCommand } from '../src/suggest.js';
import { estimatesCommand } from '../src/estimates-history.js';
import { cancelCommand } from '../src/cancel.js';
import { priorityCommand } from '../src/retier.js';
import { waitAndExit } from '../src/wait.js';
import { pauseCommand, resumeCommand, drainCommand, drainShutdownCommand, undrainCommand } from '../src/pause.js';
import { migrateSchedulerCommand } from '../src/migrate.js';
import { parseByteSize } from '../src/resources.js';
import { runWithMemoryRetry } from '../src/memory-kill.js';
import { MIN_CPU_GRANT_CORES } from '../src/cpu-limit.js';
import { isTicketId, canonicalTicketId, stateHome, executionIdOf, HUMAN_DRAIN_OWNER, DRAIN_OWNER_RE, paths, readJsonSafe, sanitizeDrainReason } from '../src/state.js';
import { machineLengthProblem, machinePauseSettings, notCheckedLine, parseLength } from '../src/hold-settings.js';
import { writeBrokerLog } from '../src/admission.js';
import { leaseCheckCommand } from '../src/lease.js';
import { resultCommand } from '../src/result.js';
import { parseTransferFlag } from '../src/remote-gzip.js';
import { parseTransferCacheFlag } from '../src/remote-blobs.js';
import {
  remoteExecCommand,
  remoteHaveCommand,
  remoteProbeCommand,
  remoteResultCommand,
  remoteCancelCommand,
  remoteWithdrawCommand,
  remoteArtifactsCommand,
  remoteArtifactsReleaseCommand,
  defaultRemoteRoot,
} from '../src/remote-runner.js';
import { parseReadinessArgs } from '../src/runner-readiness.js';
import { gcCommand } from '../src/gc.js';
import { loadGlobalConfig } from '../src/config.js';
import { runnerWatchCommand, runnerStatusCommand, runnerMarkCommand } from '../src/runner-watch.js';
import { runnerBlockCommand } from '../src/runner-block.js';
import { runnerWhyCommand } from '../src/runner-why.js';
import { moveTicketCommand } from '../src/move-ticket.js';
import { runnerPrewarmCommand } from '../src/runner-prewarm.js';
import { reconcileCommand } from '../src/reconcile-sweep.js';
import { capabilitiesCommand } from '../src/capabilities.js';
import { isEndTime } from '../src/config-overlays.js';
import { configCommand } from '../src/config-effective.js';
import { remotePipelineCommand } from '../src/remote-pipeline.js';
import { costReportCommand } from '../src/cost-report.js';
import { phasesReportCommand } from '../src/phases-report.js';
import { lossesReportCommand } from '../src/losses-report.js';
import { placementReportCommand } from '../src/placement-report.js';
import { pullCheckCommand } from '../src/pull-check.js';
import { pullGcCommand } from '../src/pull-gc.js';
import { ticketByKeyCommand } from '../src/ticket-by-key.js';
import { doctorCommand } from '../src/doctor.js';
import { jobCommand } from '../src/job.js';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

function usage() {
  return `Usage:
  lane --version | lane version
  lane run [--repo <name>] [--lane <name>] [--weight <n>] [--cpu <cores>] [--memory <size>] [--priority urgent|high|medium|low] [--group <id>] [--exclusive [--exclusive-purpose upgrade|calibration] [--exclusive-deadline <dur>]] [--tag <tag>]... [--runner <name> | --target-host <name>] [--class <platform[+tag...]>] [--avoid-host <host>]... [--deadline <dur>] [--no-cache] [--no-reuse] [--retry "<why>"] [--detach [--id <ticket-id>]] [--dispatch-key <key> [--json]] [--leave]
           [--timeout <duration>] [--allow-local-sim] [--local] [--log <path>] -- <command...>
  lane status [--json] [--no-reconcile] [--root <remoteRoot>]
  lane status --dispatch-key <key> [--json]
           (--dispatch-key idempotency lasts while the queue keeps the ticket row, 7 days by default: use attempt-scoped keys, never resubmit one after that)
           (--leave, with --detach and --dispatch-key: return once the queue has the test and keep no process here; lane reconcile, lane wait or lane cancel settle it)
  lane capabilities --json
  lane suggest [--repo <name>] [--days <n>] [--json]
  lane estimates [--json] [--root <stateHome>]
  lane cancel [--force-settle] <id>
  lane lease-check <id>
  lane priority <id> urgent|high|medium|low [--reason "<why>"]
           (with --reason: moves a waiting test in the pull queue)
  lane wait <id> [--timeout <duration>]
  lane result <id> [--json]
  lane pause ("reason" | --reason <text>) --expires <iso|duration>
           (a reason and an end are required; after the end tests start again with no lane resume)
  lane resume
  lane config effective [--json]
  lane hold set <name> [--memory-reserve <bytes>] [--cpu-reserve <cores>] [--cpu-percent <n>] --owner <o> --reason "<why>" (--for <length> | --until <iso>) [--keep] [--ticket <KEY>]
  lane hold set <name> --deny <entry>[,<entry>...] --owner <o> --reason "<why>" (--for <length> | --until <iso>) [--keep] [--ticket <KEY>]
           (refuses those tests on this machine until the end; the lane agent reports them beside its configured deny, at its next claim)
  lane hold clear <name>
  lane hold list [--json]
  lane drain ("reason" | --reason <text>) --expires <iso|duration> [--keep] [--owner <name>]
           (a reason and an end are required; --keep keeps the drain in force after its end, shown overdue in lane hold list)
  lane drain --shutdown ["reason"] [--wait-ms N]
  lane undrain [--owner <name>]
  lane migrate-scheduler [--dry-run | --when-idle [--timeout <duration>]]
  lane gc [--dry-run] [--max <n>] [--root <remoteRoot>]
  lane reconcile [--now] [--json]
  lane pull check [--json]
  lane job check --job <name> [--json]
  lane job plan --job <name> [--json]
  lane job status --job <name> [--json]
  lane job run --job <name>
  lane doctor --dispatch-only [--node <runner>] [--repo <owner/name>]
  lane agent [--check | --claimable] [--root <remoteRoot>] [--config <dir>]
  lane drain-hook --apply|--lift|--status [--root <remoteRoot>] [--config <dir>]
  lane node-setup (--check | --dry-run | --apply) [--queue-url <url>] [--runner-name <host>] [--rustfs-endpoint <url>] [--repos <a,b=alias>] [--memory-reserve-bytes <n>] [--budget-enforce true|false|-] [--budget-fallback <json>|-] [--deny <a,b>] [--first-work <json>|-|keep] [--path <dirs>] [--browsers true|false]
  lane pull gc --queue-url <admin url> [--password-file <file>] [--ca-file <file>] [--rows-after <dur>] [--budget <dur>]
  lane runner [status] [--json]
  lane runner watch
  lane runner offline <name>
  lane runner online <name>
  lane runner block-tests <host> --reason "<why>" --for <duration>
           (a reason and a length are required)
  lane runner allow-tests <host>
  lane runner why [--json] [--root <remoteRoot>]
  lane runner prewarm [--lane <name>] [--runner <name>] [--dry-run]
  lane report phases --repo <a[,b]> --since <iso> --until <iso> [--history <file>] [--json]
  lane report losses --since <iso> --until <iso> [--repo <a[,b]>] [--history <file>] [--json]
  lane report cost --repo <a[,b]> --since <iso> --until <iso> [--prs <file | repo=file,...>] [--journal-root <dir>] [--history <file>] [--json]
  lane report placement --since <iso> [--until <iso>] [--history <file>] [--json]
`;
}

function parseRunArgs(args) {
  const sep = args.indexOf('--');
  const flagArgs = sep === -1 ? args : args.slice(0, sep);
  const cmd = sep === -1 ? [] : args.slice(sep + 1);
  const opts = { detach: false, allowLocalSim: false };
  for (let i = 0; i < flagArgs.length; i += 1) {
    const a = flagArgs[i];
    switch (a) {
      case '--repo':
        opts.repo = flagArgs[++i];
        break;
      case '--lane':
        opts.lane = flagArgs[++i];
        break;
      case '--weight': {
        const raw = flagArgs[++i];
        const n = Number(raw);
        if (!Number.isFinite(n) || n <= 0) {
          throw new Error(`--weight must be a positive number (got "${raw}")`);
        }
        opts.weightOverride = n;
        break;
      }
      case '--cpu': {
        const raw = flagArgs[++i];
        const n = Number(raw);
        if (!Number.isFinite(n) || n < MIN_CPU_GRANT_CORES) throw new Error(`--cpu must be a number >= ${MIN_CPU_GRANT_CORES} (got "${raw}")`);
        opts.cpuOverride = n;
        break;
      }
      case '--memory': {
        const raw = flagArgs[++i];
        const bytes = parseByteSize(raw);
        if (bytes === null) throw new Error(`--memory must be a positive size such as 2GiB or 512MiB (got "${raw}")`);
        opts.memoryOverride = bytes;
        break;
      }
      // Validated (exit 64) by runCommand, together with the env and config sources; a missing value is invalid, not absent.
      case '--priority':
        opts.priority = flagArgs[++i] ?? '';
        break;
      // Validated (exit 64) by runCommand.
      case '--group':
        opts.group = flagArgs[++i] ?? '';
        break;
      case '--exclusive':
        opts.exclusive = true;
        break;
      // Validated (exit 64) by runCommand, together with the lane config's keys.
      case '--exclusive-purpose':
        opts.exclusivePurpose = flagArgs[++i] ?? '';
        break;
      case '--exclusive-deadline':
        opts.exclusiveDeadline = flagArgs[++i] ?? '';
        break;
      // PKG-468: extra required tags for this one run; `--runner x` is `--tag host:x`, and `--target-host x` (PKG-439) is `--runner x` by another name
      case '--tag':
      case '--runner':
      case '--target-host':
        opts.runTags = [...(opts.runTags ?? []), runTagFromFlag(a, flagArgs[++i])];
        break;
      // Validated (exit 64) by runCommand.
      case '--deadline':
        opts.deadline = flagArgs[++i] ?? '';
        break;
      case '--no-cache':
        opts.noCache = true;
        break;
      // BRAIN-700: a hypothesis for re-running content that already failed; blank is a usage error
      case '--retry': {
        const raw = flagArgs[++i];
        if (!raw || !raw.trim() || raw.startsWith('--')) throw new Error('--retry needs a non-empty reason');
        opts.retryReason = raw;
        break;
      }
      case '--no-reuse':
        opts.noReuse = true;
        break;
      case '--detach':
        opts.detach = true;
        break;
      // PKG-708: validated (exit 64: needs --detach and --dispatch-key) by runCommand
      case '--leave':
        opts.leave = true;
        break;
      case '--timeout':
        opts.timeout = flagArgs[++i];
        break;
      case '--allow-local-sim':
        opts.allowLocalSim = true;
        break;
      // BRAIN-319 T3b-1: forces a remote-eligible lane to run locally.
      case '--local':
        opts.local = true;
        break;
      // BRAIN-547: on a remote-eligible lane `--local` is honoured only with a reason; a reason alone implies local.
      case '--local-reason': {
        const raw = flagArgs[++i];
        if (!raw || raw.startsWith('--')) throw new Error('--local-reason needs a non-empty text');
        opts.localReason = raw;
        break;
      }
      case '--log':
        opts.log = flagArgs[++i];
        break;
      // Validated (exit 64) by runCommand; a missing value is invalid, not absent.
      case '--json':
        opts.json = true;
        break;
      case '--dispatch-key':
        opts.dispatchKey = flagArgs[++i] ?? '';
        break;
      // Validated (exit 64) by runCommand, which also maps the hosts through the config's hostAliases; a missing value is invalid, not absent.
      case '--class':
        opts.capabilityClass = flagArgs[++i] ?? '';
        break;
      case '--avoid-host':
        opts.avoidHosts = [...(opts.avoidHosts ?? []), flagArgs[++i] ?? ''];
        break;
      case '--id': {
        const raw = flagArgs[++i];
        if (!isTicketId(raw)) throw new Error(`--id must be 1-128 characters of [A-Za-z0-9._-] (got "${raw}")`);
        opts.ticketId = canonicalTicketId(raw);
        break;
      }
      default:
        throw new Error(`lane run: unknown flag "${a}"`);
    }
  }
  const placed = opts.capabilityClass !== undefined || opts.avoidHosts !== undefined;
  if (opts.ticketId !== undefined && !opts.detach && !placed) throw new Error('--id requires --detach');
  return { opts, cmd };
}

/** BRAIN-319 T2 hidden remote-* subcommands: `--root <dir>` only. */
function parseRootFlag(args) {
  const idx = args.indexOf('--root');
  return idx === -1 ? undefined : args[idx + 1];
}

/** BRAIN-1035 `remote-exec` flags a pull agent passes: `--epoch N` (a positive integer), `--runner-name S`, `--runner-speed-factor X`, and (BRAIN-1099) `--claim-cpu-cores K`, the grant the queue claimed. Values are validated downstream by the header rules. */
function parseAgentExecFlags(args) {
  const options = {};
  for (const [flag, key, convert] of [['--epoch', 'epoch', Number], ['--runner-name', 'runnerName', String], ['--runner-speed-factor', 'runnerSpeedFactor', Number], ['--claim-cpu-cores', 'claimCpuCores', Number]]) {
    const idx = args.indexOf(flag);
    if (idx === -1) continue;
    if (args[idx + 1] === undefined) return { ok: false, reason: `${flag} needs a value` };
    options[key] = convert(args[idx + 1]);
  }
  if (options.epoch !== undefined) {
    try {
      executionIdOf('00000000-0000-0000-0000-000000000000', options.epoch);
    } catch {
      return { ok: false, reason: '--epoch needs a positive integer that fits an execution id' };
    }
  }
  return { ok: true, options };
}

function parseDurationMs(spec) {
  const m = String(spec).trim().match(/^(\d+(?:\.\d+)?)(ms|s|m|h)?$/);
  if (!m) throw new Error(`invalid duration "${spec}" (expected e.g. 30s, 5m, 500ms)`);
  const n = Number(m[1]);
  const unit = m[2] || 's';
  const mult = { ms: 1, s: 1000, m: 60_000, h: 3_600_000 }[unit];
  return n * mult;
}

const quoted = (arg) => (/^[\w./:@=+-]+$/.test(arg) ? arg : JSON.stringify(arg));

/** PKG-756: a reason that is only one of these words is a command typed in the wrong place (`lane pause list`), not a reason. */
const COMMAND_WORDS = ['list', 'status', 'show', 'help', 'resume', 'clear'];

/**
 * `lane drain` (PKG-747: a reason and an end are required; `--keep` keeps it in force after the end), `lane pause` (PKG-756: `command:
 * 'pause'`, the same rules and words, with no `--owner` or `--keep`) and `lane undrain` (`allowReason: false`).
 * `now` is read once, for the end and for the longest length of kind `machine` in the hold settings. Nothing is written here.
 */
function parseDrainArgs(args, { allowReason = true, now = Date.now(), settings, command = 'drain' } = {}) {
  const drain = command === 'drain';
  let owner = HUMAN_DRAIN_OWNER;
  let expires;
  let expiresArg = null;
  let keep = false;
  const positional = [];
  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i];
    if (arg === '--owner' && drain) {
      owner = args[i + 1];
      i += 1;
      if (typeof owner !== 'string' || !DRAIN_OWNER_RE.test(owner)) return { error: `--owner needs a name of lowercase letters, digits, ".", "_" or "-" (got ${JSON.stringify(owner)})` };
    } else if ((arg === '--reason' || arg === '--expires') && allowReason) {
      // a missing value, or the next option, is no value: `--reason --keep` must not take `--keep` as the reason
      const value = args[i + 1];
      if (value === undefined || value.startsWith('--')) return { error: `${arg} needs a value` };
      if (arg === '--reason') positional.push(value);
      else if (expires !== undefined) return { error: '--expires is given twice' };
      else [expires, expiresArg] = [value, i];
      i += 1;
    } else if (arg === '--keep' && allowReason && drain) keep = true;
    else if (arg.startsWith('-')) return { error: `unknown option "${arg}"` };
    else positional.push(arg);
  }
  if (positional.length > (allowReason ? 1 : 0)) return { error: `unexpected argument "${positional[allowReason ? 1 : 0]}"${allowReason ? ' (quote a multi-word reason)' : ''}` };
  if (!allowReason) return { owner };
  const reason = positional[0] ?? '';
  const clean = sanitizeDrainReason(reason);
  if (!clean) return { error: `a ${command} needs a reason with some text in it: lane ${command} "<why>" --expires <iso|duration>` };
  if (COMMAND_WORDS.includes(clean.toLowerCase())) return { error: `"${clean}" is a command word, not a reason: lane status shows a pause and lane resume ends it; lane hold list shows every pause and drain, and lane undrain ends a drain` };
  const machine = settings ?? machinePauseSettings();
  const others = expiresArg === null ? args : args.filter((_, j) => j !== expiresArg && j !== expiresArg + 1);
  const example = (length) => `lane ${command} ${[...others, '--expires', length].map(quoted).join(' ')}`;
  if (expires === undefined) return { error: `a ${command} needs an end: --expires <iso|duration>${drain ? ', with --keep to keep it in force after it' : ''}${machine.default ? `; for example ${example(machine.default)}` : ''}` };
  const end = parseExpiry(expires, now);
  if (end === null) return { error: `--expires needs an ISO time or a duration such as 30m, 2h that ends at a valid date (got ${JSON.stringify(expires)})` };
  if (end <= now) return { error: `--expires ${expires} is already in the past` };
  const tooLong = machineLengthProblem(end - now, machine, example);
  if (tooLong) return { error: tooLong };
  return { owner, reason, end, keep, notChecked: notCheckedLine(machine) };
}

/** The end in whole milliseconds, or null when it is not a valid date (a duration that is not finite, or past the last date there is). */
function parseExpiry(spec, now) {
  let at;
  if (/^\d/.test(spec) && !/^\d{4}-/.test(spec)) {
    try {
      at = now + (parseLength(spec) ?? parseDurationMs(spec)); // parseLength knows days, as the hold settings' lengths
    } catch {
      return null;
    }
  } else at = isEndTime(spec) ? Date.parse(spec) : NaN;
  const end = new Date(at).getTime();
  return Number.isFinite(end) ? end : null;
}

async function main() {
  const [sub, ...rest] = process.argv.slice(2);

  if (!sub || sub === '--help' || sub === '-h') {
    process.stdout.write(usage());
    return 0;
  }

  switch (sub) {
    case '--version':
    case 'version': {
      const pkg = JSON.parse(fs.readFileSync(fileURLToPath(new URL('../package.json', import.meta.url)), 'utf8'));
      process.stdout.write(`lane ${pkg.version}\n`);
      return 0;
    }
    case 'run': {
      let opts;
      let cmd;
      try {
        ({ opts, cmd } = parseRunArgs(rest));
      } catch (err) {
        process.stderr.write(`lane run: ${err.message}\n`);
        return 2;
      }
      const readResult = (id) => readJsonSafe(path.join(paths(stateHome()).results, `${id}.json`));
      const write = (line) => process.stderr.write(line);
      const result = await runWithMemoryRetry(runCommand, {
        repo: opts.repo,
        lane: opts.lane,
        weightOverride: opts.weightOverride,
        cpuOverride: opts.cpuOverride,
        memoryOverride: opts.memoryOverride,
        priority: opts.priority,
        group: opts.group,
        exclusive: opts.exclusive,
        exclusivePurpose: opts.exclusivePurpose,
        exclusiveDeadline: opts.exclusiveDeadline,
        runTags: opts.runTags,
        deadline: opts.deadline,
        noCache: opts.noCache,
        noReuse: opts.noReuse,
        retryReason: opts.retryReason,
        detach: opts.detach,
        leave: opts.leave === true,
        timeoutMs: opts.timeout ? parseDurationMs(opts.timeout) : undefined,
        allowLocalSim: opts.allowLocalSim,
        local: opts.local,
        localReason: opts.localReason,
        log: opts.log,
        ticketId: opts.ticketId,
        dispatchKey: opts.dispatchKey,
        capabilityClass: opts.capabilityClass,
        avoidHosts: opts.avoidHosts,
        json: opts.json === true,
        cmd,
      }, { readResult, write });
      return result.exitCode;
    }
    case 'status': {
      const json = rest.includes('--json');
      const reconcile = !rest.includes('--no-reconcile');
      const keyAt = rest.indexOf('--dispatch-key');
      if (keyAt !== -1) return (await ticketByKeyCommand({ dispatchKey: rest[keyAt + 1] ?? '', json })).exitCode;
      const rootAt = rest.indexOf('--root');
      const remoteRoot = rootAt === -1 ? undefined : rest[rootAt + 1];
      if (rootAt !== -1 && (!remoteRoot || remoteRoot.startsWith('--'))) {
        process.stderr.write('lane status: --root needs a directory\n');
        return 2;
      }
      const result = await statusCommand({ json, reconcile, remoteRoot });
      return result.exitCode;
    }
    case 'suggest': {
      const flag = (name) => (rest.indexOf(name) === -1 ? undefined : rest[rest.indexOf(name) + 1]);
      const days = flag('--days') === undefined ? 7 : Number(flag('--days'));
      if (!(days > 0)) {
        process.stderr.write('lane suggest: --days must be a positive number\n');
        return 2;
      }
      const result = await suggestCommand({ repo: flag('--repo'), days, json: rest.includes('--json') });
      return result.exitCode;
    }
    case 'estimates': {
      const rootAt = rest.indexOf('--root');
      const result = await estimatesCommand({ root: rootAt === -1 ? undefined : rest[rootAt + 1], json: rest.includes('--json') });
      return result.exitCode;
    }
    case 'cancel': {
      const forceSettle = rest.includes('--force-settle');
      const args = forceSettle ? rest.filter((arg) => arg !== '--force-settle') : rest;
      const id = canonicalTicketId(args[0]);
      if (!id) {
        process.stderr.write('lane cancel: missing <id>\n');
        return 2;
      }
      if (forceSettle && (args.length !== 1 || !isTicketId(id))) {
        process.stderr.write('usage: lane cancel --force-settle <id>\n');
        return 2;
      }
      const result = await cancelCommand(id, { forceSettle });
      return result.exitCode;
    }
    case 'lease-check':
      return leaseCheckCommand(rest).exitCode;
    case 'priority': {
      if (rest.some((arg) => arg === '--reason' || arg.startsWith('--reason='))) return (await moveTicketCommand(rest)).exitCode;
      const unknownOption = rest.find((arg) => arg.startsWith('-'));
      if (unknownOption !== undefined) {
        process.stderr.write(`lane priority: unknown option "${unknownOption}"\n${usage()}`);
        return 2;
      }
      if (rest.length !== 2) {
        process.stderr.write('lane priority: usage: lane priority <id> urgent|high|medium|low (missing <id>|<tier>, or extra arguments)\n');
        return 2;
      }
      const result = await priorityCommand(canonicalTicketId(rest[0]), rest[1]);
      return result.exitCode;
    }
    case 'wait': {
      const id = canonicalTicketId(rest[0]);
      if (!id) {
        process.stderr.write('lane wait: missing <id>\n');
        return 2;
      }
      const timeoutFlagIdx = rest.indexOf('--timeout');
      const timeoutMs = timeoutFlagIdx !== -1 ? parseDurationMs(rest[timeoutFlagIdx + 1]) : undefined;
      return waitAndExit(id, { timeoutMs });
    }
    case 'result':
      return resultCommand(rest).exitCode;
    case 'pause': {
      const parsed = parseDrainArgs(rest, { command: 'pause' });
      if (parsed.error) {
        process.stderr.write(`lane pause: ${parsed.error}\n${usage()}`);
        return 2;
      }
      const result = await pauseCommand(parsed.reason, { endsAt: parsed.end });
      if (result.exitCode === 0 && parsed.notChecked) process.stdout.write(`lane pause: ${parsed.notChecked}\n`);
      return result.exitCode;
    }
    case 'resume': {
      const result = await resumeCommand();
      return result.exitCode;
    }
    case 'drain': {
      if (rest.includes('--shutdown')) {
        const startedAt = Date.now();
        let waitMs = 60_000;
        let remoteRoot;
        const args = [];
        for (let i = 0; i < rest.length; i += 1) {
          if (rest[i] === '--shutdown') continue;
          if (rest[i] === '--wait-ms') {
            waitMs = Number(rest[i + 1]);
            i += 1;
            if (!Number.isFinite(waitMs) || waitMs < 0) {
              process.stderr.write(`lane drain: --wait-ms needs a non-negative number\n${usage()}`);
              return 2;
            }
          } else if (rest[i] === '--root' && rest[i + 1]) {
            remoteRoot = rest[i + 1];
            i += 1;
          } else args.push(rest[i]);
        }
        const bad = args.find((arg) => arg.startsWith('-'));
        if (bad !== undefined || args.length > 1) {
          process.stderr.write(`lane drain --shutdown: ${bad !== undefined ? `unknown option "${bad}"` : 'unexpected argument (quote a multi-word reason)'}\n${usage()}`);
          return 2;
        }
        const deadline = startedAt + waitMs;
        const result = await drainShutdownCommand(args[0] ?? '', { waitMs, root: remoteRoot, deadline });
        if (Number(process.env.LANE_BROKER_TEST_STDOUT_FILL_BYTES) > 0) process.stdout.write('x'.repeat(Number(process.env.LANE_BROKER_TEST_STDOUT_FILL_BYTES))); // test seam: a stdout nobody reads
        await flushStdio(stateHome(), Math.max(0, deadline - Date.now()));
        process.exit(result.exitCode);
      }
      const parsed = parseDrainArgs(rest);
      if (parsed.error) {
        process.stderr.write(`lane drain: ${parsed.error}\n${usage()}`);
        return 2;
      }
      const result = await drainCommand(parsed.reason, { owner: parsed.owner, end: parsed.end, keep: parsed.keep });
      if (result.exitCode === 0 && parsed.notChecked) process.stdout.write(`lane drain: ${parsed.notChecked}\n`);
      return result.exitCode;
    }
    case 'undrain': {
      const parsed = parseDrainArgs(rest, { allowReason: false });
      if (parsed.error) {
        process.stderr.write(`lane undrain: ${parsed.error}\n${usage()}`);
        return 2;
      }
      const result = await undrainCommand({ owner: parsed.owner });
      return result.exitCode;
    }
    case 'migrate-scheduler': {
      const timeoutIdx = rest.indexOf('--timeout');
      const flags = rest.filter((a, i) => !(timeoutIdx !== -1 && (i === timeoutIdx || i === timeoutIdx + 1)));
      const unknown = flags.filter((a) => a !== '--dry-run' && a !== '--when-idle');
      if (unknown.length > 0) {
        process.stderr.write(`lane migrate-scheduler: unknown argument "${unknown[0]}"\n`);
        return 2;
      }
      const dryRun = flags.includes('--dry-run');
      const whenIdle = flags.includes('--when-idle');
      if ((dryRun && whenIdle) || (timeoutIdx !== -1 && !whenIdle)) {
        process.stderr.write('lane migrate-scheduler: --when-idle excludes --dry-run, and --timeout needs --when-idle\n');
        return 2;
      }
      let timeoutMs;
      if (timeoutIdx !== -1) {
        try {
          timeoutMs = parseDurationMs(rest[timeoutIdx + 1]);
        } catch (err) {
          process.stderr.write(`lane migrate-scheduler: ${err.message}\n`);
          return 2;
        }
      }
      const result = await migrateSchedulerCommand({ dryRun, whenIdle, ...(timeoutMs === undefined ? {} : { timeoutMs }) });
      return result.exitCode;
    }
    case 'gc': {
      const result = await gcCommand(rest, { remoteRoot: parseRootFlag(rest) || defaultRemoteRoot(), cfg: loadGlobalConfig() });
      return result.exitCode;
    }
    case 'runner': {
      const [sub = 'status', ...args] = rest;
      const bad = (msg) => {
        process.stderr.write(`lane runner: ${msg}\n${usage()}`);
        return 2;
      };
      if (sub === 'prewarm') return (await runnerPrewarmCommand(args)).exitCode;
      if (sub === 'watch') return args.length === 0 ? (await runnerWatchCommand()).exitCode : bad(`unexpected argument "${args[0]}"`);
      if (sub === 'offline' || sub === 'online') {
        return args.length === 1 ? (await runnerMarkCommand(sub, args[0])).exitCode : bad(`${sub} takes one runner name`);
      }
      if (sub === 'block-tests' || sub === 'allow-tests') {
        const result = await runnerBlockCommand(sub, args);
        return result.usage ? bad(result.usage) : result.exitCode;
      }
      if (sub === 'why') {
        const unknown = args.find((a, i) => a !== '--json' && a !== '--root' && args[i - 1] !== '--root');
        if (unknown !== undefined) return bad(`unknown argument "${unknown}"`);
        if (args.includes('--root') && !parseRootFlag(args)) return bad('--root needs a directory');
        return (await runnerWhyCommand({ json: args.includes('--json'), remoteRoot: parseRootFlag(args) || defaultRemoteRoot() })).exitCode;
      }
      if (sub === 'status' || sub === '--json') {
        const flags = sub === '--json' ? ['--json', ...args] : args;
        const unknown = flags.find((a) => a !== '--json');
        return unknown === undefined ? (await runnerStatusCommand({ json: flags.includes('--json') })).exitCode : bad(`unknown argument "${unknown}"`);
      }
      return bad(`unknown subcommand "${sub}"`);
    }
    case 'reconcile': {
      const result = await reconcileCommand({ force: rest.includes('--now'), json: rest.includes('--json') });
      return result.exitCode;
    }
    case 'pull': {
      if (rest[0] === 'check') return (await pullCheckCommand(rest.slice(1))).exitCode;
      if (rest[0] === 'gc') return (await pullGcCommand(rest.slice(1))).exitCode;
      process.stderr.write(`lane pull: ${rest[0] === undefined ? 'missing subcommand' : `unknown subcommand "${rest[0]}"`} (\`check\`, \`gc\`)\n`);
      return 2;
    }
    case 'doctor':
      return (await doctorCommand(rest)).exitCode;
    case 'job': {
      const { exitCode } = await jobCommand(rest[0], rest.slice(1));
      // PKG-718: Ctrl-C or a queue that stops answering leaves a read or a child behind; their handles must not keep the command running
      if (exitCode === 130 || exitCode === 75) process.stdout.write('', () => process.stderr.write('', () => process.exit(exitCode)));
      return exitCode;
    }
    case 'drain-hook': {
      const { drainHookCommand } = await import('../src/agent/drain-hook.js');
      return (await drainHookCommand(rest, { remoteRoot: parseRootFlag(rest) || defaultRemoteRoot() })).exitCode;
    }
    case 'node-setup': {
      const { nodeSetupCommand } = await import('../src/node-setup.js');
      return nodeSetupCommand(rest).exitCode;
    }
    case 'agent': {
      const { agentCommand } = await import('../src/agent/cli.js');
      return (await agentCommand(rest, { remoteRoot: parseRootFlag(rest) || defaultRemoteRoot(), exit: (code) => process.exit(code) })).exitCode;
    }
    case 'report': {
      if (rest[0] === 'phases') return (await phasesReportCommand(rest.slice(1))).exitCode;
      if (rest[0] === 'losses') return (await lossesReportCommand(rest.slice(1))).exitCode;
      if (rest[0] === 'placement') return (await placementReportCommand(rest.slice(1))).exitCode;
      if (rest[0] !== 'cost') {
        process.stderr.write('lane report: only `cost`, `phases`, `losses` and `placement` are supported\n');
        return 2;
      }
      return (await costReportCommand(rest.slice(1))).exitCode;
    }
    case 'config':
      return configCommand(rest).exitCode;
    case 'hold': {
      const { holdCommand } = await import('../src/hold.js');
      return (await holdCommand(rest)).exitCode;
    }
    case 'capabilities': {
      if (!rest.includes('--json')) {
        process.stderr.write('lane capabilities: only --json is supported\n');
        return 2;
      }
      return capabilitiesCommand().exitCode;
    }
    // BRAIN-319 T2: hidden runner-side subcommands, invoked by a client Mac
    // over ssh — deliberately not listed in usage() above.
    case 'remote-probe': {
      const result = await remoteProbeCommand({ root: parseRootFlag(rest) || defaultRemoteRoot(), needs: parseReadinessArgs(rest) });
      return result.exitCode;
    }
    case 'remote-exec': {
      const root = parseRootFlag(rest) || defaultRemoteRoot();
      const flag = parseTransferFlag(rest);
      if (!flag.ok) {
        process.stderr.write(`lane remote-exec: ${flag.reason}\n`);
        return 2;
      }
      const cacheFlag = parseTransferCacheFlag(rest);
      if (!cacheFlag.ok) {
        process.stderr.write(`lane remote-exec: ${cacheFlag.reason}\n`);
        return 2;
      }
      const agentFlags = parseAgentExecFlags(rest);
      if (!agentFlags.ok) {
        process.stderr.write(`lane remote-exec: ${agentFlags.reason}\n`);
        return 2;
      }
      if (process.env.LANE_BROKER_TEST_RETAIN_HANDLE) setInterval(() => {}, 1000);
      const result = await remoteExecCommand({ root, transfer: flag.transfer, transferCache: cacheFlag.transferCache, ...agentFlags.options });
      await flushStdio(root);
      process.exit(result.exitCode);
    }
    case 'remote-have': {
      const result = await remoteHaveCommand({ root: parseRootFlag(rest) || defaultRemoteRoot() });
      return result.exitCode;
    }
    case 'remote-result': {
      const id = rest[0];
      if (!id) {
        process.stderr.write('lane remote-result: missing <ticketId>\n');
        return 2;
      }
      const root = parseRootFlag(rest.slice(1)) || defaultRemoteRoot();
      const result = await remoteResultCommand(id, { root });
      return result.exitCode;
    }
    case 'remote-artifacts':
    case 'remote-artifacts-release': {
      const id = rest[0];
      if (!id) {
        process.stderr.write(`lane ${sub}: missing <ticketId>\n`);
        return 2;
      }
      const root = parseRootFlag(rest.slice(1)) || defaultRemoteRoot();
      const result = await (sub === 'remote-artifacts' ? remoteArtifactsCommand : remoteArtifactsReleaseCommand)(id, { root });
      return result.exitCode;
    }
    case 'remote-cancel': {
      const id = rest[0];
      if (!id) {
        process.stderr.write('lane remote-cancel: missing <ticketId>\n');
        return 2;
      }
      const root = parseRootFlag(rest.slice(1)) || defaultRemoteRoot();
      const result = await remoteCancelCommand(id, { root });
      return result.exitCode;
    }
    case 'remote-withdraw': {
      const id = rest[0];
      if (!id) {
        process.stderr.write('lane remote-withdraw: missing <ticketId>\n');
        return 2;
      }
      const root = parseRootFlag(rest.slice(1)) || defaultRemoteRoot();
      const result = await remoteWithdrawCommand(id, { root });
      return result.exitCode;
    }
    // BRAIN-320 S1b: hidden -- the pipeline `remote-exec` spawns as a
    // protocol-2 ticket's own child, never invoked by a human or a client.
    case 'remote-pipeline': {
      const ticketDir = rest[0];
      if (!ticketDir) {
        process.stderr.write('lane remote-pipeline: missing <ticketDir>\n');
        return 2;
      }
      const result = await remotePipelineCommand(ticketDir);
      return result.exitCode;
    }
    default:
      process.stderr.write(`lane: unknown command "${sub}"\n\n${usage()}`);
      return 2;
  }
}

// A runner's remote-exec has published its result by the time it returns; an unidentified live handle must not keep the
// ssh channel open (BRAIN-850). Flush both streams (EPIPE tolerated) so no output is truncated, then the caller exits.
// The bound is generous (a slow but healthy reader is waited for); when it expires the result stays published and the exit code
// stays, but the truncation is recorded in the broker log, where it is visible even if stdout and stderr are the stuck streams.
// Test-only seam: LANE_BROKER_TEST_FLUSH_MS.
async function flushStdio(root, timeoutMs = Number(process.env.LANE_BROKER_TEST_FLUSH_MS) || 60_000) {
  if (timeoutMs <= 0) {
    writeBrokerLog(root, 'lane: stdout/stderr flush skipped: the deadline had passed; output may be truncated\n');
    return;
  }
  const flush = (stream) =>
    new Promise((resolve) => {
      stream.on('error', () => resolve());
      try {
        stream.write('', () => resolve());
      } catch {
        resolve();
      }
    });
  let timer;
  const timedOut = Symbol('flush-timed-out');
  const bound = new Promise((resolve) => {
    timer = setTimeout(() => resolve(timedOut), timeoutMs);
  });
  const outcome = await Promise.race([Promise.all([flush(process.stdout), flush(process.stderr)]), bound]);
  clearTimeout(timer);
  if (outcome === timedOut) {
    const line = `lane: remote-exec: stdout/stderr did not flush within ${timeoutMs}ms; exiting with the result already published, output may be truncated\n`;
    writeBrokerLog(root, line);
    try {
      process.stderr.write(line);
    } catch {
      // the stream that is stuck is the reason for this line
    }
  }
}

main()
  .then((code) => {
    process.exitCode = code;
  })
  .catch((err) => {
    process.stderr.write(`lane: ${err.message}\n`);
    process.exitCode = 1;
  });
