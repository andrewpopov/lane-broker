import fs from 'node:fs';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { mayStillRun } from './agent/execution.js';
import { ConfigError, resolveTicketConfig } from './config.js';
import { JobUsageError, MAX_ATTEMPT, PACKAGE_FILE, jobKey, loadJob as realLoadJob } from './job-packages.js';
import { classifyPullTerminal } from './pull-ticket.js';
import { needsProtocol2 } from './remote-client.js';
import { RemoteIneligibleError, buildManifest as realBuildManifest, scrubbedGitEnv } from './remote-manifest.js';
import { pullServices } from './pull-services.js';
import { NON_VERDICT_EXITS, hidesEdits } from './result-cache.js';
import { DEADLINE_EXCEEDED_REASON } from './reasons.js';
import { liveHolder } from './dispatch-key.js';
import { lookupTicketByKey } from './ticket-by-key.js';

/**
 * PKG-717: whether each package of a job passed on exactly this commit. Reads the checkout and the queue only; submits nothing.
 * Green comes only from the broker's own classifier (`classifyPullTerminal`), with everything it expects worked out here.
 */
export const USAGE_EXIT = 64;
export const RED_EXIT = 1;
export const UNKNOWN_EXIT = 75;
const REPO_CONFIG = '.lane-broker.json';
const REGULAR_MODES = new Set(['100644', '100755']);
const LIVE = 'live';
const TERMINAL_STATES = new Set(['finished', 'cancelled', 'lost', 'withdrawn']);

const usage = (message) => ({ problems: [message], exitCode: USAGE_EXIT });

function git(root, args) {
  return execFileSync('git', args, { cwd: root, env: scrubbedGitEnv(), encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], maxBuffer: 256 * 1024 * 1024 });
}

/**
 * HEAD's commit and tree when the checkout is exactly that tree, else a problem with exit 64: an edited, staged or untracked file, a
 * file git hides edits to, or a job file or root `.lane-broker.json` that is not tracked as a regular file (a symlink's target can be
 * an ignored file, which would change the job while tree, key and hash stay the same).
 */
export function checkoutState(root) {
  let head;
  let status;
  let tracked;
  try {
    head = git(root, ['rev-parse', 'HEAD', 'HEAD^{tree}']).trim().split('\n');
    status = git(root, ['status', '--porcelain', '--untracked-files=all', '-z']);
    tracked = git(root, ['ls-files', '-v', '-s', '-z']).split('\0').filter(Boolean);
  } catch {
    return usage(`${root}: cannot read the checkout's git state (no commit yet?)`);
  }
  if (status !== '') return usage(`${root}: the checkout has edited, staged or untracked files; commit or stash first`);
  if (hidesEdits(tracked)) return usage(`${root}: git hides edits to some files (assume-unchanged or skip-worktree); clear those flags first`);
  const modes = new Map(tracked.map((entry) => [entry.slice(entry.indexOf('\t') + 1), entry.split(' ')[1]]));
  for (const file of [PACKAGE_FILE, ...(onDisk(path.join(root, REPO_CONFIG)) ? [REPO_CONFIG] : [])]) {
    if (!REGULAR_MODES.has(modes.get(file))) return usage(`${file}: must be tracked by git as a regular file${modes.has(file) ? ' (it is a symlink or a submodule)' : ''}; commit it first`);
  }
  return { problems: [], commit: head[0], tree: head[1] };
}

function onDisk(file) {
  try {
    fs.lstatSync(file);
    return true;
  } catch {
    return false;
  }
}

/**
 * Everything a job's verdicts depend on, all read from one commit: the job, the checkout's own lane, the key parts and the manifest
 * hash. `{ problems, exitCode: 64 }` for any problem, a problem of the job file included: in `status`, exit 1 means a red package.
 * `buildManifest` and `loadJob` can be passed in, for the tests.
 */
export function openJob({ root, job, globalCfg, buildManifest = realBuildManifest, loadJob = realLoadJob }) {
  const before = checkoutState(root);
  if (before.problems.length > 0) return before;
  let loaded;
  try {
    loaded = loadJob({ root, job, globalCfg });
  } catch (err) {
    if (!(err instanceof JobUsageError)) throw err;
    return usage(err.message);
  }
  if (loaded.problems.length > 0) return { problems: loaded.problems, exitCode: USAGE_EXIT };
  let lane;
  try {
    // the checkout's own config, in full: loadJob's lane has no remoteDeps or remoteSetup, and those decide the protocol
    lane = resolveTicketConfig({ cwd: root, lane: loaded.lane.name, configRoot: root });
  } catch (err) {
    if (!(err instanceof ConfigError)) throw err;
    return usage(`lane "${loaded.lane.name}": ${err.message}`);
  }
  let manifest;
  try {
    // as the supervisor builds it (src/supervisor.js), so the hash is the one a runner of this lane would report
    manifest = buildManifest(root, { omitEscapingSymlinks: lane.remoteOmitEscapingSymlinks === true, exclude: lane.remoteExclude ?? null });
  } catch (err) {
    if (!(err instanceof RemoteIneligibleError)) throw err;
    return usage(`lane "${lane.lane}": the snapshot cannot be built (${err.message})`);
  }
  const after = checkoutState(root);
  if (after.problems.length > 0) return after;
  if (after.commit !== before.commit || after.tree !== before.tree) return usage(`${root}: HEAD moved while the job was read; run it again`);
  const protocol = needsProtocol2(lane) ? 2 : 1;
  const { manifestHash } = manifest;
  return {
    problems: [],
    job: loaded,
    lane,
    repo: loaded.repo,
    commit: before.commit,
    tree: before.tree,
    manifestHash,
    protocol,
    // a keyed first attempt always has generation 0; only a local fallback raises it, and a keyed run never falls back
    expected: (id) => ({ protocol, ticketId: id, generation: 0, manifestHash }),
  };
}

/** The lookup of one status read: the queue services are built once, and no `root` is passed, so nothing is written to the state folder. */
export function queueLookup(cfg, { servicesFor = pullServices } = {}) {
  let services;
  const once = (c, r) => (services ??= servicesFor(c, r));
  return (key) => lookupTicketByKey(cfg, undefined, key, { servicesFor: once });
}

/**
 * For each package, the rows of attempts 1 to 5 that the queue still holds (old ones go one by one, so there can be gaps). A lookup that throws ends the read.
 * PKG-718: a withdrawn row holds no key (`liveHolder`), so it is no attempt, also when it was withdrawn during the lookup: two readers then choose the same number.
 */
export async function readAttempts({ lookup, opened }) {
  const out = [];
  for (const pkg of opened.job.packages) {
    const attempts = [];
    for (let attempt = 1; attempt <= MAX_ATTEMPT; attempt += 1) {
      const row = liveHolder(await lookup(jobKey({ repo: opened.repo, job: opened.job.job, tree: opened.tree, pkg: pkg.name, attempt })));
      if (row) attempts.push({ attempt, row });
    }
    out.push({ name: pkg.name, attempts });
  }
  return out;
}

const verdict = (kind, reason) => ({ verdict: kind, ...(reason ? { reason } : {}) });

/** `live`, `green`, `red`, `cut` or `lost`, with a reason. Nothing expected is taken from the result itself. */
export function verdictOf(row, opened) {
  const { state, result } = row;
  if (state === 'withdrawn') return verdict('lost', 'withdrawn');
  if (!TERMINAL_STATES.has(state)) return verdict(LIVE, state);
  // the command never ran or its run proves nothing: a refusal before the start is written as completed, exit 64, infraError true
  if (result?.infraError === true) return verdict('lost', `infrastructure error${Number.isInteger(result.exit) ? ` (exit ${result.exit})` : ''}`);
  if (result?.exit === 0 && result.signal) return verdict('lost', `exit 0 with signal ${result.signal}`);
  const expected = opened.expected(row.id);
  const decision = classifyPullTerminal(row, expected);
  if (decision.kind === 'cancelled') return verdict('cut', 'cancelled');
  if (decision.kind === 'unproven') return verdict('lost', `cancel not confirmed (${decision.source})`);
  if (decision.kind === 'lost') return verdict('lost', decision.detail ? `${decision.reason}: ${decision.detail}` : decision.reason);
  if (result.kind !== 'completed') return verdict('lost', `the command never ran (${result.kind}${result.reason ? `: ${result.reason}` : ''})`);
  if (decision.exit === 0) {
    // a protocol 1 result has no phase: its exit 0 is the command's only when it says infraError false (src/pull-publication.js)
    if (expected.protocol === 1 && result.infraError !== false) return verdict('lost', 'a protocol 1 exit 0 without infraError false is not a command result');
    return verdict('green');
  }
  // red is only the command's own failure, as `isQualifyingRed` (src/result-cache.js) has it
  const end = `exit ${decision.exit}`;
  // PKG-718: the package's own deadline is cut in any phase; any other end outside the command, killed or not, is lost: the command never ran
  if (result.reason === DEADLINE_EXCEEDED_REASON) return verdict('cut', `${end}, deadline exceeded`);
  if (decision.phase && decision.phase !== 'command') return verdict('lost', `${end}${result.signal ? ` (signal ${result.signal})` : ''} in ${decision.phase}; the command never ran`);
  if (result.signal) return verdict('cut', `signal ${result.signal}`);
  if (decision.exit === 124 || decision.exit === 130 || decision.exit >= 128) return verdict('cut', end);
  if (NON_VERDICT_EXITS.has(decision.exit) || !(decision.exit >= 1)) return verdict('lost', end);
  return verdict('red', end);
}

/** PKG-718: whether a settled row's run may still be going, for lack of proof of a stop. A `release-cap` loss never started. */
export function stopUnconfirmed({ state, result }) {
  if (state === 'lost') return result?.reason !== 'release-cap';
  if (!TERMINAL_STATES.has(state) || state === 'withdrawn' || result == null) return false;
  if (result.kind === 'cancelled') return result.cancelConfirmed !== true || result.source === 'operator';
  return mayStillRun(result);
}

/** 0 when every package's highest attempt is green, 1 when any is red, else 75. */
export function jobExit(verdicts) {
  if (verdicts.length > 0 && verdicts.every((v) => v === 'green')) return 0;
  return verdicts.includes('red') ? RED_EXIT : UNKNOWN_EXIT;
}
