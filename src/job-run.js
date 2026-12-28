import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { DEFAULT_GLOBAL_CONFIG, resolveDeadline } from './config.js';
import { DISPATCH_KEY_HELD_ELSEWHERE_EXIT, liveHolder } from './dispatch-key.js';
import { MAX_ATTEMPT, jobKey } from './job-packages.js';
import { UNKNOWN_EXIT, USAGE_EXIT, checkoutState, jobExit, readAttempts, verdictOf } from './job-state.js';
import { formatDuration, packageReport, statusLine } from './job.js';
import { hostLaneDeadline } from './run-deadline.js';

/**
 * PKG-718: `lane job run` submits every package of a job that has no live and no green ticket on this commit, follows them by ticket
 * id and ends with the lines of `lane job status`. Run again, it submits only what did not pass. It decides no verdict itself: green,
 * red, cut and lost all come from `verdictOf` (src/job-state.js).
 */
export const SUBMIT_TRIES = 3;
export const RETRY_MS = 15_000;
export const POLL_MS = 15_000;
export const READ_GIVE_UP_MS = 10 * 60_000;
export const INTERRUPTED_EXIT = 130;
const RETRYABLE = new Set([75, 76]);
const MINUTE = 60_000;
const LANE_BIN = fileURLToPath(new URL('../bin/lane.js', import.meta.url));
const PICK_UP = 'the tickets go on, and the same `lane job run` picks the job up';

/** The lane's own limit, as `lane run` resolves it without `--deadline` (src/run.js): the host's `laneDeadlines`, the lane's `deadlineMs`, the global one. */
export function laneLimitMs({ opened, globalCfg, root }) {
  return resolveDeadline({
    host: hostLaneDeadline(globalCfg?.laneDeadlines, opened.lane.lane, () => root),
    lane: opened.lane.deadlineMs,
    global: globalCfg?.deadlineMs ?? DEFAULT_GLOBAL_CONFIG.deadlineMs,
  }).deadlineMs;
}

/** Whether the checkout is still the one `openJob` read: clean, the same commit and the same tree. An empty commit keeps the tree, so both are compared. */
export const cleanCheck = (root, opened) => () => {
  const state = checkoutState(root);
  if (state.problems.length > 0) return { ok: false, problem: state.problems[0] };
  if (state.commit !== opened.commit || state.tree !== opened.tree) return { ok: false, problem: `${root}: HEAD moved from commit ${opened.commit} to ${state.commit} (an empty commit counts too)` };
  return { ok: true };
};

/** The arguments of the child `lane` that submits one package: a keyed, detached run of its exact command. */
export const submitArgs = ({ opened, pkg, key }) => [
  'run', '--detach', '--lane', opened.lane.lane, '--group', opened.job.group, '--deadline', `${pkg.limitMinutes}m`, '--timeout', '10m', '--dispatch-key', key, '--', ...pkg.command,
];

/** Starts this same `lane` program with an argument array and no shell, in the checkout, with the checkout's own lane settings. */
export function childSubmitter({ root, laneBin = LANE_BIN, env = process.env, spawnFn = spawn }) {
  return (args) => new Promise((resolve) => {
    let stdout = '';
    let stderr = '';
    const child = spawnFn(process.execPath, [laneBin, ...args], { cwd: root, env: { ...env, LANE_BROKER_CONFIG_FROM: 'worktree' }, stdio: ['ignore', 'pipe', 'pipe'] });
    child.stdout.setEncoding('utf8').on('data', (chunk) => { stdout += chunk; });
    child.stderr.setEncoding('utf8').on('data', (chunk) => { stderr += chunk; });
    child.on('error', (e) => resolve({ code: 1, stdout, stderr: `${stderr}lane job run: cannot start ${laneBin} (${e.message})\n` }));
    // a child killed by a signal may or may not have reached the queue: the same key is tried again
    child.on('close', (code) => resolve({ code: code ?? UNKNOWN_EXIT, stdout, stderr }));
  });
}

/** What this command does with one package, chosen once from the read at its start. */
function choose({ name, attempts }, pkg, opened) {
  const last = attempts.at(-1);
  const found = last ? verdictOf(last.row, opened).verdict : null;
  if (found === 'live' || found === 'green') return { name, pkg, action: 'found', earlier: attempts.slice(0, -1), attempt: last.attempt, id: last.row.id, row: last.row };
  const attempt = (last?.attempt ?? 0) + 1;
  if (attempt > MAX_ATTEMPT) return { name, pkg, action: 'spent', earlier: attempts.slice(0, -1), attempt: last.attempt, id: last.row.id, row: last.row };
  return { name, pkg, action: 'submit', earlier: attempts, attempt, key: jobKey({ repo: opened.repo, job: opened.job.job, tree: opened.tree, pkg: name, attempt }), id: null, row: null };
}

function reportOf(entry, opened) {
  if (entry.action === 'submit' && entry.id === null) return packageReport({ name: entry.name, attempts: entry.earlier }, opened);
  if (entry.gone) return { ...packageReport({ name: entry.name, attempts: [...entry.earlier, { attempt: entry.attempt, row: { id: entry.id, state: 'withdrawn' } }] }, opened), reason: 'the ticket is gone from the queue' };
  return packageReport({ name: entry.name, attempts: [...entry.earlier, { attempt: entry.attempt, row: entry.row }] }, opened);
}

/**
 * `{ exitCode, packages? }`. `submit(args)` starts one child `lane` and gives `{code, stdout, stderr}`; `isClean()` gives `{ok, problem}`;
 * `getById(id)` the owner's ticket or null; `lookup(key)` the key's holder. `signal` (Ctrl-C) ends this command only: no ticket is cancelled.
 */
export async function runJob({ opened, lookup, getById, submit, isClean, sleep, now = Date.now, out, err, laneLimitMs: limitMs, signal }) {
  const say = (line) => err.write(`lane job run: ${line}\n`);
  const { lane } = opened;
  if (lane.localRefused !== true) {
    say(`lane "${lane.lane}" must set "localRefused": true: a keyed run is refused (76) on a machine with room for it, so it must go to the queue; nothing was submitted`);
    return { exitCode: USAGE_EXIT };
  }
  const over = opened.job.packages.filter((pkg) => pkg.limitMinutes * MINUTE > limitMs);
  for (const pkg of over) say(`package ${pkg.name}: its limit of ${pkg.limitMinutes} min is above the ${formatDuration(limitMs)} limit of lane "${lane.lane}"; --deadline can only shorten that, so every attempt would be cut; nothing was submitted`);
  if (over.length > 0) return { exitCode: USAGE_EXIT };

  let read;
  try {
    read = await readAttempts({ lookup, opened });
  } catch (e) {
    say(`the queue cannot answer (${e.message}); nothing was submitted`);
    return { exitCode: UNKNOWN_EXIT };
  }
  const byName = new Map(opened.job.packages.map((pkg) => [pkg.name, pkg]));
  const entries = read.map((entry) => choose(entry, byName.get(entry.name), opened));
  for (const e of entries) {
    if (e.action === 'submit') say(`package ${e.name}: submitting attempt ${e.attempt}`);
    else if (e.action === 'found') say(`package ${e.name}: attempt ${e.attempt} is ticket ${e.id} (${verdictOf(e.row, opened).verdict}); not submitted again`);
  }
  const interrupted = () => {
    say(`interrupted; no ticket was cancelled: ${PICK_UP}`);
    return { exitCode: INTERRUPTED_EXIT };
  };

  async function submitOne(entry) {
    let last = null;
    for (let tries = 1; tries <= SUBMIT_TRIES; tries += 1) {
      if (tries > 1) await sleep(RETRY_MS);
      if (signal?.aborted) return { interrupted: true };
      const clean = isClean();
      if (!clean.ok) return { exitCode: USAGE_EXIT, problem: clean.problem };
      const child = await submit(submitArgs({ opened, pkg: entry.pkg, key: entry.key }));
      if (child.code === 0) {
        const id = child.stdout.trim().split('\n').at(-1)?.trim();
        if (id) return { id };
        return { exitCode: 1, stderr: child.stderr, problem: `the submission of package ${entry.name} printed no ticket id` };
      }
      if (child.code === DISPATCH_KEY_HELD_ELSEWHERE_EXIT) {
        // the key is held by a ticket of this login that another machine submitted: that ticket is this attempt
        let holder = null;
        try {
          holder = liveHolder(await lookup(entry.key));
        } catch {
          holder = null;
        }
        if (holder !== null) return { id: holder.id };
        last = { ...child, code: UNKNOWN_EXIT };
        continue;
      }
      last = child;
      if (!RETRYABLE.has(child.code)) break;
    }
    return { exitCode: last.code, stderr: last.stderr };
  }

  const submitted = [];
  for (const entry of entries.filter((e) => e.action === 'submit')) {
    const answer = signal?.aborted ? { interrupted: true } : await submitOne(entry);
    if (answer.id) {
      entry.id = answer.id;
      submitted.push(entry);
      say(`package ${entry.name}: attempt ${entry.attempt} is ticket ${entry.id}`);
      continue;
    }
    if (answer.interrupted) return interrupted();
    if (answer.stderr) err.write(answer.stderr);
    if (answer.problem) say(answer.problem);
    say(`package ${entry.name} and the ones after it were not submitted`);
    for (const done of submitted) say(`submitted: package ${done.name}, attempt ${done.attempt}, ticket ${done.id}`);
    if (submitted.length > 0) say(PICK_UP);
    return { exitCode: answer.exitCode };
  }

  // followed by ticket id, never by key: a withdrawn ticket gives its key up, so a key could name another ticket later
  const followed = entries.filter((e) => e.id !== null && e.action !== 'spent');
  for (const e of followed) {
    e.lastGood = now();
    e.done = e.row !== null && verdictOf(e.row, opened).verdict !== 'live';
  }
  for (;;) {
    if (signal?.aborted) return interrupted();
    for (const e of followed.filter((f) => !f.done)) {
      let row;
      try {
        row = await getById(e.id);
      } catch (x) {
        if (now() - e.lastGood >= READ_GIVE_UP_MS) {
          say(`the queue has not answered for ticket ${e.id} (package ${e.name}) for ${formatDuration(now() - e.lastGood)} (${x.message}); ${PICK_UP}`);
          return { exitCode: UNKNOWN_EXIT };
        }
        continue;
      }
      e.lastGood = now();
      if (row == null) {
        e.gone = true;
        e.done = true;
        continue;
      }
      e.row = row;
      e.done = verdictOf(row, opened).verdict !== 'live';
    }
    if (followed.every((e) => e.done)) break;
    await sleep(POLL_MS);
  }

  const packages = entries.map((e) => reportOf(e, opened));
  const exitCode = jobExit(packages.map((pkg) => pkg.verdict));
  out.write(`job ${opened.job.job} (group ${opened.job.group}) at tree ${opened.tree}\n${packages.map(statusLine).join('\n')}\n`);
  for (const e of entries.filter((x) => x.action === 'spent')) {
    say(`package ${e.name}: all ${MAX_ATTEMPT} attempts of this tree are used; change a file and commit it to run it again (an empty commit or a new message keeps the tree, and so the used keys)`);
  }
  return { exitCode, packages };
}
