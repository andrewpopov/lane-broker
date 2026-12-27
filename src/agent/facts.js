import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawn, spawnSync } from 'node:child_process';
import { EXECUTABLE_NAME_RE, isOnPath, resolveOnPath } from '../runner-readiness.js';
import { atomicWriteFile, readJsonSafe, stateHome } from '../state.js';
import { scrubbedGitEnv } from '../remote-manifest.js';
import { isRepoName } from '../repo-name.js';
import { aliasOf } from '../ssh-hosts.js';

// BRAIN-2074: the `requires` grammar (docs/reference/runner-placement.md "Requirement grammar") and the runner-side facts that answer it.

export const DEFAULT_REPO_OWNER = 'andrewpopov';
export const DEFAULT_PROBE_BUDGET = 4;
export const MAX_REQUIREMENT_LENGTH = 200;
export const TOOL_TTL_MS = 10 * 60_000;
export const REPO_READ_OK_TTL_MS = 30 * 60_000;
export const REPO_READ_FAIL_TTL_MS = 5 * 60_000;
export const TOOL_PROBE_TIMEOUT_MS = 5000;
export const REPO_PROBE_TIMEOUT_MS = 15_000;
export const PROBE_OUTPUT_CAP_BYTES = 64 * 1024;

const OS_NAMES = ['darwin', 'linux', 'win32'];
const ARCH_NAMES = ['arm64', 'x64'];
const BROWSER_NAMES = ['chromium', 'webkit', 'firefox'];
const REPO_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;
const OWNER_RE = /^[A-Za-z0-9][A-Za-z0-9-]{0,38}$/;
const toolRe = () => new RegExp(`^tool:(${EXECUTABLE_NAME_RE.source.slice(1, -1)})(?:>=(\\d+(?:\\.\\d+){0,2}))?$`);

export const VERSION_ARGV = { go: ['version'], java: ['-version'], ssh: ['-V'], tmux: ['-V'] };

export function parseRequirement(req) {
  if (typeof req !== 'string' || req.length === 0 || req.length > MAX_REQUIREMENT_LENGTH) return null;
  if (EXECUTABLE_NAME_RE.test(req)) return { kind: 'bare', name: req };
  const tool = toolRe().exec(req);
  if (tool) return { kind: 'tool', name: tool[1], min: tool[2] === undefined ? null : parseVersion(tool[2]) };
  const [, kind, value] = /^(os|arch|browser|repo-read):(.+)$/.exec(req) ?? [];
  if (kind === 'os' && OS_NAMES.includes(value)) return { kind, value };
  if (kind === 'arch' && ARCH_NAMES.includes(value)) return { kind, value };
  if (kind === 'browser' && BROWSER_NAMES.includes(value)) return { kind, value };
  if (kind === 'repo-read') {
    const [owner, repo, extra] = value.includes('/') ? value.split('/') : [undefined, value];
    if (extra === undefined && REPO_RE.test(repo) && (owner === undefined || OWNER_RE.test(owner))) return { kind, owner, repo };
  }
  return null;
}

/** The queue's bounds on what a runner reports (ld_report_facts): at most this many deny entries, each at most this long. */
export const MAX_DENY_ENTRIES = 32;
export const MAX_FACT_TEXT = 120;
const LANE_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;

/** Why one `deny` entry is not valid, or null: `repo:<owner>/<name>`, `lane:<owner>/<name>/<lane>` (or `adhoc` as the repo), or a requirement string of the grammar. The repo is the ticket's stamped name. */
export function denyEntryProblem(entry) {
  if (typeof entry !== 'string' || entry.length === 0 || entry.length > MAX_FACT_TEXT) return `must be a non-empty string of at most ${MAX_FACT_TEXT} characters`;
  const [, kind, value] = /^(repo|lane):(.*)$/.exec(entry) ?? [];
  if (kind === 'repo') return isRepoName(value) ? null : 'repo:<owner>/<name> needs the full lowercase repo name (or adhoc)';
  if (kind === 'lane') {
    const cut = value.lastIndexOf('/');
    return isRepoName(value.slice(0, Math.max(cut, 0))) && LANE_NAME_RE.test(value.slice(cut + 1)) ? null : 'lane:<owner>/<name>/<lane> needs the full lowercase repo name (or adhoc) and a lane name';
  }
  return isValidRequirement(entry) ? null : 'is neither repo:<owner>/<name>, lane:<owner>/<name>/<lane> nor a requirement of the grammar';
}

export const isBareRequirement = (req) => parseRequirement(req)?.kind === 'bare';
export const isValidRequirement = (req) => parseRequirement(req) !== null;

export function parseVersion(text) {
  const m = /(\d+)(?:\.(\d+))?(?:\.(\d+))?/.exec(String(text));
  return m ? [Number(m[1]), Number(m[2] ?? 0), Number(m[3] ?? 0)] : null;
}

const atLeast = (have, min) => {
  for (let i = 0; i < 3; i++) if (have[i] !== min[i]) return have[i] > min[i];
  return true;
};
const showVersion = (v) => v.join('.');

export function execProbe(file, args, { timeoutMs, env, maxBytes = PROBE_OUTPUT_CAP_BYTES }) {
  const res = spawnSync(file, args, { env, timeout: timeoutMs, maxBuffer: maxBytes, encoding: 'utf8', shell: false, stdio: ['ignore', 'pipe', 'pipe'], killSignal: 'SIGKILL' });
  return { status: res.status, stdout: res.stdout ?? '', stderr: res.stderr ?? '', error: res.error?.code ?? (res.signal ? res.signal : null) };
}

export function execProbeAsync(file, args, { timeoutMs, env, maxBytes = PROBE_OUTPUT_CAP_BYTES }) {
  return new Promise((resolve) => {
    let child;
    try {
      child = spawn(file, args, { env, shell: false, stdio: ['ignore', 'pipe', 'pipe'], detached: process.platform !== 'win32' });
    } catch (err) {
      return resolve({ status: null, stdout: '', stderr: '', error: err.code ?? 'spawn' });
    }
    const out = { stdout: '', stderr: '' };
    let settled = false;
    const settle = (status, error) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve({ status, stdout: out.stdout, stderr: out.stderr, error });
    };
    const killGroup = () => {
      try {
        if (process.platform === 'win32') child.kill('SIGKILL');
        else process.kill(-child.pid, 'SIGKILL');
      } catch {
        child.kill('SIGKILL');
      }
      child.stdout.destroy();
      child.stderr.destroy();
    };
    const abort = (why) => { killGroup(); settle(null, why); };
    const timer = setTimeout(() => abort('ETIMEDOUT'), timeoutMs);
    for (const name of ['stdout', 'stderr']) {
      child[name].setEncoding('utf8');
      child[name].on('data', (chunk) => {
        if (settled) return;
        out[name] += chunk;
        if (out.stdout.length + out.stderr.length > maxBytes) abort('ENOBUFS');
      });
    }
    child.on('error', (err) => settle(null, err.code ?? 'error'));
    child.on('close', (status, signal) => settle(status, signal ?? null));
  });
}

const onPathAnswer = (name, ctx) => (isOnPath(name, ctx.envPath) ? { ok: true } : { ok: false, reason: `${name} not on PATH` });

/** A probe is `{ done: result }` or `{ run: [file, args, opts], finish(res) -> result }`, so the sync and async evaluators share every decision and differ only in how they run `run`. */
const planToolVersion = (parsed, ctx) => ({
  run: [parsed.name, VERSION_ARGV[parsed.name] ?? ['--version'], { timeoutMs: TOOL_PROBE_TIMEOUT_MS, env: { PATH: ctx.envPath } }],
  finish: (res) => {
    const have = res.error ? null : parseVersion(`${res.stdout}\n${res.stderr}`);
    if (!have) return { ok: false, reason: `${parsed.name} reports no version${res.error ? ` (${res.error})` : ''}` };
    return atLeast(have, parsed.min) ? { ok: true } : { ok: false, reason: `${parsed.name} ${showVersion(have)} is below ${showVersion(parsed.min)}` };
  },
});

export function playwrightCacheDir({ env, home, platform }) {
  if (env.PLAYWRIGHT_BROWSERS_PATH && env.PLAYWRIGHT_BROWSERS_PATH !== '0') return env.PLAYWRIGHT_BROWSERS_PATH;
  if (platform === 'darwin') return path.join(home, 'Library', 'Caches', 'ms-playwright');
  if (platform === 'win32') return path.join(env.LOCALAPPDATA ?? path.join(home, 'AppData', 'Local'), 'ms-playwright');
  return path.join(home, '.cache', 'ms-playwright');
}

const probeBrowser = (parsed, ctx) => {
  const dir = playwrightCacheDir(ctx);
  let names = [];
  try {
    names = fs.readdirSync(dir);
  } catch {
    return { ok: false, reason: `no Playwright cache at ${dir}` };
  }
  return names.some((n) => n.startsWith(`${parsed.value}-`)) ? { ok: true } : { ok: false, reason: `no ${parsed.value} in ${dir}` };
};

const planRepoRead = (parsed, ctx) => {
  const url = `git@${aliasOf(parsed.repo)}:${parsed.owner ?? ctx.repoOwner}/${parsed.repo}.git`;
  const env = { ...ctx.gitEnv(), GIT_TERMINAL_PROMPT: '0', GIT_SSH_COMMAND: 'ssh -o BatchMode=yes -o ConnectTimeout=10' };
  return {
    run: ['git', ['ls-remote', '--exit-code', url, 'HEAD'], { timeoutMs: REPO_PROBE_TIMEOUT_MS, env }],
    finish: (res) => {
      if (res.status === 0 && !res.error) return { ok: true };
      const detail = (res.error ?? res.stderr.trim().split('\n').pop() ?? '').slice(0, 100);
      return { ok: false, reason: `git ls-remote ${aliasOf(parsed.repo)} failed${detail ? `: ${detail}` : ''}` };
    },
  };
};

const KINDS = {
  tool: { plan: planToolVersion, ttl: () => TOOL_TTL_MS },
  repo: { plan: planRepoRead, ttl: (entry) => (entry.ok ? REPO_READ_OK_TTL_MS : REPO_READ_FAIL_TTL_MS) },
};
const kindOf = (parsed) => (parsed.kind === 'tool' && parsed.min !== null ? KINDS.tool : parsed.kind === 'repo-read' ? KINDS.repo : null);

const cachePathOf = (stateDir) => path.join(stateDir, 'facts.json');

function readCache(stateDir) {
  const raw = readJsonSafe(cachePathOf(stateDir));
  const entries = raw && typeof raw === 'object' && !Array.isArray(raw) ? raw : {};
  return Object.fromEntries(Object.entries(entries).filter(([, e]) => e && typeof e.ok === 'boolean' && Number.isFinite(e.at)));
}

/** Re-reads the file just before the atomic write and keeps, per key, the newest `at`, so one process's snapshot never erases another's newer answer. */
function mergeIntoCache(stateDir, changes) {
  try {
    const onDisk = readCache(stateDir);
    for (const [key, entry] of Object.entries(changes)) if (!(onDisk[key]?.at > entry.at)) onDisk[key] = entry;
    atomicWriteFile(cachePathOf(stateDir), `${JSON.stringify(onDisk)}\n`);
  } catch {
    // an unwritable cache only costs a re-probe next cycle
  }
}

let processGitEnv;

function context(opts, defaultExec) {
  const env = opts.env ?? process.env;
  let gitEnv;
  return {
    stateDir: opts.stateDir ?? stateHome(),
    envPath: opts.envPath ?? env.PATH ?? '',
    now: opts.now ?? Date.now,
    exec: opts.exec ?? defaultExec,
    env,
    home: opts.home ?? os.homedir(),
    platform: opts.platform ?? process.platform,
    arch: opts.arch ?? process.arch,
    repoOwner: opts.repoOwner ?? DEFAULT_REPO_OWNER,
    gitEnv: () => (gitEnv ??= opts.gitEnv ? opts.gitEnv() : (processGitEnv ??= scrubbedGitEnv())),
    budget: opts.budget ?? DEFAULT_PROBE_BUDGET,
  };
}

const answer = (kind, parsed, ctx) => {
  if (kind === 'os') return parsed.value === ctx.platform ? { ok: true } : { ok: false, reason: `os is ${ctx.platform}` };
  if (kind === 'arch') return parsed.value === ctx.arch ? { ok: true } : { ok: false, reason: `arch is ${ctx.arch}` };
  return null;
};

const labelOf = (req) => String(req).slice(0, MAX_REQUIREMENT_LENGTH);

/** The cache key of a requirement's fact: a tool's is tied to the executable PATH resolves it to, so another PATH or install never reuses its version. */
const factKey = (parsed, req, ctx) => (parsed.kind === 'tool' ? `${req}@${resolveOnPath(parsed.name, ctx.envPath)}` : req);

/** Everything that needs no process: answers it, and returns the requirements that need a probe (with their cached answer, if any). */
function sweep(requirements, ctx) {
  const state = { satisfied: [], unmet: {}, pending: [], changes: {}, cache: readCache(ctx.stateDir) };
  const settle = (req, result) => (result.ok ? state.satisfied.push(req) : (state.unmet[labelOf(req)] = result.reason ?? 'unmet'));
  state.settle = settle;
  for (const req of [...new Set(Array.isArray(requirements) ? requirements : [])]) {
    try {
      const parsed = parseRequirement(req);
      if (!parsed) { state.unmet[labelOf(req)] = 'not a requirement this runner understands'; continue; }
      if (parsed.kind === 'bare') { settle(req, onPathAnswer(req, ctx)); continue; }
      const fixed = answer(parsed.kind, parsed, ctx);
      if (fixed) { settle(req, fixed); continue; }
      if (parsed.kind === 'browser') { settle(req, probeBrowser(parsed, ctx)); continue; }
      if (parsed.kind === 'tool' && (parsed.min === null || !isOnPath(parsed.name, ctx.envPath))) { settle(req, onPathAnswer(parsed.name, ctx)); continue; }
      const key = factKey(parsed, req, ctx);
      const entry = state.cache[key];
      if (entry && ctx.now() - entry.at < kindOf(parsed).ttl(entry)) settle(req, entry);
      else state.pending.push({ req, key, parsed, entry });
    } catch (err) {
      state.unmet[labelOf(req)] = `check failed: ${err.message}`;
    }
  }
  state.pending.sort((a, b) => (a.entry?.at ?? 0) - (b.entry?.at ?? 0) || (a.req < b.req ? -1 : 1));
  for (const { req, entry } of state.pending.slice(ctx.budget)) settle(req, entry ?? { ok: false, reason: 'not probed yet (probe budget)' });
  state.pending = state.pending.slice(0, ctx.budget);
  return state;
}

function record(state, ctx, { req, key }, result) {
  state.changes[key] = { ok: result.ok, ...(result.ok ? {} : { reason: result.reason }), at: ctx.now() };
  state.settle(req, result);
}

const failedProbe = (err) => ({ ok: false, reason: `probe failed: ${err.message}` });

function conclude(state, ctx) {
  if (Object.keys(state.changes).length > 0) mergeIntoCache(ctx.stateDir, state.changes);
  return { satisfied: state.satisfied, unmet: state.unmet };
}

// Probes that spawn a process (versioned tools, repo-read) are cached and share `budget` per call, never-probed and longest-expired first, so a long list rotates; the rest keep a stale answer.
// `evaluate` is the agent's claim path: probes run without blocking the event loop that carries heartbeats and cancellation.
export async function evaluate(requirements, opts = {}) {
  const ctx = context(opts, execProbeAsync);
  const state = sweep(requirements, ctx);
  for (const item of state.pending) {
    let result;
    try {
      const step = kindOf(item.parsed).plan(item.parsed, ctx);
      result = step.finish(await ctx.exec(...step.run));
    } catch (err) {
      result = failedProbe(err);
    }
    record(state, ctx, item, result);
  }
  return conclude(state, ctx);
}

// Synchronous twin for callers that cannot await: `lane remote-probe`'s readiness report and the supervisor's local-fallback check. Blocks for at most budget x probe timeout.
export function evaluateSync(requirements, opts = {}) {
  const ctx = context(opts, execProbe);
  const state = sweep(requirements, ctx);
  for (const item of state.pending) {
    let result;
    try {
      const step = kindOf(item.parsed).plan(item.parsed, ctx);
      result = step.finish(ctx.exec(...step.run));
    } catch (err) {
      result = failedProbe(err);
    }
    record(state, ctx, item, result);
  }
  return conclude(state, ctx);
}

export function invalidate(requirement, opts = {}) {
  const ctx = context(opts, execProbe);
  const parsed = parseRequirement(requirement);
  if (!parsed || !kindOf(parsed)) return false;
  const keys = parsed.kind === 'tool' ? Object.keys(readCache(ctx.stateDir)).filter((k) => k.startsWith(`${requirement}@`)) : [requirement];
  if (keys.length === 0) return false;
  mergeIntoCache(ctx.stateDir, Object.fromEntries(keys.map((key) => [key, { ok: false, reason: 'failed in use', at: ctx.now() }])));
  return true;
}
