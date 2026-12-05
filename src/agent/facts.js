import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { EXECUTABLE_NAME_RE, isOnPath } from '../runner-readiness.js';
import { atomicWriteFile, readJsonSafe, stateHome } from '../state.js';
import { scrubbedGitEnv } from '../remote-manifest.js';
import { aliasOf } from '../ssh-hosts.js';

// BRAIN-2074: the `requires` grammar (README, "Requirement grammar") and the runner-side facts that answer it.

export const DEFAULT_REPO_OWNER = 'andrewpopov';
export const DEFAULT_PROBE_BUDGET = 4;
export const MAX_REQUIREMENTS = 256;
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

const onPathAnswer = (name, ctx) => (isOnPath(name, ctx.envPath) ? { ok: true } : { ok: false, reason: `${name} not on PATH` });

const probeToolVersion = (parsed, ctx) => {
  const onPath = onPathAnswer(parsed.name, ctx);
  if (!onPath.ok) return onPath;
  const res = ctx.exec(parsed.name, VERSION_ARGV[parsed.name] ?? ['--version'], { timeoutMs: TOOL_PROBE_TIMEOUT_MS, env: { PATH: ctx.envPath } });
  const have = res.error ? null : parseVersion(`${res.stdout}\n${res.stderr}`);
  if (!have) return { ok: false, reason: `${parsed.name} reports no version${res.error ? ` (${res.error})` : ''}` };
  return atLeast(have, parsed.min) ? { ok: true } : { ok: false, reason: `${parsed.name} ${showVersion(have)} is below ${showVersion(parsed.min)}` };
};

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

const probeRepoRead = (parsed, ctx) => {
  const url = `git@${aliasOf(parsed.repo)}:${parsed.owner ?? ctx.repoOwner}/${parsed.repo}.git`;
  const env = { ...ctx.gitEnv(), GIT_TERMINAL_PROMPT: '0', GIT_SSH_COMMAND: 'ssh -o BatchMode=yes -o ConnectTimeout=10' };
  const res = ctx.exec('git', ['ls-remote', '--exit-code', url, 'HEAD'], { timeoutMs: REPO_PROBE_TIMEOUT_MS, env });
  if (res.status === 0 && !res.error) return { ok: true };
  const detail = (res.error ?? res.stderr.trim().split('\n').pop() ?? '').slice(0, 100);
  return { ok: false, reason: `git ls-remote ${aliasOf(parsed.repo)} failed${detail ? `: ${detail}` : ''}` };
};

const KINDS = {
  tool: { probe: probeToolVersion, ttl: () => TOOL_TTL_MS },
  repo: { probe: probeRepoRead, ttl: (entry) => (entry.ok ? REPO_READ_OK_TTL_MS : REPO_READ_FAIL_TTL_MS) },
};
const kindOf = (parsed) => (parsed.kind === 'tool' && parsed.min !== null ? KINDS.tool : parsed.kind === 'repo-read' ? KINDS.repo : null);

const cachePathOf = (stateDir) => path.join(stateDir, 'facts.json');

function readCache(stateDir) {
  const raw = readJsonSafe(cachePathOf(stateDir));
  const entries = raw && typeof raw === 'object' && !Array.isArray(raw) ? raw : {};
  return Object.fromEntries(Object.entries(entries).filter(([, e]) => e && typeof e.ok === 'boolean' && Number.isFinite(e.at)));
}

function writeCache(stateDir, cache) {
  try {
    atomicWriteFile(cachePathOf(stateDir), `${JSON.stringify(cache)}\n`);
  } catch {
    // an unwritable cache only costs a re-probe next cycle
  }
}

function context(opts) {
  const env = opts.env ?? process.env;
  return {
    stateDir: opts.stateDir ?? stateHome(),
    envPath: opts.envPath ?? env.PATH ?? '',
    now: opts.now ?? Date.now,
    exec: opts.exec ?? execProbe,
    env,
    home: opts.home ?? os.homedir(),
    platform: opts.platform ?? process.platform,
    arch: opts.arch ?? process.arch,
    repoOwner: opts.repoOwner ?? DEFAULT_REPO_OWNER,
    gitEnv: opts.gitEnv ?? scrubbedGitEnv,
    budget: opts.budget ?? DEFAULT_PROBE_BUDGET,
  };
}

const answer = (kind, parsed, ctx) => {
  if (kind === 'os') return parsed.value === ctx.platform ? { ok: true } : { ok: false, reason: `os is ${ctx.platform}` };
  if (kind === 'arch') return parsed.value === ctx.arch ? { ok: true } : { ok: false, reason: `arch is ${ctx.arch}` };
  return null;
};

// Probes that spawn a process (versioned tools, repo-read) are cached and share `budget` per call: never-probed and longest-expired first, so a long list rotates; the rest keep a stale answer.
export function evaluate(requirements, opts = {}) {
  const ctx = context(opts);
  const satisfied = [];
  const unmet = {};
  const cache = readCache(ctx.stateDir);
  const pending = [];
  const settle = (req, result) => (result.ok ? satisfied.push(req) : (unmet[req] = result.reason ?? 'unmet'));
  for (const req of [...new Set(Array.isArray(requirements) ? requirements.slice(0, MAX_REQUIREMENTS) : [])]) {
    try {
      const parsed = parseRequirement(req);
      if (!parsed) { unmet[String(req).slice(0, MAX_REQUIREMENT_LENGTH)] = 'not a requirement this runner understands'; continue; }
      if (parsed.kind === 'bare') { settle(req, onPathAnswer(req, ctx)); continue; }
      const fixed = answer(parsed.kind, parsed, ctx);
      if (fixed) { settle(req, fixed); continue; }
      if (parsed.kind === 'browser') { settle(req, probeBrowser(parsed, ctx)); continue; }
      if (parsed.kind === 'tool' && parsed.min === null) { settle(req, onPathAnswer(parsed.name, ctx)); continue; }
      const entry = cache[req];
      if (entry && ctx.now() - entry.at < kindOf(parsed).ttl(entry)) settle(req, entry);
      else pending.push({ req, parsed, entry });
    } catch (err) {
      unmet[String(req).slice(0, MAX_REQUIREMENT_LENGTH)] = `check failed: ${err.message}`;
    }
  }
  pending.sort((a, b) => (a.entry?.at ?? 0) - (b.entry?.at ?? 0) || (a.req < b.req ? -1 : 1));
  let changed = false;
  pending.forEach(({ req, parsed, entry }, i) => {
    if (i >= ctx.budget) return settle(req, entry ?? { ok: false, reason: 'not probed yet (probe budget)' });
    let result;
    try {
      result = kindOf(parsed).probe(parsed, ctx);
    } catch (err) {
      result = { ok: false, reason: `probe failed: ${err.message}` };
    }
    cache[req] = { ok: result.ok, ...(result.ok ? {} : { reason: result.reason }), at: ctx.now() };
    changed = true;
    settle(req, result);
  });
  if (changed) writeCache(ctx.stateDir, cache);
  return { satisfied, unmet };
}

export function invalidate(requirement, opts = {}) {
  const ctx = context(opts);
  const parsed = parseRequirement(requirement);
  if (!parsed || !kindOf(parsed)) return false;
  const cache = readCache(ctx.stateDir);
  cache[requirement] = { ok: false, reason: 'failed in use', at: ctx.now() };
  writeCache(ctx.stateDir, cache);
  return true;
}
