import fs from 'node:fs';
import { execFile, spawnSync } from 'node:child_process';
import { MEMORY_KILLED_REASON } from './reasons.js';

/** BRAIN-651 L1: advertised only when `cpuLimit` is not "off" and this host's probe passed. */
export const CPU_LIMIT_CAPABILITY = 'cpu-limit/1';
export const CPU_LIMIT_MODES = ['off', 'prefer', 'require'];
/** BRAIN-695: "measure" records each lease's cgroup memory peak; "enforce" (a hard MemoryMax) is refused at config load until BRAIN-696. */
export const MEMORY_LIMIT_MODES = ['off', 'measure', 'enforce'];
/** BRAIN-695: advertised when CPU is capped per lease (probe passed, cpuLimit on) and memory is not switched off. */
export const ENFORCED_LEASES_CAPABILITY = 'enforced-leases/1';
export const ENFORCEMENT_UNKNOWN = 'unknown (runner older than 0.62.0)';
export const CPU_LIMIT_UNAVAILABLE = 'CPU_LIMIT_UNAVAILABLE';

const PROBE_TIMEOUT_MS = 10_000;
// A scope created with CPUQuota=100% reads back "100000 100000" (quota period); anything else means the controller did not apply it.
// The same scope reads back the memory controller too (line 2): CPU and memory resolve independently, so a host that delegates only
// `cpu` (pitelite) still enforces CPU. A memory file that cannot be read prints "none".
const READBACK = 'cg="/sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup)"; cat "$cg/cpu.max" 2>/dev/null || echo none; cat "$cg/memory.peak" 2>/dev/null || cat "$cg/memory.current" 2>/dev/null || echo none';
// systemd >= 259 expands $VAR in scope command arguments; --expand-environment=no keeps lane argv byte-for-byte. A systemd that does not know the flag
// (< 254) never expands either, so the probe retries without it when systemd-run rejects exactly that option, and callers then omit it. Probe results
// carry `expandFlag: false` only in that case; absent means "pass the flag".
const EXPAND_FLAG = '--expand-environment=no';
const REJECTED_EXPAND_FLAG = /unrecognized option '--expand-environment/;
// PKG-715: without `continue`, a user manager whose OOMPolicy is `stop` ends the whole run when one helper is killed, so the kill goes unreported.
const OOM_POLICY = 'OOMPolicy=continue';
// An older systemd's refusal text is assumed, not observed, so only the property name is matched.
const REJECTED_OOM_POLICY = /OOMPolicy/;
const PROBE_ARGV = (expandFlag, oomPolicy) => ['systemd-run', '--user', '--scope', ...(expandFlag ? [EXPAND_FLAG] : []), '-p', 'CPUQuota=100%', '-p', 'MemoryAccounting=yes', ...(oomPolicy ? ['-p', OOM_POLICY] : []), '--quiet', 'sh', '-c', READBACK];
const rejectsExpandFlag = (res) => res.status !== 0 && REJECTED_EXPAND_FLAG.test(String(res.stderr ?? ''));
const rejectsOomPolicy = (res) => res.status !== 0 && REJECTED_OOM_POLICY.test(String(res.stderr ?? ''));
/** Whether a probe result says to pass `--expand-environment=no`: yes unless the probe saw the host reject it. */
export const expandFlagOf = (probe) => probe?.expandFlag !== false;

export class CpuLimitUnavailableError extends Error {
  constructor(reason, requirement = 'cpuLimit is "require"') {
    super(`${CPU_LIMIT_UNAVAILABLE}: ${requirement} but this host cannot enforce a CPU quota (${reason})`);
    this.name = 'CpuLimitUnavailableError';
    this.code = CPU_LIMIT_UNAVAILABLE;
    this.reason = reason;
  }
}

const defaultExec = (file, args) => spawnSync(file, args, { encoding: 'utf8', timeout: PROBE_TIMEOUT_MS });

/**
 * Can the broker's own user create a transient systemd scope with CPUQuota, and does the cgroup show it applied? Independently, can that
 * scope's memory accounting be read? Returns `{cpu: {available, reason}, memory: {available, reason}}`, plus `expandFlag: false` when the host rejects `--expand-environment=no`
 * and `oomPolicy: false` when it rejects `OOMPolicy`.
 * The readback runs INSIDE the scope (it is gone once its process exits). `exec(file, args)` returns spawnSync's shape.
 */
export function probeCgroupControllers({ platform = process.platform, exec = defaultExec } = {}) {
  const both = (reason) => ({ cpu: { available: false, reason }, memory: { available: false, reason } });
  if (platform !== 'linux') return both('unsupported-platform');
  let expandFlag = true;
  let oomPolicy = true;
  let res;
  for (;;) {
    const [file, ...args] = PROBE_ARGV(expandFlag, oomPolicy);
    res = exec(file, args);
    if (expandFlag && rejectsExpandFlag(res)) expandFlag = false;
    else if (oomPolicy && rejectsOomPolicy(res)) oomPolicy = false;
    else break;
  }
  const flagged = { ...(expandFlag ? {} : { expandFlag: false }), ...(oomPolicy ? {} : { oomPolicy: false }) };
  if (res.error) return both(res.error.code === 'ENOENT' ? 'systemd-run-missing' : `systemd-run-failed: ${res.error.message}`);
  if (res.status !== 0) {
    const detail = String(res.stderr ?? '').trim().split('\n')[0];
    return both(`systemd-run-exit-${res.status}${detail ? `: ${detail}` : ''}`);
  }
  const [cpuLine = '', memoryLine = ''] = String(res.stdout ?? '').trim().split('\n').map((line) => line.trim());
  const match = /^(\d+) (\d+)$/.exec(cpuLine);
  return {
    cpu: !match || match[1] !== match[2] ? { available: false, reason: `cpu-max-not-applied: ${cpuLine || 'empty readback'}` } : { available: true, reason: 'ok' },
    memory: /^\d+$/.test(memoryLine) ? { available: true, reason: 'ok' } : { available: false, reason: `memory-not-readable: ${memoryLine || 'empty readback'}` },
    ...flagged,
  };
}

/** The CPU half of `probeCgroupControllers`: `{available, reason}` (plus `expandFlag: false` when the host rejects the flag). */
export const probeCpuLimit = (deps = {}) => {
  const { cpu, expandFlag } = probeCgroupControllers(deps);
  return expandFlag === false ? { ...cpu, expandFlag } : cpu;
};

/**
 * PKG-562: the `infraError` a runner can vouch for. `systemd-run` can exit non-zero before it reaches the command, so a red that ran in a scope,
 * or one from a supervisor that does not say (`cpuScoped` absent), proves neither value and carries none. Exits 126 and 127 are also what `nice` returns for a command it could not start.
 */
export function infraEvidence({ error, startedAt, exit, signal, cpuScoped, reason }) {
  // PKG-715: a submitter too old to relay `memory-killed` still relays this, so it never refuses a memory kill as known red
  if (error !== undefined || !Number.isFinite(startedAt) || reason === MEMORY_KILLED_REASON) return { infraError: true };
  const wrapperMayHaveFailed = cpuScoped !== false || exit === 126 || exit === 127;
  return (exit === 0 && !signal) || !wrapperMayHaveFailed ? { infraError: false } : {};
}

/** The transient scope's unit name for a lease: deterministic, so a later stop (BRAIN-651 L3) never has to discover it. */
export const cpuScopeUnit = (leaseId) => `lane-${leaseId}.scope`;

/** The smallest CPU grant, in cores, a quota can express (1%): below it a quota would have to exceed the grant. */
export const MIN_CPU_GRANT_CORES = 0.01;

/** The quota for `cores` booked cores: the exact percent (systemd accepts e.g. 150%), floored so it never exceeds the grant. */
export function cpuQuotaPercent(cores) {
  const percent = Math.floor(cores * 100 + 1e-9); // 0.29 * 100 is 28.999999999999996: the epsilon absorbs float error, never a real fraction of a percent
  if (!(percent >= 1)) throw new Error(`cpuQuotaPercent: a grant of ${cores} cores is below the ${MIN_CPU_GRANT_CORES}-core minimum (1%)`);
  return percent;
}

/** The argv that runs `argv` in its own scope capped at `grantCores` cores (named `unit` when given; `measureMemory` turns memory accounting on, with no cap). A `null` grant makes a scope for lifetime only, with no quota. `expandFlag: false` (a host that rejects the flag) omits `--expand-environment=no`. A measured scope also sets `OOMPolicy=continue` unless `oomPolicy: false`. Spawns nothing. */
export function cpuLimitArgv(grantCores, argv, { unit, measureMemory = false, expandFlag = true, oomPolicy = true } = {}) {
  const uncapped = grantCores === null;
  if (!uncapped && (!Number.isFinite(grantCores) || grantCores <= 0)) throw new Error(`cpuLimitArgv: grantCores must be positive and finite, got ${grantCores}`);
  return ['systemd-run', '--user', '--scope', ...(expandFlag ? [EXPAND_FLAG] : []), ...(unit ? [`--unit=${unit}`] : []), ...(uncapped ? [] : ['-p', `CPUQuota=${cpuQuotaPercent(grantCores)}%`]), ...(measureMemory ? ['-p', 'MemoryAccounting=yes', ...(oomPolicy ? ['-p', OOM_POLICY] : [])] : []), '--quiet', '--collect', '--', ...argv];
}

/** A pull agent's `remote-exec` supervisor scope: deterministic per execution, and a name systemd accepts. */
export const supervisorScopeUnit = (execId) => `lane-exec-${execId.replace(/[^A-Za-z0-9:_.-]/g, '-')}`;

/**
 * What to spawn for a pull agent's `remote-exec` supervisor. When `scope.available` (a `probeCpuLimit` or `probeLifetimeScope` result) it runs in its own transient user scope with
 * no quota, so it lives under `user@UID.service` and outlives the agent's cgroup; `systemd-run --scope` execs in place, so the spawned pid is the supervisor's.
 * Otherwise the bare command. Returns `{cmd, args, scoped}`.
 */
export function supervisorLaunch(execId, argv, scope) {
  if (!scope.available) return { cmd: argv[0], args: argv.slice(1), scoped: false };
  const [cmd, ...args] = cpuLimitArgv(null, argv, { unit: supervisorScopeUnit(execId), expandFlag: expandFlagOf(scope) });
  return { cmd, args, scoped: true };
}

/** `systemd-run --user` reaches the user manager through XDG_RUNTIME_DIR, which a supervisor's minimal environment (bosun gives PATH, HOME, LANG, TZ) lacks. Returns what to add to `env`, or nothing. Set whether or not the directory exists yet: at boot the user manager may start after the agent. */
export function userManagerEnv(env = process.env, { platform = process.platform, uid = process.getuid?.() } = {}) {
  return platform === 'linux' && uid !== undefined && !env.XDG_RUNTIME_DIR ? { XDG_RUNTIME_DIR: `/run/user/${uid}` } : {};
}

const defaultAsyncExec = (file, args, options) => new Promise((resolve) => {
  execFile(file, args, { encoding: 'utf8', timeout: PROBE_TIMEOUT_MS, ...options }, (error, stdout, stderr) => resolve({ error, status: error ? (typeof error.code === 'number' ? error.code : null) : 0, stdout, stderr }));
});

/**
 * Can this user start a lifetime-only transient scope that lands under its user manager (`user@UID.service`), outside the caller's own cgroup?
 * Asynchronous, so a slow `systemd-run` never stalls the agent's loop. The readback runs inside the scope. Returns `{available, reason}`.
 */
export async function probeLifetimeScope({ platform = process.platform, exec = defaultAsyncExec, env = { ...process.env, ...userManagerEnv(process.env, { platform }) } } = {}) {
  if (platform !== 'linux') return { available: false, reason: 'unsupported-platform' };
  const launch = (expandFlag) => { const [file, ...args] = cpuLimitArgv(null, ['sh', '-c', 'cat /proc/self/cgroup'], { expandFlag }); return exec(file, args, { env }); };
  let res = await launch(true);
  const expandFlag = !rejectsExpandFlag(res);
  if (!expandFlag) res = await launch(false);
  const flagged = expandFlag ? {} : { expandFlag: false };
  const detail = String(res.stderr ?? '').trim().split('\n')[0];
  if (res.error && res.status === null) return { available: false, reason: res.error.code === 'ENOENT' ? 'systemd-run-missing' : `systemd-run-failed: ${res.error.message}` };
  if (res.status !== 0) return { available: false, reason: `systemd-run-exit-${res.status}${detail ? `: ${detail}` : ''}` };
  const path = String(res.stdout ?? '').split('\n').find((line) => line.startsWith('0::'))?.slice(3).trim() ?? '';
  return /\/user@\d+\.service\//.test(path) ? { available: true, reason: 'ok', ...flagged } : { available: false, reason: `scope-not-under-user-manager: ${path || 'empty readback'}` };
}

/** Execution is distinct from admission: an exclusive reservation is never reduced by this ceiling. */
export function resolveExecutionCpuCores(grantedCpuCores, maxExecutionCpuCores) {
  if (maxExecutionCpuCores === undefined) return grantedCpuCores;
  if (!Number.isInteger(maxExecutionCpuCores) || maxExecutionCpuCores <= 0) throw new Error('maxExecutionCpuCores must be a positive integer');
  if (!Number.isFinite(grantedCpuCores) || grantedCpuCores <= 0) throw new CpuLimitUnavailableError('no usable CPU grant', 'maxExecutionCpuCores was requested');
  return Math.min(grantedCpuCores, maxExecutionCpuCores);
}

/**
 * BRAIN-651 L2: spawn a lane's child with `spawnFn`, inside a CPUQuota scope when `resolved` (resolveCpuLimit's shape) says the mode
 * is on and the probe passed, on Linux. `systemd-run --scope` execs the command in place, so the pid, process group, stdio, cwd, env and
 * exit status are the bare command's. The quota is the exact booked allocation (BRAIN-695: a fractional grant is no longer rounded up).
 * `resolved.memory.available` additionally turns on memory accounting so the heartbeat can read the scope's peak. Returns `{child, unit}`; `unit` is null when nothing was wrapped.
 */
export function spawnInCpuScope(spawnFn, { resolved, platform = process.platform, leaseId, grantCores, requireQuota = false, cmd, args, options }) {
  const grantTooSmall = Number.isFinite(grantCores) && grantCores > 0 && grantCores < MIN_CPU_GRANT_CORES;
  const enforce = platform === 'linux' && resolved?.mode !== 'off' && resolved?.available === true && Number.isFinite(grantCores) && grantCores >= MIN_CPU_GRANT_CORES;
  const unenforceable = () => new CpuLimitUnavailableError(grantTooSmall ? `grant of ${grantCores} cores is below the ${MIN_CPU_GRANT_CORES}-core minimum` : resolved?.reason ?? 'unsupported-platform', 'maxExecutionCpuCores was requested');
  if (requireQuota && !enforce) throw unenforceable();
  if (grantTooSmall && resolved?.mode === 'require') throw unenforceable();
  if (!enforce) return { child: spawnFn(cmd, args, options), unit: null };
  const unit = cpuScopeUnit(leaseId);
  const [file, ...wrapped] = cpuLimitArgv(grantCores, [cmd, ...args], { unit, measureMemory: resolved.memory?.available === true, expandFlag: expandFlagOf(resolved), oomPolicy: resolved.oomPolicy });
  return { child: spawnFn(file, wrapped, options), unit };
}

/**
 * `{mode, available, reason, memory: {mode, available, reason}}` for status and remote-probe: the CPU result on top, the memory controller's
 * beside it (`cfg.memoryLimit`; absent counts as "off"). Mode "off" never runs the probe; one probe serves both controllers.
 */
export function resolveCpuLimit(cfg, deps = {}) {
  const mode = cfg.cpuLimit;
  const memoryMode = cfg.memoryLimit ?? 'off';
  if (mode === 'off') return { mode, available: false, reason: 'off', memory: { mode: memoryMode, available: false, reason: 'off' } };
  const { cpu, memory, expandFlag, oomPolicy } = probeCgroupControllers(deps);
  return { mode, ...cpu, ...(expandFlag === false ? { expandFlag } : {}), ...(oomPolicy === false ? { oomPolicy } : {}), memory: { mode: memoryMode, ...(memoryMode === 'off' ? { available: false, reason: 'off' } : memory) } };
}

/** BRAIN-695: what a lease on this host is held to: `{cpu: "enforced"|"unenforced", memory: "measured"|"off"|"unavailable", reason}`. */
export function enforcementOf(resolved, { platform = process.platform } = {}) {
  const cpu = resolved?.mode !== 'off' && resolved?.available === true ? 'enforced' : 'unenforced';
  const memoryMode = resolved?.memory?.mode ?? 'off';
  const memory = memoryMode === 'off' ? 'off' : cpu === 'enforced' && resolved.memory.available === true ? 'measured' : 'unavailable';
  const reason = platform === 'darwin' ? 'no cgroups on darwin; children get nice only' : cpu === 'unenforced' ? resolved?.reason ?? 'unknown' : memory === 'unavailable' ? resolved.memory.reason : 'ok';
  return { cpu, memory, reason };
}

/** A probe's enforcement as the placement line and `lane status` name it; a runner older than 0.62.0 sends none. */
export function enforcementLabel(enforcement) {
  if (!enforcement || typeof enforcement !== 'object') return ENFORCEMENT_UNKNOWN;
  return `cpu ${enforcement.cpu}, memory ${enforcement.memory}`;
}

/**
 * Startup gate: "require" plus an unavailable probe throws CPU_LIMIT_UNAVAILABLE; "prefer" calls `warn` once and continues
 * (silently on a platform that has no cgroups at all, where nothing can be done about it).
 * Returns the resolved `{mode, available, reason, memory}`.
 */
export function enforceCpuLimitStartup(cfg, { warn = () => {}, ...deps } = {}) {
  const resolved = resolveCpuLimit(cfg, deps);
  if (resolved.mode === 'off' || resolved.available) return resolved;
  if (resolved.mode === 'require') throw new CpuLimitUnavailableError(resolved.reason);
  if (resolved.reason !== 'unsupported-platform') warn(`lane-broker: cpuLimit is "prefer" but CPU quotas are unavailable (${resolved.reason}); running without them\n`);
  return resolved;
}

/** How long a lease release waits for a scope stop before it gives up and releases anyway (BRAIN-651 L3). */
export const CPU_SCOPE_STOP_WAIT_MS = 15_000;
const stopExec = (file, args, timeoutMs = CPU_SCOPE_STOP_WAIT_MS) => spawnSync(file, args, { encoding: 'utf8', timeout: timeoutMs });

/**
 * BRAIN-651 L3: stop a lane's scope, which signals EVERY process in it (a setsid'd grandchild included; KillMode defaults to
 * control-group: SIGTERM, then SIGKILL after the unit's stop timeout) and returns once the scope is empty. A scope that is not
 * loaded has already ended (`--collect` unloads it when its last process exits), so that counts as stopped.
 * `exec(file, args)` returns spawnSync's shape. Returns `{stopped, reason}`.
 */
export function stopCpuScope(unit, { exec = stopExec, timeoutMs } = {}) {
  const res = exec('systemctl', ['--user', 'stop', unit], timeoutMs);
  if (res.error) {
    const reason = res.error.code === 'ENOENT' ? 'systemctl-missing' : res.error.code === 'ETIMEDOUT' ? 'timeout' : `systemctl-failed: ${res.error.message}`;
    return { stopped: false, reason };
  }
  if (res.status === 0) return { stopped: true, reason: 'stopped' };
  const detail = String(res.stderr ?? '').trim().split('\n')[0];
  if (/not loaded|not found/i.test(detail)) return { stopped: true, reason: 'not-loaded' };
  return { stopped: false, reason: `systemctl-exit-${res.status}${detail ? `: ${detail}` : ''}` };
}

/**
 * Stop the scope a lease recorded as `cpuScopeUnit`, before the lease is released. A lease without one (cpuLimit off, macOS)
 * makes no call and returns null. A stop that did not complete is logged through `log` naming the unit, and the caller releases anyway.
 */
export function stopLeaseCpuScope(lease, { exec, timeoutMs, log = () => {} } = {}) {
  const unit = lease?.cpuScopeUnit;
  if (!unit) return null;
  const result = stopCpuScope(unit, { exec, timeoutMs });
  if (!result.stopped) log(`lane-broker-cpu-scope id=${lease.id} unit=${unit} stop-incomplete reason=${result.reason}; releasing the lease anyway\n`);
  return result;
}

const UNIT_CGROUP_UNDER_USER_MANAGER = (uid, unit) => `/sys/fs/cgroup/user.slice/user-${uid}.slice/user@${uid}.service/app.slice/${unit}`;

/** The scope's cgroup directory: from the child's own /proc/<pid>/cgroup (only when it names `unit`, so a child not yet moved into the scope is never mistaken for it), else the user-manager path. */
export function scopeCgroupDir(unit, { pid, uid = process.getuid?.(), readFile = (p) => fs.readFileSync(p, 'utf8'), exists = fs.existsSync } = {}) {
  try {
    const line = readFile(`/proc/${pid}/cgroup`).split('\n').find((l) => l.startsWith('0::'));
    const rel = line?.slice(3).trim();
    if (rel?.endsWith(`/${unit}`)) return `/sys/fs/cgroup${rel}`;
  } catch {
    // process gone or no /proc: fall through to the deterministic path
  }
  const fallback = uid === undefined ? null : UNIT_CGROUP_UNDER_USER_MANAGER(uid, unit);
  return fallback && exists(fallback) ? fallback : null;
}

/**
 * BRAIN-695: a reader of one lease scope's memory peak in bytes. `read()` returns the scope's `memory.peak`, else the running max of its
 * `memory.current`, or null when nothing is readable (scope not yet entered, already collected, no memory controller). It never throws.
 */
export function scopeMemoryPeakTracker(reader) {
  let peak = null;
  let oomKills = null;
  return {
    /** Reads once more and returns the highest value seen so far (null when nothing was ever readable); never throws. */
    sample() {
      try {
        const value = reader?.read() ?? null;
        if (value !== null) peak = Math.max(peak ?? 0, value);
      } catch {
        // best effort: an unreadable scope leaves the previous peak
      }
      try {
        const kills = reader?.oomKills?.() ?? null;
        if (kills !== null) oomKills = Math.max(oomKills ?? 0, kills);
      } catch {
        // PKG-715: a failed kill-count read never costs the peak, and the other way round
      }
      return peak;
    },
    /** PKG-715: the highest `oom_kill` count seen in the scope's `memory.events`, or null when it was never readable. */
    oomKills: () => oomKills,
  };
}

export function scopeMemoryPeakReader(unit, { pid, ...deps } = {}) {
  const readFile = deps.readFile ?? ((p) => fs.readFileSync(p, 'utf8'));
  let dir = null;
  let currentMax = null;
  const num = (file) => {
    try {
      const value = Number(readFile(`${dir}/${file}`).trim());
      return Number.isFinite(value) && value >= 0 ? value : null;
    } catch {
      return null;
    }
  };
  return {
    read() {
      try {
        dir ??= scopeCgroupDir(unit, { pid, ...deps });
        if (!dir) return null;
        const peak = num('memory.peak');
        if (peak !== null) return peak;
        const current = num('memory.current');
        if (current !== null) currentMax = Math.max(currentMax ?? 0, current);
        return currentMax;
      } catch {
        return null;
      }
    },
    /** PKG-715: the count on the `oom_kill ` line of the scope's `memory.events` (not `oom` nor `oom_group_kill`), or null. Never throws. */
    oomKills() {
      try {
        dir ??= scopeCgroupDir(unit, { pid, ...deps });
        if (!dir) return null;
        const line = readFile(`${dir}/memory.events`).split('\n').find((l) => l.startsWith('oom_kill '));
        const value = line?.slice('oom_kill '.length).trim();
        return value !== undefined && /^\d+$/.test(value) ? Number(value) : null;
      } catch {
        return null;
      }
    },
  };
}
