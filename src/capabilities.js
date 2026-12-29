import fs from 'node:fs';
import { fileURLToPath } from 'node:url';
import { ELASTIC_CLAIMS_CAPABILITY } from './resources.js';
import { PRIORITY_CAPABILITY } from './priority.js';
import { ARTIFACTS_CAPABILITY } from './remote-artifacts.js';
import { SNAPSHOT_GZIP_CAPABILITY } from './remote-gzip.js';
import { BLOB_CACHE_CAPABILITY } from './remote-blobs.js';
import { EXCLUSIVE_CAPABILITY } from './exclusive.js';
import { LEASE_CHECK_CAPABILITY } from './lease.js';
import { stateHome } from './state.js';
import { readSchedulerFence } from './fairness.js';
import { loadGlobalConfig, DEFAULT_GLOBAL_CONFIG, isDispatchOnly } from './config.js';
import { CLASSES_CAPABILITY, resolveClasses } from './classes.js';
import { activeLocalLanes } from './local-eligibility.js';
import { CPU_LIMIT_CAPABILITY, ENFORCED_LEASES_CAPABILITY, resolveCpuLimit, enforcementOf } from './cpu-limit.js';

export const EXECUTION_CEILING_CAPABILITY = 'execution-cpu-ceiling/1';
export const SIM_SAFE_BACKFILL_CAPABILITY = 'sim-safe-backfill/1';
export const LANE_AGING_CAPABILITY = 'lane-aging/1';
export const GROUP_REAP_CAPABILITY = 'group-reap/1';
// BRAIN-436: `lane remote-withdraw`, the irreversible take-back of a ticket still queued on this runner.
export const REMOTE_WITHDRAW_CAPABILITY = 'remote-withdraw/1';
// BRAIN-462: attempt records carry the submitter's logPath and cwd.
export const ATTEMPT_LOGPATH_CAPABILITY = 'attempt-logpath/1';
// BRAIN-520: `lane drain`/`undrain`; a probe may carry `remoteDrain`. Informational: selection keys off the probe field.
export const REMOTE_DRAIN_CAPABILITY = 'remote-drain/1';
// BRAIN-518: `lane priority` re-tiers a ticket still queued on this runner; a submitter checks this before sending one.
// BRAIN-634: advertised only while the global config sets `localExecution: "refused"`.
export const DISPATCH_ONLY_CAPABILITY = 'dispatch-only/1';
// BRAIN-700: `lane run --no-reuse` answers nothing from history (neither a cached pass nor a known-red refusal).
export const REUSE_GREEN_CAPABILITY = 'reuse-green/1';
// PKG-708: `lane run --detach --leave --dispatch-key` ends its supervisor once the queue holds the test; a caller checks this before passing the flag.
export const LEAVE_CAPABILITY = 'leave/1';
export const QUEUE_RETIER_CAPABILITY = 'queue-retier/1';

// BRAIN-597: `lane runner watch|status`, the runner heartbeat feeding runner-unreachable.json.
export const RUNNER_HEARTBEAT_CAPABILITY = 'runner-heartbeat/1';

// TPWR-674: `LANE_BROKER_SCRUB_COMMAND_ENV` strips the listed variables from a locally exec'd command.
export const SCRUB_COMMAND_ENV_CAPABILITY = 'scrub-command-env/1';

// PKG-277: a runner keys `remoteDepsCacheKeyFiles` into the deps cache key; an older one ignores the header field and would key without them.
export const DEPS_KEY_FILES_CAPABILITY = 'deps-key-files/1';

// BRAIN-926: a runner also keys them for a workspace repo whose dependencies have install scripts; an older one keys the whole tree instead.
export const DEPS_KEY_FILES_COVER_CAPABILITY = 'deps-key-files/2';

// BRAIN-894: a runner reads the header's `group`, so shards of one job share one slot of its per-repo high cap.
export const PRIORITY_GROUP_CAPABILITY = 'priority-group/1';

// BRAIN-1198: `lane result <id> --json` reads a finished job's result; a caller probes this before relying on it.
export const RESULT_READ_CAPABILITY = 'result/1';

// BRAIN-1853: `lane doctor --dispatch-only` checks a node's submitter; a caller probes this before running it.
export const DOCTOR_DISPATCH_ONLY_CAPABILITY = 'doctor-dispatch-only/1';

// PKG-702: `--priority urgent` is accepted; an older lane-broker refuses the word, so a caller checks this before sending it.
export const PRIORITY_URGENT_CAPABILITY = 'priority-urgent/1';

/** The ONE list: `lane remote-probe` advertises it and `lane capabilities --json` prints it. */
export const CAPABILITIES = [
  ELASTIC_CLAIMS_CAPABILITY,
  PRIORITY_CAPABILITY,
  PRIORITY_URGENT_CAPABILITY,
  ARTIFACTS_CAPABILITY,
  SIM_SAFE_BACKFILL_CAPABILITY,
  LANE_AGING_CAPABILITY,
  GROUP_REAP_CAPABILITY,
  REMOTE_WITHDRAW_CAPABILITY,
  EXCLUSIVE_CAPABILITY,
  ATTEMPT_LOGPATH_CAPABILITY,
  CLASSES_CAPABILITY,
  REMOTE_DRAIN_CAPABILITY,
  QUEUE_RETIER_CAPABILITY,
  LEASE_CHECK_CAPABILITY,
  RUNNER_HEARTBEAT_CAPABILITY,
  SNAPSHOT_GZIP_CAPABILITY,
  SCRUB_COMMAND_ENV_CAPABILITY,
  REUSE_GREEN_CAPABILITY,
  LEAVE_CAPABILITY,
  DEPS_KEY_FILES_CAPABILITY,
  DEPS_KEY_FILES_COVER_CAPABILITY,
  PRIORITY_GROUP_CAPABILITY,
  RESULT_READ_CAPABILITY,
  DOCTOR_DISPATCH_ONLY_CAPABILITY,
];

/** `CAPABILITIES` plus what depends on this host's config: `blob-cache/1` only while the runner blob store is enabled, `cpu-limit/1` only when `cpuLimit` is not "off" and its probe passed, `enforced-leases/1` on top of that unless `memoryLimit` is "off". */
export function advertisedCapabilities(cfg, cpuLimit = { mode: 'off', available: false }) {
  return [
    ...CAPABILITIES,
    ...(cfg.remoteBlobCache ? [BLOB_CACHE_CAPABILITY] : []),
    ...(cpuLimit.mode !== 'off' && cpuLimit.available ? [CPU_LIMIT_CAPABILITY, EXECUTION_CEILING_CAPABILITY] : []),
    ...(cpuLimit.mode !== 'off' && cpuLimit.available && cfg.memoryLimit !== 'off' ? [ENFORCED_LEASES_CAPABILITY] : []),
  ];
}

/** `lane capabilities --json`: what this install can do and which scheduler/admission mode it is in. */
export function capabilitiesCommand({ root = stateHome() } = {}) {
  const pkg = JSON.parse(fs.readFileSync(fileURLToPath(new URL('../package.json', import.meta.url)), 'utf8'));
  // A config that cannot be read at all reports `classes.valid: false` rather than crashing the probe the rouge gate depends on.
  let cfg;
  try {
    cfg = loadGlobalConfig();
  } catch (err) {
    cfg = { ...DEFAULT_GLOBAL_CONFIG, classesInvalid: err.message };
  }
  const { mode, configHash, stateRoot, valid } = resolveClasses(cfg, root);
  const cpuLimit = resolveCpuLimit(cfg);
  const payload = {
    version: pkg.version,
    capabilities: [...advertisedCapabilities(cfg, cpuLimit), ...(isDispatchOnly(cfg) && activeLocalLanes(cfg).length === 0 ? [DISPATCH_ONLY_CAPABILITY] : [])],
    schedulerMode: readSchedulerFence(root).status === 'valid' ? 'priority' : 'legacy',
    admissionMode: cfg.schedulerMode,
    classes: { mode, configHash, stateRoot, valid },
    cpuLimit,
    enforcement: enforcementOf(cpuLimit),
  };
  process.stdout.write(`${JSON.stringify(payload)}\n`);
  return { exitCode: 0 };
}
