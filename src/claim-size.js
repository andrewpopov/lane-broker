import { execFileSync } from 'node:child_process';
import { paths, stateHome } from './state.js';
import { MIN_CPU_GRANT_CORES } from './cpu-limit.js';
import { capUnapprovedCpu, detectResourceCapacity, resolveTicketResources } from './resources.js';
import { scrubbedGitEnv } from './remote-manifest.js';
import { readHistoryRows } from './suggest.js';
import { listLeases } from './lease.js';
import { enforcementAvailable, resolveClasses } from './classes.js';
import { fmtMB } from './memory.js';
import { localMemoryBudgetBytes, memoryCapBytes, rightSizedCpuCores, rightSizedMemoryBytes } from './right-size.js';

/** BRAIN-552: the approval a parsed committed `.lane-broker.json` gives `lane`. An explicit lane with no cpuCores claims its weight, as resolveTicketResources does. */
function laneApprovalFrom(committed, lane) {
  const declared = committed?.lanes && Object.prototype.hasOwnProperty.call(committed.lanes, lane) ? committed.lanes[lane] : null;
  if (declared === null || typeof declared !== 'object') return { ceiling: null, reason: `lane "${lane}" is not declared in the committed .lane-broker.json` };
  const ceiling = declared.cpuCores ?? declared.weight;
  return Number.isFinite(ceiling) ? { ceiling, reason: `the committed .lane-broker.json declares lane "${lane}" at cpu ${ceiling}` } : { ceiling: null, reason: `lane "${lane}" declares no cpu in the committed .lane-broker.json` };
}

/**
 * BRAIN-552: the cpuCores `lane` declares under `lanes` in the COMMITTED `.lane-broker.json`, or why it is not approved. When the config
 * came from the default branch (BRAIN-713) that text is the committed one; otherwise `git show HEAD:` (never the working tree).
 */
function committedLaneApproval(checkoutRoot, lane, configSource) {
  if (configSource.from === 'default-branch') return laneApprovalFrom(JSON.parse(configSource.text), lane);
  if (!checkoutRoot) return { ceiling: null, reason: 'there is no git checkout' };
  let committed;
  try {
    committed = JSON.parse(
      execFileSync('git', ['show', 'HEAD:.lane-broker.json'], { cwd: checkoutRoot, encoding: 'utf8', env: scrubbedGitEnv(), stdio: ['ignore', 'pipe', 'ignore'], timeout: 5000 }),
    );
  } catch {
    return { ceiling: null, reason: 'there is no committed .lane-broker.json' };
  }
  return laneApprovalFrom(committed, lane);
}

/** PKG-716: what this machine could ever admit for this lane (a sim lane is also held to the active sim memory cap). */
function localBudgetFor(resolved, globalCfg) {
  const classes = resolveClasses(globalCfg, null);
  return localMemoryBudgetBytes({
    host: detectResourceCapacity(),
    memoryReserveBytes: globalCfg.memoryReserveBytes,
    heldLeases: listLeases(stateHome()),
    simCapBytes: resolved.class === 'sim' && enforcementAvailable(classes) ? classes.sim.capMemoryBytes : null,
  });
}

/**
 * PKG-716: turns the lane, the run's options and history into the claim. Returns `{ resources, declaredResources, minCpuCores }`
 * (`minCpuCores` is the elastic floor after the unapproved-CPU cap), or `{ exitCode }` for a claim no quota can express.
 * `remote`: the run is remote-eligible. `pinned`: it asks for certain machines. `inheritedMemoryBytes`: the memory of the live lease
 * this run nests in (null when there is none): a nested run with no `--memory` reserves at most that, and learns nothing.
 */
export function resolveClaim({ weight, cpuOverride, minCpuOverride, memoryOverride, resolved, globalCfg, exclusive, runnerIntake, checkoutRoot, remote, dispatchOnly, pinned, inheritedMemoryBytes = null }) {
  // an exclusive claims the whole budget, so an elastic floor means nothing
  const requestedMinCpuCores = exclusive ? undefined : minCpuOverride ?? resolved.minCpuCores ?? undefined;
  // BRAIN-552: client side only. A runner (configRoot) takes the cores the submitting client already capped, from a snapshot with no git;
  // an exclusive claims the whole budget by design, so it is not capped here.
  let requestedCpuCores = cpuOverride ?? resolved.cpuCores ?? weight;
  // an unset cpuCores resolves to weight, so a weight under the minimum grant is a CPU claim no quota can express
  if (!exclusive && requestedCpuCores < MIN_CPU_GRANT_CORES) {
    process.stderr.write(`lane run: --weight must be >= ${MIN_CPU_GRANT_CORES} when it is the CPU claim (no --cpu or cpuCores; got ${weight})\n`);
    return { exitCode: 2 };
  }
  let cappedMinCpuCores = requestedMinCpuCores;
  if (!runnerIntake && !exclusive) {
    const approval = committedLaneApproval(checkoutRoot, resolved.lane, resolved.configSource);
    const cap = capUnapprovedCpu({
      cpuCores: requestedCpuCores,
      minCpuCores: requestedMinCpuCores,
      approvedCeiling: approval.ceiling,
      maxUnapprovedCpuCores: globalCfg.maxUnapprovedCpuCores,
    });
    if (cap.capped) {
      process.stderr.write(
        `lane run: cpu ${requestedCpuCores} -> ${cap.cpuCores} (lane "${resolved.lane}": ${approval.reason}; maxUnapprovedCpuCores ${globalCfg.maxUnapprovedCpuCores})\n`,
      );
      requestedCpuCores = cap.cpuCores;
      cappedMinCpuCores = cap.minCpuCores;
    }
  }
  const declaredResources = resolveTicketResources({
    weight,
    cpuCores: requestedCpuCores,
    minCpuCores: cappedMinCpuCores,
    memoryBytes: memoryOverride ?? resolved.memoryBytes,
    defaultMemoryBytesPerWeight: globalCfg.defaultMemoryBytesPerWeight,
  });
  const nested = inheritedMemoryBytes !== null;
  // BRAIN-550: an explicit --cpu is the caller's own claim, and an exclusive claims the whole budget; neither is right-sized.
  // PKG-716: nor is an explicit --memory, a runner's intake (it takes the submitter's figures) or a nested run.
  const learning = globalCfg.rightSizeFromHistory && resolved.rightSize && !exclusive;
  const learnCpu = learning && cpuOverride === undefined;
  const learnMemory = learning && memoryOverride === undefined && !runnerIntake && !nested;
  const rows = learnCpu || learnMemory ? readHistoryRows(paths(stateHome()).history) : [];
  const lane = resolved.configLane ?? resolved.lane;
  const rightSized = learnCpu ? rightSizedCpuCores(rows, { repoId: resolved.repoId, lane, declared: declaredResources.cpuCores, floor: declaredResources.minCpuCores ?? 1 }) : null;
  const cpuCores = rightSized && rightSized.cpuCores < declaredResources.cpuCores ? rightSized.cpuCores : declaredResources.cpuCores;
  let memoryBytes = declaredResources.memoryBytes;
  // a nested run uses its parent's reservation, which may now be smaller than the declared one; an explicit --memory is still compared with it
  if (nested && memoryOverride === undefined) memoryBytes = Math.min(memoryBytes, inheritedMemoryBytes);
  const learned = learnMemory ? rightSizedMemoryBytes(rows, { repoId: resolved.repoId, lane }) : null;
  if (learned) {
    const declared = declaredResources.memoryBytes;
    // the cap is never below the declared value, so it only matters (and the host is only measured) for a raise
    memoryBytes = learned.memoryBytes <= declared
      ? learned.memoryBytes
      : Math.min(learned.memoryBytes, memoryCapBytes(rows, {
        repoId: resolved.repoId,
        lane,
        declared,
        cpuCores: Math.ceil(declaredResources.minCpuCores !== undefined ? Math.min(cpuCores, declaredResources.minCpuCores) : cpuCores),
        remote,
        localBudget: dispatchOnly ? null : localBudgetFor(resolved, globalCfg),
        pinned,
      }));
    if (memoryBytes !== declared) process.stderr.write(`lane run: memory ${fmtMB(declared)} -> ${fmtMB(memoryBytes)} (history, ${learned.runs} runs)\n`);
  }
  const resources =
    cpuCores === declaredResources.cpuCores && memoryBytes === declaredResources.memoryBytes
      ? declaredResources
      : resolveTicketResources({ weight, cpuCores, minCpuCores: declaredResources.minCpuCores, memoryBytes });
  return { resources, declaredResources, minCpuCores: cappedMinCpuCores };
}
