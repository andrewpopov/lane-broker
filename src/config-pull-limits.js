import { isPlainObject } from './config-overlays.js';

/** The `lanePull` limits `validateLanePull` checks: the queued timeouts and, PKG-723, the fallback a runner under bosun uses without a live grant. */
export function validatePullLimits(pull, sourcePath, assert) {
  assert(pull.queuedTimeoutMs === undefined || (Number.isInteger(pull.queuedTimeoutMs) && pull.queuedTimeoutMs > 0), `${sourcePath}: "lanePull.queuedTimeoutMs" must be a positive integer`);
  if (pull.queuedTimeoutMsByLane !== undefined) {
    assert(isPlainObject(pull.queuedTimeoutMsByLane), `${sourcePath}: "lanePull.queuedTimeoutMsByLane" must be an object of lane name to milliseconds`);
    for (const [lane, ms] of Object.entries(pull.queuedTimeoutMsByLane)) assert(Number.isInteger(ms) && ms > 0, `${sourcePath}: "lanePull.queuedTimeoutMsByLane.${lane}" must be a positive integer`);
  }
  if (pull.budgetFallback !== undefined) {
    const fallback = pull.budgetFallback;
    assert(isPlainObject(fallback), `${sourcePath}: "lanePull.budgetFallback" must be an object with optional "cpuCores" and "memoryBytes"`);
    assert(fallback.cpuCores === undefined || (Number.isFinite(fallback.cpuCores) && fallback.cpuCores >= 0.25), `${sourcePath}: "lanePull.budgetFallback.cpuCores" must be a number of 0.25 or more`);
    assert(fallback.memoryBytes === undefined || (Number.isInteger(fallback.memoryBytes) && fallback.memoryBytes > 0), `${sourcePath}: "lanePull.budgetFallback.memoryBytes" must be a positive integer`);
  }
}
