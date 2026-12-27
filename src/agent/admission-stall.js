import { ensureStateDirs, paths, readJsonSafe } from '../state.js';
import { ADMISSION_LOG_REFRESH_MS } from '../admission.js';

/** The local scheduler polls a waiting head every 5 s; 60 consecutive denials is the 5 minutes after which a pull claim goes back to the shared queue. */
export const ADMISSION_POLL_MS = 5000;
export const RESOURCE_DENIAL_PASSES = 60;
export const RESOURCE_DENIAL_RELEASE_MS = ADMISSION_POLL_MS * RESOURCE_DENIAL_PASSES;

/** What local admission's latest decision for the broker ticket `localId` denied it for, `'memory'` (also when CPU said no too), `'cpu'` or null; admission-last.json refreshes an unchanged denial every `ADMISSION_LOG_REFRESH_MS`. */
export function resourceDeniedNow(localId, { root = ensureStateDirs().root, now = Date.now() } = {}) {
  const entry = readJsonSafe(paths(root).admissionLast)?.[localId];
  if (!(now - entry?.at < 2 * ADMISSION_LOG_REFRESH_MS)) return null;
  if (entry.memoryDenied === true) return 'memory';
  return entry.cpuDenied === true ? 'cpu' : null;
}

/** How long each execution has been denied without a pause; a pass that is not denied starts it over. */
export class DenialStreak {
  #since = new Map();

  constructor({ releaseMs = RESOURCE_DENIAL_RELEASE_MS } = {}) {
    this.releaseMs = releaseMs;
  }

  /** True once `execId` has been denied on every observation for `releaseMs`. */
  observe(execId, denied, now) {
    if (!denied) {
      this.#since.delete(execId);
      return false;
    }
    if (!this.#since.has(execId)) this.#since.set(execId, now);
    return now - this.#since.get(execId) >= this.releaseMs;
  }

  forget(execId) {
    this.#since.delete(execId);
  }
}
