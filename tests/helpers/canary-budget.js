import { AsyncLocalStorage } from 'node:async_hooks';

/**
 * The wait budget of a break-it test (a canary): inside `inCanary` every test wait gives up after CANARY_WAIT_MS (before the time scale), so
 * a "this never happens" failure is seen in seconds, not at the full limit. Outside it no limit changes. No import of ../helpers.js: no cycle.
 */
export const CANARY_WAIT_MS = 5_000;

const storage = new AsyncLocalStorage();

/** Runs `run` as a canary: its waits, and those of everything it starts, take the short budget. */
export function inCanary(run) {
  return storage.run(true, run);
}

/** Runs `run` with the full limits even inside a canary: for a setup wait the removed guard does not touch, which must not end the canary early. */
export function outsideCanaryBudget(run) {
  return storage.run(false, run);
}

export function inCanaryNow() {
  return storage.getStore() === true;
}

/** The unscaled limit a wait uses: `ms` capped at the canary budget inside a canary, `ms` itself outside. Scale the result as before. */
export function waitBudget(ms) {
  return inCanaryNow() ? Math.min(ms, CANARY_WAIT_MS) : ms;
}

/**
 * For a wait whose limit is not scaled outside a canary: `ms` outside, and inside the budget times `scale`, never above `ms`. A slow
 * machine still gets longer in a canary, and the guarded scenario keeps its exact limit.
 */
export function canaryOnlyScaledMs(ms, scale) {
  return inCanaryNow() ? Math.min(ms, Math.ceil(waitBudget(ms) * scale)) : ms;
}
