import { AsyncLocalStorage } from 'node:async_hooks';

/**
 * PKG-778: inside a break-it test (a canary: the scenario against code with one guard removed) a wait that never comes true proves the
 * guard as well after 5 s as after its full limit, so every wait there gives up after `CANARY_WAIT_MS` (times the machine's time scale).
 * The flag lives in an AsyncLocalStorage, so it holds for exactly the canary's own async work and never leaks into a test that runs beside it.
 * No import of tests/helpers.js: that module imports this one.
 */
export const CANARY_WAIT_MS = 5_000;

const canary = new AsyncLocalStorage();

/** Runs `run` as a canary: every wait it starts, at any depth, takes the short budget. */
export function inCanary(run) {
  return canary.run(true, run);
}

/** Runs `run` outside the canary budget: for a setup wait inside a canary whose timeout would otherwise end the scenario at an earlier step. */
export function outsideBudget(run) {
  return canary.exit(run);
}

export function isCanary() {
  return canary.getStore() === true;
}

/** The limit for a wait whose caller scales it afterwards (`scaledMs(waitBudget(ms))`): at most `CANARY_WAIT_MS` inside a canary, `ms` outside. */
export function waitBudget(ms) {
  return isCanary() ? Math.min(ms, CANARY_WAIT_MS) : ms;
}

/**
 * The limit for a wait whose `ms` is used as given, unscaled: outside a canary `ms` itself; inside one at most `CANARY_WAIT_MS` times
 * `scale` (pass `timeScale()`), so a slow machine still gets longer there without any normal wait changing.
 */
export function unscaledWaitBudget(ms, scale) {
  return isCanary() ? Math.min(ms, Math.ceil(CANARY_WAIT_MS * scale)) : ms;
}
