/** The checks of how a held lease's processors are counted: BRAIN-354's `settledDemand*` and, PKG-735, `cpuLearning`. `assert` is config.js's. */
export function validateDemand(cfg, sourcePath, assert) {
  assert(typeof cfg.settledDemandEnabled === 'boolean', `${sourcePath}: "settledDemandEnabled" must be a boolean`);
  assert(Number.isFinite(cfg.settledDemandSettleMs) && cfg.settledDemandSettleMs >= 0, `${sourcePath}: "settledDemandSettleMs" must be a non-negative number`);
  assert(Number.isFinite(cfg.settledDemandWindowMs) && cfg.settledDemandWindowMs > 0, `${sourcePath}: "settledDemandWindowMs" must be a positive number`);
  assert(Number.isFinite(cfg.settledDemandHeadroom) && cfg.settledDemandHeadroom >= 1, `${sourcePath}: "settledDemandHeadroom" must be a number >= 1`);
  assert(
    Number.isFinite(cfg.settledDemandFloorFraction) && cfg.settledDemandFloorFraction >= 0 && cfg.settledDemandFloorFraction <= 1,
    `${sourcePath}: "settledDemandFloorFraction" must be a number in [0, 1]`,
  );
  assert(cfg.cpuLearning === 'off' || cfg.cpuLearning === 'on', `${sourcePath}: "cpuLearning" must be "off" or "on"`);
}
