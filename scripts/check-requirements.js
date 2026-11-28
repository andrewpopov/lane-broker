#!/usr/bin/env node
// Preflight for scripts/train-gate.sh: exits 78 (EX_CONFIG, infra to the train: no red line) when a file needs a capability this runner lacks.
import os from 'node:os';
import { requirementsOf } from './test-files.js';

export const MISSING_EXIT = 78;
const probes = { pg: async () => (await import('../tests/lane-db-harness.js')).findBin() !== null };

export async function missingRequirements(files, available = probes) {
  const needed = new Set(files.flatMap(requirementsOf));
  const missing = [];
  for (const name of needed) if (!(await available[name]?.())) missing.push(name);
  return missing;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const missing = await missingRequirements(process.argv.slice(2));
  if (missing.length === 0) process.exit(0);
  console.log(`train-gate.sh: INFRA missing requirement ${missing.join(', ')} on ${os.hostname()}`);
  process.exit(MISSING_EXIT);
}
