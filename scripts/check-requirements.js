#!/usr/bin/env node
// Preflight for scripts/train-gate.sh: exits 78 (EX_CONFIG, infra to the train: no red line) when a file needs a capability this runner lacks.
import fs from 'node:fs';
import os from 'node:os';
import { spawnSync } from 'node:child_process';
import { pathToFileURL } from 'node:url';
import { requirementsOf } from './test-files.js';
import { findBin } from '../tests/helpers/pg-bin.js';

export const MISSING_EXIT = 78;
export const probes = {
  pg: async () => findBin() !== null,
  openssl: async () => spawnSync('openssl', ['version']).status === 0,
};

export async function missingRequirements(files, available = probes) {
  const needed = new Set(files.flatMap(requirementsOf));
  const missing = [];
  for (const name of needed) if (!(await available[name]?.())) missing.push(name);
  return missing;
}

if (import.meta.url === pathToFileURL(fs.realpathSync(process.argv[1])).href) {
  const files = process.argv.slice(2);
  for (const file of files) {
    const unknown = requirementsOf(file).find((name) => !(name in probes));
    if (unknown) {
      console.log(`gate FAILED: unknown requirement ${unknown} in ${file}`);
      process.exit(1);
    }
  }
  const missing = await missingRequirements(files);
  if (missing.length === 0) process.exit(0);
  console.log(`train-gate.sh: INFRA missing requirement ${missing.join(', ')} on ${os.hostname()}`);
  process.exit(MISSING_EXIT);
}
