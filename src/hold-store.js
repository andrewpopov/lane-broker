import fs from 'node:fs';
import path from 'node:path';
// A cycle: config.js imports this module, so config-overlays.js is used only inside functions, never at load.
import { isPlainObject } from './config-overlays.js';
// The same holds for agent/facts.js: its names are used only inside functions.
import { MAX_DENY_ENTRIES, denyEntryProblem } from './agent/facts.js';

/**
 * PKG-746: memory or processors kept free on this machine. One file, `<home>/holds.json`, that only `lane hold` writes. Every hold has
 * an owner, a reason and an end, and only adds protection: it never lowers a reserve or raises the processor limit in force without it.
 * PKG-748: a hold has either `limits` or `deny`, a list of test refusals that the lane agent reports beside its configured `deny`.
 */
export const HOLDS_FILE = 'holds.json';
export const HOLD_LIMITS = Object.freeze(['memoryReserveBytes', 'cpuReserveCores', 'cpuAdmissionPercent']);
export const HOLD_NAME_RE = /^[a-z0-9][a-z0-9._-]*$/;

export const holdsFile = (home) => path.join(home, HOLDS_FILE);
export const holdSource = (name) => `${HOLDS_FILE}: ${name}`;

// Larger reserves protect more; a smaller processor limit does.
const STRONGER = { memoryReserveBytes: (a, b) => a > b, cpuReserveCores: (a, b) => a > b, cpuAdmissionPercent: (a, b) => a < b };

const isText = (value) => typeof value === 'string' && value.trim() !== '';
const isIsoTime = (value) => typeof value === 'string' && Number.isFinite(Date.parse(value)) && new Date(Date.parse(value)).toISOString() === value;

function limitProblem(key, value) {
  if (!HOLD_LIMITS.includes(key)) return `unknown limit "${key}" (only ${HOLD_LIMITS.join(', ')})`;
  if (typeof value !== 'number' || !Number.isFinite(value)) return `"${key}" must be a finite number`;
  if (key === 'cpuAdmissionPercent') return value > 0 && value <= 100 ? null : `"${key}" must be above 0 and at most 100`;
  if (value < 0) return `"${key}" must be 0 or more`;
  if (key === 'memoryReserveBytes' && !Number.isInteger(value)) return `"${key}" must be a whole number`;
  return null;
}

/** Null for a sound hold, else what is wrong with it. */
export function holdProblem(name, entry) {
  if (typeof name !== 'string' || !HOLD_NAME_RE.test(name)) return `the name must be lowercase letters, digits, ".", "_" or "-", starting with a letter or digit`;
  if (!isPlainObject(entry)) return 'must be an object';
  if (Object.hasOwn(entry, 'deny')) {
    if (Object.hasOwn(entry, 'limits')) return 'a hold has "limits" or "deny", not both';
    if (!Array.isArray(entry.deny) || entry.deny.length === 0 || entry.deny.length > MAX_DENY_ENTRIES) return `"deny" must be a list of 1 to ${MAX_DENY_ENTRIES} entries`;
    for (const item of entry.deny) {
      const problem = denyEntryProblem(item);
      if (problem) return `"deny" entry ${JSON.stringify(item)} ${problem}`;
    }
  } else {
    if (!isPlainObject(entry.limits) || Object.keys(entry.limits).length === 0) return `"limits" must set at least one of ${HOLD_LIMITS.join(', ')}`;
    for (const [key, value] of Object.entries(entry.limits)) {
      const problem = limitProblem(key, value);
      if (problem) return problem;
    }
  }
  if (!isText(entry.owner)) return '"owner" must be text';
  if (!isText(entry.reason)) return '"reason" must be text';
  if (!isIsoTime(entry.since)) return '"since" must be an ISO time such as 2026-12-28T20:00:00.000Z';
  if (!isIsoTime(entry.end)) return '"end" must be an ISO time such as 2026-12-29T04:00:00.000Z';
  if (typeof entry.keep !== 'boolean') return '"keep" must be true or false';
  if (!(entry.ticket === null || isText(entry.ticket))) return '"ticket" must be null or text';
  if (!(Number.isInteger(entry.renewals) && entry.renewals >= 0)) return '"renewals" must be a whole number of 0 or more';
  return null;
}

/** A lifting hold applies until its end; a `keep` hold applies after it too (and is overdue). */
export const holdInForce = (entry, now) => entry.keep || now < Date.parse(entry.end);

const fileFault = (file, what) => {
  const error = `${file}: ${what}`;
  return { holds: new Map(), faults: [`${error}; no hold applies`], raw: {}, error };
};

/**
 * The holds of `home`: `holds` (name to sound entry), `faults` (texts, each naming the file), `raw` (every entry as written, broken ones
 * too, for a writer to keep) and `error` (the file as a whole cannot be used, else null). No file is no holds and no fault.
 */
export function readHolds(home) {
  const file = holdsFile(home);
  let text;
  try {
    text = fs.readFileSync(file, 'utf8');
  } catch (err) {
    if (err.code === 'ENOENT' || err.code === 'ENOTDIR') return { holds: new Map(), faults: [], raw: {}, error: null };
    return fileFault(file, `unreadable (${err.code ?? err.message})`);
  }
  let whole;
  try {
    whole = JSON.parse(text);
  } catch (err) {
    return fileFault(file, `invalid JSON (${err.message})`);
  }
  if (!isPlainObject(whole) || !isPlainObject(whole.holds)) return fileFault(file, 'has no "holds" object');
  const holds = new Map();
  const faults = [];
  for (const [name, entry] of Object.entries(whole.holds)) {
    const problem = holdProblem(name, entry);
    if (problem) faults.push(`${file}: hold ${JSON.stringify(name)}: ${problem}; ignored`);
    else holds.set(name, entry);
  }
  return { holds, faults, raw: whole.holds, error: null };
}

/**
 * Apply the holds in force at `now` to a checked `cfg`: a limit is taken only when it is stronger than the value in `cfg`, and its
 * `keySource` becomes `holds.json: <name>`. Returns, in the forms of `loadEffectiveGlobalConfig`, `faults`, `files` (every hold in
 * force, the strongest or not), `expires` (the end of each lifting hold in force) and `expired` (`{source, expiresAt}` of each lifted one).
 */
export function applyHolds(cfg, keySource, { holds, faults }, now) {
  const files = [];
  const expires = {};
  const expired = [];
  for (const [name, entry] of holds) {
    // PKG-748: a refusal of tests changes no limit and is not a file of the config
    if (entry.deny) continue;
    const source = holdSource(name);
    if (!holdInForce(entry, now)) {
      expired.push({ source, expiresAt: entry.end });
      continue;
    }
    files.push(source);
    if (!entry.keep) expires[source] = entry.end;
    for (const [key, value] of Object.entries(entry.limits)) {
      if (STRONGER[key](value, cfg[key])) {
        cfg[key] = value;
        keySource[key] = source;
      }
    }
  }
  return { faults: [...faults], files, expires, expired };
}

/**
 * PKG-748: the entries of every `deny` hold of `home` in force at `now`, each once (no file: none). Throws while a refusal may be lost: the
 * file cannot be used, or a broken entry is not an object or has a `deny` key. A broken memory or processor hold does not make it throw.
 */
export function heldDeny(home, now) {
  const store = readHolds(home);
  if (store.error) throw new Error(`${store.error}; a deny hold in it may be lost`);
  for (const [name, entry] of Object.entries(store.raw)) {
    if (store.holds.has(name) || (isPlainObject(entry) && !Object.hasOwn(entry, 'deny'))) continue;
    throw new Error(`${holdsFile(home)}: hold ${JSON.stringify(name)}: ${holdProblem(name, entry)}; a deny hold may be lost`);
  }
  const entries = new Set();
  for (const entry of store.holds.values()) {
    if (entry.deny && holdInForce(entry, now)) for (const item of entry.deny) entries.add(item);
  }
  return [...entries];
}
